import importlib
from types import SimpleNamespace

import pytest
from telethon.errors import FloodWaitError

from app.models.account import Account, AccountType
from app.models.group import Group
from app.services.message_engine import MessageEngine
from app.workers.rate_limiter import RateLimiter

engine_module = importlib.import_module("app.services.message_engine")
rl_module = importlib.import_module("app.workers.rate_limiter")


class _FakeTelethonClient:
    def __init__(self, send_outcomes):
        self._outcomes = list(send_outcomes)
        self.connected = True
        self.disconnect_calls = 0
        self.get_entity_calls = 0
        self.sent_texts: list[str] = []

    def is_connected(self) -> bool:
        return self.connected

    async def disconnect(self) -> None:
        self.connected = False
        self.disconnect_calls += 1

    async def get_entity(self, target):
        self.get_entity_calls += 1
        return SimpleNamespace(id=target)

    async def send_message(self, entity, content: str):
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        self.sent_texts.append(content)
        return SimpleNamespace(id=outcome)


def _make_flood_wait(seconds: int) -> FloodWaitError:
    err = FloodWaitError(request=None, capture=seconds)
    err.seconds = seconds
    return err


@pytest.mark.asyncio
async def test_flood_wait_retries_when_within_cap(monkeypatch):
    sleeps: list[float] = []

    async def fake_sleep(sec: float):
        sleeps.append(sec)

    fake_client = _FakeTelethonClient([_make_flood_wait(2), 999])

    async def fake_get_client(session_data):
        fake_client.connected = True
        return fake_client

    monkeypatch.setattr(engine_module.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(engine_module.telethon_manager, "get_client", fake_get_client)
    monkeypatch.setattr(engine_module.settings, "FLOOD_WAIT_MAX_SLEEP_SECONDS", 60)

    me = MessageEngine()
    account = Account(id=1, account_type=AccountType.USER, session_data="enc")
    group = Group(id=1, chat_id=-100123456)

    result = await me.send(account, group, "测试重试", max_retries=2)
    assert result.success is True
    assert result.message_id == 999
    assert sleeps == [3]


@pytest.mark.asyncio
async def test_flood_wait_fails_fast_when_exceeding_cap(monkeypatch):
    sleeps: list[float] = []

    async def fake_sleep(sec: float):
        sleeps.append(sec)

    fake_client = _FakeTelethonClient([_make_flood_wait(300)])

    async def fake_get_client(session_data):
        fake_client.connected = True
        return fake_client

    monkeypatch.setattr(engine_module.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(engine_module.telethon_manager, "get_client", fake_get_client)
    monkeypatch.setattr(engine_module.settings, "FLOOD_WAIT_MAX_SLEEP_SECONDS", 60)

    me = MessageEngine()
    account = Account(id=1, account_type=AccountType.USER, session_data="enc")
    group = Group(id=1, chat_id=-100123456)

    result = await me.send(account, group, "超限不死等", max_retries=3)
    assert result.success is False
    assert result.flood_wait_seconds == 300
    assert sleeps == []


@pytest.mark.asyncio
async def test_batch_session_reuses_connection_and_entity(monkeypatch):
    get_client_calls = 0
    fake_client = _FakeTelethonClient([101, 102, 103])

    async def fake_get_client(session_data):
        nonlocal get_client_calls
        get_client_calls += 1
        fake_client.connected = True
        return fake_client

    monkeypatch.setattr(engine_module.telethon_manager, "get_client", fake_get_client)

    me = MessageEngine()
    account = Account(id=1, account_type=AccountType.USER, session_data="enc")
    group = Group(id=7, chat_id=-100777)

    async with me.batch_session(account) as send_session:
        for text in ("m1", "m2", "m3"):
            res = await me.send(account, group, text, session=send_session)
            assert res.success is True

    assert get_client_calls == 1
    assert fake_client.get_entity_calls == 1
    assert fake_client.sent_texts == ["m1", "m2", "m3"]
    assert fake_client.disconnect_calls == 1


@pytest.mark.asyncio
async def test_rate_limiter_check_all_uses_single_atomic_eval(monkeypatch):
    calls: list[tuple] = []

    class _FakeRedis:
        def __init__(self, return_codes):
            self._codes = list(return_codes)

        async def eval(self, script, numkeys, *args):
            calls.append((numkeys, args))
            return self._codes.pop(0)

    monkeypatch.setattr(rl_module, "redis", _FakeRedis([0, 1, 2, 3]))
    limiter = RateLimiter()

    assert (await limiter.check_all(10, 20))["allowed"] is True
    r1 = await limiter.check_all(10, 20)
    r2 = await limiter.check_all(10, 20)
    r3 = await limiter.check_all(10, 20)

    assert r1 == {"allowed": False, "reason": "Global rate limit"}
    assert r2 == {"allowed": False, "reason": "Account 10 rate limit"}
    assert r3 == {"allowed": False, "reason": "Group 20 rate limit"}
    # 每次 check_all 均只发起一次 3-key 原子 Lua eval
    assert all(numkeys == 3 for numkeys, _ in calls)
