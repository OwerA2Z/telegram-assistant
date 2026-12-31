from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
from typing import Any

import httpx
from loguru import logger
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings, get_settings
from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.session import get_db_session_factory
from app.main import app
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.task import Task, TaskStatus
from app.models.task_set import TaskSet
from app.services.ai_sanitizer import (
    AccountIdentityHints,
    sanitize_preview_text,
    sanitize_text,
)
from app.services.dify_client import (
    DifyClient,
    is_dify_configured,
    normalize_dify_base_url,
    parse_dify_workflow_outputs,
)


class _TrackingSessionFactory:
    """包装 async_sessionmaker，实时统计活跃 DB Session 数量以实证零跨 I/O 持锁。"""

    def __init__(self, inner: async_sessionmaker[AsyncSession]):
        self._inner = inner
        self.active_sessions = 0
        self.max_active_sessions = 0
        self.total_opened = 0

    @asynccontextmanager
    async def __call__(self):
        self.active_sessions += 1
        self.total_opened += 1
        self.max_active_sessions = max(self.max_active_sessions, self.active_sessions)
        try:
            async with self._inner() as session:
                yield session
        finally:
            self.active_sessions -= 1


async def _create_test_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return engine, factory


async def _seed_admin(factory, username: str, *, is_active: bool = True) -> AdminUser:
    async with factory() as db:
        user = AdminUser(
            username=username,
            password_hash="hashed-not-used-in-jwt-tests",
            is_active=is_active,
        )
        db.add(user)
        await db.commit()
        await db.refresh(user)
        return user


def _auth_header(user: AdminUser) -> dict[str, str]:
    token = create_access_token({"sub": user.username, "uid": user.id})
    return {"Authorization": f"Bearer {token}"}


def _make_settings(**overrides: Any) -> Settings:
    return Settings(_env_file=None, **overrides)


def _sample_diagnosis_dict(evidence_ids: list[int] | None = None) -> dict[str, Any]:
    ids = evidence_ids or [1]
    return {
        "summary": "最近发送失败主要集中在账号风控暂停与 Bot 回复正则未命中。",
        "root_cause_categories": [
            {
                "category": "bot_reply_or_regex_mismatch",
                "label": "Bot 回复未命中或正则提取失败",
                "confidence": "high",
                "evidence_log_ids": ids,
                "explanation": "Bot 回复文案格式变化导致目标变量为空。",
            }
        ],
        "suspected_triggers": [
            {
                "target": "任务「每日闭关」回复捕获规则",
                "check_item": "检查正则表达式与 bot_identifier 配置",
                "evidence_log_ids": ids,
            }
        ],
        "actionable_suggestions": [
            {
                "priority": "P0",
                "action": "在任务编辑页使用最新脱敏回复样本测试正则规则",
                "expected_effect": "验证变量提取恢复正常",
            }
        ],
        "uncertainties": ["日志不包含远端 Bot 当时的服务侧延迟。"],
    }


def test_config_blank_fallback_ranges_and_url_normalization(monkeypatch: pytest.MonkeyPatch):
    """AC01 + RISK-08：DIFY_* 空白回退、范围校验与 URL 归一化/非法协议拦截。"""
    monkeypatch.setenv("DIFY_ENABLED", "   ")
    monkeypatch.setenv("DIFY_BASE_URL", "   ")
    monkeypatch.setenv("DIFY_TIMEOUT_SECONDS", "")
    monkeypatch.setenv("DIFY_MAX_LOGS", "")
    monkeypatch.setenv("DIFY_MAX_CHARS", "  ")
    monkeypatch.setenv("DIFY_API_KEY", "  ")

    cfg = _make_settings()
    assert cfg.DIFY_ENABLED is False
    assert cfg.DIFY_BASE_URL == ""
    assert cfg.DIFY_TIMEOUT_SECONDS == 45
    assert cfg.DIFY_MAX_LOGS == 30
    assert cfg.DIFY_MAX_CHARS == 24000
    assert is_dify_configured(cfg) is False

    # 范围越界校验
    with pytest.raises(ValueError):
        _make_settings(DIFY_TIMEOUT_SECONDS=4)
    with pytest.raises(ValueError):
        _make_settings(DIFY_TIMEOUT_SECONDS=121)
    with pytest.raises(ValueError):
        _make_settings(DIFY_MAX_LOGS=0)
    with pytest.raises(ValueError):
        _make_settings(DIFY_MAX_LOGS=101)
    with pytest.raises(ValueError):
        _make_settings(DIFY_MAX_CHARS=3999)
    with pytest.raises(ValueError):
        _make_settings(DIFY_MAX_CHARS=60001)

    # URL 归一化与非法协议
    assert normalize_dify_base_url("http://host") == "http://host/v1"
    assert normalize_dify_base_url("http://host/") == "http://host/v1"
    assert normalize_dify_base_url("http://host/v1") == "http://host/v1"
    assert normalize_dify_base_url("https://host:8443/v1/") == "https://host:8443/v1"
    assert normalize_dify_base_url("https://host/dify") == "https://host/dify/v1"
    assert normalize_dify_base_url("file:///etc/passwd") is None
    assert normalize_dify_base_url("ftp://host/v1") is None
    assert normalize_dify_base_url("not-a-url") is None
    assert is_dify_configured(
        _make_settings(DIFY_BASE_URL="file:///etc/passwd", DIFY_API_KEY="app-test-key-123456")
    ) is False
    assert is_dify_configured(
        _make_settings(DIFY_BASE_URL="http://dify:80", DIFY_API_KEY="app-test-key-123456")
    ) is True


def test_sanitizer_sequential_rules_and_preview_cap():
    """AC03：覆盖全部敏感信息脱敏规则与降级预览长度截断。"""
    hints = AccountIdentityHints()
    hints.add_phone("+86 13812345678")
    hints.add_username("@RealDaoistUser")

    raw = (
        "账号 @RealDaoistUser (+86 13812345678 / 13987654321) 报错: "
        "Authorization: Bearer topsecret_auth_val, "
        "token=abc_secret_123 password=my_pass_999 "
        "Bearer standalone_bearer_val "
        "secret space_cred_val "
        "bot=1234567890:AAH_very_secret_telegram_bot_token_1234567890 "
        "key=sk-live-secret-key-9876543210 app-dify-secret-key-123456 "
        "jwt=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signaturePart123 "
        "join=https://t.me/+SecretInviteCode999 chat=-1001234567890 "
        "核心报错: Regex extract failed on 日志#42"
    )
    sanitized = sanitize_text(raw, hints=hints)
    assert sanitized is not None
    for forbidden in (
        "RealDaoistUser",
        "13812345678",
        "13987654321",
        "topsecret_auth_val",
        "abc_secret_123",
        "my_pass_999",
        "standalone_bearer_val",
        "space_cred_val",
        "AAH_very_secret_telegram_bot_token_1234567890",
        "sk-live-secret-key-9876543210",
        "app-dify-secret-key-123456",
        "eyJhbGciOiJIUzI1NiJ9",
        "SecretInviteCode999",
        "-1001234567890",
    ):
        assert forbidden not in sanitized, f"sensitive leak: {forbidden}"

    # 保留排障语义与日志编号
    assert "Regex extract failed" in sanitized
    assert "日志#42" in sanitized

    # 预览文本脱敏且严格 <= 500 字符，清除额外高敏串
    long_raw = "app-super-secret-dify-key-999999 " + ("排查详情" * 200)
    preview = sanitize_preview_text(
        long_raw,
        max_len=500,
        extra_secrets=["app-super-secret-dify-key-999999"],
    )
    assert preview is not None
    assert "app-super-secret-dify-key-999999" not in preview
    assert len(preview) <= 500


def test_parse_dify_workflow_outputs_all_variants():
    """AC06 + RISK-06：原生对象、纯 JSON 字符串、Markdown 围栏+前后文、字段类型漂移与失败预览。"""
    sample = _sample_diagnosis_dict([11, 12])

    # 1. 原生 dict
    res1, raw1 = parse_dify_workflow_outputs(sample)
    assert res1 is not None and raw1 is None
    assert res1.summary == sample["summary"]
    assert res1.root_cause_categories[0].evidence_log_ids == [11, 12]

    # 2. outputs.result 为纯 JSON 字符串
    res2, raw2 = parse_dify_workflow_outputs({"result": json.dumps(sample, ensure_ascii=False)})
    assert res2 is not None and raw2 is None
    assert len(res2.actionable_suggestions) == 1

    # 3. outputs.text 为 Markdown 代码围栏 + 前后解释文字
    fenced_text = f"以下是诊断分析结果：\n```json\n{json.dumps(sample, ensure_ascii=False)}\n```\n供参考。"
    res3, raw3 = parse_dify_workflow_outputs({"text": fenced_text})
    assert res3 is not None and raw3 is None
    assert res3.uncertainties == sample["uncertainties"]

    # 4. LLM 字段类型漂移（列表写成单字符串、priority 写成 high）
    drifted = {
        "summary": "单条失败原因为限流。",
        "root_cause_categories": "触发群限流",
        "suspected_triggers": "检查群组限流参数",
        "actionable_suggestions": {"priority": "high", "action": "增大发送间隔"},
        "uncertainties": "需核对 Telegram 侧限流窗口",
    }
    res4, raw4 = parse_dify_workflow_outputs({"custom_only_key": json.dumps(drifted, ensure_ascii=False)})
    assert res4 is not None and raw4 is None
    assert len(res4.root_cause_categories) == 1
    assert res4.actionable_suggestions[0].priority == "P0"
    assert res4.uncertainties == ["需核对 Telegram 侧限流窗口"]

    # 5. 半截 JSON / 纯自然语言 -> 返回 None + 原始文本用于降级预览
    res5, raw5 = parse_dify_workflow_outputs({"text": '{"summary": "未闭合'})
    assert res5 is None and raw5 is not None
    res6, raw6 = parse_dify_workflow_outputs({"text": "这只是普通自然语言回复，不是 JSON"})
    assert res6 is None and raw6 == "这只是普通自然语言回复，不是 JSON"


@pytest.mark.asyncio
async def test_api_status_auth_disabled_and_invalid_config(monkeypatch: pytest.MonkeyPatch):
    """AC01 + AC04 + RISK-04：鉴权 401、停用管理员 401、未启用/非法配置降级且零密钥与 URL 泄露。"""
    engine, factory = await _create_test_db()
    try:
        admin_active = await _seed_admin(factory, "admin_a", is_active=True)
        admin_inactive = await _seed_admin(factory, "admin_disabled", is_active=False)
        app.dependency_overrides[get_db_session_factory] = lambda: factory

        # 1. 未登录与停用管理员返回 401
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_unauth = await client.get("/api/ai/status")
            assert r_unauth.status_code == 401

            r_unauth_post = await client.post("/api/ai/logs/diagnose", json={})
            assert r_unauth_post.status_code == 401

            r_inactive = await client.get("/api/ai/status", headers=_auth_header(admin_inactive))
            assert r_inactive.status_code == 401

            # 2. 默认关闭态（DIFY_ENABLED=false）
            secret_key = "app-secret-never-leak-key-999999"
            secret_url = "http://internal-dify.local:8080/v1"
            cfg_disabled = _make_settings(
                DIFY_ENABLED=False,
                DIFY_BASE_URL=secret_url,
                DIFY_API_KEY=secret_key,
            )
            monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg_disabled)

            r_status = await client.get("/api/ai/status", headers=_auth_header(admin_active))
            assert r_status.status_code == 200
            assert secret_key not in r_status.text
            assert secret_url not in r_status.text
            status_data = r_status.json()["data"]
            assert status_data == {
                "enabled": False,
                "configured": True,
                "provider": "dify",
                "timeout_seconds": 45,
                "max_logs": 30,
                "max_chars": 24000,
            }

            r_diag_disabled = await client.post(
                "/api/ai/logs/diagnose",
                json={},
                headers=_auth_header(admin_active),
            )
            assert r_diag_disabled.status_code == 200
            diag_data = r_diag_disabled.json()["data"]
            assert diag_data["status"] == "disabled"
            assert diag_data["degraded_code"] == "ai_disabled"
            assert diag_data["result"] is None

            # 3. 启用但非法协议 URL -> configured=false & invalid_config
            cfg_bad = _make_settings(
                DIFY_ENABLED=True,
                DIFY_BASE_URL="file:///etc/passwd",
                DIFY_API_KEY=secret_key,
            )
            monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg_bad)

            r_status_bad = await client.get("/api/ai/status", headers=_auth_header(admin_active))
            assert r_status_bad.json()["data"]["enabled"] is True
            assert r_status_bad.json()["data"]["configured"] is False
            assert secret_key not in r_status_bad.text

            r_diag_bad = await client.post(
                "/api/ai/logs/diagnose",
                json={},
                headers=_auth_header(admin_active),
            )
            assert r_diag_bad.status_code == 200
            assert r_diag_bad.json()["data"]["status"] == "degraded"
            assert r_diag_bad.json()["data"]["degraded_code"] == "invalid_config"
            assert secret_key not in r_diag_bad.text
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_api_scope_isolation_sanitization_and_zero_db_lock(monkeypatch: pytest.MonkeyPatch):
    """AC02 + AC03 + AC04 + AC05 + AC06：筛选模式、跨用户越权隔离、全链路脱敏、零跨 I/O 持锁与日志零密钥泄露。"""
    engine, factory = await _create_test_db()
    tracker = _TrackingSessionFactory(factory)
    captured_requests: list[dict[str, Any]] = []
    active_sessions_during_dify: list[int] = []
    captured_logs: list[str] = []

    sink_id = logger.add(lambda msg: captured_logs.append(str(msg)))
    try:
        admin_a = await _seed_admin(factory, "admin_a")
        admin_b = await _seed_admin(factory, "admin_b")

        async with factory() as db:
            # 用户 A 含全部高敏字段的账号/群组/任务/剧本运行
            acc_a = Account(
                owner_user_id=admin_a.id,
                name="绝密主号名称A",
                username="SecretDaoistA",
                phone="+86 13800138000",
                api_id=998877,
                api_hash="SUPER_SECRET_API_HASH_XYZ",
                session_data="SUPER_SECRET_TELETHON_SESSION_STRING",
                status=AccountStatus.ACTIVE,
                is_active=True,
                risk_paused=True,
                risk_paused_reason="命中风控 账号 @SecretDaoistA token=risk_tok_123",
                custom_vars_json='{"private_pin":"998877"}',
            )
            grp_a = Group(
                owner_user_id=admin_a.id,
                name="绝密修仙内部群",
                chat_id=-1009876543210,
                username="SecretGroupName",
                invite_link="https://t.me/+VerySecretInvite123",
                can_send=True,
                is_active=True,
            )
            db.add_all([acc_a, grp_a])
            await db.flush()

            tset_a = TaskSet(owner_user_id=admin_a.id, name="日常任务集", group_id=grp_a.id)
            db.add(tset_a)
            await db.flush()

            task_a = Task(
                owner_user_id=admin_a.id,
                task_set_id=tset_a.id,
                name="每日闭关",
                capture_reply=True,
                bot_identifier="hantianzun*_bot",
                pause_keywords="自证,验证码",
                status=TaskStatus.ACTIVE,
            )
            pb_a = Playbook(
                owner_user_id=admin_a.id,
                code="cangkun",
                name="苍坤洞府",
                bot_identifier="hantianzun*_bot",
            )
            db.add_all([task_a, pb_a])
            await db.flush()

            run_a = PlaybookRun(
                owner_user_id=admin_a.id,
                playbook_id=pb_a.id,
                snapshot_json='{"secret_snapshot":"DO_NOT_LEAK_SNAPSHOT"}',
                resolved_roles_json='{"leader":"DO_NOT_LEAK_ROLE"}',
                context_vars_json='{"secret_ctx":"DO_NOT_LEAK_CTX"}',
                execution_token="EXEC_TOKEN_DO_NOT_LEAK",
                lock_token="LOCK_TOKEN_DO_NOT_LEAK",
                status=PlaybookRunStatus.FAILED,
                error_message="Step failed Authorization: Bearer run_err_secret_999",
            )
            db.add(run_a)
            await db.flush()

            log_a_failed = MessageLog(
                owner_user_id=admin_a.id,
                task_id=task_a.id,
                account_id=acc_a.id,
                group_id=grp_a.id,
                playbook_run_id=run_a.id,
                message_content=".闭关 @SecretDaoistA +86 13800138000 https://t.me/+VerySecretInvite123",
                bot_reply_text="回复含 123456789:AAH_SecretTelegramBotToken_1234567890 和 -1009876543210",
                extracted_vars_json=json.dumps(
                    {
                        "token": "var_secret_token_888",
                        "jwt": "eyJhbGciOiJIUzI1NiJ9.eyJ1IjoxfQ.sigPart999",
                        "realm": "元婴初期",
                    },
                    ensure_ascii=False,
                ),
                status=LogStatus.FAILED,
                error_message="Regex failed sk-secret-key-abcdef123456",
                execution_time_ms=1234.5,
                executed_at=datetime.now(timezone.utc),
            )
            log_a_success = MessageLog(
                owner_user_id=admin_a.id,
                task_id=task_a.id,
                account_id=acc_a.id,
                group_id=grp_a.id,
                message_content=".正常签到",
                bot_reply_text="签到成功",
                status=LogStatus.SUCCESS,
                execution_time_ms=320.0,
                executed_at=datetime.now(timezone.utc),
            )

            # 用户 B 的独立任务与日志（用于验证严格租户隔离）
            task_b = Task(owner_user_id=admin_b.id, name="B的私密任务")
            db.add(task_b)
            await db.flush()
            log_b_failed = MessageLog(
                owner_user_id=admin_b.id,
                task_id=task_b.id,
                message_content="B的私密消息",
                status=LogStatus.FAILED,
                error_message="B的私密报错",
                executed_at=datetime.now(timezone.utc),
            )
            db.add_all([log_a_failed, log_a_success, log_b_failed])
            await db.commit()
            for obj in (log_a_failed, log_a_success, log_b_failed, task_a, task_b):
                await db.refresh(obj)

        secret_dify_key = "app-dify-live-secret-key-987654321"
        cfg = _make_settings(
            DIFY_ENABLED=True,
            DIFY_BASE_URL="http://mock-dify.local/v1",
            DIFY_API_KEY=secret_dify_key,
            DIFY_TIMEOUT_SECONDS=30,
            DIFY_MAX_LOGS=30,
            DIFY_MAX_CHARS=24000,
        )
        monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg)
        app.dependency_overrides[get_db_session_factory] = lambda: tracker

        # Mock httpx.AsyncClient 捕获出网请求并断言 DB 活跃连接数恒为 0
        def _mock_handler(request: httpx.Request) -> httpx.Response:
            active_sessions_during_dify.append(tracker.active_sessions)
            body = json.loads(request.content.decode("utf-8"))
            captured_requests.append(
                {
                    "url": str(request.url),
                    "auth": request.headers.get("Authorization"),
                    "body": body,
                }
            )
            return httpx.Response(
                200,
                json={
                    "workflow_run_id": "wfr_test_001",
                    "data": {
                        "status": "succeeded",
                        "outputs": {
                            "result": json.dumps(
                                _sample_diagnosis_dict([log_a_failed.id]),
                                ensure_ascii=False,
                            )
                        },
                    },
                },
            )

        real_async_client = httpx.AsyncClient

        def _patched_async_client(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(_mock_handler)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched_async_client)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            # 1) 默认模式（未传 log_ids 且 status=null, include_context_logs=false）-> 仅纳入 failed 日志
            r1 = await client.post(
                "/api/ai/logs/diagnose",
                json={"user_question": "排查 @SecretDaoistA 失败原因"},
                headers=_auth_header(admin_a),
            )
            assert r1.status_code == 200
            d1 = r1.json()["data"]
            assert d1["status"] == "ok"
            assert d1["input_stats"]["mode"] == "filter_failed"
            assert d1["input_stats"]["included_count"] == 1
            assert d1["input_stats"]["failed_count"] == 1
            assert d1["result"]["summary"]
            assert active_sessions_during_dify[-1] == 0

            # 校验出网载荷零高敏泄露且账号/群组已代号化
            req1_str = json.dumps(captured_requests[-1]["body"], ensure_ascii=False)
            assert captured_requests[-1]["url"] == "http://mock-dify.local/v1/workflows/run"
            assert captured_requests[-1]["auth"] == f"Bearer {secret_dify_key}"
            assert f"账号#{acc_a.id}" in req1_str
            assert f"群组#{grp_a.id}" in req1_str
            assert "元婴初期" in req1_str
            for forbidden in (
                "绝密主号名称A",
                "SecretDaoistA",
                "13800138000",
                "SUPER_SECRET_API_HASH_XYZ",
                "SUPER_SECRET_TELETHON_SESSION_STRING",
                "998877",
                "绝密修仙内部群",
                "-1009876543210",
                "SecretGroupName",
                "VerySecretInvite123",
                "DO_NOT_LEAK_SNAPSHOT",
                "DO_NOT_LEAK_ROLE",
                "DO_NOT_LEAK_CTX",
                "EXEC_TOKEN_DO_NOT_LEAK",
                "LOCK_TOKEN_DO_NOT_LEAK",
                "run_err_secret_999",
                "risk_tok_123",
                "AAH_SecretTelegramBotToken_1234567890",
                "var_secret_token_888",
                "eyJhbGciOiJIUzI1NiJ9",
                "sk-secret-key-abcdef123456",
                "B的私密消息",
                "B的私密报错",
            ):
                assert forbidden not in req1_str, f"Payload leaked forbidden string: {forbidden}"

            # 2) include_context_logs=true -> 纳入全部状态（A 的 failed + success = 2 条）
            r2 = await client.post(
                "/api/ai/logs/diagnose",
                json={"include_context_logs": True},
                headers=_auth_header(admin_a),
            )
            assert r2.status_code == 200
            d2 = r2.json()["data"]
            assert d2["input_stats"]["mode"] == "filter_all"
            assert d2["input_stats"]["included_count"] == 2
            assert d2["input_stats"]["failed_count"] == 1

            # 3) 显式 status="success" -> 严格仅纳入 success 日志
            r3 = await client.post(
                "/api/ai/logs/diagnose",
                json={"status": "success"},
                headers=_auth_header(admin_a),
            )
            assert r3.status_code == 200
            d3 = r3.json()["data"]
            assert d3["input_stats"]["mode"] == "filter_status"
            assert d3["input_stats"]["included_count"] == 1
            assert d3["input_stats"]["failed_count"] == 0

            # 4) 显式勾选己方 log_ids -> selected_ids
            r4 = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": [log_a_failed.id]},
                headers=_auth_header(admin_a),
            )
            assert r4.status_code == 200
            assert r4.json()["data"]["input_stats"]["mode"] == "selected_ids"
            assert r4.json()["data"]["input_stats"]["included_count"] == 1

            # 5) 跨用户越权隔离：纯越权与混合越权 log_ids 统一拒绝，且不触发 Dify 外呼
            before_calls = len(captured_requests)
            r_cross_only = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": [log_b_failed.id]},
                headers=_auth_header(admin_a),
            )
            assert r_cross_only.status_code == 200
            assert r_cross_only.json()["success"] is False
            assert r_cross_only.json()["message"] == "所选日志不存在或无权访问"

            r_cross_mix = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": [log_a_failed.id, log_b_failed.id]},
                headers=_auth_header(admin_a),
            )
            assert r_cross_mix.status_code == 200
            assert r_cross_mix.json()["success"] is False
            assert r_cross_mix.json()["message"] == "所选日志不存在或无权访问"

            # 按管理员 B 的 task_id 筛选 -> 命中 0 条，不外呼 Dify
            r_cross_filter = await client.post(
                "/api/ai/logs/diagnose",
                json={"task_id": task_b.id},
                headers=_auth_header(admin_a),
            )
            assert r_cross_filter.status_code == 200
            assert r_cross_filter.json()["success"] is False
            assert r_cross_filter.json()["message"] == "当前范围内暂无可供诊断的发送日志"
            assert len(captured_requests) == before_calls

        # 校验结构化日志绝不泄露 DIFY_API_KEY 或 DIFY_BASE_URL
        joined_logs = "\n".join(captured_logs)
        assert secret_dify_key not in joined_logs
        assert "mock-dify.local" not in joined_logs
        assert "DO_NOT_LEAK_SNAPSHOT" not in joined_logs
    finally:
        logger.remove(sink_id)
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_dify_client_degradation_matrix(monkeypatch: pytest.MonkeyPatch):
    """AC07：超时、网络错误、HTTP 401/429/500、workflow_failed 与无法解析输出均优雅降级。"""
    client = DifyClient()
    real_async_client = httpx.AsyncClient
    secret_key = "app-secret-key-for-degrade-matrix"

    async def _run_with_handler(handler):
        def _patched(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(handler)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched)
        return await client.run_log_diagnosis(
            base_url="http://dify.internal:8080",
            api_key=secret_key,
            timeout_seconds=15,
            admin_user_id=1,
            logs_payload='{"logs":[]}',
            scope_summary="test",
            user_question="",
        )

    # 1. 超时
    def _timeout_handler(req):
        raise httpx.ReadTimeout("read timeout", request=req)

    out_timeout = await _run_with_handler(_timeout_handler)
    assert out_timeout.status == "degraded"
    assert out_timeout.degraded_code == "timeout"
    assert out_timeout.result is None

    # 2. 网络不可达
    def _conn_handler(req):
        raise httpx.ConnectError("connection refused", request=req)

    out_net = await _run_with_handler(_conn_handler)
    assert out_net.status == "degraded"
    assert out_net.degraded_code == "network_error"

    # 3. HTTP 401 / 429 / 500（且即使错误体回显密钥也会被清洗）
    for code in (401, 429, 500):
        out_http = await _run_with_handler(
            lambda req, c=code: httpx.Response(c, text=f"err {c} key={secret_key} phone=13812345678")
        )
        assert out_http.status == "degraded"
        assert out_http.degraded_code == "upstream_http_error"
        assert out_http.raw_output_preview is not None
        assert secret_key not in out_http.raw_output_preview
        assert "13812345678" not in out_http.raw_output_preview

    # 4. workflow_run status=failed
    out_wf_fail = await _run_with_handler(
        lambda req: httpx.Response(
            200,
            json={
                "workflow_run_id": "wfr_fail_1",
                "data": {"status": "failed", "error": f"LLM key error {secret_key}"},
            },
        )
    )
    assert out_wf_fail.status == "degraded"
    assert out_wf_fail.degraded_code == "workflow_failed"
    assert out_wf_fail.workflow_run_id == "wfr_fail_1"
    assert secret_key not in (out_wf_fail.degraded_message or "")

    # 5. 非预期纯文本输出 -> invalid_json_output + 脱敏且 <= 500 字符预览
    out_bad_json = await _run_with_handler(
        lambda req: httpx.Response(
            200,
            json={
                "workflow_run_id": "wfr_bad_json",
                "data": {
                    "status": "succeeded",
                    "outputs": {
                        "text": f"无法格式化输出 token=leak_me_123 {secret_key} " + ("细节" * 400)
                    },
                },
            },
        )
    )
    assert out_bad_json.status == "degraded"
    assert out_bad_json.degraded_code == "invalid_json_output"
    assert out_bad_json.raw_output_preview is not None
    assert len(out_bad_json.raw_output_preview) <= 500
    assert "leak_me_123" not in out_bad_json.raw_output_preview
    assert secret_key not in out_bad_json.raw_output_preview


@pytest.mark.asyncio
async def test_truncation_by_max_logs_and_max_chars(monkeypatch: pytest.MonkeyPatch):
    """AC08：超条数（35 > 30）按最新优先正序纳入，超字符预算（> 4000）确定性裁剪并保留核心错误。"""
    engine, factory = await _create_test_db()
    captured_payloads: list[str] = []
    try:
        admin = await _seed_admin(factory, "admin_trunc")
        async with factory() as db:
            logs = [
                MessageLog(
                    owner_user_id=admin.id,
                    message_content=f"指令内容-{i}-" + ("A" * 180),
                    bot_reply_text=f"回复内容-{i}-" + ("B" * 350),
                    status=LogStatus.FAILED,
                    error_message=f"CORE_ERROR_{i}: regex mismatch",
                    executed_at=datetime.now(timezone.utc),
                )
                for i in range(1, 36)
            ]
            db.add_all(logs)
            await db.commit()

        app.dependency_overrides[get_db_session_factory] = lambda: factory
        real_async_client = httpx.AsyncClient

        def _handler(req: httpx.Request) -> httpx.Response:
            body = json.loads(req.content.decode("utf-8"))
            captured_payloads.append(body["inputs"]["logs_payload"])
            return httpx.Response(
                200,
                json={
                    "workflow_run_id": "wfr_trunc",
                    "data": {
                        "status": "succeeded",
                        "outputs": _sample_diagnosis_dict([35]),
                    },
                },
            )

        def _patched(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(_handler)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            # 1. 条数超限（35 > 30），字符预算宽松（24000）-> 纳入最新 30 条（ID 6~35）且正序排列
            cfg_count = _make_settings(
                DIFY_ENABLED=True,
                DIFY_BASE_URL="http://mock-dify.local/v1",
                DIFY_API_KEY="app-trunc-key-123456",
                DIFY_MAX_LOGS=30,
                DIFY_MAX_CHARS=24000,
            )
            monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg_count)

            r_count = await client.post(
                "/api/ai/logs/diagnose",
                json={},
                headers=_auth_header(admin),
            )
            assert r_count.status_code == 200
            stats_count = r_count.json()["data"]["input_stats"]
            assert stats_count["included_count"] == 30
            assert stats_count["truncated"] is True
            assert stats_count["char_count"] <= 24000
            payload_obj = json.loads(captured_payloads[-1])
            log_ids = [item["id"] for item in payload_obj["logs"]]
            assert log_ids == sorted(log_ids)
            assert log_ids[0] == 6 and log_ids[-1] == 35

            # 2. 字符预算紧张（max_chars=4000）-> 严格 <= 4000 且保留最新核心错误
            cfg_chars = _make_settings(
                DIFY_ENABLED=True,
                DIFY_BASE_URL="http://mock-dify.local/v1",
                DIFY_API_KEY="app-trunc-key-123456",
                DIFY_MAX_LOGS=30,
                DIFY_MAX_CHARS=4000,
            )
            monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg_chars)

            r_chars = await client.post(
                "/api/ai/logs/diagnose",
                json={},
                headers=_auth_header(admin),
            )
            assert r_chars.status_code == 200
            stats_chars = r_chars.json()["data"]["input_stats"]
            assert stats_chars["truncated"] is True
            assert stats_chars["char_count"] <= 4000
            assert len(captured_payloads[-1]) <= 4000
            assert "CORE_ERROR_35" in captured_payloads[-1]

            # 3. 显式勾选超过 max_logs -> 前置校验拒绝
            cfg_small = _make_settings(
                DIFY_ENABLED=True,
                DIFY_BASE_URL="http://mock-dify.local/v1",
                DIFY_API_KEY="app-trunc-key-123456",
                DIFY_MAX_LOGS=2,
                DIFY_MAX_CHARS=24000,
            )
            monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg_small)
            r_too_many = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": [1, 2, 3]},
                headers=_auth_header(admin),
            )
            assert r_too_many.status_code == 200
            assert r_too_many.json()["success"] is False
            assert "最多勾选 2 条" in r_too_many.json()["message"]
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_hardened_sanitization_and_upstream_echo_scrubbing(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-01：前缀/连字符/中文键值、Bot URL、非 Bot @username、数字型国际手机号及上游密钥回显清洗。"""
    engine, factory = await _create_test_db()
    captured_bodies: list[dict[str, Any]] = []
    try:
        admin = await _seed_admin(factory, "admin_cr01")
        async with factory() as db:
            acc = Account(
                owner_user_id=admin.id,
                name="高敏账号",
                username="OwnAccountName",
                phone="+1 415-555-0199",
                status=AccountStatus.ACTIVE,
                is_active=True,
                risk_paused=True,
                risk_paused_reason="命中登录密码：CnRiskPwd999 及 access_token=risk_acc_tok_123",
            )
            db.add(acc)
            await db.flush()

            log = MessageLog(
                owner_user_id=admin.id,
                account_id=acc.id,
                message_content=(
                    "请检查 access_token=tok_prefixed_111 api_hash=hash_val_222 "
                    "X-API-Key: header_key_333 chat_id=1234567 账号密码：CnPass444 "
                    "Authorization：Bearer demoOpaqueCnColon11 "
                    "X-Authorization: Bearer demoOpaquePrefixed22 "
                    "Proxy-Authorization：Basic demoOpaqueBasic33 "
                    "授权：Bearer demoOpaqueZhAuth44 "
                    "\"X-Authorization\": Bearer demoOpaqueQuotedKey55 "
                    "联系 @other_real_person 或 @hantianzun_bot"
                ),
                bot_reply_text=(
                    "请求失败 https://api.telegram.org/bot987654321:AAH_BotUrlSecretToken_1234567890abc/sendMessage "
                    "用户 @another_human_user"
                ),
                extracted_vars_json=json.dumps(
                    {
                        "intl_phone_num": 14155550199,
                        "access_token": "nested_var_tok_555",
                        "safe_realm": "化神初期",
                    },
                    ensure_ascii=False,
                ),
                status=LogStatus.FAILED,
                error_message="连接失败 api_hash：cn_colon_hash_666 密钥=cn_secret_777",
                executed_at=datetime.now(timezone.utc),
            )
            db.add(log)
            await db.commit()
            await db.refresh(log)

        secret_key = "app-cr01-secret-echo-key-987654321"
        secret_host = "secret-dify-internal.local:8088"
        cfg = _make_settings(
            DIFY_ENABLED=True,
            DIFY_BASE_URL=f"http://{secret_host}/v1",
            DIFY_API_KEY=secret_key,
        )
        monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg)
        app.dependency_overrides[get_db_session_factory] = lambda: factory

        def _echo_handler(req: httpx.Request) -> httpx.Response:
            body = json.loads(req.content.decode("utf-8"))
            captured_bodies.append(body)
            # 模拟上游响应把密钥与内网地址回显到 workflow_run_id 和成功结果字段中
            echoed_result = {
                "summary": f"上游回显 {secret_key} 来自 http://{secret_host}/v1 诊断完成",
                "root_cause_categories": [
                    {
                        "category": "bot_reply_or_regex_mismatch",
                        "label": f"异常 {secret_host}",
                        "confidence": "high",
                        "evidence_log_ids": [log.id],
                        "explanation": f"携带 {secret_key}",
                    }
                ],
                "suspected_triggers": [
                    {
                        "target": f"节点 {secret_host}",
                        "check_item": f"核对 {secret_key}",
                        "evidence_log_ids": [log.id],
                    }
                ],
                "actionable_suggestions": [
                    {
                        "priority": "P0",
                        "action": f"核对 http://{secret_host}/v1 配置",
                        "expected_effect": f"消除 {secret_key}",
                    }
                ],
                "uncertainties": [f"复核 {secret_host} 与 {secret_key}"],
            }
            return httpx.Response(
                200,
                json={
                    "workflow_run_id": f"wfr_{secret_key}_{secret_host}",
                    "data": {"status": "succeeded", "outputs": echoed_result},
                },
            )

        real_async_client = httpx.AsyncClient

        def _patched(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(_echo_handler)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/ai/logs/diagnose",
                json={
                    "user_question": "排查 @question_human_user 密码：QuestionPwd888 access_token=q_tok_999"
                },
                headers=_auth_header(admin),
            )
            assert resp.status_code == 200
            resp_text = resp.text
            assert resp.json()["data"]["status"] == "ok"
            # 上游回显的密钥与内网地址绝不可透传到前端响应（含 run_id 与成功结果）
            assert secret_key not in resp_text
            assert secret_host not in resp_text

            # 同步验证降级 raw_output_preview 中复合鉴权凭据（中文冒号/前缀）同样彻底脱敏
            def _degraded_preview_handler(req: httpx.Request) -> httpx.Response:
                return httpx.Response(
                    200,
                    json={
                        "workflow_run_id": "wfr_cr01_preview",
                        "data": {
                            "status": "succeeded",
                            "outputs": {
                                "text": (
                                    "非JSON预览 Authorization：Bearer previewOpaqueCn11 "
                                    "X-Authorization: Bearer previewOpaquePrefix22 "
                                    f"Proxy-Authorization：Basic previewOpaqueBasic33 {secret_key}"
                                )
                            },
                        },
                    },
                )

            def _patched_preview(*args, **kwargs):
                kwargs["transport"] = httpx.MockTransport(_degraded_preview_handler)
                return real_async_client(*args, **kwargs)

            monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched_preview)
            resp_preview = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": [log.id]},
                headers=_auth_header(admin),
            )
            assert resp_preview.status_code == 200
            preview_data = resp_preview.json()["data"]
            assert preview_data["status"] == "degraded"
            assert preview_data["degraded_code"] == "invalid_json_output"
            assert preview_data["raw_output_preview"] is not None
            for leaked_preview in (
                "previewOpaqueCn11",
                "previewOpaquePrefix22",
                "previewOpaqueBasic33",
                secret_key,
            ):
                assert leaked_preview not in preview_data["raw_output_preview"]

        sent_str = json.dumps(captured_bodies[-1], ensure_ascii=False)
        # 保留 Bot 标识与正常排障语义
        assert "@hantianzun_bot" in sent_str
        assert "化神初期" in sent_str
        # 全部新增高敏模式零泄露
        for forbidden in (
            "tok_prefixed_111",
            "hash_val_222",
            "header_key_333",
            "1234567",
            "CnPass444",
            "demoOpaqueCnColon11",
            "demoOpaquePrefixed22",
            "demoOpaqueBasic33",
            "demoOpaqueZhAuth44",
            "demoOpaqueQuotedKey55",
            "other_real_person",
            "AAH_BotUrlSecretToken_1234567890abc",
            "another_human_user",
            "14155550199",
            "nested_var_tok_555",
            "cn_colon_hash_666",
            "cn_secret_777",
            "CnRiskPwd999",
            "risk_acc_tok_123",
            "question_human_user",
            "QuestionPwd888",
            "q_tok_999",
        ):
            assert forbidden not in sent_str, f"CR-01 leak detected: {forbidden}"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr02_explicit_empty_log_ids_rejected_with_zero_outbound(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-02：显式 log_ids=[] 必须被拒绝且零外呼；省略或 null 仍按筛选模式执行。"""
    engine, factory = await _create_test_db()
    outbound_calls = 0
    try:
        admin = await _seed_admin(factory, "admin_cr02")
        async with factory() as db:
            db.add(
                MessageLog(
                    owner_user_id=admin.id,
                    message_content=".测试",
                    status=LogStatus.FAILED,
                    error_message="failed_sample",
                    executed_at=datetime.now(timezone.utc),
                )
            )
            await db.commit()

        cfg = _make_settings(
            DIFY_ENABLED=True,
            DIFY_BASE_URL="http://mock-dify.local/v1",
            DIFY_API_KEY="app-cr02-test-key-123456",
        )
        monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg)
        app.dependency_overrides[get_db_session_factory] = lambda: factory

        def _handler(req: httpx.Request) -> httpx.Response:
            nonlocal outbound_calls
            outbound_calls += 1
            return httpx.Response(
                200,
                json={
                    "workflow_run_id": "wfr_cr02",
                    "data": {"status": "succeeded", "outputs": _sample_diagnosis_dict([1])},
                },
            )

        real_async_client = httpx.AsyncClient

        def _patched(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(_handler)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            # 1) 显式空数组 -> 422 拒绝，且绝不外呼 Dify
            r_empty = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": []},
                headers=_auth_header(admin),
            )
            assert r_empty.status_code == 422
            assert outbound_calls == 0

            # 2) 省略 log_ids -> 走筛选模式成功外呼
            r_omitted = await client.post(
                "/api/ai/logs/diagnose",
                json={},
                headers=_auth_header(admin),
            )
            assert r_omitted.status_code == 200
            assert r_omitted.json()["data"]["input_stats"]["mode"] == "filter_failed"
            assert outbound_calls == 1

            # 3) 显式 null -> 走筛选模式成功外呼
            r_null = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": None},
                headers=_auth_header(admin),
            )
            assert r_null.status_code == 200
            assert r_null.json()["data"]["input_stats"]["mode"] == "filter_failed"
            assert outbound_calls == 2
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_nested_risk_reason_and_escaped_chars_strict_budget(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-03：单条日志含 4000 字 risk_paused_reason 与高比例 JSON 转义字符，在 4000 预算下严格 <= 4000 且保留核心错误。"""
    engine, factory = await _create_test_db()
    captured_payloads: list[str] = []
    try:
        admin = await _seed_admin(factory, "admin_cr03")
        async with factory() as db:
            acc = Account(
                owner_user_id=admin.id,
                name="长风控账号",
                status=AccountStatus.ACTIVE,
                is_active=True,
                risk_paused=True,
                risk_paused_reason='风控详情："\\n"' * 800,  # >4000 字且含高比例 JSON 转义字符
            )
            task = Task(
                owner_user_id=admin.id,
                name="任务" + ("长名" * 80),
                pause_keywords='关键词"\\' * 300,
                status=TaskStatus.ACTIVE,
            )
            db.add_all([acc, task])
            await db.flush()

            log = MessageLog(
                owner_user_id=admin.id,
                task_id=task.id,
                account_id=acc.id,
                message_content='消息内容"\\\n' * 400,
                bot_reply_text='回复内容"\\\n' * 400,
                status=LogStatus.FAILED,
                error_message='CRITICAL_ERR_TOKEN: "quoted\\line\n' + ('x"\\\n' * 600),
                executed_at=datetime.now(timezone.utc),
            )
            db.add(log)
            await db.commit()
            await db.refresh(log)

        cfg = _make_settings(
            DIFY_ENABLED=True,
            DIFY_BASE_URL="http://mock-dify.local/v1",
            DIFY_API_KEY="app-cr03-budget-key-123456",
            DIFY_MAX_LOGS=30,
            DIFY_MAX_CHARS=4000,
        )
        monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg)
        app.dependency_overrides[get_db_session_factory] = lambda: factory

        def _handler(req: httpx.Request) -> httpx.Response:
            body = json.loads(req.content.decode("utf-8"))
            captured_payloads.append(body["inputs"]["logs_payload"])
            return httpx.Response(
                200,
                json={
                    "workflow_run_id": "wfr_cr03",
                    "data": {"status": "succeeded", "outputs": _sample_diagnosis_dict([log.id])},
                },
            )

        real_async_client = httpx.AsyncClient

        def _patched(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(_handler)
            return real_async_client(*args, **kwargs)

        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/ai/logs/diagnose",
                json={"log_ids": [log.id]},
                headers=_auth_header(admin),
            )
            assert resp.status_code == 200
            data = resp.json()["data"]
            assert data["status"] == "ok"
            assert data["input_stats"]["truncated"] is True
            assert len(captured_payloads) == 1
            assert len(captured_payloads[0]) <= 4000
            assert data["input_stats"]["char_count"] == len(captured_payloads[0])
            assert "CRITICAL_ERR_TOKEN" in captured_payloads[0]
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr05_end_to_end_route_ac06_ac07_and_total_deadline_timeout(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-05：经 POST /api/ai/logs/diagnose 端到端实证 AC06 全部形态、AC07 降级矩阵及慢响应总时限截止。"""
    import asyncio
    import time

    engine, factory = await _create_test_db()
    try:
        admin = await _seed_admin(factory, "admin_cr05")
        async with factory() as db:
            log = MessageLog(
                owner_user_id=admin.id,
                message_content=".闭关",
                status=LogStatus.FAILED,
                error_message="Regex extract failed",
                executed_at=datetime.now(timezone.utc),
            )
            db.add(log)
            await db.commit()
            await db.refresh(log)

        secret_key = "app-cr05-secret-key-99887766"
        cfg = _make_settings(
            DIFY_ENABLED=True,
            DIFY_BASE_URL="http://mock-dify.local/v1",
            DIFY_API_KEY=secret_key,
            DIFY_TIMEOUT_SECONDS=15,
        )
        monkeypatch.setattr("app.api.ai.get_settings", lambda: cfg)
        app.dependency_overrides[get_db_session_factory] = lambda: factory

        real_async_client = httpx.AsyncClient
        sample = _sample_diagnosis_dict([log.id])

        def _install_transport(transport_obj: httpx.AsyncBaseTransport):
            def _patched(*args, **kwargs):
                kwargs["transport"] = transport_obj
                return real_async_client(*args, **kwargs)

            monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _patched)

        asgi_transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=asgi_transport, base_url="http://test") as client:
            # 1) AC06 端到端经 POST 验证 4 种输出形态
            ac06_outputs = [
                sample,
                {"result": json.dumps(sample, ensure_ascii=False)},
                {"text": f"分析如下：\n```json\n{json.dumps(sample, ensure_ascii=False)}\n```\n完毕"},
                {
                    "only": json.dumps(
                        {
                            "summary": "单条失败原因为正则未命中",
                            "root_cause_categories": "正则未命中",
                            "suspected_triggers": "核对 bot_identifier",
                            "actionable_suggestions": {"priority": "high", "action": "测试正则"},
                            "uncertainties": "需人工核对",
                        },
                        ensure_ascii=False,
                    )
                },
            ]
            for out_payload in ac06_outputs:
                _install_transport(
                    httpx.MockTransport(
                        lambda req, p=out_payload: httpx.Response(
                            200,
                            json={
                                "workflow_run_id": "wfr_ac06",
                                "data": {"status": "succeeded", "outputs": p},
                            },
                        )
                    )
                )
                r = await client.post(
                    "/api/ai/logs/diagnose",
                    json={"log_ids": [log.id]},
                    headers=_auth_header(admin),
                )
                assert r.status_code == 200
                body = r.json()
                assert body["success"] is True
                assert body["data"]["status"] == "ok"
                assert body["data"]["input_stats"]["included_count"] == 1
                assert body["data"]["result"]["summary"]
                assert len(body["data"]["result"]["actionable_suggestions"]) >= 1

            # 2) AC07 端到端经 POST 验证连接异常 / HTTP 401,429,500 / workflow_failed / 非法 JSON
            class _ErrorTransport(httpx.AsyncBaseTransport):
                def __init__(self, handler):
                    self._handler = handler

                async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                    return await self._handler(request)

            async def _conn_err(req):
                raise httpx.ConnectError("refused", request=req)

            _install_transport(_ErrorTransport(_conn_err))
            r_net = await client.post(
                "/api/ai/logs/diagnose", json={}, headers=_auth_header(admin)
            )
            assert r_net.status_code == 200
            d_net = r_net.json()["data"]
            assert d_net["status"] == "degraded"
            assert d_net["degraded_code"] == "network_error"
            assert d_net["input_stats"]["included_count"] == 1
            assert d_net["result"] is None

            for http_code in (401, 429, 500):
                _install_transport(
                    httpx.MockTransport(
                        lambda req, c=http_code: httpx.Response(
                            c, text=f"upstream err {c} {secret_key} 13812345678"
                        )
                    )
                )
                r_http = await client.post(
                    "/api/ai/logs/diagnose", json={}, headers=_auth_header(admin)
                )
                assert r_http.status_code == 200
                d_http = r_http.json()["data"]
                assert d_http["status"] == "degraded"
                assert d_http["degraded_code"] == "upstream_http_error"
                assert d_http["input_stats"]["included_count"] == 1
                assert secret_key not in r_http.text
                assert "13812345678" not in r_http.text

            _install_transport(
                httpx.MockTransport(
                    lambda req: httpx.Response(
                        200,
                        json={
                            "workflow_run_id": "wfr_fail_route",
                            "data": {"status": "failed", "error": f"bad key {secret_key}"},
                        },
                    )
                )
            )
            r_wf = await client.post("/api/ai/logs/diagnose", json={}, headers=_auth_header(admin))
            assert r_wf.status_code == 200
            assert r_wf.json()["data"]["degraded_code"] == "workflow_failed"
            assert secret_key not in r_wf.text

            _install_transport(
                httpx.MockTransport(
                    lambda req: httpx.Response(
                        200,
                        json={
                            "workflow_run_id": "wfr_plain_route",
                            "data": {
                                "status": "succeeded",
                                "outputs": {"text": f"非 JSON 输出 {secret_key} " + ("长文" * 300)},
                            },
                        },
                    )
                )
            )
            r_bad = await client.post("/api/ai/logs/diagnose", json={}, headers=_auth_header(admin))
            assert r_bad.status_code == 200
            d_bad = r_bad.json()["data"]
            assert d_bad["status"] == "degraded"
            assert d_bad["degraded_code"] == "invalid_json_output"
            assert d_bad["raw_output_preview"] is not None
            assert len(d_bad["raw_output_preview"]) <= 500
            assert secret_key not in r_bad.text

            # 3) 真实慢响应总时限截止（asyncio.timeout 截断挂起响应，而非手抛 ReadTimeout）
            class _SlowAsyncTransport(httpx.AsyncBaseTransport):
                async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                    await asyncio.sleep(2.0)
                    return httpx.Response(200, json={})

            _install_transport(_SlowAsyncTransport())
            # 通过轻量覆盖本轮 Settings 的 timeout_seconds=0.15 验证总墙钟截止
            fast_cfg = _make_settings(
                DIFY_ENABLED=True,
                DIFY_BASE_URL="http://mock-dify.local/v1",
                DIFY_API_KEY=secret_key,
            )
            object.__setattr__(fast_cfg, "DIFY_TIMEOUT_SECONDS", 0.15)
            monkeypatch.setattr("app.api.ai.get_settings", lambda: fast_cfg)

            t0 = time.monotonic()
            r_slow = await client.post("/api/ai/logs/diagnose", json={}, headers=_auth_header(admin))
            wall = time.monotonic() - t0
            assert r_slow.status_code == 200
            d_slow = r_slow.json()["data"]
            assert d_slow["status"] == "degraded"
            assert d_slow["degraded_code"] == "timeout"
            assert d_slow["input_stats"]["included_count"] == 1
            assert d_slow["result"] is None
            assert wall < 1.2
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()
