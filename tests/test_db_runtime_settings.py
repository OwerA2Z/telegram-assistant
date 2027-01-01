from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import importlib
from pathlib import Path
from zoneinfo import ZoneInfo

from httpx import ASGITransport, AsyncClient
from loguru import logger
import pytest
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_settings
from app.core.secrets_manager import bootstrap_runtime_secrets
from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.system_setting import SystemSetting
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.admin_user_service import AdminUserService
from app.services.message_engine import bind_message_engine_db_factory, message_engine
from app.services.session_store import encrypt_session
from app.services.system_setting_service import (
    SystemSettingService,
    TelegramApiCredentialError,
    TelegramApiDecryptError,
)
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import get_app_timezone
from app.utils.logger import configure_logging
from app.workers.playbook_executor import PlaybookExecutor
from app.workers.task_executor import TaskExecutor


async def _make_db_and_client():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)

    async def _override_get_db():
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    return engine, factory


@pytest.mark.asyncio
async def test_ac07_app_general_telegram_tristate_fail_closed_and_redaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """
    AC07 + CR-04：
    - /public 免鉴权仅返回 {app_name}；
    - 有 Env 时首启种子 → 修改 → 留空保原值 → 清空禁用态 → 重启不补种 → 新连接拒绝绝不回退 Env → 显式恢复 Env；
    - DB 密文损坏时 Fail-Closed 抛 TelegramApiDecryptError 不回退 Env；
    - GET/PUT/422 校验错误/审计日志全程零明文泄露；
    - 非法时区 422 零写入；时区保存后更新同步镜像。
    """
    env_hash = "envhash0123456789abcdef01234567"
    new_hash = "newhash9876543210fedcba98765432"
    bad_raw_secret = "SecretShortBad1"

    monkeypatch.setenv("TELEGRAM_API_ID", "123456")
    monkeypatch.setenv("TELEGRAM_API_HASH", env_hash)
    monkeypatch.setenv("APP_NAME", "测试修仙端")
    monkeypatch.setenv("APP_TIMEZONE", "Asia/Shanghai")
    get_settings.cache_clear()

    engine, factory = await _make_db_and_client()
    audit_logs: list[str] = []
    sink_id = logger.add(lambda msg: audit_logs.append(str(msg)), level="INFO")
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "StrongPass!123")
            await SystemSettingService.ensure_defaults(db)
            await db.commit()
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}
        telethon_manager.set_db_factory(factory)

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. /public 免鉴权仅含 app_name
            pub_resp = await client.get("/api/system-settings/public")
            assert pub_resp.status_code == 200
            assert pub_resp.json()["data"] == {"app_name": "测试修仙端"}

            # 2. GET /app-general 零明文回显
            get_resp = await client.get("/api/system-settings/app-general", headers=headers)
            assert get_resp.status_code == 200
            assert env_hash not in get_resp.text
            data = get_resp.json()["data"]
            assert data["telegram_api_id"] == 123456
            assert data["telegram_api_hash_configured"] is True
            assert data["telegram_api_hash_masked"] == "envh****4567"
            assert data["restart_required_fields"] == ["app_timezone"]

            # 3. PUT 修改值与新 api_hash，验证响应与审计日志零明文
            put_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "UTC",
                    "telegram_api_id": 654321,
                    "telegram_api_hash": new_hash,
                },
            )
            assert put_resp.status_code == 200
            assert new_hash not in put_resp.text
            assert all(new_hash not in line for line in audit_logs)
            assert put_resp.json()["data"]["telegram_api_hash_masked"] == "newh****5432"
            assert get_app_timezone() == ZoneInfo("UTC")

            # 校验 DB 中实际保存的密文不是明文且可由运行期解出
            api_id, api_hash = await SystemSettingService.get_cached_telegram_api_config(factory)
            assert (api_id, api_hash) == (654321, new_hash)

            # 4. 留空 telegram_api_hash 保持原值不变
            keep_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "UTC",
                    "telegram_api_id": 654321,
                    "telegram_api_hash": "",
                },
            )
            assert keep_resp.status_code == 200
            assert await SystemSettingService.get_cached_telegram_api_config(factory) == (
                654321,
                new_hash,
            )

            # 5. CR-04 核心：显式清空 → 模拟重启 ensure_defaults → 新连接拒绝绝不回退 Env
            clear_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "UTC",
                    "telegram_api_id": 654321,
                    "clear_telegram_api_hash": True,
                },
            )
            assert clear_resp.status_code == 200
            assert clear_resp.json()["data"]["telegram_api_hash_configured"] is False
            assert clear_resp.json()["data"]["telegram_api_hash_masked"] == ""

            # 模拟重启调用 ensure_defaults，绝不从 Env 补种覆盖清空态
            async with factory() as db:
                await SystemSettingService.ensure_defaults(db)
                await db.commit()
            SystemSettingService.invalidate_app_general_cache()

            assert await SystemSettingService.get_cached_telegram_api_config(factory) == (654321, "")

            created_clients = []
            monkeypatch.setattr(
                "app.services.telethon_client.TelegramClient",
                lambda *args, **kwargs: created_clients.append((args, kwargs)),
            )
            with pytest.raises(TelegramApiCredentialError):
                await telethon_manager.send_code("+8613800138000")
            enc_sess = encrypt_session("dummy-session")
            assert await telethon_manager.get_client(enc_sess) is None
            assert created_clients == []

            # 6. 显式恢复 Env 后才重新采纳 Env
            restore_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "UTC",
                    "telegram_api_id": 123456,
                    "restore_telegram_api_hash_from_env": True,
                },
            )
            assert restore_resp.status_code == 200
            assert env_hash not in restore_resp.text
            assert await SystemSettingService.get_cached_telegram_api_config(factory) == (
                123456,
                env_hash,
            )

            # 7. DB 密文不可解密时严格 Fail-Closed 绝不回退 Env
            async with factory() as db:
                await db.execute(
                    sa_update(SystemSetting)
                    .where(SystemSetting.key == SystemSettingService.TELEGRAM_API_HASH)
                    .values(value="gAAAAABcorrupted-unreadable-ciphertext-token")
                )
                await db.commit()
            SystemSettingService.invalidate_app_general_cache()

            with pytest.raises(TelegramApiDecryptError) as exc_info:
                await telethon_manager.send_code("+8613800138000")
            assert "corrupted-unreadable" not in str(exc_info.value)
            with pytest.raises(TelegramApiDecryptError):
                await telethon_manager.get_client(enc_sess)

            # 8. 422 非法 api_hash 与互斥操作均零明文回显；非法时区 422 零写入
            bad_hash_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "UTC",
                    "telegram_api_id": 123456,
                    "telegram_api_hash": bad_raw_secret,
                },
            )
            assert bad_hash_resp.status_code == 422
            assert bad_raw_secret not in bad_hash_resp.text

            conflict_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "UTC",
                    "telegram_api_id": 123456,
                    "telegram_api_hash": new_hash,
                    "clear_telegram_api_hash": True,
                },
            )
            assert conflict_resp.status_code == 422
            assert new_hash not in conflict_resp.text

            bad_tz_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "宗门控制台",
                    "app_timezone": "Mars/Olympus",
                    "telegram_api_id": 123456,
                },
            )
            assert bad_tz_resp.status_code == 422
            assert get_app_timezone() == ZoneInfo("UTC")

        # 9. 验证 lifespan 预热将 DB 时区注入 APScheduler
        from app.workers.scheduler import scheduler as app_scheduler
        configured_tzs: list = []
        monkeypatch.setattr(
            app_scheduler, "configure", lambda **kw: configured_tzs.append(kw.get("timezone"))
        )
        async with factory() as db:
            loaded_cfg = await SystemSettingService.get_app_general_settings(db)
        from app.services.template_renderer import set_runtime_app_timezone

        set_runtime_app_timezone(loaded_cfg.app_timezone)
        app_scheduler.configure(timezone=get_app_timezone())
        assert configured_tzs == [ZoneInfo("UTC")]
    finally:
        logger.remove(sink_id)
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac08_worker_and_playbook_validation_inflight_safety_and_regex_timeout(
    monkeypatch: pytest.MonkeyPatch,
):
    """
    AC08 + CR-03：
    - /worker 与 /playbook-engine 合法保存与跨字段/越界 422 拒绝；
    - TaskExecutor 缩租不误杀在途、增心跳续锁匹配、真实僵死任务准确回收；
    - PlaybookExecutor 缩租不误杀在途、真实僵死运行准确回收；
    - test_playbook_regex 消费 DB regex_test_timeout_seconds；
    - MessageEngine FLOOD_WAIT_MAX_SLEEP_SECONDS 热读取；
    - 空表保留模块常量 monkeypatch 兼容。
    """
    engine, factory = await _make_db_and_client()
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "StrongPass!123")
            await db.commit()
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        # 0. 空表时保留对 task_executor 模块常量的 monkeypatch 兼容
        te_mod = importlib.import_module("app.workers.task_executor")
        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(te_mod, "DISTRIBUTED_LOCK_TTL", 77)
        empty_cfg = await executor._resolve_worker_config(factory)
        assert empty_cfg["queue_lock_ttl_seconds"] == 77

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. Worker 非法跨字段（lock_ttl < hb * 3 / lease < hb * 3 / poll=0）返回 422 零写入
            for bad_payload in [
                {
                    "queue_lock_ttl_seconds": 60,
                    "queue_running_lease_seconds": 180,
                    "queue_heartbeat_interval_seconds": 30,
                    "queue_poll_interval_seconds": 1.0,
                    "queue_max_concurrency": 10,
                    "queue_shutdown_timeout_seconds": 30.0,
                    "flood_wait_max_sleep_seconds": 60,
                    "rate_limit_max_deferrals": 6,
                },
                {
                    "queue_lock_ttl_seconds": 180,
                    "queue_running_lease_seconds": 60,
                    "queue_heartbeat_interval_seconds": 30,
                    "queue_poll_interval_seconds": 1.0,
                    "queue_max_concurrency": 10,
                    "queue_shutdown_timeout_seconds": 30.0,
                    "flood_wait_max_sleep_seconds": 60,
                    "rate_limit_max_deferrals": 6,
                },
                {
                    "queue_lock_ttl_seconds": 180,
                    "queue_running_lease_seconds": 180,
                    "queue_heartbeat_interval_seconds": 30,
                    "queue_poll_interval_seconds": 0,
                    "queue_max_concurrency": 10,
                    "queue_shutdown_timeout_seconds": 30.0,
                    "flood_wait_max_sleep_seconds": 60,
                    "rate_limit_max_deferrals": 6,
                },
            ]:
                resp = await client.put("/api/system-settings/worker", headers=headers, json=bad_payload)
                assert resp.status_code == 422

            # 2. Worker 合法写入 30/180 -> 模拟在途任务 A 登记 180s 租期 -> 热缩租至 5/15
            ok_w1 = await client.put(
                "/api/system-settings/worker",
                headers=headers,
                json={
                    "queue_lock_ttl_seconds": 180,
                    "queue_running_lease_seconds": 180,
                    "queue_heartbeat_interval_seconds": 30,
                    "queue_poll_interval_seconds": 1.0,
                    "queue_max_concurrency": 10,
                    "queue_shutdown_timeout_seconds": 30.0,
                    "flood_wait_max_sleep_seconds": 42,
                    "rate_limit_max_deferrals": 3,
                },
            )
            assert ok_w1.status_code == 200

            # 验证 MessageEngine 热读取 FLOOD_WAIT_MAX_SLEEP_SECONDS
            with bind_message_engine_db_factory(factory):
                assert await message_engine._resolve_flood_wait_max_sleep_seconds() == 42

            now = datetime.now(timezone.utc)
            async with factory() as db:
                inflight_item = TaskQueueItem(
                    owner_user_id=admin.id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now - timedelta(seconds=60),
                    execution_token="tok-a",
                    heartbeat_at=now - timedelta(seconds=40),
                    started_at=now - timedelta(seconds=50),
                )
                stale_item = TaskQueueItem(
                    owner_user_id=admin.id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now - timedelta(seconds=230),
                    execution_token="tok-b",
                    heartbeat_at=now - timedelta(seconds=210),
                    started_at=now - timedelta(seconds=220),
                )
                db.add_all([inflight_item, stale_item])
                await db.commit()
                inflight_id, stale_id = inflight_item.id, stale_item.id

            # 在途任务 A 启动时绑定 180s 租期
            executor._inflight_leases[inflight_id] = 180

            # 热更新缩租：30/180 -> 5/15
            ok_w2 = await client.put(
                "/api/system-settings/worker",
                headers=headers,
                json={
                    "queue_lock_ttl_seconds": 15,
                    "queue_running_lease_seconds": 15,
                    "queue_heartbeat_interval_seconds": 5,
                    "queue_poll_interval_seconds": 0.5,
                    "queue_max_concurrency": 5,
                    "queue_shutdown_timeout_seconds": 10.0,
                    "flood_wait_max_sleep_seconds": 12,
                    "rate_limit_max_deferrals": 2,
                },
            )
            assert ok_w2.status_code == 200

            # 回收检查：在途任务 A（40s 前心跳）绝不被误杀；真僵死任务 B（210s 前）准确回收
            recovered = await executor._recover_stale_items(factory)
            assert recovered == 1
            async with factory() as db:
                a_after = await db.get(TaskQueueItem, inflight_id)
                b_after = await db.get(TaskQueueItem, stale_id)
                assert a_after.status == TaskQueueStatus.RUNNING
                assert b_after.status == TaskQueueStatus.FAILED

            # 任务 A 结束移出 _inflight_leases 后，新僵死任务 C（20s 前心跳）立即按新租期 15s 被回收
            executor._inflight_leases.pop(inflight_id, None)
            async with factory() as db:
                item_c = TaskQueueItem(
                    owner_user_id=admin.id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now - timedelta(seconds=30),
                    execution_token="tok-c",
                    heartbeat_at=now - timedelta(seconds=20),
                    started_at=now - timedelta(seconds=25),
                )
                db.add(item_c)
                await db.commit()
                c_id = item_c.id

            recovered2 = await executor._recover_stale_items(factory)
            assert recovered2 >= 1
            async with factory() as db:
                c_after = await db.get(TaskQueueItem, c_id)
                assert c_after.status == TaskQueueStatus.FAILED

            # 3. 增心跳/扩租场景（5/15 -> 30/180）：验证已启动的 _heartbeat 仍使用启动快照 TTL/心跳续锁
            renew_calls: list[tuple[int, str, int | None]] = []

            async def _fake_renew(account_id: int, lock_token: str, *, ttl: int | None = None) -> bool:
                renew_calls.append((account_id, lock_token, ttl))
                return True

            monkeypatch.setattr(executor, "renew_account_lock", _fake_renew)
            async with factory() as db:
                hb_item = TaskQueueItem(
                    owner_user_id=admin.id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now,
                    execution_token="tok-hb",
                    heartbeat_at=now,
                    started_at=now,
                )
                db.add(hb_item)
                await db.commit()
                hb_id = hb_item.id

            stop_evt = asyncio.Event()
            lost_evt = asyncio.Event()
            hb_task = asyncio.create_task(
                executor._heartbeat(
                    hb_id,
                    99,
                    "lock-tok-1",
                    stop_evt,
                    lost_evt,
                    factory,
                    "tok-hb",
                    heartbeat_interval=0.05,
                    lock_ttl=15,
                )
            )
            # 心跳运行中途热扩租到 30/180
            await client.put(
                "/api/system-settings/worker",
                headers=headers,
                json={
                    "queue_lock_ttl_seconds": 180,
                    "queue_running_lease_seconds": 180,
                    "queue_heartbeat_interval_seconds": 30,
                    "queue_poll_interval_seconds": 1.0,
                    "queue_max_concurrency": 10,
                    "queue_shutdown_timeout_seconds": 30.0,
                    "flood_wait_max_sleep_seconds": 60,
                    "rate_limit_max_deferrals": 6,
                },
            )
            await asyncio.sleep(0.14)
            stop_evt.set()
            await hb_task
            assert len(renew_calls) >= 1
            assert all(call[2] == 15 for call in renew_calls)
            assert not lost_evt.is_set()

            # 4. PlaybookEngine 跨字段 422 校验、缩租不误杀在途、真实僵死回收与 test-regex 超时透传
            bad_pb = await client.put(
                "/api/system-settings/playbook-engine",
                headers=headers,
                json={
                    "playbook_poll_interval_seconds": 2.0,
                    "playbook_heartbeat_interval_seconds": 30,
                    "playbook_running_lease_seconds": 60,  # < 30 * 3
                    "playbook_drain_timeout_seconds": 15.0,
                    "regex_test_timeout_seconds": 1.5,
                },
            )
            assert bad_pb.status_code == 422

            ok_pb = await client.put(
                "/api/system-settings/playbook-engine",
                headers=headers,
                json={
                    "playbook_poll_interval_seconds": 1.0,
                    "playbook_heartbeat_interval_seconds": 5,
                    "playbook_running_lease_seconds": 15,
                    "playbook_drain_timeout_seconds": 8.0,
                    "regex_test_timeout_seconds": 3.5,
                },
            )
            assert ok_pb.status_code == 200

            # 验证 test_playbook_regex 传入 DB regex_test_timeout_seconds=3.5
            captured_timeout: list[float] = []

            async def _fake_regex_test(*args, **kwargs):
                captured_timeout.append(kwargs.get("timeout_seconds"))
                return {
                    "matched_status": "success",
                    "extracted_vars": {},
                    "missing_vars": [],
                    "matched_keywords": [],
                    "timed_out": False,
                    "error": None,
                }

            monkeypatch.setattr("app.api.playbooks.test_regex_in_subprocess", _fake_regex_test)
            rx_resp = await client.post(
                "/api/playbooks/test-regex",
                headers=headers,
                json={"sample_text": "ok"},
            )
            assert rx_resp.status_code == 200
            assert captured_timeout == [3.5]

            # 验证 PlaybookExecutor 在途保护（缩租至 15s，在途运行 A 绑定 90s 不被误杀，真僵死 B 120s 被回收）
            pb_exec = PlaybookExecutor()
            pb_exec.set_db_factory(factory)
            async with factory() as db:
                pb_model = Playbook(
                    owner_user_id=admin.id,
                    name="pb-test",
                    code="pb_test_lease",
                )
                db.add(pb_model)
                await db.flush()
                run_a = PlaybookRun(
                    playbook_id=pb_model.id,
                    owner_user_id=admin.id,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.RUNNING,
                    execution_token="pb-tok-a",
                    heartbeat_at=now - timedelta(seconds=40),
                )
                run_b = PlaybookRun(
                    playbook_id=pb_model.id,
                    owner_user_id=admin.id,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.RUNNING,
                    execution_token="pb-tok-b",
                    heartbeat_at=now - timedelta(seconds=120),
                )
                db.add_all([run_a, run_b])
                await db.commit()
                run_a_id, run_b_id = run_a.id, run_b.id

            pb_exec._inflight_run_leases[run_a_id] = 90
            rec1 = await pb_exec.recover_stale_runs_and_locks(factory)
            assert rec1["recovered_runs"] == 1
            async with factory() as db:
                assert (await db.get(PlaybookRun, run_a_id)).status == PlaybookRunStatus.RUNNING
                assert (await db.get(PlaybookRun, run_b_id)).status == PlaybookRunStatus.FAILED

            # 运行 A 完成后，新僵死运行 C（20s 前）按新 15s 租期立即回收
            pb_exec._inflight_run_leases.pop(run_a_id, None)
            async with factory() as db:
                run_c = PlaybookRun(
                    playbook_id=pb_model.id,
                    owner_user_id=admin.id,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.RUNNING,
                    execution_token="pb-tok-c",
                    heartbeat_at=now - timedelta(seconds=20),
                )
                db.add(run_c)
                await db.commit()
                run_c_id = run_c.id
            rec2 = await pb_exec.recover_stale_runs_and_locks(factory)
            assert rec2["recovered_runs"] >= 1
            async with factory() as db:
                assert (await db.get(PlaybookRun, run_c_id)).status == PlaybookRunStatus.FAILED
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac09_logging_settings_reconfigure_no_duplicate_sinks_and_readonly_degrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """AC09：日志策略校验与热重配、不产生重复 sink、只读日志目录优雅降级仅 stdout。"""
    engine, factory = await _make_db_and_client()
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "StrongPass!123")
            await db.commit()
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        # 替换路由中 configure_logging 的默认 log_dir 为 tmp_path，避免污染仓库根
        tmp_log_dir = tmp_path / "logs"
        orig_configure = configure_logging
        called_args: list[tuple[str, int]] = []

        def _wrapped_configure(level="INFO", retention_days=30, **kwargs):
            called_args.append((level, retention_days))
            return orig_configure(
                level=level,
                retention_days=retention_days,
                log_dir=tmp_log_dir,
                enable_file_sink=True,
            )

        monkeypatch.setattr("app.api.system_settings.configure_logging", _wrapped_configure)

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            bad_level = await client.put(
                "/api/system-settings/logging",
                headers=headers,
                json={"log_level": "TRACE", "log_retention_days": 30},
            )
            assert bad_level.status_code == 422

            bad_days = await client.put(
                "/api/system-settings/logging",
                headers=headers,
                json={"log_level": "INFO", "log_retention_days": 0},
            )
            assert bad_days.status_code == 422

            ok_resp = await client.put(
                "/api/system-settings/logging",
                headers=headers,
                json={"log_level": "warning", "log_retention_days": 14},
            )
            assert ok_resp.status_code == 200
            assert ok_resp.json()["data"]["log_level"] == "WARNING"
            assert ok_resp.json()["data"]["log_retention_days"] == 14
            assert called_args == [("WARNING", 14)]

        # 多次重配不增加额外重复 sink
        r1 = orig_configure(level="INFO", retention_days=7, log_dir=tmp_log_dir)
        sinks_after_1 = len(logger._core.handlers)
        r2 = orig_configure(level="DEBUG", retention_days=15, log_dir=tmp_log_dir)
        sinks_after_2 = len(logger._core.handlers)
        assert r1["file_sink_enabled"] is True
        assert r2["file_sink_enabled"] is True
        assert sinks_after_1 == sinks_after_2

        # 只读目录优雅降级仅 stdout
        ro_dir = tmp_path / "readonly_logs"
        ro_dir.mkdir()
        ro_dir.chmod(0o555)
        try:
            r3 = orig_configure(level="INFO", retention_days=7, log_dir=ro_dir)
            assert r3["degraded"] is True
            assert r3["file_sink_enabled"] is False
            assert r3["stdout_sink_id"] is not None
        finally:
            ro_dir.chmod(0o755)
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac10_default_password_warning_lifecycle():
    """AC10：默认 admin/admin123 登录与 /me 均返回 is_default_password=true，改强密后自动变为 false。"""
    engine, factory = await _make_db_and_client()
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "admin123")
            await db.commit()

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            login_resp = await client.post(
                "/api/auth/login",
                json={"username": "admin", "password": "admin123"},
            )
            assert login_resp.status_code == 200
            login_data = login_resp.json()["data"]
            assert login_data["is_default_password"] is True
            headers = {"Authorization": f"Bearer {login_data['token']}"}

            me_resp = await client.get("/api/auth/me", headers=headers)
            assert me_resp.status_code == 200
            assert me_resp.json()["data"]["is_default_password"] is True

            # 通过管理员密码修改接口更新为强密码
            pwd_resp = await client.put(
                f"/api/admin-users/{admin.id}/password",
                headers=headers,
                json={"password": "NewStrongPassword!2026"},
            )
            assert pwd_resp.status_code == 200

            me_after = await client.get("/api/auth/me", headers=headers)
            assert me_after.status_code == 200
            assert me_after.json()["data"]["is_default_password"] is False
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac11_unauthenticated_401_and_no_secret_or_updater_write_endpoints():
    """AC11：全部新增管理端点未认证返 401 零写入；路由表无密钥或 SYSTEM_UPDATE_* 写入口。"""
    engine, factory = await _make_db_and_client()
    try:
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            for method, path, body in [
                ("GET", "/api/auth/me", None),
                ("GET", "/api/system-settings/app-general", None),
                ("PUT", "/api/system-settings/app-general", {"app_name": "x", "app_timezone": "UTC", "telegram_api_id": 0}),
                ("GET", "/api/system-settings/worker", None),
                ("PUT", "/api/system-settings/worker", {
                    "queue_lock_ttl_seconds": 180,
                    "queue_running_lease_seconds": 180,
                    "queue_heartbeat_interval_seconds": 30,
                    "queue_poll_interval_seconds": 1.0,
                    "queue_max_concurrency": 10,
                    "queue_shutdown_timeout_seconds": 30.0,
                    "flood_wait_max_sleep_seconds": 60,
                    "rate_limit_max_deferrals": 6,
                }),
                ("GET", "/api/system-settings/playbook-engine", None),
                ("PUT", "/api/system-settings/playbook-engine", {
                    "playbook_poll_interval_seconds": 2.0,
                    "playbook_heartbeat_interval_seconds": 15,
                    "playbook_running_lease_seconds": 90,
                    "playbook_drain_timeout_seconds": 15.0,
                    "regex_test_timeout_seconds": 1.5,
                }),
                ("GET", "/api/system-settings/logging", None),
                ("PUT", "/api/system-settings/logging", {"log_level": "INFO", "log_retention_days": 30}),
            ]:
                resp = await client.request(method, path, json=body)
                assert resp.status_code == 401, f"Expected 401 for {method} {path}, got {resp.status_code}"

        # 确认无任何密钥/宿主机更新器配置写路由
        write_paths = [
            route.path
            for route in app.routes
            if hasattr(route, "methods") and (set(route.methods) & {"POST", "PUT", "PATCH"})
        ]
        for forbidden_substr in ("secret-key", "secrets", "system-update-config", "updater-config"):
            assert all(forbidden_substr not in p.lower() for p in write_paths)
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_code_01_real_dispatch_hot_switch_drain_heartbeat_and_short_lock_ttl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """
    CR-CODE-01（R05/AC08）：
    1. TaskExecutor 真实经由 _dispatch_available_items → _run_queue_item 派发，自动登记在途租期并按启动快照续锁，
       运行中途热缩租不被误杀、真僵死任务被准确回收；完成后新僵死任务按新租期回收；
    2. PlaybookExecutor 真实 _execute_run 在独占锁绑定后立即启动心跳保活（早于 wait_accounts_drained），
       长排空等待期间持续刷新 heartbeat_at，巡检绝不误判僵死；
    3. 全局心跳 > 剧本短 max_lock_ttl 时，_heartbeat_run 自动夹紧续期间隔（<= lock_ttl / 3），
       且 renew_locks_by_token 续锁行数不足时立即触发 abort_event 并打断排空等待。
    """
    import json
    from app.models.account import Account, AccountStatus, AccountType
    from app.models.group import Group
    from app.services.account_lock_service import AccountLockService
    from app.workers.task_executor import ExecutionOutcome

    register_models()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cr_code_01.db'}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)

    async def _override_get_db():
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "StrongPass!123")
            acc = Account(
                owner_user_id=admin.id,
                account_type=AccountType.USER,
                name="real-dispatch-acc",
                status=AccountStatus.ACTIVE,
                is_active=True,
                session_data=encrypt_session("real-session"),
                tags_json='["vip"]',
            )
            grp = Group(
                owner_user_id=admin.id,
                name="test-group",
                chat_id=-1001234567890,
                is_active=True,
            )
            db.add_all([acc, grp])
            await db.commit()
            acc_id, grp_id = acc.id, grp.id

        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. TaskExecutor 真实派发热缩租测试
            assert (
                await client.put(
                    "/api/system-settings/worker",
                    headers=headers,
                    json={
                        "queue_lock_ttl_seconds": 180,
                        "queue_running_lease_seconds": 180,
                        "queue_heartbeat_interval_seconds": 30,
                        "queue_poll_interval_seconds": 1.0,
                        "queue_max_concurrency": 10,
                        "queue_shutdown_timeout_seconds": 30.0,
                        "flood_wait_max_sleep_seconds": 60,
                        "rate_limit_max_deferrals": 6,
                    },
                )
            ).status_code == 200

            now = datetime.now(timezone.utc)
            async with factory() as db:
                pending_a = TaskQueueItem(
                    owner_user_id=admin.id,
                    account_id=acc_id,
                    group_id=grp_id,
                    status=TaskQueueStatus.PENDING,
                    available_at=now - timedelta(seconds=1),
                    message_content="hi",
                    messages_json='[{"content":"hi","delay_after_min":0,"delay_after_max":0}]',
                )
                stale_b = TaskQueueItem(
                    owner_user_id=admin.id,
                    account_id=None,
                    group_id=grp_id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now - timedelta(seconds=230),
                    execution_token="stale-tok-b",
                    heartbeat_at=now - timedelta(seconds=210),
                    started_at=now - timedelta(seconds=220),
                )
                db.add_all([pending_a, stale_b])
                await db.commit()
                a_id, b_id = pending_a.id, stale_b.id

            t_exec = TaskExecutor()
            t_exec.set_db_factory(factory)
            acquired_ttls: list[int | None] = []
            run_entered = asyncio.Event()
            run_release = asyncio.Event()

            async def _fake_acquire(account_id: int, *, ttl: int | None = None):
                acquired_ttls.append(ttl)
                return f"lock-{account_id}"

            async def _fake_release(account_id: int, lock_token: str):
                return None

            async def _fake_renew(account_id: int, lock_token: str, *, ttl: int | None = None):
                return True

            async def _fake_run(item_id, db_factory, lock_lost_event=None, execution_state=None):
                run_entered.set()
                await run_release.wait()
                return ExecutionOutcome(success=True)

            monkeypatch.setattr(t_exec, "acquire_account_lock", _fake_acquire)
            monkeypatch.setattr(t_exec, "release_account_lock", _fake_release)
            monkeypatch.setattr(t_exec, "renew_account_lock", _fake_renew)
            monkeypatch.setattr(t_exec, "_run", _fake_run)

            # 真实派发任务 A
            await t_exec._dispatch_available_items(factory)
            await asyncio.wait_for(run_entered.wait(), timeout=2.0)

            # 确认自动以 180s 申请锁并自动登记 _inflight_leases[a_id] == 180
            assert acquired_ttls == [180]
            assert t_exec._inflight_leases.get(a_id) == 180

            # 在途期间热更新缩租 30/180 -> 5/15，并把 A 的 heartbeat_at 回拨至 40s 前
            assert (
                await client.put(
                    "/api/system-settings/worker",
                    headers=headers,
                    json={
                        "queue_lock_ttl_seconds": 15,
                        "queue_running_lease_seconds": 15,
                        "queue_heartbeat_interval_seconds": 5,
                        "queue_poll_interval_seconds": 0.5,
                        "queue_max_concurrency": 10,
                        "queue_shutdown_timeout_seconds": 10.0,
                        "flood_wait_max_sleep_seconds": 60,
                        "rate_limit_max_deferrals": 6,
                    },
                )
            ).status_code == 200
            async with factory() as db:
                await db.execute(
                    sa_update(TaskQueueItem)
                    .where(TaskQueueItem.id == a_id)
                    .values(heartbeat_at=now - timedelta(seconds=40))
                )
                await db.commit()

            # 僵死回收：在途 A 不被误杀，真僵死 B 被准确回收
            rec_count = await t_exec._recover_stale_items(factory)
            assert rec_count == 1
            async with factory() as db:
                assert (await db.get(TaskQueueItem, a_id)).status == TaskQueueStatus.RUNNING
                assert (await db.get(TaskQueueItem, b_id)).status == TaskQueueStatus.FAILED

            # 放行 A 结束后 _inflight_leases 自动清理，新僵死 C（20s 前）按新 15s 立即回收
            run_release.set()
            await asyncio.gather(*list(t_exec._running_tasks), return_exceptions=True)
            assert a_id not in t_exec._inflight_leases

            async with factory() as db:
                stale_c = TaskQueueItem(
                    owner_user_id=admin.id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now - timedelta(seconds=30),
                    execution_token="stale-tok-c",
                    heartbeat_at=now - timedelta(seconds=20),
                    started_at=now - timedelta(seconds=25),
                )
                db.add(stale_c)
                await db.commit()
                c_id = stale_c.id

            assert await t_exec._recover_stale_items(factory) >= 1
            async with factory() as db:
                assert (await db.get(TaskQueueItem, c_id)).status == TaskQueueStatus.FAILED

            # 2. PlaybookExecutor 真实 _execute_run 排空期心跳保活 + 巡检不误杀
            assert (
                await client.put(
                    "/api/system-settings/playbook-engine",
                    headers=headers,
                    json={
                        "playbook_poll_interval_seconds": 1.0,
                        "playbook_heartbeat_interval_seconds": 5,
                        "playbook_running_lease_seconds": 15,
                        "playbook_drain_timeout_seconds": 60.0,
                        "regex_test_timeout_seconds": 1.5,
                    },
                )
            ).status_code == 200

            pb_exec = PlaybookExecutor()
            pb_exec.set_db_factory(factory)

            # 注入冲突 RUNNING 队列项阻滞排空，验证锁绑定后心跳立刻启动并持续保活
            async with factory() as db:
                conflict_q = TaskQueueItem(
                    owner_user_id=admin.id,
                    account_id=acc_id,
                    group_id=grp_id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now,
                    execution_token="conflict-q-tok",
                    heartbeat_at=now,
                    started_at=now,
                )
                pb_model = Playbook(
                    owner_user_id=admin.id,
                    name="drain-keepalive-pb",
                    code="pb_drain_keepalive",
                )
                db.add_all([conflict_q, pb_model])
                await db.flush()
                snap = {
                    "group_id": grp_id,
                    "exclusive_lock": True,
                    "max_lock_ttl_seconds": 30,
                    "roles": {"main": {"selector": {"mode": "by_tags", "tags": ["vip"]}, "min_count": 1}},
                    "steps": [],
                    "on_failure_steps": [],
                    "vars": {},
                }
                pb_run = PlaybookRun(
                    playbook_id=pb_model.id,
                    owner_user_id=admin.id,
                    snapshot_json=json.dumps(snap),
                    status=PlaybookRunStatus.PENDING,
                    execution_token="pb-exec-tok-drain",
                    heartbeat_at=now - timedelta(seconds=10),
                )
                db.add(pb_run)
                await db.commit()
                conflict_q_id, pb_run_id = conflict_q.id, pb_run.id

            hb_ticks: list[datetime] = []
            orig_cond_update = pb_exec._conditional_update_run

            async def _spy_cond_update(db_factory, *, run_id, execution_token, values):
                ok = await orig_cond_update(
                    db_factory, run_id=run_id, execution_token=execution_token, values=values
                )
                if run_id == pb_run_id and "heartbeat_at" in values and len(values) == 1:
                    hb_ticks.append(values["heartbeat_at"])
                return ok

            monkeypatch.setattr(pb_exec, "_conditional_update_run", _spy_cond_update)
            # 在测试里把排空期心跳间隔缩到 0.05s 加速验证（真实路径完全相同）
            orig_resolve_pb = pb_exec._resolve_playbook_engine_config

            async def _fast_hb_resolve(db_factory=None):
                cfg = await orig_resolve_pb(db_factory)
                cfg["playbook_heartbeat_interval_seconds"] = 0.05
                return cfg

            monkeypatch.setattr(pb_exec, "_resolve_playbook_engine_config", _fast_hb_resolve)

            cancel_evt = asyncio.Event()
            run_task = asyncio.create_task(
                pb_exec._execute_run(pb_run_id, "pb-exec-tok-drain", factory, cancel_evt)
            )
            # 等待排空期间心跳至少刷新 2 次，证明心跳确实早于 wait_accounts_drained 启动
            for _ in range(40):
                if len(hb_ticks) >= 2:
                    break
                await asyncio.sleep(0.03)
            assert len(hb_ticks) >= 2, "心跳未在 wait_accounts_drained 排空阶段启动保活"
            assert pb_exec._inflight_run_leases.get(pb_run_id) == 15

            # 排空中途执行巡检：运行仍处于 LOCKING 且心跳持续刷新，绝不被误杀
            rec_pb = await pb_exec.recover_stale_runs_and_locks(factory)
            assert rec_pb["recovered_runs"] == 0

            # 释放冲突队列项，剧本顺利完成排空并收口 COMPLETED
            async with factory() as db:
                await db.execute(
                    sa_update(TaskQueueItem)
                    .where(TaskQueueItem.id == conflict_q_id)
                    .values(status=TaskQueueStatus.COMPLETED)
                )
                await db.commit()
            await asyncio.wait_for(run_task, timeout=3.0)
            async with factory() as db:
                assert (await db.get(PlaybookRun, pb_run_id)).status == PlaybookRunStatus.COMPLETED
            assert pb_run_id not in pb_exec._inflight_run_leases

            # 3. 短锁 TTL 夹紧续期间隔 + renew_locks_by_token 行数不足立即触发 abort_event 并中止排空
            sleep_intervals_seen: list[float] = []
            orig_sleep = pb_exec._interruptible_sleep

            async def _record_sleep(seconds, *events):
                sleep_intervals_seen.append(float(seconds))
                return await orig_sleep(0.03, *events)

            monkeypatch.setattr(pb_exec, "_interruptible_sleep", _record_sleep)
            # 模拟续锁返回 0 行（锁丢失）
            monkeypatch.setattr(AccountLockService, "renew_locks_by_token", staticmethod(lambda db, tok, ttl: asyncio.sleep(0, result=0)))

            async with factory() as db:
                conflict_q2 = TaskQueueItem(
                    owner_user_id=admin.id,
                    account_id=acc_id,
                    group_id=grp_id,
                    status=TaskQueueStatus.RUNNING,
                    available_at=now,
                    execution_token="conflict-q-tok-2",
                    heartbeat_at=now,
                    started_at=now,
                )
                # 剧本 max_lock_ttl=30，而全局心跳改为 30s -> 续期间隔应夹紧到 <= 30 / 3 = 10s
                snap2 = {
                    "group_id": grp_id,
                    "exclusive_lock": True,
                    "max_lock_ttl_seconds": 30,
                    "roles": {"main": {"selector": {"mode": "by_tags", "tags": ["vip"]}, "min_count": 1}},
                    "steps": [],
                    "on_failure_steps": [],
                    "vars": {},
                }
                pb_run2 = PlaybookRun(
                    playbook_id=pb_model.id,
                    owner_user_id=admin.id,
                    snapshot_json=json.dumps(snap2),
                    status=PlaybookRunStatus.PENDING,
                    execution_token="pb-exec-tok-short-ttl",
                    heartbeat_at=now,
                )
                db.add_all([conflict_q2, pb_run2])
                await db.commit()
                pb_run2_id = pb_run2.id

            async def _high_hb_resolve(db_factory=None):
                return {
                    "playbook_poll_interval_seconds": 1.0,
                    "playbook_heartbeat_interval_seconds": 30,
                    "playbook_running_lease_seconds": 180,
                    "playbook_drain_timeout_seconds": 60.0,
                    "regex_test_timeout_seconds": 1.5,
                }

            monkeypatch.setattr(pb_exec, "_resolve_playbook_engine_config", _high_hb_resolve)
            await asyncio.wait_for(
                pb_exec._execute_run(pb_run2_id, "pb-exec-tok-short-ttl", factory, asyncio.Event()),
                timeout=3.0,
            )
            # 确认虽然全局心跳 30s，但实际夹紧到了 max_lock_ttl/3 = 10.0s
            assert sleep_intervals_seen and sleep_intervals_seen[0] <= 10.0
            # 确认续锁行数不足立即触发 abort_event 打断 60s 排空并收口为 FAILED
            async with factory() as db:
                run2_after = await db.get(PlaybookRun, pb_run2_id)
                assert run2_after.status == PlaybookRunStatus.FAILED
                assert "丢失" in (run2_after.error_message or "")
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_code_02_sensitive_endpoint_422_redacts_array_nested_and_raw_body():
    """CR-CODE-02：敏感端点提交数组/深层嵌套/非 JSON 原始体均 422 且零明文回显，同时旧接口 422 回归正常。"""
    engine, factory = await _make_db_and_client()
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "StrongPass!123")
            await db.commit()
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 对象数组 body 级 422 零明文
            arr_secret = "ARRAY_LEAK_GUARD_SECRET_999"
            r_arr = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json=[{"telegram_api_hash": arr_secret}],
            )
            assert r_arr.status_code == 422
            assert arr_secret not in r_arr.text
            assert all("input" not in err and "ctx" not in err for err in r_arr.json()["detail"])

            # 2. 嵌套对象/列表字段 422 零明文
            nested_secret = "NESTED_LEAK_GUARD_SECRET_888"
            r_nested = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "ok",
                    "app_timezone": "UTC",
                    "telegram_api_id": 123,
                    "telegram_api_hash": {"nested": [nested_secret]},
                },
            )
            assert r_nested.status_code == 422
            assert nested_secret not in r_nested.text

            # 3. 非 JSON 原始文本 422 零明文
            raw_secret = "RAW_NON_JSON_SECRET_777"
            r_raw = await client.put(
                "/api/system-settings/app-general",
                headers={**headers, "Content-Type": "application/json"},
                content=f"{{invalid_json: {raw_secret}".encode("utf-8"),
            )
            assert r_raw.status_code == 422
            assert raw_secret not in r_raw.text

            # 4. 旧接口回归：/worker 与 /rate-limit 仍正常返回 422
            r_old_rl = await client.put(
                "/api/system-settings/rate-limit",
                headers=headers,
                json={
                    "enabled": True,
                    "global_limit": -1,
                    "account_limit": 10,
                    "group_limit": 5,
                    "window_seconds": 60,
                },
            )
            assert r_old_rl.status_code == 422
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_code_03_post_commit_audit_under_high_log_level_and_empty_env_restore_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """
    CR-CODE-03 + 建议项：
    1. commit() 失败回滚时绝不输出成功审计日志，且不刷新缓存/时区；
    2. 日志级别为 ERROR 时，普通 INFO 被过滤，但敏感配置提交后的 [AUDIT] 脱敏日志仍完整写入受控文件日志；
    3. 环境变量无 TELEGRAM_API_HASH 时，显式从环境变量恢复返回 400 拒绝并保留数据库原值。
    """
    monkeypatch.setenv("TELEGRAM_API_HASH", "")
    get_settings.cache_clear()
    engine, factory = await _make_db_and_client()
    tmp_log_dir = tmp_path / "audit_logs"
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "admin", "StrongPass!123")
            await db.commit()
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        # 切到 ERROR 级别（验证高阈值过滤普通 INFO，但放行 [AUDIT]）
        configure_logging(level="ERROR", retention_days=7, log_dir=tmp_log_dir)
        logger.info("ORDINARY_INFO_SHOULD_BE_FILTERED")

        # 场景 A：提交失败回滚 -> 零审计日志输出
        async def _failing_commit_get_db():
            async with factory() as session:
                async def _boom():
                    raise RuntimeError("simulated db commit failure")
                session.commit = _boom  # type: ignore[method-assign]
                yield session

        app.dependency_overrides[get_db] = _failing_commit_get_db
        transport = ASGITransport(app=app, raise_app_exceptions=False)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            fail_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "失败不应审计",
                    "app_timezone": "UTC",
                    "telegram_api_id": 999,
                    "telegram_api_hash": "failcommit1234567890abcdef123456",
                },
            )
            assert fail_resp.status_code == 500

        log_files = list(tmp_log_dir.glob("app_*.log"))
        assert log_files
        content_after_fail = "\n".join(p.read_text(encoding="utf-8") for p in log_files)
        assert "ORDINARY_INFO_SHOULD_BE_FILTERED" not in content_after_fail
        assert "[AUDIT]" not in content_after_fail
        assert "failcommit1234567890abcdef123456" not in content_after_fail

        # 场景 B：恢复正常 commit -> 在 ERROR 日志级别下成功提交必须落盘脱敏 [AUDIT]
        async def _ok_get_db():
            async with factory() as session:
                try:
                    yield session
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise

        app.dependency_overrides[get_db] = _ok_get_db
        saved_secret = "auditsecret0123456789abcdef01234"
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            ok_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "高阈值审计端",
                    "app_timezone": "UTC",
                    "telegram_api_id": 888,
                    "telegram_api_hash": saved_secret,
                },
            )
            assert ok_resp.status_code == 200

            # 场景 C（复核建议）：无 Env TELEGRAM_API_HASH 时拒绝恢复且保留 DB 原值
            restore_empty_resp = await client.put(
                "/api/system-settings/app-general",
                headers=headers,
                json={
                    "app_name": "高阈值审计端",
                    "app_timezone": "UTC",
                    "telegram_api_id": 888,
                    "restore_telegram_api_hash_from_env": True,
                },
            )
            assert restore_empty_resp.status_code == 400
            assert await SystemSettingService.get_cached_telegram_api_config(factory) == (
                888,
                saved_secret,
            )

        content_after_ok = "\n".join(p.read_text(encoding="utf-8") for p in tmp_log_dir.glob("app_*.log"))
        assert "ORDINARY_INFO_SHOULD_BE_FILTERED" not in content_after_ok
        assert "[AUDIT]" in content_after_ok
        assert "audi****1234" in content_after_ok
        assert saved_secret not in content_after_ok
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_code_04_real_prepare_database_and_lifespan_entry_assertions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """
    CR-CODE-04（R04/R07/R10/AC07、AC10）：
    走真实 prepare_database() 与真实 app.main.lifespan(app) 入口断言：
    1. 首次空库 prepare_database() 真实输出默认弱密码告警并从 Env 种子化 telegram_api_hash；
    2. 显式清空 telegram_api_hash 后再次真实运行 prepare_database() 模拟重启，确认绝不回弹补种且新连接被拒；
    3. 修改为强密码后再运行 prepare_database() 不再输出弱密码告警；
    4. 真实进入 lifespan(app) 验证 ensure_runtime_secrets_ready()、DB 时区注入 scheduler.configure、
       日志热配置与全部消费端 db_factory 绑定。
    """
    import app.db.bootstrap as bootstrap_mod
    import app.main as main_mod
    from app.schemas.system_setting import AppGeneralSettingsUpdate, LoggingSettingsUpdate
    from app.workers.scheduler import scheduler as app_scheduler

    db_file = tmp_path / "real_entry.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    factory = async_sessionmaker(engine, expire_on_commit=False)

    env_hash = "realentryhash0123456789abcdef123"
    monkeypatch.setenv("TELEGRAM_API_ID", "778899")
    monkeypatch.setenv("TELEGRAM_API_HASH", env_hash)
    monkeypatch.setenv("ADMIN_USERNAME", "admin")
    monkeypatch.setenv("ADMIN_PASSWORD", "admin123")
    monkeypatch.setenv("SKIP_STARTUP_DB_PREPARE", "true")
    get_settings.cache_clear()

    monkeypatch.setattr(bootstrap_mod, "engine", engine)
    monkeypatch.setattr(bootstrap_mod, "async_session_factory", factory)
    monkeypatch.setattr(main_mod, "engine", engine)
    monkeypatch.setattr(main_mod, "async_session_factory", factory)

    captured_warnings: list[str] = []
    warn_sink = logger.add(lambda msg: captured_warnings.append(str(msg)), level="WARNING")
    try:
        # 1. 首次空库真实 prepare_database() -> 必须输出弱密码告警并种子化 Env
        await bootstrap_mod.prepare_database()
        assert any("默认弱密码" in line for line in captured_warnings)
        assert await SystemSettingService.get_cached_telegram_api_config(factory) == (
            778899,
            env_hash,
        )

        # 2. 显式清空 telegram_api_hash + 改强密码 + 改 DB 时区/日志级别
        async with factory() as db:
            await SystemSettingService.update_app_general_settings(
                db,
                AppGeneralSettingsUpdate(
                    app_name="真入口验收端",
                    app_timezone="UTC",
                    telegram_api_id=778899,
                    clear_telegram_api_hash=True,
                ),
            )
            await SystemSettingService.update_logging_settings(
                db, LoggingSettingsUpdate(log_level="WARNING", log_retention_days=14)
            )
            admin = await AdminUserService.get_by_username(db, "admin")
            await AdminUserService.set_password(db, admin.id, "SuperStrong!2026")
            await db.commit()
        SystemSettingService.invalidate_all_caches()

        # 3. 再次真实调用 prepare_database() 模拟容器重启 -> 清空态绝不回弹，且不再打弱密码告警
        captured_warnings.clear()
        await bootstrap_mod.prepare_database()
        assert not any("默认弱密码" in line for line in captured_warnings)
        SystemSettingService.invalidate_all_caches()
        assert await SystemSettingService.get_cached_telegram_api_config(factory) == (778899, "")
        telethon_manager.set_db_factory(factory)
        with pytest.raises(TelegramApiCredentialError):
            await telethon_manager.send_code("+8613800138000")

        # 4. 真实进入 app.main.lifespan(app) 验证全部预热与绑定
        configured_tzs: list = []
        configured_logs: list[tuple[str, int]] = []
        secrets_ready_called: list[bool] = []

        orig_ensure = main_mod.ensure_runtime_secrets_ready

        def _spy_ensure():
            secrets_ready_called.append(True)
            return orig_ensure()

        monkeypatch.setattr(main_mod, "ensure_runtime_secrets_ready", _spy_ensure)
        monkeypatch.setattr(
            app_scheduler, "configure", lambda **kw: configured_tzs.append(kw.get("timezone"))
        )
        monkeypatch.setattr(
            main_mod,
            "configure_logging",
            lambda level="INFO", retention_days=30, **kw: configured_logs.append(
                (level, retention_days)
            ),
        )
        monkeypatch.setattr(
            main_mod.system_update_service,
            "reconcile_startup_maintenance",
            lambda: asyncio.sleep(0),
        )
        monkeypatch.setattr(main_mod.system_update_service, "shutdown", lambda: asyncio.sleep(0))
        monkeypatch.setattr(main_mod.task_executor, "start_worker", lambda: None)
        monkeypatch.setattr(main_mod.task_executor, "stop_worker", lambda: asyncio.sleep(0))
        monkeypatch.setattr(main_mod.playbook_executor, "start_worker", lambda: None)
        monkeypatch.setattr(main_mod.playbook_executor, "stop_worker", lambda: asyncio.sleep(0))
        monkeypatch.setattr(main_mod, "start_scheduler", lambda: None)
        monkeypatch.setattr(main_mod, "shutdown_scheduler", lambda: None)
        monkeypatch.setattr(main_mod, "_load_active_tasks", lambda: asyncio.sleep(0))
        monkeypatch.setattr(main_mod, "_load_active_playbooks", lambda: asyncio.sleep(0))
        monkeypatch.setattr(main_mod.redis, "close", lambda: asyncio.sleep(0))

        async with main_mod.lifespan(app):
            assert secrets_ready_called == [True]
            assert configured_tzs == [ZoneInfo("UTC")]
            assert configured_logs == [("WARNING", 14)]
            assert get_app_timezone() == ZoneInfo("UTC")
            assert telethon_manager._db_factory is factory
            assert main_mod.task_executor._db_factory is factory
            assert main_mod.playbook_executor._db_factory is factory
            assert main_mod.message_engine._db_factory is factory
    finally:
        logger.remove(warn_sink)
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac01_ac03_playbook_member_delay_settings_compat_validation_and_list_capacity(
    monkeypatch: pytest.MonkeyPatch,
):
    """
    AC01 & AC03：
    1) 空表 GET /api/system-settings/playbook-engine 零写入返回默认 scale=1.0 / max=0.0；
    2) 合法 7 字段 PUT 持久化并立即失效缓存；
    3) 旧版 5 字段 PUT 返回 200 且保留已保存的 scale/max 不被覆盖；
    4) 越界与非法值（负数、>5、>60、bool、NaN）返回 422；
    5) DB 脏值安全回退 env 默认；
    6) GET /api/playbooks 的 capacity_check 同步反映 DB 全局错峰倍率/上限。
    """
    import json
    from sqlalchemy import select

    SystemSettingService.invalidate_playbook_engine_cache()
    engine, factory = await _make_db_and_client()
    try:
        async with factory() as db:
            await bootstrap_runtime_secrets(db)
            admin = await AdminUserService.create(db, "pb_delay_admin", "StrongPass!123")
            await db.commit()
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            # 1) 空表只读 GET -> 零写入返回默认 1.0 / 0.0
            r_get = await client.get("/api/system-settings/playbook-engine", headers=headers)
            assert r_get.status_code == 200
            d0 = r_get.json()["data"]
            assert d0["playbook_member_delay_scale"] == 1.0
            assert d0["playbook_member_delay_max_seconds"] == 0.0
            assert d0["env_defaults"]["playbook_member_delay_scale"] == 1.0
            assert d0["env_defaults"]["playbook_member_delay_max_seconds"] == 0.0
            async with factory() as db:
                rows_cnt = len((await db.execute(select(SystemSetting))).scalars().all())
                assert rows_cnt == 0

            # 2) 合法 7 字段 PUT 持久化并立即失效缓存
            cached_before = await SystemSettingService.get_cached_playbook_engine_config(factory)
            assert cached_before.playbook_member_delay_scale == 1.0

            r_put7 = await client.put(
                "/api/system-settings/playbook-engine",
                headers=headers,
                json={
                    "playbook_poll_interval_seconds": 2.0,
                    "playbook_heartbeat_interval_seconds": 15,
                    "playbook_running_lease_seconds": 90,
                    "playbook_drain_timeout_seconds": 30.0,
                    "regex_test_timeout_seconds": 1.5,
                    "playbook_member_delay_scale": 0.5,
                    "playbook_member_delay_max_seconds": 1.2,
                },
            )
            assert r_put7.status_code == 200
            d7 = r_put7.json()["data"]
            assert d7["playbook_member_delay_scale"] == 0.5
            assert d7["playbook_member_delay_max_seconds"] == 1.2
            cached_after = await SystemSettingService.get_cached_playbook_engine_config(factory)
            assert cached_after.playbook_member_delay_scale == 0.5
            assert cached_after.playbook_member_delay_max_seconds == 1.2

            # 3) 旧版 5 字段 PUT 保持向后兼容，返回 200 且保留已保存的 scale=0.5 / max=1.2
            r_put5 = await client.put(
                "/api/system-settings/playbook-engine",
                headers=headers,
                json={
                    "playbook_poll_interval_seconds": 3.0,
                    "playbook_heartbeat_interval_seconds": 15,
                    "playbook_running_lease_seconds": 90,
                    "playbook_drain_timeout_seconds": 25.0,
                    "regex_test_timeout_seconds": 2.0,
                },
            )
            assert r_put5.status_code == 200
            d5 = r_put5.json()["data"]
            assert d5["playbook_poll_interval_seconds"] == 3.0
            assert d5["playbook_member_delay_scale"] == 0.5
            assert d5["playbook_member_delay_max_seconds"] == 1.2

            # 4) 越界与非法值（scale=-0.1/5.1/True, max=-1/61/True, 字符串/NaN）返回 422
            base_payload = {
                "playbook_poll_interval_seconds": 2.0,
                "playbook_heartbeat_interval_seconds": 15,
                "playbook_running_lease_seconds": 90,
                "playbook_drain_timeout_seconds": 30.0,
                "regex_test_timeout_seconds": 1.5,
            }
            for bad_patch in (
                {"playbook_member_delay_scale": -0.1},
                {"playbook_member_delay_scale": 5.1},
                {"playbook_member_delay_scale": True},
                {"playbook_member_delay_scale": "0.5"},
                {"playbook_member_delay_max_seconds": -1.0},
                {"playbook_member_delay_max_seconds": 61.0},
                {"playbook_member_delay_max_seconds": False},
            ):
                resp_bad = await client.put(
                    "/api/system-settings/playbook-engine",
                    headers=headers,
                    json={**base_payload, **bad_patch},
                )
                assert resp_bad.status_code == 422, f"Expected 422 for {bad_patch}"

            # 校验 NaN 拒收（直接通过 Schema 验证，避免 json.dumps 非标准 NaN）
            from pydantic import ValidationError
            from app.schemas.system_setting import PlaybookEngineSettingsUpdate

            with pytest.raises(ValidationError):
                PlaybookEngineSettingsUpdate(
                    **base_payload, playbook_member_delay_scale=float("nan")
                )
            with pytest.raises(ValidationError):
                PlaybookEngineSettingsUpdate(
                    **base_payload, playbook_member_delay_max_seconds=float("inf")
                )

            # 5) DB 脏值（含非数字、下越界与 CR-01 上越界 5.1 / 61）均严格回退 env 默认，绝不 clamp
            async with factory() as db:
                for k, bad_v in (
                    (SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE, "not-a-float"),
                    (SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS, "-99"),
                ):
                    row = await db.get(SystemSetting, k)
                    assert row is not None
                    row.value = bad_v
                await db.commit()
            SystemSettingService.invalidate_playbook_engine_cache()
            r_dirty = await client.get("/api/system-settings/playbook-engine", headers=headers)
            assert r_dirty.status_code == 200
            assert r_dirty.json()["data"]["playbook_member_delay_scale"] == 1.0
            assert r_dirty.json()["data"]["playbook_member_delay_max_seconds"] == 0.0

            # CR-01 上越界 DB 脏值（5.1 / 61）在默认 env 下回退 1.0 / 0.0（绝非 clamp 5.0 / 60.0）
            async with factory() as db:
                for k, bad_v in (
                    (SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE, "5.1"),
                    (SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS, "61"),
                ):
                    row = await db.get(SystemSetting, k)
                    assert row is not None
                    row.value = bad_v
                await db.commit()
            SystemSettingService.invalidate_playbook_engine_cache()
            r_dirty_high = await client.get("/api/system-settings/playbook-engine", headers=headers)
            assert r_dirty_high.status_code == 200
            assert r_dirty_high.json()["data"]["playbook_member_delay_scale"] == 1.0
            assert r_dirty_high.json()["data"]["playbook_member_delay_max_seconds"] == 0.0

            # 在自定义合法 env（0.7 / 2.5）下，上越界 DB 脏值同样精确回退自定义 env 默认
            from types import SimpleNamespace
            from app.services import playbook_service as pb_svc_mod
            from app.services import system_setting_service as ss_mod
            from app.workers import playbook_executor as pe_mod

            custom_env = SimpleNamespace(
                PLAYBOOK_POLL_INTERVAL_SECONDS=2.0,
                PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS=15,
                PLAYBOOK_RUNNING_LEASE_SECONDS=90,
                PLAYBOOK_DRAIN_TIMEOUT_SECONDS=30.0,
                REGEX_TEST_TIMEOUT_SECONDS=1.5,
                PLAYBOOK_MEMBER_DELAY_SCALE=0.7,
                PLAYBOOK_MEMBER_DELAY_MAX_SECONDS=2.5,
                GLOBAL_RATE_LIMIT=30,
                ACCOUNT_RATE_LIMIT=15,
                GROUP_RATE_LIMIT=5,
                RATE_WINDOW_SECONDS=60,
            )
            with monkeypatch.context() as mp:
                mp.setattr(ss_mod, "get_settings", lambda: custom_env)
                mp.setattr(pb_svc_mod, "get_settings", lambda: custom_env)
                mp.setattr(pe_mod, "get_settings", lambda: custom_env)
                SystemSettingService.invalidate_playbook_engine_cache()
                r_dirty_custom = await client.get(
                    "/api/system-settings/playbook-engine", headers=headers
                )
                assert r_dirty_custom.status_code == 200
                assert r_dirty_custom.json()["data"]["playbook_member_delay_scale"] == 0.7
                assert r_dirty_custom.json()["data"]["playbook_member_delay_max_seconds"] == 2.5
                pb_exec_custom = PlaybookExecutor()
                pb_exec_custom.set_db_factory(factory)
                resolved_custom = await pb_exec_custom._resolve_playbook_engine_config(factory)
                assert resolved_custom["playbook_member_delay_scale"] == 0.7
                assert resolved_custom["playbook_member_delay_max_seconds"] == 2.5
            SystemSettingService.invalidate_playbook_engine_cache()

            # 6) AC03：GET /api/playbooks 的 capacity_check 随 DB 错峰倍率实时变化，且缺键非法 env 三端一致
            async with factory() as db:
                pb_cap = Playbook(
                    owner_user_id=admin.id,
                    code="pb_delay_cap_sync",
                    name="错峰容量同步测试",
                    roles_json=json.dumps(
                        {
                            "members": {
                                "selector": {"mode": "explicit", "account_ids": [1, 2, 3]},
                                "min_count": 3,
                            }
                        }
                    ),
                    steps_json=json.dumps(
                        [
                            {
                                "id": "spaced_send",
                                "type": "send_command",
                                "target_role": "members",
                                "execution_mode": "sequential",
                                "command": ".测试",
                                "delay_between_members": [40.0, 40.0],
                            }
                        ]
                    ),
                )
                db.add(pb_cap)
                await db.commit()

            # 默认 scale=1.0 时 3 个号间隔 40s，60s 窗内峰值仅 2 条
            r_list_default = await client.get("/api/playbooks", headers=headers)
            assert r_list_default.status_code == 200
            item_default = next(
                it for it in r_list_default.json()["data"]["items"] if it["code"] == "pb_delay_cap_sync"
            )
            assert item_default["capacity_check"]["estimated_peak_group_messages"] == 2

            # 将全局倍率下调至 0.1（间隔变为 4s），60s 窗内 3 个号全部落入窗内 -> 峰值升至 3 条
            r_fast = await client.put(
                "/api/system-settings/playbook-engine",
                headers=headers,
                json={
                    **base_payload,
                    "playbook_member_delay_scale": 0.1,
                    "playbook_member_delay_max_seconds": 0.0,
                },
            )
            assert r_fast.status_code == 200
            r_list_fast = await client.get("/api/playbooks", headers=headers)
            assert r_list_fast.status_code == 200
            item_fast = next(
                it for it in r_list_fast.json()["data"]["items"] if it["code"] == "pb_delay_cap_sync"
            )
            assert item_fast["capacity_check"]["estimated_peak_group_messages"] == 3

            # CR-01：删除 DB 新键 + 注入非法 env（负倍率 -1.0 / 超上限 5.1 / max=61.0），
            # GET /api/system-settings/playbook-engine、GET /api/playbooks 预检与执行器三者全部回退 (1.0, 0.0)
            from sqlalchemy import delete as sa_delete

            async with factory() as db:
                await db.execute(
                    sa_delete(SystemSetting).where(
                        SystemSetting.key.in_(
                            (
                                SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE,
                                SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
                            )
                        )
                    )
                )
                await db.commit()

            for bad_scale, bad_max in ((-1.0, 61.0), (5.1, -2.0)):
                invalid_env = SimpleNamespace(
                    PLAYBOOK_POLL_INTERVAL_SECONDS=2.0,
                    PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS=15,
                    PLAYBOOK_RUNNING_LEASE_SECONDS=90,
                    PLAYBOOK_DRAIN_TIMEOUT_SECONDS=30.0,
                    REGEX_TEST_TIMEOUT_SECONDS=1.5,
                    PLAYBOOK_MEMBER_DELAY_SCALE=bad_scale,
                    PLAYBOOK_MEMBER_DELAY_MAX_SECONDS=bad_max,
                    GLOBAL_RATE_LIMIT=30,
                    ACCOUNT_RATE_LIMIT=15,
                    GROUP_RATE_LIMIT=5,
                    RATE_WINDOW_SECONDS=60,
                )
                with monkeypatch.context() as mp:
                    mp.setattr(ss_mod, "get_settings", lambda: invalid_env)
                    mp.setattr(pb_svc_mod, "get_settings", lambda: invalid_env)
                    mp.setattr(pe_mod, "get_settings", lambda: invalid_env)
                    SystemSettingService.invalidate_playbook_engine_cache()

                    r_inv_get = await client.get(
                        "/api/system-settings/playbook-engine", headers=headers
                    )
                    assert r_inv_get.status_code == 200
                    assert r_inv_get.json()["data"]["playbook_member_delay_scale"] == 1.0
                    assert r_inv_get.json()["data"]["playbook_member_delay_max_seconds"] == 0.0

                    r_inv_list = await client.get("/api/playbooks", headers=headers)
                    assert r_inv_list.status_code == 200
                    inv_item = next(
                        it
                        for it in r_inv_list.json()["data"]["items"]
                        if it["code"] == "pb_delay_cap_sync"
                    )
                    # 回退 1.0 -> 40s 间隔 60s 窗峰值仍为 2（绝不退化为 0 间隔的 3）
                    assert inv_item["capacity_check"]["estimated_peak_group_messages"] == 2

                    pb_exec_inv = PlaybookExecutor()
                    pb_exec_inv.set_db_factory(factory)
                    resolved_inv = await pb_exec_inv._resolve_playbook_engine_config(factory)
                    assert resolved_inv["playbook_member_delay_scale"] == 1.0
                    assert resolved_inv["playbook_member_delay_max_seconds"] == 0.0
    finally:
        app.dependency_overrides.clear()
        SystemSettingService.invalidate_playbook_engine_cache()
        await engine.dispose()

