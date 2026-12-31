from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from loguru import logger
import pytest
from sqlalchemy import select, update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import Settings, get_settings
from app.core.secrets_manager import bootstrap_runtime_secrets
from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.session import get_db, get_db_session_factory
from app.main import app
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.system_setting import SystemSetting
from app.services.admin_user_service import AdminUserService
from app.services.dify_client import (
    DifyClient,
    normalize_dify_base_url,
    validate_and_normalize_dify_base_url,
)
from app.services.session_store import decrypt_secret
from app.services.system_setting_service import SystemSettingService


class _TrackingSessionFactory:
    """包装 async_sessionmaker，追踪活跃 DB Session 数以实证外呼期间零持锁。"""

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


async def _create_test_env():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    tracker = _TrackingSessionFactory(factory)

    async def _override_get_db():
        async with factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_db_session_factory] = lambda: tracker

    async with factory() as db:
        await bootstrap_runtime_secrets(db)
        admin = await AdminUserService.create(db, "admin", "StrongPass!123")
        inactive = AdminUser(
            username="disabled_admin",
            password_hash="hashed",
            is_active=False,
        )
        db.add(inactive)
        await db.commit()
        await db.refresh(inactive)

    return engine, factory, tracker, admin, inactive


def _auth_header(user: AdminUser) -> dict[str, str]:
    token = create_access_token({"sub": user.username, "uid": user.id})
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.asyncio
async def test_ac01_lazy_persistence_env_fallback_save_encrypt_audit_and_instant_effect(
    monkeypatch: pytest.MonkeyPatch,
):
    """AC01 + D1：空库不预种保持 .env 动态兜底；保存后加密存库、脱敏回显、commit 后写审计并零重启即时生效。"""
    env_key = "app-env-default-key-9999"
    db_key = "app-db-new-secret-key-8888"

    monkeypatch.setenv("DIFY_ENABLED", "false")
    monkeypatch.setenv("DIFY_BASE_URL", "http://127.0.0.1:18088")
    monkeypatch.setenv("DIFY_API_KEY", env_key)
    monkeypatch.setenv("DIFY_TIMEOUT_SECONDS", "50")
    monkeypatch.setenv("DIFY_MAX_LOGS", "25")
    monkeypatch.setenv("DIFY_MAX_CHARS", "20000")
    get_settings.cache_clear()

    engine, factory, _tracker, admin, _inactive = await _create_test_env()
    audit_logs: list[str] = []
    sink_id = logger.add(lambda msg: audit_logs.append(str(msg)), level="INFO")
    try:
        # 1. 启动 ensure_defaults 不预种 dify_*（保持惰性落库）
        async with factory() as db:
            await SystemSettingService.ensure_defaults(db)
            await db.commit()
            rows = (
                await db.execute(
                    select(SystemSetting).where(
                        SystemSetting.key.in_(SystemSettingService.AI_DIAGNOSIS_KEYS)
                    )
                )
            ).scalars().all()
            assert rows == []

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            # 2. GET /ai-diagnosis 读取 .env 默认值且零写入、零明文
            r_get = await client.get("/api/system-settings/ai-diagnosis", headers=headers)
            assert r_get.status_code == 200
            assert env_key not in r_get.text
            data = r_get.json()["data"]
            assert data["source"] == "env"
            assert data["dify_enabled"] is False
            assert data["dify_base_url"] == "http://127.0.0.1:18088/v1"
            assert data["has_api_key"] is True
            assert data["api_key_masked"] == "app-****9999"
            assert data["api_key_decrypt_error"] is False
            assert data["configured"] is True
            assert data["dify_timeout_seconds"] == 50
            assert data["dify_max_logs"] == 25
            assert data["dify_max_chars"] == 20000
            assert data["env_defaults"]["has_api_key"] is True

            # 仍保持 0 行写入
            async with factory() as db:
                rows_after_get = (
                    await db.execute(
                        select(SystemSetting).where(
                            SystemSetting.key.in_(SystemSettingService.AI_DIAGNOSIS_KEYS)
                        )
                    )
                ).scalars().all()
                assert rows_after_get == []

            # 3. GET /api/ai/status 同步反映 .env 兜底
            r_status_env = await client.get("/api/ai/status", headers=headers)
            assert r_status_env.status_code == 200
            assert env_key not in r_status_env.text
            assert r_status_env.json()["data"] == {
                "enabled": False,
                "configured": True,
                "provider": "dify",
                "timeout_seconds": 50,
                "max_logs": 25,
                "max_chars": 20000,
            }

            # 4. PUT 保存新配置，验证加密存库、掩码回显、脱敏审计与 /api/ai/status 零重启即时生效
            r_put = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai",
                    "dify_api_key": db_key,
                    "dify_timeout_seconds": 60,
                    "dify_max_logs": 40,
                    "dify_max_chars": 30000,
                },
            )
            assert r_put.status_code == 200
            assert db_key not in r_put.text
            put_data = r_put.json()["data"]
            assert put_data["source"] == "db"
            assert put_data["dify_enabled"] is True
            assert put_data["dify_base_url"] == "https://api.dify.ai/v1"
            assert put_data["has_api_key"] is True
            assert put_data["api_key_masked"] == "app-****8888"
            assert put_data["configured"] is True

            # DB 存的是 Fernet 密文而非明文
            async with factory() as db:
                key_row = await db.get(SystemSetting, SystemSettingService.DIFY_API_KEY)
                assert key_row is not None
                assert key_row.value != db_key
                assert decrypt_secret(key_row.value) == db_key

            # 脱敏审计日志已记录且无明文
            joined_logs = "\n".join(audit_logs)
            assert "updated ai-diagnosis settings" in joined_logs
            assert "app-****8888" in joined_logs
            assert db_key not in joined_logs
            assert env_key not in joined_logs

            # /api/ai/status 立即反映新 DB 配置（无需重启）
            r_status_db = await client.get("/api/ai/status", headers=headers)
            assert r_status_db.status_code == 200
            assert db_key not in r_status_db.text
            assert r_status_db.json()["data"] == {
                "enabled": True,
                "configured": True,
                "provider": "dify",
                "timeout_seconds": 60,
                "max_logs": 40,
                "max_chars": 30000,
            }
    finally:
        logger.remove(sink_id)
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac02_key_lifecycle_keep_clear_restore_exclusive_and_decrypt_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
):
    """AC02：留空保原值、显式清空不回退 .env、从环境变量恢复、空 Env 恢复拒改、三项互斥 422、密文损坏 Fail-Closed。"""
    env_key = "app-env-key-11112222"
    db_key = "app-db-key-33334444"

    monkeypatch.setenv("DIFY_ENABLED", "false")
    monkeypatch.setenv("DIFY_BASE_URL", "https://api.dify.ai/v1")
    monkeypatch.setenv("DIFY_API_KEY", env_key)
    get_settings.cache_clear()

    engine, factory, _tracker, admin, _inactive = await _create_test_env()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            # 1. 初次保存 DB 密钥
            r1 = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "dify_api_key": db_key,
                    "dify_timeout_seconds": 45,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r1.status_code == 200
            assert r1.json()["data"]["api_key_masked"] == "app-****4444"

            # 2. 留空 "" 与省略不覆盖原密钥
            r2 = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "dify_api_key": "",
                    "dify_timeout_seconds": 55,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r2.status_code == 200
            assert r2.json()["data"]["has_api_key"] is True
            assert r2.json()["data"]["api_key_masked"] == "app-****4444"
            assert r2.json()["data"]["dify_timeout_seconds"] == 55

            # 3. 显式清空：存 "" 绝不回退 .env
            r3 = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "clear_api_key": True,
                    "dify_timeout_seconds": 55,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r3.status_code == 200
            assert r3.json()["data"]["has_api_key"] is False
            assert r3.json()["data"]["api_key_masked"] == ""
            assert r3.json()["data"]["configured"] is False

            r_status_cleared = await client.get("/api/ai/status", headers=headers)
            assert r_status_cleared.json()["data"]["configured"] is False

            # 4. 三项互斥返 422
            r_conflict = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "dify_api_key": db_key,
                    "clear_api_key": True,
                    "dify_timeout_seconds": 45,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r_conflict.status_code == 422
            assert db_key not in r_conflict.text

            # 5. 从环境变量恢复
            r_restore = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "restore_api_key_from_env": True,
                    "dify_timeout_seconds": 45,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r_restore.status_code == 200
            assert r_restore.json()["data"]["has_api_key"] is True
            assert r_restore.json()["data"]["api_key_masked"] == "app-****2222"
            assert r_restore.json()["data"]["configured"] is True

            # 6. Env 为空时恢复返 400 且保留原 DB 配置
            monkeypatch.setenv("DIFY_API_KEY", "")
            get_settings.cache_clear()
            r_restore_empty = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "restore_api_key_from_env": True,
                    "dify_timeout_seconds": 45,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r_restore_empty.status_code == 400
            r_after_fail = await client.get("/api/system-settings/ai-diagnosis", headers=headers)
            assert r_after_fail.json()["data"]["api_key_masked"] == "app-****2222"

            # 7. 手动破坏 DB 密文：全链路 Fail-Closed（绝不回退 .env、绝不 500、绝不泄露密文）
            monkeypatch.setenv("DIFY_API_KEY", env_key)
            get_settings.cache_clear()
            corrupt_token = "CORRUPT_FERNET_CIPHERTEXT_XYZ"
            async with factory() as db:
                await db.execute(
                    sa_update(SystemSetting)
                    .where(SystemSetting.key == SystemSettingService.DIFY_API_KEY)
                    .values(value=corrupt_token)
                )
                await db.commit()
            SystemSettingService.invalidate_ai_diagnosis_cache()

            r_get_corrupt = await client.get("/api/system-settings/ai-diagnosis", headers=headers)
            assert r_get_corrupt.status_code == 200
            assert corrupt_token not in r_get_corrupt.text
            assert env_key not in r_get_corrupt.text
            c_data = r_get_corrupt.json()["data"]
            assert c_data["api_key_decrypt_error"] is True
            assert c_data["has_api_key"] is True
            assert c_data["api_key_masked"] == "[密文无法解密，请重新保存]"
            assert c_data["configured"] is False

            r_status_corrupt = await client.get("/api/ai/status", headers=headers)
            assert r_status_corrupt.status_code == 200
            assert r_status_corrupt.json()["data"]["configured"] is False

            r_diag_corrupt = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_diag_corrupt.status_code == 200
            assert r_diag_corrupt.json()["data"]["status"] == "degraded"
            assert r_diag_corrupt.json()["data"]["degraded_code"] == "invalid_config"

            r_test_corrupt = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                json={"dify_base_url": "https://api.dify.ai/v1"},
                headers=headers,
            )
            assert r_test_corrupt.status_code == 200
            assert r_test_corrupt.json()["data"]["ok"] is False
            assert r_test_corrupt.json()["data"]["error_code"] == "decrypt_error"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac03_422_redaction_and_auth_401():
    """AC03：未鉴权/停用管理员返回 401；422 校验错误（非法 JSON、类型错误、越界）严格剥离 input/ctx 零明文泄露。"""
    secret_plain = "app-never-leak-in-422-body-987654"
    engine, _factory, _tracker, admin, inactive = await _create_test_env()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 未鉴权 401
            assert (await client.get("/api/system-settings/ai-diagnosis")).status_code == 401
            assert (await client.put("/api/system-settings/ai-diagnosis", json={})).status_code == 401
            assert (
                await client.post("/api/system-settings/ai-diagnosis/test", json={})
            ).status_code == 401

            # 停用管理员 401
            inactive_headers = _auth_header(inactive)
            assert (
                await client.get("/api/system-settings/ai-diagnosis", headers=inactive_headers)
            ).status_code == 401
            assert (
                await client.post(
                    "/api/system-settings/ai-diagnosis/test",
                    json={},
                    headers=inactive_headers,
                )
            ).status_code == 401

            headers = _auth_header(admin)

            # 非法 JSON 含明文 Key -> 422 零明文
            r_bad_json = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers={**headers, "Content-Type": "application/json"},
                content=f'{{"dify_api_key": "{secret_plain}", "dify_enabled": ',
            )
            assert r_bad_json.status_code == 422
            assert secret_plain not in r_bad_json.text
            for item in r_bad_json.json()["detail"]:
                assert set(item.keys()) == {"type", "loc", "msg"}

            # 类型错误/范围越界含明文 Key -> 422 零明文
            r_bad_type = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": "not-a-strict-bool",
                    "dify_base_url": "https://api.dify.ai/v1",
                    "dify_api_key": secret_plain,
                    "dify_timeout_seconds": 999,
                    "dify_max_logs": 0,
                    "dify_max_chars": 100,
                },
            )
            assert r_bad_type.status_code == 422
            assert secret_plain not in r_bad_type.text
            for item in r_bad_type.json()["detail"]:
                assert "input" not in item
                assert "ctx" not in item

            # /test 端点同样启用严格 422 白名单剥离
            r_test_bad = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={
                    "dify_base_url": "https://api.dify.ai/v1",
                    "dify_api_key": f"{secret_plain} with-space",
                    "timeout_seconds": 999,
                },
            )
            assert r_test_bad.status_code == 422
            assert secret_plain not in r_test_bad.text
            for item in r_test_bad.json()["detail"]:
                assert "input" not in item
                assert "ctx" not in item
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac04_url_ssrf_guardrails_and_no_redirects(monkeypatch: pytest.MonkeyPatch):
    """AC04：静态 SSRF/云元数据/IPv4映射IPv6/嵌入凭据/非法协议全部阻断；公网与 Docker/本机地址放行；显式禁重定向。"""
    blocked_urls = [
        "http://user:pass@api.dify.ai/v1",
        "https://token@api.dify.ai/v1",
        "http://169.254.169.254/latest",
        "http://169.254.170.2/v1",
        "http://[::ffff:169.254.169.254]/v1",
        "http://[fe80::1]/v1",
        "http://[fd00:ec2::254]/v1",
        "http://100.100.100.200/v1",
        "http://2852039166/v1",
        "http://metadata.google.internal/v1",
        "http://metadata.goog/v1",
        "http://0.0.0.0/v1",
        "http://[::]/v1",
        "ftp://api.dify.ai/v1",
        "file:///etc/passwd",
        "https://api.dify.ai/v1?a=1",
        "https://api.dify.ai/v1#frag",
        "https://api.dify.ai/v1\n",
    ]
    for url in blocked_urls:
        normalized, err = validate_and_normalize_dify_base_url(url)
        assert normalized is None, f"expected blocked: {url}"
        assert err is not None
        assert normalize_dify_base_url(url) is None

    allowed_cases = [
        ("https://api.dify.ai", "https://api.dify.ai/v1"),
        ("https://api.dify.ai/v1/", "https://api.dify.ai/v1"),
        ("http://host.docker.internal:18088", "http://host.docker.internal:18088/v1"),
        ("http://127.0.0.1:8080/v1", "http://127.0.0.1:8080/v1"),
        ("http://localhost:18088/", "http://localhost:18088/v1"),
        ("http://[::1]:18088", "http://[::1]:18088/v1"),
        ("http://dify-nginx/v1", "http://dify-nginx/v1"),
        ("http://192.168.1.50:8080/dify", "http://192.168.1.50:8080/dify/v1"),
    ]
    for raw, expected in allowed_cases:
        normalized, err = validate_and_normalize_dify_base_url(raw)
        assert normalized == expected, f"expected allowed: {raw}"
        assert err is None

    # PUT 接口对高危 URL 返回 422
    engine, _factory, _tracker, admin, _inactive = await _create_test_env()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)
            for bad in (
                "http://169.254.169.254/latest",
                "http://user:pass@api.dify.ai/v1",
                "http://[::ffff:169.254.169.254]/v1",
                "http://metadata.google.internal/v1",
            ):
                resp = await client.put(
                    "/api/system-settings/ai-diagnosis",
                    headers=headers,
                    json={
                        "dify_enabled": True,
                        "dify_base_url": bad,
                        "dify_timeout_seconds": 45,
                        "dify_max_logs": 30,
                        "dify_max_chars": 24000,
                    },
                )
                assert resp.status_code == 422, f"PUT should reject {bad}"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()

    # DifyClient.run_log_diagnosis 显式 follow_redirects=False & trust_env=False，遇 302 拒绝跳转
    captured_client_kwargs: list[dict[str, Any]] = []

    class _FakeRedirectClient:
        def __init__(self, **kwargs):
            captured_client_kwargs.append(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, json=None, headers=None):
            return httpx.Response(302, headers={"Location": "http://169.254.169.254/latest"})

    monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _FakeRedirectClient)
    outcome = await DifyClient().run_log_diagnosis(
        base_url="https://api.dify.ai",
        api_key="app-test-key-123456",
        timeout_seconds=15,
        admin_user_id=1,
        logs_payload="{}",
        scope_summary="test",
    )
    assert outcome.status == "degraded"
    assert outcome.degraded_code == "upstream_http_error"
    assert "重定向" in (outcome.degraded_message or "")
    assert captured_client_kwargs[0]["follow_redirects"] is False
    assert captured_client_kwargs[0]["trust_env"] is False


@pytest.mark.asyncio
async def test_ac05_connectivity_test_zero_db_lock_timeout_cap_and_matrix(
    monkeypatch: pytest.MonkeyPatch,
):
    """AC05：POST /test 短事务零持锁、超时上限 10s、草稿与已保存 Key 复用、200/401/302/超时/断网脱敏返回。"""
    saved_key = "app-saved-secret-key-5555"
    draft_key = "app-draft-secret-key-6666"

    engine, _factory, tracker, admin, _inactive = await _create_test_env()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            # 先保存一份密钥到 DB
            r_put = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": False,
                    "dify_base_url": "https://api.dify.ai/v1",
                    "dify_api_key": saved_key,
                    "dify_timeout_seconds": 90,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r_put.status_code == 200

            observed: list[dict[str, Any]] = []
            mode_box = {"mode": "ok"}

            class _FakeProbeClient:
                def __init__(self, **kwargs):
                    self._kwargs = kwargs

                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    return False

                async def get(self, url, headers=None):
                    observed.append(
                        {
                            "url": url,
                            "auth": (headers or {}).get("Authorization"),
                            "active_db_sessions": tracker.active_sessions,
                            "timeout": self._kwargs.get("timeout"),
                            "follow_redirects": self._kwargs.get("follow_redirects"),
                            "trust_env": self._kwargs.get("trust_env"),
                        }
                    )
                    mode = mode_box["mode"]
                    if mode == "ok":
                        return httpx.Response(200, json={"user_input_form": []})
                    if mode == "auth_failed":
                        return httpx.Response(401, text=f"bad key {saved_key}")
                    if mode == "redirect":
                        return httpx.Response(302, headers={"Location": "http://169.254.169.254"})
                    if mode == "timeout":
                        raise httpx.ReadTimeout("probe timed out")
                    raise httpx.ConnectError("connection refused")

            monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _FakeProbeClient)

            # 1. 草稿 URL + 留空 Key（复用已保存 DB Key）+ timeout=90 应被裁剪为 <=10s
            mode_box["mode"] = "ok"
            r_ok = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={"dify_base_url": "http://host.docker.internal:18088", "timeout_seconds": 90},
            )
            assert r_ok.status_code == 200
            assert saved_key not in r_ok.text
            ok_data = r_ok.json()["data"]
            assert ok_data["ok"] is True
            assert ok_data["http_status"] == 200
            assert ok_data["normalized_base_url"] == "http://host.docker.internal:18088/v1"
            assert observed[-1]["url"] == "http://host.docker.internal:18088/v1/parameters"
            assert observed[-1]["auth"] == f"Bearer {saved_key}"
            assert observed[-1]["active_db_sessions"] == 0
            assert observed[-1]["follow_redirects"] is False
            assert observed[-1]["trust_env"] is False
            assert observed[-1]["timeout"].read <= 10.0

            # 2. 草稿新 Key 覆盖测试（401 鉴权失败，不回显上游明文）
            mode_box["mode"] = "auth_failed"
            r_401 = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={
                    "dify_base_url": "https://api.dify.ai",
                    "dify_api_key": draft_key,
                },
            )
            assert r_401.status_code == 200
            assert draft_key not in r_401.text
            assert saved_key not in r_401.text
            assert observed[-1]["auth"] == f"Bearer {draft_key}"
            assert r_401.json()["data"]["ok"] is False
            assert r_401.json()["data"]["error_code"] == "auth_failed"
            assert r_401.json()["data"]["http_status"] == 401

            # 3. 302 重定向阻断
            mode_box["mode"] = "redirect"
            r_302 = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={},
            )
            assert r_302.status_code == 200
            assert r_302.json()["data"]["ok"] is False
            assert r_302.json()["data"]["error_code"] == "redirect_blocked"

            # 4. 超时
            mode_box["mode"] = "timeout"
            r_to = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={},
            )
            assert r_to.status_code == 200
            assert r_to.json()["data"]["ok"] is False
            assert r_to.json()["data"]["error_code"] == "timeout"

            # 5. 网络不可达
            mode_box["mode"] = "network"
            r_net = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={},
            )
            assert r_net.status_code == 200
            assert r_net.json()["data"]["ok"] is False
            assert r_net.json()["data"]["error_code"] == "network_error"

            # 6. SSRF 地址在发网前被拦截（不发外网请求）
            prev_calls = len(observed)
            r_ssrf = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={"dify_base_url": "http://169.254.169.254/latest"},
            )
            assert r_ssrf.status_code == 200
            assert r_ssrf.json()["data"]["ok"] is False
            assert r_ssrf.json()["data"]["error_code"] == "invalid_config"
            assert len(observed) == prev_calls
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac06_runtime_diagnose_db_hot_switch_and_zero_db_lock(
    monkeypatch: pytest.MonkeyPatch,
):
    """AC06：/api/ai/logs/diagnose 实时使用 DB 配置、保存/启停即时生效、外呼期间活跃 DB Session 严格为 0。"""
    runtime_key = "app-runtime-live-key-7777"
    monkeypatch.setenv("DIFY_ENABLED", "false")
    monkeypatch.setenv("DIFY_BASE_URL", "")
    monkeypatch.setenv("DIFY_API_KEY", "")
    get_settings.cache_clear()

    engine, factory, tracker, admin, _inactive = await _create_test_env()
    try:
        async with factory() as db:
            acc = Account(
                owner_user_id=admin.id,
                name="测试号",
                phone="+86 13900001111",
                status=AccountStatus.ACTIVE,
                is_active=True,
            )
            grp = Group(
                owner_user_id=admin.id,
                name="测试群",
                chat_id=-100123456,
                can_send=True,
                is_active=True,
            )
            db.add_all([acc, grp])
            await db.flush()
            log_row = MessageLog(
                owner_user_id=admin.id,
                account_id=acc.id,
                group_id=grp.id,
                message_content=".签到",
                status=LogStatus.FAILED,
                error_message="FloodWaitError: test failure",
                executed_at=datetime.now(timezone.utc),
            )
            db.add(log_row)
            await db.commit()

        captured_calls: list[dict[str, Any]] = []

        class _FakeDiagnoseClient:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def post(self, url, json=None, headers=None):
                captured_calls.append(
                    {
                        "url": url,
                        "auth": (headers or {}).get("Authorization"),
                        "active_db_sessions": tracker.active_sessions,
                    }
                )
                return httpx.Response(
                    200,
                    json={
                        "workflow_run_id": "wf-live-001",
                        "data": {
                            "status": "succeeded",
                            "outputs": {
                                "summary": "触发 Telegram 限流。",
                                "root_cause_categories": [],
                                "suspected_triggers": [],
                                "actionable_suggestions": [],
                                "uncertainties": [],
                            },
                        },
                    },
                )

        real_async_client = httpx.AsyncClient
        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _FakeDiagnoseClient)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            # 1. 默认未启用 -> disabled 且提示系统设置路径
            r_off = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_off.status_code == 200
            assert r_off.json()["data"]["status"] == "disabled"
            assert "系统设置" in (r_off.json()["data"]["degraded_message"] or "")
            assert len(captured_calls) == 0

            # 2. 通过系统设置开启并配置 -> 零重启立即生效且外呼时零 DB 持锁
            r_put = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "http://dify-runtime:8080",
                    "dify_api_key": runtime_key,
                    "dify_timeout_seconds": 30,
                    "dify_max_logs": 15,
                    "dify_max_chars": 12000,
                },
            )
            assert r_put.status_code == 200

            r_on = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_on.status_code == 200
            assert runtime_key not in r_on.text
            assert r_on.json()["data"]["status"] == "ok"
            assert r_on.json()["data"]["input_stats"]["max_chars"] == 12000
            assert len(captured_calls) == 1
            assert captured_calls[0]["url"] == "http://dify-runtime:8080/v1/workflows/run"
            assert captured_calls[0]["auth"] == f"Bearer {runtime_key}"
            assert captured_calls[0]["active_db_sessions"] == 0

            # 3. 再次通过系统设置关闭 -> 即时切回 disabled，零外呼
            r_disable = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": False,
                    "dify_base_url": "http://dify-runtime:8080/v1",
                    "dify_timeout_seconds": 30,
                    "dify_max_logs": 15,
                    "dify_max_chars": 12000,
                },
            )
            assert r_disable.status_code == 200

            r_after_disable = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_after_disable.status_code == 200
            assert r_after_disable.json()["data"]["status"] == "disabled"
            assert len(captured_calls) == 1
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_db_config_read_error_fail_closed_never_falls_back_to_env(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-01：Env 开启且配齐但 DB 配置查询失败时必须 Fail-Closed（status 不就绪、diagnose 零外呼），DB 恢复后立即恢复正常。"""
    old_env_key = "app-old-env-secret-1111"
    db_live_key = "app-db-live-secret-2222"

    monkeypatch.setenv("DIFY_ENABLED", "true")
    monkeypatch.setenv("DIFY_BASE_URL", "https://old-env.dify.ai/v1")
    monkeypatch.setenv("DIFY_API_KEY", old_env_key)
    get_settings.cache_clear()

    engine, factory, _tracker, admin, _inactive = await _create_test_env()
    try:
        async with factory() as db:
            db.add(
                MessageLog(
                    owner_user_id=admin.id,
                    message_content=".闭关",
                    status=LogStatus.FAILED,
                    error_message="sample fail",
                    executed_at=datetime.now(timezone.utc),
                )
            )
            await db.commit()

        outbound_calls: list[dict[str, Any]] = []

        class _GuardOutboundClient:
            def __init__(self, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def post(self, url, json=None, headers=None):
                outbound_calls.append({"url": url, "auth": (headers or {}).get("Authorization")})
                return httpx.Response(
                    200,
                    json={
                        "workflow_run_id": "wf-recovered",
                        "data": {
                            "status": "succeeded",
                            "outputs": {
                                "summary": "恢复后正常诊断。",
                                "root_cause_categories": [],
                                "suspected_triggers": [],
                                "actionable_suggestions": [],
                                "uncertainties": [],
                            },
                        },
                    },
                )

        real_async_client = httpx.AsyncClient
        monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _GuardOutboundClient)

        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            # 管理员已在后台停用并清空密钥
            r_put = await client.put(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": False,
                    "dify_base_url": "",
                    "clear_api_key": True,
                    "dify_timeout_seconds": 45,
                    "dify_max_logs": 30,
                    "dify_max_chars": 24000,
                },
            )
            assert r_put.status_code == 200

            # 仅模拟 system_settings 配置查询异常（管理员鉴权正常）
            orig_get_overrides = SystemSettingService.get_ai_diagnosis_overrides

            async def _boom(db, *, env_cfg=None):
                raise RuntimeError("simulated system_settings query failure")

            SystemSettingService.invalidate_ai_diagnosis_cache()
            monkeypatch.setattr(SystemSettingService, "get_ai_diagnosis_overrides", staticmethod(_boom))

            r_status_err = await client.get("/api/ai/status", headers=headers)
            assert r_status_err.status_code == 200
            assert old_env_key not in r_status_err.text
            assert r_status_err.json()["data"]["enabled"] is False
            assert r_status_err.json()["data"]["configured"] is False

            r_diag_err = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_diag_err.status_code == 200
            assert old_env_key not in r_diag_err.text
            assert "simulated system_settings" not in r_diag_err.text
            assert r_diag_err.json()["data"]["status"] == "degraded"
            assert r_diag_err.json()["data"]["degraded_code"] == "invalid_config"
            assert len(outbound_calls) == 0

            # 恢复 DB 查询后无需等待 TTL 立即恢复正常（故障快照未被缓存）
            monkeypatch.setattr(
                SystemSettingService, "get_ai_diagnosis_overrides", orig_get_overrides
            )
            r_status_after_recover = await client.get("/api/ai/status", headers=headers)
            assert r_status_after_recover.status_code == 200
            assert r_status_after_recover.json()["data"]["enabled"] is False
            assert r_status_after_recover.json()["data"]["configured"] is False

            # 重新在后台启用并保存新配置后诊断正常外呼新地址与新密钥
            r_enable = await client.patch(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_enabled": True,
                    "dify_base_url": "https://live-db.dify.ai",
                    "dify_api_key": db_live_key,
                },
            )
            assert r_enable.status_code == 200
            r_diag_ok = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_diag_ok.status_code == 200
            assert r_diag_ok.json()["data"]["status"] == "ok"
            assert len(outbound_calls) == 1
            assert outbound_calls[0]["url"] == "https://live-db.dify.ai/v1/workflows/run"
            assert outbound_calls[0]["auth"] == f"Bearer {db_live_key}"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr02_malformed_hostnames_and_control_chars_rejected_consistently(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-02：畸形非 IP 主机（如 bad..host）与原始控制字符/换行符在纯函数、PUT、PATCH、/test、/diagnose 全链路一致拦截。"""
    malformed_urls = [
        "https://bad..host",
        "https://bad..host/v1",
        "https://-bad.host/v1",
        "https://bad-.host/v1",
        "https://.bad.host/v1",
        "https://bad.host../v1",
        "http://[not-ipv6]/v1",
        "https://api.dify.ai/v1\n",
        "https://api.dify.ai/v1\r",
        "https://bad!host/v1",
        # CR-05：受限 IP / 元数据主机带单根点同样必须被静态拦截
        "http://169.254.169.254./v1",
        "http://169.254.169.254./latest",
        "http://100.100.100.200./v1",
        "http://0.0.0.0./v1",
        "http://2852039166./v1",
        "http://metadata.google.internal./v1",
    ]
    for bad in malformed_urls:
        normalized, err = validate_and_normalize_dify_base_url(bad)
        assert normalized is None, f"expected rejected: {bad!r}"
        assert err is not None

    # Docker 服务名、合法 FQDN 单根点与 IPv6 回环依然放行
    for ok_raw, ok_expected in (
        ("http://dify_api:8080", "http://dify_api:8080/v1"),
        ("http://dify-nginx/v1", "http://dify-nginx/v1"),
        ("http://[::1]:18088", "http://[::1]:18088/v1"),
        ("https://api.dify.ai.", "https://api.dify.ai./v1"),
    ):
        normalized, err = validate_and_normalize_dify_base_url(ok_raw)
        assert normalized == ok_expected and err is None

    engine, _factory, _tracker, admin, _inactive = await _create_test_env()
    outbound_attempts: list[str] = []

    class _NeverCallClient:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, headers=None):
            outbound_attempts.append(f"GET {url}")
            return httpx.Response(200, json={})

        async def post(self, url, json=None, headers=None):
            outbound_attempts.append(f"POST {url}")
            return httpx.Response(200, json={})

    real_async_client = httpx.AsyncClient
    monkeypatch.setattr("app.services.dify_client.httpx.AsyncClient", _NeverCallClient)

    try:
        transport = httpx.ASGITransport(app=app)
        async with real_async_client(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            for bad in (
                "https://bad..host",
                "https://api.dify.ai/v1\n",
                "http://[not-ipv6]/v1",
                "http://169.254.169.254./v1",
                "http://100.100.100.200./v1",
                "http://0.0.0.0./v1",
                "http://metadata.google.internal./v1",
            ):
                r_put = await client.put(
                    "/api/system-settings/ai-diagnosis",
                    headers=headers,
                    json={
                        "dify_enabled": True,
                        "dify_base_url": bad,
                        "dify_timeout_seconds": 45,
                        "dify_max_logs": 30,
                        "dify_max_chars": 24000,
                    },
                )
                assert r_put.status_code == 422, f"PUT should reject {bad!r}"

                r_patch = await client.patch(
                    "/api/system-settings/ai-diagnosis",
                    headers=headers,
                    json={"dify_base_url": bad},
                )
                assert r_patch.status_code == 422, f"PATCH should reject {bad!r}"

            # /test 遇到控制字符返回 422，遇到畸形主机及受限 IP 单根点返回 invalid_config 且零外呼
            r_test_nl = await client.post(
                "/api/system-settings/ai-diagnosis/test",
                headers=headers,
                json={"dify_base_url": "https://api.dify.ai/v1\n", "dify_api_key": "app-valid-key-1234"},
            )
            assert r_test_nl.status_code == 422

            for probe_bad in ("https://bad..host", "http://169.254.169.254./v1", "http://100.100.100.200./v1"):
                r_test_bad = await client.post(
                    "/api/system-settings/ai-diagnosis/test",
                    headers=headers,
                    json={"dify_base_url": probe_bad, "dify_api_key": "app-valid-key-1234"},
                )
                assert r_test_bad.status_code == 200
                assert r_test_bad.json()["data"]["ok"] is False
                assert r_test_bad.json()["data"]["error_code"] == "invalid_config"

            # /api/ai/logs/diagnose 遇到非法 Env URL 时降级 invalid_config 且零外呼
            monkeypatch.setenv("DIFY_ENABLED", "true")
            monkeypatch.setenv("DIFY_BASE_URL", "https://bad..host")
            monkeypatch.setenv("DIFY_API_KEY", "app-valid-key-1234")
            get_settings.cache_clear()
            SystemSettingService.invalidate_ai_diagnosis_cache()

            r_diag = await client.post("/api/ai/logs/diagnose", json={}, headers=headers)
            assert r_diag.status_code == 200
            assert r_diag.json()["data"]["status"] == "degraded"
            assert r_diag.json()["data"]["degraded_code"] == "invalid_config"
            assert outbound_attempts == []
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_patch_independent_actions_preserve_concurrent_tab_updates(
    monkeypatch: pytest.MonkeyPatch,
):
    """CR-03：两页签交错提交时，A 页签切开关/清空密钥/恢复密钥仅修改目标字段，绝不将过期 URL/预算回写覆盖 B 页签最新配置。"""
    env_key = "app-env-restore-key-4321"
    page_b_key = "app-page-b-new-key-9876"

    monkeypatch.setenv("DIFY_ENABLED", "false")
    monkeypatch.setenv("DIFY_BASE_URL", "http://old-page-a.local:8080")
    monkeypatch.setenv("DIFY_API_KEY", env_key)
    get_settings.cache_clear()

    engine, _factory, _tracker, admin, _inactive = await _create_test_env()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(admin)

            # 未鉴权 PATCH -> 401
            assert (
                await client.patch("/api/system-settings/ai-diagnosis", json={"dify_enabled": True})
            ).status_code == 401
            # 空 PATCH -> 422
            assert (
                await client.patch("/api/system-settings/ai-diagnosis", headers=headers, json={})
            ).status_code == 422
            # 含明文密钥的非法 PATCH -> 422 零泄露
            leak_secret = "app-patch-422-secret-never-leak"
            r_patch_bad = await client.patch(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={"dify_api_key": leak_secret, "clear_api_key": True},
            )
            assert r_patch_bad.status_code == 422
            assert leak_secret not in r_patch_bad.text

            # 1. 页面 A 打开读取旧基线（old-page-a.local, timeout=45, max_logs=30, max_chars=24000, enabled=False）
            r_a_init = await client.get("/api/system-settings/ai-diagnosis", headers=headers)
            assert r_a_init.status_code == 200
            assert r_a_init.json()["data"]["dify_base_url"] == "http://old-page-a.local:8080/v1"

            # 2. 页面 B 保存新 URL、新 Key 与新预算
            r_b_save = await client.patch(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={
                    "dify_base_url": "https://api.dify.ai",
                    "dify_api_key": page_b_key,
                    "dify_timeout_seconds": 75,
                    "dify_max_logs": 50,
                    "dify_max_chars": 36000,
                },
            )
            assert r_b_save.status_code == 200
            assert page_b_key not in r_b_save.text

            # 3. 页面 A 仅切换顶部总开关 -> B 的 URL/Key/预算 100% 保留
            r_a_toggle = await client.patch(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={"dify_enabled": True},
            )
            assert r_a_toggle.status_code == 200
            d1 = r_a_toggle.json()["data"]
            assert d1["dify_enabled"] is True
            assert d1["dify_base_url"] == "https://api.dify.ai/v1"
            assert d1["api_key_masked"] == "app-****9876"
            assert d1["dify_timeout_seconds"] == 75
            assert d1["dify_max_logs"] == 50
            assert d1["dify_max_chars"] == 36000

            # 4. 页面 A 仅清空密钥 -> 其他字段 100% 保留
            r_a_clear = await client.patch(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={"clear_api_key": True},
            )
            assert r_a_clear.status_code == 200
            d2 = r_a_clear.json()["data"]
            assert d2["has_api_key"] is False
            assert d2["configured"] is False
            assert d2["dify_enabled"] is True
            assert d2["dify_base_url"] == "https://api.dify.ai/v1"
            assert d2["dify_timeout_seconds"] == 75
            assert d2["dify_max_logs"] == 50
            assert d2["dify_max_chars"] == 36000

            # 5. 页面 A 仅从环境变量恢复密钥 -> 其他字段 100% 保留
            r_a_restore = await client.patch(
                "/api/system-settings/ai-diagnosis",
                headers=headers,
                json={"restore_api_key_from_env": True},
            )
            assert r_a_restore.status_code == 200
            d3 = r_a_restore.json()["data"]
            assert d3["has_api_key"] is True
            assert d3["api_key_masked"] == "app-****4321"
            assert d3["configured"] is True
            assert d3["dify_enabled"] is True
            assert d3["dify_base_url"] == "https://api.dify.ai/v1"
            assert d3["dify_timeout_seconds"] == 75
            assert d3["dify_max_logs"] == 50
            assert d3["dify_max_chars"] == 36000
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()
