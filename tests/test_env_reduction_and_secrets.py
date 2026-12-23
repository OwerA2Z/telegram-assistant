from __future__ import annotations

import json
import os
from pathlib import Path
import stat

from cryptography.fernet import Fernet
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import Settings, get_settings
from app.core.secrets_manager import (
    DEFAULT_SECRET_KEY,
    LEGACY_EMPTY_SEED,
    SecretKeyMismatchError,
    SecretPersistenceError,
    bootstrap_runtime_secrets,
    build_fernet_from_key,
    derive_fernet_key_from_secret,
    ensure_runtime_secrets_ready,
    looks_like_fernet_token,
    reset_runtime_secrets_cache,
)
from app.core.security import create_access_token, decode_access_token
from app.db.base import Base, register_models
from app.models.account import Account, AccountType
from app.models.admin_user import AdminUser
from app.models.system_setting import SystemSetting
from app.services.account_service import AccountService
from app.services.session_store import decrypt_secret, encrypt_secret


async def _create_test_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    return engine, factory


def test_ac03_blank_env_fallback_and_secret_raw_bytes_preserved(monkeypatch: pytest.MonkeyPatch):
    """AC03：非密钥空串回退合法默认值；SECRET_KEY/SESSION_ENCRYPT_KEY 严格保留原始字节不做 strip。"""
    monkeypatch.setenv("QUEUE_MAX_CONCURRENCY", "")
    monkeypatch.setenv("DEBUG", "   ")
    monkeypatch.setenv("QUEUE_POLL_INTERVAL_SECONDS", "")
    monkeypatch.setenv("LOG_RETENTION_DAYS", "")
    monkeypatch.setenv("TELEGRAM_API_ID", "")
    monkeypatch.setenv("APP_TIMEZONE", "   ")
    monkeypatch.setenv("ADMIN_USERNAME", "")
    monkeypatch.setenv("SECRET_KEY", " my-secret-with-spaces ")
    monkeypatch.setenv("SESSION_ENCRYPT_KEY", " my-sess-with-spaces ")

    cfg = Settings(_env_file=None)
    assert cfg.QUEUE_MAX_CONCURRENCY == 20
    assert cfg.DEBUG is False
    assert cfg.QUEUE_POLL_INTERVAL_SECONDS == 1.0
    assert cfg.LOG_RETENTION_DAYS == 30
    assert cfg.TELEGRAM_API_ID == 0
    assert cfg.APP_TIMEZONE == "Asia/Shanghai"
    assert cfg.ADMIN_USERNAME == "admin"
    # 严禁 strip，保留原始前后空格
    assert cfg.SECRET_KEY == " my-secret-with-spaces "
    assert cfg.SESSION_ENCRYPT_KEY == " my-sess-with-spaces "

    # 精确区分显式空串 SECRET_KEY="" 与省略 SECRET_KEY
    monkeypatch.setenv("SECRET_KEY", "")
    cfg_empty = Settings(_env_file=None)
    assert cfg_empty.SECRET_KEY == ""
    assert "SECRET_KEY" in cfg_empty.model_fields_set

    monkeypatch.delenv("SECRET_KEY", raising=False)
    cfg_omitted = Settings(_env_file=None)
    assert cfg_omitted.SECRET_KEY == DEFAULT_SECRET_KEY
    assert "SECRET_KEY" not in cfg_omitted.model_fields_set


@pytest.mark.asyncio
async def test_ac04_fresh_empty_db_persistence_and_cross_process_consistency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """AC04：① 无 Env 空库原子生成 0600 密钥文件，模拟分进程 reload 强校验后 JWT/Session 完全一致。"""
    engine, factory = await _create_test_db()
    try:
        secrets_file = tmp_path / "sessions" / ".secrets.json"
        monkeypatch.delenv("SECRET_KEY", raising=False)
        monkeypatch.delenv("SESSION_ENCRYPT_KEY", raising=False)
        monkeypatch.setenv("SECRETS_FILE_PATH", str(secrets_file))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()

        async with factory() as db:
            resolved = await bootstrap_runtime_secrets(db)

        assert secrets_file.exists()
        mode = stat.S_IMODE(secrets_file.stat().st_mode)
        assert mode == 0o600
        assert resolved.secret_key != DEFAULT_SECRET_KEY
        assert len(resolved.secret_key) >= 40
        assert resolved.legacy_session_compat is False

        token = create_access_token({"sub": "admin", "uid": 1})
        encrypted = encrypt_secret("my-telegram-session-string")

        # 模拟 entrypoint 子进程退出，uvicorn 新进程仅调 ensure_runtime_secrets_ready()
        reset_runtime_secrets_cache()
        reloaded = ensure_runtime_secrets_ready()
        assert reloaded.secret_key == resolved.secret_key
        assert reloaded.session_encrypt_key == resolved.session_encrypt_key
        assert decode_access_token(token)["sub"] == "admin"
        assert decrypt_secret(encrypted) == "my-telegram-session-string"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac04_quadrant3_only_session_key_persists_jwt_and_fail_closed_without_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """AC04：② 仅显式 SESSION_ENCRYPT_KEY 无 SECRET_KEY 时持久化 JWT 密钥，无可用路径严格 Fail-Closed。"""
    engine, factory = await _create_test_db()
    try:
        explicit_sess_key = Fernet.generate_key().decode("ascii")
        secrets_file = tmp_path / "q3" / ".secrets.json"
        monkeypatch.delenv("SECRET_KEY", raising=False)
        monkeypatch.setenv("SESSION_ENCRYPT_KEY", explicit_sess_key)
        monkeypatch.setenv("SECRETS_FILE_PATH", str(secrets_file))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()

        async with factory() as db:
            resolved = await bootstrap_runtime_secrets(db)

        assert resolved.source == "mixed_env_session_file_jwt"
        assert resolved.session_encrypt_key == explicit_sess_key
        assert resolved.secret_key != DEFAULT_SECRET_KEY
        assert secrets_file.exists()
        # 显式 Env 的 session_encrypt_key 不落盘泄露
        disk_data = json.loads(secrets_file.read_text(encoding="utf-8"))
        assert "session_encrypt_key" not in disk_data

        # 无可用路径时严格 Fail-Closed
        monkeypatch.setenv("SECRETS_FILE_PATH", "")
        monkeypatch.setattr(
            "app.core.secrets_manager.DOCKER_DEFAULT_SECRETS_PATH",
            tmp_path / "nonexistent_docker_dir" / ".secrets.json",
        )
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with factory() as db:
            with pytest.raises(SecretPersistenceError):
                await bootstrap_runtime_secrets(db)
        with pytest.raises(SecretPersistenceError):
            ensure_runtime_secrets_ready()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac04_fail_closed_on_missing_path_readonly_and_corrupt_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """AC04：③ 无路径 / 只读目录 / 损坏文件 / 非法密钥文件均严格 Fail-Closed，且绝不覆盖原坏文件。"""
    engine, factory = await _create_test_db()
    try:
        monkeypatch.delenv("SECRET_KEY", raising=False)
        monkeypatch.delenv("SESSION_ENCRYPT_KEY", raising=False)

        # Case A: 无可用路径
        monkeypatch.setenv("SECRETS_FILE_PATH", "")
        monkeypatch.setattr(
            "app.core.secrets_manager.DOCKER_DEFAULT_SECRETS_PATH",
            tmp_path / "missing_sessions" / ".secrets.json",
        )
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with factory() as db:
            with pytest.raises(SecretPersistenceError):
                await bootstrap_runtime_secrets(db)

        # Case B: 只读目录不可写
        ro_dir = tmp_path / "readonly_dir"
        ro_dir.mkdir()
        ro_dir.chmod(0o555)
        try:
            monkeypatch.setenv("SECRETS_FILE_PATH", str(ro_dir / ".secrets.json"))
            get_settings.cache_clear()
            reset_runtime_secrets_cache()
            async with factory() as db:
                with pytest.raises(SecretPersistenceError):
                    await bootstrap_runtime_secrets(db)
        finally:
            ro_dir.chmod(0o755)

        # Case C: 损坏 JSON 文件绝不覆写
        bad_json = tmp_path / "corrupt.json"
        bad_content = "{invalid-json"
        bad_json.write_text(bad_content, encoding="utf-8")
        monkeypatch.setenv("SECRETS_FILE_PATH", str(bad_json))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with factory() as db:
            with pytest.raises(SecretPersistenceError):
                await bootstrap_runtime_secrets(db)
        with pytest.raises(SecretPersistenceError):
            ensure_runtime_secrets_ready()
        assert bad_json.read_text(encoding="utf-8") == bad_content

        # Case D: 含默认弱 secret_key 或非法 session_encrypt_key 的文件拒绝启动且不覆写
        weak_file = tmp_path / "weak.json"
        weak_payload = json.dumps(
            {"secret_key": DEFAULT_SECRET_KEY, "session_encrypt_key": "not-a-fernet-key"}
        )
        weak_file.write_text(weak_payload, encoding="utf-8")
        monkeypatch.setenv("SECRETS_FILE_PATH", str(weak_file))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with factory() as db:
            with pytest.raises(SecretPersistenceError):
                await bootstrap_runtime_secrets(db)
        assert weak_file.read_text(encoding="utf-8") == weak_payload
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac05_legacy_db_verification_matrix_and_zero_double_encryption(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """
    AC05：存量老库 100% 密文验真矩阵：
    ① 仅 session_data（默认派生）；
    ② 仅密文型 api_hash（无 session_data）；
    ③ 显式空串 SECRET_KEY="" 派生（telegram-assistant-session-key）；
    ④ 未知自定义密钥 / 卷丢失 -> 严格 Fail-Closed，零文件创建，零二次加密，恢复密钥后正常解密。
    """
    monkeypatch.delenv("SECRET_KEY", raising=False)
    monkeypatch.delenv("SESSION_ENCRYPT_KEY", raising=False)

    # ① 仅 session_data（默认派生）
    e1, f1 = await _create_test_db()
    try:
        legacy_default_fernet = Fernet(derive_fernet_key_from_secret(DEFAULT_SECRET_KEY).encode())
        ct_session = legacy_default_fernet.encrypt(b"legacy-session-payload").decode()
        async with f1() as db:
            owner = AdminUser(username="admin", password_hash="x")
            db.add(owner)
            await db.flush()
            db.add(
                Account(
                    owner_user_id=owner.id,
                    account_type=AccountType.USER,
                    name="acc1",
                    session_data=ct_session,
                )
            )
            await db.commit()

        sec1 = tmp_path / "case1.json"
        monkeypatch.setenv("SECRETS_FILE_PATH", str(sec1))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with f1() as db:
            res = await bootstrap_runtime_secrets(db)
        assert res.legacy_session_compat is True
        assert res.secret_key != DEFAULT_SECRET_KEY
        assert decrypt_secret(ct_session) == "legacy-session-payload"
    finally:
        await e1.dispose()

    # ② 仅密文型 api_hash（无 session_data）
    e2, f2 = await _create_test_db()
    try:
        legacy_default_fernet = Fernet(derive_fernet_key_from_secret(DEFAULT_SECRET_KEY).encode())
        ct_api_hash = legacy_default_fernet.encrypt(b"0123456789abcdef0123456789abcdef").decode()
        assert looks_like_fernet_token(ct_api_hash) is True
        async with f2() as db:
            owner = AdminUser(username="admin", password_hash="x")
            db.add(owner)
            await db.flush()
            db.add(
                Account(
                    owner_user_id=owner.id,
                    account_type=AccountType.USER,
                    name="acc2",
                    session_data=None,
                    api_hash=ct_api_hash,
                )
            )
            await db.commit()

        sec2 = tmp_path / "case2.json"
        monkeypatch.setenv("SECRETS_FILE_PATH", str(sec2))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with f2() as db:
            res = await bootstrap_runtime_secrets(db)
            await AccountService.encrypt_existing_secrets(db)
            acc_after = (await db.execute(select(Account))).scalar_one()
        assert res.legacy_session_compat is True
        # 未被二次加密且可正常解密
        assert acc_after.api_hash == ct_api_hash
        assert decrypt_secret(acc_after.api_hash) == "0123456789abcdef0123456789abcdef"
    finally:
        await e2.dispose()

    # ③ 显式空串 SECRET_KEY="" 派生（telegram-assistant-session-key）
    e3, f3 = await _create_test_db()
    try:
        empty_seed_fernet = Fernet(derive_fernet_key_from_secret(LEGACY_EMPTY_SEED).encode())
        ct_tg_hash = empty_seed_fernet.encrypt(b"abcdef1234567890abcdef1234567890").decode()
        async with f3() as db:
            db.add(SystemSetting(key="telegram_api_hash", value=ct_tg_hash, description=""))
            await db.commit()

        sec3 = tmp_path / "case3.json"
        monkeypatch.setenv("SECRET_KEY", "")
        monkeypatch.setenv("SECRETS_FILE_PATH", str(sec3))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with f3() as db:
            res = await bootstrap_runtime_secrets(db)
        assert res.legacy_session_compat is True
        assert decrypt_secret(ct_tg_hash) == "abcdef1234567890abcdef1234567890"
    finally:
        monkeypatch.delenv("SECRET_KEY", raising=False)
        await e3.dispose()

    # ④ 未知自定义密钥 / 卷丢失 -> 严格 Fail-Closed、不建文件、不二次加密、原密文字节不变、恢复后正常解密
    e4, f4 = await _create_test_db()
    try:
        custom_key = Fernet.generate_key().decode("ascii")
        custom_fernet = Fernet(custom_key.encode())
        ct_sess = custom_fernet.encrypt(b"prod-session").decode()
        ct_hash = custom_fernet.encrypt(b"prod-api-hash-value").decode()
        ct_sys_hash = custom_fernet.encrypt(b"prod-system-api-hash").decode()

        async with f4() as db:
            owner = AdminUser(username="admin", password_hash="x")
            db.add(owner)
            await db.flush()
            db.add(
                Account(
                    owner_user_id=owner.id,
                    account_type=AccountType.USER,
                    name="prod-acc",
                    session_data=ct_sess,
                    api_hash=ct_hash,
                )
            )
            db.add(SystemSetting(key="telegram_api_hash", value=ct_sys_hash, description=""))
            await db.commit()

        sec4 = tmp_path / "lost_volume.json"
        monkeypatch.setenv("SECRETS_FILE_PATH", str(sec4))
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with f4() as db:
            with pytest.raises(SecretKeyMismatchError):
                await bootstrap_runtime_secrets(db)

        # 未生成密钥文件且数据库密文字节完全未变
        assert not sec4.exists()
        async with f4() as db:
            acc = (await db.execute(select(Account))).scalar_one()
            sys_row = await db.get(SystemSetting, "telegram_api_hash")
            assert acc.session_data == ct_sess
            assert acc.api_hash == ct_hash
            assert sys_row.value == ct_sys_hash

        # 直接调用 encrypt_existing_secrets 使用错误密钥也必须 Fail-Closed 禁二次加密
        wrong_key = Fernet.generate_key().decode("ascii")
        monkeypatch.setenv("SECRET_KEY", "wrong-secret-key")
        monkeypatch.setenv("SESSION_ENCRYPT_KEY", wrong_key)
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with f4() as db:
            with pytest.raises(SecretKeyMismatchError):
                await AccountService.encrypt_existing_secrets(db)
            acc = (await db.execute(select(Account))).scalar_one()
            assert acc.api_hash == ct_hash

        # 恢复原自定义密钥后立即通过验真并正常解密
        monkeypatch.setenv("SECRET_KEY", "restored-jwt-secret")
        monkeypatch.setenv("SESSION_ENCRYPT_KEY", custom_key)
        get_settings.cache_clear()
        reset_runtime_secrets_cache()
        async with f4() as db:
            await bootstrap_runtime_secrets(db)
            await AccountService.encrypt_existing_secrets(db)
        assert decrypt_secret(ct_sess) == "prod-session"
        assert decrypt_secret(ct_hash) == "prod-api-hash-value"
        assert decrypt_secret(ct_sys_hash) == "prod-system-api-hash"
    finally:
        await e4.dispose()


@pytest.mark.asyncio
async def test_ac06_explicit_env_quadrants_and_non_standard_session_key_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """AC06：双显式 Env 与显式带空格 SECRET_KEY + 空 SESSION_ENCRYPT_KEY 均不强求密钥文件，且兼容非标准旧密钥。"""
    engine, factory = await _create_test_db()
    try:
        # 象限 1：双显式（含非标准 Session 密钥补齐兼容）且无密钥文件路径
        non_std_session = "my-legacy-short-key"
        ct1 = build_fernet_from_key(non_std_session).encrypt(b"sess-1").decode()
        async with factory() as db:
            owner = AdminUser(username="admin", password_hash="x")
            db.add(owner)
            await db.flush()
            db.add(
                Account(
                    owner_user_id=owner.id,
                    account_type=AccountType.USER,
                    name="a1",
                    session_data=ct1,
                )
            )
            await db.commit()

        monkeypatch.setenv("SECRET_KEY", " custom-jwt-with-space ")
        monkeypatch.setenv("SESSION_ENCRYPT_KEY", non_std_session)
        monkeypatch.setenv("SECRETS_FILE_PATH", "")
        monkeypatch.setattr(
            "app.core.secrets_manager.DOCKER_DEFAULT_SECRETS_PATH",
            tmp_path / "no_sessions_dir" / ".secrets.json",
        )
        get_settings.cache_clear()
        reset_runtime_secrets_cache()

        async with factory() as db:
            res1 = await bootstrap_runtime_secrets(db)
        assert res1.source == "env"
        assert res1.secret_key == " custom-jwt-with-space "
        assert decrypt_secret(ct1) == "sess-1"
        assert ensure_runtime_secrets_ready().secret_key == " custom-jwt-with-space "
    finally:
        await engine.dispose()

    # 象限 2：仅显式带空格 SECRET_KEY + 空 SESSION_ENCRYPT_KEY（无密钥文件）
    e2, f2 = await _create_test_db()
    try:
        spaced_secret = " spaced-secret-key "
        derived_fernet = Fernet(derive_fernet_key_from_secret(spaced_secret).encode())
        ct2 = derived_fernet.encrypt(b"sess-2").decode()
        async with f2() as db:
            owner = AdminUser(username="admin", password_hash="x")
            db.add(owner)
            await db.flush()
            db.add(
                Account(
                    owner_user_id=owner.id,
                    account_type=AccountType.USER,
                    name="a2",
                    session_data=ct2,
                )
            )
            await db.commit()

        monkeypatch.setenv("SECRET_KEY", spaced_secret)
        monkeypatch.setenv("SESSION_ENCRYPT_KEY", "")
        monkeypatch.setenv("SECRETS_FILE_PATH", "")
        monkeypatch.setattr(
            "app.core.secrets_manager.DOCKER_DEFAULT_SECRETS_PATH",
            tmp_path / "no_sessions_dir_2" / ".secrets.json",
        )
        get_settings.cache_clear()
        reset_runtime_secrets_cache()

        async with f2() as db:
            res2 = await bootstrap_runtime_secrets(db)
        assert res2.source == "env_derived"
        assert res2.secret_key == spaced_secret
        assert decrypt_secret(ct2) == "sess-2"
        assert ensure_runtime_secrets_ready().secret_key == spaced_secret
    finally:
        await e2.dispose()
