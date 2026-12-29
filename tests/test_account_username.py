"""账号 Telegram username 全链路测试：双轨迁移、API CRUD/归一化、登录与巡检同步、身份提取与模板渲染。"""

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_account_username_column
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.services.account_service import AccountService, normalize_telegram_username
from app.services.message_engine import MessageEngine
from app.services.template_renderer import (
    build_account_template_context,
    render_template,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


async def _make_async_db(tmp_path: Path, name: str = "account_username.db"):
    register_models()
    db_file = tmp_path / name
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    return engine, session_factory


async def _seed_admin(session_factory, username: str = "admin_u") -> AdminUser:
    async with session_factory() as db:
        user = AdminUser(
            username=username,
            password_hash="not-used-in-jwt-test",
            is_active=True,
        )
        db.add(user)
        await db.commit()
        await db.refresh(user)
        return user


def test_alembic_account_username_roundtrip_and_bootstrap_idempotent(tmp_path):
    """单一 head <=32 字符，SQLite upgrade->downgrade->bootstrap 幂等->upgrade 往返通过。"""
    db_file = tmp_path / "alembic_account_username.db"
    sync_url = f"sqlite:///{db_file}"
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = {
        **os.environ,
        "DATABASE_URL": f"sqlite+aiosqlite:///{db_file}",
    }

    def _run(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )

    heads = _run("heads")
    assert heads.returncode == 0, heads.stderr
    head_ids = [
        line.split()[0].strip() for line in heads.stdout.splitlines() if line.strip()
    ]
    assert head_ids == ["20261229_account_username"]
    assert len(head_ids[0]) <= 32

    register_models()
    eng = create_engine(sync_url)
    try:
        Base.metadata.create_all(eng)
        # 模拟老库：accounts 表无 username 列且存在存量数据
        with eng.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE _old_accounts AS SELECT id, owner_user_id, account_type, name, phone, "
                    "api_id, api_hash, session_data, status, is_active, risk_paused, risk_paused_reason, "
                    "risk_paused_at, tags_json, custom_vars_json, created_at, updated_at FROM accounts"
                )
            )
            conn.execute(text("DROP TABLE accounts"))
            conn.execute(text("ALTER TABLE _old_accounts RENAME TO accounts"))
            conn.execute(
                text(
                    "INSERT INTO accounts (id, owner_user_id, account_type, name, phone, api_id, api_hash, "
                    "status, is_active, risk_paused, tags_json, custom_vars_json) "
                    "VALUES (1, 1, 'user', '存量账号', '+8613800000001', 0, '', 'active', 1, 0, '[]', '{}')"
                )
            )
    finally:
        eng.dispose()

    stamp = _run("stamp", "20261229_pb_sched_run_count")
    assert stamp.returncode == 0, stamp.stderr

    up1 = _run("upgrade", "head")
    assert up1.returncode == 0, f"{up1.stdout}\n{up1.stderr}"

    eng = create_engine(sync_url)
    try:
        cols = {c["name"] for c in inspect(eng).get_columns("accounts")}
        assert "username" in cols
        with eng.connect() as conn:
            row = conn.execute(text("SELECT username FROM accounts WHERE id = 1")).one()
            assert row[0] is None
    finally:
        eng.dispose()

    down = _run("downgrade", "20261229_pb_sched_run_count")
    assert down.returncode == 0, f"{down.stdout}\n{down.stderr}"

    eng = create_engine(sync_url)
    try:
        cols_after_down = {c["name"] for c in inspect(eng).get_columns("accounts")}
        assert "username" not in cols_after_down

        # bootstrap 幂等补列调用两次均成功
        with eng.begin() as conn:
            _ensure_account_username_column(conn)
            _ensure_account_username_column(conn)
        cols_after_boot = {c["name"] for c in inspect(eng).get_columns("accounts")}
        assert "username" in cols_after_boot
    finally:
        eng.dispose()

    up2 = _run("upgrade", "head")
    assert up2.returncode == 0, f"{up2.stdout}\n{up2.stderr}"


def test_normalize_telegram_username_cases():
    assert normalize_telegram_username(None) is None
    assert normalize_telegram_username("") is None
    assert normalize_telegram_username("   ") is None
    assert normalize_telegram_username("@") is None
    assert normalize_telegram_username("@@@   ") is None
    assert normalize_telegram_username("  @Alice_TG_01  ") == "Alice_TG_01"
    assert AccountService.normalize_telegram_username("@BobCase") == "BobCase"


@pytest.mark.asyncio
async def test_accounts_api_username_crud_normalization_and_validation(tmp_path):
    """覆盖 POST/GET/PUT username 归一化、省略不覆盖、显式清空及超长校验。"""
    engine, sf = await _make_async_db(tmp_path, "api_crud.db")
    try:
        admin = await _seed_admin(sf, "admin_crud")
        token = create_access_token({"sub": admin.username, "uid": admin.id})
        headers = {"Authorization": f"Bearer {token}"}

        async def _override_get_db():
            async with sf() as s:
                yield s
                await s.commit()

        app.dependency_overrides[get_db] = _override_get_db
        try:
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                # 1. 创建带 @ 前缀与首尾空白的用户名：去 @ 且保留展示大小写
                r1 = await client.post(
                    "/api/accounts",
                    headers=headers,
                    json={
                        "name": "主号",
                        "username": "  @Alice_Main  ",
                        "phone": "+8613800001001",
                    },
                )
                assert r1.status_code == 200
                body1 = r1.json()
                assert body1["success"] is True
                acc1_id = body1["data"]["id"]
                assert body1["data"]["username"] == "Alice_Main"

                # 2. 创建传 "@" 或省略 username：归一为 None
                r2 = await client.post(
                    "/api/accounts",
                    headers=headers,
                    json={
                        "name": "空名号",
                        "username": "@",
                        "phone": "+8613800001002",
                    },
                )
                assert r2.status_code == 200
                assert r2.json()["data"]["username"] is None

                # 3. 列表与详情查询均返回 username
                r_list = await client.get("/api/accounts", headers=headers)
                assert r_list.status_code == 200
                by_id = {item["id"]: item for item in r_list.json()["data"]["items"]}
                assert by_id[acc1_id]["username"] == "Alice_Main"

                r_get = await client.get(f"/api/accounts/{acc1_id}", headers=headers)
                assert r_get.status_code == 200
                assert r_get.json()["data"]["username"] == "Alice_Main"

                # 4. PUT 未传 username 时绝不覆盖原值
                r_put_omit = await client.put(
                    f"/api/accounts/{acc1_id}",
                    headers=headers,
                    json={"name": "主号改名"},
                )
                assert r_put_omit.status_code == 200
                assert r_put_omit.json()["data"]["name"] == "主号改名"
                assert r_put_omit.json()["data"]["username"] == "Alice_Main"

                # 5. PUT 更新为新 username（带多个 @）
                r_put_update = await client.put(
                    f"/api/accounts/{acc1_id}",
                    headers=headers,
                    json={"username": "@@Alice_New"},
                )
                assert r_put_update.status_code == 200
                assert r_put_update.json()["data"]["username"] == "Alice_New"

                # 6. PUT 显式传 "" / "@" / null 均清空为 None
                for clear_val in ("", "@", None):
                    await client.put(
                        f"/api/accounts/{acc1_id}",
                        headers=headers,
                        json={"username": "TempName"},
                    )
                    r_clear = await client.put(
                        f"/api/accounts/{acc1_id}",
                        headers=headers,
                        json={"username": clear_val},
                    )
                    assert r_clear.status_code == 200
                    assert r_clear.json()["data"]["username"] is None

                # 7. 超长 username (>120) 触发 422 校验错误
                r_too_long_create = await client.post(
                    "/api/accounts",
                    headers=headers,
                    json={
                        "name": "超长",
                        "username": "a" * 121,
                        "phone": "+8613800001003",
                    },
                )
                assert r_too_long_create.status_code == 422

                r_too_long_update = await client.put(
                    f"/api/accounts/{acc1_id}",
                    headers=headers,
                    json={"username": "@" + "b" * 121},
                )
                assert r_too_long_update.status_code == 422
        finally:
            app.dependency_overrides.pop(get_db, None)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_verify_code_and_check_status_username_sync(tmp_path, monkeypatch):
    """覆盖 verify_code / check_status 写入、变更、清空与缺键/失败/登出保原值。"""
    engine, sf = await _make_async_db(tmp_path, "sync_username.db")
    try:
        admin = await _seed_admin(sf, "admin_sync")
        async with sf() as db:
            acc = Account(
                owner_user_id=admin.id,
                account_type=AccountType.USER,
                name="测试号",
                username="Initial_User",
                phone="+8613800002001",
                status=AccountStatus.PENDING_CODE,
                is_active=True,
            )
            db.add(acc)
            await db.commit()
            await db.refresh(acc)
            acc_id = acc.id

        # 1. verify_code 2FA / 失败：不改写原 username
        async def _sign_in_2fa(phone, code, password=""):
            return {"success": False, "need_2fa": True, "message": "2FA required"}

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in", _sign_in_2fa
        )
        async with sf() as db:
            res_2fa = await AccountService.verify_code(db, acc_id, admin.id, "12345")
            assert res_2fa["need_2fa"] is True
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username == "Initial_User"

        # 2. verify_code 成功但 mock user_info 不含 username 键：保留原值
        async def _sign_in_no_key(phone, code, password=""):
            return {
                "success": True,
                "session_data": "sess_1",
                "user_info": {"first_name": "测试号"},
            }

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in", _sign_in_no_key
        )
        async with sf() as db:
            res_ok1 = await AccountService.verify_code(db, acc_id, admin.id, "12345")
            assert res_ok1["success"] is True
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username == "Initial_User"

        # 3. verify_code 成功且携带 username：归一化更新（保留展示大小写）
        async def _sign_in_with_username(phone, code, password=""):
            return {
                "success": True,
                "session_data": "sess_2",
                "user_info": {"id": 1001, "first_name": "新名", "username": "@Sync_Login"},
            }

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in",
            _sign_in_with_username,
        )
        async with sf() as db:
            res_ok2 = await AccountService.verify_code(db, acc_id, admin.id, "12345")
            assert res_ok2["success"] is True
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username == "Sync_Login"
            assert refreshed.name == "新名"

        # 4. check_status active 且携带新 username：同步刷新
        async def _check_active_changed(sess):
            return {
                "status": "active",
                "user_info": {"id": 1001, "username": "Refreshed_User"},
            }

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.check_status",
            _check_active_changed,
        )
        async with sf() as db:
            st1 = await AccountService.check_status(db, acc_id, admin.id)
            assert st1["status"] == "active"
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username == "Refreshed_User"

        # 5. check_status active 但 mock 无 username 键：保留原值
        async def _check_active_no_key(sess):
            return {"status": "active", "user_info": {"id": 1001}}

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.check_status",
            _check_active_no_key,
        )
        async with sf() as db:
            await AccountService.check_status(db, acc_id, admin.id)
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username == "Refreshed_User"

        # 6. check_status logged_out：保留原值不清空
        async def _check_logged_out(sess):
            return {"status": "logged_out", "user_info": None}

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.check_status",
            _check_logged_out,
        )
        async with sf() as db:
            st_out = await AccountService.check_status(db, acc_id, admin.id)
            assert st_out["status"] == "logged_out"
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username == "Refreshed_User"

        # 7. check_status active 且 user_info["username"] = None：同步清空
        async def _check_active_cleared(sess):
            return {"status": "active", "user_info": {"id": 1001, "username": None}}

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.check_status",
            _check_active_cleared,
        )
        async with sf() as db:
            await AccountService.check_status(db, acc_id, admin.id)
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username is None

        # 8. verify_code 成功且 user_info["username"] = None：先置值再清空
        async with sf() as db:
            await AccountService.update(db, acc_id, admin.id, username="BeforeClear")
            await db.commit()

        async def _sign_in_clear_username(phone, code, password=""):
            return {
                "success": True,
                "session_data": "sess_3",
                "user_info": {"id": 1001, "first_name": "新名", "username": None},
            }

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in",
            _sign_in_clear_username,
        )
        async with sf() as db:
            await AccountService.verify_code(db, acc_id, admin.id, "12345")
        async with sf() as db:
            refreshed = await AccountService.get_by_id(db, acc_id, admin.id)
            assert refreshed.username is None
    finally:
        await engine.dispose()


def test_message_engine_extract_account_usernames_priority_and_compat():
    """MessageEngine._extract_account_usernames 优先读 Account.username，再合并 custom_vars 去重转小写。"""
    acc_col_only = SimpleNamespace(username="@Main_Handle", custom_vars_json="{}")
    assert MessageEngine._extract_account_usernames(acc_col_only) == ["main_handle"]

    acc_both = SimpleNamespace(
        username="Main_Handle",
        custom_vars_json=json.dumps(
            {"username": "@main_handle", "tg_username": "  @Backup_User "}
        ),
    )
    assert MessageEngine._extract_account_usernames(acc_both) == [
        "main_handle",
        "backup_user",
    ]

    acc_legacy_only = SimpleNamespace(
        username=None,
        custom_vars_json=json.dumps({"tg_username": "@Legacy_Only"}),
    )
    assert MessageEngine._extract_account_usernames(acc_legacy_only) == ["legacy_only"]

    acc_empty = SimpleNamespace(username=None, custom_vars_json="{}")
    assert MessageEngine._extract_account_usernames(acc_empty) == []


def test_template_renderer_account_username_priority_and_fallback():
    """{{account.username}} 优先读 Account.username，空值回退 custom_vars，均空返回空串。"""
    acc_primary = SimpleNamespace(
        id=1,
        name="大号",
        username="Primary_User",
        phone="+8613800000001",
        custom_vars_json=json.dumps(
            {"username": "Var_User", "tg_username": "TgVar_User"}
        ),
    )
    assert render_template("踢出 @{{account.username}}", account=acc_primary) == "踢出 @Primary_User"

    acc_fallback_var = SimpleNamespace(
        id=2,
        name="存量号1",
        username=None,
        phone="+8613800000002",
        custom_vars_json=json.dumps({"username": "@Legacy_User"}),
    )
    assert render_template("{{account.username}}", account=acc_fallback_var) == "Legacy_User"

    acc_fallback_tg = SimpleNamespace(
        id=3,
        name="存量号2",
        username="",
        phone="+8613800000003",
        custom_vars_json=json.dumps({"tg_username": "  @Legacy_TG "}),
    )
    assert render_template("{{account.username}}", account=acc_fallback_tg) == "Legacy_TG"

    acc_empty = SimpleNamespace(
        id=4,
        name="无用户名号",
        username=None,
        phone="+8613800000004",
        custom_vars_json="{}",
    )
    ctx_empty = build_account_template_context(acc_empty)
    assert ctx_empty["username"] == ""
    assert render_template("u={{account.username}}", account=acc_empty) == "u="

    # dict 形态兼容验证
    assert (
        render_template(
            "{{account.username}}",
            account={"name": "dict号", "username": None, "custom_vars": {"tg_username": "@DictFallback"}},
        )
        == "DictFallback"
    )
    assert (
        render_template(
            "{{account.username}}",
            account={"name": "dict号2", "username": "@DictCol", "custom_vars": {"username": "DictVar"}},
        )
        == "DictCol"
    )
