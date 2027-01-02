"""账号宗门 custom_vars.sect 持久化与 {{account.sect}} 模板渲染回归测试。"""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.admin_user import AdminUser
from app.services.template_renderer import (
    TemplateRenderError,
    build_account_template_context,
    render_template,
)


async def _make_async_db(tmp_path: Path, name: str = "account_sect.db"):
    register_models()
    db_file = tmp_path / name
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    return engine, session_factory


async def _seed_admin(session_factory, username: str = "admin_sect") -> AdminUser:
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


@pytest.mark.asyncio
async def test_accounts_api_sect_custom_vars_crud_and_limit_200(tmp_path):
    """覆盖 POST/GET/PUT 读写 custom_vars.sect、自由输入、清空删键、共存字段与 limit=200。"""
    engine, sf = await _make_async_db(tmp_path, "sect_api_crud.db")
    try:
        admin = await _seed_admin(sf)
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
                # 1. 创建预设宗门账号，同时携带 elements / realm / tags / username
                r1 = await client.post(
                    "/api/accounts",
                    headers=headers,
                    json={
                        "name": "凌霄大号",
                        "username": "@lingxiao_01",
                        "phone": "+8613800003001",
                        "tags": ["大号", "宗门战"],
                        "custom_vars": {
                            "sect": "凌霄宫",
                            "elements": "金,水",
                            "realm": "元婴初期",
                        },
                    },
                )
                assert r1.status_code == 200
                acc1 = r1.json()["data"]
                acc1_id = acc1["id"]
                assert acc1["custom_vars"] == {
                    "sect": "凌霄宫",
                    "elements": "金,水",
                    "realm": "元婴初期",
                }
                assert acc1["username"] == "lingxiao_01"
                assert acc1["tags"] == ["大号", "宗门战"]

                # 2. 创建自定义宗门账号（非预设）
                r2 = await client.post(
                    "/api/accounts",
                    headers=headers,
                    json={
                        "name": "散修号",
                        "phone": "+8613800003002",
                        "custom_vars": {"sect": "太南谷"},
                    },
                )
                assert r2.status_code == 200
                acc2_id = r2.json()["data"]["id"]
                assert r2.json()["data"]["custom_vars"] == {"sect": "太南谷"}

                # 3. 创建未设宗门账号，不写入空 sect 键
                r3 = await client.post(
                    "/api/accounts",
                    headers=headers,
                    json={
                        "name": "无宗门号",
                        "phone": "+8613800003003",
                        "custom_vars": {},
                    },
                )
                assert r3.status_code == 200
                acc3_id = r3.json()["data"]["id"]
                assert "sect" not in r3.json()["data"]["custom_vars"]

                # 4. GET /api/accounts?skip=0&limit=200 返回三者 custom_vars
                r_list = await client.get(
                    "/api/accounts",
                    headers=headers,
                    params={"skip": 0, "limit": 200},
                )
                assert r_list.status_code == 200
                list_data = r_list.json()["data"]
                assert list_data["total"] == 3
                by_id = {item["id"]: item for item in list_data["items"]}
                assert by_id[acc1_id]["custom_vars"]["sect"] == "凌霄宫"
                assert by_id[acc2_id]["custom_vars"]["sect"] == "太南谷"
                assert "sect" not in by_id[acc3_id]["custom_vars"]

                # 5. PUT 仅更新名称（未传 custom_vars）：不覆盖 custom_vars.sect
                r_partial = await client.put(
                    f"/api/accounts/{acc2_id}",
                    headers=headers,
                    json={"name": "散修改名号"},
                )
                assert r_partial.status_code == 200
                assert r_partial.json()["data"]["name"] == "散修改名号"
                assert r_partial.json()["data"]["custom_vars"] == {"sect": "太南谷"}

                # 6. PUT 切换为 5 字宗门「魔道血刹宗」，保持其余字段不丢失
                r_change = await client.put(
                    f"/api/accounts/{acc1_id}",
                    headers=headers,
                    json={
                        "custom_vars": {
                            "sect": "魔道血刹宗",
                            "elements": "金,水",
                            "realm": "元婴初期",
                        }
                    },
                )
                assert r_change.status_code == 200
                assert r_change.json()["data"]["custom_vars"] == {
                    "sect": "魔道血刹宗",
                    "elements": "金,水",
                    "realm": "元婴初期",
                }
                assert r_change.json()["data"]["username"] == "lingxiao_01"
                assert r_change.json()["data"]["tags"] == ["大号", "宗门战"]

                # 7. PUT 清空宗门（删除 sect 键），保留 elements 与 realm
                r_clear = await client.put(
                    f"/api/accounts/{acc1_id}",
                    headers=headers,
                    json={
                        "custom_vars": {
                            "elements": "金,水",
                            "realm": "元婴初期",
                        }
                    },
                )
                assert r_clear.status_code == 200
                cleared_vars = r_clear.json()["data"]["custom_vars"]
                assert "sect" not in cleared_vars
                assert cleared_vars == {
                    "elements": "金,水",
                    "realm": "元婴初期",
                }

                # 回读详情确认落库一致
                r_get = await client.get(f"/api/accounts/{acc1_id}", headers=headers)
                assert r_get.status_code == 200
                assert "sect" not in r_get.json()["data"]["custom_vars"]
        finally:
            app.dependency_overrides.pop(get_db, None)
    finally:
        await engine.dispose()


def test_template_renderer_account_sect_variable():
    """验证 {{account.sect}} 对 ORM 对象、字典形态及清空后缺失语义的渲染行为。"""
    acc_orm = SimpleNamespace(
        id=10,
        name="韩立",
        username="hanli_tg",
        phone="+8613800003010",
        custom_vars_json=json.dumps(
            {"sect": "落云宗", "elements": "木,水", "realm": "元婴中期"},
            ensure_ascii=False,
        ),
    )
    ctx = build_account_template_context(acc_orm)
    assert ctx["sect"] == "落云宗"
    assert (
        render_template(
            "宗门：{{account.sect}}｜五行：{{account.elements}}｜境界：{{account.realm}}",
            account=acc_orm,
        )
        == "宗门：落云宗｜五行：木,水｜境界：元婴中期"
    )

    # dict 形态兼容验证
    assert (
        render_template(
            "当前宗门：{{account.sect}}",
            account={
                "id": 11,
                "name": "南宫婉",
                "custom_vars": {"sect": "掩月宗"},
            },
        )
        == "当前宗门：掩月宗"
    )

    # 清空 sect 后引用 {{account.sect}} 应按未定义变量规范报错
    acc_no_sect = SimpleNamespace(
        id=12,
        name="无宗门",
        username=None,
        phone="+8613800003012",
        custom_vars_json=json.dumps({"elements": "火"}, ensure_ascii=False),
    )
    with pytest.raises(TemplateRenderError):
        render_template("宗门：{{account.sect}}", account=acc_no_sect)
