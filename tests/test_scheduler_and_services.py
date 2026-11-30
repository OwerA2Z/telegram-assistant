from datetime import datetime, timezone
import json
import time

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services import task_service as task_service_module
from app.services.account_service import AccountService
from app.services.group_service import GroupService
from app.services.message_log_service import MessageLogService
from app.services.task_service import TaskService
from app.services.telethon_client import ClientState, TelethonManager
from app.workers.scheduler import build_trigger


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return engine, factory


def test_build_trigger_supports_cron_day_of_week():
    task = Task(
        name="每周任务",
        trigger_type=TriggerType.CRON,
        trigger_config=json.dumps({"day_of_week": "mon-fri", "hour": 9, "minute": 30}),
    )
    trigger = build_trigger(task)
    fields = {field.name: str(field) for field in trigger.fields}
    assert fields["day_of_week"] == "mon-fri"
    assert fields["hour"] == "9"
    assert fields["minute"] == "30"


@pytest.mark.asyncio
async def test_task_resume_re_registers_missing_scheduler_job(monkeypatch):
    engine, factory = await _make_db()
    added_ids: list[int] = []

    async def fake_resume_job(task_id: int) -> bool:
        return False

    async def fake_add_job(task: Task) -> bool:
        added_ids.append(task.id)
        return True

    monkeypatch.setattr(task_service_module, "resume_task_job", fake_resume_job)
    monkeypatch.setattr(task_service_module, "add_task_job", fake_add_job)

    try:
        async with factory() as db:
            user = AdminUser(username="sched", password_hash="x")
            db.add(user)
            await db.flush()
            task = Task(
                owner_user_id=user.id,
                name="重启前暂停的任务",
                status=TaskStatus.PAUSED,
                is_active=True,
            )
            db.add(task)
            await db.commit()

            resumed = await TaskService.resume(db, task.id, user.id)
            assert resumed is not None
            assert resumed.status == TaskStatus.ACTIVE
            assert added_ids == [task.id]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_account_and_group_count_return_true_totals():
    engine, factory = await _make_db()
    try:
        async with factory() as db:
            user = AdminUser(username="pager", password_hash="x")
            db.add(user)
            await db.flush()
            for idx in range(5):
                db.add(Account(owner_user_id=user.id, account_type=AccountType.USER, name=f"A{idx}"))
                db.add(Group(owner_user_id=user.id, name=f"G{idx}"))
            await db.commit()

            accounts_page = await AccountService.get_all(db, user.id, skip=0, limit=2)
            groups_page = await GroupService.get_all(db, user.id, skip=0, limit=2)
            assert len(accounts_page) == 2
            assert await AccountService.count(db, user.id) == 5
            assert len(groups_page) == 2
            assert await GroupService.count(db, user.id) == 5
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_telethon_manager_cleans_up_expired_and_signed_in_clients(monkeypatch):
    class _StubClient:
        def __init__(self):
            self.disconnected = False
            self.session = type("S", (), {"save": lambda self: "raw-session-str"})()

        async def sign_in(self, **kwargs):
            return None

        async def get_me(self):
            return type(
                "Me",
                (),
                {"id": 42, "username": "u", "first_name": "F", "last_name": "L", "phone": "+1000"},
            )()

        async def disconnect(self):
            self.disconnected = True

    manager = TelethonManager()
    expired_client = _StubClient()
    active_client = _StubClient()
    manager._clients["+10000001"] = ClientState(
        phone="+10000001",
        client=expired_client,
        phone_code_hash="h1",
        created_at=time.monotonic() - 999,
    )
    manager._clients["+10000002"] = ClientState(
        phone="+10000002",
        client=active_client,
        phone_code_hash="h2",
        created_at=time.monotonic(),
    )

    cleaned = await manager.cleanup_expired_pending_clients(ttl_seconds=600)
    assert cleaned == 1
    assert expired_client.disconnected is True
    assert "+10000001" not in manager._clients
    assert "+10000002" in manager._clients

    monkeypatch.setattr("app.services.telethon_client.encrypt_session", lambda s: f"enc:{s}")
    res = await manager.sign_in("+10000002", code="12345")
    assert res["success"] is True
    assert res["session_data"] == "enc:raw-session-str"
    # 登录成功后必须断开并移除临时客户端
    assert active_client.disconnected is True
    assert "+10000002" not in manager._clients


@pytest.mark.asyncio
async def test_message_log_delete_batch_delete_and_clear_enforce_ownership():
    engine, factory = await _make_db()
    try:
        async with factory() as db:
            u1 = AdminUser(username="log_u1", password_hash="x")
            u2 = AdminUser(username="log_u2", password_hash="x")
            db.add_all([u1, u2])
            await db.flush()

            l1 = await MessageLogService.create(
                db, owner_user_id=u1.id, message_content="m1", status=LogStatus.SUCCESS
            )
            l2 = await MessageLogService.create(
                db, owner_user_id=u1.id, message_content="m2", status=LogStatus.FAILED
            )
            l3 = await MessageLogService.create(
                db, owner_user_id=u1.id, message_content="m3", status=LogStatus.FAILED
            )
            l4 = await MessageLogService.create(
                db, owner_user_id=u1.id, message_content="m4", status=LogStatus.SUCCESS
            )
            other = await MessageLogService.create(
                db, owner_user_id=u2.id, message_content="other", status=LogStatus.FAILED
            )
            await db.commit()

            # 跨用户单删应拒绝
            assert await MessageLogService.delete(db, other.id, u1.id) is False
            assert await MessageLogService.delete(db, l1.id, u1.id) is True

            # 批量删除忽略他人日志和重复 ID
            deleted_batch = await MessageLogService.batch_delete(
                db, [l2.id, l2.id, other.id], u1.id
            )
            assert deleted_batch == 1

            # 按状态清空仅清除符合筛选条件且归属当前用户的日志
            cleared = await MessageLogService.clear(db, u1.id, status=LogStatus.FAILED)
            assert cleared == 1

            remaining_u1 = await MessageLogService.get_all(db, u1.id)
            remaining_u2 = await MessageLogService.get_all(db, u2.id)
            assert [row.id for row in remaining_u1] == [l4.id]
            assert [row.id for row in remaining_u2] == [other.id]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_task_batch_delete_cleans_jobs_and_pending_queue_and_isolates_owner(monkeypatch):
    engine, factory = await _make_db()
    removed_jobs: list[int] = []

    async def fake_remove_job(task_id: int) -> bool:
        removed_jobs.append(task_id)
        return True

    monkeypatch.setattr(task_service_module, "remove_task_job", fake_remove_job)

    try:
        async with factory() as db:
            u1 = AdminUser(username="batch_u1", password_hash="x")
            u2 = AdminUser(username="batch_u2", password_hash="x")
            db.add_all([u1, u2])
            await db.flush()

            t1 = Task(owner_user_id=u1.id, name="任务1", status=TaskStatus.ACTIVE)
            t2 = Task(owner_user_id=u1.id, name="任务2", status=TaskStatus.PAUSED)
            t3 = Task(owner_user_id=u2.id, name="他人任务", status=TaskStatus.ACTIVE)
            db.add_all([t1, t2, t3])
            await db.flush()

            q1 = TaskQueueItem(
                task_id=t1.id,
                owner_user_id=u1.id,
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc),
            )
            q3 = TaskQueueItem(
                task_id=t3.id,
                owner_user_id=u2.id,
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc),
            )
            db.add_all([q1, q3])
            await db.commit()

            deleted = await TaskService.batch_delete(db, [t1.id, t2.id, t3.id, t1.id], u1.id)
            await db.commit()

            assert deleted == 2
            assert set(removed_jobs) == {t1.id, t2.id}

            remaining_tasks = (await db.execute(select(Task))).scalars().all()
            assert [t.id for t in remaining_tasks] == [t3.id]

            refreshed_q1 = await db.get(TaskQueueItem, q1.id)
            refreshed_q3 = await db.get(TaskQueueItem, q3.id)
            assert refreshed_q1.status == TaskQueueStatus.CANCELLED
            assert refreshed_q3.status == TaskQueueStatus.PENDING
    finally:
        await engine.dispose()
