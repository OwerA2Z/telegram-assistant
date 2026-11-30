import asyncio
from contextlib import asynccontextmanager
import importlib
import json
from datetime import datetime, timezone
import time

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.task import Task, TaskStatus
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.message_engine import SendResult
from app.workers.task_executor import TaskExecutor

scheduler_module = importlib.import_module("app.workers.scheduler")
executor_module = importlib.import_module("app.workers.task_executor")


async def _setup_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return engine, factory


@pytest.mark.asyncio
async def test_interruptible_sleep_wakes_immediately_on_lock_lost():
    lock_lost = asyncio.Event()

    async def trigger():
        await asyncio.sleep(0.05)
        lock_lost.set()

    start = time.monotonic()
    trigger_task = asyncio.create_task(trigger())
    completed = await TaskExecutor._interruptible_sleep(5.0, lock_lost)
    elapsed = time.monotonic() - start
    await trigger_task

    assert completed is False
    assert elapsed < 1.0


@pytest.mark.asyncio
async def test_run_releases_db_session_during_send_and_propagates_real_error(monkeypatch):
    engine, raw_factory = await _setup_db()
    active_sessions = 0
    sessions_during_send: list[int] = []

    @asynccontextmanager
    async def tracked_factory():
        nonlocal active_sessions
        active_sessions += 1
        async with raw_factory() as session:
            try:
                yield session
            finally:
                active_sessions -= 1

    removed_jobs: list[int] = []

    async def fake_remove_task_job(task_id: int) -> bool:
        removed_jobs.append(task_id)
        return True

    async def fake_check_all(account_id: int, group_id: int) -> dict:
        return {"allowed": True, "reason": ""}

    async def fake_send(account, group, content, max_retries=3, session=None):
        # 断言网络发送期间不持有任何数据库连接。
        sessions_during_send.append(active_sessions)
        return SendResult(success=False, error="FloodWait: 120s", execution_time_ms=12.0)

    monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_task_job)
    monkeypatch.setattr(executor_module.rate_limiter, "check_all", fake_check_all)
    monkeypatch.setattr(executor_module.message_engine, "send", fake_send)

    try:
        async with raw_factory() as db:
            user = AdminUser(username="owner", password_hash="x")
            db.add(user)
            await db.flush()
            acc = Account(owner_user_id=user.id, account_type=AccountType.USER, name="账号1")
            grp = Group(owner_user_id=user.id, name="群组1")
            db.add_all([acc, grp])
            await db.flush()
            task = Task(
                owner_user_id=user.id,
                name="高危任务",
                account_id=acc.id,
                group_id=grp.id,
                max_retries=1,
                retry_count=0,
                status=TaskStatus.ACTIVE,
            )
            db.add(task)
            await db.flush()

            running_item = TaskQueueItem(
                task_id=task.id,
                owner_user_id=user.id,
                account_id=acc.id,
                group_id=grp.id,
                status=TaskQueueStatus.RUNNING,
                available_at=datetime.now(timezone.utc),
                execution_token="tok-1",
                attempts=1,
                max_attempts=1,
                random_delay_min=0,
                random_delay_max=0,
                messages_json=json.dumps([
                    {"content": "第一条消息", "delay_after_min": 0, "delay_after_max": 0}
                ]),
            )
            # 同任务另一条尚未执行的排队记录，任务转为 FAILED 后应同步被取消。
            queued_next = TaskQueueItem(
                task_id=task.id,
                owner_user_id=user.id,
                account_id=acc.id,
                group_id=grp.id,
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc),
                messages_json=json.dumps([
                    {"content": "后续消息", "delay_after_min": 0, "delay_after_max": 0}
                ]),
            )
            db.add_all([running_item, queued_next])
            await db.commit()
            running_id = running_item.id
            queued_next_id = queued_next.id
            task_id = task.id

        executor = TaskExecutor()
        monkeypatch.setattr(executor, "release_account_lock", lambda *a, **kw: asyncio.sleep(0))

        await executor._run_queue_item(
            running_id,
            tracked_factory,
            account_lock_token="lock-tok",
            account_id_hint=acc.id,
            execution_token="tok-1",
        )

        # 验证发送期间 DB 活跃连接数为 0
        assert sessions_during_send == [0]
        # 验证达到最大连续失败上限后同步移除了定时调度 job
        assert removed_jobs == [task_id]

        async with raw_factory() as db:
            refreshed_item = await db.get(TaskQueueItem, running_id)
            refreshed_next = await db.get(TaskQueueItem, queued_next_id)
            refreshed_task = await db.get(Task, task_id)
            logs = (await db.execute(select(MessageLog))).scalars().all()

            assert refreshed_item.status == TaskQueueStatus.FAILED
            assert refreshed_item.last_error == "FloodWait: 120s"
            assert refreshed_task.status == TaskStatus.FAILED
            assert refreshed_next.status == TaskQueueStatus.CANCELLED
            assert len(logs) == 1
            assert logs[0].status == LogStatus.FAILED
            assert logs[0].error_message == "FloodWait: 120s"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cancellation_requeues_before_send_but_fails_after_send(monkeypatch):
    engine, factory = await _setup_db()
    try:
        async with factory() as db:
            user = AdminUser(username="owner2", password_hash="x")
            db.add(user)
            await db.flush()
            acc = Account(owner_user_id=user.id, account_type=AccountType.USER, name="账号2")
            grp = Group(owner_user_id=user.id, name="群组2")
            db.add_all([acc, grp])
            await db.flush()

            item_before = TaskQueueItem(
                owner_user_id=user.id,
                account_id=acc.id,
                group_id=grp.id,
                status=TaskQueueStatus.RUNNING,
                available_at=datetime.now(timezone.utc),
                execution_token="tok-before",
                attempts=1,
                max_attempts=1,
            )
            item_after = TaskQueueItem(
                owner_user_id=user.id,
                account_id=acc.id,
                group_id=grp.id,
                status=TaskQueueStatus.RUNNING,
                available_at=datetime.now(timezone.utc),
                execution_token="tok-after",
                attempts=1,
                max_attempts=1,
            )
            db.add_all([item_before, item_after])
            await db.commit()
            before_id, after_id = item_before.id, item_after.id

        executor = TaskExecutor()
        monkeypatch.setattr(executor, "release_account_lock", lambda *a, **kw: asyncio.sleep(0))

        # 场景 1：尚未开始发信就被取消 -> 应安全重排回 pending
        async def cancel_before_send(item_id, db_factory, lock_lost_event=None, execution_state=None):
            raise asyncio.CancelledError()

        monkeypatch.setattr(executor, "_run", cancel_before_send)
        with pytest.raises(asyncio.CancelledError):
            await executor._run_queue_item(
                before_id, factory, account_lock_token="l1", account_id_hint=acc.id, execution_token="tok-before"
            )

        # 场景 2：已进入发信阶段被取消 -> 必须标为 failed 防止重复发送
        async def cancel_after_send(item_id, db_factory, lock_lost_event=None, execution_state=None):
            if execution_state is not None:
                execution_state["has_started_sending"] = True
            raise asyncio.CancelledError()

        monkeypatch.setattr(executor, "_run", cancel_after_send)
        with pytest.raises(asyncio.CancelledError):
            await executor._run_queue_item(
                after_id, factory, account_lock_token="l2", account_id_hint=acc.id, execution_token="tok-after"
            )

        async with factory() as db:
            b = await db.get(TaskQueueItem, before_id)
            a = await db.get(TaskQueueItem, after_id)
            assert b.status == TaskQueueStatus.PENDING
            assert a.status == TaskQueueStatus.FAILED
            assert "避免重复发送" in (a.last_error or "")
    finally:
        await engine.dispose()
