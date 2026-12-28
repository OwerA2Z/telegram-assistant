import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.task import Task
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.task_queue_service import TaskQueueService


def test_decode_messages_returns_valid_snapshot():
    item = TaskQueueItem(
        messages_json=json.dumps([
            {"content": "第一条", "delay_after_min": 1, "delay_after_max": 2},
        ], ensure_ascii=False)
    )

    assert TaskQueueService.decode_messages(item) == [
        {"content": "第一条", "delay_after_min": 1, "delay_after_max": 2},
    ]


def test_decode_messages_handles_legacy_or_invalid_snapshot():
    assert TaskQueueService.decode_messages(TaskQueueItem(messages_json="")) == []
    assert TaskQueueService.decode_messages(TaskQueueItem(messages_json="invalid")) == []
    assert TaskQueueService.decode_messages(TaskQueueItem(messages_json=json.dumps({}))) == []


def test_decode_messages_discards_invalid_entries_and_normalizes_delays():
    item = TaskQueueItem(
        messages_json=json.dumps([
            {"content": "有效消息", "delay_after_min": "2", "delay_after_max": 1},
            {"content": ""},
            {"content": "坏延迟", "delay_after_min": "not-a-number"},
            "not-a-message",
        ])
    )

    assert TaskQueueService.decode_messages(item) == [
        {"content": "有效消息", "delay_after_min": 2.0, "delay_after_max": 2.0},
        {"content": "坏延迟", "delay_after_min": 0.0, "delay_after_max": 0.0},
    ]


def test_queue_item_default_is_pending_and_available_fields_are_explicit():
    now = datetime.now(timezone.utc)
    item = TaskQueueItem(
        available_at=now,
        status=TaskQueueStatus.PENDING,
        max_attempts=1,
    )

    assert item.status == TaskQueueStatus.PENDING
    assert item.max_attempts == 1
    assert item.available_at == now
    assert item.execution_token is None


async def _make_memory_session_factory():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return engine, factory


@pytest.mark.asyncio
async def test_find_candidates_prevents_account_starvation_and_enforces_fifo():
    engine, factory = await _make_memory_session_factory()
    now = datetime.now(timezone.utc)
    try:
        async with factory() as db:
            user = AdminUser(username="tester", password_hash="x")
            db.add(user)
            await db.flush()
            acc1 = Account(owner_user_id=user.id, account_type=AccountType.USER, name="账号A")
            acc2 = Account(owner_user_id=user.id, account_type=AccountType.USER, name="账号B")
            acc3 = Account(owner_user_id=user.id, account_type=AccountType.USER, name="账号C")
            db.add_all([acc1, acc2, acc3])
            await db.flush()

            # 账号A 队首正在运行，后面积压 5 条 pending —— 不得阻塞账号B，且账号A的后续记录不可被捞出。
            running_a = TaskQueueItem(
                owner_user_id=user.id,
                account_id=acc1.id,
                status=TaskQueueStatus.RUNNING,
                available_at=now - timedelta(seconds=10),
            )
            db.add(running_a)
            for _ in range(5):
                db.add(
                    TaskQueueItem(
                        owner_user_id=user.id,
                        account_id=acc1.id,
                        status=TaskQueueStatus.PENDING,
                        available_at=now - timedelta(seconds=5),
                    )
                )

            # 账号B 有两条可执行记录，只应返回最早的一条（FIFO）。
            b1 = TaskQueueItem(
                owner_user_id=user.id,
                account_id=acc2.id,
                status=TaskQueueStatus.PENDING,
                available_at=now - timedelta(seconds=2),
            )
            b2 = TaskQueueItem(
                owner_user_id=user.id,
                account_id=acc2.id,
                status=TaskQueueStatus.PENDING,
                available_at=now - timedelta(seconds=1),
            )
            # 账号C 队首仍在未来延迟中，不应被捞出。
            c1 = TaskQueueItem(
                owner_user_id=user.id,
                account_id=acc3.id,
                status=TaskQueueStatus.DELAYED,
                available_at=now + timedelta(seconds=60),
            )
            db.add_all([b1, b2, c1])
            await db.commit()

            # 即使 limit=2，也必须绕过账号A的 5 条被阻塞记录直接找到账号B的队首。
            candidates = await TaskQueueService.find_candidates(db, limit=2)
            assert [item.id for item in candidates] == [b1.id]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cancel_and_retry_queue_item_lifecycle():
    engine, factory = await _make_memory_session_factory()
    now = datetime.now(timezone.utc)
    try:
        async with factory() as db:
            user1 = AdminUser(username="u1", password_hash="x")
            user2 = AdminUser(username="u2", password_hash="x")
            db.add_all([user1, user2])
            await db.flush()
            acc = Account(owner_user_id=user1.id, account_type=AccountType.USER, name="发信账号")
            grp = Group(owner_user_id=user1.id, name="测试群组")
            db.add_all([acc, grp])
            await db.flush()
            task = Task(owner_user_id=user1.id, name="定时任务", account_id=acc.id, group_id=grp.id)
            # CR-03 授权最小夹具隔离：将运行中记录挂到同账号独立任务，保留原取消/重试/计数全部断言
            running_task = Task(
                owner_user_id=user1.id, name="另一在途任务", account_id=acc.id, group_id=grp.id
            )
            db.add_all([task, running_task])
            await db.flush()

            pending_item = TaskQueueItem(
                task_id=task.id,
                owner_user_id=user1.id,
                account_id=acc.id,
                group_id=grp.id,
                status=TaskQueueStatus.PENDING,
                available_at=now,
                message_content="hello",
                messages_json=json.dumps([{"content": "hello", "delay_after_min": 0, "delay_after_max": 0}]),
            )
            running_item = TaskQueueItem(
                task_id=running_task.id,
                owner_user_id=user1.id,
                account_id=acc.id,
                group_id=grp.id,
                status=TaskQueueStatus.RUNNING,
                available_at=now,
            )
            db.add_all([pending_item, running_item])
            await db.commit()

            # 跨用户不可取消
            ok, _, _ = await TaskQueueService.cancel_item(db, pending_item.id, user2.id)
            assert not ok

            # 运行中不可取消
            ok, _, _ = await TaskQueueService.cancel_item(db, running_item.id, user1.id)
            assert not ok

            # 待执行记录可取消，且取消后支持基于原快照创建新的 pending 记录重试
            ok, _, cancelled = await TaskQueueService.cancel_item(db, pending_item.id, user1.id)
            assert ok and cancelled is not None
            assert cancelled.status == TaskQueueStatus.CANCELLED
            assert cancelled.account.name == "发信账号"
            assert cancelled.group.name == "测试群组"

            ok, _, retried = await TaskQueueService.retry_item(db, pending_item.id, user1.id)
            assert ok and retried is not None
            assert retried.id != pending_item.id
            assert retried.status == TaskQueueStatus.PENDING
            assert retried.message_content == "hello"
            assert retried.messages_json == pending_item.messages_json

            # 验证列表按 account_id/status 筛选及真实 count
            total_all = await TaskQueueService.count(db, user1.id, account_id=acc.id)
            assert total_all == 3
            pending_list = await TaskQueueService.get_all(
                db, user1.id, status=TaskQueueStatus.PENDING, account_id=acc.id
            )
            assert [item.id for item in pending_list] == [retried.id]
    finally:
        await engine.dispose()
