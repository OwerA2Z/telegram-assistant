import asyncio
import secrets
import weakref
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable, Optional

from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.account import Account
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.task import ConflictPolicy
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus

# 进程内按运行事件循环 + account_id / task_set_id / task_id 分片的互斥锁：
# 使用 WeakKeyDictionary(loop -> dict[id, Lock]) 避免多事件循环测试下 asyncio.Lock 跨 loop 报错，
# 单循环生产进程内零额外开销且与 PostgreSQL 行级锁形成双重三层升序保护。
_ACCOUNT_ROW_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
    weakref.WeakKeyDictionary()
)
_TASK_SET_ROW_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
    weakref.WeakKeyDictionary()
)
_TASK_ROW_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
    weakref.WeakKeyDictionary()
)


def _get_loop_lock(
    store: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]",
    key: int,
) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    bucket = store.get(loop)
    if bucket is None:
        bucket = {}
        store[loop] = bucket
    lock = bucket.get(key)
    if lock is None:
        lock = asyncio.Lock()
        bucket[key] = lock
    return lock


def _get_account_local_lock(account_id: int) -> asyncio.Lock:
    return _get_loop_lock(_ACCOUNT_ROW_LOCKS, account_id)


def _get_task_set_local_lock(task_set_id: int) -> asyncio.Lock:
    return _get_loop_lock(_TASK_SET_ROW_LOCKS, task_set_id)


def _get_task_local_lock(task_id: int) -> asyncio.Lock:
    return _get_loop_lock(_TASK_ROW_LOCKS, task_id)


@asynccontextmanager
async def account_row_serial_guard(account_ids: Iterable[int]):
    """按 account_id 升序获取进程内串行保护锁，防止死锁。"""
    sorted_ids = sorted({int(aid) for aid in account_ids if aid is not None})
    locks = [_get_account_local_lock(aid) for aid in sorted_ids]
    acquired: list[asyncio.Lock] = []
    try:
        for lock in locks:
            await lock.acquire()
            acquired.append(lock)
        yield
    finally:
        for lock in reversed(acquired):
            lock.release()


@asynccontextmanager
async def three_level_serial_guard(
    *,
    account_ids: Iterable[int] = (),
    task_set_ids: Iterable[int] = (),
    task_ids: Iterable[int] = (),
):
    """
    CR-04 全局无死锁三层锁序（须持锁至 db.commit()/db.rollback() 完成）：
    Level 1: Account IDs ASC -> Level 2: TaskSet IDs ASC -> Level 3: Task IDs ASC。
    """
    sorted_accounts = sorted({int(aid) for aid in account_ids if aid is not None})
    sorted_sets = sorted({int(sid) for sid in task_set_ids if sid is not None})
    sorted_tasks = sorted({int(tid) for tid in task_ids if tid is not None})
    locks: list[asyncio.Lock] = [
        *(_get_account_local_lock(aid) for aid in sorted_accounts),
        *(_get_task_set_local_lock(sid) for sid in sorted_sets),
        *(_get_task_local_lock(tid) for tid in sorted_tasks),
    ]
    acquired: list[asyncio.Lock] = []
    try:
        for lock in locks:
            await lock.acquire()
            acquired.append(lock)
        yield
    finally:
        for lock in reversed(acquired):
            lock.release()


async def lock_db_rows_in_order(
    db: AsyncSession,
    *,
    account_ids: Iterable[int] = (),
    task_set_ids: Iterable[int] = (),
    task_ids: Iterable[int] = (),
) -> None:
    """在当前事务内按统一三层升序执行 DB FOR UPDATE 行锁（PG 强行锁，SQLite 安全兼容）。"""
    from app.models.task import Task
    from app.models.task_set import TaskSet

    sorted_accounts = sorted({int(aid) for aid in account_ids if aid is not None})
    sorted_sets = sorted({int(sid) for sid in task_set_ids if sid is not None})
    sorted_tasks = sorted({int(tid) for tid in task_ids if tid is not None})

    if sorted_accounts:
        await db.execute(
            select(Account.id)
            .where(Account.id.in_(sorted_accounts))
            .order_by(Account.id.asc())
            .with_for_update()
        )
    if sorted_sets:
        await db.execute(
            select(TaskSet.id)
            .where(TaskSet.id.in_(sorted_sets))
            .order_by(TaskSet.id.asc())
            .with_for_update()
        )
    if sorted_tasks:
        await db.execute(
            select(Task.id)
            .where(Task.id.in_(sorted_tasks))
            .order_by(Task.id.asc())
            .with_for_update()
        )


class AccountLockService:
    """账号级互斥锁服务：与 TaskQueueService.claim 共用 accounts 行锁串行锚点（CR-02）。"""

    @staticmethod
    async def acquire_locks(
        db: AsyncSession,
        owner_user_id: int,
        account_ids: Iterable[int],
        *,
        holder_type: str = "playbook_run",
        holder_id: int,
        ttl_seconds: int = 600,
        lock_mode: str = "playbook",
        require_active: bool = True,
        preexisting_conflict_ids_out: Optional[list[int]] = None,
    ) -> tuple[bool, Optional[str], str]:
        sorted_ids = sorted({int(aid) for aid in account_ids if aid is not None})
        if not sorted_ids:
            return False, None, "未指定需要加锁的账号"

        async with account_row_serial_guard(sorted_ids):
            now = datetime.now(timezone.utc)
            expires_at = now + timedelta(seconds=max(int(ttl_seconds), 10))
            lock_token = secrets.token_urlsafe(32)

            try:
                # 1. 与 TaskQueueService.claim 共用同一串行锚点：按 account_id 升序锁 accounts 行
                acc_result = await db.execute(
                    select(Account)
                    .where(Account.id.in_(sorted_ids))
                    .order_by(Account.id.asc())
                    .with_for_update()
                )
                accounts = list(acc_result.scalars().all())
                found_map = {acc.id: acc for acc in accounts}
                if len(found_map) != len(sorted_ids):
                    await db.rollback()
                    return False, None, "部分参与账号不存在"

                for aid in sorted_ids:
                    acc = found_map[aid]
                    if acc.owner_user_id != owner_user_id:
                        await db.rollback()
                        return False, None, f"账号 {aid} 不属于当前管理员"
                    if require_active and not acc.is_active:
                        await db.rollback()
                        return False, None, f"账号 {acc.name or aid} 已停用，无法加锁执行"

                # 2. 清理这批账号的已过期锁
                await db.execute(
                    delete(AccountExclusiveLock).where(
                        AccountExclusiveLock.account_id.in_(sorted_ids),
                        AccountExclusiveLock.expires_at <= now,
                    )
                )

                # 3. 检查是否仍有未过期冲突锁
                conflict_result = await db.execute(
                    select(AccountExclusiveLock).where(
                        AccountExclusiveLock.account_id.in_(sorted_ids),
                        AccountExclusiveLock.expires_at > now,
                    )
                )
                conflicts = list(conflict_result.scalars().all())
                if conflicts:
                    conflict_ids = [str(c.account_id) for c in conflicts]
                    await db.rollback()
                    return (
                        False,
                        None,
                        f"账号 {', '.join(conflict_ids)} 正被其他任务/剧本占用",
                    )

                # 4. 按升序原子插入全部互斥锁
                for aid in sorted_ids:
                    db.add(
                        AccountExclusiveLock(
                            account_id=aid,
                            owner_user_id=owner_user_id,
                            lock_mode=lock_mode,
                            holder_type=holder_type,
                            holder_id=holder_id,
                            lock_token=lock_token,
                            acquired_at=now,
                            expires_at=expires_at,
                        )
                    )

                # CR-02：在同一加锁事务（已持 accounts FOR UPDATE）提交前快照既有冲突队列项 ID 集合，
                # 仅在 commit() 成功后回填，杜绝加锁后新入队等待项被误取消。
                captured_conflict_ids: Optional[list[int]] = None
                if preexisting_conflict_ids_out is not None:
                    conflict_q_res = await db.execute(
                        select(TaskQueueItem.id)
                        .where(
                            TaskQueueItem.account_id.in_(sorted_ids),
                            TaskQueueItem.conflict_policy == ConflictPolicy.BLOCK_WHEN_BUSY,
                            TaskQueueItem.status.in_(
                                (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                            ),
                        )
                        .order_by(TaskQueueItem.id.asc())
                    )
                    captured_conflict_ids = [
                        int(qid) for qid in conflict_q_res.scalars().all()
                    ]

                await db.commit()
                if preexisting_conflict_ids_out is not None and captured_conflict_ids is not None:
                    preexisting_conflict_ids_out[:] = captured_conflict_ids
                return True, lock_token, ""
            except IntegrityError:
                await db.rollback()
                return False, None, "并发加锁冲突，部分账号已被占用"
            except Exception as exc:
                await db.rollback()
                return False, None, f"加锁失败: {exc}"

    @staticmethod
    async def wait_accounts_drained(
        session_factory,
        account_ids: Iterable[int],
        lock_token: str,
        *,
        timeout_seconds: float = 15.0,
        poll_interval: float = 0.2,
        check_cancelled: Optional[Callable[[], bool]] = None,
    ) -> tuple[bool, str]:
        """事务外短轮询等待参与账号在途 RUNNING 队列项排空，并每轮复核 lock_token。"""
        sorted_ids = sorted({int(aid) for aid in account_ids if aid is not None})
        if not sorted_ids:
            return True, ""

        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(timeout_seconds, 0.0)

        while True:
            if check_cancelled and check_cancelled():
                return False, "剧本运行已取消"

            async with session_factory() as db:
                valid = await AccountLockService.is_lock_valid(db, sorted_ids, lock_token)
                if not valid:
                    return False, "互斥锁已被强制释放或过期"

                running_res = await db.execute(
                    select(TaskQueueItem.id)
                    .where(
                        TaskQueueItem.account_id.in_(sorted_ids),
                        TaskQueueItem.status == TaskQueueStatus.RUNNING,
                    )
                    .limit(1)
                )
                if running_res.scalar_one_or_none() is None:
                    return True, ""

            if loop.time() >= deadline:
                return False, f"等待账号在途队列任务排空超时（>{timeout_seconds}s）"

            await asyncio.sleep(min(poll_interval, max(deadline - loop.time(), 0.01)))

    @staticmethod
    async def is_lock_valid(
        db: AsyncSession,
        account_ids: Iterable[int],
        lock_token: Optional[str],
    ) -> bool:
        if not lock_token:
            return False
        sorted_ids = sorted({int(aid) for aid in account_ids if aid is not None})
        if not sorted_ids:
            return True
        now = datetime.now(timezone.utc)
        res = await db.execute(
            select(AccountExclusiveLock.account_id).where(
                AccountExclusiveLock.account_id.in_(sorted_ids),
                AccountExclusiveLock.lock_token == lock_token,
                AccountExclusiveLock.expires_at > now,
            )
        )
        held = set(res.scalars().all())
        return held == set(sorted_ids)

    @staticmethod
    async def renew_locks_by_token(
        db: AsyncSession,
        lock_token: str,
        ttl_seconds: int,
    ) -> int:
        if not lock_token:
            return 0
        now = datetime.now(timezone.utc)
        new_expires_at = now + timedelta(seconds=max(int(ttl_seconds), 10))
        res = await db.execute(
            update(AccountExclusiveLock)
            .where(
                AccountExclusiveLock.lock_token == lock_token,
                AccountExclusiveLock.expires_at > now,
            )
            .values(expires_at=new_expires_at)
        )
        await db.commit()
        return int(res.rowcount or 0)

    @staticmethod
    async def release_locks_by_token(db: AsyncSession, lock_token: Optional[str]) -> int:
        """严格按 lock_token 释放互斥锁，绝不误删已被他人重新占用的新锁。"""
        if not lock_token:
            return 0
        res = await db.execute(
            delete(AccountExclusiveLock).where(AccountExclusiveLock.lock_token == lock_token)
        )
        await db.commit()
        return int(res.rowcount or 0)

    @staticmethod
    async def is_account_locked(
        db: AsyncSession,
        account_id: int,
        now: Optional[datetime] = None,
    ) -> bool:
        check_now = now or datetime.now(timezone.utc)
        res = await db.execute(
            select(AccountExclusiveLock.id)
            .where(
                AccountExclusiveLock.account_id == account_id,
                AccountExclusiveLock.expires_at > check_now,
            )
            .limit(1)
        )
        return res.scalar_one_or_none() is not None

    @staticmethod
    async def get_active_locks_map(
        db: AsyncSession,
        owner_user_id: int,
    ) -> dict[int, AccountExclusiveLock]:
        locks = await AccountLockService.list_active_locks(db, owner_user_id)
        return {lock.account_id: lock for lock in locks}

    @staticmethod
    async def list_active_locks(
        db: AsyncSession,
        owner_user_id: int,
    ) -> list[AccountExclusiveLock]:
        now = datetime.now(timezone.utc)
        res = await db.execute(
            select(AccountExclusiveLock)
            .options(selectinload(AccountExclusiveLock.account))
            .where(
                AccountExclusiveLock.owner_user_id == owner_user_id,
                AccountExclusiveLock.expires_at > now,
            )
            .order_by(AccountExclusiveLock.account_id.asc())
        )
        return list(res.scalars().all())

    @staticmethod
    async def force_release_account_lock(
        db: AsyncSession,
        owner_user_id: int,
        account_id: int,
    ) -> tuple[bool, str]:
        acc_res = await db.execute(
            select(Account).where(
                Account.id == account_id,
                Account.owner_user_id == owner_user_id,
            )
        )
        if acc_res.scalar_one_or_none() is None:
            return False, "账号不存在或无权操作"

        res = await db.execute(
            delete(AccountExclusiveLock).where(
                AccountExclusiveLock.account_id == account_id,
                AccountExclusiveLock.owner_user_id == owner_user_id,
            )
        )
        await db.commit()
        if not res.rowcount:
            return True, "该账号当前无有效互斥锁"
        return True, "已强制释放账号互斥锁"

    @staticmethod
    async def cleanup_expired_locks(db: AsyncSession) -> int:
        now = datetime.now(timezone.utc)
        res = await db.execute(
            delete(AccountExclusiveLock).where(AccountExclusiveLock.expires_at <= now)
        )
        await db.commit()
        return int(res.rowcount or 0)
