from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from weakref import WeakKeyDictionary

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

_LOOP_LOCKS: WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[int, str], asyncio.Lock]
] = WeakKeyDictionary()


def _get_owner_lock(owner_user_id: int, scope: str) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    bucket = _LOOP_LOCKS.get(loop)
    if bucket is None:
        bucket = {}
        _LOOP_LOCKS[loop] = bucket
    key = (int(owner_user_id), str(scope))
    lock = bucket.get(key)
    if lock is None:
        lock = asyncio.Lock()
        bucket[key] = lock
    return lock


@asynccontextmanager
async def owner_write_guard(db: AsyncSession, owner_user_id: int, scope: str):
    """
    同 owner 按业务域串行写保护原语（CR-02 / CR-04）：
    - 进程内按 (event_loop, owner_user_id, scope) 获取 asyncio.Lock，覆盖 SQLite 与同进程并发；
    - PostgreSQL 等非 SQLite 引擎在锁内对 admin_users 目标行加 FOR UPDATE 行锁，覆盖多 worker 跨进程并发；
    - 调用方必须在 with 块内完成校验、写入与 await db.commit()，确保锁严格包裹至事务提交之后再释放。
    """
    lock = _get_owner_lock(owner_user_id, scope)
    async with lock:
        bind = db.get_bind()
        if bind is not None and bind.dialect.name != "sqlite":
            await db.execute(
                text("SELECT id FROM admin_users WHERE id = :owner_user_id FOR UPDATE"),
                {"owner_user_id": int(owner_user_id)},
            )
        yield
