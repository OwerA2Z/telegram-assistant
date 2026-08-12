import asyncio
import random
import secrets
import time
from datetime import datetime, timezone

from loguru import logger
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from app.db.redis import redis
from app.models.account import Account
from app.models.group import Group
from app.models.message_log import LogStatus
from app.models.task import Task, TaskStatus
from app.models.task_queue_item import TaskQueueItem
from app.services.message_engine import message_engine
from app.services.message_log_service import MessageLogService
from app.services.task_queue_service import TaskQueueService
from app.workers.rate_limiter import rate_limiter


DISTRIBUTED_LOCK_TTL = 3600
QUEUE_POLL_INTERVAL = 1
RUNNING_LEASE_SECONDS = DISTRIBUTED_LOCK_TTL

_COMPARE_AND_DELETE_LOCK = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""
_COMPARE_AND_EXTEND_LOCK = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('expire', KEYS[1], ARGV[2])
end
return 0
"""


class TaskExecutor:
    def __init__(self):
        self._worker_task: asyncio.Task | None = None
        self._running_tasks: set[asyncio.Task] = set()
        self._stopping = False

    def start_worker(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._stopping = False
            self._worker_task = asyncio.create_task(self._worker_loop())
            logger.info("Task queue worker started")

    async def stop_worker(self) -> None:
        self._stopping = True
        if self._worker_task:
            self._worker_task.cancel()
            await asyncio.gather(self._worker_task, return_exceptions=True)
            self._worker_task = None
        # 优雅关停时等待当前队列实例完成，避免已发送的消息因强制取消而被重复执行。
        if self._running_tasks:
            await asyncio.gather(*self._running_tasks, return_exceptions=True)
        logger.info("Task queue worker stopped")

    async def _worker_loop(self) -> None:
        while not self._stopping:
            try:
                await self._recover_stale_items()
                await self._dispatch_available_items()
                await asyncio.sleep(QUEUE_POLL_INTERVAL)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"Task queue polling error: {exc}")
                await asyncio.sleep(QUEUE_POLL_INTERVAL)

    async def _recover_stale_items(self) -> None:
        from app.db.session import async_session_factory

        async with async_session_factory() as db:
            recovered = await TaskQueueService.recover_stale_running(
                db, RUNNING_LEASE_SECONDS
            )
            if recovered:
                logger.warning(f"Recovered {recovered} stale task queue item(s)")

    async def _dispatch_available_items(self) -> None:
        from app.db.session import async_session_factory

        # 一次最多领取 20 条，不同账号可以并发；先抢账号锁再写 running，避免误领下一条。
        for _ in range(20):
            async with async_session_factory() as db:
                candidate = await TaskQueueService.find_candidate(db)
                if not candidate:
                    return
                account_lock_token = None
                if candidate.account_id is not None:
                    account_lock_token = await self.acquire_account_lock(candidate.account_id)
                    if not account_lock_token:
                        return
                item = await TaskQueueService.claim(db, candidate.id)
            if not item:
                if candidate.account_id is not None and account_lock_token:
                    await self.release_account_lock(candidate.account_id, account_lock_token)
                continue
            task = asyncio.create_task(
                self._run_queue_item(item.id, async_session_factory, account_lock_token)
            )
            self._running_tasks.add(task)
            task.add_done_callback(self._running_tasks.discard)

    async def enqueue(self, task_id: int, db_factory) -> TaskQueueItem | None:
        """创建持久化队列记录；调用方不等待实际发送完成。"""
        async with db_factory() as db:
            task = await db.get(Task, task_id)
            if not task:
                return None
            item = await TaskQueueService.enqueue(db, task)
            await db.commit()
            return item

    async def acquire_account_lock(self, account_id: int) -> str | None:
        key = f"lock:telegram-account:{account_id}"
        token = secrets.token_urlsafe(32)
        acquired = await redis.set(key, token, nx=True, ex=DISTRIBUTED_LOCK_TTL)
        return token if acquired else None

    async def release_account_lock(self, account_id: int, token: str) -> None:
        await redis.eval(
            _COMPARE_AND_DELETE_LOCK,
            1,
            f"lock:telegram-account:{account_id}",
            token,
        )

    async def renew_account_lock(self, account_id: int, token: str) -> bool:
        renewed = await redis.eval(
            _COMPARE_AND_EXTEND_LOCK,
            1,
            f"lock:telegram-account:{account_id}",
            token,
            DISTRIBUTED_LOCK_TTL,
        )
        return bool(renewed)

    async def _heartbeat(
        self,
        item_id: int,
        account_id: int | None,
        token: str | None,
        stop_event: asyncio.Event,
        db_factory,
    ) -> None:
        # 心跳频率独立于锁 TTL，确保较短的恢复窗口不会误判长任务。
        interval = 30
        while True:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
                return
            except TimeoutError:
                if account_id is not None and token is not None:
                    if not await self.renew_account_lock(account_id, token):
                        logger.warning(f"Queue item {item_id}: account lock ownership lost")
                        return
                async with db_factory() as db:
                    await TaskQueueService.touch(db, item_id)

    async def _run_queue_item(
        self,
        item_id: int,
        db_factory,
        account_lock_token: str | None = None,
    ) -> None:
        account_id: int | None = None
        heartbeat_stop = asyncio.Event()
        heartbeat_task: asyncio.Task | None = None
        try:
            async with db_factory() as db:
                item = await self._load_queue_item(db, item_id)
                if not item:
                    logger.error(f"Queue item {item_id} not found")
                    return
                account_id = item.account_id

            if account_id is not None and account_lock_token is None:
                account_lock_token = await self.acquire_account_lock(account_id)
                if not account_lock_token:
                    # 领取成功但账号锁被其他实例占用，恢复为可重试状态，不丢失队列记录。
                    async with db_factory() as db:
                        await TaskQueueService.fail(db, item_id, "账号正在其他 worker 执行")
                    return

            heartbeat_task = asyncio.create_task(
                self._heartbeat(
                    item_id,
                    account_id,
                    account_lock_token,
                    heartbeat_stop,
                    db_factory,
                )
            )
            success = await self._run(item_id, db_factory)
            async with db_factory() as db:
                if success:
                    await TaskQueueService.complete(db, item_id)
                else:
                    await TaskQueueService.fail(db, item_id, "任务执行失败，请查看发送日志")
        except asyncio.CancelledError:
            # 应用优雅关停时不要留下长时间 running；进程崩溃则由 heartbeat 租约恢复。
            try:
                async with db_factory() as db:
                    await TaskQueueService.requeue_running(db, item_id)
            except Exception as exc:
                logger.error(f"Queue item {item_id}: requeue on cancellation failed: {exc}")
            raise
        except Exception as exc:
            logger.exception(f"Queue item {item_id} failed unexpectedly: {exc}")
            async with db_factory() as db:
                await TaskQueueService.fail(db, item_id, str(exc))
        finally:
            heartbeat_stop.set()
            if heartbeat_task:
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
            if account_id is not None and account_lock_token:
                await self.release_account_lock(account_id, account_lock_token)

    @staticmethod
    async def _load_queue_item(db, item_id: int) -> TaskQueueItem | None:
        result = await db.execute(
            select(TaskQueueItem)
            .options(selectinload(TaskQueueItem.task).selectinload(Task.messages))
            .where(TaskQueueItem.id == item_id)
        )
        return result.scalar_one_or_none()

    @staticmethod
    def _build_message_batch(task: Task) -> list[dict]:
        if getattr(task, "messages", None):
            return [
                {
                    "content": item.content,
                    "delay_after_min": item.delay_after_min,
                    "delay_after_max": item.delay_after_max,
                }
                for item in sorted(task.messages, key=lambda row: row.sort_order)
                if item.content
            ]
        if task.message_content:
            return [{"content": task.message_content, "delay_after_min": 0.0, "delay_after_max": 0.0}]
        return []

    async def _run(self, item_id: int, db_factory) -> bool:
        start_time = time.time()
        async with db_factory() as db:
            queue_item = await self._load_queue_item(db, item_id)
            if not queue_item or not queue_item.task:
                logger.error(f"Queue item {item_id}: task record not found")
                return False
            task = queue_item.task

            if not queue_item.account_id or not queue_item.group_id:
                logger.error(f"Queue item {item_id}: missing account or group")
                return False

            account = await db.get(Account, queue_item.account_id)
            group = await db.get(Group, queue_item.group_id)
            if not account or not group:
                logger.error(f"Queue item {item_id}: account or group not found")
                return False
            if account.owner_user_id != task.owner_user_id or group.owner_user_id != task.owner_user_id:
                logger.error(f"Queue item {item_id}: owner mismatch")
                return False

            message_batch = self._build_message_batch(task)
            if not message_batch:
                logger.error(f"Queue item {item_id}: no message content configured")
                return False

            # 任务定义自身的随机延迟仍然保留；账号队列间隔由 available_at 控制。
            delay = random.uniform(task.random_delay_min, task.random_delay_max)
            await asyncio.sleep(delay)

            any_failed = False
            for index, message in enumerate(message_batch):
                if task.end_time and datetime.now(timezone.utc) > task.end_time:
                    any_failed = True
                    break
                rate_check = await rate_limiter.check_all(account.id, group.id)
                if not rate_check["allowed"]:
                    log = await MessageLogService.create(
                        db, owner_user_id=task.owner_user_id, task_id=task.id,
                        account_id=account.id, group_id=group.id,
                        message_content=message["content"], status=LogStatus.FAILED,
                    )
                    await MessageLogService.update_result(
                        db, log.id, LogStatus.FAILED,
                        error_message=rate_check["reason"],
                        execution_time_ms=(time.time() - start_time) * 1000,
                    )
                    any_failed = True
                    break

                log = await MessageLogService.create(
                    db, owner_user_id=task.owner_user_id, task_id=task.id,
                    account_id=account.id, group_id=group.id,
                    message_content=message["content"], status=LogStatus.PENDING,
                )
                result = await message_engine.send(
                    account, group, message["content"], max_retries=task.max_retries
                )
                await MessageLogService.update_result(
                    db, log.id,
                    LogStatus.SUCCESS if result.success else LogStatus.FAILED,
                    error_message=result.error,
                    execution_time_ms=result.execution_time_ms,
                )
                if result.success:
                    group.last_sent_at = datetime.now(timezone.utc)
                else:
                    any_failed = True
                    break

                if index < len(message_batch) - 1:
                    next_delay = random.uniform(
                        message["delay_after_min"], message["delay_after_max"]
                    )
                    if next_delay > 0:
                        await asyncio.sleep(next_delay)

            task.last_run_at = datetime.now(timezone.utc)
            task.retry_count = task.retry_count + 1 if any_failed else 0
            if any_failed and task.retry_count >= task.max_retries:
                task.status = TaskStatus.FAILED
            await db.commit()
            return not any_failed


task_executor = TaskExecutor()
