import asyncio
from dataclasses import dataclass
import random
import secrets
import time
from datetime import datetime, timezone

from loguru import logger
from sqlalchemy import select, update

from app.core.config import get_settings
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

settings = get_settings()

# 保留模块级常量名称以兼容历史调用及测试覆盖，默认值来源于配置且大幅缩短崩溃恢复窗口。
DISTRIBUTED_LOCK_TTL = settings.QUEUE_LOCK_TTL_SECONDS
QUEUE_POLL_INTERVAL = settings.QUEUE_POLL_INTERVAL_SECONDS
RUNNING_LEASE_SECONDS = settings.QUEUE_RUNNING_LEASE_SECONDS
HEARTBEAT_INTERVAL = settings.QUEUE_HEARTBEAT_INTERVAL_SECONDS
MAX_CONCURRENCY = settings.QUEUE_MAX_CONCURRENCY
SHUTDOWN_TIMEOUT = settings.QUEUE_SHUTDOWN_TIMEOUT_SECONDS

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


@dataclass
class ExecutionOutcome:
    success: bool
    error_message: str | None = None


class TaskExecutor:
    def __init__(self):
        self._worker_task: asyncio.Task | None = None
        self._running_tasks: set[asyncio.Task] = set()
        self._stopping = False
        self._stop_event = asyncio.Event()

    def start_worker(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._stopping = False
            self._stop_event = asyncio.Event()
            self._worker_task = asyncio.create_task(self._worker_loop())
            logger.info("Task queue worker started")

    async def stop_worker(self) -> None:
        self._stopping = True
        self._stop_event.set()
        if self._worker_task:
            self._worker_task.cancel()
            await asyncio.gather(self._worker_task, return_exceptions=True)
            self._worker_task = None
        # 优雅关停时有限度等待当前队列实例完成，超时后取消剩余任务避免进程无限挂起。
        if self._running_tasks:
            pending = list(self._running_tasks)
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending, return_exceptions=True),
                    timeout=SHUTDOWN_TIMEOUT,
                )
            except TimeoutError:
                logger.warning(
                    f"Task queue worker shutdown timed out after {SHUTDOWN_TIMEOUT}s, "
                    f"cancelling {len(pending)} remaining task(s)"
                )
                for task in pending:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        logger.info("Task queue worker stopped")

    async def _worker_loop(self) -> None:
        while not self._stopping:
            try:
                await self._recover_stale_items()
                await self._dispatch_available_items()
                await self._interruptible_sleep(QUEUE_POLL_INTERVAL, self._stop_event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"Task queue polling error: {exc}")
                await self._interruptible_sleep(QUEUE_POLL_INTERVAL, self._stop_event)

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

        # 单条 SQL 一次捞取所有可执行账号的队首记录，跳过被其他实例占用锁的账号。
        async with async_session_factory() as db:
            candidates = await TaskQueueService.find_candidates(db, limit=100)

        for candidate in candidates:
            if len(self._running_tasks) >= MAX_CONCURRENCY:
                break
            account_lock_token = None
            started = False
            try:
                if candidate.account_id is not None:
                    account_lock_token = await self.acquire_account_lock(candidate.account_id)
                    if not account_lock_token:
                        continue

                async with async_session_factory() as db:
                    item = await TaskQueueService.claim(db, candidate.id)
                if not item:
                    continue

                task = asyncio.create_task(
                    self._run_queue_item(
                        item.id,
                        async_session_factory,
                        account_lock_token=account_lock_token,
                        account_id_hint=candidate.account_id,
                        execution_token=item.execution_token,
                    )
                )
                self._running_tasks.add(task)
                task.add_done_callback(self._running_tasks.discard)
                started = True
            finally:
                # 领取或创建执行协程失败时不能遗留账号锁，否则会阻塞该账号直到 TTL 到期。
                if (
                    not started
                    and candidate.account_id is not None
                    and account_lock_token
                ):
                    await self.release_account_lock(candidate.account_id, account_lock_token)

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

    @staticmethod
    async def _interruptible_sleep(
        seconds: float,
        *events: asyncio.Event | None,
    ) -> bool:
        """可被事件立即打断的等待；返回 True 表示完整等待结束，False 表示被事件中断。"""
        active_events = [event for event in events if event is not None]
        if any(event.is_set() for event in active_events):
            return False
        if seconds <= 0:
            return True
        if not active_events:
            await asyncio.sleep(seconds)
            return True

        waiters = [asyncio.create_task(event.wait()) for event in active_events]
        try:
            done, _ = await asyncio.wait(
                waiters,
                timeout=seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            return len(done) == 0
        finally:
            for waiter in waiters:
                if not waiter.done():
                    waiter.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)

    async def _heartbeat(
        self,
        item_id: int,
        account_id: int | None,
        token: str | None,
        stop_event: asyncio.Event,
        lock_lost_event: asyncio.Event,
        db_factory,
        execution_token: str | None,
    ) -> None:
        # 周期续租 Redis 锁与数据库心跳，确保短租约窗口既能快速自愈又不会误杀长任务。
        interval = HEARTBEAT_INTERVAL
        while True:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
                return
            except TimeoutError:
                try:
                    if account_id is not None and token is not None:
                        if not await self.renew_account_lock(account_id, token):
                            logger.warning(f"Queue item {item_id}: account lock ownership lost")
                            lock_lost_event.set()
                            return
                    async with db_factory() as db:
                        touched = await TaskQueueService.touch(db, item_id, execution_token)
                        if not touched:
                            logger.warning(f"Queue item {item_id}: execution lease is no longer active")
                            lock_lost_event.set()
                            return
                except Exception as exc:
                    logger.exception(f"Queue item {item_id}: heartbeat failed: {exc}")
                    # 心跳失败时不能继续发送，否则 Redis 锁或数据库租约可能已经失效。
                    lock_lost_event.set()
                    return

    async def _run_queue_item(
        self,
        item_id: int,
        db_factory,
        account_lock_token: str | None = None,
        account_id_hint: int | None = None,
        execution_token: str | None = None,
    ) -> None:
        # 使用候选记录中的账号作为兜底，确保读取队列记录失败时仍能释放已取得的锁。
        account_id: int | None = account_id_hint
        heartbeat_stop = asyncio.Event()
        lock_lost_event = asyncio.Event()
        heartbeat_task: asyncio.Task | None = None
        execution_state = {"has_started_sending": False}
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
                    # 领取成功但账号锁被其他实例占用，必须恢复 pending，不能把锁竞争记成业务失败。
                    async with db_factory() as db:
                        await TaskQueueService.requeue_running(db, item_id, execution_token)
                    return

            heartbeat_task = asyncio.create_task(
                self._heartbeat(
                    item_id,
                    account_id,
                    account_lock_token,
                    heartbeat_stop,
                    lock_lost_event,
                    db_factory,
                    execution_token,
                )
            )
            outcome = await self._run(
                item_id,
                db_factory,
                lock_lost_event,
                execution_state=execution_state,
            )
            async with db_factory() as db:
                # 发送期间锁丢失时，结果归属不再可靠，不能继续推进同账号队列为成功。
                if outcome.success and not lock_lost_event.is_set():
                    await TaskQueueService.complete(db, item_id, execution_token)
                else:
                    error_message = outcome.error_message
                    if not error_message:
                        error_message = (
                            "执行期间账号锁或租约丢失"
                            if lock_lost_event.is_set()
                            else "任务执行失败，请查看发送日志"
                        )
                    await TaskQueueService.fail(
                        db, item_id, error_message, execution_token
                    )
        except asyncio.CancelledError:
            # 尚未开始实际发信时安全重排；一旦进入发信阶段则按结果未知标为失败，避免重复发送。
            try:
                async with db_factory() as db:
                    if execution_state["has_started_sending"]:
                        await TaskQueueService.fail(
                            db,
                            item_id,
                            "服务关停时任务已进入发送阶段，为避免重复发送未自动重排",
                            execution_token,
                        )
                    else:
                        await TaskQueueService.requeue_running(db, item_id, execution_token)
            except Exception as exc:
                logger.error(f"Queue item {item_id}: cleanup on cancellation failed: {exc}")
            raise
        except Exception as exc:
            logger.exception(f"Queue item {item_id} failed unexpectedly: {exc}")
            async with db_factory() as db:
                await TaskQueueService.fail(db, item_id, str(exc), execution_token)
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
            select(TaskQueueItem).where(TaskQueueItem.id == item_id)
        )
        return result.scalar_one_or_none()

    async def _finalize_task_status(
        self,
        db_factory,
        task_id: int | None,
        any_failed: bool,
    ) -> None:
        if not task_id:
            return
        should_remove_job = False
        async with db_factory() as db:
            task = await db.get(Task, task_id)
            if task:
                task.last_run_at = datetime.now(timezone.utc)
                task.retry_count = task.retry_count + 1 if any_failed else 0
                if any_failed and task.retry_count >= task.max_retries:
                    task.status = TaskStatus.FAILED
                    await TaskQueueService.cancel_pending_for_task(db, task.id)
                    should_remove_job = True
            await db.commit()
        if should_remove_job:
            # 任务达到最大连续失败上限后同步移除定时 job，避免继续空触发。
            from app.workers.scheduler import remove_task_job

            await remove_task_job(task_id)

    async def _run(
        self,
        item_id: int,
        db_factory,
        lock_lost_event: asyncio.Event | None = None,
        execution_state: dict[str, bool] | None = None,
    ) -> ExecutionOutcome:
        start_time = time.time()

        # 短事务 1：读取队列实例与关联实体并完成校验，随后立即归还数据库连接。
        async with db_factory() as db:
            queue_item = await self._load_queue_item(db, item_id)
            if not queue_item:
                logger.error(f"Queue item {item_id}: queue record not found")
                return ExecutionOutcome(False, "队列记录不存在")

            if not queue_item.account_id or not queue_item.group_id:
                logger.error(f"Queue item {item_id}: missing account or group")
                return ExecutionOutcome(False, "关联账号或群组已缺失")

            if lock_lost_event and lock_lost_event.is_set():
                logger.error(f"Queue item {item_id}: account lock lost before sending")
                return ExecutionOutcome(False, "发送前账号锁已丢失")

            account = await db.get(Account, queue_item.account_id)
            group = await db.get(Group, queue_item.group_id)
            if not account or not group:
                logger.error(f"Queue item {item_id}: account or group not found")
                return ExecutionOutcome(False, "关联账号或群组不存在")
            if (
                account.owner_user_id != queue_item.owner_user_id
                or group.owner_user_id != queue_item.owner_user_id
            ):
                logger.error(f"Queue item {item_id}: owner mismatch")
                return ExecutionOutcome(False, "账号或群组归属权校验失败")

            message_batch = TaskQueueService.decode_messages(queue_item)
            if not message_batch and queue_item.message_content:
                message_batch = [
                    {
                        "content": queue_item.message_content,
                        "delay_after_min": 0.0,
                        "delay_after_max": 0.0,
                    }
                ]
            if not message_batch:
                logger.error(f"Queue item {item_id}: no message content configured")
                return ExecutionOutcome(False, "未配置可发送的消息内容")

            if not await TaskQueueService.is_execution_active(
                db, item_id, queue_item.execution_token
            ):
                logger.warning(f"Queue item {item_id}: execution lease is no longer active")
                return ExecutionOutcome(False, "队列执行租约已失效")

            task_id = queue_item.task_id
            owner_user_id = queue_item.owner_user_id
            execution_token = queue_item.execution_token
            random_delay_min = queue_item.random_delay_min
            random_delay_max = queue_item.random_delay_max
            max_retries = queue_item.max_retries
            end_time = queue_item.end_time

        # 无 DB 连接占用：执行任务级随机延迟，且能即时响应锁丢失或服务关停信号。
        delay = random.uniform(random_delay_min, max(random_delay_max, random_delay_min))
        if delay > 0:
            completed = await self._interruptible_sleep(
                delay, lock_lost_event, self._stop_event
            )
            if not completed:
                if lock_lost_event and lock_lost_event.is_set():
                    logger.error(f"Queue item {item_id}: account lock lost during initial delay")
                    return ExecutionOutcome(False, "任务等待延迟期间账号锁已丢失")
                raise asyncio.CancelledError("Worker stopping during initial delay")

        any_failed = False
        failure_reason: str | None = None

        # 同批次多条消息复用单个 Telethon 连接与目标实体，减少握手耗时与风控风险。
        async with message_engine.batch_session(account) as send_session:
            for index, message in enumerate(message_batch):
                # 每条消息发送前用独立短事务确认数据库令牌，避免租约恢复后旧 worker 继续发送。
                async with db_factory() as db:
                    lease_active = await TaskQueueService.is_execution_active(
                        db, item_id, execution_token
                    )
                if not lease_active:
                    logger.warning(f"Queue item {item_id}: execution lease lost before sending")
                    any_failed = True
                    failure_reason = "发送前队列执行租约已失效"
                    break
                if lock_lost_event and lock_lost_event.is_set():
                    logger.error(f"Queue item {item_id}: account lock lost during sending")
                    any_failed = True
                    failure_reason = "发送期间账号锁已丢失"
                    break
                if end_time and datetime.now(timezone.utc) > end_time:
                    any_failed = True
                    failure_reason = "已超过任务设定的结束时间窗口"
                    break

                rate_check = await rate_limiter.check_all(account.id, group.id)
                if not rate_check["allowed"]:
                    async with db_factory() as db:
                        log = await MessageLogService.create(
                            db,
                            owner_user_id=owner_user_id,
                            task_id=task_id,
                            account_id=account.id,
                            group_id=group.id,
                            message_content=message["content"],
                            status=LogStatus.FAILED,
                        )
                        await MessageLogService.update_result(
                            db,
                            log.id,
                            LogStatus.FAILED,
                            error_message=rate_check["reason"],
                            execution_time_ms=(time.time() - start_time) * 1000,
                        )
                        await db.commit()
                    any_failed = True
                    failure_reason = f"触发限流：{rate_check['reason']}"
                    break

                if execution_state is not None:
                    execution_state["has_started_sending"] = True

                # 短事务：发送前即时落库 PENDING 日志，提交后释放 DB 连接再发起网络请求。
                async with db_factory() as db:
                    log = await MessageLogService.create(
                        db,
                        owner_user_id=owner_user_id,
                        task_id=task_id,
                        account_id=account.id,
                        group_id=group.id,
                        message_content=message["content"],
                        status=LogStatus.PENDING,
                    )
                    log_id = log.id
                    await db.commit()

                result = await message_engine.send(
                    account,
                    group,
                    message["content"],
                    max_retries=max_retries,
                    session=send_session,
                )

                # 短事务：即时更新单条发送日志与群组最近发送时间，避免后续异常回滚已有记录。
                async with db_factory() as db:
                    await MessageLogService.update_result(
                        db,
                        log_id,
                        LogStatus.SUCCESS if result.success else LogStatus.FAILED,
                        error_message=result.error,
                        execution_time_ms=result.execution_time_ms,
                    )
                    if result.success:
                        await db.execute(
                            update(Group)
                            .where(Group.id == group.id)
                            .values(last_sent_at=datetime.now(timezone.utc))
                        )
                    await db.commit()

                if not result.success:
                    any_failed = True
                    failure_reason = result.error or "消息发送失败"
                    break

                # 发送返回后再次检查，避免锁恰好在 Telegram 调用期间过期却继续推进队列。
                if lock_lost_event and lock_lost_event.is_set():
                    logger.error(f"Queue item {item_id}: account lock lost after sending")
                    any_failed = True
                    failure_reason = "发送完成后账号锁已丢失"
                    break

                if index < len(message_batch) - 1:
                    next_delay = random.uniform(
                        message["delay_after_min"], message["delay_after_max"]
                    )
                    if next_delay > 0:
                        completed = await self._interruptible_sleep(
                            next_delay, lock_lost_event, self._stop_event
                        )
                        if not completed:
                            if lock_lost_event and lock_lost_event.is_set():
                                logger.error(
                                    f"Queue item {item_id}: account lock lost during message delay"
                                )
                                any_failed = True
                                failure_reason = "消息间隔等待期间账号锁已丢失"
                                break
                            raise asyncio.CancelledError("Worker stopping during message delay")

        await self._finalize_task_status(db_factory, task_id, any_failed)
        return ExecutionOutcome(not any_failed, failure_reason)


task_executor = TaskExecutor()
