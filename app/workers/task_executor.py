import asyncio
import random
import time
import uuid
from datetime import datetime, timezone

from loguru import logger
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from app.core.config import get_settings
from app.db.redis import redis
from app.models.account import Account
from app.models.group import Group
from app.models.message_log import LogStatus
from app.models.task import Task, TaskStatus
from app.services.message_engine import message_engine
from app.services.message_log_service import MessageLogService
from app.services.system_setting_service import SystemSettingService
from app.workers.rate_limiter import rate_limiter

settings = get_settings()

DISTRIBUTED_LOCK_TTL = 60
LOCK_REFRESH_INTERVAL = 20
ACCOUNT_QUEUE_WAIT_INTERVAL = 1


class TaskExecutor:
    @staticmethod
    def _task_lock_key(task_id: int) -> str:
        return f"lock:task:{task_id}"

    @staticmethod
    def _account_lock_key(account_id: int) -> str:
        return f"lock:account:{account_id}"

    @staticmethod
    def _account_queue_key(account_id: int) -> str:
        return f"queue:account:{account_id}"

    @staticmethod
    def _build_message_batch(task: Task) -> list[dict]:
        # 优先使用结构化消息列表；旧数据仍兼容单条 message_content。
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
            return [
                {
                    "content": task.message_content,
                    "delay_after_min": 0.0,
                    "delay_after_max": 0.0,
                }
            ]
        return []

    @staticmethod
    async def _load_task_with_messages(db, task_id: int) -> Task | None:
        # 显式预加载 messages，避免异步环境里在发送阶段触发关系懒加载。
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(Task.id == task_id)
        )
        return result.scalar_one_or_none()

    async def _acquire_lock(self, key: str) -> str | None:
        token = str(uuid.uuid4())
        acquired = await redis.set(key, token, nx=True, ex=DISTRIBUTED_LOCK_TTL)
        return token if acquired else None

    async def _refresh_lock(self, key: str, token: str) -> bool:
        # 只有仍然持有锁的执行器才能续租，避免误续租其他实例的锁。
        script = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
            end
            return 0
        """
        result = await redis.eval(script, 1, key, token, DISTRIBUTED_LOCK_TTL)
        return bool(result)

    async def _release_lock(self, key: str, token: str) -> None:
        script = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
                return redis.call('DEL', KEYS[1])
            end
            return 0
        """
        await redis.eval(script, 1, key, token)

    async def _lock_heartbeat(self, key: str, token: str) -> None:
        while True:
            await asyncio.sleep(LOCK_REFRESH_INTERVAL)
            refreshed = await self._refresh_lock(key, token)
            if not refreshed:
                logger.warning(f"Lock heartbeat stopped because lock was lost: {key}")
                return

    async def _enqueue_account_task(self, account_id: int, task_id: int) -> None:
        queue_key = self._account_queue_key(account_id)
        # 使用分数保存入队顺序，确保同账号任务按先到先执行。
        await redis.zadd(queue_key, {str(task_id): time.time()})
        await redis.expire(queue_key, 24 * 3600)

    async def _dequeue_account_task(self, account_id: int, task_id: int) -> None:
        queue_key = self._account_queue_key(account_id)
        await redis.zrem(queue_key, str(task_id))
        if await redis.zcard(queue_key) == 0:
            await redis.delete(queue_key)

    async def _prune_stale_account_queue_head(self, account_id: int) -> None:
        queue_key = self._account_queue_key(account_id)
        head = await redis.zrange(queue_key, 0, 0)
        if not head:
            return

        try:
            head_task_id = int(head[0])
        except ValueError:
            await redis.zrem(queue_key, head[0])
            return

        # 队头任务若既没有任务锁、账号锁也未被当前进程接管，说明大概率是历史残留，直接清理。
        task_lock_exists = await redis.exists(self._task_lock_key(head_task_id))
        account_lock_exists = await redis.exists(self._account_lock_key(account_id))
        if not task_lock_exists and not account_lock_exists:
            await redis.zrem(queue_key, str(head_task_id))
            logger.warning(
                f"Account queue head removed because task lock disappeared: "
                f"account={account_id} task={head_task_id}"
            )

    async def _wait_for_account_turn(self, account_id: int, task_id: int) -> str:
        queue_key = self._account_queue_key(account_id)
        lock_key = self._account_lock_key(account_id)
        while True:
            await self._prune_stale_account_queue_head(account_id)
            head = await redis.zrange(queue_key, 0, 0)
            if head and head[0] == str(task_id):
                token = await self._acquire_lock(lock_key)
                if token:
                    return token
            await asyncio.sleep(ACCOUNT_QUEUE_WAIT_INTERVAL)

    async def _get_queue_delay_seconds(self, db_factory) -> tuple[float, float]:
        async with db_factory() as db:
            settings = await SystemSettingService.get_telegram_task_queue_settings(db)
            return settings.queue_delay_min, settings.queue_delay_max

    async def execute(self, task: Task, db_factory) -> None:
        task_lock_key = self._task_lock_key(task.id)
        task_lock_token = await self._acquire_lock(task_lock_key)
        if not task_lock_token:
            logger.info(f"Task {task.id} already running, skip")
            return

        task_heartbeat = asyncio.create_task(
            self._lock_heartbeat(task_lock_key, task_lock_token)
        )
        account_lock_key = None
        account_lock_token = None
        was_queued = False
        try:
            if task.account_id:
                await self._enqueue_account_task(task.account_id, task.id)
                was_queued = bool((await redis.zrank(self._account_queue_key(task.account_id), str(task.id))) or 0)
                account_lock_key = self._account_lock_key(task.account_id)
                account_lock_token = await self._wait_for_account_turn(task.account_id, task.id)
                logger.info(f"Task {task.id}: acquired account queue slot for account {task.account_id}")

            account_heartbeat = (
                asyncio.create_task(self._lock_heartbeat(account_lock_key, account_lock_token))
                if account_lock_key and account_lock_token
                else None
            )
            try:
                if was_queued:
                    delay_min, delay_max = await self._get_queue_delay_seconds(db_factory)
                    queue_delay = random.uniform(delay_min, delay_max)
                    if queue_delay > 0:
                        # 仅在同账号确实发生排队时生效，不影响首个直接执行的任务。
                        logger.info(
                            f"Task {task.id}: wait {queue_delay:.2f}s before running queued account task"
                        )
                        await asyncio.sleep(queue_delay)
                await self._run(task, db_factory)
            finally:
                if account_heartbeat:
                    account_heartbeat.cancel()
                    await asyncio.gather(account_heartbeat, return_exceptions=True)
        finally:
            task_heartbeat.cancel()
            await asyncio.gather(task_heartbeat, return_exceptions=True)
            if task.account_id:
                await self._dequeue_account_task(task.account_id, task.id)
            if account_lock_key and account_lock_token:
                await self._release_lock(account_lock_key, account_lock_token)
            await self._release_lock(task_lock_key, task_lock_token)

    async def _run(self, task: Task, db_factory) -> None:
        start_time = time.time()

        if not task.account_id or not task.group_id:
            logger.error(f"Task {task.id}: missing account or group")
            return

        async with db_factory() as db:
            current_task = await self._load_task_with_messages(db, task.id)
            if not current_task:
                logger.error(f"Task {task.id}: task record not found")
                return

            account = await db.get(Account, current_task.account_id)
            group = await db.get(Group, current_task.group_id)

            if not account:
                logger.error(f"Task {task.id}: account {current_task.account_id} not found")
                return
            if not group:
                logger.error(f"Task {task.id}: group {current_task.group_id} not found")
                return
            if (
                account.owner_user_id != current_task.owner_user_id
                or group.owner_user_id != current_task.owner_user_id
            ):
                logger.error(f"Task {task.id}: owner mismatch between task/account/group")
                return

            message_batch = self._build_message_batch(current_task)
            if not message_batch:
                logger.error(f"Task {task.id}: no message content configured")
                return

            delay = random.uniform(
                current_task.random_delay_min,
                current_task.random_delay_max,
            )
            await asyncio.sleep(delay)

            any_failed = False
            for index, item in enumerate(message_batch):
                if current_task.end_time and datetime.now(timezone.utc) > current_task.end_time:
                    logger.warning(f"Task {task.id}: batch stopped because task end_time was reached")
                    any_failed = True
                    break

                rate_check = await rate_limiter.check_all(account.id, group.id)
                if not rate_check["allowed"]:
                    logger.warning(f"Task {task.id}: {rate_check['reason']}")
                    log = await MessageLogService.create(
                        db,
                        owner_user_id=current_task.owner_user_id,
                        task_id=task.id,
                        account_id=account.id,
                        group_id=group.id,
                        message_content=item["content"],
                        status=LogStatus.FAILED,
                    )
                    await MessageLogService.update_result(
                        db,
                        log.id,
                        LogStatus.FAILED,
                        error_message=rate_check["reason"],
                        execution_time_ms=(time.time() - start_time) * 1000,
                    )
                    any_failed = True
                    break

                log = await MessageLogService.create(
                    db,
                    owner_user_id=current_task.owner_user_id,
                    task_id=task.id,
                    account_id=account.id,
                    group_id=group.id,
                    message_content=item["content"],
                    status=LogStatus.PENDING,
                )

                result = await message_engine.send(
                    account,
                    group,
                    item["content"],
                    max_retries=current_task.max_retries,
                )

                if result.success:
                    await MessageLogService.update_result(
                        db,
                        log.id,
                        LogStatus.SUCCESS,
                        execution_time_ms=result.execution_time_ms,
                    )
                    group.last_sent_at = datetime.now(timezone.utc)
                    logger.info(
                        f"Task {task.id}: message {index + 1}/{len(message_batch)} sent to group {group.id}"
                    )
                else:
                    await MessageLogService.update_result(
                        db,
                        log.id,
                        LogStatus.FAILED,
                        error_message=result.error,
                        execution_time_ms=result.execution_time_ms,
                    )
                    any_failed = True
                    logger.error(f"Task {task.id}: failed - {result.error}")

                if index < len(message_batch) - 1:
                    next_delay = random.uniform(
                        item["delay_after_min"],
                        item["delay_after_max"],
                    )
                    if next_delay > 0:
                        await asyncio.sleep(next_delay)

            current_task.last_run_at = datetime.now(timezone.utc)
            if any_failed:
                current_task.retry_count += 1
                if current_task.retry_count >= current_task.max_retries:
                    current_task.status = TaskStatus.FAILED
            else:
                current_task.retry_count = 0

            await db.commit()


task_executor = TaskExecutor()
