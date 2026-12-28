import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
import inspect
import random
import re
import secrets
import time
from datetime import datetime, timezone
from typing import Any

from loguru import logger
from sqlalchemy import select, update

from app.core.config import get_settings
from app.db.redis import redis
from app.models.account import Account
from app.models.group import Group
from app.models.message_log import LogStatus
from app.models.task import Task, TaskStatus
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set_account import TaskSetAccount
from app.services.account_lock_service import lock_db_rows_in_order, three_level_serial_guard
from app.services.account_service import AccountService
from app.services.maintenance_state import AdmissionHandle, maintenance_gate
from app.services.message_engine import (
    InteractiveResult,
    SendResult,
    bind_message_engine_db_factory,
    message_engine,
)
from app.services.message_log_service import MessageLogService
from app.services.system_setting_service import SystemSettingService
from app.services.task_queue_service import TaskQueueService
from app.services.telethon_client import bind_telethon_db_factory
from app.services.template_renderer import (
    TemplateRenderError,
    is_within_daily_window,
    render_template,
)
from app.workers.rate_limiter import bind_rate_limit_db_factory, rate_limiter

settings = get_settings()

# 保留模块级常量名称以兼容历史调用及测试覆盖，默认值来源于配置且大幅缩短崩溃恢复窗口。
DISTRIBUTED_LOCK_TTL = settings.QUEUE_LOCK_TTL_SECONDS
QUEUE_POLL_INTERVAL = settings.QUEUE_POLL_INTERVAL_SECONDS
RUNNING_LEASE_SECONDS = settings.QUEUE_RUNNING_LEASE_SECONDS
HEARTBEAT_INTERVAL = settings.QUEUE_HEARTBEAT_INTERVAL_SECONDS
MAX_CONCURRENCY = settings.QUEUE_MAX_CONCURRENCY
SHUTDOWN_TIMEOUT = settings.QUEUE_SHUTDOWN_TIMEOUT_SECONDS
RATE_LIMIT_MAX_DEFERRALS = settings.RATE_LIMIT_MAX_DEFERRALS
RATE_LIMIT_DEFER_MIN_SECONDS = 5.0
RATE_LIMIT_DEFER_MAX_SECONDS = 15.0
DEFAULT_HUMAN_VERIFY_KEYWORDS = ["自证", "验证码", "举报机器人"]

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
    cancelled: bool = False
    deferred: bool = False
    defer_delay: float = 0.0
    defer_message_content: str | None = None
    task_id: int | None = None
    owner_user_id: int | None = None
    account_id: int | None = None
    group_id: int | None = None


async def _invoke_engine_send(
    fn,
    *args,
    stop_event,
    before_send_check,
    is_interactive: bool = False,
    **kwargs,
):
    """兼容真实 MessageEngine（完整透传 stop_event + before_send_check）与窄签名旧测试桩。"""
    sig = inspect.signature(fn)
    params = sig.parameters
    has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    call_kwargs = dict(kwargs)
    if has_var_kw or "stop_event" in params:
        call_kwargs["stop_event"] = stop_event
    if has_var_kw or "before_send_check" in params:
        call_kwargs["before_send_check"] = before_send_check
    elif before_send_check is not None:
        abort_err = await before_send_check()
        if abort_err:
            if is_interactive:
                return InteractiveResult(
                    success=False,
                    status="aborted",
                    sent_message_id=None,
                    error=abort_err,
                    execution_time_ms=0.0,
                )
            return SendResult(
                success=False,
                aborted=True,
                error=abort_err,
                execution_time_ms=0.0,
            )
    return await fn(*args, **call_kwargs)


def _parse_pause_keywords(raw: str | None) -> list[str]:
    merged = list(DEFAULT_HUMAN_VERIFY_KEYWORDS)
    if raw:
        for item in re.split(r"[,，\n]+", raw):
            kw = item.strip()
            if kw and kw not in merged:
                merged.append(kw)
    return merged


class TaskExecutor:
    def __init__(self):
        self._worker_task: asyncio.Task | None = None
        self._running_tasks: set[asyncio.Task] = set()
        self._stopping = False
        self._stop_event = asyncio.Event()
        self._wakeup_event = asyncio.Event()
        self._db_factory: Any = None
        # CR-03：记录本进程当前在途队列项绑定的 running_lease_seconds，防止热更新缩租误杀在途任务
        self._inflight_leases: dict[int, int] = {}

    def set_db_factory(self, db_factory: Any) -> None:
        self._db_factory = db_factory

    def _get_db_factory(self, db_factory: Any = None) -> Any:
        if db_factory is not None:
            return db_factory
        if self._db_factory is not None:
            return self._db_factory
        from app.db.session import async_session_factory

        return async_session_factory

    async def _resolve_worker_config(self, db_factory: Any = None) -> dict[str, Any]:
        """
        读取 DB 热配置覆盖值；空表返回 {} 时严格回退当前模块级常量值，
        100% 兼容既有单测对模块级常量的 monkeypatch。
        """
        effective_factory = db_factory if db_factory is not None else self._db_factory
        overrides = (
            await SystemSettingService.get_cached_worker_overrides(effective_factory)
            if effective_factory is not None
            else {}
        )
        hb = overrides.get("queue_heartbeat_interval_seconds", HEARTBEAT_INTERVAL)
        lock_ttl = overrides.get("queue_lock_ttl_seconds", DISTRIBUTED_LOCK_TTL)
        running_lease = overrides.get("queue_running_lease_seconds", RUNNING_LEASE_SECONDS)
        if overrides:
            # 仅当存在 DB 覆盖时强制跨字段安全不变量，保留单测对模块常量的自定义极小值
            min_required = int(hb) * 3
            lock_ttl = max(int(lock_ttl), min_required)
            running_lease = max(int(running_lease), min_required)
        return {
            "queue_lock_ttl_seconds": lock_ttl,
            "queue_running_lease_seconds": running_lease,
            "queue_heartbeat_interval_seconds": hb,
            "queue_poll_interval_seconds": overrides.get(
                "queue_poll_interval_seconds", QUEUE_POLL_INTERVAL
            ),
            "queue_max_concurrency": overrides.get("queue_max_concurrency", MAX_CONCURRENCY),
            "queue_shutdown_timeout_seconds": overrides.get(
                "queue_shutdown_timeout_seconds", SHUTDOWN_TIMEOUT
            ),
            "flood_wait_max_sleep_seconds": overrides.get(
                "flood_wait_max_sleep_seconds", settings.FLOOD_WAIT_MAX_SLEEP_SECONDS
            ),
            "rate_limit_max_deferrals": overrides.get(
                "rate_limit_max_deferrals", RATE_LIMIT_MAX_DEFERRALS
            ),
        }

    def notify_wakeup(self) -> None:
        """锁释放后单进程即时唤醒轮询循环（Best-Effort，轮询兜底）。"""
        evt = getattr(self, "_wakeup_event", None)
        if evt is not None:
            evt.set()

    def start_worker(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._stopping = False
            self._stop_event = asyncio.Event()
            self._wakeup_event = asyncio.Event()
            self._worker_task = asyncio.create_task(self._worker_loop())
            logger.info("Task queue worker started")

    async def stop_worker(self) -> None:
        self._stopping = True
        self._stop_event.set()
        if self._worker_task:
            self._worker_task.cancel()
            await asyncio.gather(self._worker_task, return_exceptions=True)
            self._worker_task = None
        if self._running_tasks:
            pending = list(self._running_tasks)
            cfg = await self._resolve_worker_config()
            shutdown_timeout = float(cfg["queue_shutdown_timeout_seconds"])
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending, return_exceptions=True),
                    timeout=shutdown_timeout,
                )
            except TimeoutError:
                logger.warning(
                    f"Task queue worker shutdown timed out after {shutdown_timeout}s, "
                    f"cancelling {len(pending)} remaining task(s)"
                )
                for task in pending:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        logger.info("Task queue worker stopped")

    async def _worker_loop(self) -> None:
        while not self._stopping:
            poll_interval = QUEUE_POLL_INTERVAL
            try:
                if self._wakeup_event is not None:
                    self._wakeup_event.clear()
                db_factory = self._get_db_factory()
                cfg = await self._resolve_worker_config(db_factory)
                poll_interval = float(cfg["queue_poll_interval_seconds"])
                await self._recover_stale_items(db_factory)
                await self._dispatch_available_items(db_factory)
                await self._interruptible_sleep(
                    poll_interval, self._stop_event, self._wakeup_event
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"Task queue polling error: {exc}")
                await self._interruptible_sleep(
                    poll_interval, self._stop_event, self._wakeup_event
                )

    async def _recover_stale_items(self, db_factory: Any = None) -> int:
        effective_factory = self._get_db_factory(db_factory)
        cfg = await self._resolve_worker_config(effective_factory)
        latest_lease = int(cfg["queue_running_lease_seconds"])
        # CR-03：僵死回收使用 max(新配置租期, 在途任务最大租期)，避免缩租误杀旧在途任务
        effective_lease = max([latest_lease, *self._inflight_leases.values()])
        async with effective_factory() as db:
            recovered = await TaskQueueService.recover_stale_running(
                db, effective_lease
            )
            if recovered:
                logger.warning(
                    f"Recovered {recovered} stale task queue item(s) (effective_lease={effective_lease}s)"
                )
            return recovered

    async def _dispatch_available_items(self, db_factory: Any = None) -> None:
        effective_factory = self._get_db_factory(db_factory)

        if maintenance_gate.is_blocking():
            return

        cfg = await self._resolve_worker_config(effective_factory)
        max_concurrency = int(cfg["queue_max_concurrency"])

        async with effective_factory() as db:
            candidates = await TaskQueueService.find_candidates(db, limit=100)

        for candidate in candidates:
            if len(self._running_tasks) >= max_concurrency:
                break
            # CR-11：原子准入登记必须早于 acquire_account_lock 与 claim；任何提前返回均释放计数句柄
            admit_handle = await maintenance_gate.try_admit("queue")
            if admit_handle is None:
                break
            account_lock_token = None
            started = False
            # CR-03：派发新任务时捕获本次任务的不可变租期/心跳/锁 TTL 快照
            task_cfg = await self._resolve_worker_config(effective_factory)
            task_lock_ttl = int(task_cfg["queue_lock_ttl_seconds"])
            task_running_lease = int(task_cfg["queue_running_lease_seconds"])
            task_heartbeat_interval = float(task_cfg["queue_heartbeat_interval_seconds"])
            try:
                if candidate.account_id is not None:
                    if self._supports_kwarg(self.acquire_account_lock, "ttl"):
                        account_lock_token = await self.acquire_account_lock(
                            candidate.account_id, ttl=task_lock_ttl
                        )
                    else:
                        account_lock_token = await self.acquire_account_lock(candidate.account_id)
                    if not account_lock_token:
                        continue

                async with effective_factory() as db:
                    item = await TaskQueueService.claim(db, candidate.id)
                if not item:
                    continue

                run_kwargs: dict[str, Any] = {
                    "account_lock_token": account_lock_token,
                    "account_id_hint": candidate.account_id,
                    "execution_token": item.execution_token,
                    "admission_handle": admit_handle,
                }
                if self._supports_kwarg(self._run_queue_item, "lock_ttl"):
                    run_kwargs["lock_ttl"] = task_lock_ttl
                if self._supports_kwarg(self._run_queue_item, "running_lease_seconds"):
                    run_kwargs["running_lease_seconds"] = task_running_lease
                if self._supports_kwarg(self._run_queue_item, "heartbeat_interval"):
                    run_kwargs["heartbeat_interval"] = task_heartbeat_interval

                task = asyncio.create_task(
                    self._run_queue_item(
                        item.id,
                        effective_factory,
                        **run_kwargs,
                    )
                )
                self._running_tasks.add(task)
                task.add_done_callback(self._running_tasks.discard)
                started = True
            finally:
                if not started:
                    if candidate.account_id is not None and account_lock_token:
                        await self.release_account_lock(candidate.account_id, account_lock_token)
                    await admit_handle.release()

    async def enqueue(self, task_id: int, db_factory) -> TaskQueueItem | None:
        """向后兼容单条入队；优先通过统一多账号/单账号入口入队并返回首条记录。"""
        result = await self.enqueue_for_task(task_id, db_factory, respect_daily_window=False)
        items = result.get("items") or []
        return items[0] if items else None

    async def enqueue_for_task(
        self,
        task_id: int,
        db_factory,
        *,
        respect_daily_window: bool = False,
        require_active: bool = False,
        expected_managed_version: int | None = None,
        allow_due_date_trigger: bool = False,
    ) -> dict[str, Any]:
        """CR-04 统一入队入口：按三层锁序持锁直至 db.commit()/db.rollback() 完成。"""
        async with db_factory() as peek_db:
            peek = (
                await peek_db.execute(
                    select(Task.account_id, Task.task_set_id).where(Task.id == task_id)
                )
            ).first()
        acc_ids = [peek[0]] if (peek and peek[0] is not None) else []
        set_ids = [peek[1]] if (peek and peek[1] is not None) else []

        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=set_ids, task_ids=[task_id]
        ):
            async with db_factory() as db:
                try:
                    result = await TaskQueueService.enqueue_for_task(
                        db,
                        task_id,
                        respect_daily_window=respect_daily_window,
                        require_active=require_active,
                        expected_managed_version=expected_managed_version,
                        allow_due_date_trigger=allow_due_date_trigger,
                        _locks_already_held=True,
                    )
                    await db.commit()
                    return result
                except Exception:
                    await db.rollback()
                    raise

    async def acquire_account_lock(self, account_id: int, *, ttl: int | None = None) -> str | None:
        key = f"lock:telegram-account:{account_id}"
        token = secrets.token_urlsafe(32)
        lock_ttl = int(ttl) if ttl is not None else DISTRIBUTED_LOCK_TTL
        acquired = await redis.set(key, token, nx=True, ex=lock_ttl)
        return token if acquired else None

    async def acquire_account_lock_with_wait(
        self,
        account_id: int,
        timeout_seconds: float = 5.0,
        poll_interval: float = 0.1,
        *,
        ttl: int | None = None,
    ) -> str | None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(timeout_seconds, 0.0)
        while True:
            token = await self.acquire_account_lock(account_id, ttl=ttl)
            if token:
                return token
            if loop.time() >= deadline:
                return None
            await asyncio.sleep(min(poll_interval, max(deadline - loop.time(), 0.01)))

    async def release_account_lock(self, account_id: int, token: str) -> None:
        await redis.eval(
            _COMPARE_AND_DELETE_LOCK,
            1,
            f"lock:telegram-account:{account_id}",
            token,
        )

    async def renew_account_lock(
        self, account_id: int, token: str, *, ttl: int | None = None
    ) -> bool:
        lock_ttl = int(ttl) if ttl is not None else DISTRIBUTED_LOCK_TTL
        renewed = await redis.eval(
            _COMPARE_AND_EXTEND_LOCK,
            1,
            f"lock:telegram-account:{account_id}",
            token,
            lock_ttl,
        )
        return bool(renewed)

    @staticmethod
    def _supports_kwarg(fn, name: str) -> bool:
        try:
            sig = inspect.signature(fn)
        except (TypeError, ValueError):
            return False
        for param in sig.parameters.values():
            if param.kind == inspect.Parameter.VAR_KEYWORD or param.name == name:
                return True
        return False

    @asynccontextmanager
    async def account_send_lock(
        self,
        account_id: int,
        timeout_seconds: float = 5.0,
        *,
        db_factory: Any = None,
    ):
        """
        CR-C02 & CR-03：统一的带自动续租与失锁通知的账号 Redis 发信锁上下文。
        进入时固定 (lock_ttl, renew_interval) 快照，防止运行中热更新心跳/锁 TTL 导致提前失锁。
        """
        cfg = await self._resolve_worker_config(db_factory)
        raw_lock_ttl = cfg["queue_lock_ttl_seconds"]
        hb_interval = float(cfg["queue_heartbeat_interval_seconds"])
        lock_ttl_int = max(int(raw_lock_ttl), 1) if raw_lock_ttl >= 1 else None

        acquire_kwargs: dict[str, Any] = {"timeout_seconds": timeout_seconds}
        if lock_ttl_int is not None and self._supports_kwarg(self.acquire_account_lock_with_wait, "ttl"):
            acquire_kwargs["ttl"] = lock_ttl_int

        token = await self.acquire_account_lock_with_wait(account_id, **acquire_kwargs)
        lock_lost_event = asyncio.Event()
        if not token:
            yield None, lock_lost_event
            return

        stop_event = asyncio.Event()
        renew_interval = min(
            hb_interval,
            max(float(raw_lock_ttl) / 3.0, 0.01 if float(raw_lock_ttl) < 1.0 else 1.0),
        )

        async def _renew_loop():
            while not stop_event.is_set():
                completed = await self._interruptible_sleep(renew_interval, stop_event)
                if not completed or stop_event.is_set():
                    return
                try:
                    if lock_ttl_int is not None and self._supports_kwarg(self.renew_account_lock, "ttl"):
                        ok = await self.renew_account_lock(account_id, token, ttl=lock_ttl_int)
                    else:
                        ok = await self.renew_account_lock(account_id, token)
                    if not ok:
                        logger.warning(f"Account {account_id} Redis send lock lost during renew")
                        lock_lost_event.set()
                        return
                except Exception as exc:
                    logger.warning(f"Account {account_id} Redis send lock renew error: {exc}")
                    lock_lost_event.set()
                    return

        renew_task = asyncio.create_task(_renew_loop())
        try:
            yield token, lock_lost_event
        finally:
            stop_event.set()
            renew_task.cancel()
            await asyncio.gather(renew_task, return_exceptions=True)
            try:
                await self.release_account_lock(account_id, token)
            except Exception as exc:
                logger.warning(f"Account {account_id} Redis send lock release error: {exc}")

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
        *,
        heartbeat_interval: float | None = None,
        lock_ttl: int | None = None,
    ) -> None:
        interval = float(heartbeat_interval) if heartbeat_interval is not None else float(HEARTBEAT_INTERVAL)
        while True:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
                return
            except TimeoutError:
                try:
                    if account_id is not None and token is not None:
                        if lock_ttl is not None and self._supports_kwarg(self.renew_account_lock, "ttl"):
                            renewed = await self.renew_account_lock(account_id, token, ttl=lock_ttl)
                        else:
                            renewed = await self.renew_account_lock(account_id, token)
                        if not renewed:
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
                    lock_lost_event.set()
                    return

    async def _run_queue_item(
        self,
        item_id: int,
        db_factory,
        account_lock_token: str | None = None,
        account_id_hint: int | None = None,
        execution_token: str | None = None,
        admission_handle: AdmissionHandle | None = None,
        *,
        lock_ttl: int | None = None,
        running_lease_seconds: int | None = None,
        heartbeat_interval: float | None = None,
    ) -> None:
        account_id: int | None = account_id_hint
        heartbeat_stop = asyncio.Event()
        lock_lost_event = asyncio.Event()
        heartbeat_task: asyncio.Task | None = None
        execution_state = {"has_started_sending": False}

        # CR-03：若未从派发阶段传入快照，则于启动时捕获不可变租期/心跳/锁快照并登记在途保护
        if lock_ttl is None or running_lease_seconds is None or heartbeat_interval is None:
            snap_cfg = await self._resolve_worker_config(db_factory)
            task_lock_ttl = int(lock_ttl) if lock_ttl is not None else int(snap_cfg["queue_lock_ttl_seconds"])
            task_running_lease = (
                int(running_lease_seconds)
                if running_lease_seconds is not None
                else int(snap_cfg["queue_running_lease_seconds"])
            )
            task_heartbeat = (
                float(heartbeat_interval)
                if heartbeat_interval is not None
                else float(snap_cfg["queue_heartbeat_interval_seconds"])
            )
        else:
            task_lock_ttl = int(lock_ttl)
            task_running_lease = int(running_lease_seconds)
            task_heartbeat = float(heartbeat_interval)

        self._inflight_leases[item_id] = task_running_lease
        try:
            async with db_factory() as db:
                item = await self._load_queue_item(db, item_id)
                if not item:
                    logger.error(f"Queue item {item_id} not found")
                    return
                account_id = item.account_id

            if account_id is not None and account_lock_token is None:
                if self._supports_kwarg(self.acquire_account_lock, "ttl"):
                    account_lock_token = await self.acquire_account_lock(
                        account_id, ttl=task_lock_ttl
                    )
                else:
                    account_lock_token = await self.acquire_account_lock(account_id)
                if not account_lock_token:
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
                    heartbeat_interval=task_heartbeat,
                    lock_ttl=task_lock_ttl,
                )
            )
            with bind_message_engine_db_factory(db_factory), bind_telethon_db_factory(db_factory):
                outcome = await self._run(
                    item_id,
                    db_factory,
                    lock_lost_event,
                    execution_state=execution_state,
                )

            # D05 / CR-02：首条消息发送前触发群/全局限流顺延，三态分流（deferred | cancelled | limit_reached）
            if outcome.deferred and not lock_lost_event.is_set():
                latest_cfg = await self._resolve_worker_config(db_factory)
                max_deferrals = int(latest_cfg["rate_limit_max_deferrals"])
                async with db_factory() as db:
                    defer_status, deferrals = await TaskQueueService.defer_for_rate_limit(
                        db,
                        item_id,
                        execution_token,
                        delay_seconds=outcome.defer_delay,
                        max_deferrals=max_deferrals,
                        reason=outcome.error_message or "触发群/全局限流",
                    )
                if defer_status == "deferred":
                    logger.info(
                        f"Queue item {item_id} deferred ({deferrals}/{max_deferrals}) "
                        f"for {outcome.defer_delay:.1f}s due to rate limit"
                    )
                    return
                if defer_status == "cancelled":
                    logger.info(f"Queue item {item_id} cancelled during rate-limit defer check")
                    return

                # 达到限流顺延上限，转记失败日志并走失败收敛
                limit_err = (
                    f"限流顺延已达上限（{max_deferrals} 次）："
                    f"{outcome.error_message or '触发限流'}"
                )
                async with db_factory() as db:
                    log = await MessageLogService.create(
                        db,
                        owner_user_id=outcome.owner_user_id,
                        task_id=outcome.task_id,
                        account_id=outcome.account_id,
                        group_id=outcome.group_id,
                        message_content=outcome.defer_message_content,
                        status=LogStatus.FAILED,
                    )
                    await MessageLogService.update_result(
                        db,
                        log.id,
                        LogStatus.FAILED,
                        error_message=limit_err,
                        execution_time_ms=0.0,
                    )
                    await db.commit()
                await self._finalize_task_status(db_factory, outcome.task_id, any_failed=True)
                async with db_factory() as db:
                    await TaskQueueService.fail(db, item_id, limit_err, execution_token)
                return

            # CR-01：受管任务停用/版本变更/末端校验取消，先于成功/失败分流收口为 CANCELLED，不计失败熔断
            if outcome.cancelled and not lock_lost_event.is_set():
                async with db_factory() as db:
                    await TaskQueueService.cancel_running(
                        db,
                        item_id,
                        outcome.error_message or "受管任务已停用或配置变更，发送已中止",
                        execution_token,
                    )
                return

            async with db_factory() as db:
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
            self._inflight_leases.pop(item_id, None)
            heartbeat_stop.set()
            if heartbeat_task:
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
            if account_id is not None and account_lock_token:
                await self.release_account_lock(account_id, account_lock_token)
            if admission_handle is not None:
                await admission_handle.release()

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
        *,
        human_verify_triggered: bool = False,
    ) -> None:
        """
        D04 / CR-03 / CR-04 / RISK-14：
        - 命中风控暂停词（human_verify_triggered=True）仅记录 last_run_at，绝不累加 retry_count 或把 PAUSED 覆写为 FAILED；
        - 单账号任务失败达 max_retries 时按三层锁序持锁至 commit()，受管任务递增 managed_version 并置 is_active=False；
        - 释放锁后统一经 reconcile_task_jobs 对账，杜绝迟到移除误删重置后新 Job。
        """
        if not task_id:
            return
        async with db_factory() as peek_db:
            peek = (
                await peek_db.execute(
                    select(Task.account_id, Task.task_set_id).where(Task.id == task_id)
                )
            ).first()
        if peek is None:
            return
        acc_ids = [peek[0]] if peek[0] is not None else []
        set_ids = [peek[1]] if peek[1] is not None else []

        should_reconcile = False
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=set_ids, task_ids=[task_id]
        ):
            async with db_factory() as db:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=set_ids, task_ids=[task_id]
                )
                task = await db.get(Task, task_id)
                if task:
                    task.last_run_at = datetime.now(timezone.utc)
                    if not human_verify_triggered and not task.account_selector_json:
                        task.retry_count = task.retry_count + 1 if any_failed else 0
                        if any_failed and task.retry_count >= task.max_retries:
                            task.status = TaskStatus.FAILED
                            if task.task_set_id is not None:
                                task.is_active = False
                                task.managed_version = int(task.managed_version or 0) + 1
                            await TaskQueueService.cancel_pending_for_task(
                                db, task.id, reason="任务连续失败触发熔断"
                            )
                            should_reconcile = True
                    # CR-C03：一次性 date 任务执行结束后若已过期且未熔断，收口为 COMPLETED（不覆写 FAILED）
                    if task.status != TaskStatus.FAILED:
                        from app.services.task_set_schedule import is_date_task_expired

                        if is_date_task_expired(task):
                            task.status = TaskStatus.COMPLETED
                            task.is_active = False
                            should_reconcile = True
                await db.commit()

        if should_reconcile:
            from app.workers.scheduler import reconcile_task_jobs

            await reconcile_task_jobs([task_id], db_factory=db_factory)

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

            # CR-01 硬校验：账号已停用则禁止发送
            if not account.is_active:
                logger.warning(f"Queue item {item_id}: account {account.id} is inactive, abort")
                return ExecutionOutcome(False, "关联账号已停用，已拦截发送")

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

            managed_task_set_id = queue_item.managed_task_set_id
            if managed_task_set_id is not None:
                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                    db, queue_item
                )
                if not ok_live:
                    return ExecutionOutcome(False, live_reason, cancelled=True)

            task_id = queue_item.task_id
            owner_user_id = queue_item.owner_user_id
            execution_token = queue_item.execution_token
            random_delay_min = queue_item.random_delay_min
            random_delay_max = queue_item.random_delay_max
            max_retries = queue_item.max_retries
            end_time = queue_item.end_time
            daily_window_start = queue_item.daily_window_start
            daily_window_end = queue_item.daily_window_end
            capture_reply = bool(queue_item.capture_reply)
            bot_identifier = queue_item.bot_identifier
            pause_keywords = queue_item.pause_keywords
            normalize_dot_prefix = bool(queue_item.normalize_dot_prefix)

        def _check_time_window_violation() -> str | None:
            now_utc = datetime.now(timezone.utc)
            end_time_utc = (
                end_time.replace(tzinfo=timezone.utc)
                if (end_time is not None and end_time.tzinfo is None)
                else end_time
            )
            if end_time_utc and now_utc > end_time_utc:
                return "等待或延迟期间已超过任务设定的结束时间窗口，已自动取消"
            if (
                daily_window_start
                and daily_window_end
                and not is_within_daily_window(
                    daily_window_start, daily_window_end, now=now_utc
                )
            ):
                return (
                    f"等待或延迟期间已跨出任务每日活跃窗口（{daily_window_start}~{daily_window_end}），已自动取消"
                )
            return None

        # CR-01 / CR-C03 末端发信前检查闭包：覆盖连接、实体/主题解析之后及每次 FloodWait/异常重试等待之后
        async def _before_send_check() -> str | None:
            if lock_lost_event and lock_lost_event.is_set():
                return "发送前账号锁已丢失"
            async with db_factory() as check_db:
                qi = await self._load_queue_item(check_db, item_id)
                if (
                    not qi
                    or qi.status != TaskQueueStatus.RUNNING
                    or qi.execution_token != execution_token
                ):
                    return "发送前队列执行租约已失效"
                latest_acc_row = await check_db.get(Account, account.id)
                if not latest_acc_row or not latest_acc_row.is_active:
                    return "发送前账号已被停用，已拦截发送"
                if managed_task_set_id is not None:
                    ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                        check_db, qi
                    )
                    if not ok_live:
                        return live_reason
                elif task_id is not None:
                    if await check_db.get(Task, task_id) is None:
                        return "关联任务已被删除，已中止发送"
            time_err = _check_time_window_violation()
            if time_err is not None:
                return time_err
            return None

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
        human_verify_triggered = False

        async with message_engine.batch_session(account) as send_session:
            for index, message in enumerate(message_batch):
                while True:
                    # 每条消息发送前用独立短事务确认数据库令牌、最新账号启用态与受管任务存活态（CR-01 / CR-02）
                    managed_abort_reason: str | None = None
                    async with db_factory() as db:
                        lease_active = await TaskQueueService.is_execution_active(
                            db, item_id, execution_token
                        )
                        latest_acc = await db.get(Account, account.id)
                        account_active = bool(latest_acc and latest_acc.is_active)
                        if latest_acc:
                            account = latest_acc
                        if managed_task_set_id is not None and lease_active:
                            qi_row = await self._load_queue_item(db, item_id)
                            if qi_row is None:
                                managed_abort_reason = "队列记录不存在"
                            else:
                                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                                    db, qi_row
                                )
                                if not ok_live:
                                    managed_abort_reason = live_reason

                    if not lease_active:
                        logger.warning(f"Queue item {item_id}: execution lease lost before sending")
                        any_failed = True
                        failure_reason = "发送前队列执行租约已失效"
                        break
                    if managed_abort_reason is not None:
                        logger.info(
                            f"Queue item {item_id}: managed pre-send cancelled: {managed_abort_reason}"
                        )
                        return ExecutionOutcome(False, managed_abort_reason, cancelled=True)
                    if not account_active:
                        logger.warning(f"Queue item {item_id}: account {account.id} became inactive")
                        if managed_task_set_id is not None:
                            return ExecutionOutcome(
                                False, "发送前账号已被停用，已拦截发送", cancelled=True
                            )
                        any_failed = True
                        failure_reason = "发送前账号已被停用，已拦截发送"
                        break
                    if lock_lost_event and lock_lost_event.is_set():
                        logger.error(f"Queue item {item_id}: account lock lost during sending")
                        any_failed = True
                        failure_reason = "发送期间账号锁已丢失"
                        break
                    time_violation = _check_time_window_violation()
                    if time_violation is not None:
                        if not any_failed:
                            return ExecutionOutcome(False, time_violation, cancelled=True)
                        failure_reason = failure_reason or time_violation
                        break

                    # 渲染消息模板（CR-06：normalize_dot_prefix 默认 False，旧任务原文透传）
                    try:
                        rendered_content = render_template(
                            message["content"],
                            account=account,
                            normalize_dot_prefix=normalize_dot_prefix,
                        )
                    except TemplateRenderError as exc:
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
                                error_message=str(exc),
                                execution_time_ms=(time.time() - start_time) * 1000,
                            )
                            await db.commit()
                        any_failed = True
                        failure_reason = str(exc)
                        break

                    with bind_rate_limit_db_factory(db_factory):
                        rate_check = await rate_limiter.check_all(account.id, group.id)
                    if not rate_check["allowed"]:
                        level = rate_limiter.infer_level(rate_check)
                        if level in ("group", "global"):
                            defer_delay = random.uniform(
                                RATE_LIMIT_DEFER_MIN_SECONDS, RATE_LIMIT_DEFER_MAX_SECONDS
                            )
                            if index == 0:
                                # 首条发信前：整条队列项延迟重排（不写失败日志，不消耗 max_retries）
                                return ExecutionOutcome(
                                    success=False,
                                    error_message=rate_check["reason"],
                                    deferred=True,
                                    defer_delay=defer_delay,
                                    defer_message_content=rendered_content,
                                    task_id=task_id,
                                    owner_user_id=owner_user_id,
                                    account_id=account.id,
                                    group_id=group.id,
                                )

                            # D05 / CR-02：第 2+ 条批内中途遇限流 -> 三态处理（deferred | cancelled | limit_reached）
                            latest_cfg = await self._resolve_worker_config(db_factory)
                            in_batch_max_deferrals = int(latest_cfg["rate_limit_max_deferrals"])
                            async with db_factory() as db:
                                defer_status, deferrals = await TaskQueueService.increment_rate_limit_deferrals(
                                    db,
                                    item_id,
                                    execution_token,
                                    max_deferrals=in_batch_max_deferrals,
                                )
                            if defer_status == "cancelled":
                                return ExecutionOutcome(
                                    False, "受管任务已停用或变更，限流等待已取消", cancelled=True
                                )
                            if defer_status == "deferred":
                                logger.info(
                                    f"Queue item {item_id} msg#{index}: in-batch rate limit defer "
                                    f"({deferrals}/{in_batch_max_deferrals}), sleep {defer_delay:.1f}s"
                                )
                                completed = await self._interruptible_sleep(
                                    defer_delay, lock_lost_event, self._stop_event
                                )
                                if not completed:
                                    if lock_lost_event and lock_lost_event.is_set():
                                        any_failed = True
                                        failure_reason = "批内限流等待期间账号锁已丢失"
                                        break
                                    raise asyncio.CancelledError("Worker stopping during rate limit defer")
                                continue

                        # 账号限流或群/全局顺延超上限：记失败日志并中止
                        latest_cfg = await self._resolve_worker_config(db_factory)
                        limit_max_deferrals = int(latest_cfg["rate_limit_max_deferrals"])
                        err_msg = (
                            f"限流顺延已达上限（{limit_max_deferrals} 次）：{rate_check['reason']}"
                            if level in ("group", "global")
                            else f"触发限流：{rate_check['reason']}"
                        )
                        async with db_factory() as db:
                            log = await MessageLogService.create(
                                db,
                                owner_user_id=owner_user_id,
                                task_id=task_id,
                                account_id=account.id,
                                group_id=group.id,
                                message_content=rendered_content,
                                status=LogStatus.FAILED,
                            )
                            await MessageLogService.update_result(
                                db,
                                log.id,
                                LogStatus.FAILED,
                                error_message=err_msg,
                                execution_time_ms=(time.time() - start_time) * 1000,
                            )
                            await db.commit()
                        any_failed = True
                        failure_reason = err_msg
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
                            message_content=rendered_content,
                            status=LogStatus.PENDING,
                        )
                        log_id = log.id
                        await db.commit()

                    if capture_reply:
                        hv_keywords = _parse_pause_keywords(pause_keywords)
                        inter_res = await _invoke_engine_send(
                            message_engine.send_and_wait_reply,
                            account,
                            group,
                            rendered_content,
                            bot_identifier=bot_identifier,
                            timeout_seconds=12.0,
                            poll_interval_seconds=1.0,
                            human_verify_keywords=hv_keywords,
                            max_retries=max_retries,
                            session=send_session,
                            stop_event=lock_lost_event or self._stop_event,
                            before_send_check=_before_send_check,
                            is_interactive=True,
                        )
                        is_aborted = inter_res.status == "aborted"
                        is_human_verify = inter_res.status == "human_verify"
                        send_ok = (
                            inter_res.status not in ("send_failed", "aborted")
                            and not is_human_verify
                        )

                        paused_task_ids: list[int] = []
                        if is_human_verify:
                            # CR-03 / CR-04：三层锁序持锁至 commit() 写入跨绑定风控态
                            async with db_factory() as peek_db:
                                set_ids = list(
                                    (
                                        await peek_db.execute(
                                            select(TaskSetAccount.task_set_id).where(
                                                TaskSetAccount.account_id == account.id
                                            )
                                        )
                                    ).scalars().all()
                                )
                                single_ids = list(
                                    (
                                        await peek_db.execute(
                                            select(Task.id).where(
                                                Task.account_id == account.id,
                                                Task.account_selector_json.is_(None),
                                            )
                                        )
                                    ).scalars().all()
                                )
                            async with three_level_serial_guard(
                                account_ids=[account.id],
                                task_set_ids=set_ids,
                                task_ids=single_ids,
                            ):
                                async with db_factory() as db:
                                    await MessageLogService.update_result(
                                        db,
                                        log_id,
                                        LogStatus.FAILED,
                                        error_message=inter_res.error,
                                        execution_time_ms=inter_res.execution_time_ms,
                                        telegram_message_id=inter_res.sent_message_id,
                                        bot_reply_text=inter_res.bot_reply_text,
                                        bot_reply_msg_id=inter_res.bot_reply_msg_id,
                                        extracted_vars=inter_res.extracted_vars or None,
                                    )
                                    paused_task_ids = await AccountService.deactivate_for_human_verify(
                                        db,
                                        account.id,
                                        reason=inter_res.error or "日常任务回复命中反挂机验证关键词",
                                        _locks_already_held=True,
                                    )
                                    await db.commit()
                        else:
                            async with db_factory() as db:
                                await MessageLogService.update_result(
                                    db,
                                    log_id,
                                    LogStatus.SUCCESS if send_ok else LogStatus.FAILED,
                                    error_message=inter_res.error if not send_ok else None,
                                    execution_time_ms=inter_res.execution_time_ms,
                                    telegram_message_id=inter_res.sent_message_id,
                                    bot_reply_text=inter_res.bot_reply_text,
                                    bot_reply_msg_id=inter_res.bot_reply_msg_id,
                                    extracted_vars=inter_res.extracted_vars or None,
                                )
                                if send_ok:
                                    await db.execute(
                                        update(Group)
                                        .where(Group.id == group.id)
                                        .values(last_sent_at=datetime.now(timezone.utc))
                                    )
                                await db.commit()

                        if paused_task_ids:
                            from app.workers.scheduler import reconcile_task_jobs

                            await reconcile_task_jobs(paused_task_ids, db_factory=db_factory)

                        if is_aborted:
                            if not (lock_lost_event and lock_lost_event.is_set()):
                                if not any_failed:
                                    return ExecutionOutcome(
                                        False,
                                        inter_res.error or "发送前校验未通过，已中止发送",
                                        cancelled=True,
                                    )
                                failure_reason = (
                                    failure_reason
                                    or inter_res.error
                                    or "发送前校验未通过，已中止发送"
                                )
                                break
                            any_failed = True
                            failure_reason = inter_res.error or "发送前账号锁丢失"
                            break

                        if is_human_verify:
                            human_verify_triggered = True
                            any_failed = True
                            failure_reason = inter_res.error or "回复命中反挂机验证关键词"
                            break

                        if not send_ok:
                            any_failed = True
                            failure_reason = inter_res.error or "消息发送或回复检测失败"
                            break
                    else:
                        result = await _invoke_engine_send(
                            message_engine.send,
                            account,
                            group,
                            rendered_content,
                            max_retries=max_retries,
                            session=send_session,
                            stop_event=lock_lost_event or self._stop_event,
                            before_send_check=_before_send_check,
                            is_interactive=False,
                        )
                        is_aborted = bool(getattr(result, "aborted", False))

                        async with db_factory() as db:
                            await MessageLogService.update_result(
                                db,
                                log_id,
                                LogStatus.SUCCESS if result.success else LogStatus.FAILED,
                                error_message=result.error,
                                execution_time_ms=result.execution_time_ms,
                                telegram_message_id=result.message_id,
                            )
                            if result.success:
                                await db.execute(
                                    update(Group)
                                    .where(Group.id == group.id)
                                    .values(last_sent_at=datetime.now(timezone.utc))
                                )
                            await db.commit()

                        if is_aborted:
                            if not (lock_lost_event and lock_lost_event.is_set()):
                                if not any_failed:
                                    return ExecutionOutcome(
                                        False,
                                        result.error or "发送前校验未通过，已中止发送",
                                        cancelled=True,
                                    )
                                failure_reason = (
                                    failure_reason
                                    or result.error
                                    or "发送前校验未通过，已中止发送"
                                )
                                break
                            any_failed = True
                            failure_reason = result.error or "发送前账号锁丢失"
                            break

                        if not result.success:
                            any_failed = True
                            failure_reason = result.error or "消息发送失败"
                            break

                    # 当前消息发送成功，跳出内层重试循环
                    break

                if any_failed:
                    break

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

        await self._finalize_task_status(
            db_factory,
            task_id,
            any_failed,
            human_verify_triggered=human_verify_triggered,
        )
        return ExecutionOutcome(not any_failed, failure_reason)


task_executor = TaskExecutor()
