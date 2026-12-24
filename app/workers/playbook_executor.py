import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
import random
import re
import secrets
import time
import weakref
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from loguru import logger
from sqlalchemy import or_, select, update

from app.core.config import get_settings
from app.models.account import Account
from app.models.group import Group
from app.models.message_log import LogStatus
from app.models.playbook import Playbook
from app.models.playbook_run import (
    ACTIVE_PLAYBOOK_RUN_STATUSES,
    PlaybookRun,
    PlaybookRunStatus,
)
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.models.task import Task
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.schemas.playbook import (
    DEFAULT_PRE_SEND_DELAY_SECONDS,
    DEFAULT_RETRY_DEFAULT_DELAY_SECONDS,
    DEFAULT_RETRY_DELAY_BUFFER_SECONDS,
    DEFAULT_RETRY_DELAY_UNIT,
    DEFAULT_RETRY_MAX_DELAY_SECONDS,
    PlaybookCapacityCheck,
    PlaybookQuotaStatus,
)
from app.services.account_lock_service import AccountLockService, three_level_serial_guard
from app.services.account_selector_service import AccountSelectorService, TaskSetSelectorError
from app.services.account_service import AccountService
from app.services.maintenance_state import AdmissionHandle, MaintenanceBlockedError, maintenance_gate
from app.services.message_engine import (
    InteractiveResult,
    bind_message_engine_db_factory,
    message_engine,
)
from app.services.message_log_service import MessageLogService
from app.services.playbook_quota import get_playbook_quota_status
from app.services.regex_matcher import compute_retry_delay_in_subprocess
from app.services.system_setting_service import SystemSettingService
from app.services.task_queue_service import TaskQueueService
from app.services.telethon_client import bind_telethon_db_factory
from app.services.template_renderer import (
    TemplateRenderError,
    parse_json_dict,
    parse_json_list,
    render_template,
)
from app.workers.rate_limiter import bind_rate_limit_db_factory, rate_limiter
from app.workers.task_executor import task_executor

settings = get_settings()

DEFAULT_HUMAN_VERIFY_KEYWORDS = ["自证", "验证码", "举报机器人"]
MAX_RUNTIME_EXECUTED_STEPS = 200
MAX_STEP_ID_LEN = 100
MAX_ROLE_NAME_LEN = 60
_ITER_VAR_RE = re.compile(r"^vars\.([A-Za-z0-9_.-]+)$")


class PlaybookCapacityBlockedError(ValueError):
    """启动前限流容量静态预检未通过（D6=B / CR-03）。"""

    def __init__(self, message: str, capacity_check: PlaybookCapacityCheck):
        super().__init__(message)
        self.capacity_check = capacity_check


class PlaybookAlreadyRunningError(ValueError):
    """同剧本已有在途运行实例，阻止并发重入（R02）。"""

    def __init__(self, active_run_id: int, message: Optional[str] = None):
        super().__init__(
            message or f"该剧本当前已有运行中的实例 #{active_run_id}，请等待其完成或先中止后再触发"
        )
        self.active_run_id = active_run_id


class PlaybookQuotaExceededError(ValueError):
    """周期执行次数配额已用尽（R01 / R02 / R03）。"""

    def __init__(self, quota_status: PlaybookQuotaStatus, message: Optional[str] = None):
        period_label = (
            "今日"
            if quota_status.quota_period == "daily"
            else ("本周" if quota_status.quota_period == "weekly" else "本周期")
        )
        default_msg = (
            f"该剧本{period_label}已执行 {quota_status.used_count}/{quota_status.quota_max_runs} 次，"
            f"已达周期配额上限"
        )
        super().__init__(message or default_msg)
        self.quota_status = quota_status


def _format_step_id(raw_id: str) -> str:
    """R10：保证写入 PostgreSQL playbook_run_steps.step_id 恒 <= 100 字符且稳定可辨。"""
    s = str(raw_id or "step")
    if len(s) <= MAX_STEP_ID_LEN:
        return s
    digest = hashlib.sha1(s.encode("utf-8")).hexdigest()[:11]
    return f"{s[:88]}~{digest}"


def _format_role_name(raw_role: Optional[str]) -> Optional[str]:
    """R10：保证写入 PostgreSQL playbook_run_steps.role_name 恒 <= 60 字符。"""
    if raw_role is None:
        return None
    s = str(raw_role)
    if len(s) <= MAX_ROLE_NAME_LEN:
        return s
    digest = hashlib.sha1(s.encode("utf-8")).hexdigest()[:11]
    return f"{s[:48]}~{digest}"


def _lookup_dotted(mapping: dict[str, Any], path: str) -> tuple[bool, Any]:
    if path in mapping:
        return True, mapping[path]
    cur: Any = mapping
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return False, None
    return True, cur


def _resolve_var_ref(
    var_ref: str,
    *,
    context_vars: dict[str, Any],
    playbook_vars: dict[str, Any],
) -> tuple[bool, Any]:
    cleaned = str(var_ref or "").strip()
    if cleaned.startswith("vars."):
        return _lookup_dotted(playbook_vars, cleaned[5:])
    if cleaned.startswith("ctx."):
        return _lookup_dotted(context_vars, cleaned[4:])
    return _lookup_dotted(context_vars, cleaned)


def _safe_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _values_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) != isinstance(right, bool):
        return False
    if left == right:
        return True
    # 兼容正则提取的数字字符串（如 "3"）与数值字面量（如 3）比较
    if isinstance(left, (int, float)) and isinstance(right, str):
        rf = _safe_float(right.strip())
        return rf is not None and float(left) == rf
    if isinstance(right, (int, float)) and isinstance(left, str):
        lf = _safe_float(left.strip())
        return lf is not None and lf == float(right)
    return False


def _evaluate_condition(
    cond: Optional[dict[str, Any]],
    *,
    context_vars: dict[str, Any],
    playbook_vars: dict[str, Any],
) -> bool:
    """求值 StepCondition（支持 all/any 组合与全量原子操作符，符合 design.md §3.1 边界语义）。"""
    if not cond:
        return True
    if cond.get("all") is not None:
        return all(
            _evaluate_condition(sub, context_vars=context_vars, playbook_vars=playbook_vars)
            for sub in (cond.get("all") or [])
        )
    if cond.get("any") is not None:
        return any(
            _evaluate_condition(sub, context_vars=context_vars, playbook_vars=playbook_vars)
            for sub in (cond.get("any") or [])
        )

    var_ref = str(cond.get("var") or "")
    op = str(cond.get("op") or "")
    target = cond.get("value")
    found, val = _resolve_var_ref(
        var_ref, context_vars=context_vars, playbook_vars=playbook_vars
    )
    exists = found and val is not None and (not isinstance(val, str) or val != "")

    if op == "exists":
        return exists
    if op == "not_exists":
        return not exists
    if op == "eq":
        if not found:
            return False
        return _values_equal(val, target)
    if op == "ne":
        if not found:
            return True
        return not _values_equal(val, target)
    if op == "in":
        if not found or val is None:
            return False
        if isinstance(target, (list, tuple, set)):
            return any(_values_equal(val, item) for item in target)
        if isinstance(target, str):
            return str(val) in target
        return False
    if op == "not_in":
        if not found or val is None:
            return True
        if isinstance(target, (list, tuple, set)):
            return not any(_values_equal(val, item) for item in target)
        if isinstance(target, str):
            return str(val) not in target
        return True
    if op == "contains":
        if not found or val is None or target is None:
            return False
        return str(target) in str(val)
    if op == "not_contains":
        if not found or val is None or target is None:
            return True
        return str(target) not in str(val)
    if op == "regex":
        if not found or val is None or not isinstance(target, str):
            return False
        try:
            return re.search(target, str(val)) is not None
        except re.error:
            return False
    if op in ("gt", "gte", "lt", "lte"):
        if not found:
            return False
        lv = _safe_float(val)
        rv = _safe_float(target)
        if lv is None or rv is None:
            return False
        if op == "gt":
            return lv > rv
        if op == "gte":
            return lv >= rv
        if op == "lt":
            return lv < rv
        return lv <= rv
    return False


def _resolve_loop_iterations_runtime(
    step: dict[str, Any],
    playbook_vars: dict[str, Any],
) -> int:
    max_iter = max(1, min(int(step.get("max_iterations") or 1), 20))
    iter_var = step.get("iterations_var")
    if isinstance(iter_var, str) and iter_var.strip():
        m = _ITER_VAR_RE.match(iter_var.strip())
        if m:
            found, raw = _lookup_dotted(playbook_vars, m.group(1))
            if found and raw is not None and not isinstance(raw, bool):
                try:
                    parsed = int(raw)
                    if parsed >= 1:
                        return min(parsed, max_iter)
                except (TypeError, ValueError):
                    pass
    return max_iter


class PlaybookExecutor:
    """
    通用协同剧本步骤流执行引擎：
    - 严守短事务原则：绝不跨 asyncio.sleep / Telethon I/O 持有 DB Session；
    - 独立心跳续租 + 重启/周期崩溃自愈（自动回收僵死运行、在途步骤与孤儿锁）；
    - CR-C01：所有状态推进按 status+execution_token 条件更新；每次实际发信前复核全员独占锁、run 状态与账号 is_active；失锁不可 continue/清理；持续联动多事件中断；
    - CR-C02：单步发信与观察均复用 task_executor.account_send_lock 带自动续租与失锁通知；
    - CR-C03：仅步骤确认成功后才将提取变量合并进共享 context_vars；
    - CR-C04：轮询异常/预检失败统一收口步骤与日志为 FAILED 并按策略执行清理（停用/取消/失锁除外）。
    """

    def __init__(self):
        self._worker_task: Optional[asyncio.Task] = None
        self._running_tasks: dict[int, asyncio.Task] = {}
        self._cancel_events: dict[int, asyncio.Event] = {}
        self._stopping = False
        self._stop_event = asyncio.Event()
        self._db_factory: Any = None
        # CR-03：记录本进程当前在途剧本运行绑定的 running_lease_seconds，防止缩租误杀在途运行
        self._inflight_run_leases: dict[int, int] = {}
        # R02：按事件循环与 playbook_id 隔离的触发临界区锁，防止并发触发重入与配额超发
        self._playbook_trigger_locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
            weakref.WeakKeyDictionary()
        )

    def _get_playbook_trigger_lock(self, playbook_id: int) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        bucket = self._playbook_trigger_locks.get(loop)
        if bucket is None:
            bucket = {}
            self._playbook_trigger_locks[loop] = bucket
        lock = bucket.get(playbook_id)
        if lock is None:
            lock = asyncio.Lock()
            bucket[playbook_id] = lock
        return lock

    def set_db_factory(self, db_factory: Any) -> None:
        self._db_factory = db_factory

    def _get_db_factory(self, db_factory: Any = None) -> Any:
        if db_factory is not None:
            return db_factory
        if self._db_factory is not None:
            return self._db_factory
        from app.db.session import async_session_factory

        return async_session_factory

    async def _resolve_playbook_engine_config(self, db_factory: Any = None) -> dict[str, Any]:
        effective_factory = db_factory if db_factory is not None else self._db_factory
        overrides = (
            await SystemSettingService.get_cached_playbook_engine_overrides(effective_factory)
            if effective_factory is not None
            else {}
        )
        hb = overrides.get(
            "playbook_heartbeat_interval_seconds", settings.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS
        )
        lease = overrides.get(
            "playbook_running_lease_seconds", settings.PLAYBOOK_RUNNING_LEASE_SECONDS
        )
        if overrides:
            lease = max(int(lease), int(hb) * 3)
        return {
            "playbook_poll_interval_seconds": overrides.get(
                "playbook_poll_interval_seconds", settings.PLAYBOOK_POLL_INTERVAL_SECONDS
            ),
            "playbook_heartbeat_interval_seconds": hb,
            "playbook_running_lease_seconds": lease,
            "playbook_drain_timeout_seconds": overrides.get(
                "playbook_drain_timeout_seconds", settings.PLAYBOOK_DRAIN_TIMEOUT_SECONDS
            ),
            "regex_test_timeout_seconds": overrides.get(
                "regex_test_timeout_seconds", settings.REGEX_TEST_TIMEOUT_SECONDS
            ),
        }

    def _now_wall(self) -> datetime:
        """可注入 UTC 挂钟时钟（用于 CR-05 公告 msg.date 迟读扣减）。"""
        return datetime.now(timezone.utc)

    def _now_mono(self) -> float:
        """可注入单调时钟（用于 CR-05 批次时间窗截止判定）。"""
        return time.monotonic()

    def _sample_rate_limit_backoff(self) -> float:
        """群/全局限流退避采样（可注入以便可控时钟稳定复现）。"""
        return random.uniform(2.0, 5.0)

    def _start_window(
        self,
        run_state: dict[str, Any],
        window_name: str,
        duration_seconds: float,
        *,
        msg_date: Optional[datetime] = None,
    ) -> None:
        now_mono = self._now_mono()
        lag = 0.0
        if msg_date is not None:
            now_wall = self._now_wall()
            m_utc = (
                msg_date.replace(tzinfo=timezone.utc)
                if msg_date.tzinfo is None
                else msg_date.astimezone(timezone.utc)
            )
            lag = max(0.0, (now_wall - m_utc).total_seconds())
        remaining = float(duration_seconds) - lag
        run_state["window_deadlines"][window_name] = now_mono + remaining

    def start_worker(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._stopping = False
            self._stop_event = asyncio.Event()
            self._worker_task = asyncio.create_task(self._maintenance_loop())
            logger.info("Playbook executor worker started")

    async def stop_worker(self) -> None:
        self._stopping = True
        self._stop_event.set()
        for evt in list(self._cancel_events.values()):
            evt.set()
        if self._worker_task:
            self._worker_task.cancel()
            await asyncio.gather(self._worker_task, return_exceptions=True)
            self._worker_task = None
        if self._running_tasks:
            pending = list(self._running_tasks.values())
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending, return_exceptions=True),
                    timeout=15.0,
                )
            except TimeoutError:
                for t in pending:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        logger.info("Playbook executor worker stopped")

    async def _maintenance_loop(self) -> None:
        db_factory = self._get_db_factory()
        try:
            await self.recover_stale_runs_and_locks(db_factory)
        except Exception as exc:
            logger.exception(f"Initial playbook recovery error: {exc}")

        while not self._stopping:
            poll_interval = float(settings.PLAYBOOK_POLL_INTERVAL_SECONDS)
            try:
                cfg = await self._resolve_playbook_engine_config(db_factory)
                poll_interval = float(cfg["playbook_poll_interval_seconds"])
                await self._interruptible_sleep(
                    max(poll_interval * 5, 5.0),
                    self._stop_event,
                )
                if self._stopping:
                    break
                await self.recover_stale_runs_and_locks(db_factory)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"Playbook maintenance loop error: {exc}")

    @staticmethod
    async def _recover_stale_runs_and_locks_core(
        db_factory,
        *,
        lease_seconds: Optional[int] = None,
        inflight_leases: Optional[dict[int, int]] = None,
    ) -> dict[str, int]:
        """回收心跳超时的僵死 PlaybookRun 为 failed，同步收口在途 RUNNING 步骤（CR-C04），并清理关联及过期孤儿锁。"""
        if lease_seconds is not None:
            lease = int(lease_seconds)
        else:
            overrides = await SystemSettingService.get_cached_playbook_engine_overrides(db_factory)
            hb = overrides.get(
                "playbook_heartbeat_interval_seconds", settings.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS
            )
            latest_lease = int(
                overrides.get(
                    "playbook_running_lease_seconds", settings.PLAYBOOK_RUNNING_LEASE_SECONDS
                )
            )
            if overrides:
                latest_lease = max(latest_lease, int(hb) * 3)
            # CR-03：僵死回收使用 max(新配置租期, 在途运行最大租期)，防止缩租误杀旧在途运行
            extra_leases = list(inflight_leases.values()) if inflight_leases else []
            lease = max([latest_lease, *extra_leases])
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(seconds=lease)

        recovered_runs = 0
        recovered_run_ids: list[int] = []
        released_locks = 0
        lock_tokens_to_release: list[str] = []

        async with db_factory() as db:
            res = await db.execute(
                select(PlaybookRun).where(
                    PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
                    or_(
                        PlaybookRun.heartbeat_at.is_(None),
                        PlaybookRun.heartbeat_at < cutoff,
                    ),
                )
            )
            stale_runs = list(res.scalars().all())
            for run in stale_runs:
                created_at = run.created_at
                if (
                    run.status == PlaybookRunStatus.PENDING
                    and created_at is not None
                ):
                    c_utc = (
                        created_at.replace(tzinfo=timezone.utc)
                        if created_at.tzinfo is None
                        else created_at.astimezone(timezone.utc)
                    )
                    if c_utc >= cutoff:
                        continue

                run.status = PlaybookRunStatus.FAILED
                run.completed_at = now
                run.error_message = "剧本执行进程中断或心跳超时，已自动自愈并释放互斥锁"
                if run.lock_token:
                    lock_tokens_to_release.append(run.lock_token)
                recovered_run_ids.append(run.id)
                recovered_runs += 1

            # CR-C04：同步收口僵死运行下仍处于 RUNNING 状态的步骤，不留悬挂步骤
            if recovered_run_ids:
                await db.execute(
                    update(PlaybookRunStep)
                    .where(
                        PlaybookRunStep.run_id.in_(recovered_run_ids),
                        PlaybookRunStep.status == PlaybookStepStatus.RUNNING,
                    )
                    .values(
                        status=PlaybookStepStatus.FAILED,
                        completed_at=now,
                        error_message="剧本执行进程中断，步骤已随自愈终止",
                    )
                )
            await db.commit()

        for token in lock_tokens_to_release:
            async with db_factory() as db:
                released_locks += await AccountLockService.release_locks_by_token(db, token)

        async with db_factory() as db:
            released_locks += await AccountLockService.cleanup_expired_locks(db)

        if recovered_runs or released_locks:
            logger.warning(
                f"Playbook recovery finished: recovered_runs={recovered_runs}, "
                f"released_locks={released_locks}"
            )
        return {"recovered_runs": recovered_runs, "released_locks": released_locks}

    class _RecoverStaleDescriptor:
        """同时兼容 PlaybookExecutor.recover_stale_runs_and_locks(db_factory) 类调用与实例调用（自动启用在途租期上限保护）。"""

        def __get__(self, instance, owner=None):
            if instance is None:
                async def _cls_call(db_factory, *, lease_seconds: Optional[int] = None):
                    return await owner._recover_stale_runs_and_locks_core(
                        db_factory,
                        lease_seconds=lease_seconds,
                        inflight_leases=None,
                    )
                return _cls_call

            async def _inst_call(db_factory, *, lease_seconds: Optional[int] = None):
                return await instance._recover_stale_runs_and_locks_core(
                    db_factory,
                    lease_seconds=lease_seconds,
                    inflight_leases=instance._inflight_run_leases,
                )
            return _inst_call

    recover_stale_runs_and_locks = _RecoverStaleDescriptor()

    @staticmethod
    def _build_snapshot(pb: Playbook, override_vars: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        merged_vars = parse_json_dict(pb.vars_json)
        if override_vars:
            merged_vars.update(override_vars)
        hv_keywords = parse_json_list(pb.human_verify_keywords_json) or list(
            DEFAULT_HUMAN_VERIFY_KEYWORDS
        )
        return {
            "playbook_id": pb.id,
            "code": pb.code,
            "name": pb.name,
            "group_id": pb.group_id,
            "bot_identifier": pb.bot_identifier,
            "exclusive_lock": bool(pb.exclusive_lock),
            "max_lock_ttl_seconds": int(pb.max_lock_ttl_seconds or 600),
            "cancel_queued_conflict_tasks": bool(pb.cancel_queued_conflict_tasks),
            "normalize_dot_prefix": bool(pb.normalize_dot_prefix),
            "human_verify_keywords": hv_keywords,
            "vars": merged_vars,
            "roles": parse_json_dict(pb.roles_json),
            "steps": parse_json_list(pb.steps_json),
            "on_failure_steps": parse_json_list(pb.on_failure_steps_json),
        }

    async def trigger_run(
        self,
        playbook_id: int,
        owner_user_id: int,
        db_factory,
        *,
        override_vars: Optional[dict[str, Any]] = None,
        wait_completion: bool = False,
        enforce_rate_limit_check: bool = False,
        ignore_rate_limit_check: bool = False,
        trigger_source: Literal["manual", "scheduled"] = "manual",
        enforce_quota_check: bool = True,
        ignore_quota_check: bool = False,
    ) -> Optional[PlaybookRun]:
        """
        创建 PlaybookRun 快照并异步执行；测试可设 wait_completion=True 同步等待结束。
        CR-11：原子准入登记在首行 DB 查询前执行；剧本不存在或预检阻断或移交前任何异常均立即释放计数句柄。
        R02：按 playbook_id 进程锁 + 事务内串行完成“在途防重入 -> 周期配额校验 -> 任务集合与限流预检 -> 创建 Run 占位”。
        CR-03 / D6=B：enforce_rate_limit_check=True 且未 ignore 时，建 Run 前执行三层容量预检（无 limit 标签池实查 DB 人数）。
        """
        admit_handle = await maintenance_gate.try_admit("playbook")
        if admit_handle is None:
            raise MaintenanceBlockedError("系统正在维护排空或更新中，暂不接受新的剧本运行")

        # 定时调度绝不允许忽略周期配额
        effective_source: Literal["manual", "scheduled"] = (
            "scheduled" if trigger_source == "scheduled" else "manual"
        )
        effective_ignore_quota = bool(ignore_quota_check) and effective_source != "scheduled"

        handed_off = False
        try:
            execution_token = secrets.token_urlsafe(32)

            async with self._get_playbook_trigger_lock(playbook_id):
                now = self._now_wall()
                async with db_factory() as db:
                    pb_stmt = select(Playbook).where(
                        Playbook.id == playbook_id,
                        Playbook.owner_user_id == owner_user_id,
                    )
                    try:
                        bind = db.get_bind()
                        if bind is not None and bind.dialect.name != "sqlite":
                            pb_stmt = pb_stmt.with_for_update()
                    except Exception:
                        pass
                    res = await db.execute(pb_stmt)
                    pb = res.scalar_one_or_none()
                    if not pb:
                        return None

                    # 步骤 0a：同剧本在途运行防重入（无论手动还是定时均严格禁止并发重入）
                    active_res = await db.execute(
                        select(PlaybookRun.id)
                        .where(
                            PlaybookRun.playbook_id == pb.id,
                            PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
                        )
                        .order_by(PlaybookRun.id.desc())
                        .limit(1)
                    )
                    active_run_id = active_res.scalar_one_or_none()
                    if active_run_id is not None:
                        raise PlaybookAlreadyRunningError(int(active_run_id))

                    # 步骤 0b：周期次数配额校验（统计当期 completed + active）
                    if enforce_quota_check and not effective_ignore_quota:
                        quota_status = await get_playbook_quota_status(db, pb, now=now)
                        if quota_status.is_exhausted:
                            raise PlaybookQuotaExceededError(quota_status)

                    snapshot = self._build_snapshot(pb, override_vars=override_vars)
                    snapshot["enforce_rate_limit_check"] = bool(enforce_rate_limit_check)
                    snapshot["ignore_rate_limit_check"] = bool(ignore_rate_limit_check)
                    snapshot["trigger_source"] = effective_source
                    snapshot["ignore_quota_check"] = effective_ignore_quota
                    roles_cfg: dict[str, Any] = snapshot.get("roles") or {}

                    # 步骤 A：集合有效性前置检查（不受 ignore_rate_limit_check 跳过，D2/D4）
                    ts_refs: list[tuple[str, int]] = []
                    for r_name, r_def in roles_cfg.items():
                        if not isinstance(r_def, dict):
                            continue
                        sel = r_def.get("selector") or {}
                        if str(sel.get("mode") or "by_tags").strip().lower() == "by_task_set":
                            raw_tid = sel.get("task_set_id")
                            if type(raw_tid) is not int or raw_tid < 1:
                                raise TaskSetSelectorError(
                                    f"角色 '{r_name}' 引用的 task_set_id 无效",
                                    task_set_id=0,
                                    reason="not_found_or_forbidden",
                                )
                            ts_refs.append((str(r_name), raw_tid))

                    if ts_refs:
                        ts_ids = sorted({tid for _, tid in ts_refs})
                        ts_res = await db.execute(
                            select(TaskSet).where(
                                TaskSet.id.in_(ts_ids),
                                TaskSet.owner_user_id == owner_user_id,
                            )
                        )
                        ts_map = {ts.id: ts for ts in ts_res.scalars().all()}
                        for r_name, tid in ts_refs:
                            ts = ts_map.get(tid)
                            if not ts:
                                raise TaskSetSelectorError(
                                    f"角色 '{r_name}' 引用的任务集合 #{tid} 不存在或无权访问",
                                    task_set_id=tid,
                                    reason="not_found_or_forbidden",
                                )
                            if not ts.is_active:
                                raise TaskSetSelectorError(
                                    f"角色 '{r_name}' 引用的任务集合 '{ts.name}' (#{ts.id}) 已停用",
                                    task_set_id=ts.id,
                                    reason="inactive",
                                )

                    # 步骤 B：限流动态实查（覆盖 by_tags 与 by_task_set 无 limit 动态角色，D5）
                    if enforce_rate_limit_check and not ignore_rate_limit_check:
                        from app.services.playbook_service import PlaybookService

                        has_unbounded_dynamic_role = any(
                            str((r_def.get("selector") or {}).get("mode") or "by_tags")
                            .strip()
                            .lower()
                            in ("by_tags", "by_task_set")
                            and (r_def.get("selector") or {}).get("limit") is None
                            for r_def in roles_cfg.values()
                            if isinstance(r_def, dict)
                        )
                        resolved_counts: Optional[dict[str, int]] = None
                        if has_unbounded_dynamic_role:
                            resolved_counts = {}
                            exclude_ids: set[int] = set()
                            for r_name, r_def in roles_cfg.items():
                                if not isinstance(r_def, dict):
                                    continue
                                selector = r_def.get("selector") or {}
                                min_cnt = max(1, int(r_def.get("min_count") or 1))
                                matched = await AccountSelectorService.resolve(
                                    db,
                                    owner_user_id,
                                    selector,
                                    exclude_account_ids=exclude_ids,
                                    enforce_active=True,
                                    require_logged_in=True,
                                    allow_task_set=True,
                                )
                                exclude_ids.update(acc.id for acc in matched)
                                sel_mode = (
                                    str(selector.get("mode") or "by_tags").strip().lower()
                                )
                                if (
                                    sel_mode in ("by_tags", "by_task_set")
                                    and selector.get("limit") is None
                                ):
                                    resolved_counts[r_name] = max(len(matched), min_cnt)

                        rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
                        cap = PlaybookService.estimate_rate_capacity(
                            roles_cfg,
                            snapshot.get("steps") or [],
                            vars_map=snapshot.get("vars") or {},
                            resolved_role_counts=resolved_counts,
                            **rl_overrides,
                        )
                        if not cap.is_sufficient:
                            raise PlaybookCapacityBlockedError(
                                cap.warning or "当前限流配置容量不足，已阻止启动剧本",
                                cap,
                            )

                    run = PlaybookRun(
                        playbook_id=pb.id,
                        owner_user_id=owner_user_id,
                        snapshot_json=json.dumps(snapshot, ensure_ascii=False),
                        resolved_roles_json="{}",
                        context_vars_json=json.dumps(snapshot["vars"], ensure_ascii=False),
                        current_step_index=0,
                        status=PlaybookRunStatus.PENDING,
                        trigger_source=effective_source,
                        ignore_quota_check=effective_ignore_quota,
                        execution_token=execution_token,
                        heartbeat_at=now,
                        started_at=now,
                        created_at=now,
                    )
                    pb.last_run_at = now
                    db.add(run)
                    await db.flush()
                    if effective_source == "scheduled":
                        pb.last_schedule_status = "triggered"
                        pb.last_schedule_message = f"已定时触发运行 #{run.id}"
                        pb.last_schedule_checked_at = now
                    await db.commit()
                    run_id = run.id

            cancel_event = asyncio.Event()
            self._cancel_events[run_id] = cancel_event

            task = asyncio.create_task(
                self._execute_run(
                    run_id,
                    execution_token,
                    db_factory,
                    cancel_event,
                    admission_handle=admit_handle,
                )
            )
            handed_off = True
            self._running_tasks[run_id] = task
            task.add_done_callback(lambda _t, rid=run_id: self._running_tasks.pop(rid, None))
        finally:
            if not handed_off:
                await admit_handle.release()

        if wait_completion:
            await task

        async with db_factory() as db:
            return await db.get(PlaybookRun, run_id)

    async def cancel_run(
        self,
        run_id: int,
        owner_user_id: int,
        db_factory,
    ) -> tuple[bool, str, Optional[PlaybookRun]]:
        """紧急中止运行并立即按 lock_token 释放全员互斥锁。"""
        lock_token_to_release: Optional[str] = None
        async with db_factory() as db:
            res = await db.execute(
                select(PlaybookRun).where(
                    PlaybookRun.id == run_id,
                    PlaybookRun.owner_user_id == owner_user_id,
                )
            )
            run = res.scalar_one_or_none()
            if not run:
                return False, "剧本运行记录不存在", None

            if run.status not in ACTIVE_PLAYBOOK_RUN_STATUSES:
                return False, f"当前运行已处于终态（{run.status}），无需中止", run

            run.status = PlaybookRunStatus.CANCELLED
            run.completed_at = datetime.now(timezone.utc)
            run.error_message = "管理员手动中止运行"
            lock_token_to_release = run.lock_token
            await db.commit()

        cancel_event = self._cancel_events.get(run_id)
        if cancel_event is not None:
            cancel_event.set()

        if lock_token_to_release:
            async with db_factory() as db:
                await AccountLockService.release_locks_by_token(db, lock_token_to_release)

        async with db_factory() as db:
            fresh = await db.get(PlaybookRun, run_id)
            return True, "剧本运行已中止并释放账号互斥锁", fresh

    @staticmethod
    async def _interruptible_sleep(
        seconds: float,
        *events: Optional[asyncio.Event],
    ) -> bool:
        active = [e for e in events if e is not None]
        if any(e.is_set() for e in active):
            return False
        if seconds <= 0:
            return True
        if not active:
            await asyncio.sleep(seconds)
            return True
        waiters = [asyncio.create_task(e.wait()) for e in active]
        try:
            done, _ = await asyncio.wait(
                waiters, timeout=seconds, return_when=asyncio.FIRST_COMPLETED
            )
            return len(done) == 0
        finally:
            for w in waiters:
                if not w.done():
                    w.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)

    @staticmethod
    @asynccontextmanager
    async def _linked_stop_event(*events: Optional[asyncio.Event]):
        """CR-C01：持续联动任意多个停止/取消/失锁事件，任一事件触发立即唤醒 combined_stop。"""
        combined = asyncio.Event()
        active = [e for e in events if e is not None]
        if any(e.is_set() for e in active):
            combined.set()
            yield combined
            return

        done_guard = asyncio.Event()

        async def _bridge():
            waiters = [asyncio.create_task(e.wait()) for e in active]
            guard_waiter = asyncio.create_task(done_guard.wait())
            all_tasks = [*waiters, guard_waiter]
            try:
                done, _ = await asyncio.wait(all_tasks, return_when=asyncio.FIRST_COMPLETED)
                if guard_waiter not in done:
                    combined.set()
            finally:
                for t in all_tasks:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*all_tasks, return_exceptions=True)

        bridge_task = asyncio.create_task(_bridge())
        try:
            yield combined
        finally:
            done_guard.set()
            bridge_task.cancel()
            await asyncio.gather(bridge_task, return_exceptions=True)

    @staticmethod
    async def _conditional_update_run(
        db_factory,
        *,
        run_id: int,
        execution_token: str,
        values: dict[str, Any],
    ) -> bool:
        """CR-C01：带 status+execution_token 的条件更新，防止覆写并发 cancel/抢占。"""
        async with db_factory() as db:
            res = await db.execute(
                update(PlaybookRun)
                .where(
                    PlaybookRun.id == run_id,
                    PlaybookRun.execution_token == execution_token,
                    PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
                )
                .values(**values)
            )
            await db.commit()
            return bool(res.rowcount)

    async def _heartbeat_run(
        self,
        run_id: int,
        execution_token: str,
        lock_token: Optional[str],
        lock_ttl: int,
        exclusive_lock: bool,
        account_ids: list[int],
        stop_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
        *,
        heartbeat_interval: Optional[float] = None,
    ) -> None:
        raw_interval = (
            heartbeat_interval
            if heartbeat_interval is not None
            else settings.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS
        )
        interval = max(float(raw_interval), 0.05)
        # CR-CODE-01：独占锁模式下按本次 max_lock_ttl 夹紧续期间隔（<= lock_ttl / 3），
        # 防止高全局心跳（如 30s）遇到短锁 TTL（如 30s）在首次续锁前即过期。
        if exclusive_lock and lock_token and lock_ttl > 0:
            interval = min(interval, max(float(lock_ttl) / 3.0, 0.05))
        expected_lock_count = len({int(aid) for aid in account_ids if aid is not None})

        while True:
            completed = await self._interruptible_sleep(interval, stop_event, abort_event)
            if not completed or stop_event.is_set() or abort_event.is_set():
                return
            try:
                updated = await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={"heartbeat_at": datetime.now(timezone.utc)},
                )
                if not updated:
                    abort_event.set()
                    return

                if exclusive_lock and lock_token:
                    async with db_factory() as db:
                        valid = await AccountLockService.is_lock_valid(
                            db, account_ids, lock_token
                        )
                        if not valid:
                            logger.warning(f"PlaybookRun {run_id}: exclusive lock lost in heartbeat")
                            abort_event.set()
                            return
                        renewed_rows = await AccountLockService.renew_locks_by_token(
                            db, lock_token, lock_ttl
                        )
                        if renewed_rows < expected_lock_count:
                            logger.warning(
                                f"PlaybookRun {run_id}: exclusive lock renew partial/lost "
                                f"({renewed_rows}/{expected_lock_count})"
                            )
                            abort_event.set()
                            return
            except Exception as exc:
                logger.exception(f"PlaybookRun {run_id} heartbeat error: {exc}")
                abort_event.set()
                return

    @staticmethod
    async def _preflight_verify_before_send(
        db_factory,
        *,
        run_id: int,
        execution_token: str,
        account_id: int,
        all_account_ids: list[int],
        exclusive_lock: bool,
        lock_token: Optional[str],
    ) -> tuple[bool, Optional[Account], str, str]:
        """
        CR-C01 & CR-C02：发信/观察前在持 Redis 锁期间执行短事务硬校验：
        - 校验 PlaybookRun 仍活跃且 execution_token 一致；
        - 若启用独占锁，复查全员 all_account_ids 均仍由本 lock_token 持有且未过期；
        - 校验当前账号 Account.is_active == True。
        返回 (ok, account, reason_kind['ok'|'cancelled'|'lock_lost'|'inactive'], error_message)
        """
        async with db_factory() as db:
            run = await db.get(PlaybookRun, run_id)
            if not run:
                return False, None, "cancelled", "剧本运行记录不存在"
            if run.execution_token != execution_token:
                return False, None, "lock_lost", "剧本执行令牌已失效"
            if run.status == PlaybookRunStatus.CANCELLED:
                return False, None, "cancelled", "剧本运行已被取消"
            if run.status not in ACTIVE_PLAYBOOK_RUN_STATUSES:
                return False, None, "cancelled", f"剧本运行已停止（status={run.status}）"

            if exclusive_lock:
                check_ids = all_account_ids or [account_id]
                if not await AccountLockService.is_lock_valid(db, check_ids, lock_token):
                    return False, None, "lock_lost", "全员账号互斥锁已部分失效或被强制释放，已中止执行"
            else:
                # CR-PLAN-03：非独占剧本临发亦须避让其他运行持有的有效 DB 独占锁，防止跨剧本并发插队
                if await AccountLockService.is_account_locked(db, account_id):
                    return (
                        False,
                        None,
                        "account_locked",
                        f"账号 {account_id} 正被其他独占剧本锁定，禁止并发发送",
                    )

            account = await db.get(Account, account_id)
            if not account:
                return False, None, "inactive", f"账号 {account_id} 不存在"
            if not account.is_active:
                return False, None, "inactive", f"账号 {account.name or account.id} 已停用，禁止发送"

            return True, account, "ok", ""

    async def _execute_run(
        self,
        run_id: int,
        execution_token: str,
        db_factory,
        cancel_event: asyncio.Event,
        admission_handle: Optional[AdmissionHandle] = None,
    ) -> None:
        heartbeat_stop = asyncio.Event()
        abort_event = asyncio.Event()
        heartbeat_task: Optional[asyncio.Task] = None
        lock_token: Optional[str] = None
        all_account_ids: list[int] = []

        # CR-03：启动时捕获本次运行的不可变租期/心跳快照并登记在途保护
        run_cfg = await self._resolve_playbook_engine_config(db_factory)
        run_heartbeat_interval = float(run_cfg["playbook_heartbeat_interval_seconds"])
        run_lease_seconds = int(run_cfg["playbook_running_lease_seconds"])
        run_drain_timeout = float(run_cfg["playbook_drain_timeout_seconds"])
        self._inflight_run_leases[run_id] = run_lease_seconds

        try:
            # 短事务 1：只读读取快照、校验群组与解析角色（不在同一未加条件事务里直接覆写并发 cancel）
            async with db_factory() as db:
                run = await db.get(PlaybookRun, run_id)
                if (
                    not run
                    or run.execution_token != execution_token
                    or run.status not in ACTIVE_PLAYBOOK_RUN_STATUSES
                ):
                    return
                owner_user_id = run.owner_user_id
                snapshot = parse_json_dict(run.snapshot_json)
                group_id = snapshot.get("group_id")
                group = await db.get(Group, group_id) if group_id else None
                if not group or group.owner_user_id != owner_user_id:
                    await self._conditional_update_run(
                        db_factory,
                        run_id=run_id,
                        execution_token=execution_token,
                        values={
                            "status": PlaybookRunStatus.FAILED,
                            "completed_at": datetime.now(timezone.utc),
                            "error_message": "剧本未配置有效目标群组或无权访问该群组",
                        },
                    )
                    return

                # CR-C05：按 roles 顺序解析，自动去重，并要求在线已登录账号（require_logged_in=True）
                roles_cfg: dict[str, Any] = snapshot.get("roles") or {}
                resolved_roles: dict[str, list[int]] = {}
                selected_ids: set[int] = set()
                role_error: Optional[str] = None
                rl_overrides: dict[str, Any] = {}
                for role_name, role_def in roles_cfg.items():
                    selector = role_def.get("selector") or {}
                    min_count = int(role_def.get("min_count", 1) or 1)
                    try:
                        accounts = await AccountSelectorService.resolve(
                            db,
                            owner_user_id,
                            selector,
                            exclude_account_ids=selected_ids,
                            enforce_active=True,
                            require_logged_in=True,
                            allow_task_set=True,
                        )
                    except TaskSetSelectorError as exc:
                        role_error = f"角色 '{role_name}' 账号来源失效：{exc}"
                        break
                    if len(accounts) < min_count:
                        role_error = (
                            f"角色 '{role_name}' 可用在线账号不足：需要 {min_count} 个，实际仅 {len(accounts)} 个"
                        )
                        break
                    role_ids = [acc.id for acc in accounts]
                    resolved_roles[role_name] = role_ids
                    selected_ids.update(role_ids)
                if not role_error:
                    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)

            # CR-CODE-R1-01：短事务重查确定实际执行名单后、加锁发信前，对未强放的集合剧本按真实人数复核三层容量
            if not role_error:
                has_task_set_role = any(
                    isinstance(r_def, dict)
                    and str((r_def.get("selector") or {}).get("mode") or "by_tags")
                    .strip()
                    .lower()
                    == "by_task_set"
                    for r_def in roles_cfg.values()
                )
                if (
                    has_task_set_role
                    and bool(snapshot.get("enforce_rate_limit_check", False))
                    and not bool(snapshot.get("ignore_rate_limit_check", False))
                ):
                    from app.services.playbook_service import PlaybookService

                    actual_counts = {
                        r_name: len(r_ids) for r_name, r_ids in resolved_roles.items()
                    }
                    cap = PlaybookService.estimate_rate_capacity(
                        roles_cfg,
                        snapshot.get("steps") or [],
                        vars_map=snapshot.get("vars") or {},
                        resolved_role_counts=actual_counts,
                        **rl_overrides,
                    )
                    if not cap.is_sufficient:
                        role_error = (
                            f"执行期实查限流容量不足：{cap.warning or '当前限流配置容量不足，已阻止执行'}"
                        )

            if role_error:
                await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "status": PlaybookRunStatus.FAILED,
                        "completed_at": datetime.now(timezone.utc),
                        "error_message": role_error,
                    },
                )
                return

            all_account_ids = sorted(selected_ids)
            exclusive_lock = bool(snapshot.get("exclusive_lock", True)) and bool(all_account_ids)

            # CR-C01：条件更新进入 LOCKING/RUNNING，若期间被并发 cancel 则直接退出
            if cancel_event.is_set() or self._stop_event.is_set():
                return
            advanced = await self._conditional_update_run(
                db_factory,
                run_id=run_id,
                execution_token=execution_token,
                values={
                    "resolved_roles_json": json.dumps(resolved_roles, ensure_ascii=False),
                    "status": PlaybookRunStatus.LOCKING if exclusive_lock else PlaybookRunStatus.RUNNING,
                    "heartbeat_at": datetime.now(timezone.utc),
                },
            )
            if not advanced:
                return

            max_lock_ttl = int(snapshot.get("max_lock_ttl_seconds") or 600)
            cancel_conflict_queued = bool(snapshot.get("cancel_queued_conflict_tasks", False))
            normalize_dot_prefix = bool(snapshot.get("normalize_dot_prefix", True))
            bot_identifier = snapshot.get("bot_identifier")
            hv_keywords: list[str] = list(
                snapshot.get("human_verify_keywords") or DEFAULT_HUMAN_VERIFY_KEYWORDS
            )
            playbook_vars: dict[str, Any] = dict(snapshot.get("vars") or {})
            context_vars: dict[str, Any] = dict(playbook_vars)

            # 2. 独占加锁与在途队列排空（CR-02 / CR-C01）
            if exclusive_lock:
                async with db_factory() as db:
                    locked, token, lock_err = await AccountLockService.acquire_locks(
                        db,
                        owner_user_id,
                        all_account_ids,
                        holder_type="playbook_run",
                        holder_id=run_id,
                        ttl_seconds=max_lock_ttl,
                        lock_mode="playbook",
                        require_active=True,
                    )
                if not locked or not token:
                    await self._conditional_update_run(
                        db_factory,
                        run_id=run_id,
                        execution_token=execution_token,
                        values={
                            "status": PlaybookRunStatus.FAILED,
                            "completed_at": datetime.now(timezone.utc),
                            "error_message": lock_err or "获取账号互斥锁失败",
                        },
                    )
                    return

                lock_token = token
                # 条件写入 lock_token：若期间被并发 cancel，立即退出并由 finally 按 lock_token 释放，绝不取消日常队列！
                bound = await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "lock_token": lock_token,
                        "heartbeat_at": datetime.now(timezone.utc),
                    },
                )
                if not bound or cancel_event.is_set() or self._stop_event.is_set():
                    return

                # CR-CODE-01：锁绑定后立即启动心跳与锁续期保活，避免长排空等待跨过租期或短锁 TTL 被误判僵死
                heartbeat_task = asyncio.create_task(
                    self._heartbeat_run(
                        run_id=run_id,
                        execution_token=execution_token,
                        lock_token=lock_token,
                        lock_ttl=max_lock_ttl,
                        exclusive_lock=exclusive_lock,
                        account_ids=all_account_ids,
                        stop_event=heartbeat_stop,
                        abort_event=abort_event,
                        db_factory=db_factory,
                        heartbeat_interval=run_heartbeat_interval,
                    )
                )

                if cancel_conflict_queued:
                    async with db_factory() as db:
                        await TaskQueueService.cancel_pending_conflict_for_accounts(
                            db, all_account_ids
                        )

                drained, drain_err = await AccountLockService.wait_accounts_drained(
                    db_factory,
                    all_account_ids,
                    lock_token,
                    timeout_seconds=run_drain_timeout,
                    poll_interval=0.1,
                    check_cancelled=lambda: (
                        cancel_event.is_set()
                        or abort_event.is_set()
                        or self._stop_event.is_set()
                    ),
                )
                if not drained:
                    final_status = (
                        PlaybookRunStatus.CANCELLED
                        if cancel_event.is_set()
                        else PlaybookRunStatus.FAILED
                    )
                    effective_err = (
                        "排空等待期间互斥锁或运行租约丢失，剧本已中止"
                        if abort_event.is_set() and not cancel_event.is_set()
                        else drain_err
                    )
                    await self._conditional_update_run(
                        db_factory,
                        run_id=run_id,
                        execution_token=execution_token,
                        values={
                            "status": final_status,
                            "completed_at": datetime.now(timezone.utc),
                            "error_message": effective_err,
                        },
                    )
                    return

            # 3. 非独占模式下启动后台心跳协程（独占模式已于锁绑定后提前启动）
            if heartbeat_task is None:
                heartbeat_task = asyncio.create_task(
                    self._heartbeat_run(
                        run_id=run_id,
                        execution_token=execution_token,
                        lock_token=lock_token,
                        lock_ttl=max_lock_ttl,
                        exclusive_lock=exclusive_lock,
                        account_ids=all_account_ids,
                        stop_event=heartbeat_stop,
                        abort_event=abort_event,
                        db_factory=db_factory,
                        heartbeat_interval=run_heartbeat_interval,
                    )
                )

            still_active = await self._conditional_update_run(
                db_factory,
                run_id=run_id,
                execution_token=execution_token,
                values={
                    "status": PlaybookRunStatus.RUNNING,
                    "heartbeat_at": datetime.now(timezone.utc),
                },
            )
            if not still_active:
                return

            # 4. 初始化内存运行态（零跨 I/O DB Session）并预加载己方参与账号名（供 CR-CODE-02 广播自证归属）
            own_account_names: dict[int, str] = {}
            if all_account_ids:
                async with db_factory() as db:
                    acc_rows = (
                        await db.execute(
                            select(Account.id, Account.name).where(
                                Account.id.in_(all_account_ids)
                            )
                        )
                    ).all()
                    for aid, aname in acc_rows:
                        if aid is not None and aname:
                            own_account_names[int(aid)] = str(aname)

            run_state: dict[str, Any] = {
                "cursor_msg_id": None,
                "p1_cursor_msg_id": None,
                "consumed_bot_msg_ids": set(),
                "own_sent_msg_ids": set(),
                "business_sent_msg_ids": set(),
                "own_sent_msg_accounts": {},
                "own_account_names": own_account_names,
                "account_groups": {},
                "window_deadlines": {},
                "executed_steps_count": 0,
            }
            main_steps: list[dict[str, Any]] = list(snapshot.get("steps") or [])
            with bind_message_engine_db_factory(db_factory), bind_telethon_db_factory(db_factory):
                main_result = await self._run_step_list(
                    steps=main_steps,
                    phase="main",
                    run_id=run_id,
                    owner_user_id=owner_user_id,
                    execution_token=execution_token,
                    group=group,
                    resolved_roles=resolved_roles,
                    all_account_ids=all_account_ids,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
                    run_state=run_state,
                    bot_identifier=bot_identifier,
                    hv_keywords=hv_keywords,
                    normalize_dot_prefix=normalize_dot_prefix,
                    exclusive_lock=exclusive_lock,
                    lock_token=lock_token,
                    cancel_event=cancel_event,
                    abort_event=abort_event,
                    db_factory=db_factory,
                )

            outcome_status = main_result["status"]  # completed | failed | cancelled | human_paused | lock_lost
            outcome_error = main_result.get("error")

            # 5. 仅在普通业务/通信失败（非 human_paused、非 cancelled、非 lock_lost、非停服）时执行 on_failure_steps
            cleanup_steps: list[dict[str, Any]] = list(snapshot.get("on_failure_steps") or [])
            if (
                outcome_status == "failed"
                and cleanup_steps
                and not cancel_event.is_set()
                and not abort_event.is_set()
                and not self._stop_event.is_set()
            ):
                cleaning_ok = await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "status": PlaybookRunStatus.CLEANING,
                        "heartbeat_at": datetime.now(timezone.utc),
                    },
                )
                if cleaning_ok:
                    with bind_message_engine_db_factory(db_factory), bind_telethon_db_factory(db_factory):
                        cleanup_res = await self._run_step_list(
                            steps=cleanup_steps,
                            phase="cleanup",
                            run_id=run_id,
                            owner_user_id=owner_user_id,
                            execution_token=execution_token,
                            group=group,
                            resolved_roles=resolved_roles,
                            all_account_ids=all_account_ids,
                            context_vars=context_vars,
                            playbook_vars=playbook_vars,
                            run_state=run_state,
                            bot_identifier=bot_identifier,
                            hv_keywords=hv_keywords,
                            normalize_dot_prefix=normalize_dot_prefix,
                            exclusive_lock=exclusive_lock,
                            lock_token=lock_token,
                            cancel_event=cancel_event,
                            abort_event=abort_event,
                            db_factory=db_factory,
                        )
                    if cleanup_res["status"] == "human_paused":
                        outcome_status = "human_paused"
                        outcome_error = cleanup_res.get("error") or outcome_error
                    elif cleanup_res["status"] == "cancelled":
                        outcome_status = "cancelled"
                        outcome_error = cleanup_res.get("error") or outcome_error

            # 6. 收敛最终运行状态
            final_db_status = {
                "completed": PlaybookRunStatus.COMPLETED,
                "failed": PlaybookRunStatus.FAILED,
                "lock_lost": PlaybookRunStatus.FAILED,
                "cancelled": PlaybookRunStatus.CANCELLED,
                "human_paused": PlaybookRunStatus.HUMAN_PAUSED,
            }.get(outcome_status, PlaybookRunStatus.FAILED)

            final_values: dict[str, Any] = {
                "status": final_db_status,
                "completed_at": datetime.now(timezone.utc),
                "context_vars_json": json.dumps(context_vars, ensure_ascii=False),
            }
            if outcome_error:
                final_values["error_message"] = outcome_error[:4000]
            await self._conditional_update_run(
                db_factory,
                run_id=run_id,
                execution_token=execution_token,
                values=final_values,
            )
        except asyncio.CancelledError:
            try:
                await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "status": PlaybookRunStatus.CANCELLED,
                        "completed_at": datetime.now(timezone.utc),
                        "error_message": "服务关停或运行被取消",
                    },
                )
            except Exception:
                pass
            raise
        except Exception as exc:
            logger.exception(f"PlaybookRun {run_id} unexpected error: {exc}")
            try:
                await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "status": PlaybookRunStatus.FAILED,
                        "completed_at": datetime.now(timezone.utc),
                        "error_message": str(exc)[:4000],
                    },
                )
            except Exception:
                pass
        finally:
            self._inflight_run_leases.pop(run_id, None)
            heartbeat_stop.set()
            if heartbeat_task:
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
            if lock_token:
                try:
                    async with db_factory() as db:
                        await AccountLockService.release_locks_by_token(db, lock_token)
                except Exception as exc:
                    logger.error(f"PlaybookRun {run_id} release lock error: {exc}")
            self._cancel_events.pop(run_id, None)
            if admission_handle is not None:
                await admission_handle.release()

    async def _record_skipped_step(
        self,
        db_factory,
        *,
        run_id: int,
        step_index: int,
        step_id: str,
        step_type: str,
        phase: str,
        reason: str,
        role_name: Optional[str] = None,
    ) -> None:
        now = self._now_wall()
        async with db_factory() as db:
            db.add(
                PlaybookRunStep(
                    run_id=run_id,
                    step_index=step_index,
                    step_id=_format_step_id(step_id),
                    step_type=str(step_type or "step")[:30],
                    phase=phase,
                    role_name=_format_role_name(role_name),
                    status=PlaybookStepStatus.SKIPPED,
                    error_message=reason,
                    duration_ms=0.0,
                    started_at=now,
                    completed_at=now,
                )
            )
            await db.commit()

    async def _sync_context_vars(
        self,
        db_factory,
        *,
        run_id: int,
        execution_token: str,
        context_vars: dict[str, Any],
    ) -> None:
        await self._conditional_update_run(
            db_factory,
            run_id=run_id,
            execution_token=execution_token,
            values={
                "context_vars_json": json.dumps(context_vars, ensure_ascii=False),
                "heartbeat_at": self._now_wall(),
            },
        )

    async def _run_step_list(
        self,
        *,
        steps: list[dict[str, Any]],
        phase: str,
        run_id: int,
        owner_user_id: int,
        execution_token: str,
        group: Group,
        resolved_roles: dict[str, list[int]],
        all_account_ids: list[int],
        context_vars: dict[str, Any],
        playbook_vars: dict[str, Any],
        run_state: dict[str, Any],
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        normalize_dot_prefix: bool,
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
        path_prefix: str = "",
        loop_break_when: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        for step_index, step in enumerate(steps):
            if cancel_event.is_set() or self._stop_event.is_set():
                return {"status": "cancelled", "error": "运行已取消"}
            if abort_event.is_set():
                return {"status": "lock_lost", "error": "运行租约或互斥锁已失效，中止执行"}

            if phase == "main" and not path_prefix:
                ok_step_idx = await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "current_step_index": step_index,
                        "status": PlaybookRunStatus.RUNNING,
                        "heartbeat_at": self._now_wall(),
                    },
                )
                if not ok_step_idx:
                    return {"status": "cancelled", "error": "剧本运行已停止"}

            raw_id = str(step.get("id") or f"step_{step_index}")
            step_path = f"{path_prefix}/{raw_id}" if path_prefix else raw_id
            step_type = step.get("type")

            # 条件判断（when）：不满足时写入 SKIPPED 轨迹并跳过
            when_cond = step.get("when")
            if when_cond is not None and not _evaluate_condition(
                when_cond, context_vars=context_vars, playbook_vars=playbook_vars
            ):
                await self._record_skipped_step(
                    db_factory,
                    run_id=run_id,
                    step_index=step_index,
                    step_id=step_path,
                    step_type=str(step_type or "step"),
                    phase=phase,
                    reason="条件不满足，已跳过",
                )
                continue

            # 若处于循环体内且 break_when 已为真、当前子步又未被自身 when 跳过，则立即截断防误执行
            if loop_break_when is not None and _evaluate_condition(
                loop_break_when, context_vars=context_vars, playbook_vars=playbook_vars
            ):
                return {"status": "completed", "error": None, "broke_early": True}

            if step_type != "loop":
                run_state["executed_steps_count"] = int(run_state.get("executed_steps_count", 0)) + 1
                if run_state["executed_steps_count"] > MAX_RUNTIME_EXECUTED_STEPS:
                    return {
                        "status": "failed",
                        "error": f"步骤 {step_path}: 运行期累计执行步数超过硬上限（{MAX_RUNTIME_EXECUTED_STEPS}）",
                    }

            if step_type == "send_command":
                res = await self._execute_send_command_step(
                    step=step,
                    step_index=step_index,
                    step_path=step_path,
                    phase=phase,
                    run_id=run_id,
                    owner_user_id=owner_user_id,
                    execution_token=execution_token,
                    group=group,
                    resolved_roles=resolved_roles,
                    all_account_ids=all_account_ids,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
                    run_state=run_state,
                    bot_identifier=bot_identifier,
                    hv_keywords=hv_keywords,
                    normalize_dot_prefix=normalize_dot_prefix,
                    exclusive_lock=exclusive_lock,
                    lock_token=lock_token,
                    cancel_event=cancel_event,
                    abort_event=abort_event,
                    db_factory=db_factory,
                )
            elif step_type == "wait":
                res = await self._execute_wait_step(
                    step=step,
                    step_index=step_index,
                    step_path=step_path,
                    phase=phase,
                    run_id=run_id,
                    execution_token=execution_token,
                    group=group,
                    resolved_roles=resolved_roles,
                    all_account_ids=all_account_ids,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
                    run_state=run_state,
                    bot_identifier=bot_identifier,
                    hv_keywords=hv_keywords,
                    exclusive_lock=exclusive_lock,
                    lock_token=lock_token,
                    cancel_event=cancel_event,
                    abort_event=abort_event,
                    db_factory=db_factory,
                )
            elif step_type == "map_var":
                res = await self._execute_map_var_step(
                    step=step,
                    step_index=step_index,
                    step_path=step_path,
                    phase=phase,
                    run_id=run_id,
                    execution_token=execution_token,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
                    db_factory=db_factory,
                )
            elif step_type == "loop":
                res = await self._execute_loop_step(
                    step=step,
                    step_index=step_index,
                    step_path=step_path,
                    phase=phase,
                    run_id=run_id,
                    owner_user_id=owner_user_id,
                    execution_token=execution_token,
                    group=group,
                    resolved_roles=resolved_roles,
                    all_account_ids=all_account_ids,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
                    run_state=run_state,
                    bot_identifier=bot_identifier,
                    hv_keywords=hv_keywords,
                    normalize_dot_prefix=normalize_dot_prefix,
                    exclusive_lock=exclusive_lock,
                    lock_token=lock_token,
                    cancel_event=cancel_event,
                    abort_event=abort_event,
                    db_factory=db_factory,
                )
            else:
                res = {"status": "failed", "error": f"不支持的步骤类型: {step_type}"}

            # CR-C01：反挂机/取消/失锁严禁被 on_error="continue" 跳过
            if res["status"] in ("human_paused", "cancelled", "lock_lost"):
                return res
            if abort_event.is_set():
                return {"status": "lock_lost", "error": res.get("error") or "运行互斥锁或租约已失效"}
            if res["status"] == "failed":
                if step.get("on_error", "abort") == "continue":
                    continue
                return res

        return {"status": "completed", "error": None, "broke_early": False}

    async def _execute_send_command_step(
        self,
        *,
        step: dict[str, Any],
        step_index: int,
        step_path: str,
        phase: str,
        run_id: int,
        owner_user_id: int,
        execution_token: str,
        group: Group,
        resolved_roles: dict[str, list[int]],
        all_account_ids: list[int],
        context_vars: dict[str, Any],
        playbook_vars: dict[str, Any],
        run_state: dict[str, Any],
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        normalize_dot_prefix: bool,
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
    ) -> dict[str, Any]:
        step_id = str(step_path or step.get("id") or f"step_{step_index}")
        db_step_id = _format_step_id(step_id)

        # CR-01/CR-04：四选一互斥目标解析（target_role 按字面精确查 roles，不将 "all" 特殊展开）
        target_role = step.get("target_role")
        target_roles = step.get("target_roles")
        target_scope = step.get("target_scope")
        target_group = step.get("target_group")

        account_ids: list[int] = []
        display_role: Optional[str] = None
        if isinstance(target_role, str) and target_role.strip():
            display_role = target_role
            account_ids = list(resolved_roles.get(target_role) or [])
        elif isinstance(target_roles, list) and target_roles:
            display_role = ",".join(str(r) for r in target_roles)
            seen_aids: set[int] = set()
            for r_name in target_roles:
                for aid in resolved_roles.get(r_name) or []:
                    if aid not in seen_aids:
                        seen_aids.add(aid)
                        account_ids.append(aid)
        elif target_scope == "all_roles":
            display_role = "all_roles"
            seen_aids = set()
            for r_ids in resolved_roles.values():
                for aid in r_ids or []:
                    if aid not in seen_aids:
                        seen_aids.add(aid)
                        account_ids.append(aid)
        elif isinstance(target_group, str) and target_group.strip():
            display_role = f"group:{target_group}"
            account_ids = list((run_state.get("account_groups") or {}).get(target_group) or [])

        db_role_name = _format_role_name(display_role)
        if not account_ids:
            err_empty = f"步骤 {step_id}: 目标 '{display_role}' 无可用账号"
            now = self._now_wall()
            async with db_factory() as db:
                db.add(
                    PlaybookRunStep(
                        run_id=run_id,
                        step_index=step_index,
                        step_id=db_step_id,
                        step_type="send_command",
                        phase=phase,
                        role_name=db_role_name,
                        status=PlaybookStepStatus.FAILED,
                        error_message=err_empty,
                        duration_ms=0.0,
                        started_at=now,
                        completed_at=now,
                    )
                )
                await db.commit()
            return {"status": "failed", "error": err_empty}

        execution_mode = step.get("execution_mode", "single")
        if execution_mode == "single":
            account_ids = account_ids[:1]

        delay_range = step.get("delay_between_members")
        wait_reply = step.get("wait_reply")
        require_all_targets = bool(step.get("require_all_targets", False))
        required_success = (
            len(account_ids) if require_all_targets else int(step.get("min_success") or 1)
        )

        # CR-05 / CR-CODE-03：计算批次有效截止单调时刻；未开启的 deadline_window 严格 Fail-Closed 禁止发信
        deadlines: list[float] = []
        dl_win_name = step.get("deadline_window")
        if isinstance(dl_win_name, str) and dl_win_name.strip():
            win_key = dl_win_name.strip()
            win_dl = (run_state.get("window_deadlines") or {}).get(win_key)
            if win_dl is None:
                err_no_win = f"步骤 {step_id}: 截止时间窗 '{win_key}' 未开启，禁止发送"
                now_dt = self._now_wall()
                async with db_factory() as db:
                    db.add(
                        PlaybookRunStep(
                            run_id=run_id,
                            step_index=step_index,
                            step_id=db_step_id,
                            step_type="send_command",
                            phase=phase,
                            role_name=db_role_name,
                            status=PlaybookStepStatus.TIMEOUT,
                            error_message=err_no_win,
                            duration_ms=0.0,
                            started_at=now_dt,
                            completed_at=now_dt,
                        )
                    )
                    await db.commit()
                return {"status": "failed", "error": err_no_win}
            deadlines.append(float(win_dl))
        batch_timeout = step.get("batch_timeout_seconds")
        if batch_timeout is not None:
            deadlines.append(self._now_mono() + float(batch_timeout))
        effective_deadline: Optional[float] = min(deadlines) if deadlines else None
        on_deadline_exceeded = str(step.get("on_deadline_exceeded") or "fail")

        succeeded_account_ids: list[int] = []
        last_error: Optional[str] = None
        deadline_breached = False
        deadline_error: Optional[str] = None
        latest_success_reply_date: Optional[datetime] = None
        matched_window_date: Optional[datetime] = None
        start_win_name = step.get("start_window_name")
        start_win_secs = step.get("start_window_seconds")
        start_win_when = step.get("start_window_when")

        async def _record_member_timeout(acc_id: int, err_text: str, started_ts: float) -> None:
            now_dt = self._now_wall()
            async with db_factory() as db:
                db.add(
                    PlaybookRunStep(
                        run_id=run_id,
                        step_index=step_index,
                        step_id=db_step_id,
                        step_type="send_command",
                        phase=phase,
                        role_name=db_role_name,
                        account_id=acc_id,
                        status=PlaybookStepStatus.TIMEOUT,
                        error_message=err_text,
                        duration_ms=(time.time() - started_ts) * 1000,
                        started_at=now_dt,
                        completed_at=now_dt,
                    )
                )
                await db.commit()

        pre_send_cmd_tpl = step.get("pre_send_command")
        has_pre_send = isinstance(pre_send_cmd_tpl, str) and bool(pre_send_cmd_tpl.strip())
        pre_send_delay_seconds = (
            max(0.0, float(step["pre_send_delay_seconds"]))
            if step.get("pre_send_delay_seconds") is not None
            else DEFAULT_PRE_SEND_DELAY_SECONDS
        )
        raw_retry_kws = (
            [str(k).strip() for k in (wait_reply.get("retry_keywords") or []) if str(k).strip()]
            if wait_reply
            else []
        )
        raw_max_retry = wait_reply.get("max_retry_attempts") if wait_reply else 0
        max_retry_attempts = (
            int(raw_max_retry)
            if (raw_retry_kws and type(raw_max_retry) is int and raw_max_retry > 0)
            else 0
        )
        retry_delay_regex = (
            str(wait_reply["retry_delay_regex"])
            if wait_reply and wait_reply.get("retry_delay_regex")
            else None
        )
        retry_delay_unit = (
            str(wait_reply.get("retry_delay_unit") or DEFAULT_RETRY_DELAY_UNIT)
            if wait_reply
            else DEFAULT_RETRY_DELAY_UNIT
        )
        retry_delay_buffer_seconds = (
            float(wait_reply["retry_delay_buffer_seconds"])
            if wait_reply and wait_reply.get("retry_delay_buffer_seconds") is not None
            else DEFAULT_RETRY_DELAY_BUFFER_SECONDS
        )
        retry_default_delay_seconds = (
            float(wait_reply["retry_default_delay_seconds"])
            if wait_reply and wait_reply.get("retry_default_delay_seconds") is not None
            else DEFAULT_RETRY_DEFAULT_DELAY_SECONDS
        )
        retry_max_delay_seconds = (
            float(wait_reply["retry_max_delay_seconds"])
            if wait_reply and wait_reply.get("retry_max_delay_seconds") is not None
            else DEFAULT_RETRY_MAX_DELAY_SECONDS
        )

        merged_hv = list(hv_keywords)
        if wait_reply:
            for kw in wait_reply.get("human_verify_keywords") or []:
                if kw not in merged_hv:
                    merged_hv.append(kw)

        async def _commit_human_verify_pause(
            *,
            trigger_account_id: int,
            sender_account_id: int,
            hv_err_msg: str,
            step_row_id: Optional[int] = None,
            log_row_id: Optional[int] = None,
            sent_msg_id: Optional[int] = None,
            reply_text: Optional[str] = None,
            reply_msg_id: Optional[int] = None,
            published_vars: Optional[dict[str, Any]] = None,
            duration_ms: float = 0.0,
            rendered_cmd_text: Optional[str] = None,
        ) -> dict[str, Any]:
            """CR-PLAN-01：统一按实际触发账号走三层锁序停号、记录 HUMAN_PAUSED 并同步调度器。"""
            effective_hv_err = hv_err_msg or "命中反挂机验证关键词，已停用账号并中止剧本"
            if trigger_account_id != sender_account_id:
                effective_hv_err = f"{effective_hv_err}（已停用触发账号 ID={trigger_account_id}）"
            async with db_factory() as peek_db:
                pb_set_ids = list(
                    (
                        await peek_db.execute(
                            select(TaskSetAccount.task_set_id).where(
                                TaskSetAccount.account_id == trigger_account_id
                            )
                        )
                    ).scalars().all()
                )
                pb_single_ids = list(
                    (
                        await peek_db.execute(
                            select(Task.id).where(
                                Task.account_id == trigger_account_id,
                                Task.account_selector_json.is_(None),
                            )
                        )
                    ).scalars().all()
                )
            async with three_level_serial_guard(
                account_ids=[trigger_account_id],
                task_set_ids=pb_set_ids,
                task_ids=pb_single_ids,
            ):
                async with db_factory() as db:
                    now_hv = self._now_wall()
                    if step_row_id is not None:
                        s_row = await db.get(PlaybookRunStep, step_row_id)
                        if s_row:
                            s_row.status = PlaybookStepStatus.HUMAN_PAUSED
                            s_row.account_id = trigger_account_id
                            s_row.telegram_message_id = sent_msg_id
                            s_row.bot_reply_text = reply_text
                            s_row.bot_reply_msg_id = reply_msg_id
                            s_row.extracted_vars_json = (
                                json.dumps(published_vars, ensure_ascii=False)
                                if published_vars
                                else None
                            )
                            s_row.error_message = effective_hv_err
                            s_row.duration_ms = duration_ms
                            s_row.completed_at = now_hv
                    else:
                        db.add(
                            PlaybookRunStep(
                                run_id=run_id,
                                step_index=step_index,
                                step_id=db_step_id,
                                step_type="send_command",
                                phase=phase,
                                role_name=db_role_name,
                                account_id=trigger_account_id,
                                rendered_command=rendered_cmd_text,
                                telegram_message_id=sent_msg_id,
                                bot_reply_text=reply_text,
                                bot_reply_msg_id=reply_msg_id,
                                status=PlaybookStepStatus.HUMAN_PAUSED,
                                error_message=effective_hv_err,
                                duration_ms=duration_ms,
                                started_at=now_hv,
                                completed_at=now_hv,
                            )
                        )
                    if log_row_id is not None:
                        await MessageLogService.update_result(
                            db,
                            log_row_id,
                            LogStatus.FAILED,
                            error_message=effective_hv_err,
                            execution_time_ms=duration_ms,
                            telegram_message_id=sent_msg_id,
                            bot_reply_text=reply_text,
                            bot_reply_msg_id=reply_msg_id,
                            extracted_vars=published_vars or None,
                        )
                    paused_task_ids = await AccountService.deactivate_for_human_verify(
                        db,
                        trigger_account_id,
                        reason=effective_hv_err,
                        _locks_already_held=True,
                    )
                    await db.execute(
                        update(PlaybookRun)
                        .where(
                            PlaybookRun.id == run_id,
                            PlaybookRun.execution_token == execution_token,
                        )
                        .values(
                            status=PlaybookRunStatus.HUMAN_PAUSED,
                            completed_at=now_hv,
                            error_message=effective_hv_err[:4000],
                        )
                    )
                    await db.commit()
            if paused_task_ids:
                from app.workers.scheduler import reconcile_task_jobs

                await reconcile_task_jobs(paused_task_ids, db_factory=db_factory)
            return {
                "status": "human_paused",
                "error": effective_hv_err,
            }

        async def _check_rate_limit_for_send(
            *,
            account: Account,
            redis_lock_lost: asyncio.Event,
            required_remaining: float = 0.0,
        ) -> tuple[str, str, bool]:
            """
            单条消息独立限流检查（含群/全局短退避与截止窗拦截）。
            返回 (outcome['allowed'|'denied'|'deadline'|'cancelled'|'lock_lost'], reason, waited_rate_limit)
            """
            rate_reason = ""
            waited = False
            for _attempt in range(3):
                if redis_lock_lost.is_set() or abort_event.is_set():
                    abort_event.set()
                    return "lock_lost", "限流前发送锁或互斥锁已丢失", waited
                if cancel_event.is_set() or self._stop_event.is_set():
                    return "cancelled", "运行已取消", waited
                if (
                    effective_deadline is not None
                    and self._now_mono() + required_remaining > effective_deadline
                ):
                    return (
                        "deadline",
                        f"步骤 {step_id}: 限流检查前已超过批次截止时间窗",
                        waited,
                    )

                with bind_rate_limit_db_factory(db_factory):
                    rc = await rate_limiter.check_all(account.id, group.id)
                if rc["allowed"]:
                    return "allowed", "", waited
                rate_reason = rc["reason"]
                lvl = rate_limiter.infer_level(rc)
                if lvl in ("group", "global") and _attempt < 2:
                    backoff = self._sample_rate_limit_backoff()
                    if (
                        effective_deadline is not None
                        and self._now_mono() + backoff + required_remaining > effective_deadline
                    ):
                        return (
                            "deadline",
                            f"步骤 {step_id}: 触发限流（{rate_reason}），退避 {backoff:.1f}s 将超过批次截止时间窗，已放弃重试",
                            waited,
                        )
                    waited = True
                    ok_wait = await self._interruptible_sleep(
                        backoff,
                        cancel_event,
                        abort_event,
                        redis_lock_lost,
                        self._stop_event,
                    )
                    if not ok_wait:
                        return (
                            "cancelled" if cancel_event.is_set() else "lock_lost",
                            "限流等待被中止",
                            waited,
                        )
                    continue
                break
            return "denied", f"触发限流：{rate_reason}", waited

        for member_idx, account_id in enumerate(account_ids):
            if cancel_event.is_set() or self._stop_event.is_set():
                return {"status": "cancelled", "error": "运行已取消"}
            if abort_event.is_set():
                return {"status": "lock_lost", "error": "互斥锁或租约已失效"}

            step_start_ts = time.time()

            # CR-05：进入成员前检查截止窗
            if effective_deadline is not None and self._now_mono() > effective_deadline:
                deadline_breached = True
                deadline_error = f"步骤 {step_id}: 超过批次截止时间窗，拦截账号 {account_id} 不再发送"
                await _record_member_timeout(account_id, deadline_error, step_start_ts)
                break

            if member_idx > 0 and delay_range and len(delay_range) == 2:
                gap = random.uniform(float(delay_range[0]), float(delay_range[1]))
                if gap > 0:
                    if effective_deadline is not None and self._now_mono() + gap > effective_deadline:
                        deadline_breached = True
                        deadline_error = (
                            f"步骤 {step_id}: 成员错峰等待 {gap:.2f}s 将超过批次截止时间窗，已拦截账号 {account_id}"
                        )
                        await _record_member_timeout(account_id, deadline_error, step_start_ts)
                        break
                    ok_sleep = await self._interruptible_sleep(
                        gap, cancel_event, abort_event, self._stop_event
                    )
                    if not ok_sleep:
                        return {
                            "status": "cancelled" if cancel_event.is_set() else "lock_lost",
                            "error": "成员错峰等待被中止",
                        }
                    if effective_deadline is not None and self._now_mono() > effective_deadline:
                        deadline_breached = True
                        deadline_error = f"步骤 {step_id}: 成员错峰后超过批次截止时间窗，拦截账号 {account_id}"
                        await _record_member_timeout(account_id, deadline_error, step_start_ts)
                        break

            pre_send_done = False
            retry_attempts_used = 0
            retry_recheck_ids: set[int] = set()
            member_deadline_stop = False

            while True:
                if cancel_event.is_set() or self._stop_event.is_set():
                    return {"status": "cancelled", "error": "运行已取消"}
                if abort_event.is_set():
                    return {"status": "lock_lost", "error": "互斥锁或租约已失效"}

                attempt_start_ts = time.time()
                lock_wait_timeout = 5.0
                if effective_deadline is not None:
                    rem_lock = effective_deadline - self._now_mono()
                    if rem_lock <= 0:
                        deadline_breached = True
                        deadline_error = f"步骤 {step_id}: 获取发送锁前已超过批次截止时间窗"
                        await _record_member_timeout(account_id, deadline_error, attempt_start_ts)
                        member_deadline_stop = True
                        break
                    lock_wait_timeout = min(5.0, max(rem_lock, 0.01))

                pending_retry_wait_secs: Optional[float] = None
                retry_account_snapshot: Optional[Account] = None
                member_finished = False

                # CR-C02 / D3：Redis 发信锁仅覆盖单次发信与短轮询，占用跨分钟等待前必须退出本上下文释放
                async with task_executor.account_send_lock(
                    account_id, timeout_seconds=lock_wait_timeout
                ) as (
                    redis_lock_token,
                    redis_lock_lost,
                ):
                    if not redis_lock_token:
                        if effective_deadline is not None and self._now_mono() > effective_deadline:
                            deadline_breached = True
                            deadline_error = f"步骤 {step_id}: 账号 {account_id} 等待发送锁超批次截止窗"
                            await _record_member_timeout(account_id, deadline_error, attempt_start_ts)
                            member_deadline_stop = True
                            break
                        last_error = f"账号 {account_id} 获取发送锁超时"
                        async with db_factory() as db:
                            db.add(
                                PlaybookRunStep(
                                    run_id=run_id,
                                    step_index=step_index,
                                    step_id=db_step_id,
                                    step_type="send_command",
                                    phase=phase,
                                    role_name=db_role_name,
                                    account_id=account_id,
                                    status=PlaybookStepStatus.FAILED,
                                    error_message=last_error,
                                    duration_ms=(time.time() - attempt_start_ts) * 1000,
                                    started_at=self._now_wall(),
                                    completed_at=self._now_wall(),
                                )
                            )
                            await db.commit()
                        member_finished = True
                        break

                    if effective_deadline is not None and self._now_mono() > effective_deadline:
                        deadline_breached = True
                        deadline_error = f"步骤 {step_id}: 持锁后超过批次截止时间窗，拦截账号 {account_id}"
                        await _record_member_timeout(account_id, deadline_error, attempt_start_ts)
                        member_deadline_stop = True
                        break

                    # 预检（含全员独占锁/非独占避让他人 DB 独占锁、run 状态、账号 is_active）
                    ok, account, reason_kind, check_err = await self._preflight_verify_before_send(
                        db_factory,
                        run_id=run_id,
                        execution_token=execution_token,
                        account_id=account_id,
                        all_account_ids=all_account_ids,
                        exclusive_lock=exclusive_lock,
                        lock_token=lock_token,
                    )
                    if not ok or account is None:
                        if reason_kind == "lock_lost":
                            abort_event.set()
                            return {"status": "lock_lost", "error": check_err}
                        if reason_kind == "cancelled":
                            return {"status": "cancelled", "error": check_err}
                        # 账号停用或被他人独占锁占用：仅当前成员失败，不发信
                        last_error = check_err
                        async with db_factory() as db:
                            db.add(
                                PlaybookRunStep(
                                    run_id=run_id,
                                    step_index=step_index,
                                    step_id=db_step_id,
                                    step_type="send_command",
                                    phase=phase,
                                    role_name=db_role_name,
                                    account_id=account_id,
                                    status=PlaybookStepStatus.FAILED,
                                    error_message=check_err,
                                    duration_ms=(time.time() - attempt_start_ts) * 1000,
                                    started_at=self._now_wall(),
                                    completed_at=self._now_wall(),
                                )
                            )
                            await db.commit()
                        member_finished = True
                        break

                    retry_account_snapshot = account
                    abort_kind_holder: dict[str, Optional[str]] = {"kind": None, "error": None}

                    def _make_before_send_check(required_remaining: float = 0.0):
                        """CR-PLAN-04：前置与正式命令共源最终硬闸，异步 DB 校验返回后同步复查全部 5 项。"""

                        async def _gate() -> Optional[str]:
                            if cancel_event.is_set() or self._stop_event.is_set():
                                abort_kind_holder["kind"] = "cancelled"
                                abort_kind_holder["error"] = "发送前运行已取消"
                                return abort_kind_holder["error"]
                            if abort_event.is_set() or redis_lock_lost.is_set():
                                abort_event.set()
                                abort_kind_holder["kind"] = "lock_lost"
                                abort_kind_holder["error"] = "发送前独占锁或发送锁已失效"
                                return abort_kind_holder["error"]
                            if (
                                effective_deadline is not None
                                and self._now_mono() + required_remaining > effective_deadline
                            ):
                                abort_kind_holder["kind"] = "deadline_exceeded"
                                abort_kind_holder["error"] = (
                                    f"步骤 {step_id}: 临发复查已超过批次截止时间窗，放弃发送"
                                )
                                return abort_kind_holder["error"]
                            ok_now, _acc_now, rk_now, err_now = await self._preflight_verify_before_send(
                                db_factory,
                                run_id=run_id,
                                execution_token=execution_token,
                                account_id=account_id,
                                all_account_ids=all_account_ids,
                                exclusive_lock=exclusive_lock,
                                lock_token=lock_token,
                            )
                            if not ok_now:
                                abort_kind_holder["kind"] = rk_now or "lock_lost"
                                abort_kind_holder["error"] = err_now or "发送前全员锁或运行状态校验失败"
                                if rk_now == "lock_lost":
                                    abort_event.set()
                                return abort_kind_holder["error"]
                            # 最终异步 DB 校验返回后，同步再次复查全部 5 项（cancel/stop/abort/redis_lock_lost/deadline）
                            if cancel_event.is_set() or self._stop_event.is_set():
                                abort_kind_holder["kind"] = "cancelled"
                                abort_kind_holder["error"] = "临发异步校验后运行已取消"
                                return abort_kind_holder["error"]
                            if abort_event.is_set() or redis_lock_lost.is_set():
                                abort_event.set()
                                abort_kind_holder["kind"] = "lock_lost"
                                abort_kind_holder["error"] = "临发异步校验后独占锁或发送锁已失效"
                                return abort_kind_holder["error"]
                            if (
                                effective_deadline is not None
                                and self._now_mono() + required_remaining > effective_deadline
                            ):
                                abort_kind_holder["kind"] = "deadline_exceeded"
                                abort_kind_holder["error"] = (
                                    f"步骤 {step_id}: 临发异步校验后已超过批次截止时间窗，放弃发送"
                                )
                                return abort_kind_holder["error"]
                            return None

                        return _gate

                    # ==================== A. 前置唤醒发信（仅账号首轮，重试绝不重发） ====================
                    if has_pre_send and not pre_send_done:
                        if (
                            effective_deadline is not None
                            and self._now_mono() + pre_send_delay_seconds > effective_deadline
                        ):
                            deadline_breached = True
                            deadline_error = (
                                f"步骤 {step_id}: 剩余截止时间窗不足以容纳前置唤醒间隔（{pre_send_delay_seconds}s），放弃发送"
                            )
                            await _record_member_timeout(account_id, deadline_error, attempt_start_ts)
                            member_deadline_stop = True
                            break

                        try:
                            rendered_pre_cmd = render_template(
                                str(pre_send_cmd_tpl),
                                ctx=context_vars,
                                account=account,
                                vars_map=playbook_vars,
                                normalize_dot_prefix=normalize_dot_prefix,
                            )
                        except TemplateRenderError as exc:
                            last_error = f"前置唤醒命令模板渲染失败: {exc}"
                            async with db_factory() as db:
                                db.add(
                                    PlaybookRunStep(
                                        run_id=run_id,
                                        step_index=step_index,
                                        step_id=db_step_id,
                                        step_type="send_command",
                                        phase=phase,
                                        role_name=db_role_name,
                                        account_id=account_id,
                                        rendered_command=str(pre_send_cmd_tpl),
                                        status=PlaybookStepStatus.FAILED,
                                        error_message=last_error,
                                        duration_ms=(time.time() - attempt_start_ts) * 1000,
                                        started_at=self._now_wall(),
                                        completed_at=self._now_wall(),
                                    )
                                )
                                await db.commit()
                            member_finished = True
                            break

                        rl_state, rl_msg, rl_waited = await _check_rate_limit_for_send(
                            account=account,
                            redis_lock_lost=redis_lock_lost,
                            required_remaining=pre_send_delay_seconds,
                        )
                        if rl_state == "cancelled":
                            return {"status": "cancelled", "error": rl_msg}
                        if rl_state == "lock_lost":
                            abort_event.set()
                            return {"status": "lock_lost", "error": rl_msg}
                        if rl_state == "deadline":
                            deadline_breached = True
                            deadline_error = rl_msg
                            await _record_member_timeout(account_id, deadline_error, attempt_start_ts)
                            member_deadline_stop = True
                            break
                        if rl_state != "allowed":
                            last_error = f"前置唤醒{rl_msg}"
                            async with db_factory() as db:
                                db.add(
                                    PlaybookRunStep(
                                        run_id=run_id,
                                        step_index=step_index,
                                        step_id=db_step_id,
                                        step_type="send_command",
                                        phase=phase,
                                        role_name=db_role_name,
                                        account_id=account_id,
                                        rendered_command=rendered_pre_cmd,
                                        status=PlaybookStepStatus.FAILED,
                                        error_message=last_error,
                                        duration_ms=(time.time() - attempt_start_ts) * 1000,
                                        started_at=self._now_wall(),
                                        completed_at=self._now_wall(),
                                    )
                                )
                                await db.commit()
                            member_finished = True
                            break

                        if rl_waited:
                            ok_pre2, acc_pre2, rk_pre2, err_pre2 = await self._preflight_verify_before_send(
                                db_factory,
                                run_id=run_id,
                                execution_token=execution_token,
                                account_id=account_id,
                                all_account_ids=all_account_ids,
                                exclusive_lock=exclusive_lock,
                                lock_token=lock_token,
                            )
                            if not ok_pre2 or acc_pre2 is None:
                                if rk_pre2 == "lock_lost":
                                    abort_event.set()
                                    return {"status": "lock_lost", "error": err_pre2}
                                if rk_pre2 == "cancelled":
                                    return {"status": "cancelled", "error": err_pre2}
                                last_error = err_pre2
                                member_finished = True
                                break
                            account = acc_pre2
                            retry_account_snapshot = account

                        async with db_factory() as db:
                            pre_log_row = await MessageLogService.create(
                                db,
                                owner_user_id=owner_user_id,
                                account_id=account.id,
                                group_id=group.id,
                                playbook_run_id=run_id,
                                message_content=rendered_pre_cmd,
                                status=LogStatus.PENDING,
                            )
                            await db.commit()
                            pre_log_row_id = pre_log_row.id

                        pre_gate = _make_before_send_check(required_remaining=pre_send_delay_seconds)
                        pre_send_ok = False
                        pre_sent_msg_id: Optional[int] = None
                        pre_send_err: Optional[str] = None
                        pre_dur_ms = 0.0
                        try:
                            async with self._linked_stop_event(
                                cancel_event, abort_event, redis_lock_lost, self._stop_event
                            ) as pre_stop:
                                pre_res = await message_engine.send(
                                    account,
                                    group,
                                    rendered_pre_cmd,
                                    max_retries=0,
                                    stop_event=pre_stop,
                                    before_send_check=pre_gate,
                                )
                                pre_send_ok = bool(pre_res.success)
                                pre_sent_msg_id = pre_res.message_id
                                pre_send_err = pre_res.error
                                pre_dur_ms = (
                                    pre_res.execution_time_ms
                                    or (time.time() - attempt_start_ts) * 1000
                                )
                        except asyncio.CancelledError:
                            async with db_factory() as db:
                                await MessageLogService.update_result(
                                    db, pre_log_row_id, LogStatus.FAILED, error_message="前置唤醒发送被取消"
                                )
                                await db.commit()
                            raise
                        except Exception as exc:
                            pre_send_ok = False
                            pre_send_err = f"前置唤醒发送异常: {exc}"
                            pre_dur_ms = (time.time() - attempt_start_ts) * 1000

                        # CR-PLAN-01A：前置发送成功但无法提取可靠正整数 ID 时严格 Fail-Closed
                        pre_has_valid_id = (
                            isinstance(pre_sent_msg_id, int)
                            and not isinstance(pre_sent_msg_id, bool)
                            and pre_sent_msg_id > 0
                        )
                        if pre_send_ok and not pre_has_valid_id:
                            pre_send_ok = False
                            pre_send_err = (
                                "前置唤醒消息发送成功但无法确定可靠消息 ID，已按安全策略中止当前成员后续发送"
                            )

                        async with db_factory() as db:
                            await MessageLogService.update_result(
                                db,
                                pre_log_row_id,
                                LogStatus.SUCCESS if pre_send_ok else LogStatus.FAILED,
                                error_message=pre_send_err,
                                execution_time_ms=pre_dur_ms,
                                telegram_message_id=pre_sent_msg_id if pre_has_valid_id else None,
                            )
                            await db.commit()

                        if (
                            abort_kind_holder["kind"] == "cancelled"
                            or cancel_event.is_set()
                            or self._stop_event.is_set()
                        ):
                            return {
                                "status": "cancelled",
                                "error": abort_kind_holder["error"] or "运行已取消",
                            }
                        if (
                            abort_kind_holder["kind"] == "lock_lost"
                            or redis_lock_lost.is_set()
                            or abort_event.is_set()
                        ):
                            abort_event.set()
                            return {
                                "status": "lock_lost",
                                "error": abort_kind_holder["error"] or "前置唤醒期间锁已丢失",
                            }
                        if abort_kind_holder["kind"] == "deadline_exceeded":
                            deadline_breached = True
                            deadline_error = abort_kind_holder["error"] or pre_send_err
                            await _record_member_timeout(
                                account_id,
                                deadline_error or f"步骤 {step_id}: 前置唤醒超过批次截止时间窗",
                                attempt_start_ts,
                            )
                            member_deadline_stop = True
                            break

                        if not pre_send_ok:
                            last_error = pre_send_err or f"步骤 {step_id}: 前置唤醒消息发送失败"
                            async with db_factory() as db:
                                db.add(
                                    PlaybookRunStep(
                                        run_id=run_id,
                                        step_index=step_index,
                                        step_id=db_step_id,
                                        step_type="send_command",
                                        phase=phase,
                                        role_name=db_role_name,
                                        account_id=account_id,
                                        rendered_command=rendered_pre_cmd,
                                        status=PlaybookStepStatus.FAILED,
                                        error_message=last_error,
                                        duration_ms=pre_dur_ms,
                                        started_at=self._now_wall(),
                                        completed_at=self._now_wall(),
                                    )
                                )
                                await db.commit()
                            member_finished = True
                            break

                        assert pre_sent_msg_id is not None
                        # 仅记录本方发送归属与独立 P1 游标；严禁写入 cursor_msg_id 与 business_sent_msg_ids
                        run_state["own_sent_msg_ids"].add(pre_sent_msg_id)
                        run_state.setdefault("own_sent_msg_accounts", {})[pre_sent_msg_id] = account.id
                        if run_state.get("p1_cursor_msg_id") is None:
                            run_state["p1_cursor_msg_id"] = pre_sent_msg_id
                        pre_send_done = True

                        # 前置间隔期间使用专用 P1 反挂机观察器，覆盖前置 1 引发的自证（CR-PLAN-01）
                        if pre_send_delay_seconds > 0:
                            async with self._linked_stop_event(
                                cancel_event, abort_event, redis_lock_lost, self._stop_event
                            ) as pre_wait_stop:
                                pre_watch = await message_engine.watch_human_verify(
                                    account,
                                    group,
                                    bot_identifier=bot_identifier,
                                    human_verify_keywords=merged_hv,
                                    duration_seconds=pre_send_delay_seconds,
                                    poll_interval_seconds=min(0.5, pre_send_delay_seconds),
                                    after_message_id=run_state.get("p1_cursor_msg_id"),
                                    own_sent_msg_ids=set(run_state.get("own_sent_msg_ids") or set()),
                                    own_sent_msg_accounts=dict(
                                        run_state.get("own_sent_msg_accounts") or {}
                                    ),
                                    own_account_names=dict(
                                        run_state.get("own_account_names") or {}
                                    ),
                                    stop_event=pre_wait_stop,
                                    absolute_deadline=effective_deadline,
                                    clock=self._now_mono,
                                )
                            if pre_watch.status == "human_verify":
                                hv_acc_id = pre_watch.human_verify_account_id or account.id
                                return await _commit_human_verify_pause(
                                    trigger_account_id=hv_acc_id,
                                    sender_account_id=account.id,
                                    hv_err_msg=pre_watch.error
                                    or "前置唤醒等待期间命中反挂机验证关键词",
                                    sent_msg_id=pre_sent_msg_id,
                                    reply_text=pre_watch.bot_reply_text,
                                    reply_msg_id=pre_watch.bot_reply_msg_id,
                                    duration_ms=pre_watch.execution_time_ms
                                    or (time.time() - attempt_start_ts) * 1000,
                                    rendered_cmd_text=rendered_pre_cmd,
                                )
                            if (
                                pre_watch.status == "aborted"
                                or cancel_event.is_set()
                                or self._stop_event.is_set()
                                or abort_event.is_set()
                                or redis_lock_lost.is_set()
                            ):
                                if cancel_event.is_set() or self._stop_event.is_set():
                                    return {"status": "cancelled", "error": "前置唤醒等待被取消"}
                                abort_event.set()
                                return {"status": "lock_lost", "error": "前置唤醒等待期间锁已丢失"}
                            if (
                                isinstance(pre_watch.max_seen_msg_id, int)
                                and pre_watch.max_seen_msg_id > 0
                            ):
                                run_state["p1_cursor_msg_id"] = max(
                                    int(run_state.get("p1_cursor_msg_id") or 0),
                                    pre_watch.max_seen_msg_id,
                                )
                            if effective_deadline is not None and self._now_mono() > effective_deadline:
                                deadline_breached = True
                                deadline_error = (
                                    f"步骤 {step_id}: 前置唤醒等待后超过批次截止时间窗，拦截正式命令"
                                )
                                await _record_member_timeout(
                                    account_id, deadline_error, attempt_start_ts
                                )
                                member_deadline_stop = True
                                break

                            # 间隔后复查锁与账号启用态
                            ok_after_pre, acc_after_pre, rk_after_pre, err_after_pre = (
                                await self._preflight_verify_before_send(
                                    db_factory,
                                    run_id=run_id,
                                    execution_token=execution_token,
                                    account_id=account_id,
                                    all_account_ids=all_account_ids,
                                    exclusive_lock=exclusive_lock,
                                    lock_token=lock_token,
                                )
                            )
                            if not ok_after_pre or acc_after_pre is None:
                                if rk_after_pre == "lock_lost":
                                    abort_event.set()
                                    return {"status": "lock_lost", "error": err_after_pre}
                                if rk_after_pre == "cancelled":
                                    return {"status": "cancelled", "error": err_after_pre}
                                last_error = err_after_pre
                                async with db_factory() as db:
                                    db.add(
                                        PlaybookRunStep(
                                            run_id=run_id,
                                            step_index=step_index,
                                            step_id=db_step_id,
                                            step_type="send_command",
                                            phase=phase,
                                            role_name=db_role_name,
                                            account_id=account_id,
                                            status=PlaybookStepStatus.FAILED,
                                            error_message=err_after_pre,
                                            duration_ms=(time.time() - attempt_start_ts) * 1000,
                                            started_at=self._now_wall(),
                                            completed_at=self._now_wall(),
                                        )
                                    )
                                    await db.commit()
                                member_finished = True
                                break
                            account = acc_after_pre
                            retry_account_snapshot = account

                    # ==================== B. 正式命令发信与等待回复 ====================
                    # 渲染命令模板与可选 wait_reply.match_contains / ownership_match 模板
                    rendered_match_contains: Optional[str] = None
                    rendered_wr_ownership: Optional[str] = None
                    try:
                        rendered_cmd = render_template(
                            str(step.get("command") or ""),
                            ctx=context_vars,
                            account=account,
                            vars_map=playbook_vars,
                            normalize_dot_prefix=normalize_dot_prefix,
                        )
                        if wait_reply and wait_reply.get("match_contains"):
                            rendered_match_contains = render_template(
                                str(wait_reply.get("match_contains")),
                                ctx=context_vars,
                                account=account,
                                vars_map=playbook_vars,
                                normalize_dot_prefix=False,
                            )
                        if wait_reply and wait_reply.get("ownership_match"):
                            raw_wr_own = render_template(
                                str(wait_reply.get("ownership_match")),
                                ctx=context_vars,
                                account=account,
                                vars_map=playbook_vars,
                                normalize_dot_prefix=False,
                            )
                            if raw_wr_own.strip():
                                rendered_wr_ownership = raw_wr_own.strip()
                    except TemplateRenderError as exc:
                        last_error = str(exc)
                        async with db_factory() as db:
                            db.add(
                                PlaybookRunStep(
                                    run_id=run_id,
                                    step_index=step_index,
                                    step_id=db_step_id,
                                    step_type="send_command",
                                    phase=phase,
                                    role_name=db_role_name,
                                    account_id=account_id,
                                    rendered_command=str(step.get("command") or ""),
                                    status=PlaybookStepStatus.FAILED,
                                    error_message=last_error,
                                    duration_ms=(time.time() - attempt_start_ts) * 1000,
                                    started_at=self._now_wall(),
                                    completed_at=self._now_wall(),
                                )
                            )
                            await db.commit()
                        member_finished = True
                        break

                    # 每条正式/重试命令独立检查限流（若群/全局限流则短等重试最多 2 次）
                    rl_state, rl_msg, waited_rate_limit = await _check_rate_limit_for_send(
                        account=account,
                        redis_lock_lost=redis_lock_lost,
                        required_remaining=0.0,
                    )
                    if rl_state == "cancelled":
                        return {"status": "cancelled", "error": rl_msg}
                    if rl_state == "lock_lost":
                        abort_event.set()
                        return {"status": "lock_lost", "error": rl_msg}
                    if rl_state == "deadline":
                        deadline_breached = True
                        deadline_error = rl_msg
                        await _record_member_timeout(account_id, deadline_error, attempt_start_ts)
                        member_deadline_stop = True
                        break
                    if rl_state != "allowed":
                        last_error = rl_msg
                        async with db_factory() as db:
                            db.add(
                                PlaybookRunStep(
                                    run_id=run_id,
                                    step_index=step_index,
                                    step_id=db_step_id,
                                    step_type="send_command",
                                    phase=phase,
                                    role_name=db_role_name,
                                    account_id=account_id,
                                    rendered_command=rendered_cmd,
                                    status=PlaybookStepStatus.FAILED,
                                    error_message=last_error,
                                    duration_ms=(time.time() - attempt_start_ts) * 1000,
                                    started_at=self._now_wall(),
                                    completed_at=self._now_wall(),
                                )
                            )
                            await db.commit()
                        member_finished = True
                        break

                    # CR-C01：若限流等待过，发信前必须紧贴复查全员独占锁、run 状态、Redis 锁与账号启用状态
                    if redis_lock_lost.is_set():
                        abort_event.set()
                        return {"status": "lock_lost", "error": "发信前账号 Redis 发送锁已丢失"}
                    if waited_rate_limit:
                        ok2, account2, reason_kind2, check_err2 = await self._preflight_verify_before_send(
                            db_factory,
                            run_id=run_id,
                            execution_token=execution_token,
                            account_id=account_id,
                            all_account_ids=all_account_ids,
                            exclusive_lock=exclusive_lock,
                            lock_token=lock_token,
                        )
                        if not ok2 or account2 is None:
                            if reason_kind2 == "lock_lost":
                                abort_event.set()
                                return {"status": "lock_lost", "error": check_err2}
                            if reason_kind2 == "cancelled":
                                return {"status": "cancelled", "error": check_err2}
                            last_error = check_err2
                            member_finished = True
                            break
                        account = account2
                        retry_account_snapshot = account

                    # 短事务创建本轮尝试的 RUNNING step 与 PENDING MessageLog（不追加 step_id 后缀防超 100 字符）
                    now = self._now_wall()
                    async with db_factory() as db:
                        step_row = PlaybookRunStep(
                            run_id=run_id,
                            step_index=step_index,
                            step_id=db_step_id,
                            step_type="send_command",
                            phase=phase,
                            role_name=db_role_name,
                            account_id=account_id,
                            rendered_command=rendered_cmd,
                            status=PlaybookStepStatus.RUNNING,
                            started_at=now,
                        )
                        db.add(step_row)
                        log_row = await MessageLogService.create(
                            db,
                            owner_user_id=owner_user_id,
                            account_id=account.id,
                            group_id=group.id,
                            playbook_run_id=run_id,
                            message_content=rendered_cmd,
                            status=LogStatus.PENDING,
                        )
                        await db.commit()
                        step_row_id = step_row.id
                        log_row_id = log_row.id

                    # 无 DB 会话：发起 Telethon 发送与（可选）等待 Bot 回复；使用共源最终临发硬闸
                    abort_kind_holder = {"kind": None, "error": None}
                    _before_actual_send = _make_before_send_check(required_remaining=0.0)
                    is_success = False
                    is_human_verify = False
                    is_retry_hit = False
                    hv_trigger_account_id: int = account.id
                    final_step_status = PlaybookStepStatus.FAILED
                    err_msg: Optional[str] = None
                    sent_msg_id: Optional[int] = None
                    reply_text: Optional[str] = None
                    reply_msg_id: Optional[int] = None
                    reply_date: Optional[datetime] = None
                    matched_via_broadcast = False
                    max_seen_from_res: Optional[int] = None
                    extracted: dict[str, Any] = {}
                    duration_ms = 0.0

                    try:
                        async with self._linked_stop_event(
                            cancel_event, abort_event, redis_lock_lost, self._stop_event
                        ) as linked_stop:
                            if wait_reply:
                                wr_timeout = float(wait_reply.get("timeout_seconds") or 15.0)
                                wr_extra_kwargs: dict[str, Any] = {}
                                if (
                                    wait_reply.get("reply_match_mode")
                                    and wait_reply.get("reply_match_mode") != "any"
                                ):
                                    wr_extra_kwargs["reply_match_mode"] = wait_reply["reply_match_mode"]
                                if rendered_wr_ownership:
                                    wr_extra_kwargs["ownership_match"] = rendered_wr_ownership
                                if wait_reply.get("allow_broadcast_keywords"):
                                    wr_extra_kwargs["allow_broadcast_keywords"] = list(
                                        wait_reply["allow_broadcast_keywords"]
                                    )
                                if raw_retry_kws:
                                    wr_extra_kwargs["retry_keywords"] = list(raw_retry_kws)
                                if max_retry_attempts > 0:
                                    wr_extra_kwargs["max_retries"] = 0
                                if retry_recheck_ids:
                                    wr_extra_kwargs["recheck_message_ids"] = set(retry_recheck_ids)
                                if run_state.get("p1_cursor_msg_id") is not None:
                                    wr_extra_kwargs["p1_after_message_id"] = run_state[
                                        "p1_cursor_msg_id"
                                    ]
                                if run_state.get("own_sent_msg_ids"):
                                    wr_extra_kwargs["own_sent_msg_ids"] = set(
                                        run_state["own_sent_msg_ids"]
                                    )
                                if run_state.get("own_sent_msg_accounts"):
                                    wr_extra_kwargs["own_sent_msg_accounts"] = dict(
                                        run_state["own_sent_msg_accounts"]
                                    )
                                if run_state.get("own_account_names"):
                                    wr_extra_kwargs["own_account_names"] = dict(
                                        run_state["own_account_names"]
                                    )

                                if effective_deadline is not None:
                                    rem_wr = effective_deadline - self._now_mono()
                                    if rem_wr <= 0:
                                        abort_kind_holder["kind"] = "deadline_exceeded"
                                        abort_kind_holder["error"] = (
                                            f"步骤 {step_id}: 发信前已超过批次截止时间窗"
                                        )
                                        inter_res = InteractiveResult(
                                            success=False,
                                            status="aborted",
                                            error=abort_kind_holder["error"],
                                            execution_time_ms=(time.time() - attempt_start_ts)
                                            * 1000,
                                        )
                                    else:
                                        inter_res = await message_engine.send_and_wait_reply(
                                            account,
                                            group,
                                            rendered_cmd,
                                            bot_identifier=bot_identifier,
                                            timeout_seconds=min(wr_timeout, max(rem_wr, 0.05)),
                                            poll_interval_seconds=float(
                                                wait_reply.get("poll_interval_seconds") or 1.0
                                            ),
                                            extract_vars=wait_reply.get("extract_vars"),
                                            required_vars=wait_reply.get("required_vars"),
                                            success_keywords=wait_reply.get("success_keywords"),
                                            failure_keywords=wait_reply.get("failure_keywords"),
                                            human_verify_keywords=merged_hv,
                                            match_contains=rendered_match_contains,
                                            absolute_deadline=effective_deadline,
                                            clock=self._now_mono,
                                            stop_event=linked_stop,
                                            before_send_check=_before_actual_send,
                                            **wr_extra_kwargs,
                                        )
                                else:
                                    inter_res = await message_engine.send_and_wait_reply(
                                        account,
                                        group,
                                        rendered_cmd,
                                        bot_identifier=bot_identifier,
                                        timeout_seconds=wr_timeout,
                                        poll_interval_seconds=float(
                                            wait_reply.get("poll_interval_seconds") or 1.0
                                        ),
                                        extract_vars=wait_reply.get("extract_vars"),
                                        required_vars=wait_reply.get("required_vars"),
                                        success_keywords=wait_reply.get("success_keywords"),
                                        failure_keywords=wait_reply.get("failure_keywords"),
                                        human_verify_keywords=merged_hv,
                                        match_contains=rendered_match_contains,
                                        stop_event=linked_stop,
                                        before_send_check=_before_actual_send,
                                        **wr_extra_kwargs,
                                    )
                                step_status_map = {
                                    "success": PlaybookStepStatus.SUCCESS,
                                    "timeout": PlaybookStepStatus.TIMEOUT,
                                    "human_verify": PlaybookStepStatus.HUMAN_PAUSED,
                                    "failure": PlaybookStepStatus.FAILED,
                                    "retry": PlaybookStepStatus.FAILED,
                                    "extract_failed": PlaybookStepStatus.FAILED,
                                    "send_failed": PlaybookStepStatus.FAILED,
                                    "aborted": (
                                        PlaybookStepStatus.TIMEOUT
                                        if abort_kind_holder["kind"] == "deadline_exceeded"
                                        else PlaybookStepStatus.FAILED
                                    ),
                                    "no_match": PlaybookStepStatus.FAILED,
                                }
                                final_step_status = step_status_map.get(
                                    inter_res.status, PlaybookStepStatus.FAILED
                                )
                                is_success = inter_res.success
                                is_human_verify = inter_res.status == "human_verify"
                                is_retry_hit = inter_res.status == "retry"
                                hv_trigger_account_id = (
                                    getattr(inter_res, "human_verify_account_id", None)
                                    or account.id
                                )
                                err_msg = inter_res.error
                                sent_msg_id = inter_res.sent_message_id
                                reply_text = inter_res.bot_reply_text
                                reply_msg_id = inter_res.bot_reply_msg_id
                                reply_date = getattr(inter_res, "bot_reply_date", None)
                                matched_via_broadcast = bool(
                                    getattr(inter_res, "matched_via_broadcast", False)
                                )
                                max_seen_from_res = getattr(inter_res, "max_seen_msg_id", None)
                                extracted = dict(inter_res.extracted_vars or {})
                                duration_ms = (
                                    inter_res.execution_time_ms
                                    or (time.time() - attempt_start_ts) * 1000
                                )
                                if (
                                    not is_success
                                    and not is_human_verify
                                    and not is_retry_hit
                                    and effective_deadline is not None
                                    and inter_res.status == "timeout"
                                    and self._now_mono() >= effective_deadline
                                    and abort_kind_holder["kind"] is None
                                ):
                                    abort_kind_holder["kind"] = "deadline_exceeded"
                                    abort_kind_holder["error"] = (
                                        err_msg or f"步骤 {step_id}: 等待 Bot 回复已超过批次截止时间窗"
                                    )
                            else:
                                pre_abort = await _before_actual_send()
                                if pre_abort:
                                    is_success = False
                                    is_human_verify = False
                                    final_step_status = (
                                        PlaybookStepStatus.TIMEOUT
                                        if abort_kind_holder["kind"] == "deadline_exceeded"
                                        else PlaybookStepStatus.FAILED
                                    )
                                    err_msg = pre_abort
                                    duration_ms = (time.time() - attempt_start_ts) * 1000
                                else:
                                    send_res = await message_engine.send(
                                        account,
                                        group,
                                        rendered_cmd,
                                        max_retries=1,
                                        stop_event=linked_stop,
                                        before_send_check=_before_actual_send,
                                    )
                                    is_success = send_res.success
                                    is_human_verify = False
                                    final_step_status = (
                                        PlaybookStepStatus.SUCCESS
                                        if send_res.success
                                        else (
                                            PlaybookStepStatus.TIMEOUT
                                            if abort_kind_holder["kind"] == "deadline_exceeded"
                                            else PlaybookStepStatus.FAILED
                                        )
                                    )
                                    err_msg = send_res.error
                                    sent_msg_id = send_res.message_id
                                    duration_ms = (
                                        send_res.execution_time_ms
                                        or (time.time() - attempt_start_ts) * 1000
                                    )
                    except asyncio.CancelledError:
                        async with db_factory() as db:
                            s_row = await db.get(PlaybookRunStep, step_row_id)
                            if s_row:
                                s_row.status = PlaybookStepStatus.FAILED
                                s_row.error_message = "步骤执行被取消"
                                s_row.completed_at = self._now_wall()
                            await MessageLogService.update_result(
                                db, log_row_id, LogStatus.FAILED, error_message="步骤执行被取消"
                            )
                            await db.commit()
                        raise
                    except Exception as exc:
                        is_success = False
                        final_step_status = PlaybookStepStatus.FAILED
                        err_msg = f"步骤执行异常: {exc}"
                        duration_ms = (time.time() - attempt_start_ts) * 1000

                    # CR-06 / CR-PLAN-02：
                    # 1) sent_msg_id 始终记入 own_sent_msg_ids / own_sent_msg_accounts（P1 归因）；
                    # 2) 当 status == "retry" 时：严禁写入 cursor_msg_id 与 business_sent_msg_ids，防串读上一局公告；
                    # 3) 仅非 retry 有效发信更新 business_sent_msg_ids 与既有 cursor_msg_id / keep_reply_for_wait 语义。
                    if isinstance(sent_msg_id, int) and not isinstance(sent_msg_id, bool) and sent_msg_id > 0:
                        run_state["own_sent_msg_ids"].add(sent_msg_id)
                        run_state.setdefault("own_sent_msg_accounts", {})[sent_msg_id] = account.id
                        if not is_retry_hit:
                            run_state.setdefault("business_sent_msg_ids", set()).add(sent_msg_id)
                            if run_state["cursor_msg_id"] is None:
                                run_state["cursor_msg_id"] = sent_msg_id

                    keep_for_wait = bool(
                        (wait_reply and wait_reply.get("keep_reply_for_wait"))
                        or matched_via_broadcast
                    )
                    if (
                        isinstance(reply_msg_id, int)
                        and not isinstance(reply_msg_id, bool)
                        and reply_msg_id > 0
                    ):
                        if is_retry_hit:
                            run_state["consumed_bot_msg_ids"].add(reply_msg_id)
                            retry_recheck_ids.add(reply_msg_id)
                        else:
                            if not keep_for_wait:
                                run_state["consumed_bot_msg_ids"].add(reply_msg_id)
                            if run_state["cursor_msg_id"] is None:
                                if not keep_for_wait:
                                    run_state["cursor_msg_id"] = reply_msg_id
                                elif reply_msg_id > 1:
                                    run_state["cursor_msg_id"] = reply_msg_id - 1

                    # 推进独立 P1 观察游标
                    p1_candidates = [
                        v
                        for v in (
                            run_state.get("p1_cursor_msg_id"),
                            max_seen_from_res,
                            sent_msg_id,
                            reply_msg_id,
                        )
                        if isinstance(v, int) and not isinstance(v, bool) and v > 0
                    ]
                    if p1_candidates:
                        run_state["p1_cursor_msg_id"] = max(p1_candidates)

                    # CR-C03 / CR-PLAN-02：仅成功时发布变量；retry 严禁发布提取变量
                    published_vars: dict[str, Any] = {}
                    if is_success and not is_retry_hit and extracted:
                        context_vars.update(extracted)
                        published_vars = dict(extracted)

                    if is_success:
                        latest_success_reply_date = reply_date or latest_success_reply_date
                        if start_win_name and start_win_secs is not None:
                            if start_win_when is None or _evaluate_condition(
                                start_win_when,
                                context_vars=context_vars,
                                playbook_vars=playbook_vars,
                            ):
                                matched_window_date = reply_date

                    # 处理占用/可重试提示：算等待时长、检查截止窗、决定是准备锁外重试还是达到上限收口
                    if is_retry_hit and not is_human_verify:
                        if retry_attempts_used < max_retry_attempts:
                            pb_cfg = await self._resolve_playbook_engine_config(db_factory)
                            wait_secs, parsed_val = await compute_retry_delay_in_subprocess(
                                reply_text or "",
                                retry_delay_regex=retry_delay_regex,
                                retry_delay_unit=retry_delay_unit,
                                buffer_seconds=retry_delay_buffer_seconds,
                                default_delay_seconds=retry_default_delay_seconds,
                                max_delay_seconds=retry_max_delay_seconds,
                                timeout_seconds=float(
                                    pb_cfg.get(
                                        "regex_test_timeout_seconds",
                                        settings.REGEX_TEST_TIMEOUT_SECONDS,
                                    )
                                ),
                            )
                            next_attempt_no = retry_attempts_used + 1
                            if (
                                effective_deadline is not None
                                and self._now_mono() + wait_secs >= effective_deadline
                            ):
                                deadline_breached = True
                                deadline_error = (
                                    f"步骤 {step_id}: 命中占用提示需等待 {wait_secs:.0f}s，"
                                    f"将超过批次截止时间窗，放弃第 {next_attempt_no}/{max_retry_attempts} 次重试"
                                )
                                err_msg = deadline_error
                                final_step_status = PlaybookStepStatus.TIMEOUT
                                member_deadline_stop = True
                            else:
                                parsed_hint = (
                                    f"解析 {parsed_val}{retry_delay_unit}"
                                    if parsed_val is not None
                                    else "使用兜底时长"
                                )
                                err_msg = (
                                    f"第 {next_attempt_no}/{max_retry_attempts} 次命中占用/可重试提示"
                                    f"（{parsed_hint}），等待 {wait_secs:.0f}s 后重试"
                                )
                                final_step_status = PlaybookStepStatus.SKIPPED
                                pending_retry_wait_secs = wait_secs
                                logger.info(
                                    f"PlaybookRun {run_id} step={step_id} account={account.id}: {err_msg}"
                                )
                        else:
                            err_msg = (
                                f"命中占用/可重试提示且已达最大重试次数（{max_retry_attempts}/{max_retry_attempts}）："
                                f"{(reply_text or err_msg or '')[:200]}"
                            )
                            final_step_status = PlaybookStepStatus.FAILED
                            logger.warning(
                                f"PlaybookRun {run_id} step={step_id} account={account.id}: {err_msg}"
                            )

                    # 短事务落盘步骤结果、日志、上下文；命中反挂机词走统一归因停号
                    if is_human_verify:
                        return await _commit_human_verify_pause(
                            trigger_account_id=hv_trigger_account_id,
                            sender_account_id=account.id,
                            hv_err_msg=err_msg or "命中反挂机验证关键词，已停用账号并中止剧本",
                            step_row_id=step_row_id,
                            log_row_id=log_row_id,
                            sent_msg_id=sent_msg_id,
                            reply_text=reply_text,
                            reply_msg_id=reply_msg_id,
                            published_vars=published_vars,
                            duration_ms=duration_ms,
                        )

                    async with db_factory() as db:
                        s_row = await db.get(PlaybookRunStep, step_row_id)
                        if s_row:
                            s_row.status = final_step_status
                            s_row.telegram_message_id = sent_msg_id
                            s_row.bot_reply_text = reply_text
                            s_row.bot_reply_msg_id = reply_msg_id
                            s_row.extracted_vars_json = (
                                json.dumps(published_vars, ensure_ascii=False)
                                if published_vars
                                else None
                            )
                            s_row.error_message = err_msg
                            s_row.duration_ms = duration_ms
                            s_row.completed_at = self._now_wall()

                        await MessageLogService.update_result(
                            db,
                            log_row_id,
                            LogStatus.SUCCESS if is_success else LogStatus.FAILED,
                            error_message=err_msg,
                            execution_time_ms=duration_ms,
                            telegram_message_id=sent_msg_id,
                            bot_reply_text=reply_text,
                            bot_reply_msg_id=reply_msg_id,
                            extracted_vars=published_vars or None,
                        )

                        if published_vars:
                            await db.execute(
                                update(PlaybookRun)
                                .where(
                                    PlaybookRun.id == run_id,
                                    PlaybookRun.execution_token == execution_token,
                                    PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
                                )
                                .values(
                                    context_vars_json=json.dumps(context_vars, ensure_ascii=False),
                                    heartbeat_at=self._now_wall(),
                                )
                            )
                        await db.commit()

                    if (
                        abort_kind_holder["kind"] == "cancelled"
                        or cancel_event.is_set()
                        or self._stop_event.is_set()
                    ):
                        return {
                            "status": "cancelled",
                            "error": abort_kind_holder["error"] or "运行已取消",
                        }
                    if (
                        abort_kind_holder["kind"] == "lock_lost"
                        or redis_lock_lost.is_set()
                        or abort_event.is_set()
                    ):
                        abort_event.set()
                        return {
                            "status": "lock_lost",
                            "error": abort_kind_holder["error"] or err_msg or "执行期间锁已丢失",
                        }
                    if abort_kind_holder["kind"] == "deadline_exceeded" or member_deadline_stop:
                        deadline_breached = True
                        deadline_error = deadline_error or abort_kind_holder["error"] or err_msg
                        member_deadline_stop = True
                        break

                    if pending_retry_wait_secs is None:
                        if is_success:
                            succeeded_account_ids.append(account_id)
                        else:
                            last_error = err_msg or f"步骤 {step_id} 执行失败"
                        member_finished = True

                # ==================== C. Redis 锁外跨分钟安全等待（零 DB Session + 心跳保活 DB 独占锁 + P1 持续观察） ====================
                if member_deadline_stop:
                    break
                if member_finished:
                    break
                if pending_retry_wait_secs is not None:
                    assert retry_account_snapshot is not None
                    wr_poll_s = float(wait_reply.get("poll_interval_seconds") or 1.0) if wait_reply else 1.0
                    watch_poll_interval = min(max(wr_poll_s, 2.0), 5.0)
                    # 允许测试在短轮询下不拖慢（若 wait_secs 本身很小，则按较小值夹紧）
                    watch_poll_interval = min(watch_poll_interval, max(pending_retry_wait_secs, 0.05))
                    async with self._linked_stop_event(
                        cancel_event, abort_event, self._stop_event
                    ) as wait_stop:
                        retry_watch = await message_engine.watch_human_verify(
                            retry_account_snapshot,
                            group,
                            bot_identifier=bot_identifier,
                            human_verify_keywords=merged_hv,
                            duration_seconds=pending_retry_wait_secs,
                            poll_interval_seconds=watch_poll_interval,
                            after_message_id=run_state.get("p1_cursor_msg_id"),
                            recheck_message_ids=set(retry_recheck_ids),
                            own_sent_msg_ids=set(run_state.get("own_sent_msg_ids") or set()),
                            own_sent_msg_accounts=dict(
                                run_state.get("own_sent_msg_accounts") or {}
                            ),
                            own_account_names=dict(run_state.get("own_account_names") or {}),
                            stop_event=wait_stop,
                            absolute_deadline=effective_deadline,
                            clock=self._now_mono,
                        )
                    if retry_watch.status == "human_verify":
                        hv_acc_id = retry_watch.human_verify_account_id or account_id
                        return await _commit_human_verify_pause(
                            trigger_account_id=hv_acc_id,
                            sender_account_id=account_id,
                            hv_err_msg=retry_watch.error or "占用等待期间命中反挂机验证关键词",
                            reply_text=retry_watch.bot_reply_text,
                            reply_msg_id=retry_watch.bot_reply_msg_id,
                            duration_ms=retry_watch.execution_time_ms or 0.0,
                        )
                    if (
                        retry_watch.status == "aborted"
                        or cancel_event.is_set()
                        or self._stop_event.is_set()
                        or abort_event.is_set()
                    ):
                        if cancel_event.is_set() or self._stop_event.is_set():
                            return {"status": "cancelled", "error": "占用重试等待被取消"}
                        abort_event.set()
                        return {"status": "lock_lost", "error": "占用重试等待期间互斥锁或租约已失效"}
                    if (
                        isinstance(retry_watch.max_seen_msg_id, int)
                        and retry_watch.max_seen_msg_id > 0
                    ):
                        run_state["p1_cursor_msg_id"] = max(
                            int(run_state.get("p1_cursor_msg_id") or 0),
                            retry_watch.max_seen_msg_id,
                        )
                    retry_attempts_used += 1
                    continue

            if member_deadline_stop:
                break

        if deadline_breached and on_deadline_exceeded == "fail":
            return {
                "status": "failed",
                "error": deadline_error or f"步骤 {step_id} 超过批次截止时间窗",
            }

        success_count = len(succeeded_account_ids)
        if success_count >= required_success:
            # CR-04：仅确认步骤成功后才更新动态参与名单与 count
            save_to = step.get("save_success_accounts_to")
            append_to = step.get("append_success_accounts_to")
            ctx_dirty = False
            if isinstance(save_to, str) and save_to.strip():
                g_key = save_to.strip()
                run_state["account_groups"][g_key] = list(succeeded_account_ids)
                context_vars[f"{g_key}_count"] = len(succeeded_account_ids)
                ctx_dirty = True
            if isinstance(append_to, str) and append_to.strip():
                g_key = append_to.strip()
                existing_grp = list(run_state["account_groups"].get(g_key) or [])
                seen_grp = set(existing_grp)
                for aid in succeeded_account_ids:
                    if aid not in seen_grp:
                        seen_grp.add(aid)
                        existing_grp.append(aid)
                run_state["account_groups"][g_key] = existing_grp
                context_vars[f"{g_key}_count"] = len(existing_grp)
                ctx_dirty = True
            if ctx_dirty:
                await self._sync_context_vars(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    context_vars=context_vars,
                )

            # CR-05：若步骤配置了起算时间窗且条件满足（例如合并回复开匣），按回复时间锚定时间窗
            if start_win_name and start_win_secs is not None:
                if start_win_when is None or _evaluate_condition(
                    start_win_when,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
                ):
                    self._start_window(
                        run_state,
                        str(start_win_name).strip(),
                        float(start_win_secs),
                        msg_date=matched_window_date or latest_success_reply_date,
                    )

            return {"status": "completed", "error": None}
        return {
            "status": "failed",
            "error": (
                f"步骤 {step_id} 成功人数不足（{success_count}/{required_success}）："
                f"{last_error or deadline_error or '未知错误'}"
            ),
        }

    async def _execute_wait_step(
        self,
        *,
        step: dict[str, Any],
        step_index: int,
        step_path: str,
        phase: str,
        run_id: int,
        execution_token: str,
        group: Group,
        resolved_roles: dict[str, list[int]],
        all_account_ids: list[int],
        context_vars: dict[str, Any],
        playbook_vars: dict[str, Any],
        run_state: dict[str, Any],
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
    ) -> dict[str, Any]:
        step_id = str(step_path or step.get("id") or f"wait_{step_index}")
        db_step_id = _format_step_id(step_id)
        mode = step.get("mode", "fixed")
        duration = float(step.get("duration_seconds") or 0.0)
        poll_interval = float(step.get("poll_interval_seconds") or 15.0)
        observer_role = step.get("observer_role")
        db_role_name = _format_role_name(observer_role)
        raw_keywords = list(step.get("keywords") or [])
        cursor_mode = str(step.get("cursor_mode") or "latest")
        ignore_replies_to_others = bool(step.get("ignore_replies_to_others", False))
        early_exit_require_ownership = bool(step.get("early_exit_require_ownership", False))
        on_timeout = str(step.get("on_timeout") or "continue")
        start_ts = time.time()

        observer_account_id: Optional[int] = None
        if mode == "bot_keyword_or_timeout":
            ids = list(resolved_roles.get(observer_role) or [])
            if not ids:
                return {"status": "failed", "error": f"等待步骤 {step_id}: 观察角色 '{observer_role}' 无账号"}
            observer_account_id = ids[0]

        waiting_ok = await self._conditional_update_run(
            db_factory,
            run_id=run_id,
            execution_token=execution_token,
            values={
                "status": PlaybookRunStatus.WAITING if phase == "main" else PlaybookRunStatus.CLEANING,
                "heartbeat_at": self._now_wall(),
            },
        )
        if not waiting_ok:
            return {"status": "cancelled", "error": "剧本运行已停止"}

        async with db_factory() as db:
            step_row = PlaybookRunStep(
                run_id=run_id,
                step_index=step_index,
                step_id=db_step_id,
                step_type="wait",
                phase=phase,
                role_name=db_role_name,
                account_id=observer_account_id,
                status=PlaybookStepStatus.RUNNING,
                started_at=self._now_wall(),
            )
            db.add(step_row)
            await db.commit()
            step_row_id = step_row.id

        async def _finish_wait_step(
            status_val: str,
            err: Optional[str] = None,
            reply: Optional[str] = None,
            reply_id: Optional[int] = None,
            ext_vars: Optional[dict[str, Any]] = None,
        ):
            async with db_factory() as db:
                row = await db.get(PlaybookRunStep, step_row_id)
                if row:
                    row.status = status_val
                    if err is not None:
                        row.error_message = err
                    if reply is not None:
                        row.bot_reply_text = reply
                    if reply_id is not None:
                        row.bot_reply_msg_id = reply_id
                    if ext_vars:
                        row.extracted_vars_json = json.dumps(ext_vars, ensure_ascii=False)
                    row.duration_ms = (time.time() - start_ts) * 1000
                    row.completed_at = self._now_wall()
                await db.commit()

        if mode == "fixed":
            ok_sleep = await self._interruptible_sleep(
                duration, cancel_event, abort_event, self._stop_event
            )
            if not ok_sleep:
                await _finish_wait_step(PlaybookStepStatus.FAILED, "固定等待被中止")
                return {
                    "status": "cancelled" if cancel_event.is_set() else "lock_lost",
                    "error": "固定等待被中止",
                }
            await _finish_wait_step(PlaybookStepStatus.SUCCESS)
            return {"status": "completed", "error": None}

        # bot_keyword_or_timeout 模式：CR-C02 复用带自动续租的 Redis 发信锁，CR-C04 任何失败均收口步骤
        assert observer_account_id is not None
        async with task_executor.account_send_lock(observer_account_id, timeout_seconds=5.0) as (
            redis_lock_token,
            redis_lock_lost,
        ):
            if not redis_lock_token:
                err_txt = f"等待步骤 {step_id}: 观察账号获取发送锁超时"
                await _finish_wait_step(PlaybookStepStatus.FAILED, err_txt)
                return {"status": "failed", "error": err_txt}

            ok, account, reason_kind, check_err = await self._preflight_verify_before_send(
                db_factory,
                run_id=run_id,
                execution_token=execution_token,
                account_id=observer_account_id,
                all_account_ids=all_account_ids,
                exclusive_lock=exclusive_lock,
                lock_token=lock_token,
            )
            if not ok or account is None:
                # CR-C04：预检失败必须先收口 RUNNING 步骤再返回
                await _finish_wait_step(PlaybookStepStatus.FAILED, check_err)
                if reason_kind == "lock_lost":
                    abort_event.set()
                    return {"status": "lock_lost", "error": check_err}
                if reason_kind == "cancelled":
                    return {"status": "cancelled", "error": check_err}
                return {"status": "failed", "error": check_err}

            # 渲染归属词 / 当前轮内容匹配词 / 关键词模板
            try:
                rendered_ownership: Optional[str] = None
                raw_ownership = step.get("ownership_match")
                if isinstance(raw_ownership, str) and raw_ownership.strip():
                    rendered_ownership = render_template(
                        raw_ownership,
                        ctx=context_vars,
                        account=account,
                        vars_map=playbook_vars,
                        normalize_dot_prefix=False,
                    )
                    if not rendered_ownership.strip():
                        rendered_ownership = None

                rendered_match_contains: Optional[str] = None
                raw_mc = step.get("match_contains")
                if isinstance(raw_mc, str) and raw_mc.strip():
                    rendered_match_contains = render_template(
                        raw_mc,
                        ctx=context_vars,
                        account=account,
                        vars_map=playbook_vars,
                        normalize_dot_prefix=False,
                    )

                rendered_keywords: list[str] = []
                for kw in raw_keywords:
                    kw_s = str(kw)
                    if "{{" in kw_s:
                        kw_s = render_template(
                            kw_s,
                            ctx=context_vars,
                            account=account,
                            vars_map=playbook_vars,
                            normalize_dot_prefix=False,
                        )
                    if kw_s.strip():
                        rendered_keywords.append(kw_s)
            except TemplateRenderError as exc:
                err_txt = f"等待步骤 {step_id} 模板渲染失败: {exc}"
                await _finish_wait_step(PlaybookStepStatus.FAILED, err_txt)
                return {"status": "failed", "error": err_txt}

            # CR-06 / CR-PLAN-02：cursor_mode="latest" 强制传 None 保旧语义；"continue" 仅回退 business_sent_msg_ids（严禁回退前置唤醒/占用重试 ID）
            if cursor_mode == "continue":
                effective_after_id = run_state.get("cursor_msg_id")
                if effective_after_id is None and run_state.get("business_sent_msg_ids"):
                    effective_after_id = min(run_state["business_sent_msg_ids"])
            else:
                effective_after_id = None

            try:
                async with self._linked_stop_event(
                    cancel_event, abort_event, redis_lock_lost, self._stop_event
                ) as linked_stop:
                    wait_res = await message_engine.wait_for_bot_message(
                        account,
                        group,
                        bot_identifier=bot_identifier,
                        keywords=rendered_keywords,
                        human_verify_keywords=hv_keywords,
                        duration_seconds=duration,
                        poll_interval_seconds=poll_interval,
                        stop_event=linked_stop,
                        after_message_id=effective_after_id,
                        exclude_message_ids=set(run_state.get("consumed_bot_msg_ids") or set()),
                        own_sent_msg_ids=set(run_state.get("own_sent_msg_ids") or set()),
                        own_sent_msg_accounts=dict(run_state.get("own_sent_msg_accounts") or {}),
                        own_account_names=dict(run_state.get("own_account_names") or {}),
                        ignore_replies_to_others=ignore_replies_to_others,
                        ownership_match=rendered_ownership,
                        early_exit_require_ownership=early_exit_require_ownership,
                        match_contains=rendered_match_contains,
                        extract_vars=step.get("extract_vars") or None,
                        required_vars=step.get("required_vars") or None,
                        failure_keywords=step.get("failure_keywords") or None,
                        early_exit_keywords=step.get("early_exit_keywords") or None,
                        early_exit_exclude_keywords=step.get("early_exit_exclude_keywords") or None,
                        on_timeout=on_timeout,
                    )
            except asyncio.CancelledError:
                await _finish_wait_step(PlaybookStepStatus.FAILED, "等待观察被取消")
                raise
            except Exception as exc:
                err_txt = f"观察轮询异常: {exc}"
                await _finish_wait_step(PlaybookStepStatus.FAILED, err_txt)
                return {"status": "failed", "error": err_txt}

            is_human_verify = wait_res.status == "human_verify"
            published_vars: dict[str, Any] = {}

            # CR-06：仅实际命中有效消息（success / early_exit）后推进游标，超时不推进
            if wait_res.status in ("success", "early_exit"):
                if isinstance(wait_res.bot_reply_msg_id, int) and wait_res.bot_reply_msg_id > 0:
                    run_state["consumed_bot_msg_ids"].add(wait_res.bot_reply_msg_id)
                    run_state["cursor_msg_id"] = max(
                        int(run_state.get("cursor_msg_id") or 0),
                        wait_res.bot_reply_msg_id,
                    )
                if wait_res.status == "success":
                    if wait_res.extracted_vars:
                        context_vars.update(wait_res.extracted_vars)
                        published_vars = dict(wait_res.extracted_vars)
                    sw_name = step.get("start_window_name")
                    sw_secs = step.get("start_window_seconds")
                    if sw_name and sw_secs is not None:
                        self._start_window(
                            run_state,
                            str(sw_name).strip(),
                            float(sw_secs),
                            msg_date=getattr(wait_res, "bot_reply_date", None),
                        )
                elif wait_res.status == "early_exit":
                    early_var = str(step.get("early_exit_var") or "ended_early_reason").strip()
                    early_val = (
                        wait_res.bot_reply_text
                        or ",".join(wait_res.matched_keywords or ["early_exit"])
                    )
                    context_vars[early_var] = early_val
                    published_vars = {early_var: early_val}

            paused_task_ids: list[int] = []
            if is_human_verify:
                # CR-CODE-02：精确停用实际触发反挂机的己方账号（而非一律停观察者账号）
                hv_account_id = getattr(wait_res, "human_verify_account_id", None) or account.id
                hv_err_msg = wait_res.error or "剧本等待观察期间命中反挂机验证关键词"
                if hv_account_id != account.id:
                    hv_err_msg = f"{hv_err_msg}（已停用触发账号 ID={hv_account_id}）"
                async with db_factory() as peek_db:
                    pb_set_ids = list(
                        (
                            await peek_db.execute(
                                select(TaskSetAccount.task_set_id).where(
                                    TaskSetAccount.account_id == hv_account_id
                                )
                            )
                        ).scalars().all()
                    )
                    pb_single_ids = list(
                        (
                            await peek_db.execute(
                                select(Task.id).where(
                                    Task.account_id == hv_account_id,
                                    Task.account_selector_json.is_(None),
                                )
                            )
                        ).scalars().all()
                    )
                async with three_level_serial_guard(
                    account_ids=[hv_account_id],
                    task_set_ids=pb_set_ids,
                    task_ids=pb_single_ids,
                ):
                    async with db_factory() as db:
                        row = await db.get(PlaybookRunStep, step_row_id)
                        if row:
                            row.status = PlaybookStepStatus.HUMAN_PAUSED
                            row.account_id = hv_account_id
                            row.error_message = hv_err_msg
                            row.bot_reply_text = wait_res.bot_reply_text
                            row.bot_reply_msg_id = wait_res.bot_reply_msg_id
                            row.duration_ms = wait_res.execution_time_ms or (time.time() - start_ts) * 1000
                            row.completed_at = self._now_wall()
                        paused_task_ids = await AccountService.deactivate_for_human_verify(
                            db,
                            hv_account_id,
                            reason=hv_err_msg,
                            _locks_already_held=True,
                        )
                        await db.execute(
                            update(PlaybookRun)
                            .where(
                                PlaybookRun.id == run_id,
                                PlaybookRun.execution_token == execution_token,
                            )
                            .values(
                                status=PlaybookRunStatus.HUMAN_PAUSED,
                                completed_at=self._now_wall(),
                                error_message=hv_err_msg[:4000],
                            )
                        )
                        await db.commit()
            else:
                async with db_factory() as db:
                    row = await db.get(PlaybookRunStep, step_row_id)
                    if row:
                        if wait_res.status in ("success", "early_exit"):
                            row.status = PlaybookStepStatus.SUCCESS
                        elif wait_res.status == "failure":
                            row.status = PlaybookStepStatus.FAILED
                            row.error_message = wait_res.error
                        elif cancel_event.is_set() or abort_event.is_set() or redis_lock_lost.is_set():
                            row.status = PlaybookStepStatus.FAILED
                            row.error_message = "等待被中止或锁已丢失"
                        else:
                            row.status = PlaybookStepStatus.TIMEOUT
                            if wait_res.error:
                                row.error_message = wait_res.error
                        row.bot_reply_text = wait_res.bot_reply_text
                        row.bot_reply_msg_id = wait_res.bot_reply_msg_id
                        if published_vars:
                            row.extracted_vars_json = json.dumps(published_vars, ensure_ascii=False)
                        row.duration_ms = wait_res.execution_time_ms or (time.time() - start_ts) * 1000
                        row.completed_at = self._now_wall()

                    if published_vars:
                        await db.execute(
                            update(PlaybookRun)
                            .where(
                                PlaybookRun.id == run_id,
                                PlaybookRun.execution_token == execution_token,
                                PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
                            )
                            .values(
                                context_vars_json=json.dumps(context_vars, ensure_ascii=False),
                                heartbeat_at=self._now_wall(),
                            )
                        )
                    await db.commit()

            if paused_task_ids:
                from app.workers.scheduler import reconcile_task_jobs

                await reconcile_task_jobs(paused_task_ids, db_factory=db_factory)

            if is_human_verify:
                return {
                    "status": "human_paused",
                    "error": wait_res.error or "等待观察期间命中反挂机验证关键词",
                }
            if cancel_event.is_set() or self._stop_event.is_set():
                return {"status": "cancelled", "error": "等待步骤被取消"}
            if abort_event.is_set() or redis_lock_lost.is_set():
                abort_event.set()
                return {"status": "lock_lost", "error": "等待期间互斥锁或发送锁已失效"}
            if wait_res.status == "failure":
                return {"status": "failed", "error": wait_res.error or "观察步骤通信失败"}
            if wait_res.status == "timeout" and (on_timeout == "fail" or not wait_res.success):
                return {"status": "failed", "error": wait_res.error or f"等待步骤 {step_id} 超时"}
            return {"status": "completed", "error": None}

    async def _execute_map_var_step(
        self,
        *,
        step: dict[str, Any],
        step_index: int,
        step_path: str,
        phase: str,
        run_id: int,
        execution_token: str,
        context_vars: dict[str, Any],
        playbook_vars: dict[str, Any],
        db_factory,
    ) -> dict[str, Any]:
        """纯本地预设动作/常量映射（输出严格仅允许 {{vars.*}}，绝不执行 Bot 原文）。"""
        step_id = str(step_path or step.get("id") or f"map_{step_index}")
        db_step_id = _format_step_id(step_id)
        start_ts = time.time()
        source_var = str(step.get("source_var") or "").strip()
        target_var = str(step.get("target_var") or "").strip()
        rules = list(step.get("rules") or [])
        default_value = step.get("default_value")
        on_unmatched = str(step.get("on_unmatched") or "use_default")

        found, raw_val = _resolve_var_ref(
            source_var, context_vars=context_vars, playbook_vars=playbook_vars
        )
        src_text = "" if (not found or raw_val is None) else str(raw_val)

        matched_raw_output: Optional[str] = None
        for rule in rules:
            m_type = str(rule.get("match_type") or "contains")
            patterns = list(rule.get("patterns") or [])
            hit = False
            for pat in patterns:
                pat_s = str(pat)
                if m_type == "equals":
                    hit = src_text == pat_s
                elif m_type == "regex":
                    try:
                        hit = re.search(pat_s, src_text) is not None
                    except re.error:
                        hit = False
                else:
                    hit = pat_s in src_text
                if hit:
                    break
            if hit:
                matched_raw_output = str(rule.get("value") or "")
                break

        used_default = False
        if matched_raw_output is None:
            if on_unmatched == "skip":
                await self._record_skipped_step(
                    db_factory,
                    run_id=run_id,
                    step_index=step_index,
                    step_id=step_id,
                    step_type="map_var",
                    phase=phase,
                    reason=f"源值 '{src_text[:100]}' 未命中规则，已跳过",
                )
                return {"status": "completed", "error": None}
            if on_unmatched == "fail" or default_value is None:
                err_txt = f"步骤 {step_id}: 源变量 {source_var} 值 '{src_text[:100]}' 未命中任何映射规则"
                now = self._now_wall()
                async with db_factory() as db:
                    db.add(
                        PlaybookRunStep(
                            run_id=run_id,
                            step_index=step_index,
                            step_id=db_step_id,
                            step_type="map_var",
                            phase=phase,
                            bot_reply_text=src_text[:2000] if src_text else None,
                            status=PlaybookStepStatus.FAILED,
                            error_message=err_txt,
                            duration_ms=(time.time() - start_ts) * 1000,
                            started_at=now,
                            completed_at=now,
                        )
                    )
                    await db.commit()
                return {"status": "failed", "error": err_txt}
            matched_raw_output = str(default_value)
            used_default = True

        # 严格仅传 vars_map（ctx={}, account=None），物理杜绝执行 Bot 原文
        try:
            mapped_value = render_template(
                matched_raw_output,
                ctx={},
                account=None,
                vars_map=playbook_vars,
                normalize_dot_prefix=False,
            )
        except TemplateRenderError as exc:
            err_txt = f"步骤 {step_id} 映射输出渲染失败: {exc}"
            now = self._now_wall()
            async with db_factory() as db:
                db.add(
                    PlaybookRunStep(
                        run_id=run_id,
                        step_index=step_index,
                        step_id=db_step_id,
                        step_type="map_var",
                        phase=phase,
                        status=PlaybookStepStatus.FAILED,
                        error_message=err_txt,
                        duration_ms=(time.time() - start_ts) * 1000,
                        started_at=now,
                        completed_at=now,
                    )
                )
                await db.commit()
            return {"status": "failed", "error": err_txt}

        context_vars[target_var] = mapped_value
        extracted_map = {target_var: mapped_value}
        now = self._now_wall()
        async with db_factory() as db:
            db.add(
                PlaybookRunStep(
                    run_id=run_id,
                    step_index=step_index,
                    step_id=db_step_id,
                    step_type="map_var",
                    phase=phase,
                    rendered_command=(
                        f"default:{mapped_value}" if used_default else mapped_value
                    ),
                    bot_reply_text=src_text[:2000] if src_text else None,
                    extracted_vars_json=json.dumps(extracted_map, ensure_ascii=False),
                    status=PlaybookStepStatus.SUCCESS,
                    duration_ms=(time.time() - start_ts) * 1000,
                    started_at=now,
                    completed_at=now,
                )
            )
            await db.execute(
                update(PlaybookRun)
                .where(
                    PlaybookRun.id == run_id,
                    PlaybookRun.execution_token == execution_token,
                    PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
                )
                .values(
                    context_vars_json=json.dumps(context_vars, ensure_ascii=False),
                    heartbeat_at=now,
                )
            )
            await db.commit()
        return {"status": "completed", "error": None}

    async def _execute_loop_step(
        self,
        *,
        step: dict[str, Any],
        step_index: int,
        step_path: str,
        phase: str,
        run_id: int,
        owner_user_id: int,
        execution_token: str,
        group: Group,
        resolved_roles: dict[str, list[int]],
        all_account_ids: list[int],
        context_vars: dict[str, Any],
        playbook_vars: dict[str, Any],
        run_state: dict[str, Any],
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        normalize_dot_prefix: bool,
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
    ) -> dict[str, Any]:
        iterations = _resolve_loop_iterations_runtime(step, playbook_vars)
        start_index = int(step.get("start_index", 1))
        index_var = str(step.get("index_var") or "loop_index")
        reset_vars = list(step.get("reset_vars") or [])
        reset_windows = list(step.get("reset_windows") or [])
        break_when = step.get("break_when")
        sub_steps = list(step.get("steps") or [])

        for offset in range(iterations):
            if cancel_event.is_set() or self._stop_event.is_set():
                return {"status": "cancelled", "error": "运行已取消"}
            if abort_event.is_set():
                return {"status": "lock_lost", "error": "互斥锁或租约已失效"}

            iter_val = start_index + offset
            iter_prefix = f"{step_path}[{iter_val}]"

            # 轮首检查提前结束条件
            if break_when is not None and _evaluate_condition(
                break_when, context_vars=context_vars, playbook_vars=playbook_vars
            ):
                await self._record_skipped_step(
                    db_factory,
                    run_id=run_id,
                    step_index=step_index,
                    step_id=f"{iter_prefix}/__break__",
                    step_type="loop",
                    phase=phase,
                    reason="满足提前结束条件，跳出循环",
                )
                return {"status": "completed", "error": None}

            # 清理上轮脏变量与上轮截止窗，写入本轮循环索引
            for rv in reset_vars:
                context_vars.pop(str(rv), None)
            for rw in reset_windows:
                (run_state.get("window_deadlines") or {}).pop(str(rw), None)
            context_vars[index_var] = iter_val
            await self._sync_context_vars(
                db_factory,
                run_id=run_id,
                execution_token=execution_token,
                context_vars=context_vars,
            )

            sub_res = await self._run_step_list(
                steps=sub_steps,
                phase=phase,
                run_id=run_id,
                owner_user_id=owner_user_id,
                execution_token=execution_token,
                group=group,
                resolved_roles=resolved_roles,
                all_account_ids=all_account_ids,
                context_vars=context_vars,
                playbook_vars=playbook_vars,
                run_state=run_state,
                bot_identifier=bot_identifier,
                hv_keywords=hv_keywords,
                normalize_dot_prefix=normalize_dot_prefix,
                exclusive_lock=exclusive_lock,
                lock_token=lock_token,
                cancel_event=cancel_event,
                abort_event=abort_event,
                db_factory=db_factory,
                path_prefix=iter_prefix,
                loop_break_when=break_when,
            )

            if sub_res["status"] in ("human_paused", "cancelled", "lock_lost", "failed"):
                return sub_res

            # 若轮内子步骤触发 break_when（被提前截断或本轮结束已满足 break_when），产出明确 __break__ 轨迹并跳出
            if sub_res.get("broke_early") or (
                break_when is not None
                and _evaluate_condition(
                    break_when, context_vars=context_vars, playbook_vars=playbook_vars
                )
            ):
                await self._record_skipped_step(
                    db_factory,
                    run_id=run_id,
                    step_index=step_index,
                    step_id=f"{iter_prefix}/__break__",
                    step_type="loop",
                    phase=phase,
                    reason="满足提前结束条件，跳出循环",
                )
                return {"status": "completed", "error": None}

        return {"status": "completed", "error": None}


playbook_executor = PlaybookExecutor()
