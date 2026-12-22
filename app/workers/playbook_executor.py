import asyncio
from contextlib import asynccontextmanager
import json
import random
import secrets
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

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
from app.models.task_set_account import TaskSetAccount
from app.services.account_lock_service import AccountLockService, three_level_serial_guard
from app.services.account_selector_service import AccountSelectorService
from app.services.account_service import AccountService
from app.services.maintenance_state import AdmissionHandle, MaintenanceBlockedError, maintenance_gate
from app.services.message_engine import InteractiveResult, message_engine
from app.services.message_log_service import MessageLogService
from app.services.task_queue_service import TaskQueueService
from app.services.template_renderer import (
    TemplateRenderError,
    parse_json_dict,
    parse_json_list,
    render_template,
)
from app.workers.rate_limiter import rate_limiter
from app.workers.task_executor import task_executor

settings = get_settings()

DEFAULT_HUMAN_VERIFY_KEYWORDS = ["自证", "验证码", "举报机器人"]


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
        from app.db.session import async_session_factory

        try:
            await self.recover_stale_runs_and_locks(async_session_factory)
        except Exception as exc:
            logger.exception(f"Initial playbook recovery error: {exc}")

        while not self._stopping:
            try:
                await self._interruptible_sleep(
                    max(settings.PLAYBOOK_POLL_INTERVAL_SECONDS * 5, 5.0),
                    self._stop_event,
                )
                if self._stopping:
                    break
                await self.recover_stale_runs_and_locks(async_session_factory)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"Playbook maintenance loop error: {exc}")

    @staticmethod
    async def recover_stale_runs_and_locks(
        db_factory,
        *,
        lease_seconds: Optional[int] = None,
    ) -> dict[str, int]:
        """回收心跳超时的僵死 PlaybookRun 为 failed，同步收口在途 RUNNING 步骤（CR-C04），并清理关联及过期孤儿锁。"""
        lease = (
            lease_seconds
            if lease_seconds is not None
            else settings.PLAYBOOK_RUNNING_LEASE_SECONDS
        )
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
    ) -> Optional[PlaybookRun]:
        """
        创建 PlaybookRun 快照并异步执行；测试可设 wait_completion=True 同步等待结束。
        CR-11：原子准入登记在首行 DB 查询前执行；剧本不存在或移交前任何异常均立即释放计数句柄。
        """
        admit_handle = await maintenance_gate.try_admit("playbook")
        if admit_handle is None:
            raise MaintenanceBlockedError("系统正在维护排空或更新中，暂不接受新的剧本运行")

        handed_off = False
        try:
            now = datetime.now(timezone.utc)
            execution_token = secrets.token_urlsafe(32)

            async with db_factory() as db:
                res = await db.execute(
                    select(Playbook).where(
                        Playbook.id == playbook_id,
                        Playbook.owner_user_id == owner_user_id,
                    )
                )
                pb = res.scalar_one_or_none()
                if not pb:
                    return None

                snapshot = self._build_snapshot(pb, override_vars=override_vars)
                run = PlaybookRun(
                    playbook_id=pb.id,
                    owner_user_id=owner_user_id,
                    snapshot_json=json.dumps(snapshot, ensure_ascii=False),
                    resolved_roles_json="{}",
                    context_vars_json=json.dumps(snapshot["vars"], ensure_ascii=False),
                    current_step_index=0,
                    status=PlaybookRunStatus.PENDING,
                    execution_token=execution_token,
                    heartbeat_at=now,
                    started_at=now,
                )
                pb.last_run_at = now
                db.add(run)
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
    ) -> None:
        interval = max(float(settings.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS), 1.0)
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
                        await AccountLockService.renew_locks_by_token(
                            db, lock_token, lock_ttl
                        )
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
                for role_name, role_def in roles_cfg.items():
                    selector = role_def.get("selector") or {}
                    min_count = int(role_def.get("min_count", 1) or 1)
                    accounts = await AccountSelectorService.resolve(
                        db,
                        owner_user_id,
                        selector,
                        exclude_account_ids=selected_ids,
                        enforce_active=True,
                        require_logged_in=True,
                    )
                    if len(accounts) < min_count:
                        role_error = (
                            f"角色 '{role_name}' 可用在线账号不足：需要 {min_count} 个，实际仅 {len(accounts)} 个"
                        )
                        break
                    role_ids = [acc.id for acc in accounts]
                    resolved_roles[role_name] = role_ids
                    selected_ids.update(role_ids)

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

                if cancel_conflict_queued:
                    async with db_factory() as db:
                        await TaskQueueService.cancel_pending_conflict_for_accounts(
                            db, all_account_ids
                        )

                drained, drain_err = await AccountLockService.wait_accounts_drained(
                    db_factory,
                    all_account_ids,
                    lock_token,
                    timeout_seconds=settings.PLAYBOOK_DRAIN_TIMEOUT_SECONDS,
                    poll_interval=0.1,
                    check_cancelled=lambda: cancel_event.is_set() or self._stop_event.is_set(),
                )
                if not drained:
                    final_status = (
                        PlaybookRunStatus.CANCELLED
                        if cancel_event.is_set()
                        else PlaybookRunStatus.FAILED
                    )
                    await self._conditional_update_run(
                        db_factory,
                        run_id=run_id,
                        execution_token=execution_token,
                        values={
                            "status": final_status,
                            "completed_at": datetime.now(timezone.utc),
                            "error_message": drain_err,
                        },
                    )
                    return

            # 3. 启动后台心跳协程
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

            # 4. 执行主步骤流
            main_steps: list[dict[str, Any]] = list(snapshot.get("steps") or [])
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
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        normalize_dot_prefix: bool,
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
    ) -> dict[str, Any]:
        for step_index, step in enumerate(steps):
            if cancel_event.is_set() or self._stop_event.is_set():
                return {"status": "cancelled", "error": "运行已取消"}
            if abort_event.is_set():
                return {"status": "lock_lost", "error": "运行租约或互斥锁已失效，中止执行"}

            if phase == "main":
                ok_step_idx = await self._conditional_update_run(
                    db_factory,
                    run_id=run_id,
                    execution_token=execution_token,
                    values={
                        "current_step_index": step_index,
                        "heartbeat_at": datetime.now(timezone.utc),
                    },
                )
                if not ok_step_idx:
                    return {"status": "cancelled", "error": "剧本运行已停止"}

            step_type = step.get("type")
            if step_type == "send_command":
                res = await self._execute_send_command_step(
                    step=step,
                    step_index=step_index,
                    phase=phase,
                    run_id=run_id,
                    owner_user_id=owner_user_id,
                    execution_token=execution_token,
                    group=group,
                    resolved_roles=resolved_roles,
                    all_account_ids=all_account_ids,
                    context_vars=context_vars,
                    playbook_vars=playbook_vars,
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
                    phase=phase,
                    run_id=run_id,
                    execution_token=execution_token,
                    group=group,
                    resolved_roles=resolved_roles,
                    all_account_ids=all_account_ids,
                    bot_identifier=bot_identifier,
                    hv_keywords=hv_keywords,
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

        return {"status": "completed", "error": None}

    async def _execute_send_command_step(
        self,
        *,
        step: dict[str, Any],
        step_index: int,
        phase: str,
        run_id: int,
        owner_user_id: int,
        execution_token: str,
        group: Group,
        resolved_roles: dict[str, list[int]],
        all_account_ids: list[int],
        context_vars: dict[str, Any],
        playbook_vars: dict[str, Any],
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        normalize_dot_prefix: bool,
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
    ) -> dict[str, Any]:
        step_id = str(step.get("id") or f"step_{step_index}")
        role_name = step.get("target_role")
        account_ids = list(resolved_roles.get(role_name) or [])
        if not account_ids:
            return {"status": "failed", "error": f"步骤 {step_id}: 角色 '{role_name}' 无可用账号"}

        execution_mode = step.get("execution_mode", "single")
        if execution_mode == "single":
            account_ids = account_ids[:1]

        delay_range = step.get("delay_between_members")
        wait_reply = step.get("wait_reply")
        min_success = int(step.get("min_success") or 1)
        success_count = 0
        last_error: Optional[str] = None

        for member_idx, account_id in enumerate(account_ids):
            if cancel_event.is_set() or self._stop_event.is_set():
                return {"status": "cancelled", "error": "运行已取消"}
            if abort_event.is_set():
                return {"status": "lock_lost", "error": "互斥锁或租约已失效"}

            if member_idx > 0 and delay_range and len(delay_range) == 2:
                gap = random.uniform(float(delay_range[0]), float(delay_range[1]))
                if gap > 0:
                    ok_sleep = await self._interruptible_sleep(
                        gap, cancel_event, abort_event, self._stop_event
                    )
                    if not ok_sleep:
                        return {
                            "status": "cancelled" if cancel_event.is_set() else "lock_lost",
                            "error": "成员错峰等待被中止",
                        }

            step_start_ts = time.time()
            # CR-C02：使用带自动续租与失锁通知的共享 Redis 发信锁上下文
            async with task_executor.account_send_lock(account_id, timeout_seconds=5.0) as (
                redis_lock_token,
                redis_lock_lost,
            ):
                if not redis_lock_token:
                    last_error = f"账号 {account_id} 获取发送锁超时"
                    async with db_factory() as db:
                        db.add(
                            PlaybookRunStep(
                                run_id=run_id,
                                step_index=step_index,
                                step_id=step_id,
                                step_type="send_command",
                                phase=phase,
                                role_name=role_name,
                                account_id=account_id,
                                status=PlaybookStepStatus.FAILED,
                                error_message=last_error,
                                duration_ms=(time.time() - step_start_ts) * 1000,
                                started_at=datetime.now(timezone.utc),
                                completed_at=datetime.now(timezone.utc),
                            )
                        )
                        await db.commit()
                    continue

                # 初次预检（含全员独占锁、run 状态、账号 is_active）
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
                    # 账号停用：记录失败步骤并不再发信
                    last_error = check_err
                    async with db_factory() as db:
                        db.add(
                            PlaybookRunStep(
                                run_id=run_id,
                                step_index=step_index,
                                step_id=step_id,
                                step_type="send_command",
                                phase=phase,
                                role_name=role_name,
                                account_id=account_id,
                                status=PlaybookStepStatus.FAILED,
                                error_message=check_err,
                                duration_ms=(time.time() - step_start_ts) * 1000,
                                started_at=datetime.now(timezone.utc),
                                completed_at=datetime.now(timezone.utc),
                            )
                        )
                        await db.commit()
                    continue

                # 渲染命令模板
                try:
                    rendered_cmd = render_template(
                        str(step.get("command") or ""),
                        ctx=context_vars,
                        account=account,
                        vars_map=playbook_vars,
                        normalize_dot_prefix=normalize_dot_prefix,
                    )
                except TemplateRenderError as exc:
                    last_error = str(exc)
                    async with db_factory() as db:
                        db.add(
                            PlaybookRunStep(
                                run_id=run_id,
                                step_index=step_index,
                                step_id=step_id,
                                step_type="send_command",
                                phase=phase,
                                role_name=role_name,
                                account_id=account_id,
                                rendered_command=str(step.get("command") or ""),
                                status=PlaybookStepStatus.FAILED,
                                error_message=last_error,
                                duration_ms=(time.time() - step_start_ts) * 1000,
                                started_at=datetime.now(timezone.utc),
                                completed_at=datetime.now(timezone.utc),
                            )
                        )
                        await db.commit()
                    continue

                # 检查限流（若群/全局限流则短等重试最多 2 次）
                rate_allowed = False
                rate_reason = ""
                waited_rate_limit = False
                for _attempt in range(3):
                    if redis_lock_lost.is_set() or abort_event.is_set():
                        abort_event.set()
                        return {"status": "lock_lost", "error": "限流前发送锁或互斥锁已丢失"}
                    if cancel_event.is_set() or self._stop_event.is_set():
                        return {"status": "cancelled", "error": "运行已取消"}

                    rc = await rate_limiter.check_all(account.id, group.id)
                    if rc["allowed"]:
                        rate_allowed = True
                        break
                    rate_reason = rc["reason"]
                    lvl = rate_limiter.infer_level(rc)
                    if lvl in ("group", "global") and _attempt < 2:
                        waited_rate_limit = True
                        ok_wait = await self._interruptible_sleep(
                            random.uniform(2.0, 5.0),
                            cancel_event,
                            abort_event,
                            redis_lock_lost,
                            self._stop_event,
                        )
                        if not ok_wait:
                            return {
                                "status": "cancelled" if cancel_event.is_set() else "lock_lost",
                                "error": "限流等待被中止",
                            }
                        continue
                    break

                if not rate_allowed:
                    last_error = f"触发限流：{rate_reason}"
                    async with db_factory() as db:
                        db.add(
                            PlaybookRunStep(
                                run_id=run_id,
                                step_index=step_index,
                                step_id=step_id,
                                step_type="send_command",
                                phase=phase,
                                role_name=role_name,
                                account_id=account_id,
                                rendered_command=rendered_cmd,
                                status=PlaybookStepStatus.FAILED,
                                error_message=last_error,
                                duration_ms=(time.time() - step_start_ts) * 1000,
                                started_at=datetime.now(timezone.utc),
                                completed_at=datetime.now(timezone.utc),
                            )
                        )
                        await db.commit()
                    continue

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
                        continue
                    account = account2

                # 短事务创建 RUNNING step 与 PENDING MessageLog
                now = datetime.now(timezone.utc)
                async with db_factory() as db:
                    step_row = PlaybookRunStep(
                        run_id=run_id,
                        step_index=step_index,
                        step_id=step_id,
                        step_type="send_command",
                        phase=phase,
                        role_name=role_name,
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

                # 无 DB 会话：发起 Telethon 发送与（可选）等待 Bot 回复；CR-C01 持续联动全部中断事件并在真正发信前复核全员锁/运行状态
                is_success = False
                is_human_verify = False
                final_step_status = PlaybookStepStatus.FAILED
                err_msg: Optional[str] = None
                sent_msg_id: Optional[int] = None
                reply_text: Optional[str] = None
                reply_msg_id: Optional[int] = None
                extracted: dict[str, Any] = {}
                duration_ms = 0.0
                abort_kind_holder: dict[str, Optional[str]] = {"kind": None, "error": None}

                async def _before_actual_send() -> Optional[str]:
                    if cancel_event.is_set() or self._stop_event.is_set():
                        abort_kind_holder["kind"] = "cancelled"
                        abort_kind_holder["error"] = "发送前运行已取消"
                        return abort_kind_holder["error"]
                    if abort_event.is_set() or redis_lock_lost.is_set():
                        abort_event.set()
                        abort_kind_holder["kind"] = "lock_lost"
                        abort_kind_holder["error"] = "发送前独占锁或发送锁已失效"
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
                    return None

                try:
                    async with self._linked_stop_event(
                        cancel_event, abort_event, redis_lock_lost, self._stop_event
                    ) as linked_stop:
                        if wait_reply:
                            merged_hv = list(hv_keywords)
                            for kw in wait_reply.get("human_verify_keywords") or []:
                                if kw not in merged_hv:
                                    merged_hv.append(kw)
                            inter_res = await message_engine.send_and_wait_reply(
                                account,
                                group,
                                rendered_cmd,
                                bot_identifier=bot_identifier,
                                timeout_seconds=float(wait_reply.get("timeout_seconds") or 15.0),
                                poll_interval_seconds=float(wait_reply.get("poll_interval_seconds") or 1.0),
                                extract_vars=wait_reply.get("extract_vars"),
                                required_vars=wait_reply.get("required_vars"),
                                success_keywords=wait_reply.get("success_keywords"),
                                failure_keywords=wait_reply.get("failure_keywords"),
                                human_verify_keywords=merged_hv,
                                match_contains=wait_reply.get("match_contains"),
                                stop_event=linked_stop,
                                before_send_check=_before_actual_send,
                            )
                            step_status_map = {
                                "success": PlaybookStepStatus.SUCCESS,
                                "timeout": PlaybookStepStatus.TIMEOUT,
                                "human_verify": PlaybookStepStatus.HUMAN_PAUSED,
                                "failure": PlaybookStepStatus.FAILED,
                                "extract_failed": PlaybookStepStatus.FAILED,
                                "send_failed": PlaybookStepStatus.FAILED,
                                "aborted": PlaybookStepStatus.FAILED,
                                "no_match": PlaybookStepStatus.FAILED,
                            }
                            final_step_status = step_status_map.get(
                                inter_res.status, PlaybookStepStatus.FAILED
                            )
                            is_success = inter_res.success
                            is_human_verify = inter_res.status == "human_verify"
                            err_msg = inter_res.error
                            sent_msg_id = inter_res.sent_message_id
                            reply_text = inter_res.bot_reply_text
                            reply_msg_id = inter_res.bot_reply_msg_id
                            extracted = dict(inter_res.extracted_vars or {})
                            duration_ms = inter_res.execution_time_ms or (time.time() - step_start_ts) * 1000
                        else:
                            pre_abort = await _before_actual_send()
                            if pre_abort:
                                is_success = False
                                is_human_verify = False
                                final_step_status = PlaybookStepStatus.FAILED
                                err_msg = pre_abort
                                duration_ms = (time.time() - step_start_ts) * 1000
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
                                    PlaybookStepStatus.SUCCESS if send_res.success else PlaybookStepStatus.FAILED
                                )
                                err_msg = send_res.error
                                sent_msg_id = send_res.message_id
                                duration_ms = send_res.execution_time_ms or (time.time() - step_start_ts) * 1000
                except asyncio.CancelledError:
                    # 优雅收口步骤与日志后再向上传播取消
                    async with db_factory() as db:
                        s_row = await db.get(PlaybookRunStep, step_row_id)
                        if s_row:
                            s_row.status = PlaybookStepStatus.FAILED
                            s_row.error_message = "步骤执行被取消"
                            s_row.completed_at = datetime.now(timezone.utc)
                        await MessageLogService.update_result(
                            db, log_row_id, LogStatus.FAILED, error_message="步骤执行被取消"
                        )
                        await db.commit()
                    raise
                except Exception as exc:
                    # CR-C04：任何通信/轮询异常收口为 FAILED，不遗留 RUNNING 步骤与 PENDING 日志
                    is_success = False
                    final_step_status = PlaybookStepStatus.FAILED
                    err_msg = f"步骤执行异常: {exc}"
                    duration_ms = (time.time() - step_start_ts) * 1000

                # CR-C03：仅当步骤确认成功时，才发布提取变量到共享 context_vars
                published_vars: dict[str, Any] = {}
                if is_success and extracted:
                    context_vars.update(extracted)
                    published_vars = dict(extracted)

                # 短事务落盘步骤结果、日志、上下文；命中反挂机词时按三层锁序持锁至 commit() 提交跨绑定风控态
                paused_task_ids: list[int] = []
                if is_human_verify:
                    async with db_factory() as peek_db:
                        pb_set_ids = list(
                            (
                                await peek_db.execute(
                                    select(TaskSetAccount.task_set_id).where(
                                        TaskSetAccount.account_id == account.id
                                    )
                                )
                            ).scalars().all()
                        )
                        pb_single_ids = list(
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
                        task_set_ids=pb_set_ids,
                        task_ids=pb_single_ids,
                    ):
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
                                s_row.completed_at = datetime.now(timezone.utc)

                            await MessageLogService.update_result(
                                db,
                                log_row_id,
                                LogStatus.FAILED,
                                error_message=err_msg,
                                execution_time_ms=duration_ms,
                                telegram_message_id=sent_msg_id,
                                bot_reply_text=reply_text,
                                bot_reply_msg_id=reply_msg_id,
                                extracted_vars=published_vars or None,
                            )
                            paused_task_ids = await AccountService.deactivate_for_human_verify(
                                db,
                                account.id,
                                reason=err_msg or "协同剧本命中反挂机验证关键词",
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
                                    completed_at=datetime.now(timezone.utc),
                                    error_message=(err_msg or "命中反挂机验证关键词，已暂停账号")[:4000],
                                )
                            )
                            await db.commit()
                else:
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
                            s_row.completed_at = datetime.now(timezone.utc)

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
                                    heartbeat_at=datetime.now(timezone.utc),
                                )
                            )
                        await db.commit()

                if paused_task_ids:
                    from app.workers.scheduler import reconcile_task_jobs

                    await reconcile_task_jobs(paused_task_ids, db_factory=db_factory)

                if is_human_verify:
                    return {
                        "status": "human_paused",
                        "error": err_msg or "命中反挂机验证关键词，已停用账号并中止剧本",
                    }
                if abort_kind_holder["kind"] == "cancelled" or cancel_event.is_set() or self._stop_event.is_set():
                    return {"status": "cancelled", "error": abort_kind_holder["error"] or "运行已取消"}
                if abort_kind_holder["kind"] == "lock_lost" or redis_lock_lost.is_set() or abort_event.is_set():
                    abort_event.set()
                    return {"status": "lock_lost", "error": abort_kind_holder["error"] or err_msg or "执行期间锁已丢失"}

                if is_success:
                    success_count += 1
                else:
                    last_error = err_msg or f"步骤 {step_id} 执行失败"

        if success_count >= min_success:
            return {"status": "completed", "error": None}
        return {
            "status": "failed",
            "error": (
                f"步骤 {step_id} 成功人数不足（{success_count}/{min_success}）："
                f"{last_error or '未知错误'}"
            ),
        }

    async def _execute_wait_step(
        self,
        *,
        step: dict[str, Any],
        step_index: int,
        phase: str,
        run_id: int,
        execution_token: str,
        group: Group,
        resolved_roles: dict[str, list[int]],
        all_account_ids: list[int],
        bot_identifier: Optional[str],
        hv_keywords: list[str],
        exclusive_lock: bool,
        lock_token: Optional[str],
        cancel_event: asyncio.Event,
        abort_event: asyncio.Event,
        db_factory,
    ) -> dict[str, Any]:
        step_id = str(step.get("id") or f"wait_{step_index}")
        mode = step.get("mode", "fixed")
        duration = float(step.get("duration_seconds") or 0.0)
        poll_interval = float(step.get("poll_interval_seconds") or 15.0)
        observer_role = step.get("observer_role")
        keywords = list(step.get("keywords") or [])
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
                "status": PlaybookRunStatus.WAITING,
                "heartbeat_at": datetime.now(timezone.utc),
            },
        )
        if not waiting_ok:
            return {"status": "cancelled", "error": "剧本运行已停止"}

        async with db_factory() as db:
            step_row = PlaybookRunStep(
                run_id=run_id,
                step_index=step_index,
                step_id=step_id,
                step_type="wait",
                phase=phase,
                role_name=observer_role,
                account_id=observer_account_id,
                status=PlaybookStepStatus.RUNNING,
                started_at=datetime.now(timezone.utc),
            )
            db.add(step_row)
            await db.commit()
            step_row_id = step_row.id

        async def _finish_wait_step(status_val: str, err: Optional[str] = None, reply: Optional[str] = None, reply_id: Optional[int] = None):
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
                    row.duration_ms = (time.time() - start_ts) * 1000
                    row.completed_at = datetime.now(timezone.utc)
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

            try:
                async with self._linked_stop_event(
                    cancel_event, abort_event, redis_lock_lost, self._stop_event
                ) as linked_stop:
                    wait_res = await message_engine.wait_for_bot_message(
                        account,
                        group,
                        bot_identifier=bot_identifier,
                        keywords=keywords,
                        human_verify_keywords=hv_keywords,
                        duration_seconds=duration,
                        poll_interval_seconds=poll_interval,
                        stop_event=linked_stop,
                    )
            except asyncio.CancelledError:
                await _finish_wait_step(PlaybookStepStatus.FAILED, "等待观察被取消")
                raise
            except Exception as exc:
                err_txt = f"观察轮询异常: {exc}"
                await _finish_wait_step(PlaybookStepStatus.FAILED, err_txt)
                return {"status": "failed", "error": err_txt}

            is_human_verify = wait_res.status == "human_verify"
            paused_task_ids: list[int] = []
            if is_human_verify:
                async with db_factory() as peek_db:
                    pb_set_ids = list(
                        (
                            await peek_db.execute(
                                select(TaskSetAccount.task_set_id).where(
                                    TaskSetAccount.account_id == account.id
                                )
                            )
                        ).scalars().all()
                    )
                    pb_single_ids = list(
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
                    task_set_ids=pb_set_ids,
                    task_ids=pb_single_ids,
                ):
                    async with db_factory() as db:
                        row = await db.get(PlaybookRunStep, step_row_id)
                        if row:
                            row.status = PlaybookStepStatus.HUMAN_PAUSED
                            row.error_message = wait_res.error
                            row.bot_reply_text = wait_res.bot_reply_text
                            row.bot_reply_msg_id = wait_res.bot_reply_msg_id
                            row.duration_ms = wait_res.execution_time_ms or (time.time() - start_ts) * 1000
                            row.completed_at = datetime.now(timezone.utc)
                        paused_task_ids = await AccountService.deactivate_for_human_verify(
                            db,
                            account.id,
                            reason=wait_res.error or "剧本等待观察期间命中反挂机验证关键词",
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
                                completed_at=datetime.now(timezone.utc),
                                error_message=(
                                    wait_res.error or "等待观察期间命中反挂机验证关键词"
                                )[:4000],
                            )
                        )
                        await db.commit()
            else:
                async with db_factory() as db:
                    row = await db.get(PlaybookRunStep, step_row_id)
                    if row:
                        if wait_res.status == "success":
                            row.status = PlaybookStepStatus.SUCCESS
                        elif wait_res.status == "failure":
                            row.status = PlaybookStepStatus.FAILED
                            row.error_message = wait_res.error
                        elif cancel_event.is_set() or abort_event.is_set() or redis_lock_lost.is_set():
                            row.status = PlaybookStepStatus.FAILED
                            row.error_message = "等待被中止或锁已丢失"
                        else:
                            row.status = PlaybookStepStatus.TIMEOUT
                        row.bot_reply_text = wait_res.bot_reply_text
                        row.bot_reply_msg_id = wait_res.bot_reply_msg_id
                        row.duration_ms = wait_res.execution_time_ms or (time.time() - start_ts) * 1000
                        row.completed_at = datetime.now(timezone.utc)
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
            return {"status": "completed", "error": None}


playbook_executor = PlaybookExecutor()
