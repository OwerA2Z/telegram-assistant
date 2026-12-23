import asyncio
import inspect
import json
import weakref
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Iterable, Optional

from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from loguru import logger
from sqlalchemy import select

from app.db.session import async_session_factory
from app.models.account import Account, AccountStatus
from app.models.playbook import Playbook, PlaybookTriggerType
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_account_override import TaskSetAccountOverride
from app.models.task_set_item import TaskSetItem
from app.services.task_set_schedule import (
    build_apscheduler_trigger,
    compute_next_windowed_fire_time,
    is_date_task_expired,
    parse_iso_datetime,
)
from app.services.template_renderer import get_app_timezone, is_within_daily_window
from app.workers.task_executor import task_executor

scheduler = AsyncIOScheduler(timezone=get_app_timezone())
_reconcile_locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
    weakref.WeakKeyDictionary()
)


@dataclass
class ReconcileResult:
    ok: bool
    reconciled_task_ids: list[int] = field(default_factory=list)
    failed_task_ids: list[int] = field(default_factory=list)
    errors: dict[int, str] = field(default_factory=dict)


def _get_reconcile_lock(task_id: int) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    bucket = _reconcile_locks.get(loop)
    if bucket is None:
        bucket = {}
        _reconcile_locks[loop] = bucket
    lock = bucket.get(task_id)
    if lock is None:
        lock = asyncio.Lock()
        bucket[task_id] = lock
    return lock


def build_trigger(task_or_playbook, *, allow_interval_start_date: Optional[bool] = None):
    trigger_type = task_or_playbook.trigger_type
    config = (
        json.loads(task_or_playbook.trigger_config)
        if task_or_playbook.trigger_config
        else {}
    )
    use_start_date = (
        allow_interval_start_date
        if allow_interval_start_date is not None
        else getattr(task_or_playbook, "task_set_id", None) is not None
    )
    return build_apscheduler_trigger(
        trigger_type,
        config,
        allow_interval_start_date=use_start_date,
        tz=get_app_timezone(),
    )


def task_listener(event):
    if event.exception:
        logger.error(f"Job {event.job_id} failed: {event.exception}")


scheduler.add_listener(task_listener, EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)


async def add_task_job(task: Task) -> bool:
    trigger = build_trigger(task)
    job_id = f"task_{task.id}"
    args = (
        [task.id, int(getattr(task, "managed_version", 0) or 0)]
        if getattr(task, "task_set_id", None) is not None
        else [task.id]
    )

    scheduler.add_job(
        _execute_task,
        trigger=trigger,
        id=job_id,
        args=args,
        replace_existing=True,
        name=task.name,
    )
    logger.info(f"Job {job_id} added with trigger {task.trigger_type}")
    return True


async def _is_task_schedulable(db, task: Optional[Task]) -> bool:
    if not task or not task.is_active or task.status != TaskStatus.ACTIVE:
        return False

    if task.task_set_id is not None:
        task_set = await db.get(TaskSet, task.task_set_id)
        if not task_set or not task_set.is_active:
            return False
        item = (
            await db.get(TaskSetItem, task.task_set_item_id)
            if task.task_set_item_id is not None
            else None
        )
        if not item or not item.is_active:
            return False
        if task.account_id is None:
            return False
        account = await db.get(Account, task.account_id)
        if (
            not account
            or not account.is_active
            or account.status != AccountStatus.ACTIVE
            or not account.session_data
        ):
            return False
        binding_res = await db.execute(
            select(TaskSetAccount).where(
                TaskSetAccount.task_set_id == task.task_set_id,
                TaskSetAccount.account_id == task.account_id,
            )
        )
        binding = binding_res.scalar_one_or_none()
        if not binding or not binding.is_active or binding.risk_paused:
            return False
        override_res = await db.execute(
            select(TaskSetAccountOverride).where(
                TaskSetAccountOverride.task_set_item_id == task.task_set_item_id,
                TaskSetAccountOverride.account_id == task.account_id,
            )
        )
        override = override_res.scalar_one_or_none()
        if override is not None and override.enabled is False:
            return False

    # CR-C03：普通任务与受管任务统一禁止为已过期一次性 date 注册调度 Job
    if task.trigger_type == TriggerType.DATE and is_date_task_expired(task):
        return False

    return True


_ORIGINAL_ADD_TASK_JOB = add_task_job


async def reconcile_task_jobs(
    task_ids: Iterable[int],
    *,
    db_factory=async_session_factory,
) -> ReconcileResult:
    """
    CR-C06：按 task_id 升序串行开新会话重读最新已提交 DB 状态并对账 APScheduler Job。
    - 严格区分“DB 读取异常”与“确认已删除/不可调度”：读库异常绝不误删健康 Job 且必报失败；
    - 仅确认 task is None 或不可调度时才调用 remove_task_job，且删后移除失败最多原地重试一次。
    """
    unique_ids = sorted({int(tid) for tid in task_ids if tid is not None})
    result = ReconcileResult(ok=True)

    # 兼容既有单测仅 monkeypatch app.services.task_service.{add,remove}_task_job 的场景
    add_fn = add_task_job
    remove_fn = remove_task_job
    try:
        import app.services.task_service as _ts_mod

        if add_task_job is _ORIGINAL_ADD_TASK_JOB and _ts_mod.add_task_job is not _ORIGINAL_ADD_TASK_JOB:
            add_fn = _ts_mod.add_task_job
        if (
            remove_task_job is _ORIGINAL_REMOVE_TASK_JOB
            and _ts_mod.remove_task_job is not _ORIGINAL_REMOVE_TASK_JOB
        ):
            remove_fn = _ts_mod.remove_task_job
    except Exception:
        pass

    for task_id in unique_ids:
        async with _get_reconcile_lock(task_id):
            db_read_ok = False
            task: Optional[Task] = None
            should_schedule = False
            try:
                async with db_factory() as db:
                    task = await db.get(Task, task_id)
                    should_schedule = await _is_task_schedulable(db, task)
                    need_expire_check = (
                        task is not None
                        and task.trigger_type == TriggerType.DATE
                        and task.status == TaskStatus.ACTIVE
                        and bool(task.is_active)
                        and is_date_task_expired(task)
                    )
                    expire_ver = int(task.managed_version or 0) if need_expire_check else None
                    expire_cfg = task.trigger_config if need_expire_check else None

                # CR-C03：到期收口必须持统一三层锁并做版本/触发配置条件更新；
                # 若并发已改为未来时间，则重读最新已提交任务按新状态对账，绝不误标 COMPLETED。
                if need_expire_check:
                    marked = await _mark_expired_date_completed(
                        task_id,
                        db_factory=db_factory,
                        expected_managed_version=expire_ver,
                        expected_trigger_config=expire_cfg,
                    )
                    if marked:
                        should_schedule = False
                    else:
                        async with db_factory() as db2:
                            task = await db2.get(Task, task_id)
                            should_schedule = await _is_task_schedulable(db2, task)
                db_read_ok = True
            except Exception as exc:
                # CR-C06：读库异常绝不误判为已删除，严禁移除可能仍健康的 Job
                logger.error(f"Reconcile DB read failed for task {task_id}: {exc}")
                result.ok = False
                result.failed_task_ids.append(task_id)
                result.errors[task_id] = f"读取任务状态失败: {exc}"
                continue

            try:
                if should_schedule and task is not None:
                    await add_fn(task)
                else:
                    await remove_fn(task_id)
                result.reconciled_task_ids.append(task_id)
            except Exception as exc:
                # 仅在 DB 已明确证实不存在或不可调度时原地重试移除一次
                if db_read_ok and (task is None or not should_schedule):
                    try:
                        await remove_fn(task_id)
                        result.reconciled_task_ids.append(task_id)
                        continue
                    except Exception as retry_exc:
                        exc = retry_exc
                logger.error(f"Reconcile scheduler job failed for task {task_id}: {exc}")
                result.ok = False
                result.failed_task_ids.append(task_id)
                result.errors[task_id] = str(exc)

    return result


def get_task_next_send_window(
    task: Task,
) -> tuple[Optional[datetime], Optional[datetime], Optional[datetime]]:
    if not task.is_active or task.status != TaskStatus.ACTIVE:
        return None, None, None
    if task.trigger_type == TriggerType.DATE and is_date_task_expired(task):
        return None, None, None

    tz = get_app_timezone()
    now_tz = datetime.now(tz)
    base_time: Optional[datetime] = None

    # CR-C03：存在每日活跃窗口时统一通过窗口感知引擎计算下次真实可发送时间，与预览一致
    if task.daily_window_start and task.daily_window_end:
        try:
            trigger = build_trigger(task)
            base_time, _ = compute_next_windowed_fire_time(
                trigger,
                now_tz=now_tz,
                window_start=task.daily_window_start,
                window_end=task.daily_window_end,
                tz=tz,
            )
        except Exception:
            base_time = None
    else:
        job = scheduler.get_job(f"task_{task.id}")
        base_time = getattr(job, "next_run_time", None) if job else None
        if base_time is None:
            try:
                trigger = build_trigger(task)
                base_time = trigger.get_next_fire_time(None, now_tz)
            except Exception:
                base_time = None

    if base_time is None:
        return None, None, None

    return (
        base_time,
        base_time + timedelta(seconds=task.random_delay_min),
        base_time + timedelta(seconds=task.random_delay_max),
    )


async def remove_task_job(task_id: int) -> bool:
    job_id = f"task_{task_id}"
    try:
        scheduler.remove_job(job_id)
        logger.info(f"Job {job_id} removed")
        return True
    except JobLookupError:
        return False


_ORIGINAL_REMOVE_TASK_JOB = remove_task_job


async def pause_task_job(task_id: int) -> bool:
    job_id = f"task_{task_id}"
    try:
        scheduler.pause_job(job_id)
        logger.info(f"Job {job_id} paused")
        return True
    except JobLookupError:
        return False


async def resume_task_job(task_id: int) -> bool:
    job_id = f"task_{task_id}"
    try:
        scheduler.resume_job(job_id)
        logger.info(f"Job {job_id} resumed")
        return True
    except JobLookupError:
        return False


async def add_playbook_job(playbook: Playbook) -> bool:
    if playbook.trigger_type == PlaybookTriggerType.MANUAL:
        await remove_playbook_job(playbook.id)
        return False
    trigger = build_trigger(playbook)
    job_id = f"playbook_{playbook.id}"
    scheduler.add_job(
        _execute_playbook,
        trigger=trigger,
        id=job_id,
        args=[playbook.id],
        replace_existing=True,
        name=playbook.name,
    )
    logger.info(f"Playbook job {job_id} added with trigger {playbook.trigger_type}")
    return True


async def remove_playbook_job(playbook_id: int) -> bool:
    job_id = f"playbook_{playbook_id}"
    try:
        scheduler.remove_job(job_id)
        logger.info(f"Playbook job {job_id} removed")
        return True
    except JobLookupError:
        return False


async def pause_playbook_job(playbook_id: int) -> bool:
    job_id = f"playbook_{playbook_id}"
    try:
        scheduler.pause_job(job_id)
        logger.info(f"Playbook job {job_id} paused")
        return True
    except JobLookupError:
        return False


async def resume_playbook_job(playbook_id: int) -> bool:
    job_id = f"playbook_{playbook_id}"
    try:
        scheduler.resume_job(job_id)
        logger.info(f"Playbook job {job_id} resumed")
        return True
    except JobLookupError:
        return False


async def _mark_expired_date_completed(
    task_id: int,
    db_factory=async_session_factory,
    *,
    expected_managed_version: Optional[int] = None,
    expected_trigger_config: Optional[str] = None,
    now: Optional[datetime] = None,
) -> bool:
    """
    CR-C03：一次性 date 任务到期收口为 COMPLETED（不覆写 FAILED）。
    按统一三层锁序（Account -> TaskSet -> Task）加锁重读，并附带 managed_version + trigger_config + ACTIVE
    原子条件更新，防止旧读后并发修改为未来时间的任务被陈旧写回误标 COMPLETED。
    """
    from sqlalchemy import update as sa_update

    from app.services.account_lock_service import lock_db_rows_in_order, three_level_serial_guard

    try:
        async with db_factory() as peek_db:
            peek = await peek_db.get(Task, task_id)
            if (
                peek is None
                or peek.trigger_type != TriggerType.DATE
                or peek.status != TaskStatus.ACTIVE
                or not peek.is_active
            ):
                return False
            account_ids = [peek.account_id] if peek.account_id is not None else []
            task_set_ids = [peek.task_set_id] if peek.task_set_id is not None else []

        async with three_level_serial_guard(
            account_ids=account_ids,
            task_set_ids=task_set_ids,
            task_ids=[task_id],
        ):
            async with db_factory() as db:
                await lock_db_rows_in_order(
                    db,
                    account_ids=account_ids,
                    task_set_ids=task_set_ids,
                    task_ids=[task_id],
                )
                task = await db.get(Task, task_id)
                if (
                    task is None
                    or task.trigger_type != TriggerType.DATE
                    or task.status != TaskStatus.ACTIVE
                    or not task.is_active
                ):
                    return False

                current_ver = int(task.managed_version or 0)
                if (
                    expected_managed_version is not None
                    and current_ver != int(expected_managed_version)
                ):
                    return False
                if (
                    expected_trigger_config is not None
                    and task.trigger_config != expected_trigger_config
                ):
                    return False

                check_now = now or datetime.now(timezone.utc)
                if not is_date_task_expired(task, now=check_now):
                    return False

                ver_cond = (
                    Task.managed_version.is_(None)
                    if task.managed_version is None
                    else Task.managed_version == task.managed_version
                )
                cfg_cond = (
                    Task.trigger_config.is_(None)
                    if task.trigger_config is None
                    else Task.trigger_config == task.trigger_config
                )
                res = await db.execute(
                    sa_update(Task)
                    .where(
                        Task.id == task_id,
                        Task.trigger_type == TriggerType.DATE,
                        Task.status == TaskStatus.ACTIVE,
                        Task.is_active.is_(True),
                        ver_cond,
                        cfg_cond,
                    )
                    .values(status=TaskStatus.COMPLETED, is_active=False)
                )
                await db.commit()
                return bool(res.rowcount)
    except Exception as exc:
        logger.error(f"Failed to mark expired date task {task_id} completed: {exc}")
        return False


async def _execute_task(
    task_id: int,
    expected_managed_version: Optional[int] = None,
) -> None:
    # 维护排空/更新期间跳过定时触发（不批量补发）；若为一次性 date 到期亦走受保护收口。
    try:
        from app.services.maintenance_state import maintenance_gate

        if maintenance_gate.is_blocking():
            logger.info(
                f"Task {task_id} skipped because maintenance state is {maintenance_gate.state}"
            )
            await _mark_expired_date_completed(
                task_id,
                db_factory=async_session_factory,
                expected_managed_version=expected_managed_version,
            )
            return
    except ImportError:
        pass

    # 这里只做“该不该产生执行实例”的快速检查，真正发送由持久化队列 worker 消费。
    should_run = False
    expired_snapshot: Optional[tuple[int, Optional[str], datetime]] = None
    async with async_session_factory() as db:
        try:
            task = await db.get(Task, task_id)
            if not task:
                logger.error(f"Task {task_id} not found")
                return

            if not task.is_active or task.status != TaskStatus.ACTIVE:
                logger.info(f"Task {task_id} is not active, skip")
                return

            if (
                expected_managed_version is not None
                and int(task.managed_version or 0) != int(expected_managed_version)
            ):
                logger.info(
                    f"Task {task_id} managed_version mismatch "
                    f"(expected={expected_managed_version}, actual={task.managed_version}), skip"
                )
                return

            now = datetime.now(timezone.utc)
            if task.start_time and now < task.start_time:
                logger.info(f"Task {task_id} not yet in time window")
                return

            if task.end_time and now > task.end_time:
                logger.info(f"Task {task_id} outside time window")
                if task.trigger_type == TriggerType.DATE and is_date_task_expired(task, now=now):
                    expired_snapshot = (int(task.managed_version or 0), task.trigger_config, now)
            elif not is_within_daily_window(
                task.daily_window_start, task.daily_window_end, now=now
            ):
                logger.info(f"Task {task_id} outside daily active window, skip")
                if task.trigger_type == TriggerType.DATE and is_date_task_expired(task, now=now):
                    expired_snapshot = (int(task.managed_version or 0), task.trigger_config, now)
            else:
                should_run = True
        except Exception as e:
            logger.error(f"Task {task_id} precheck error: {e}")
            return

    if expired_snapshot is not None:
        snap_ver, snap_cfg, snap_now = expired_snapshot
        await _mark_expired_date_completed(
            task_id,
            db_factory=async_session_factory,
            expected_managed_version=(
                expected_managed_version if expected_managed_version is not None else snap_ver
            ),
            expected_trigger_config=snap_cfg,
            now=snap_now,
        )
        return

    if should_run:
        # CR-C06：严禁通过捕获任意 TypeError 去掉版本与活跃守卫重入；
        # 仅按目标可调用签名显式传参，绝不静默降级安全守卫。
        try:
            fn = task_executor.enqueue_for_task
            kwargs: dict[str, object] = {
                "respect_daily_window": True,
                "require_active": True,
                "expected_managed_version": expected_managed_version,
                "allow_due_date_trigger": True,
            }
            try:
                sig = inspect.signature(fn)
                has_var_kw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                )
                if not has_var_kw:
                    accepted = set(sig.parameters.keys())
                    # 若被测 stub 显式声明了子集参数才裁剪可选扩展参数，但绝不静默吞掉运行期 TypeError
                    kwargs = {k: v for k, v in kwargs.items() if k in accepted}
            except (TypeError, ValueError):
                pass

            res = await fn(task_id, async_session_factory, **kwargs)
            if isinstance(res, dict) and res.get("expired_date_completed"):
                await reconcile_task_jobs([task_id])
        except Exception as e:
            logger.error(f"Task {task_id} enqueue error: {e}")


async def _execute_playbook(playbook_id: int) -> None:
    try:
        from app.services.maintenance_state import maintenance_gate

        if maintenance_gate.is_blocking():
            logger.info(
                f"Playbook {playbook_id} skipped because maintenance state is {maintenance_gate.state}"
            )
            return
    except ImportError:
        pass

    owner_user_id: Optional[int] = None
    async with async_session_factory() as db:
        try:
            playbook = await db.get(Playbook, playbook_id)
            if not playbook or not playbook.is_active:
                return
            if not is_within_daily_window(
                playbook.daily_window_start, playbook.daily_window_end
            ):
                logger.info(f"Playbook {playbook_id} outside daily active window, skip")
                return
            owner_user_id = playbook.owner_user_id
        except Exception as exc:
            logger.error(f"Playbook {playbook_id} precheck error: {exc}")
            return

    if owner_user_id is not None:
        from app.services.account_selector_service import TaskSetSelectorError

        try:
            from app.workers.playbook_executor import (
                PlaybookCapacityBlockedError,
                playbook_executor,
            )

            await playbook_executor.trigger_run(
                playbook_id=playbook_id,
                owner_user_id=owner_user_id,
                db_factory=async_session_factory,
                enforce_rate_limit_check=True,
            )
        except PlaybookCapacityBlockedError as exc:
            logger.warning(
                f"Playbook {playbook_id} scheduled trigger blocked by rate-limit capacity check: {exc}"
            )
        except TaskSetSelectorError as exc:
            logger.warning(
                f"Playbook {playbook_id} scheduled trigger blocked by invalid task_set selector: {exc}"
            )
        except Exception as exc:
            logger.error(f"Playbook {playbook_id} scheduled trigger error: {exc}")


def start_scheduler():
    scheduler.start()
    logger.info("APScheduler started")


def shutdown_scheduler():
    scheduler.shutdown(wait=False)
    logger.info("APScheduler shutdown")
