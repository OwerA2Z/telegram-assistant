import json
from datetime import datetime, timedelta, timezone
from typing import Optional

from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED
from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from loguru import logger

from app.db.session import async_session_factory
from app.models.playbook import Playbook, PlaybookTriggerType
from app.models.task import Task, TaskStatus, TriggerType
from app.services.template_renderer import get_app_timezone, is_within_daily_window
from app.workers.task_executor import task_executor

scheduler = AsyncIOScheduler(timezone=get_app_timezone())


def build_trigger(task_or_playbook):
    trigger_type = task_or_playbook.trigger_type
    config = (
        json.loads(task_or_playbook.trigger_config)
        if task_or_playbook.trigger_config
        else {}
    )
    tz = get_app_timezone()

    if trigger_type == TriggerType.INTERVAL:
        seconds = config.get("seconds", 3600)
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or seconds <= 0:
            raise ValueError(f"Invalid interval seconds: {seconds}")
        return IntervalTrigger(seconds=seconds, timezone=tz)

    elif trigger_type == TriggerType.CRON:
        return CronTrigger(
            year=config.get("year"),
            month=config.get("month"),
            day=config.get("day"),
            day_of_week=config.get("day_of_week"),
            hour=config.get("hour"),
            minute=config.get("minute"),
            second=config.get("second"),
            timezone=tz,
        )

    elif trigger_type == TriggerType.DATE:
        run_date = config.get("run_date")
        if run_date:
            return DateTrigger(run_date=run_date, timezone=tz)
        return DateTrigger(run_date=datetime.now(tz), timezone=tz)

    else:
        raise ValueError(f"Unknown trigger type: {trigger_type}")


def task_listener(event):
    if event.exception:
        logger.error(f"Job {event.job_id} failed: {event.exception}")


scheduler.add_listener(task_listener, EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)


async def add_task_job(task: Task) -> bool:
    trigger = build_trigger(task)
    job_id = f"task_{task.id}"

    scheduler.add_job(
        _execute_task,
        trigger=trigger,
        id=job_id,
        args=[task.id],
        replace_existing=True,
        name=task.name,
    )
    logger.info(f"Job {job_id} added with trigger {task.trigger_type}")
    return True


def get_task_next_send_window(
    task: Task,
) -> tuple[Optional[datetime], Optional[datetime], Optional[datetime]]:
    job = scheduler.get_job(f"task_{task.id}")
    base_time = getattr(job, "next_run_time", None) if job else None
    if base_time is None and task.is_active and task.status == TaskStatus.ACTIVE:
        try:
            trigger = build_trigger(task)
            base_time = trigger.get_next_fire_time(None, datetime.now(get_app_timezone()))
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


async def _execute_task(task_id: int) -> None:
    # 这里只做“该不该产生执行实例”的快速检查，真正发送由持久化队列 worker 消费。
    should_run = False
    async with async_session_factory() as db:
        try:
            task = await db.get(Task, task_id)
            if not task:
                logger.error(f"Task {task_id} not found")
                return

            if not task.is_active or task.status != TaskStatus.ACTIVE:
                logger.info(f"Task {task_id} is not active, skip")
                return

            now = datetime.now(timezone.utc)
            if task.start_time and now < task.start_time:
                logger.info(f"Task {task_id} not yet in time window")
                return

            if task.end_time and now > task.end_time:
                logger.info(f"Task {task_id} outside time window")
                return

            if not is_within_daily_window(
                task.daily_window_start, task.daily_window_end, now=now
            ):
                logger.info(f"Task {task_id} outside daily active window, skip")
                return

            should_run = True
        except Exception as e:
            logger.error(f"Task {task_id} precheck error: {e}")
            return

    if should_run:
        try:
            await task_executor.enqueue_for_task(
                task_id, async_session_factory, respect_daily_window=True
            )
        except Exception as e:
            logger.error(f"Task {task_id} enqueue error: {e}")


async def _execute_playbook(playbook_id: int) -> None:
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
        try:
            from app.workers.playbook_executor import playbook_executor

            await playbook_executor.trigger_run(
                playbook_id=playbook_id,
                owner_user_id=owner_user_id,
                db_factory=async_session_factory,
            )
        except Exception as exc:
            logger.error(f"Playbook {playbook_id} scheduled trigger error: {exc}")


def start_scheduler():
    scheduler.start()
    logger.info("APScheduler started")


def shutdown_scheduler():
    scheduler.shutdown(wait=False)
    logger.info("APScheduler shutdown")
