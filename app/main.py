from contextlib import asynccontextmanager
from datetime import datetime, timezone
import json
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from loguru import logger
from sqlalchemy import select, text

from app.api.accounts import router as accounts_router
from app.api.admin_users import router as admin_users_router
from app.api.ai import router as ai_router
from app.api.auth import router as auth_router
from app.api.command_sets import router as command_sets_router
from app.api.groups import router as groups_router
from app.api.logs import router as logs_router
from app.api.output_templates import router as output_templates_router
from app.api.playbooks import router as playbooks_router
from app.api.system_settings import router as system_settings_router
from app.api.system_updates import router as system_updates_router
from app.api.task_sets import router as task_sets_router
from app.api.tasks import router as tasks_router
from app.api.transcript_captures import router as transcript_captures_router
from app.core.config import get_settings
from app.core.secrets_manager import ensure_runtime_secrets_ready
from app.db.bootstrap import prepare_database
from app.db.redis import check_redis, redis
from app.db.session import async_session_factory, engine
from app.models.playbook import Playbook as PlaybookModel
from app.models.playbook import PlaybookTriggerType
from app.models.task import Task as TaskModel
from app.models.task import TaskStatus, TriggerType
from app.models.transcript_capture import TranscriptCaptureRule
from app.services.message_engine import message_engine
from app.services.system_setting_service import SystemSettingService
from app.services.system_update_service import system_update_service
from app.services.task_set_schedule import is_date_task_expired, parse_iso_datetime
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import get_app_timezone, set_runtime_app_timezone
from app.utils.logger import configure_logging
from app.workers.playbook_executor import playbook_executor
from app.workers.rate_limiter import rate_limiter
from app.workers.scheduler import (
    _is_task_schedulable,
    add_capture_rule_job,
    add_playbook_job,
    add_task_job,
    ensure_capture_retention_job,
    scheduler,
    shutdown_scheduler,
    start_scheduler,
)
from app.workers.task_executor import task_executor

settings = get_settings()


async def _load_active_tasks(db_factory=async_session_factory):
    now_tz = datetime.now(get_app_timezone())
    async with db_factory() as db:
        result = await db.execute(
            select(TaskModel).where(
                TaskModel.is_active == True,
                TaskModel.status == TaskStatus.ACTIVE,
            )
        )
        tasks = list(result.scalars().all())
        loaded = 0
        dirty = False
        for task in tasks:
            try:
                if task.trigger_type == TriggerType.DATE:
                    cfg = json.loads(task.trigger_config or "{}")
                    run_raw = cfg.get("run_date")
                    if run_raw:
                        run_dt = parse_iso_datetime(run_raw, tz=get_app_timezone())
                        if run_dt <= now_tz:
                            # 过期一次性任务重载标 completed（保留 FAILED 熔断态），不注册 Job
                            if task.status != TaskStatus.FAILED:
                                task.status = TaskStatus.COMPLETED
                            task.is_active = False
                            dirty = True
                            continue
                if not await _is_task_schedulable(db, task):
                    continue
                await add_task_job(task)
                loaded += 1
            except Exception as exc:
                # 隔离单条损坏的触发器配置，避免个别脏任务阻断整个服务启动。
                logger.error(f"Failed to load task {task.id} ({task.name}) into scheduler: {exc}")
        if dirty:
            await db.commit()
        logger.info(f"Loaded {loaded}/{len(tasks)} active tasks into scheduler")


async def _load_active_playbooks(db_factory=async_session_factory):
    from app.services.playbook_quota import validate_playbook_trigger_config

    tz = get_app_timezone()
    now_utc = datetime.now(timezone.utc)
    async with db_factory() as db:
        result = await db.execute(
            select(PlaybookModel).where(
                PlaybookModel.is_active == True,
                PlaybookModel.trigger_type != PlaybookTriggerType.MANUAL,
            )
        )
        playbooks = list(result.scalars().all())
        loaded = 0
        dirty = False
        for pb in playbooks:
            try:
                try:
                    validate_playbook_trigger_config(pb.trigger_type, pb.trigger_config, tz=tz)
                except ValueError as exc:
                    pb.last_schedule_status = "invalid_config"
                    pb.last_schedule_message = f"触发器配置无效，启动加载已跳过：{exc}"
                    pb.last_schedule_checked_at = now_utc
                    dirty = True
                    logger.warning(
                        f"Playbook {pb.id} ({pb.code}) has invalid trigger config, skipped on startup: {exc}"
                    )
                    continue
                if pb.trigger_type == PlaybookTriggerType.DATE and is_date_task_expired(
                    pb, now=now_utc, tz=tz
                ):
                    pb.last_schedule_status = "expired"
                    pb.last_schedule_message = "一次性定时触发时间已过期，启动加载已跳过"
                    pb.last_schedule_checked_at = now_utc
                    dirty = True
                    continue
                added = await add_playbook_job(pb)
                if added:
                    loaded += 1
            except Exception as exc:
                logger.error(f"Failed to load playbook {pb.id} ({pb.code}) into scheduler: {exc}")
        if dirty:
            await db.commit()
        logger.info(f"Loaded {loaded}/{len(playbooks)} active scheduled playbooks into scheduler")


async def _load_active_capture_rules(db_factory=None):
    ensure_capture_retention_job()
    factory = db_factory or async_session_factory
    async with factory() as db:
        result = await db.execute(
            select(TranscriptCaptureRule).where(
                TranscriptCaptureRule.is_active.is_(True)
            )
        )
        rules = list(result.scalars().all())
        loaded = 0
        for rule in rules:
            try:
                added = await add_capture_rule_job(rule)
                if added:
                    loaded += 1
            except Exception as exc:
                logger.error(
                    f"Failed to load capture rule {rule.id} ({rule.name}) into scheduler: {exc}"
                )
        logger.info(
            f"Loaded {loaded}/{len(rules)} active transcript capture rules into scheduler"
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    current_settings = get_settings()
    if not current_settings.SKIP_STARTUP_DB_PREPARE:
        await prepare_database()
    # CR-01：无论 SKIP_STARTUP_DB_PREPARE 真假，应用进程启动前强制校验并加载运行时高敏密钥
    ensure_runtime_secrets_ready()

    # 从 DB 预热应用展示/时区与日志策略，并在启动调度器前注入 DB 时区
    app_name_display = current_settings.APP_NAME
    try:
        async with async_session_factory() as db:
            app_cfg = await SystemSettingService.get_app_general_settings(db)
            log_cfg = await SystemSettingService.get_logging_settings(db)
        app_name_display = app_cfg.app_name
        set_runtime_app_timezone(app_cfg.app_timezone)
        configure_logging(level=log_cfg.log_level, retention_days=log_cfg.log_retention_days)
    except Exception as exc:
        configure_logging(
            level=current_settings.LOG_LEVEL,
            retention_days=current_settings.LOG_RETENTION_DAYS,
        )
        logger.warning(f"Failed to preload app/logging settings from DB, using defaults: {exc}")

    scheduler.configure(timezone=get_app_timezone())
    logger.info(f"{app_name_display} starting (timezone={get_app_timezone()})...")

    rate_limiter.set_db_factory(async_session_factory)
    telethon_manager.set_db_factory(async_session_factory)
    task_executor.set_db_factory(async_session_factory)
    playbook_executor.set_db_factory(async_session_factory)
    message_engine.set_db_factory(async_session_factory)

    # CR-12：先于 worker 与 scheduler 启动核查宿主机更新器状态，区分新容器就绪与旧容器未知阻断
    await system_update_service.reconcile_startup_maintenance()
    task_executor.start_worker()
    playbook_executor.start_worker()
    start_scheduler()
    await _load_active_tasks()
    await _load_active_playbooks()
    await _load_active_capture_rules()
    yield
    shutdown_scheduler()
    await system_update_service.shutdown()
    await playbook_executor.stop_worker()
    await task_executor.stop_worker()
    await redis.close()
    await engine.dispose()
    logger.info(f"{app_name_display} shut down")


app = FastAPI(
    title=settings.APP_NAME,
    debug=settings.DEBUG,
    lifespan=lifespan,
)

_SENSITIVE_VALIDATION_FIELDS = frozenset(
    {"telegram_api_hash", "dify_api_key", "password", "secret_key", "session_encrypt_key"}
)
_SENSITIVE_VALIDATION_PATH_PREFIXES = (
    "/api/system-settings/app-general",
    "/api/system-settings/ai-diagnosis",
    "/api/auth/",
    "/api/admin-users",
)


def _is_sensitive_validation_path(path: str) -> bool:
    return any(path.startswith(prefix) for prefix in _SENSITIVE_VALIDATION_PATH_PREFIXES)


def _redact_sensitive_payload(value: Any) -> Any:
    """递归脱敏嵌套对象与数组中的敏感键名，防止任何深层结构回显明文。"""
    if isinstance(value, dict):
        return {
            k: (
                "***REDACTED***"
                if str(k).lower() in _SENSITIVE_VALIDATION_FIELDS
                else _redact_sensitive_payload(v)
            )
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_redact_sensitive_payload(item) for item in value]
    if isinstance(value, tuple):
        return [_redact_sensitive_payload(item) for item in value]
    return value


def _sanitize_validation_errors(
    errors: list[dict[str, Any]], *, path: str = ""
) -> list[dict[str, Any]]:
    """
    CR-04 & CR-CODE-02：
    - 敏感端点（含 app-general/auth/admin-users）：仅按安全白名单保留 type/loc/msg，
      彻底移除原始 input 与 ctx，杜绝数组/嵌套/非 JSON body 级 422 泄露敏感明文；
    - 其他端点：递归脱敏嵌套 dict/list 中的敏感键，保持原有 422 契约兼容。
    """
    strict_redaction = _is_sensitive_validation_path(path)
    sanitized: list[dict[str, Any]] = []
    for err in errors:
        if strict_redaction:
            err_type = str(err.get("type") or "validation_error")
            raw_msg = str(err.get("msg") or "请求参数校验失败")
            safe_msg = (
                "请求体 JSON 格式错误或结构非法"
                if err_type == "json_invalid"
                else raw_msg
            )
            sanitized.append(
                {
                    "type": err_type,
                    "loc": list(err.get("loc") or ()),
                    "msg": safe_msg,
                }
            )
            continue

        item = dict(err)
        loc = item.get("loc") or ()
        loc_names = {str(part).lower() for part in loc}
        if loc_names & _SENSITIVE_VALIDATION_FIELDS:
            item.pop("input", None)
            item.pop("ctx", None)
        elif "input" in item:
            item["input"] = _redact_sensitive_payload(item["input"])
        sanitized.append(item)
    return sanitized


@app.exception_handler(RequestValidationError)
async def _request_validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "detail": jsonable_encoder(
                _sanitize_validation_errors(list(exc.errors()), path=request.url.path)
            )
        },
    )

cors_origins = settings.cors_origins_list
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials="*" not in cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 除 /api/auth/login 与 /health 外，所有业务路由均通过 get_current_admin_user 统一完成鉴权。
app.include_router(auth_router)
app.include_router(admin_users_router)
app.include_router(accounts_router)
app.include_router(groups_router)
app.include_router(tasks_router)
app.include_router(task_sets_router)
app.include_router(output_templates_router)
app.include_router(playbooks_router)
app.include_router(command_sets_router)
app.include_router(logs_router)
app.include_router(ai_router)
app.include_router(transcript_captures_router)
app.include_router(system_settings_router)
app.include_router(system_updates_router)


@app.get("/health")
async def health_check() -> dict[str, Any]:
    db_ok = True
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception:
        db_ok = False

    redis_ok = await check_redis()

    return {
        "success": True,
        "data": {
            "status": "healthy" if (db_ok and redis_ok) else "degraded",
            "database": "ok" if db_ok else "error",
            "redis": "ok" if redis_ok else "error",
        },
        "message": "",
    }
