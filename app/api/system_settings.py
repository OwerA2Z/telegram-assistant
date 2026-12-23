from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.system_setting import (
    AppGeneralSettingsUpdate,
    LoggingSettingsUpdate,
    PlaybookEngineSettingsUpdate,
    RateLimitSettingsUpdate,
    TelegramTaskQueueSettingsUpdate,
    WorkerSettingsUpdate,
)
from app.services.system_setting_service import SystemSettingService
from app.services.template_renderer import set_runtime_app_timezone
from app.utils.logger import configure_logging, log_security_audit
from app.utils.response import success_response

router = APIRouter(prefix="/api/system-settings", tags=["System Settings"])


@router.get("/public")
async def get_public_system_settings(db: AsyncSession = Depends(get_db)):
    settings = await SystemSettingService.get_public_settings(db)
    return success_response(settings.model_dump())


@router.get("/app-general")
async def get_app_general_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_app_general_settings(db)
    return success_response(settings.model_dump())


@router.put("/app-general")
async def update_app_general_settings(
    body: AppGeneralSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        settings, audit_message = await SystemSettingService.update_app_general_settings_with_audit(
            db, body, operator=current_user.username
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await db.commit()
    # CR-CODE-03：严格在 commit() 成功后输出脱敏审计日志、刷新进程内缓存与同步时区镜像
    log_security_audit(audit_message)
    SystemSettingService.invalidate_app_general_cache()
    set_runtime_app_timezone(settings.app_timezone)
    return success_response(
        settings.model_dump(),
        message="基础与 Telegram API 设置已保存（时区变更需重启容器使已加载定时任务完全生效）",
    )


@router.get("/telegram-task-queue")
async def get_telegram_task_queue_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_telegram_task_queue_settings(db)
    return success_response(settings.model_dump())


@router.put("/telegram-task-queue")
async def update_telegram_task_queue_settings(
    body: TelegramTaskQueueSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.update_telegram_task_queue_settings(db, body)
    return success_response(settings.model_dump(), message="队列设置已保存")


@router.get("/rate-limit")
async def get_rate_limit_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_rate_limit_settings(db)
    return success_response(settings.model_dump())


@router.put("/rate-limit")
async def update_rate_limit_settings(
    body: RateLimitSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.update_rate_limit_settings(db, body)
    await db.commit()
    SystemSettingService.invalidate_rate_limit_cache()
    return success_response(settings.model_dump(), message="发送限流设置已保存，已即时热生效")


@router.get("/worker")
async def get_worker_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_worker_settings(db)
    return success_response(settings.model_dump())


@router.put("/worker")
async def update_worker_settings(
    body: WorkerSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.update_worker_settings(db, body)
    await db.commit()
    SystemSettingService.invalidate_worker_cache()
    return success_response(
        settings.model_dump(),
        message="执行器设置已保存（新任务立即生效，在途任务按原租期安全完成）",
    )


@router.get("/playbook-engine")
async def get_playbook_engine_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_playbook_engine_settings(db)
    return success_response(settings.model_dump())


@router.put("/playbook-engine")
async def update_playbook_engine_settings(
    body: PlaybookEngineSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.update_playbook_engine_settings(db, body)
    await db.commit()
    SystemSettingService.invalidate_playbook_engine_cache()
    return success_response(
        settings.model_dump(),
        message="剧本引擎设置已保存（新运行立即生效，在途运行按原租期安全完成）",
    )


@router.get("/logging")
async def get_logging_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_logging_settings(db)
    return success_response(settings.model_dump())


@router.put("/logging")
async def update_logging_settings(
    body: LoggingSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.update_logging_settings(db, body)
    await db.commit()
    # 严格在 commit() 成功后失效缓存并热重建日志 sink
    SystemSettingService.invalidate_logging_cache()
    configure_logging(level=settings.log_level, retention_days=settings.log_retention_days)
    return success_response(settings.model_dump(), message="日志策略已保存并即时热生效")
