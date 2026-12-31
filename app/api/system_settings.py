from fastapi import APIRouter, Depends, HTTPException, status
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.security import get_current_admin_user, get_current_user
from app.db.session import get_db, get_db_session_factory, make_session_factory
from app.models.admin_user import AdminUser
from app.schemas.system_setting import (
    AiDiagnosisSettingsPatch,
    AiDiagnosisSettingsUpdate,
    AiDiagnosisTestRequest,
    AiDiagnosisTestResultOut,
    AppGeneralSettingsUpdate,
    LoggingSettingsUpdate,
    PlaybookEngineSettingsUpdate,
    RateLimitSettingsUpdate,
    TelegramTaskQueueSettingsUpdate,
    WorkerSettingsUpdate,
)
from app.services.admin_user_service import AdminUserService
from app.services.dify_client import dify_client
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
    prev_settings = await SystemSettingService.get_app_general_settings(db)
    old_timezone = prev_settings.app_timezone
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

    timezone_changed = settings.app_timezone != old_timezone
    response_message = "基础与 Telegram API 设置已保存"
    if timezone_changed:
        # R04：仅时区实际变更时尽力热重载所有活跃定时协同剧本 Job，并按实际结果返回提示
        try:
            from app.workers.scheduler import reload_all_active_playbook_jobs

            reload_res = await reload_all_active_playbook_jobs(
                db_factory=make_session_factory(db)
            )
            if int(reload_res.get("failed", 0)) > 0:
                response_message = (
                    "基础与 Telegram API 设置已保存（部分定时协同剧本热重载失败，建议重启容器使时区变更完全生效）"
                )
            else:
                response_message = (
                    "基础与 Telegram API 设置已保存（定时协同剧本已同步按新时区重载，其他历史定时任务建议重启后完全生效）"
                )
        except Exception as exc:
            logger.warning(
                f"Best-effort reload of active playbook jobs failed after timezone change: {exc}"
            )
            response_message = (
                "基础与 Telegram API 设置已保存（定时协同剧本热重载失败，请重启容器使时区变更完全生效）"
            )
    return success_response(
        settings.model_dump(),
        message=response_message,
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


@router.get("/ai-diagnosis")
async def get_ai_diagnosis_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    settings = await SystemSettingService.get_ai_diagnosis_settings(db)
    return success_response(settings.model_dump())


@router.put("/ai-diagnosis")
async def update_ai_diagnosis_settings(
    body: AiDiagnosisSettingsUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        settings, audit_message = (
            await SystemSettingService.update_ai_diagnosis_settings_with_audit(
                db, body, operator=current_user.username
            )
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await db.commit()
    # 严格在 commit() 成功后记录脱敏审计日志并失效进程内缓存
    log_security_audit(audit_message)
    SystemSettingService.invalidate_ai_diagnosis_cache()
    return success_response(settings.model_dump(), message="AI 诊断接入设置已保存并即时生效")


@router.patch("/ai-diagnosis")
async def patch_ai_diagnosis_settings(
    body: AiDiagnosisSettingsPatch,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        settings, audit_message = (
            await SystemSettingService.patch_ai_diagnosis_settings_with_audit(
                db, body, operator=current_user.username
            )
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await db.commit()
    # 严格在 commit() 成功后记录脱敏审计日志并失效进程内缓存
    log_security_audit(audit_message)
    SystemSettingService.invalidate_ai_diagnosis_cache()
    return success_response(settings.model_dump(), message="AI 诊断接入设置已更新并即时生效")


@router.post("/ai-diagnosis/test")
async def test_ai_diagnosis_connection(
    body: AiDiagnosisTestRequest,
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    """
    在线只读连通性测试（GET /parameters）：
    - 独立短事务完成管理员验活与配置读取后立即关闭 DB Session，严禁持锁等待外部网络 I/O；
    - 探测超时硬上限 10s，显式禁重定向，响应绝不泄露明文 API Key。
    """
    user_id = payload.get("uid")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload",
        )

    cfg = get_settings()
    async with db_factory() as db:
        user = await AdminUserService.get_by_id(db, int(user_id))
        if not user or not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="User not found or inactive",
            )
        overrides = await SystemSettingService.get_ai_diagnosis_overrides(db, env_cfg=cfg)
        runtime_cfg = SystemSettingService._build_runtime_ai_diagnosis_config(
            overrides, env_cfg=cfg
        )

    target_base_url = (
        body.dify_base_url if body.dify_base_url is not None else runtime_cfg.base_url
    )
    using_saved_key = body.dify_api_key is None
    if using_saved_key and runtime_cfg.api_key_decrypt_error:
        return success_response(
            AiDiagnosisTestResultOut(
                ok=False,
                http_status=None,
                elapsed_ms=0,
                normalized_base_url="",
                message="数据库中的 Dify API Key 密文无法解密，请重新输入新密钥后再测试或保存",
                error_code="decrypt_error",
            ).model_dump()
        )

    target_api_key = (
        body.dify_api_key if body.dify_api_key is not None else runtime_cfg.api_key
    )
    target_timeout = (
        body.timeout_seconds
        if body.timeout_seconds is not None
        else runtime_cfg.timeout_seconds
    )

    outcome = await dify_client.test_connection(
        base_url=target_base_url,
        api_key=target_api_key,
        timeout_seconds=min(float(target_timeout), 10.0),
    )
    result = AiDiagnosisTestResultOut(
        ok=outcome.ok,
        http_status=outcome.http_status,
        elapsed_ms=outcome.elapsed_ms,
        normalized_base_url=outcome.normalized_base_url,
        message=outcome.message,
        error_code=outcome.error_code,
    )
    return success_response(result.model_dump())
