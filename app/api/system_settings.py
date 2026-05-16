from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.system_setting import TelegramTaskQueueSettingsUpdate
from app.services.system_setting_service import SystemSettingService
from app.utils.response import success_response

router = APIRouter(prefix="/api/system-settings", tags=["System Settings"])


@router.get("/telegram-task-queue")
async def get_telegram_task_queue_settings(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    # 该接口只对已登录后台开放；current_user 仅用于复用统一鉴权依赖。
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
