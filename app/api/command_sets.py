from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.command_set import CommandSetBundleV1, CommandSetConflictMode
from app.services.command_set_service import (
    CommandSetSchedulerSyncError,
    CommandSetService,
    CommandSetValidationError,
)
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/command-sets", tags=["CommandSets"])


@router.post("/import")
async def import_command_set(
    body: CommandSetBundleV1,
    dry_run: bool = Query(default=False),
    conflict_mode: CommandSetConflictMode = Query(default="preserve"),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """
    CR-05 统一契约：
    - dry_run 与 conflict_mode 固定在 Query 参数 (?dry_run=true/false&conflict_mode=preserve|skip|overwrite)；
    - Request Body 直接接收原始 CommandSetBundleV1 JSON（根键 schema_version）。
    """
    try:
        result = await CommandSetService.import_bundle(
            db,
            current_user.id,
            body,
            dry_run=dry_run,
            conflict_mode=conflict_mode,
        )
    except CommandSetSchedulerSyncError as exc:
        return error_response(
            str(exc),
            data={
                "result": exc.result.model_dump(),
                "scheduler_sync_failed": True,
                "failed_task_ids": exc.failed_task_ids,
                "errors": exc.errors,
                "recovery_hint": "请针对失败任务重试恢复或重启调度器触发启动重载",
            },
        )
    except CommandSetValidationError as exc:
        return error_response(str(exc))
    except Exception as exc:
        return error_response(f"导入失败: {exc}")

    return success_response(
        result.model_dump(),
        message="校验预览完成" if dry_run else "命令集导入成功",
    )


@router.get("/export")
async def export_command_set(
    pack_name: str = Query(default="exported-command-set", max_length=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    bundle = await CommandSetService.export_bundle(
        db, current_user.id, pack_name=pack_name
    )
    return success_response(bundle)
