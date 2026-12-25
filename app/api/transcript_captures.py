from datetime import datetime
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user, get_current_user
from app.db.session import get_db, get_db_session_factory
from app.models.admin_user import AdminUser
from app.schemas.transcript_capture import (
    TranscriptBackfillRequest,
    TranscriptCaptureRuleCreate,
    TranscriptCaptureRuleListResponse,
    TranscriptCaptureRuleUpdate,
    TranscriptClearRequest,
    TranscriptMessageListResponse,
)
from app.services.admin_user_service import AdminUserService
from app.services.template_renderer import get_app_timezone
from app.services.transcript_capture_service import (
    TranscriptCaptureError,
    TranscriptCaptureService,
    TranscriptExportLimitError,
    TranscriptRuleBusyError,
    rule_commit_locks,
)
from app.utils.response import error_response, success_response
from app.workers.scheduler import add_capture_rule_job, remove_capture_rule_job

router = APIRouter(prefix="/api/transcript-captures", tags=["TranscriptCaptures"])


async def _resolve_active_admin_user_id(payload: dict, db_factory) -> int:
    user_id = payload.get("uid")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload",
        )
    async with db_factory() as db:
        user = await AdminUserService.get_by_id(db, int(user_id))
        if not user or not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="User not found or inactive",
            )
        return int(user.id)


@router.get("/rules")
async def list_capture_rules(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items, total = await TranscriptCaptureService.list_rules(
        db, current_user.id, skip=skip, limit=limit
    )
    return success_response(
        TranscriptCaptureRuleListResponse(
            items=items,
            total=total,
            app_timezone=str(get_app_timezone()),
        ).model_dump()
    )


@router.post("/rules")
async def create_capture_rule(
    body: TranscriptCaptureRuleCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        rule = await TranscriptCaptureService.create_rule(
            db,
            current_user.id,
            name=body.name,
            account_id=body.account_id,
            group_id=body.group_id,
            bot_identifier=body.bot_identifier,
            keywords_text=body.keywords_text,
            context_before_count=body.context_before_count,
            context_after_seconds=body.context_after_seconds,
            interval_seconds=body.interval_seconds,
            retention_days=body.retention_days,
            is_active=body.is_active,
        )
        out = await TranscriptCaptureService.serialize_rule(db, current_user.id, rule)
        await db.commit()
    except TranscriptCaptureError as exc:
        return error_response(str(exc))

    if rule.is_active:
        await add_capture_rule_job(rule)
    else:
        await remove_capture_rule_job(rule.id)

    return success_response(out.model_dump(), message="采集规则已创建")


@router.put("/rules/{rule_id}")
async def update_capture_rule(
    rule_id: int,
    body: TranscriptCaptureRuleUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    updates = body.model_dump(exclude_unset=True)
    async with rule_commit_locks([rule_id]):
        try:
            rule = await TranscriptCaptureService.update_rule(
                db, rule_id, current_user.id, updates
            )
        except TranscriptCaptureError as exc:
            return error_response(str(exc))

        if not rule:
            return error_response("采集规则不存在或无权访问")

        out = await TranscriptCaptureService.serialize_rule(db, current_user.id, rule)
        await db.commit()

    if rule.is_active:
        await add_capture_rule_job(rule)
    else:
        await remove_capture_rule_job(rule.id)

    return success_response(out.model_dump(), message="采集规则已更新")


@router.delete("/rules/{rule_id}")
async def delete_capture_rule(
    rule_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    async with rule_commit_locks([rule_id]):
        deleted = await TranscriptCaptureService.delete_rule(db, rule_id, current_user.id)
        if not deleted:
            return error_response("采集规则不存在或无权访问")
        await db.commit()
    await remove_capture_rule_job(rule_id)
    return success_response(message="采集规则及其历史实录已删除")


@router.post("/rules/{rule_id}/run-now")
async def run_capture_rule_now(
    rule_id: int,
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    """
    三段式短事务立即增量采集：Telethon 网络 I/O 期间零活跃 DB Session。
    """
    owner_user_id = await _resolve_active_admin_user_id(payload, db_factory)
    try:
        result = await TranscriptCaptureService.run_incremental_capture(
            db_factory,
            rule_id=rule_id,
            owner_user_id=owner_user_id,
            trigger_source="manual",
        )
    except TranscriptRuleBusyError as exc:
        return error_response(str(exc))

    if result is None:
        return error_response("采集规则不存在或无权访问")

    if result.status in {"error", "skipped_account", "skipped_group", "stale_discarded"} or (
        result.status == "flood_wait" and not result.partial
    ):
        return error_response(result.message, data=result.model_dump())

    return success_response(result.model_dump(), message=result.message)


@router.post("/rules/{rule_id}/backfill")
async def backfill_capture_rule(
    rule_id: int,
    body: TranscriptBackfillRequest,
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    """
    三段式短事务有界历史回溯：Telethon 网络 I/O 期间零活跃 DB Session。
    """
    owner_user_id = await _resolve_active_admin_user_id(payload, db_factory)
    try:
        result = await TranscriptCaptureService.run_backfill_capture(
            db_factory,
            rule_id=rule_id,
            owner_user_id=owner_user_id,
            mode=body.mode,
            hours=body.hours,
            limit=body.limit,
        )
    except TranscriptRuleBusyError as exc:
        return error_response(str(exc))

    if result is None:
        return error_response("采集规则不存在或无权访问")

    if result.status in {"error", "skipped_account", "skipped_group", "stale_discarded"} or (
        result.status == "flood_wait" and not result.partial
    ):
        return error_response(result.message, data=result.model_dump())

    return success_response(result.model_dump(), message=result.message)


@router.get("/messages")
async def list_capture_messages(
    rule_id: Optional[int] = Query(default=None, ge=1),
    keyword: Optional[str] = Query(default=None, max_length=200),
    bot_only: Optional[bool] = Query(default=None),
    start_time: Optional[datetime] = Query(default=None),
    end_time: Optional[datetime] = Query(default=None),
    order: Literal["asc", "desc"] = Query(default="desc"),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    if rule_id is not None:
        rule = await TranscriptCaptureService.get_rule(db, rule_id, current_user.id)
        if not rule:
            return error_response("采集规则不存在或无权访问")

    items, total = await TranscriptCaptureService.list_messages(
        db,
        current_user.id,
        rule_id=rule_id,
        keyword=keyword,
        bot_only=bot_only,
        start_time=start_time,
        end_time=end_time,
        order=order,
        skip=skip,
        limit=limit,
    )
    return success_response(
        TranscriptMessageListResponse(
            items=items,
            total=total,
            app_timezone=str(get_app_timezone()),
        ).model_dump()
    )


@router.post("/messages/clear")
async def clear_capture_messages(
    body: TranscriptClearRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        deleted_count = await TranscriptCaptureService.clear_messages(
            db,
            current_user.id,
            rule_id=body.rule_id,
            keyword=body.keyword,
            bot_only=body.bot_only,
            start_time=body.start_time,
            end_time=body.end_time,
        )
        await db.commit()
    except TranscriptCaptureError as exc:
        return error_response(str(exc))

    return success_response(
        {"deleted_count": deleted_count},
        message=f"已清空 {deleted_count} 条实录消息",
    )


@router.get("/messages/export")
async def export_capture_messages(
    format: Literal["markdown", "json"] = Query(default="markdown"),
    anonymize_players: bool = Query(default=False),
    rule_id: Optional[int] = Query(default=None, ge=1),
    keyword: Optional[str] = Query(default=None, max_length=200),
    bot_only: Optional[bool] = Query(default=None),
    start_time: Optional[datetime] = Query(default=None),
    end_time: Optional[datetime] = Query(default=None),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        content, media_type, filename = await TranscriptCaptureService.export_messages(
            db,
            current_user.id,
            export_format=format,
            anonymize_players=anonymize_players,
            rule_id=rule_id,
            keyword=keyword,
            bot_only=bot_only,
            start_time=start_time,
            end_time=end_time,
        )
    except (TranscriptExportLimitError, TranscriptCaptureError) as exc:
        return error_response(str(exc))

    return Response(
        content=content.encode("utf-8"),
        media_type=media_type,
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Content-Type-Options": "nosniff",
        },
    )
