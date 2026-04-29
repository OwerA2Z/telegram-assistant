from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.bot_reply import (
    BotReplyRuleCreate,
    BotReplyRuleListResponse,
    BotReplyRuleOut,
    BotReplyRuleUpdate,
)
from app.services.bot_reply_service import BotReplyService
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/bot-replies", tags=["Bot Replies"])


@router.get("")
async def list_rules(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await BotReplyService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
    )
    total = await BotReplyService.count(db, owner_user_id=current_user.id)
    return success_response(
        BotReplyRuleListResponse(
            items=[BotReplyRuleOut.model_validate(r) for r in items],
            total=total,
        ).model_dump()
    )


@router.post("")
async def create_rule(
    body: BotReplyRuleCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    rule = await BotReplyService.create(db, current_user.id, **body.model_dump())
    fresh_rule = await BotReplyService.get_by_id(db, rule.id, current_user.id)
    return success_response(BotReplyRuleOut.model_validate(fresh_rule or rule).model_dump())


@router.get("/{rule_id}")
async def get_rule(
    rule_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    rule = await BotReplyService.get_by_id(db, rule_id, current_user.id)
    if not rule:
        return error_response("Rule not found")
    return success_response(BotReplyRuleOut.model_validate(rule).model_dump())


@router.put("/{rule_id}")
async def update_rule(
    rule_id: int,
    body: BotReplyRuleUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    rule = await BotReplyService.update(
        db, rule_id, current_user.id, **body.model_dump(exclude_none=True)
    )
    if not rule:
        return error_response("Rule not found")
    fresh_rule = await BotReplyService.get_by_id(db, rule.id, current_user.id)
    return success_response(BotReplyRuleOut.model_validate(fresh_rule or rule).model_dump())


@router.delete("/{rule_id}")
async def delete_rule(
    rule_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted = await BotReplyService.delete(db, rule_id, current_user.id)
    if not deleted:
        return error_response("Rule not found")
    return success_response(message="Rule deleted")
