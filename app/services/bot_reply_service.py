import re
from typing import Optional

from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.bot_reply_rule import BotReplyRule, ChatType, MatchType


class BotReplyService:

    @staticmethod
    async def create(db: AsyncSession, owner_user_id: int, **kwargs) -> BotReplyRule:
        kwargs["owner_user_id"] = owner_user_id
        rule = BotReplyRule(**kwargs)
        db.add(rule)
        await db.flush()
        return rule

    @staticmethod
    async def get_by_id(
        db: AsyncSession,
        rule_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[BotReplyRule]:
        stmt = select(BotReplyRule).where(BotReplyRule.id == rule_id)
        if owner_user_id is not None:
            stmt = stmt.where(BotReplyRule.owner_user_id == owner_user_id)
        result = await db.execute(stmt)
        return result.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        skip: int = 0,
        limit: int = 100,
        is_active: Optional[bool] = None,
    ) -> list[BotReplyRule]:
        stmt = select(BotReplyRule)
        if owner_user_id is not None:
            stmt = stmt.where(BotReplyRule.owner_user_id == owner_user_id)
        if is_active is not None:
            stmt = stmt.where(BotReplyRule.is_active == is_active)
        stmt = stmt.order_by(BotReplyRule.priority.desc(), BotReplyRule.id.desc())
        stmt = stmt.offset(skip).limit(limit)
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        is_active: Optional[bool] = None,
    ) -> int:
        stmt = select(func.count(BotReplyRule.id))
        if owner_user_id is not None:
            stmt = stmt.where(BotReplyRule.owner_user_id == owner_user_id)
        if is_active is not None:
            stmt = stmt.where(BotReplyRule.is_active == is_active)
        result = await db.execute(stmt)
        return result.scalar() or 0

    @staticmethod
    async def update(
        db: AsyncSession, rule_id: int, owner_user_id: int, **kwargs
    ) -> Optional[BotReplyRule]:
        rule = await BotReplyService.get_by_id(db, rule_id, owner_user_id)
        if not rule:
            return None
        for key, value in kwargs.items():
            if hasattr(rule, key):
                setattr(rule, key, value)
        await db.flush()
        return rule

    @staticmethod
    async def delete(db: AsyncSession, rule_id: int, owner_user_id: int) -> bool:
        rule = await BotReplyService.get_by_id(db, rule_id, owner_user_id)
        if not rule:
            return False
        await db.delete(rule)
        await db.flush()
        return True

    @staticmethod
    async def match_rules(
        db: AsyncSession,
        owner_user_id: int,
        text: str,
        chat_type: str = ChatType.BOTH,
    ) -> Optional[BotReplyRule]:
        rules = await BotReplyService.get_all(
            db,
            owner_user_id=owner_user_id,
            is_active=True,
        )

        for rule in rules:
            if rule.chat_type != ChatType.BOTH and rule.chat_type != chat_type:
                continue

            if BotReplyService._match(rule.match_type, rule.keyword, text):
                return rule

        return None

    @staticmethod
    def _match(match_type: str, keyword: str, text: str) -> bool:
        if match_type == MatchType.EXACT:
            return text.strip().lower() == keyword.strip().lower()
        elif match_type == MatchType.CONTAINS:
            return keyword.strip().lower() in text.strip().lower()
        elif match_type == MatchType.REGEX:
            try:
                return bool(re.search(keyword, text, re.IGNORECASE))
            except re.error:
                return False
        return False

    @staticmethod
    def get_active_rules_cached():
        """Synchronous helper for bot handlers - to be populated by the poller."""
        return BotReplyService._cached_rules

    _cached_rules: list[BotReplyRule] = []
