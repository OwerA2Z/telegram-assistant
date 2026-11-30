from typing import Optional

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.group import Group


class GroupService:

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        name: str,
        chat_id: Optional[int] = None,
        username: Optional[str] = None,
        invite_link: Optional[str] = None,
    ) -> Group:
        group = Group(
            owner_user_id=owner_user_id,
            name=name,
            chat_id=chat_id,
            username=username,
            invite_link=invite_link,
        )
        db.add(group)
        await db.flush()
        return group

    @staticmethod
    async def get_by_id(
        db: AsyncSession,
        group_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[Group]:
        stmt = select(Group).where(Group.id == group_id)
        if owner_user_id is not None:
            stmt = stmt.where(Group.owner_user_id == owner_user_id)
        result = await db.execute(stmt)
        return result.scalar_one_or_none()

    @staticmethod
    async def get_by_chat_id(
        db: AsyncSession,
        chat_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[Group]:
        stmt = select(Group).where(Group.chat_id == chat_id)
        if owner_user_id is not None:
            stmt = stmt.where(Group.owner_user_id == owner_user_id)
        result = await db.execute(stmt)
        return result.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 100,
    ) -> list[Group]:
        result = await db.execute(
            select(Group)
            .where(Group.owner_user_id == owner_user_id)
            .offset(skip)
            .limit(limit)
            .order_by(Group.id.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def count(db: AsyncSession, owner_user_id: int) -> int:
        result = await db.execute(
            select(func.count(Group.id)).where(Group.owner_user_id == owner_user_id)
        )
        return result.scalar() or 0

    @staticmethod
    async def update(
        db: AsyncSession,
        group_id: int,
        owner_user_id: int,
        **kwargs,
    ) -> Optional[Group]:
        group = await GroupService.get_by_id(db, group_id, owner_user_id)
        if not group:
            return None
        for key, value in kwargs.items():
            if hasattr(group, key):
                setattr(group, key, value)
        await db.flush()
        return group

    @staticmethod
    async def delete(db: AsyncSession, group_id: int, owner_user_id: int) -> bool:
        group = await GroupService.get_by_id(db, group_id, owner_user_id)
        if not group:
            return False
        await db.delete(group)
        await db.flush()
        return True
