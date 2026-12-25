from typing import Any, Optional

from sqlalchemy import String, cast, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.group import Group
from app.models.task_set import TaskSet


class GroupReferencedByTaskSetError(ValueError):
    def __init__(self, referencing_sets: list[TaskSet]) -> None:
        self.referencing_sets = referencing_sets
        names = "、".join(f"#{ts.id} {ts.name}" for ts in referencing_sets)
        super().__init__(f"该群组正被任务集合引用（{names}），请先修改集合目标群组或删除相关集合后再删除群组")


class GroupService:

    @staticmethod
    def _apply_filters(stmt, owner_user_id: int, q: Optional[str] = None, is_active: Optional[bool] = None):
        stmt = stmt.where(Group.owner_user_id == owner_user_id)
        if is_active is not None:
            stmt = stmt.where(Group.is_active == is_active)
        if q is not None:
            cleaned = q.strip()
            if cleaned:
                pattern = f"%{cleaned}%"
                conditions = [
                    Group.name.ilike(pattern),
                    Group.username.ilike(pattern),
                    cast(Group.chat_id, String).ilike(pattern),
                ]
                stripped_at = cleaned.lstrip("@")
                if stripped_at and stripped_at != cleaned:
                    conditions.append(Group.username.ilike(f"%{stripped_at}%"))
                stmt = stmt.where(or_(*conditions))
        return stmt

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
    async def get_chat_id_map(
        db: AsyncSession,
        owner_user_id: int,
    ) -> dict[int, tuple[int, str]]:
        result = await db.execute(
            select(Group.id, Group.chat_id, Group.name)
            .where(Group.owner_user_id == owner_user_id, Group.chat_id.is_not(None))
            .order_by(Group.id.asc())
        )
        mapping: dict[int, tuple[int, str]] = {}
        for gid, cid, gname in result.all():
            if cid is not None and int(cid) not in mapping:
                mapping[int(cid)] = (int(gid), str(gname))
        return mapping

    @staticmethod
    async def batch_import_skip_existing(
        db: AsyncSession,
        owner_user_id: int,
        items: list[dict[str, Any]],
    ) -> tuple[list[Group], list[int]]:
        """
        需在 owner_write_guard(db, owner_user_id, scope="group_batch_import") 内调用：
        锁内重查当前 owner 已有 chat_id，已存在跳过且绝不覆写本地别名或论坛主题链接。
        """
        existing_rows = await db.execute(
            select(Group.chat_id).where(
                Group.owner_user_id == owner_user_id,
                Group.chat_id.is_not(None),
            )
        )
        existing_chat_ids: set[int] = {
            int(cid) for cid in existing_rows.scalars().all() if cid is not None
        }

        created: list[Group] = []
        skipped_chat_ids: list[int] = []
        seen_in_batch: set[int] = set()

        for item in items:
            cid = int(item["chat_id"])
            if cid in existing_chat_ids or cid in seen_in_batch:
                skipped_chat_ids.append(cid)
                continue
            seen_in_batch.add(cid)
            group = Group(
                owner_user_id=owner_user_id,
                name=str(item["name"]),
                chat_id=cid,
                username=item.get("username"),
                invite_link=item.get("invite_link"),
            )
            db.add(group)
            created.append(group)

        if created:
            await db.flush()
        return created, skipped_chat_ids

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 100,
        q: Optional[str] = None,
        is_active: Optional[bool] = None,
    ) -> list[Group]:
        stmt = GroupService._apply_filters(select(Group), owner_user_id, q=q, is_active=is_active)
        result = await db.execute(
            stmt.offset(skip).limit(limit).order_by(Group.id.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: int,
        q: Optional[str] = None,
        is_active: Optional[bool] = None,
    ) -> int:
        stmt = GroupService._apply_filters(
            select(func.count(Group.id)), owner_user_id, q=q, is_active=is_active
        )
        result = await db.execute(stmt)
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
    async def get_referencing_task_sets(
        db: AsyncSession,
        group_id: int,
        owner_user_id: int,
    ) -> list[TaskSet]:
        result = await db.execute(
            select(TaskSet)
            .where(
                TaskSet.group_id == group_id,
                TaskSet.owner_user_id == owner_user_id,
            )
            .order_by(TaskSet.id.asc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def delete(db: AsyncSession, group_id: int, owner_user_id: int) -> bool:
        group = await GroupService.get_by_id(db, group_id, owner_user_id)
        if not group:
            return False
        referencing = await GroupService.get_referencing_task_sets(
            db, group_id, owner_user_id
        )
        if referencing:
            raise GroupReferencedByTaskSetError(referencing)
        # D05：松耦合停用并置空关联实录采集规则及历史实录的群组外键，完整保留历史实录
        from app.services.transcript_capture_service import TranscriptCaptureService

        await TranscriptCaptureService.detach_deleted_group(
            db, group.id, owner_user_id
        )
        await db.delete(group)
        await db.flush()
        return True
