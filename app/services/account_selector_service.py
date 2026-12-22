import json
import random
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.account import Account, AccountStatus
from app.models.account_exclusive_lock import AccountExclusiveLock


def parse_account_tags(account: Account) -> list[str]:
    try:
        tags = json.loads(account.tags_json or "[]")
        if isinstance(tags, list):
            return [str(t).strip() for t in tags if str(t).strip()]
    except (TypeError, ValueError):
        pass
    return []


def parse_account_custom_vars(account: Account) -> dict[str, str]:
    try:
        raw = json.loads(account.custom_vars_json or "{}")
        if isinstance(raw, dict):
            return {str(k): str(v) for k, v in raw.items()}
    except (TypeError, ValueError):
        pass
    return {}


class AccountSelectorService:
    """按 explicit 或 by_tags 规则在 owner_user_id 隔离范围内解析目标账号列表。"""

    @staticmethod
    def parse_selector(raw: Optional[str | dict[str, Any]]) -> Optional[dict[str, Any]]:
        if raw is None:
            return None
        if isinstance(raw, dict):
            return dict(raw)
        if isinstance(raw, str):
            raw_str = raw.strip()
            if not raw_str:
                return None
            parsed = json.loads(raw_str)
            if not isinstance(parsed, dict):
                raise ValueError("account_selector 必须为 JSON 对象")
            return parsed
        raise ValueError("不支持的 account_selector 类型")

    @staticmethod
    async def resolve(
        db: AsyncSession,
        owner_user_id: int,
        selector: dict[str, Any],
        *,
        exclude_account_ids: Optional[Iterable[int]] = None,
        enforce_active: bool = False,
        require_logged_in: bool = False,
    ) -> list[Account]:
        """
        解析满足条件的账号：
        - 严格按 owner_user_id 隔离；
        - only_active 默认 True；当 enforce_active=True（如实际发送/入队）时忽略 selector.only_active=False 强制校验 is_active==True；
        - only_idle=True 时排除当前持有未过期 AccountExclusiveLock 的账号。
        """
        if not isinstance(selector, dict):
            raise ValueError("selector 必须为字典")

        mode = str(selector.get("mode") or "by_tags").strip().lower()
        only_active = True if enforce_active else bool(selector.get("only_active", True))
        only_idle = bool(selector.get("only_idle", False))
        limit_val = selector.get("limit")
        limit = int(limit_val) if limit_val is not None else None
        raw_order = selector.get("selection_order")
        selection_order = str(raw_order).strip().lower() if raw_order else None
        excluded = {int(aid) for aid in (exclude_account_ids or [])}

        stmt = select(Account).where(Account.owner_user_id == owner_user_id)
        if only_active:
            stmt = stmt.where(Account.is_active.is_(True))
        if require_logged_in:
            stmt = stmt.where(Account.status == AccountStatus.ACTIVE)

        if only_idle:
            now = datetime.now(timezone.utc)
            has_active_lock = exists().where(
                AccountExclusiveLock.account_id == Account.id,
                AccountExclusiveLock.expires_at > now,
            )
            stmt = stmt.where(~has_active_lock)

        if mode == "explicit":
            raw_ids = selector.get("account_ids") or []
            # CR-C05：先保序去重再筛选与截断，杜绝 [2, 2] 重复入队或虚增 min_count
            explicit_ids = list(
                dict.fromkeys(int(aid) for aid in raw_ids if int(aid) not in excluded)
            )
            if not explicit_ids:
                return []
            stmt = stmt.where(Account.id.in_(explicit_ids))
            result = await db.execute(stmt)
            by_id = {acc.id: acc for acc in result.scalars().all()}
            ordered = [by_id[aid] for aid in explicit_ids if aid in by_id]
            # CR-C05：explicit 模式默认保留显式顺序；仅显式指定排序方式时才重排
            if selection_order == "id_asc":
                ordered.sort(key=lambda a: a.id)
            elif selection_order == "id_desc":
                ordered.sort(key=lambda a: a.id, reverse=True)
            elif selection_order == "random":
                random.shuffle(ordered)
            if limit is not None and limit >= 0:
                ordered = ordered[:limit]
            return ordered

        if mode != "by_tags":
            raise ValueError(f"不支持的账号选择模式: {mode}")

        if excluded:
            stmt = stmt.where(Account.id.not_in(excluded))

        if selection_order == "id_desc":
            stmt = stmt.order_by(Account.id.desc())
        else:
            stmt = stmt.order_by(Account.id.asc())

        result = await db.execute(stmt)
        candidates = list(result.scalars().all())

        required_tags = {str(t).strip() for t in (selector.get("required_tags") or []) if str(t).strip()}
        exclude_tags = {str(t).strip() for t in (selector.get("exclude_tags") or []) if str(t).strip()}

        matched: list[Account] = []
        for acc in candidates:
            acc_tags = set(parse_account_tags(acc))
            if required_tags and not required_tags.issubset(acc_tags):
                continue
            if exclude_tags and (acc_tags & exclude_tags):
                continue
            matched.append(acc)

        if selection_order == "random":
            random.shuffle(matched)

        if limit is not None and limit >= 0:
            matched = matched[:limit]

        return matched
