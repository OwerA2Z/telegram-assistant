import json
import random
from datetime import datetime, timezone
from typing import Any, Iterable, Literal, Optional

from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.account import Account, AccountStatus
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount


class TaskSetSelectorError(ValueError):
    """by_task_set 任务集合账号来源不可用（不存在/无权访问或已停用）。"""

    def __init__(
        self,
        message: str,
        *,
        task_set_id: int,
        reason: Literal["not_found_or_forbidden", "inactive"],
    ) -> None:
        super().__init__(message)
        self.task_set_id = task_set_id
        self.reason = reason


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
    """按 explicit、by_tags 或受控 by_task_set 规则在 owner_user_id 隔离范围内解析目标账号列表。"""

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
        allow_task_set: bool = False,
    ) -> list[Account]:
        """
        解析满足条件的账号：
        - 严格按 owner_user_id 隔离；
        - only_active 默认 True；当 enforce_active=True（如实际发送/入队）时忽略 selector.only_active=False 强制校验 is_active==True；
        - only_idle=True 时排除当前持有未过期 AccountExclusiveLock 的账号；
        - by_task_set 仅在 allow_task_set=True 时允许（D1：仅 Playbook 入口开放，Task 入口硬隔离）。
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

        if mode == "by_task_set":
            if not allow_task_set:
                raise ValueError("当前入口不支持 by_task_set 账号选择模式")
            raw_ts_id = selector.get("task_set_id")
            if type(raw_ts_id) is not int or raw_ts_id < 1:
                raise ValueError("by_task_set 模式必须指定正整数 task_set_id")
            task_set_id = raw_ts_id

            ts_res = await db.execute(
                select(TaskSet).where(
                    TaskSet.id == task_set_id,
                    TaskSet.owner_user_id == owner_user_id,
                )
            )
            task_set = ts_res.scalar_one_or_none()
            if not task_set:
                raise TaskSetSelectorError(
                    f"任务集合 #{task_set_id} 不存在或无权访问",
                    task_set_id=task_set_id,
                    reason="not_found_or_forbidden",
                )
            if not task_set.is_active:
                raise TaskSetSelectorError(
                    f"任务集合 '{task_set.name}' (#{task_set.id}) 已停用",
                    task_set_id=task_set.id,
                    reason="inactive",
                )

            ts_stmt = (
                select(Account)
                .join(TaskSetAccount, TaskSetAccount.account_id == Account.id)
                .where(
                    TaskSetAccount.task_set_id == task_set.id,
                    TaskSetAccount.is_active.is_(True),
                    TaskSetAccount.risk_paused.is_(False),
                    Account.owner_user_id == owner_user_id,
                    Account.risk_paused.is_(False),
                )
            )
            if only_active:
                ts_stmt = ts_stmt.where(Account.is_active.is_(True))
            if require_logged_in:
                ts_stmt = ts_stmt.where(Account.status == AccountStatus.ACTIVE)
            if only_idle:
                now = datetime.now(timezone.utc)
                has_active_lock = exists().where(
                    AccountExclusiveLock.account_id == Account.id,
                    AccountExclusiveLock.expires_at > now,
                )
                ts_stmt = ts_stmt.where(~has_active_lock)
            if excluded:
                ts_stmt = ts_stmt.where(Account.id.not_in(excluded))

            if selection_order == "id_asc":
                ts_stmt = ts_stmt.order_by(Account.id.asc())
            elif selection_order == "id_desc":
                ts_stmt = ts_stmt.order_by(Account.id.desc())
            else:
                ts_stmt = ts_stmt.order_by(TaskSetAccount.id.asc())

            ts_acc_res = await db.execute(ts_stmt)
            candidates = list(ts_acc_res.scalars().all())

            exclude_tags = {
                str(t).strip()
                for t in (selector.get("exclude_tags") or [])
                if str(t).strip()
            }
            if exclude_tags:
                matched = [
                    acc for acc in candidates if not (set(parse_account_tags(acc)) & exclude_tags)
                ]
            else:
                matched = candidates

            if selection_order == "random":
                random.shuffle(matched)
            if limit is not None and limit >= 0:
                matched = matched[:limit]
            return matched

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
