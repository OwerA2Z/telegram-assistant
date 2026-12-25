from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import re
import weakref
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional

from loguru import logger
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.account import Account, AccountStatus
from app.models.group import Group
from app.models.transcript_capture import TranscriptCaptureRule, TranscriptMessage
from app.schemas.transcript_capture import (
    TranscriptCaptureRuleOut,
    TranscriptCaptureRunResult,
    TranscriptMessageOut,
)
from app.services.system_setting_service import (
    TelegramApiCredentialError,
    TelegramApiDecryptError,
)
from app.services.template_renderer import get_app_timezone
from app.services.transcript_capture_client import (
    GroupTargetSnapshot,
    RawCapturedMessage,
    TranscriptCaptureClient,
    TranscriptCaptureClientError,
    TranscriptFetchBatch,
    transcript_capture_client,
)

MAX_EXPORT_MESSAGES = 5000
MAX_ERROR_TEXT_LEN = 500
RECENT_KNOWN_IDS_LIMIT = 500
BOT_RENEWAL_CAP_SECONDS = 300

_KEYWORD_SPLIT_RE = re.compile(r"[\r\n,，;；]+")
_rule_locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
    weakref.WeakKeyDictionary()
)
_rule_commit_locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[int, asyncio.Lock]]" = (
    weakref.WeakKeyDictionary()
)


class TranscriptCaptureError(Exception):
    """通用采集业务错误。"""


class TranscriptRuleBusyError(TranscriptCaptureError):
    """同规则并发采集冲突。"""


class TranscriptExportLimitError(TranscriptCaptureError):
    """导出条数超过单次硬上限。"""


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _truncate_error(msg: Optional[str]) -> Optional[str]:
    if not msg:
        return None
    cleaned = str(msg).strip()
    if not cleaned:
        return None
    if len(cleaned) <= MAX_ERROR_TEXT_LEN:
        return cleaned
    return cleaned[: MAX_ERROR_TEXT_LEN - 3] + "..."


def _escape_like_literal(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _get_rule_lock(rule_id: int) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    bucket = _rule_locks.get(loop)
    if bucket is None:
        bucket = {}
        _rule_locks[loop] = bucket
    lock = bucket.get(rule_id)
    if lock is None:
        lock = asyncio.Lock()
        bucket[rule_id] = lock
    return lock


def _get_rule_commit_lock(rule_id: int) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    bucket = _rule_commit_locks.get(loop)
    if bucket is None:
        bucket = {}
        _rule_commit_locks[loop] = bucket
    lock = bucket.get(rule_id)
    if lock is None:
        lock = asyncio.Lock()
        bucket[rule_id] = lock
    return lock


@asynccontextmanager
async def rule_commit_locks(rule_ids: Iterable[int]):
    """
    CR-03：仅包裹短 DB 事务（绝不跨 Telethon 网络 I/O），按 rule_id 升序串行化
    规则编辑/删除/解绑与采集短事务 TX2 落库，防止旧回包写回已变更/已删除规则。
    """
    sorted_ids = sorted({int(rid) for rid in rule_ids if rid is not None})
    acquired: list[asyncio.Lock] = []
    try:
        for rid in sorted_ids:
            lock = _get_rule_commit_lock(rid)
            await lock.acquire()
            acquired.append(lock)
        yield
    finally:
        for lock in reversed(acquired):
            lock.release()


def parse_keywords(keywords_text: Optional[str]) -> list[str]:
    if not keywords_text:
        return []
    parts = [p.strip() for p in _KEYWORD_SPLIT_RE.split(str(keywords_text)) if p.strip()]
    seen: set[str] = set()
    result: list[str] = []
    for kw in parts:
        key = kw.lower()
        if key not in seen:
            seen.add(key)
            result.append(kw)
    return result


@dataclass
class FilteredMessage:
    raw: RawCapturedMessage
    match_reason: str


def filter_messages_with_context(
    messages: list[RawCapturedMessage],
    *,
    keywords: list[str],
    context_before_count: int,
    context_after_seconds: int,
    initial_window_until: Optional[datetime] = None,
    known_message_ids: Optional[set[int]] = None,
) -> tuple[list[FilteredMessage], Optional[datetime]]:
    """
    双模式只读过滤与上下文保留算法（D01 / RISK-03）：
    - keywords 为空：全量模式，所有消息标 match_reason='all'；
    - keywords 非空：命中即向前保留 context_before_count 条，向后维持 context_after_seconds 秒窗口
      （窗口内目标 Bot 互动自动续期 min(context_after_seconds, 300) 秒），
      并正向 + 反向递归追踪 reply_to_msg_id 引用链。
    """
    ordered = sorted(messages, key=lambda m: m.telegram_message_id)
    if not ordered:
        return [], _as_utc(initial_window_until)

    if not keywords:
        return (
            [FilteredMessage(raw=m, match_reason="all") for m in ordered],
            _as_utc(initial_window_until),
        )

    lower_keywords = [kw.lower() for kw in keywords]
    known_ids = set(known_message_ids or ())
    kept_reasons: dict[int, str] = {}
    by_id: dict[int, RawCapturedMessage] = {m.telegram_message_id: m for m in ordered}
    active_until = _as_utc(initial_window_until)
    renewal_seconds = min(int(context_after_seconds), BOT_RENEWAL_CAP_SECONDS)

    for idx, msg in enumerate(ordered):
        msg_dt = _as_utc(msg.message_date) or datetime.now(timezone.utc)
        lower_text = (msg.text_content or "").lower()
        is_hit = bool(lower_text) and any(kw in lower_text for kw in lower_keywords)

        if is_hit:
            kept_reasons[msg.telegram_message_id] = "keyword_hit"
            start_idx = max(0, idx - max(0, int(context_before_count)))
            for prev_idx in range(start_idx, idx):
                prev_id = ordered[prev_idx].telegram_message_id
                if prev_id not in kept_reasons:
                    kept_reasons[prev_id] = "context_before"
            candidate_until = msg_dt + timedelta(seconds=int(context_after_seconds))
            if active_until is None or candidate_until > active_until:
                active_until = candidate_until
            continue

        if active_until is not None and msg_dt <= active_until:
            if msg.telegram_message_id not in kept_reasons:
                kept_reasons[msg.telegram_message_id] = "context_window"
            if msg.is_bot_message:
                renewed_until = msg_dt + timedelta(seconds=renewal_seconds)
                if renewed_until > active_until:
                    active_until = renewed_until
            continue

        if msg.reply_to_msg_id is not None and (
            msg.reply_to_msg_id in kept_reasons or msg.reply_to_msg_id in known_ids
        ):
            if msg.telegram_message_id not in kept_reasons:
                kept_reasons[msg.telegram_message_id] = "reply_chain"

    changed = True
    while changed:
        changed = False
        for mid in list(kept_reasons.keys()):
            msg = by_id.get(mid)
            if msg is not None and msg.reply_to_msg_id is not None:
                parent_id = msg.reply_to_msg_id
                if parent_id in by_id and parent_id not in kept_reasons:
                    kept_reasons[parent_id] = "reply_parent"
                    changed = True
        for msg in ordered:
            if msg.telegram_message_id not in kept_reasons and msg.reply_to_msg_id is not None:
                if msg.reply_to_msg_id in kept_reasons or msg.reply_to_msg_id in known_ids:
                    kept_reasons[msg.telegram_message_id] = "reply_chain"
                    changed = True

    filtered = [
        FilteredMessage(raw=m, match_reason=kept_reasons[m.telegram_message_id])
        for m in ordered
        if m.telegram_message_id in kept_reasons
    ]
    return filtered, active_until


@dataclass
class _RuleExecutionSnapshot:
    rule_id: int
    owner_user_id: int
    name: str
    is_active: bool
    account_id: Optional[int]
    encrypted_session: Optional[str]
    group_snapshot: Optional[GroupTargetSnapshot]
    bot_identifier: Optional[str]
    keywords_text: Optional[str]
    context_before_count: int
    context_after_seconds: int
    last_message_id: Optional[int]
    window_active_until: Optional[datetime]
    cooldown_until: Optional[datetime]
    known_message_ids: set[int]
    skip_status: Optional[str] = None
    skip_message: Optional[str] = None


class TranscriptCaptureService:
    # -------------------- 规则 CRUD --------------------

    @staticmethod
    async def list_rules(
        db: AsyncSession,
        owner_user_id: int,
        *,
        skip: int = 0,
        limit: int = 50,
    ) -> tuple[list[TranscriptCaptureRuleOut], int]:
        total = (
            await db.execute(
                select(func.count(TranscriptCaptureRule.id)).where(
                    TranscriptCaptureRule.owner_user_id == owner_user_id
                )
            )
        ).scalar_one()

        rules = list(
            (
                await db.execute(
                    select(TranscriptCaptureRule)
                    .where(TranscriptCaptureRule.owner_user_id == owner_user_id)
                    .order_by(TranscriptCaptureRule.id.desc())
                    .offset(skip)
                    .limit(limit)
                )
            )
            .scalars()
            .all()
        )
        items = await TranscriptCaptureService._serialize_rules(db, owner_user_id, rules)
        return items, int(total or 0)

    @staticmethod
    async def get_rule(
        db: AsyncSession,
        rule_id: int,
        owner_user_id: int,
    ) -> Optional[TranscriptCaptureRule]:
        res = await db.execute(
            select(TranscriptCaptureRule).where(
                TranscriptCaptureRule.id == rule_id,
                TranscriptCaptureRule.owner_user_id == owner_user_id,
            )
        )
        return res.scalar_one_or_none()

    @staticmethod
    async def _serialize_rules(
        db: AsyncSession,
        owner_user_id: int,
        rules: list[TranscriptCaptureRule],
    ) -> list[TranscriptCaptureRuleOut]:
        if not rules:
            return []

        account_ids = {r.account_id for r in rules if r.account_id is not None}
        group_ids = {r.group_id for r in rules if r.group_id is not None}
        rule_ids = [r.id for r in rules]

        account_map: dict[int, Account] = {}
        if account_ids:
            acc_rows = (
                await db.execute(
                    select(Account).where(
                        Account.id.in_(account_ids),
                        Account.owner_user_id == owner_user_id,
                    )
                )
            ).scalars().all()
            account_map = {a.id: a for a in acc_rows}

        group_map: dict[int, Group] = {}
        if group_ids:
            grp_rows = (
                await db.execute(
                    select(Group).where(
                        Group.id.in_(group_ids),
                        Group.owner_user_id == owner_user_id,
                    )
                )
            ).scalars().all()
            group_map = {g.id: g for g in grp_rows}

        count_rows = (
            await db.execute(
                select(
                    TranscriptMessage.rule_id,
                    func.count(TranscriptMessage.id),
                )
                .where(
                    TranscriptMessage.owner_user_id == owner_user_id,
                    TranscriptMessage.rule_id.in_(rule_ids),
                )
                .group_by(TranscriptMessage.rule_id)
            )
        ).all()
        count_map = {int(rid): int(cnt) for rid, cnt in count_rows}

        result: list[TranscriptCaptureRuleOut] = []
        for rule in rules:
            acc = account_map.get(rule.account_id) if rule.account_id is not None else None
            grp = group_map.get(rule.group_id) if rule.group_id is not None else None
            msg_count = count_map.get(rule.id, 0)
            result.append(
                TranscriptCaptureRuleOut(
                    id=rule.id,
                    name=rule.name,
                    account_id=rule.account_id,
                    account_name=acc.name if acc else None,
                    account_is_active=acc.is_active if acc else None,
                    account_risk_paused=bool(acc.risk_paused) if acc else None,
                    group_id=rule.group_id,
                    group_name=grp.name if grp else rule.group_name_snapshot,
                    group_name_snapshot=rule.group_name_snapshot,
                    group_is_active=grp.is_active if grp else None,
                    bot_identifier=rule.bot_identifier,
                    keywords_text=rule.keywords_text,
                    context_before_count=rule.context_before_count,
                    context_after_seconds=rule.context_after_seconds,
                    interval_seconds=rule.interval_seconds,
                    retention_days=rule.retention_days,
                    is_active=rule.is_active,
                    last_message_id=rule.last_message_id,
                    window_active_until=_as_utc(rule.window_active_until),
                    cooldown_until=_as_utc(rule.cooldown_until),
                    last_run_at=_as_utc(rule.last_run_at),
                    last_success_at=_as_utc(rule.last_success_at),
                    last_status=rule.last_status,
                    last_error=rule.last_error,
                    total_captured=msg_count,
                    message_count=msg_count,
                    created_at=_as_utc(rule.created_at),
                    updated_at=_as_utc(rule.updated_at),
                )
            )
        return result

    @staticmethod
    async def serialize_rule(
        db: AsyncSession,
        owner_user_id: int,
        rule: TranscriptCaptureRule,
    ) -> TranscriptCaptureRuleOut:
        return (await TranscriptCaptureService._serialize_rules(db, owner_user_id, [rule]))[0]

    @staticmethod
    async def create_rule(
        db: AsyncSession,
        owner_user_id: int,
        *,
        name: str,
        account_id: int,
        group_id: int,
        bot_identifier: Optional[str] = None,
        keywords_text: Optional[str] = None,
        context_before_count: int = 10,
        context_after_seconds: int = 600,
        interval_seconds: int = 60,
        retention_days: int = 30,
        is_active: bool = True,
    ) -> TranscriptCaptureRule:
        account = (
            await db.execute(
                select(Account).where(
                    Account.id == account_id,
                    Account.owner_user_id == owner_user_id,
                )
            )
        ).scalar_one_or_none()
        if not account:
            raise TranscriptCaptureError("所选观察账号不存在或无权访问")

        group = (
            await db.execute(
                select(Group).where(
                    Group.id == group_id,
                    Group.owner_user_id == owner_user_id,
                )
            )
        ).scalar_one_or_none()
        if not group:
            raise TranscriptCaptureError("所选目标群组不存在或无权访问")

        rule = TranscriptCaptureRule(
            owner_user_id=owner_user_id,
            name=name,
            account_id=account.id,
            group_id=group.id,
            group_name_snapshot=group.name,
            bot_identifier=bot_identifier,
            keywords_text=keywords_text,
            context_before_count=context_before_count,
            context_after_seconds=context_after_seconds,
            interval_seconds=interval_seconds,
            retention_days=retention_days,
            is_active=is_active,
            last_status="idle",
        )
        db.add(rule)
        await db.flush()
        await db.refresh(rule)
        return rule

    @staticmethod
    async def update_rule(
        db: AsyncSession,
        rule_id: int,
        owner_user_id: int,
        updates: dict[str, Any],
    ) -> Optional[TranscriptCaptureRule]:
        rule = await TranscriptCaptureService.get_rule(db, rule_id, owner_user_id)
        if not rule:
            return None

        merged_account_id = (
            updates["account_id"] if "account_id" in updates else rule.account_id
        )
        merged_group_id = (
            updates["group_id"] if "group_id" in updates else rule.group_id
        )
        merged_is_active = (
            bool(updates["is_active"]) if "is_active" in updates else bool(rule.is_active)
        )

        if "account_id" in updates and merged_account_id is not None:
            account = (
                await db.execute(
                    select(Account).where(
                        Account.id == merged_account_id,
                        Account.owner_user_id == owner_user_id,
                    )
                )
            ).scalar_one_or_none()
            if not account:
                raise TranscriptCaptureError("所选观察账号不存在或无权访问")

        new_group: Optional[Group] = None
        if "group_id" in updates and merged_group_id is not None:
            new_group = (
                await db.execute(
                    select(Group).where(
                        Group.id == merged_group_id,
                        Group.owner_user_id == owner_user_id,
                    )
                )
            ).scalar_one_or_none()
            if not new_group:
                raise TranscriptCaptureError("所选目标群组不存在或无权访问")

        if merged_is_active and (merged_account_id is None or merged_group_id is None):
            raise TranscriptCaptureError(
                "该规则缺少有效的观察账号或目标群组，请先重新绑定后再启用"
            )

        # CR-02：换群或删群后重绑至其他群时，若存在历史实录则禁止跨群复用同一 rule_id（避免消息 ID 与引用串群）
        old_group_id = rule.group_id
        group_changed = (
            new_group is not None and (old_group_id is None or old_group_id != new_group.id)
        )
        if group_changed:
            existing_msg_count = int(
                (
                    await db.execute(
                        select(func.count(TranscriptMessage.id)).where(
                            TranscriptMessage.rule_id == rule.id,
                            TranscriptMessage.owner_user_id == owner_user_id,
                        )
                    )
                ).scalar_one()
                or 0
            )
            if existing_msg_count > 0:
                raise TranscriptCaptureError(
                    "该规则已存在历史实录，为避免不同群消息 ID 与引用关系冲突，禁止直接更换目标群组；请新建采集规则，或先清空该规则历史实录后再重绑"
                )

        for key in (
            "name",
            "account_id",
            "group_id",
            "bot_identifier",
            "keywords_text",
            "context_before_count",
            "context_after_seconds",
            "interval_seconds",
            "retention_days",
            "is_active",
        ):
            if key in updates:
                setattr(rule, key, updates[key])

        if new_group is not None:
            rule.group_name_snapshot = new_group.name
            if group_changed:
                # 允许重绑（无历史实录）时必须重置源相关游标、窗口与冷却状态
                rule.last_message_id = None
                rule.window_active_until = None
                rule.cooldown_until = None
                rule.last_status = "idle"
                rule.last_error = None

        if rule.last_status == "paused_deleted_ref" and rule.account_id and rule.group_id:
            rule.last_status = "idle"
            rule.last_error = None

        await db.flush()
        await db.refresh(rule)
        return rule

    @staticmethod
    async def delete_rule(
        db: AsyncSession,
        rule_id: int,
        owner_user_id: int,
    ) -> bool:
        rule = await TranscriptCaptureService.get_rule(db, rule_id, owner_user_id)
        if not rule:
            return False
        await db.execute(
            delete(TranscriptMessage).where(
                TranscriptMessage.rule_id == rule.id,
                TranscriptMessage.owner_user_id == owner_user_id,
            )
        )
        await db.delete(rule)
        await db.flush()
        return True

    # -------------------- 删号/删群松耦合解绑（D05 / AC11） --------------------

    @staticmethod
    async def get_rule_ids_by_account(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
    ) -> list[int]:
        rows = (
            await db.execute(
                select(TranscriptCaptureRule.id).where(
                    TranscriptCaptureRule.account_id == account_id,
                    TranscriptCaptureRule.owner_user_id == owner_user_id,
                )
            )
        ).scalars().all()
        return [int(rid) for rid in rows]

    @staticmethod
    async def get_rule_ids_by_group(
        db: AsyncSession,
        group_id: int,
        owner_user_id: int,
    ) -> list[int]:
        rows = (
            await db.execute(
                select(TranscriptCaptureRule.id).where(
                    TranscriptCaptureRule.group_id == group_id,
                    TranscriptCaptureRule.owner_user_id == owner_user_id,
                )
            )
        ).scalars().all()
        return [int(rid) for rid in rows]

    @staticmethod
    async def detach_deleted_account(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
    ) -> list[int]:
        rule_ids = await TranscriptCaptureService.get_rule_ids_by_account(
            db, account_id, owner_user_id
        )
        if not rule_ids:
            return []
        await db.execute(
            update(TranscriptCaptureRule)
            .where(
                TranscriptCaptureRule.id.in_(rule_ids),
                TranscriptCaptureRule.owner_user_id == owner_user_id,
            )
            .values(
                is_active=False,
                account_id=None,
                last_status="paused_deleted_ref",
                last_error="关联观察账号已删除，采集规则已自动停用（历史实录已保留）",
            )
        )
        await db.flush()
        return rule_ids

    @staticmethod
    async def detach_deleted_group(
        db: AsyncSession,
        group_id: int,
        owner_user_id: int,
    ) -> list[int]:
        rule_ids = await TranscriptCaptureService.get_rule_ids_by_group(
            db, group_id, owner_user_id
        )
        if rule_ids:
            await db.execute(
                update(TranscriptCaptureRule)
                .where(
                    TranscriptCaptureRule.id.in_(rule_ids),
                    TranscriptCaptureRule.owner_user_id == owner_user_id,
                )
                .values(
                    is_active=False,
                    group_id=None,
                    last_status="paused_deleted_ref",
                    last_error="关联目标群组已删除，采集规则已自动停用（历史实录已保留）",
                )
            )
        await db.execute(
            update(TranscriptMessage)
            .where(
                TranscriptMessage.group_id == group_id,
                TranscriptMessage.owner_user_id == owner_user_id,
            )
            .values(group_id=None)
        )
        await db.flush()
        return rule_ids

    # -------------------- 三段式短事务采集执行（增量 / 回溯） --------------------

    @staticmethod
    async def _load_execution_snapshot(
        db_factory,
        *,
        rule_id: int,
        owner_user_id: Optional[int],
        respect_cooldown: bool,
        require_active: bool,
    ) -> Optional[_RuleExecutionSnapshot]:
        """
        短事务 1：校验权限、规则/账号/群组状态并读取纯值快照，随后立即关闭 DB Session。
        """
        now = datetime.now(timezone.utc)
        async with db_factory() as db:
            stmt = select(TranscriptCaptureRule).where(TranscriptCaptureRule.id == rule_id)
            if owner_user_id is not None:
                stmt = stmt.where(TranscriptCaptureRule.owner_user_id == owner_user_id)
            rule = (await db.execute(stmt)).scalar_one_or_none()
            if not rule:
                return None

            if require_active and not rule.is_active:
                return _RuleExecutionSnapshot(
                    rule_id=rule.id,
                    owner_user_id=rule.owner_user_id,
                    name=rule.name,
                    is_active=False,
                    account_id=rule.account_id,
                    encrypted_session=None,
                    group_snapshot=None,
                    bot_identifier=rule.bot_identifier,
                    keywords_text=rule.keywords_text,
                    context_before_count=rule.context_before_count,
                    context_after_seconds=rule.context_after_seconds,
                    last_message_id=rule.last_message_id,
                    window_active_until=_as_utc(rule.window_active_until),
                    cooldown_until=_as_utc(rule.cooldown_until),
                    known_message_ids=set(),
                    skip_status="skipped_inactive",
                    skip_message="采集规则已停用，跳过执行",
                )

            cooldown_until = _as_utc(rule.cooldown_until)
            if respect_cooldown and cooldown_until is not None and cooldown_until > now:
                remaining_sec = max(1, int((cooldown_until - now).total_seconds()))
                return _RuleExecutionSnapshot(
                    rule_id=rule.id,
                    owner_user_id=rule.owner_user_id,
                    name=rule.name,
                    is_active=rule.is_active,
                    account_id=rule.account_id,
                    encrypted_session=None,
                    group_snapshot=None,
                    bot_identifier=rule.bot_identifier,
                    keywords_text=rule.keywords_text,
                    context_before_count=rule.context_before_count,
                    context_after_seconds=rule.context_after_seconds,
                    last_message_id=rule.last_message_id,
                    window_active_until=_as_utc(rule.window_active_until),
                    cooldown_until=cooldown_until,
                    known_message_ids=set(),
                    skip_status="flood_wait",
                    skip_message=f"Telegram 限流冷却中（剩余约 {remaining_sec} 秒），请冷却结束后再试",
                )

            skip_status: Optional[str] = None
            skip_message: Optional[str] = None
            encrypted_session: Optional[str] = None
            group_snapshot: Optional[GroupTargetSnapshot] = None

            if rule.account_id is None:
                skip_status = "skipped_account"
                skip_message = "未绑定观察账号，请先在规则中重新选择账号"
            else:
                acc = (
                    await db.execute(
                        select(Account).where(
                            Account.id == rule.account_id,
                            Account.owner_user_id == rule.owner_user_id,
                        )
                    )
                ).scalar_one_or_none()
                if not acc:
                    skip_status = "skipped_account"
                    skip_message = "关联观察账号不存在或已删除"
                elif not acc.is_active:
                    skip_status = "skipped_account"
                    skip_message = f"观察账号「{acc.name}」已停用，已自动跳过"
                elif acc.risk_paused:
                    skip_status = "skipped_account"
                    skip_message = f"观察账号「{acc.name}」处于风控暂停中，已自动跳过（不解除风控）"
                elif acc.status != AccountStatus.ACTIVE or not acc.session_data:
                    skip_status = "skipped_account"
                    skip_message = f"观察账号「{acc.name}」未登录或缺少有效会话"
                else:
                    encrypted_session = str(acc.session_data)

            if skip_status is None:
                if rule.group_id is None:
                    skip_status = "skipped_group"
                    skip_message = "未绑定目标群组，请先在规则中重新选择群组"
                else:
                    grp = (
                        await db.execute(
                            select(Group).where(
                                Group.id == rule.group_id,
                                Group.owner_user_id == rule.owner_user_id,
                            )
                        )
                    ).scalar_one_or_none()
                    if not grp:
                        skip_status = "skipped_group"
                        skip_message = "关联目标群组不存在或已删除"
                    elif not grp.is_active:
                        skip_status = "skipped_group"
                        skip_message = f"目标群组「{grp.name}」已停用，已自动跳过"
                    else:
                        group_snapshot = GroupTargetSnapshot(
                            id=grp.id,
                            name=grp.name,
                            chat_id=grp.chat_id,
                            username=grp.username,
                            invite_link=grp.invite_link,
                        )

            if skip_status is not None:
                rule.last_run_at = now
                rule.last_status = skip_status
                rule.last_error = _truncate_error(skip_message)
                await db.commit()
                return _RuleExecutionSnapshot(
                    rule_id=rule.id,
                    owner_user_id=rule.owner_user_id,
                    name=rule.name,
                    is_active=rule.is_active,
                    account_id=rule.account_id,
                    encrypted_session=None,
                    group_snapshot=None,
                    bot_identifier=rule.bot_identifier,
                    keywords_text=rule.keywords_text,
                    context_before_count=rule.context_before_count,
                    context_after_seconds=rule.context_after_seconds,
                    last_message_id=rule.last_message_id,
                    window_active_until=_as_utc(rule.window_active_until),
                    cooldown_until=cooldown_until,
                    known_message_ids=set(),
                    skip_status=skip_status,
                    skip_message=skip_message,
                )

            known_ids: set[int] = set()
            if parse_keywords(rule.keywords_text):
                recent_rows = (
                    await db.execute(
                        select(TranscriptMessage.telegram_message_id)
                        .where(
                            TranscriptMessage.rule_id == rule.id,
                            TranscriptMessage.owner_user_id == rule.owner_user_id,
                        )
                        .order_by(TranscriptMessage.telegram_message_id.desc())
                        .limit(RECENT_KNOWN_IDS_LIMIT)
                    )
                ).scalars().all()
                known_ids = {int(mid) for mid in recent_rows}

            return _RuleExecutionSnapshot(
                rule_id=rule.id,
                owner_user_id=rule.owner_user_id,
                name=rule.name,
                is_active=rule.is_active,
                account_id=rule.account_id,
                encrypted_session=encrypted_session,
                group_snapshot=group_snapshot,
                bot_identifier=rule.bot_identifier,
                keywords_text=rule.keywords_text,
                context_before_count=rule.context_before_count,
                context_after_seconds=rule.context_after_seconds,
                last_message_id=rule.last_message_id,
                window_active_until=_as_utc(rule.window_active_until),
                cooldown_until=cooldown_until,
                known_message_ids=known_ids,
            )

    @staticmethod
    async def _validate_rule_before_commit(
        db: AsyncSession,
        snap: _RuleExecutionSnapshot,
        *,
        trigger_source: str,
    ) -> tuple[Optional[TranscriptCaptureRule], Optional[str]]:
        """
        CR-03：短事务 TX2 落库前在同一事务内重查规则归属、账号/群组绑定及关键配置，
        防止慢网络 I/O 期间规则被编辑/停用/解绑/删除后旧回包写坏状态或产生孤儿实录。
        """
        stmt = select(TranscriptCaptureRule).where(
            TranscriptCaptureRule.id == snap.rule_id,
            TranscriptCaptureRule.owner_user_id == snap.owner_user_id,
        )
        dialect_name = db.bind.dialect.name if db.bind is not None else "sqlite"
        if dialect_name == "postgresql":
            stmt = stmt.with_for_update()
        rule = (await db.execute(stmt)).scalar_one_or_none()
        if rule is None:
            return None, "采集期间规则已被删除，本次拉取结果已安全丢弃"

        snap_group_id = snap.group_snapshot.id if snap.group_snapshot else None
        if rule.account_id != snap.account_id or rule.group_id != snap_group_id:
            return None, "采集期间观察账号或目标群组已变更/解绑，本次拉取结果已安全丢弃"

        if (
            rule.bot_identifier != snap.bot_identifier
            or rule.keywords_text != snap.keywords_text
            or rule.context_before_count != snap.context_before_count
            or rule.context_after_seconds != snap.context_after_seconds
        ):
            return None, "采集期间规则过滤配置已修改，本次拉取结果已安全丢弃"

        if trigger_source == "scheduled" and not rule.is_active:
            return None, "采集期间规则已停用，本次拉取结果已安全丢弃"

        if rule.account_id is not None:
            acc = (
                await db.execute(
                    select(Account).where(
                        Account.id == rule.account_id,
                        Account.owner_user_id == snap.owner_user_id,
                    )
                )
            ).scalar_one_or_none()
            if not acc or not acc.is_active or acc.risk_paused:
                return None, "采集期间观察账号已失效、停用或风控暂停，本次拉取结果已安全丢弃"

        if rule.group_id is not None:
            grp = (
                await db.execute(
                    select(Group).where(
                        Group.id == rule.group_id,
                        Group.owner_user_id == snap.owner_user_id,
                    )
                )
            ).scalar_one_or_none()
            if not grp or not grp.is_active:
                return None, "采集期间目标群组已失效或停用，本次拉取结果已安全丢弃"

        return rule, None

    @staticmethod
    async def _upsert_filtered_messages(
        db: AsyncSession,
        *,
        owner_user_id: int,
        rule_id: int,
        group_id: Optional[int],
        filtered: list[FilteredMessage],
        refresh_only_candidates: Optional[list[RawCapturedMessage]] = None,
    ) -> tuple[int, int]:
        """双库兼容幂等 Upsert，返回 (inserted_count, updated_count)。"""
        by_id: dict[int, FilteredMessage] = {
            item.raw.telegram_message_id: item for item in filtered
        }

        # 轻量回扫快照仅用于刷新已归档消息的编辑正文，绝不把窗口前无关旧消息新插入库
        refresh_ids = [
            m.telegram_message_id
            for m in (refresh_only_candidates or [])
            if m.telegram_message_id not in by_id
        ]
        query_ids = sorted(set(by_id.keys()) | set(refresh_ids))
        if not query_ids:
            return 0, 0

        existing_rows = (
            await db.execute(
                select(
                    TranscriptMessage.telegram_message_id,
                    TranscriptMessage.text_content,
                    TranscriptMessage.edit_date,
                    TranscriptMessage.media_type,
                    TranscriptMessage.is_bot_message,
                    TranscriptMessage.match_reason,
                ).where(
                    TranscriptMessage.rule_id == rule_id,
                    TranscriptMessage.owner_user_id == owner_user_id,
                    TranscriptMessage.telegram_message_id.in_(query_ids),
                )
            )
        ).all()
        existing_map = {
            int(row[0]): (row[1], _as_utc(row[2]), row[3], bool(row[4]), str(row[5]))
            for row in existing_rows
        }

        for m in refresh_only_candidates or []:
            if m.telegram_message_id in by_id:
                continue
            prev = existing_map.get(m.telegram_message_id)
            if prev is not None:
                by_id[m.telegram_message_id] = FilteredMessage(raw=m, match_reason=prev[4])

        final_items = sorted(by_id.values(), key=lambda it: it.raw.telegram_message_id)
        if not final_items:
            return 0, 0

        now = datetime.now(timezone.utc)
        inserted_count = 0
        updated_count = 0
        payloads: list[dict[str, Any]] = []

        for item in final_items:
            raw = item.raw
            prev = existing_map.get(raw.telegram_message_id)
            if prev is None:
                inserted_count += 1
            else:
                prev_text, prev_edit, prev_media, prev_bot, _prev_reason = prev
                if (
                    prev_text != raw.text_content
                    or prev_edit != _as_utc(raw.edit_date)
                    or prev_media != raw.media_type
                    or prev_bot != bool(raw.is_bot_message)
                ):
                    updated_count += 1

            payloads.append(
                {
                    "owner_user_id": owner_user_id,
                    "rule_id": rule_id,
                    "group_id": group_id,
                    "chat_id": raw.chat_id,
                    "telegram_message_id": raw.telegram_message_id,
                    "topic_id": raw.topic_id,
                    "reply_to_msg_id": raw.reply_to_msg_id,
                    "reply_to_top_id": raw.reply_to_top_id,
                    "sender_id": raw.sender_id,
                    "sender_username": raw.sender_username,
                    "sender_name": raw.sender_name,
                    "is_bot_message": bool(raw.is_bot_message),
                    "text_content": raw.text_content,
                    "media_type": raw.media_type,
                    "match_reason": item.match_reason,
                    "message_date": _as_utc(raw.message_date) or now,
                    "edit_date": _as_utc(raw.edit_date),
                    "created_at": now,
                    "updated_at": now,
                }
            )

        dialect_name = db.bind.dialect.name if db.bind is not None else "sqlite"
        insert_fn = pg_insert if dialect_name == "postgresql" else sqlite_insert

        chunk_size = 200
        for i in range(0, len(payloads), chunk_size):
            chunk = payloads[i : i + chunk_size]
            stmt = insert_fn(TranscriptMessage).values(chunk)
            stmt = stmt.on_conflict_do_update(
                index_elements=["rule_id", "telegram_message_id"],
                set_={
                    "text_content": stmt.excluded.text_content,
                    "edit_date": stmt.excluded.edit_date,
                    "media_type": stmt.excluded.media_type,
                    "sender_username": stmt.excluded.sender_username,
                    "sender_name": stmt.excluded.sender_name,
                    "is_bot_message": stmt.excluded.is_bot_message,
                    "topic_id": stmt.excluded.topic_id,
                    "reply_to_msg_id": stmt.excluded.reply_to_msg_id,
                    "reply_to_top_id": stmt.excluded.reply_to_top_id,
                    "updated_at": stmt.excluded.updated_at,
                },
            )
            await db.execute(stmt)

        return inserted_count, updated_count

    @staticmethod
    async def run_incremental_capture(
        db_factory,
        *,
        rule_id: int,
        owner_user_id: Optional[int] = None,
        trigger_source: str = "scheduled",
        client: TranscriptCaptureClient = transcript_capture_client,
    ) -> Optional[TranscriptCaptureRunResult]:
        """
        定时或手动触发增量采集（首次无游标时静默锚定当前最新 message_id，不倒灌旧历史）。
        """
        lock = _get_rule_lock(rule_id)
        if lock.locked():
            if trigger_source == "scheduled":
                logger.info(f"Capture rule {rule_id} skipped: already running")
                return TranscriptCaptureRunResult(
                    rule_id=rule_id,
                    mode="incremental",
                    status="busy",
                    message="该规则正在采集中，本轮定时触发已跳过",
                )
            raise TranscriptRuleBusyError("该规则正在采集中，请稍后重试")

        async with lock:
            # CR-04：调度与手动触发均强制遵守 FloodWait 冷却期
            snap = await TranscriptCaptureService._load_execution_snapshot(
                db_factory,
                rule_id=rule_id,
                owner_user_id=owner_user_id,
                respect_cooldown=True,
                require_active=(trigger_source == "scheduled"),
            )
            if snap is None:
                return None
            if snap.skip_status is not None:
                return TranscriptCaptureRunResult(
                    rule_id=snap.rule_id,
                    mode="incremental",
                    status=snap.skip_status,
                    message=snap.skip_message or "已跳过本轮采集",
                    last_message_id=snap.last_message_id,
                    cooldown_until=snap.cooldown_until,
                )

            assert snap.encrypted_session is not None
            assert snap.group_snapshot is not None
            now_before_io = datetime.now(timezone.utc)

            # 首次无游标：静默锚定当前最新 message_id（D02 / AC03）
            if snap.last_message_id is None:
                try:
                    latest_id, _chat_id, _topic_id = await client.fetch_latest_message_id(
                        snap.encrypted_session,
                        snap.group_snapshot,
                    )
                except Exception as exc:
                    return await TranscriptCaptureService._persist_run_error(
                        db_factory,
                        snap=snap,
                        mode="incremental",
                        trigger_source=trigger_source,
                        exc=exc,
                    )

                now_after = datetime.now(timezone.utc)
                anchor_cursor = latest_id if latest_id is not None else 0
                async with rule_commit_locks([snap.rule_id]):
                    async with db_factory() as db:
                        rule, stale_reason = (
                            await TranscriptCaptureService._validate_rule_before_commit(
                                db, snap, trigger_source=trigger_source
                            )
                        )
                        if rule is None:
                            return TranscriptCaptureRunResult(
                                rule_id=snap.rule_id,
                                mode="incremental",
                                status="stale_discarded",
                                message=stale_reason or "规则已变更，锚定结果已丢弃",
                            )
                        if rule.last_message_id is None or anchor_cursor > rule.last_message_id:
                            rule.last_message_id = anchor_cursor
                        rule.last_run_at = now_after
                        rule.last_success_at = now_after
                        rule.last_status = "anchored"
                        rule.last_error = None
                        rule.cooldown_until = None
                        await db.commit()
                        final_cursor = rule.last_message_id

                return TranscriptCaptureRunResult(
                    rule_id=snap.rule_id,
                    mode="incremental",
                    status="anchored",
                    message=(
                        f"首次启用已静默锚定最新消息 #{final_cursor}（不倒灌历史，后续增量将从此之后采集）"
                        if final_cursor
                        else "首次启用已锚定（当前群内暂无消息）"
                    ),
                    last_message_id=final_cursor,
                )

            include_recent_refresh = bool(
                snap.window_active_until is not None
                and snap.window_active_until >= now_before_io - timedelta(seconds=120)
            )
            try:
                batch = await client.fetch_messages_incremental(
                    snap.encrypted_session,
                    snap.group_snapshot,
                    min_id=int(snap.last_message_id),
                    bot_identifier=snap.bot_identifier,
                    include_recent_refresh=include_recent_refresh,
                )
            except Exception as exc:
                return await TranscriptCaptureService._persist_run_error(
                    db_factory,
                    snap=snap,
                    mode="incremental",
                    trigger_source=trigger_source,
                    exc=exc,
                )

            return await TranscriptCaptureService._persist_fetch_batch(
                db_factory,
                snap=snap,
                batch=batch,
                mode="incremental",
                trigger_source=trigger_source,
            )

    @staticmethod
    async def run_backfill_capture(
        db_factory,
        *,
        rule_id: int,
        owner_user_id: int,
        mode: str = "hours",
        hours: Optional[int] = 24,
        limit: Optional[int] = 200,
        client: TranscriptCaptureClient = transcript_capture_client,
    ) -> Optional[TranscriptCaptureRunResult]:
        """
        有界手动历史回溯（D03 / AC06 / AC07）。
        """
        lock = _get_rule_lock(rule_id)
        if lock.locked():
            raise TranscriptRuleBusyError("该规则正在采集中，请稍后重试")

        async with lock:
            # CR-04：手动回溯同样强制遵守 FloodWait 冷却期
            snap = await TranscriptCaptureService._load_execution_snapshot(
                db_factory,
                rule_id=rule_id,
                owner_user_id=owner_user_id,
                respect_cooldown=True,
                require_active=False,
            )
            if snap is None:
                return None
            if snap.skip_status is not None:
                return TranscriptCaptureRunResult(
                    rule_id=snap.rule_id,
                    mode=f"backfill_{mode}",
                    status=snap.skip_status,
                    message=snap.skip_message or "当前账号或群组不可采集",
                    last_message_id=snap.last_message_id,
                    cooldown_until=snap.cooldown_until,
                )

            assert snap.encrypted_session is not None
            assert snap.group_snapshot is not None

            try:
                batch = await client.fetch_messages_backfill(
                    snap.encrypted_session,
                    snap.group_snapshot,
                    mode=mode,
                    hours=hours,
                    limit=limit,
                    bot_identifier=snap.bot_identifier,
                )
            except Exception as exc:
                return await TranscriptCaptureService._persist_run_error(
                    db_factory,
                    snap=snap,
                    mode=f"backfill_{mode}",
                    trigger_source="manual",
                    exc=exc,
                )

            return await TranscriptCaptureService._persist_fetch_batch(
                db_factory,
                snap=snap,
                batch=batch,
                mode=f"backfill_{mode}",
                trigger_source="manual",
            )

    @staticmethod
    async def _persist_run_error(
        db_factory,
        *,
        snap: _RuleExecutionSnapshot,
        mode: str,
        trigger_source: str,
        exc: Exception,
    ) -> TranscriptCaptureRunResult:
        now = datetime.now(timezone.utc)
        from telethon.errors import FloodWaitError

        is_flood = isinstance(exc, FloodWaitError)
        flood_sec = int(getattr(exc, "seconds", 30) or 30) if is_flood else None
        cooldown_until = (
            now + timedelta(seconds=flood_sec + 5) if flood_sec is not None else None
        )
        status_val = "flood_wait" if is_flood else "error"
        err_msg = (
            f"Telegram 接口触发限流，已进入冷却（约 {flood_sec} 秒后恢复）"
            if is_flood
            else str(exc)
        )
        if not isinstance(
            exc,
            (
                TranscriptCaptureClientError,
                TelegramApiDecryptError,
                TelegramApiCredentialError,
                FloodWaitError,
            ),
        ):
            logger.error(f"Transcript capture rule {snap.rule_id} ({mode}) error: {exc}")

        # CR-03：错误落库同样先核验规则是否已被删除/改绑/修改，避免旧错误覆盖新配置状态
        async with rule_commit_locks([snap.rule_id]):
            async with db_factory() as db:
                rule, stale_reason = (
                    await TranscriptCaptureService._validate_rule_before_commit(
                        db, snap, trigger_source=trigger_source
                    )
                )
                if rule is None:
                    return TranscriptCaptureRunResult(
                        rule_id=snap.rule_id,
                        mode=mode,
                        status="stale_discarded",
                        message=stale_reason or "规则已变更，旧错误状态已丢弃",
                    )
                rule.last_run_at = now
                rule.last_status = status_val
                rule.last_error = _truncate_error(err_msg)
                if cooldown_until is not None:
                    rule.cooldown_until = cooldown_until
                await db.commit()

        return TranscriptCaptureRunResult(
            rule_id=snap.rule_id,
            mode=mode,
            status=status_val,
            message=err_msg,
            last_message_id=snap.last_message_id,
            partial=is_flood,
            flood_wait_seconds=flood_sec,
            cooldown_until=cooldown_until,
        )

    @staticmethod
    async def _persist_fetch_batch(
        db_factory,
        *,
        snap: _RuleExecutionSnapshot,
        batch: TranscriptFetchBatch,
        mode: str,
        trigger_source: str,
    ) -> TranscriptCaptureRunResult:
        """
        短事务 2：先核验规则未变（CR-03），再过滤、幂等 Upsert、安全推进游标（CR-01）与更新状态。
        """
        now = datetime.now(timezone.utc)
        keywords = parse_keywords(snap.keywords_text)
        filtered, new_window_until = filter_messages_with_context(
            batch.messages,
            keywords=keywords,
            context_before_count=snap.context_before_count,
            context_after_seconds=snap.context_after_seconds,
            initial_window_until=(
                snap.window_active_until if mode == "incremental" else None
            ),
            known_message_ids=snap.known_message_ids,
        )

        is_backfill = mode.startswith("backfill")
        cooldown_until: Optional[datetime] = None
        if batch.flood_wait_seconds is not None:
            cooldown_until = now + timedelta(seconds=int(batch.flood_wait_seconds) + 5)

        async with rule_commit_locks([snap.rule_id]):
            async with db_factory() as db:
                # CR-03：必须在写入任何 transcript_messages 之前核验规则归属/绑定/配置仍一致
                rule, stale_reason = (
                    await TranscriptCaptureService._validate_rule_before_commit(
                        db, snap, trigger_source=trigger_source
                    )
                )
                if rule is None:
                    return TranscriptCaptureRunResult(
                        rule_id=snap.rule_id,
                        mode=mode,
                        status="stale_discarded",
                        message=stale_reason or "采集期间规则已变更，本次拉取结果已丢弃",
                    )

                inserted_count, updated_count = (
                    await TranscriptCaptureService._upsert_filtered_messages(
                        db,
                        owner_user_id=snap.owner_user_id,
                        rule_id=snap.rule_id,
                        group_id=rule.group_id,
                        filtered=filtered,
                        refresh_only_candidates=batch.refresh_messages,
                    )
                )

                old_cursor = rule.last_message_id
                advance_window = True
                if not is_backfill:
                    # 增量模式严格单调推进
                    if batch.max_seen_message_id is not None and (
                        old_cursor is None or batch.max_seen_message_id > old_cursor
                    ):
                        rule.last_message_id = batch.max_seen_message_id
                else:
                    # CR-01：已有增量游标时，回溯与增量游标/活跃窗口完全解耦——仅做幂等归档，
                    # 绝不推进或回退 last_message_id，也绝不改写 window_active_until，交由下轮增量按完整窗口语义承接；
                    # 仅当规则尚未建立增量游标（old_cursor is None）时，以最新已见 ID 作为初始锚点。
                    if old_cursor is None:
                        if batch.max_seen_message_id is not None:
                            rule.last_message_id = batch.max_seen_message_id
                    else:
                        advance_window = False

                final_cursor = rule.last_message_id
                if advance_window and new_window_until is not None:
                    old_win = _as_utc(rule.window_active_until)
                    if old_win is None or new_window_until > old_win:
                        rule.window_active_until = new_window_until

                total_cnt = (
                    await db.execute(
                        select(func.count(TranscriptMessage.id)).where(
                            TranscriptMessage.rule_id == rule.id
                        )
                    )
                ).scalar_one()
                rule.total_captured = int(total_cnt or 0)
                rule.last_run_at = now
                if batch.flood_wait_seconds is not None:
                    rule.last_status = "flood_wait"
                    rule.cooldown_until = cooldown_until
                    rule.last_error = _truncate_error(
                        f"拉取过程命中 Telegram 限流（需冷却 {batch.flood_wait_seconds} 秒），"
                        f"已安全落盘本批新增 {inserted_count} 条、更新 {updated_count} 条，冷却后可续采"
                    )
                else:
                    rule.last_status = "ok"
                    rule.last_success_at = now
                    rule.cooldown_until = None
                    rule.last_error = None
                await db.commit()

        if batch.flood_wait_seconds is not None:
            result_status = "flood_wait"
            msg = (
                f"触发 Telegram 限流（需等待 {batch.flood_wait_seconds} 秒），已中断翻页并保存已拉取数据："
                f"拉取 {batch.fetched_raw_count} 条，命中 {len(filtered)} 条（新增 {inserted_count}、更新 {updated_count}），冷却后可继续回溯或增量采集"
            )
        else:
            result_status = "ok"
            trunc_note = "（已达单次拉取上限，可继续执行补采）" if batch.truncated else ""
            msg = (
                f"采集完成：扫描 {batch.fetched_raw_count} 条，命中 {len(filtered)} 条"
                f"（新增 {inserted_count} 条，编辑更新 {updated_count} 条）{trunc_note}"
            )

        return TranscriptCaptureRunResult(
            rule_id=snap.rule_id,
            mode=mode,
            status=result_status,
            message=msg,
            fetched_count=batch.fetched_raw_count,
            matched_count=len(filtered),
            inserted_count=inserted_count,
            updated_count=updated_count,
            last_message_id=final_cursor,
            partial=batch.partial,
            truncated=batch.truncated,
            flood_wait_seconds=batch.flood_wait_seconds,
            cooldown_until=cooldown_until,
        )

    # -------------------- 实录查询、清空、保留期清理与导出 --------------------

    @staticmethod
    def _apply_message_filters(
        stmt,
        *,
        owner_user_id: int,
        rule_id: Optional[int] = None,
        keyword: Optional[str] = None,
        bot_only: Optional[bool] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
    ):
        stmt = stmt.where(TranscriptMessage.owner_user_id == owner_user_id)
        if rule_id is not None:
            stmt = stmt.where(TranscriptMessage.rule_id == rule_id)
        if keyword and keyword.strip():
            escaped = _escape_like_literal(keyword.strip())
            like_pat = f"%{escaped}%"
            stmt = stmt.where(
                TranscriptMessage.text_content.ilike(like_pat, escape="\\")
                | TranscriptMessage.sender_name.ilike(like_pat, escape="\\")
                | TranscriptMessage.sender_username.ilike(like_pat, escape="\\")
            )
        if bot_only is True:
            stmt = stmt.where(TranscriptMessage.is_bot_message.is_(True))
        if start_time is not None:
            stmt = stmt.where(TranscriptMessage.message_date >= _as_utc(start_time))
        if end_time is not None:
            stmt = stmt.where(TranscriptMessage.message_date <= _as_utc(end_time))
        return stmt

    @staticmethod
    async def list_messages(
        db: AsyncSession,
        owner_user_id: int,
        *,
        rule_id: Optional[int] = None,
        keyword: Optional[str] = None,
        bot_only: Optional[bool] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        order: str = "desc",
        skip: int = 0,
        limit: int = 50,
    ) -> tuple[list[TranscriptMessageOut], int]:
        count_stmt = TranscriptCaptureService._apply_message_filters(
            select(func.count(TranscriptMessage.id)),
            owner_user_id=owner_user_id,
            rule_id=rule_id,
            keyword=keyword,
            bot_only=bot_only,
            start_time=start_time,
            end_time=end_time,
        )
        total = int((await db.execute(count_stmt)).scalar_one() or 0)

        order_clauses = (
            (
                TranscriptMessage.message_date.asc(),
                TranscriptMessage.telegram_message_id.asc(),
            )
            if order == "asc"
            else (
                TranscriptMessage.message_date.desc(),
                TranscriptMessage.telegram_message_id.desc(),
            )
        )
        query_stmt = (
            TranscriptCaptureService._apply_message_filters(
                select(TranscriptMessage),
                owner_user_id=owner_user_id,
                rule_id=rule_id,
                keyword=keyword,
                bot_only=bot_only,
                start_time=start_time,
                end_time=end_time,
            )
            .order_by(*order_clauses)
            .offset(skip)
            .limit(limit)
        )
        rows = list((await db.execute(query_stmt)).scalars().all())
        if not rows:
            return [], total

        rule_ids = {r.rule_id for r in rows}
        rule_name_rows = (
            await db.execute(
                select(TranscriptCaptureRule.id, TranscriptCaptureRule.name).where(
                    TranscriptCaptureRule.id.in_(rule_ids),
                    TranscriptCaptureRule.owner_user_id == owner_user_id,
                )
            )
        ).all()
        rule_name_map = {int(rid): rname for rid, rname in rule_name_rows}

        reply_pairs = {
            (r.rule_id, r.reply_to_msg_id)
            for r in rows
            if r.reply_to_msg_id is not None
        }
        reply_map: dict[tuple[int, int], tuple[str, Optional[str]]] = {}
        if reply_pairs:
            reply_rule_ids = {p[0] for p in reply_pairs}
            reply_msg_ids = {p[1] for p in reply_pairs}
            parent_rows = (
                await db.execute(
                    select(
                        TranscriptMessage.rule_id,
                        TranscriptMessage.telegram_message_id,
                        TranscriptMessage.text_content,
                        TranscriptMessage.sender_name,
                        TranscriptMessage.sender_username,
                        TranscriptMessage.media_type,
                    ).where(
                        TranscriptMessage.owner_user_id == owner_user_id,
                        TranscriptMessage.rule_id.in_(reply_rule_ids),
                        TranscriptMessage.telegram_message_id.in_(reply_msg_ids),
                    )
                )
            ).all()
            for pr_rule_id, pr_msg_id, pr_text, pr_sname, pr_suname, pr_media in parent_rows:
                preview_src = (pr_text or "").replace("\n", " ").strip()
                if not preview_src and pr_media:
                    preview_src = f"[媒体:{pr_media}]"
                if len(preview_src) > 80:
                    preview_src = preview_src[:77] + "..."
                sender_label = pr_sname or (f"@{pr_suname}" if pr_suname else None)
                reply_map[(int(pr_rule_id), int(pr_msg_id))] = (preview_src, sender_label)

        items: list[TranscriptMessageOut] = []
        for row in rows:
            reply_preview, reply_sender = (
                reply_map.get((row.rule_id, row.reply_to_msg_id), (None, None))
                if row.reply_to_msg_id is not None
                else (None, None)
            )
            items.append(
                TranscriptMessageOut(
                    id=row.id,
                    rule_id=row.rule_id,
                    rule_name=rule_name_map.get(row.rule_id),
                    group_id=row.group_id,
                    chat_id=row.chat_id,
                    telegram_message_id=row.telegram_message_id,
                    topic_id=row.topic_id,
                    reply_to_msg_id=row.reply_to_msg_id,
                    reply_to_top_id=row.reply_to_top_id,
                    reply_preview=reply_preview,
                    reply_sender_name=reply_sender,
                    sender_id=row.sender_id,
                    sender_username=row.sender_username,
                    sender_name=row.sender_name,
                    is_bot_message=bool(row.is_bot_message),
                    text_content=row.text_content,
                    media_type=row.media_type,
                    match_reason=row.match_reason,
                    message_date=_as_utc(row.message_date) or datetime.now(timezone.utc),
                    edit_date=_as_utc(row.edit_date),
                    created_at=_as_utc(row.created_at),
                )
            )
        return items, total

    @staticmethod
    async def clear_messages(
        db: AsyncSession,
        owner_user_id: int,
        *,
        rule_id: Optional[int] = None,
        keyword: Optional[str] = None,
        bot_only: Optional[bool] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
    ) -> int:
        if rule_id is not None:
            rule = await TranscriptCaptureService.get_rule(db, rule_id, owner_user_id)
            if not rule:
                raise TranscriptCaptureError("所选采集规则不存在或无权访问")

        del_stmt = TranscriptCaptureService._apply_message_filters(
            delete(TranscriptMessage),
            owner_user_id=owner_user_id,
            rule_id=rule_id,
            keyword=keyword,
            bot_only=bot_only,
            start_time=start_time,
            end_time=end_time,
        )
        res = await db.execute(del_stmt)
        deleted_count = int(res.rowcount or 0)

        target_rules_stmt = select(TranscriptCaptureRule).where(
            TranscriptCaptureRule.owner_user_id == owner_user_id
        )
        if rule_id is not None:
            target_rules_stmt = target_rules_stmt.where(
                TranscriptCaptureRule.id == rule_id
            )
        rules = list((await db.execute(target_rules_stmt)).scalars().all())
        for r in rules:
            cnt = (
                await db.execute(
                    select(func.count(TranscriptMessage.id)).where(
                        TranscriptMessage.rule_id == r.id
                    )
                )
            ).scalar_one()
            r.total_captured = int(cnt or 0)
        await db.flush()
        return deleted_count

    @staticmethod
    async def cleanup_expired_messages(
        db: AsyncSession,
        *,
        now: Optional[datetime] = None,
    ) -> int:
        now_utc = _as_utc(now) or datetime.now(timezone.utc)
        rules = list(
            (
                await db.execute(
                    select(TranscriptCaptureRule).where(
                        TranscriptCaptureRule.retention_days > 0
                    )
                )
            )
            .scalars()
            .all()
        )
        total_deleted = 0
        for rule in rules:
            cutoff = now_utc - timedelta(days=int(rule.retention_days))
            res = await db.execute(
                delete(TranscriptMessage).where(
                    TranscriptMessage.rule_id == rule.id,
                    TranscriptMessage.message_date < cutoff,
                )
            )
            deleted = int(res.rowcount or 0)
            if deleted > 0:
                total_deleted += deleted
                remaining = (
                    await db.execute(
                        select(func.count(TranscriptMessage.id)).where(
                            TranscriptMessage.rule_id == rule.id
                        )
                    )
                ).scalar_one()
                rule.total_captured = int(remaining or 0)
        await db.flush()
        return total_deleted

    @staticmethod
    async def export_messages(
        db: AsyncSession,
        owner_user_id: int,
        *,
        export_format: str = "markdown",
        anonymize_players: bool = False,
        rule_id: Optional[int] = None,
        keyword: Optional[str] = None,
        bot_only: Optional[bool] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        max_export: int = MAX_EXPORT_MESSAGES,
    ) -> tuple[str, str, str]:
        if rule_id is not None:
            rule = await TranscriptCaptureService.get_rule(db, rule_id, owner_user_id)
            if not rule:
                raise TranscriptCaptureError("所选采集规则不存在或无权访问")

        count_stmt = TranscriptCaptureService._apply_message_filters(
            select(func.count(TranscriptMessage.id)),
            owner_user_id=owner_user_id,
            rule_id=rule_id,
            keyword=keyword,
            bot_only=bot_only,
            start_time=start_time,
            end_time=end_time,
        )
        total = int((await db.execute(count_stmt)).scalar_one() or 0)
        if total > max_export:
            raise TranscriptExportLimitError(
                f"当前筛选结果共 {total} 条，超出单次导出上限 {max_export} 条，请缩小时间范围或按规则分段导出"
            )

        rows = list(
            (
                await db.execute(
                    TranscriptCaptureService._apply_message_filters(
                        select(TranscriptMessage),
                        owner_user_id=owner_user_id,
                        rule_id=rule_id,
                        keyword=keyword,
                        bot_only=bot_only,
                        start_time=start_time,
                        end_time=end_time,
                    ).order_by(
                        TranscriptMessage.message_date.asc(),
                        TranscriptMessage.telegram_message_id.asc(),
                    )
                )
            )
            .scalars()
            .all()
        )

        rule_ids = {r.rule_id for r in rows}
        rule_name_map: dict[int, str] = {}
        if rule_ids:
            r_rows = (
                await db.execute(
                    select(TranscriptCaptureRule.id, TranscriptCaptureRule.name).where(
                        TranscriptCaptureRule.id.in_(rule_ids),
                        TranscriptCaptureRule.owner_user_id == owner_user_id,
                    )
                )
            ).all()
            rule_name_map = {int(rid): rname for rid, rname in r_rows}

        tz = get_app_timezone()
        tz_name = str(tz)
        now_local = datetime.now(timezone.utc).astimezone(tz)
        stamp = now_local.strftime("%Y%m%d_%H%M%S")

        anon_map: dict[str, str] = {}

        def _resolve_sender_fields(row: TranscriptMessage) -> dict[str, Any]:
            if row.is_bot_message:
                display = row.sender_name or (
                    f"@{row.sender_username}" if row.sender_username else "Bot"
                )
                return {
                    "display_name": display,
                    "sender_id": row.sender_id,
                    "sender_username": row.sender_username,
                    "sender_name": row.sender_name,
                    "anonymized": False,
                }
            if anonymize_players:
                if row.sender_id is not None:
                    key = f"id:{row.sender_id}"
                elif row.sender_username:
                    key = f"u:{row.sender_username.lower()}"
                elif row.sender_name:
                    key = f"n:{row.sender_name}"
                else:
                    key = f"msg:{row.telegram_message_id}"
                label = anon_map.get(key)
                if label is None:
                    label = f"玩家{len(anon_map) + 1}"
                    anon_map[key] = label
                return {
                    "display_name": label,
                    "sender_id": None,
                    "sender_username": None,
                    "sender_name": label,
                    "anonymized": True,
                }
            display = (
                row.sender_name
                or (f"@{row.sender_username}" if row.sender_username else None)
                or (f"用户#{row.sender_id}" if row.sender_id else "未知用户")
            )
            return {
                "display_name": display,
                "sender_id": row.sender_id,
                "sender_username": row.sender_username,
                "sender_name": row.sender_name,
                "anonymized": False,
            }

        if export_format == "json":
            exported_items = []
            for row in rows:
                sender_info = _resolve_sender_fields(row)
                msg_utc = _as_utc(row.message_date) or datetime.now(timezone.utc)
                msg_local = msg_utc.astimezone(tz)
                edit_utc = _as_utc(row.edit_date)
                exported_items.append(
                    {
                        "rule_id": row.rule_id,
                        "rule_name": rule_name_map.get(row.rule_id),
                        "telegram_message_id": row.telegram_message_id,
                        "topic_id": row.topic_id,
                        "reply_to_msg_id": row.reply_to_msg_id,
                        "reply_to_top_id": row.reply_to_top_id,
                        "is_bot_message": bool(row.is_bot_message),
                        "sender_id": sender_info["sender_id"],
                        "sender_username": sender_info["sender_username"],
                        "sender_name": sender_info["sender_name"],
                        "anonymized": sender_info["anonymized"],
                        "text_content": row.text_content,
                        "media_type": row.media_type,
                        "match_reason": row.match_reason,
                        "message_date": msg_local.isoformat(),
                        "edit_date": edit_utc.astimezone(tz).isoformat() if edit_utc else None,
                    }
                )
            payload = {
                "exported_at": now_local.isoformat(),
                "timezone": tz_name,
                "total": len(exported_items),
                "anonymize_players": anonymize_players,
                "filters": {
                    "rule_id": rule_id,
                    "keyword": keyword,
                    "bot_only": bot_only,
                    "start_time": _as_utc(start_time).isoformat() if start_time else None,
                    "end_time": _as_utc(end_time).isoformat() if end_time else None,
                },
                "messages": exported_items,
            }
            return (
                json.dumps(payload, ensure_ascii=False, indent=2),
                "application/json; charset=utf-8",
                f"transcript_{stamp}.json",
            )

        lines: list[str] = [
            "# 群内副本实录导出",
            "",
            f"- **导出时间**：{now_local.strftime('%Y-%m-%d %H:%M:%S')} ({tz_name})",
            f"- **消息总数**：{len(rows)} 条",
            f"- **玩家匿名化**：{'已开启（仅匿名化非 Bot 玩家）' if anonymize_players else '未开启'}",
        ]
        if rule_id is not None and rule_id in rule_name_map:
            lines.append(f"- **采集规则**：{rule_name_map[rule_id]} (ID={rule_id})")
        if keyword:
            lines.append(f"- **关键词筛选**：`{keyword}`")
        lines.extend(["", "---", ""])

        for row in rows:
            sender_info = _resolve_sender_fields(row)
            msg_utc = _as_utc(row.message_date) or datetime.now(timezone.utc)
            time_str = msg_utc.astimezone(tz).strftime("%Y-%m-%d %H:%M:%S")
            bot_badge = "[Bot] " if row.is_bot_message else ""
            uname_suffix = (
                f" (@{sender_info['sender_username']})"
                if sender_info["sender_username"]
                and sender_info["display_name"] != f"@{sender_info['sender_username']}"
                else ""
            )
            reply_tag = f" · 回复 #{row.reply_to_msg_id}" if row.reply_to_msg_id else ""
            edit_tag = " · 已编辑" if row.edit_date else ""
            lines.append(
                f"### [#{row.telegram_message_id}] {time_str} · "
                f"{bot_badge}{sender_info['display_name']}{uname_suffix}{reply_tag}{edit_tag}"
            )
            body = (row.text_content or "").strip()
            if row.media_type:
                if body:
                    lines.append(f"[媒体: {row.media_type}]")
                    lines.append(body)
                else:
                    lines.append(f"[媒体: {row.media_type}]")
            else:
                lines.append(body or "(空消息)")
            lines.append("")

        return (
            "\n".join(lines),
            "text/markdown; charset=utf-8",
            f"transcript_{stamp}.md",
        )
