import asyncio
from collections import OrderedDict
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import re
import threading
import time as time_module
from typing import Any, Awaitable, Callable, Iterable, Iterator, Optional, Union
from urllib.parse import parse_qs, urlparse

from loguru import logger
from telethon import functions, types
from telethon.errors import (
    ChannelInvalidError,
    ChannelPrivateError,
    ChatIdInvalidError,
    ChatInvalidError,
    ChatWriteForbiddenError,
    FloodWaitError,
    InviteHashEmptyError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    PeerFloodError,
    PeerIdInvalidError,
    TopicDeletedError,
    UserBannedInChannelError,
    UserIdInvalidError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)

from app.core.config import get_settings
from app.models.account import Account, AccountType
from app.models.group import Group
from app.services.regex_matcher import evaluate_reply_text, match_regex_in_subprocess
from app.services.system_setting_service import SystemSettingService
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import TemplateRenderError, parse_json_dict, render_template

settings = get_settings()
_INITIAL_SETTINGS = settings
_message_engine_db_factory_ctx: ContextVar[Any] = ContextVar(
    "message_engine_db_factory_ctx", default=None
)


@contextmanager
def bind_message_engine_db_factory(db_factory: Any) -> Iterator[None]:
    token = _message_engine_db_factory_ctx.set(db_factory)
    try:
        yield
    finally:
        _message_engine_db_factory_ctx.reset(token)

MAX_STORED_BOT_REPLY_LENGTH = 2000

TypedPeer = tuple[str, int]  # peer_type in ("user", "channel", "chat"), raw_id > 0
EntityCacheKey = tuple[int, int]  # (account_id, group_id)

BOT_PEER_CACHE_MAX_SIZE = 256
BOT_PEER_CACHE_TTL_SECONDS = 1800.0
ENTITY_CACHE_MAX_SIZE = 512
ENTITY_CACHE_TTL_SECONDS = 3600.0

_PROTECTED_TELETHON_ERRORS: tuple[type[BaseException], ...] = (
    FloodWaitError,
    PeerFloodError,
    UserBannedInChannelError,
    ChatWriteForbiddenError,
)

_ENTITY_CACHE_INVALID_ERRORS: tuple[type[BaseException], ...] = (
    ChannelInvalidError,
    ChannelPrivateError,
    ChatIdInvalidError,
    PeerIdInvalidError,
    ChatInvalidError,
    UserIdInvalidError,
)

_ENTITY_INVALID_VALUE_ERROR_MARKERS: tuple[str, ...] = (
    "could not find the input entity",
    "cannot find any entity corresponding to",
    "no user has",
    "peer id invalid",
    "invalid peer",
    "invalid channel",
)

# 目标解析边界（_resolve_entity / _resolve_topic_id）的确定性不可重试失败：
# 覆盖非群成员 CheckChatInvite 返回 ChatInvite、失效/过期邀请链接、无效用户名与不可识别主题链接，
# 与普通瞬时网络错误及业务 ValueError 严格区分。
_TARGET_RESOLVE_RPC_ERRORS: tuple[type[BaseException], ...] = (
    InviteHashInvalidError,
    InviteHashExpiredError,
    InviteHashEmptyError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)

_TARGET_RESOLVE_VALUE_ERROR_MARKERS: tuple[str, ...] = (
    "cannot get entity from a channel",
    "cannot get entity by phone number",
    "cannot resolve entity for group",
    "主题链接格式无效",
    "主题链接中的内部频道 id 无效",
    "给定链接不是论坛主题消息",
    "主题上下文不可识别",
)


class _SessionAccountMismatchError(RuntimeError):
    """TelethonSendSession 账号归属不匹配，拒绝跨账号复用。"""


class _PollSelfHealInterrupt(Exception):
    """轮询自愈期间遇到中止或截止时间窗超时的内部中断信号。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class _CachedTargetEntity:
    input_peer: Union[types.InputPeerChannel, types.InputPeerChat, types.InputPeerUser]
    topic_id: Optional[int]
    session_fingerprint: str
    group_fingerprint: tuple[Optional[int], str, str]
    cached_at: float
    version: int
POLL_PAGE_LIMIT = 30
POLL_MAX_PAGES = 10
TOPIC_FALLBACK_POLL_INTERVAL = 2
MAX_PENDING_RECHECK_IDS = 10
MAX_DIAGNOSTIC_SAMPLES = 5
MAX_DIAGNOSTIC_BOT_ID_LENGTH = 120

_BOT_CLAUSE_SPLIT_RE = re.compile(r"[,，;；\n\r]+")
_BOT_ID_SPLIT_RE = re.compile(r"[\s,，;；\n\r]+")
_BOT_INT_RE = re.compile(r"^-?\d+$")
_BOT_LINK_RE = re.compile(
    r"^https?://(?:t\.me|telegram\.me|telegram\.dog)/@?([A-Za-z][A-Za-z0-9_]{1,31})/?(?:\?.*)?$",
    re.IGNORECASE,
)
_BOT_USERNAME_RE = re.compile(r"^@?([A-Za-z][A-Za-z0-9_]{1,31})$")
_BOT_WILDCARD_BODY_RE = re.compile(r"^[A-Za-z0-9_*]{3,32}$")
_VALID_USERNAME_CHARS_RE = re.compile(r"^[a-z0-9_]+$")
_BOT_LINK_RESERVED_SEGMENTS = frozenset({"c", "joinchat", "addlist"})
_CTRL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_DIAG_AUTH_SCHEME_RE = re.compile(
    r"(?i)\bauthorization\s*(?:[:=]\s*|\s+)(?:bearer|basic|token|digest)\s+[^\s,，;；]+"
)
_DIAG_SECRET_KV_RE = re.compile(
    r"(?i)\b(token|secret|password|passwd|session|session_data|api_key|apikey|authorization|bearer)\s*[:=]\s*[^\s,，;；]+"
)
_DIAG_BEARER_RE = re.compile(r"(?i)\bbearer\s+[^\s,，;；]+")
_DIAG_SPACE_CRED_RE = re.compile(
    r"(?i)\b(basic|token|secret|password|passwd|session|session_data|apikey|api_key|authorization)\s+[^\s,，;；]+"
)
_DIAG_PHONE_RE = re.compile(r"(?<!\d)(?:\+\d{1,3}[\s-]?)?1[3-9]\d[\s-]?\d{4}[\s-]?\d{4}(?!\d)")
_DIAG_PURE_PHONE_RE = re.compile(r"^1[3-9]\d{9}$")
_DIAG_LONG_OPAQUE_RE = re.compile(r"(?<![A-Za-z0-9_])[A-Za-z0-9+/_=-]{36,}(?![A-Za-z0-9_])")
_AUTH_SUB_SCHEMES = frozenset({"bearer", "basic", "token", "digest"})
_COMPACT_AUTH_SCHEME_RE = re.compile(r"(?i)^authorization[:=](?:bearer|basic|token|digest)$")
_CREDENTIAL_SCHEME_KEYWORDS = frozenset(
    {
        "bearer",
        "basic",
        "token",
        "secret",
        "password",
        "passwd",
        "session",
        "session_data",
        "apikey",
        "api_key",
        "authorization",
    }
)

# 从 account.custom_vars_json 中识别明确身份字段的白名单键（用于非 Reply @mention 归属匹配）
_ACCOUNT_IDENTITY_VAR_KEYS = (
    "dao_name",
    "daohao",
    "nickname",
    "username",
    "tg_username",
    "mention_name",
    "display_name",
    "道号",
    "昵称",
)


@dataclass
class SendResult:
    success: bool
    message_id: Optional[int] = None
    error: Optional[str] = None
    flood_wait_seconds: float = 0.0
    execution_time_ms: float = 0.0
    aborted: bool = False


@dataclass
class InteractiveResult:
    success: bool
    status: str  # success | failure | timeout | extract_failed | human_verify | send_failed | no_match | early_exit | aborted | retry | completed
    sent_message_id: Optional[int] = None
    bot_reply_text: Optional[str] = None
    bot_reply_msg_id: Optional[int] = None
    bot_reply_date: Optional[datetime] = None
    extracted_vars: dict[str, str] = field(default_factory=dict)
    matched_keywords: list[str] = field(default_factory=list)
    error: Optional[str] = None
    flood_wait_seconds: float = 0.0
    execution_time_ms: float = 0.0
    human_verify_account_id: Optional[int] = None
    matched_via_broadcast: bool = False
    max_seen_msg_id: Optional[int] = field(default=None, kw_only=True)
    human_verify_ambiguous: bool = field(default=False, kw_only=True)
    human_verify_candidate_account_ids: list[int] = field(default_factory=list, kw_only=True)


@dataclass(frozen=True)
class BotTargetSpec:
    raw: str
    kind: str  # "peer" | "username" | "username_pattern" | "invalid"
    peer: Optional[TypedPeer] = None
    username: Optional[str] = None
    pattern_raw: Optional[str] = None
    pattern_segments: Optional[tuple[str, ...]] = None


@dataclass
class ResolvedBotFilter:
    unrestricted: bool
    raw_identifier: Optional[str]
    specs: list[BotTargetSpec] = field(default_factory=list)
    resolved_peers: set[TypedPeer] = field(default_factory=set)
    unresolved_usernames: set[str] = field(default_factory=set)
    username_patterns: list[tuple[str, tuple[str, ...]]] = field(default_factory=list)
    invalid_tokens: list[str] = field(default_factory=list)


@dataclass
class _PollDiagnostics:
    poll_rounds: int = 0
    topic_polls: int = 0
    global_fallback_polls: int = 0
    recheck_polls: int = 0
    total_fetched: int = 0
    counts: dict[str, int] = field(
        default_factory=lambda: {
            "self_skipped": 0,
            "seen_unchanged": 0,
            "bot_mismatch": 0,
            "topic_mismatch": 0,
            "reply_to_other": 0,
            "ownership_or_mode_filtered": 0,
            "evaluated_no_match": 0,
            "other_excluded": 0,
        }
    )
    samples: list[dict[str, Any]] = field(default_factory=list)
    _sample_keys: set[tuple[Any, str]] = field(default_factory=set)

    def record(
        self,
        reason: str,
        *,
        msg: Any = None,
        sender_peer: Optional[TypedPeer] = None,
        sender: Any = None,
        text_len: Optional[int] = None,
        collect_sample: bool = False,
    ) -> None:
        if reason in self.counts:
            self.counts[reason] += 1
        else:
            self.counts["other_excluded"] += 1
        if not collect_sample or msg is None or len(self.samples) >= MAX_DIAGNOSTIC_SAMPLES:
            return
        msg_id = getattr(msg, "id", None)
        sample_key = (msg_id, reason)
        if sample_key in self._sample_keys:
            return
        self._sample_keys.add(sample_key)
        reply_to = getattr(msg, "reply_to", None)
        sender_uname = None
        if sender is not None:
            raw_u = getattr(sender, "username", None)
            if isinstance(raw_u, str) and raw_u.strip():
                sender_uname = raw_u.strip().lstrip("@")
        if sender_uname is None:
            raw_mu = getattr(msg, "sender_username", None)
            if isinstance(raw_mu, str) and raw_mu.strip():
                sender_uname = raw_mu.strip().lstrip("@")
        sender_is_bot = (
            getattr(sender, "bot", None)
            if sender is not None and isinstance(getattr(sender, "bot", None), bool)
            else None
        )
        self.samples.append(
            {
                "msg_id": msg_id,
                "sender_peer": (
                    MessageEngine._sanitize_diagnostic_peer(sender_peer[0], sender_peer[1])
                    if sender_peer
                    else None
                ),
                "sender_username": MessageEngine._sanitize_diagnostic_token(
                    sender_uname, max_len=40
                ),
                "sender_is_bot": sender_is_bot,
                "reply_to_msg_id": getattr(reply_to, "reply_to_msg_id", None) if reply_to else None,
                "reply_to_top_id": getattr(reply_to, "reply_to_top_id", None) if reply_to else None,
                "reason": reason,
                "text_len": int(text_len) if text_len is not None else 0,
            }
        )


@dataclass
class _SendReplyCandidatePool:
    direct_candidates: list[tuple[Any, str]] = field(default_factory=list)
    mention_candidates: list[tuple[Any, str]] = field(default_factory=list)
    broadcast_candidates: list[tuple[Any, str]] = field(default_factory=list)
    hv_direct_candidates: list[tuple[Any, Optional[int], bool, list[int]]] = field(default_factory=list)
    hv_broadcast_candidates: list[tuple[Any, Optional[int], bool, list[int]]] = field(default_factory=list)

    def remove_ids(self, msg_ids: set[int]) -> None:
        if not msg_ids:
            return
        self.direct_candidates = [
            item for item in self.direct_candidates if getattr(item[0], "id", None) not in msg_ids
        ]
        self.mention_candidates = [
            item for item in self.mention_candidates if getattr(item[0], "id", None) not in msg_ids
        ]
        self.broadcast_candidates = [
            item for item in self.broadcast_candidates if getattr(item[0], "id", None) not in msg_ids
        ]
        self.hv_direct_candidates = [
            item for item in self.hv_direct_candidates if getattr(item[0], "id", None) not in msg_ids
        ]
        self.hv_broadcast_candidates = [
            item for item in self.hv_broadcast_candidates if getattr(item[0], "id", None) not in msg_ids
        ]

    def merge(self, other: "_SendReplyCandidatePool") -> None:
        self.direct_candidates.extend(other.direct_candidates)
        self.mention_candidates.extend(other.mention_candidates)
        self.broadcast_candidates.extend(other.broadcast_candidates)
        self.hv_direct_candidates.extend(other.hv_direct_candidates)
        self.hv_broadcast_candidates.extend(other.hv_broadcast_candidates)


@dataclass
class TelethonSendSession:
    """单批次消息或交互式步骤复用的 Telethon 连接与目标实体缓存。"""

    account: Account
    client: Any = None
    resolved_targets: dict[int, tuple[Any, Optional[int]]] = field(default_factory=dict)
    resolved_bots: dict[str, int] = field(default_factory=dict)
    self_user_id: Optional[int] = None
    self_username: Optional[str] = None
    self_first_name: Optional[str] = None
    self_last_name: Optional[str] = None
    self_full_name: Optional[str] = None
    self_extra_usernames: list[str] = field(default_factory=list)
    resolved_bot_peers: dict[str, TypedPeer] = field(default_factory=dict, kw_only=True)
    _resolved_bot_peer_ts: dict[str, float] = field(
        default_factory=dict, kw_only=True, repr=False
    )
    cached_target_group_ids: set[int] = field(default_factory=set, kw_only=True, repr=False)
    _cached_target_entries: dict[int, Any] = field(
        default_factory=dict, kw_only=True, repr=False
    )
    _resolved_target_fingerprints: dict[
        int, tuple[Optional[int], Optional[str], tuple[Optional[int], str, str]]
    ] = field(default_factory=dict, kw_only=True, repr=False)
    _client_account_id: Optional[int] = field(default=None, kw_only=True, repr=False)
    _client_session_fp: Optional[str] = field(default=None, kw_only=True, repr=False)

    async def ensure_client(self):
        if self.client is not None:
            if not hasattr(self.client, "is_connected") or self.client.is_connected():
                return self.client
            await self.close()
        self.client = await telethon_manager.get_client(self.account.session_data)
        if self.client is not None:
            raw_acc_id = getattr(self.account, "id", None)
            self._client_account_id = (
                int(raw_acc_id)
                if isinstance(raw_acc_id, int) and not isinstance(raw_acc_id, bool)
                else None
            )
            self._client_session_fp = MessageEngine._build_session_fingerprint(self.account)
        else:
            self._client_account_id = None
            self._client_session_fp = None
        return self.client

    async def ensure_self_user_id(self, client) -> Optional[int]:
        if self.self_user_id is not None:
            return self.self_user_id
        if hasattr(client, "get_me"):
            try:
                me = await client.get_me()
                if me is not None and getattr(me, "id", None) is not None:
                    self.self_user_id = int(me.id)
                if me is not None:
                    uname = getattr(me, "username", None)
                    fname = getattr(me, "first_name", None)
                    lname = getattr(me, "last_name", None)
                    if isinstance(uname, str) and uname.strip():
                        self.self_username = uname.strip().lstrip("@")
                    if isinstance(fname, str) and fname.strip():
                        self.self_first_name = fname.strip()
                    if isinstance(lname, str) and lname.strip():
                        self.self_last_name = lname.strip()
                    if self.self_first_name and self.self_last_name:
                        self.self_full_name = f"{self.self_first_name} {self.self_last_name}"
                    # 收集 Telegram 附加/收藏用户名（me.usernames 中未停用的活跃项）
                    extra_unames: list[str] = []
                    for item in getattr(me, "usernames", None) or []:
                        if getattr(item, "active", True) is False:
                            continue
                        raw_u = item if isinstance(item, str) else getattr(item, "username", None)
                        if isinstance(raw_u, str) and raw_u.strip():
                            cleaned = raw_u.strip().lstrip("@")
                            if cleaned and cleaned != self.self_username and cleaned not in extra_unames:
                                extra_unames.append(cleaned)
                    self.self_extra_usernames = extra_unames
            except Exception:
                pass
        return self.self_user_id

    async def resolve_bot_user_id(self, client, bot_identifier: Optional[str]) -> Optional[int]:
        if not bot_identifier:
            return None
        key = str(bot_identifier).strip()
        if not key:
            return None
        if key in self.resolved_bots:
            return self.resolved_bots[key]
        if key.lstrip("-").isdigit():
            bot_id = int(key)
            self.resolved_bots[key] = bot_id
            return bot_id
        try:
            entity = await client.get_entity(key)
            raw_id = getattr(entity, "id", None) if entity is not None else None
            if isinstance(raw_id, int) and not isinstance(raw_id, bool):
                bot_id = int(raw_id)
                self.resolved_bots[key] = bot_id
                peer = MessageEngine._entity_to_typed_peer(entity)
                if peer is not None:
                    self.resolved_bot_peers[key.lstrip("@").lower()] = peer
                return bot_id
        except Exception as exc:
            logger.debug(f"Could not resolve bot_identifier={key} via get_entity: {exc}")
        return None

    async def reset(self) -> None:
        await self.close()
        self.resolved_targets.clear()
        self.cached_target_group_ids.clear()
        self._cached_target_entries.clear()
        self._resolved_target_fingerprints.clear()
        self.resolved_bots.clear()
        self.resolved_bot_peers.clear()
        self._resolved_bot_peer_ts.clear()
        self.self_user_id = None
        self.self_username = None
        self.self_first_name = None
        self.self_last_name = None
        self.self_full_name = None
        self.self_extra_usernames.clear()
        self._client_account_id = None
        self._client_session_fp = None

    async def close(self) -> None:
        if self.client is not None:
            try:
                if not hasattr(self.client, "is_connected") or self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            finally:
                self.client = None
                self._client_account_id = None
                self._client_session_fp = None
        else:
            self._client_account_id = None
            self._client_session_fp = None


# 识别紧跟在命令用法示例后的参数占位符（如 ".请离 @道友"），仅限同行空白，避免误伤换行后的真实 @提及
_CMD_PLACEHOLDER_PREFIX_RE = re.compile(
    r"(?:^|[ \t\n（(\[【：:;；,，、可发用])[\.。][^\s@，。；、!！?？()（）\[\]【】]{1,12}[ \t]+$"
)


class MessageEngine:
    _TOPIC_LINK_PATTERN = re.compile(
        r"^https?://t\.me/(?:(?P<internal>c)/(?P<internal_chat>\d+)/(?P<internal_msg>\d+)|(?P<username>[A-Za-z0-9_]+)/(?P<public_msg>\d+))/?(?:\?.*)?$"
    )
    BOT_PEER_CACHE_MAX_SIZE = BOT_PEER_CACHE_MAX_SIZE
    BOT_PEER_CACHE_TTL_SECONDS = BOT_PEER_CACHE_TTL_SECONDS
    ENTITY_CACHE_MAX_SIZE = ENTITY_CACHE_MAX_SIZE
    ENTITY_CACHE_TTL_SECONDS = ENTITY_CACHE_TTL_SECONDS
    POLL_PAGE_LIMIT = POLL_PAGE_LIMIT
    POLL_MAX_PAGES = POLL_MAX_PAGES
    TOPIC_FALLBACK_POLL_INTERVAL = TOPIC_FALLBACK_POLL_INTERVAL
    MAX_PENDING_RECHECK_IDS = MAX_PENDING_RECHECK_IDS
    WATCH_CLOSE_TIMEOUT_SECONDS = 1.0
    WATCH_FINAL_SWEEP_GRACE_SECONDS = 3.0

    def __init__(self, *, cache_clock: Optional[Callable[[], float]] = None) -> None:
        self._db_factory: Any = None
        self._bot_peer_cache: OrderedDict[str, tuple[TypedPeer, float]] = OrderedDict()
        self._entity_cache: OrderedDict[EntityCacheKey, _CachedTargetEntity] = OrderedDict()
        self._entity_cache_lock = threading.Lock()
        self._entity_cache_seq: int = 0
        self._cache_clock: Callable[[], float] = cache_clock or time_module.monotonic

    def set_db_factory(self, db_factory: Any) -> None:
        self._db_factory = db_factory

    async def _resolve_flood_wait_max_sleep_seconds(self) -> int:
        # 兼容测试 monkeypatch app.services.message_engine.settings
        if settings is not _INITIAL_SETTINGS:
            return int(settings.FLOOD_WAIT_MAX_SLEEP_SECONDS)
        ctx_factory = _message_engine_db_factory_ctx.get()
        active_factory = ctx_factory if ctx_factory is not None else self._db_factory
        if active_factory is not None:
            overrides = await SystemSettingService.get_cached_worker_overrides(active_factory)
            if "flood_wait_max_sleep_seconds" in overrides:
                return int(overrides["flood_wait_max_sleep_seconds"])
        return int(get_settings().FLOOD_WAIT_MAX_SLEEP_SECONDS)

    def clear_bot_peer_cache(self) -> None:
        self._bot_peer_cache.clear()

    def _get_cached_bot_peer(
        self, username_lower: str, now: Optional[float] = None
    ) -> Optional[TypedPeer]:
        entry = self._bot_peer_cache.get(username_lower)
        if entry is None:
            return None
        peer, ts = entry
        cur = self._cache_clock() if now is None else now
        if (cur - ts) >= self.BOT_PEER_CACHE_TTL_SECONDS:
            self._bot_peer_cache.pop(username_lower, None)
            return None
        self._bot_peer_cache.move_to_end(username_lower)
        return peer

    def _set_cached_bot_peer(
        self, username_lower: str, peer: TypedPeer, now: Optional[float] = None
    ) -> None:
        cur = self._cache_clock() if now is None else now
        self._bot_peer_cache[username_lower] = (peer, cur)
        self._bot_peer_cache.move_to_end(username_lower)
        while len(self._bot_peer_cache) > self.BOT_PEER_CACHE_MAX_SIZE:
            self._bot_peer_cache.popitem(last=False)

    @staticmethod
    def _build_session_fingerprint(account: Account) -> Optional[str]:
        raw = getattr(account, "session_data", None)
        if isinstance(raw, str) and raw:
            return hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return None

    @staticmethod
    def _build_group_fingerprint(group: Group) -> tuple[Optional[int], str, str]:
        raw_chat_id = getattr(group, "chat_id", None)
        chat_id = (
            int(raw_chat_id)
            if isinstance(raw_chat_id, int) and not isinstance(raw_chat_id, bool)
            else None
        )
        raw_username = getattr(group, "username", None)
        norm_username = (
            raw_username.strip().lstrip("@").lower()
            if isinstance(raw_username, str)
            else ""
        )
        raw_invite = getattr(group, "invite_link", None)
        norm_invite = raw_invite.strip() if isinstance(raw_invite, str) else ""
        return (chat_id, norm_username, norm_invite)

    @staticmethod
    def _get_entity_cache_key(account: Account, group: Group) -> Optional[EntityCacheKey]:
        acc_id = getattr(account, "id", None)
        grp_id = getattr(group, "id", None)
        if (
            isinstance(acc_id, int)
            and not isinstance(acc_id, bool)
            and acc_id > 0
            and isinstance(grp_id, int)
            and not isinstance(grp_id, bool)
            and grp_id > 0
        ):
            return (int(acc_id), int(grp_id))
        return None

    @staticmethod
    def _extract_cacheable_input_peer(
        entity: Any,
    ) -> Optional[Union[types.InputPeerChannel, types.InputPeerChat, types.InputPeerUser]]:
        """严格按精确类型白名单提取可缓存 InputPeer，排除受限/空/min/self 实体与测试 Mock 桩。"""

        def _is_pos_int(val: Any) -> bool:
            return isinstance(val, int) and not isinstance(val, bool) and val > 0

        def _is_valid_hash(val: Any) -> bool:
            return isinstance(val, int) and not isinstance(val, bool)

        entity_type = type(entity)
        if entity_type is types.InputPeerChannel:
            if _is_pos_int(getattr(entity, "channel_id", None)) and _is_valid_hash(
                getattr(entity, "access_hash", None)
            ):
                return types.InputPeerChannel(int(entity.channel_id), int(entity.access_hash))
            return None
        if entity_type is types.InputPeerChat:
            if _is_pos_int(getattr(entity, "chat_id", None)):
                return types.InputPeerChat(int(entity.chat_id))
            return None
        if entity_type is types.InputPeerUser:
            if _is_pos_int(getattr(entity, "user_id", None)) and _is_valid_hash(
                getattr(entity, "access_hash", None)
            ):
                return types.InputPeerUser(int(entity.user_id), int(entity.access_hash))
            return None
        if entity_type is types.Channel:
            if (
                not bool(getattr(entity, "min", False))
                and _is_pos_int(getattr(entity, "id", None))
                and _is_valid_hash(getattr(entity, "access_hash", None))
            ):
                return types.InputPeerChannel(int(entity.id), int(entity.access_hash))
            return None
        if entity_type is types.Chat:
            if _is_pos_int(getattr(entity, "id", None)):
                return types.InputPeerChat(int(entity.id))
            return None
        if entity_type is types.User:
            if (
                not bool(getattr(entity, "is_self", False))
                and not bool(getattr(entity, "min", False))
                and _is_pos_int(getattr(entity, "id", None))
                and _is_valid_hash(getattr(entity, "access_hash", None))
            ):
                return types.InputPeerUser(int(entity.id), int(entity.access_hash))
            return None
        return None

    @staticmethod
    def _is_entity_cache_invalid_error(
        exc: BaseException,
        *,
        has_topic: bool = False,
    ) -> bool:
        if isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
            return False
        if isinstance(exc, _PROTECTED_TELETHON_ERRORS):
            return False
        if isinstance(exc, _ENTITY_CACHE_INVALID_ERRORS):
            return True
        if has_topic and isinstance(exc, TopicDeletedError):
            return True
        if isinstance(exc, ValueError):
            msg = str(exc).lower()
            if any(marker in msg for marker in _ENTITY_INVALID_VALUE_ERROR_MARKERS):
                return True
        return False

    @classmethod
    def _is_deterministic_target_resolve_error(
        cls,
        exc: BaseException,
        *,
        has_topic: bool = False,
    ) -> bool:
        """判定目标实体/主题解析边界的确定性失败（非成员、失效/过期邀请、无效用户名或主题链接），排除频控/封禁/取消/普通业务 ValueError。"""
        if isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)):
            return False
        if isinstance(exc, _PROTECTED_TELETHON_ERRORS):
            return False
        if cls._is_entity_cache_invalid_error(exc, has_topic=has_topic):
            return True
        if isinstance(exc, _TARGET_RESOLVE_RPC_ERRORS):
            return True
        if isinstance(exc, ValueError):
            msg = str(exc).lower()
            if any(marker in msg for marker in _TARGET_RESOLVE_VALUE_ERROR_MARKERS):
                return True
        return False

    def clear_entity_cache(self) -> int:
        with self._entity_cache_lock:
            removed = len(self._entity_cache)
            self._entity_cache.clear()
            return removed

    def invalidate_entity_cache(
        self,
        *,
        account_id: Optional[int] = None,
        group_id: Optional[int] = None,
    ) -> int:
        with self._entity_cache_lock:
            if account_id is None and group_id is None:
                removed = len(self._entity_cache)
                self._entity_cache.clear()
                return removed
            target_acc = (
                int(account_id)
                if isinstance(account_id, int) and not isinstance(account_id, bool)
                else None
            )
            target_grp = (
                int(group_id)
                if isinstance(group_id, int) and not isinstance(group_id, bool)
                else None
            )
            if account_id is not None and target_acc is None:
                return 0
            if group_id is not None and target_grp is None:
                return 0
            if target_acc is not None and target_grp is not None:
                return (
                    1
                    if self._entity_cache.pop((target_acc, target_grp), None) is not None
                    else 0
                )
            keys_to_remove = [
                key
                for key in self._entity_cache
                if (target_acc is None or key[0] == target_acc)
                and (target_grp is None or key[1] == target_grp)
            ]
            for key in keys_to_remove:
                self._entity_cache.pop(key, None)
            return len(keys_to_remove)

    def _get_cached_target_entity(
        self,
        account: Account,
        group: Group,
        now: Optional[float] = None,
    ) -> Optional[_CachedTargetEntity]:
        key = self._get_entity_cache_key(account, group)
        if key is None:
            return None
        session_fp = self._build_session_fingerprint(account)
        if session_fp is None:
            return None
        group_fp = self._build_group_fingerprint(group)
        cur = self._cache_clock() if now is None else now
        with self._entity_cache_lock:
            entry = self._entity_cache.get(key)
            if entry is None:
                return None
            if (cur - entry.cached_at) >= self.ENTITY_CACHE_TTL_SECONDS:
                self._entity_cache.pop(key, None)
                return None
            if (
                entry.session_fingerprint != session_fp
                or entry.group_fingerprint != group_fp
            ):
                self._entity_cache.pop(key, None)
                return None
            self._entity_cache.move_to_end(key)
            return entry

    def _set_cached_target_entity(
        self,
        account: Account,
        group: Group,
        input_peer: Union[types.InputPeerChannel, types.InputPeerChat, types.InputPeerUser],
        topic_id: Optional[int],
        now: Optional[float] = None,
    ) -> Optional[_CachedTargetEntity]:
        key = self._get_entity_cache_key(account, group)
        if key is None:
            return None
        session_fp = self._build_session_fingerprint(account)
        if session_fp is None:
            return None
        group_fp = self._build_group_fingerprint(group)
        cur = self._cache_clock() if now is None else now
        with self._entity_cache_lock:
            self._entity_cache_seq += 1
            entry = _CachedTargetEntity(
                input_peer=input_peer,
                topic_id=topic_id,
                session_fingerprint=session_fp,
                group_fingerprint=group_fp,
                cached_at=cur,
                version=self._entity_cache_seq,
            )
            self._entity_cache[key] = entry
            self._entity_cache.move_to_end(key)
            max_size = max(1, int(self.ENTITY_CACHE_MAX_SIZE))
            while len(self._entity_cache) > max_size:
                self._entity_cache.popitem(last=False)
            return entry

    def _clear_session_target(
        self,
        session: Optional[TelethonSendSession],
        group: Group,
    ) -> None:
        grp_id = getattr(group, "id", None)
        if session is not None and grp_id is not None:
            session.resolved_targets.pop(grp_id, None)
            session.cached_target_group_ids.discard(grp_id)
            session._cached_target_entries.pop(grp_id, None)
            session._resolved_target_fingerprints.pop(grp_id, None)

    def _evict_target_cache(
        self,
        account: Account,
        group: Group,
        *,
        session: Optional[TelethonSendSession] = None,
        expected_entry: Optional[_CachedTargetEntity] = None,
    ) -> bool:
        evicted = False
        key = self._get_entity_cache_key(account, group)
        if key is not None:
            with self._entity_cache_lock:
                if expected_entry is None:
                    evicted = self._entity_cache.pop(key, None) is not None
                else:
                    current = self._entity_cache.get(key)
                    if current is expected_entry:
                        self._entity_cache.pop(key, None)
                        evicted = True
        self._clear_session_target(session, group)
        return evicted

    async def _ensure_session_client_for_account(
        self,
        session: TelethonSendSession,
        account: Account,
    ) -> Any:
        """统一校验 TelethonSendSession 账号归属与凭据指纹，并在建连前绑定最新账号快照。"""
        raw_req_acc_id = getattr(account, "id", None)
        req_acc_id = (
            int(raw_req_acc_id)
            if isinstance(raw_req_acc_id, int) and not isinstance(raw_req_acc_id, bool)
            else None
        )
        req_session_fp = self._build_session_fingerprint(account)

        raw_sess_acc_id = getattr(session.account, "id", None)
        sess_acc_id = (
            int(raw_sess_acc_id)
            if isinstance(raw_sess_acc_id, int) and not isinstance(raw_sess_acc_id, bool)
            else None
        )
        bound_acc_id = (
            session._client_account_id
            if session._client_account_id is not None
            else sess_acc_id
        )
        bound_session_fp = (
            session._client_session_fp
            if session._client_session_fp is not None
            else self._build_session_fingerprint(session.account)
        )

        # 1. 跨账号错配拦截（最优先）
        if req_acc_id is not None and (
            (bound_acc_id is not None and req_acc_id != int(bound_acc_id))
            or (sess_acc_id is not None and req_acc_id != int(sess_acc_id))
        ):
            raise _SessionAccountMismatchError(
                "TelethonSendSession 账号归属不匹配，拒绝跨账号复用"
            )

        # 2. 同账号凭据指纹变化：有旧状态按需 reset，无论是否空批次一律绑定最新账号快照
        has_session_state = (
            session.client is not None
            or bool(session.resolved_targets)
            or bool(session.resolved_bots)
            or bool(session.resolved_bot_peers)
            or session.self_user_id is not None
        )
        if req_session_fp != bound_session_fp:
            if has_session_state:
                await session.reset()
            session.account = account
        elif session.account is not account:
            session.account = account

        # 3. 建连或复用，并补齐外部预注入 client 的归属与指纹元数据
        client = await session.ensure_client()
        if client is not None:
            if session._client_account_id is None:
                session._client_account_id = (
                    req_acc_id if req_acc_id is not None else sess_acc_id
                )
            if session._client_session_fp is None and req_session_fp is not None:
                session._client_session_fp = req_session_fp
        return client

    def _try_get_cached_target_for_session(
        self,
        account: Account,
        group: Group,
        *,
        session: Optional[TelethonSendSession] = None,
    ) -> Optional[tuple[Any, Optional[int], bool, Optional[_CachedTargetEntity]]]:
        """0-await 读取会话或进程内有效目标缓存；若会话内群签名失配则立即清理会话旧值。"""
        raw_acc_id = getattr(account, "id", None)
        acc_id = (
            int(raw_acc_id)
            if isinstance(raw_acc_id, int) and not isinstance(raw_acc_id, bool)
            else None
        )
        cur_session_fp = self._build_session_fingerprint(account)
        cur_group_fp = self._build_group_fingerprint(group)
        cur_fp = (acc_id, cur_session_fp, cur_group_fp)
        grp_id = getattr(group, "id", None)

        if session is not None and grp_id is not None and grp_id in session.resolved_targets:
            recorded_fp = session._resolved_target_fingerprints.get(grp_id)
            if recorded_fp is None or recorded_fp == cur_fp:
                cached_entity, cached_topic = session.resolved_targets[grp_id]
                return (
                    cached_entity,
                    cached_topic,
                    grp_id in session.cached_target_group_ids,
                    session._cached_target_entries.get(grp_id),
                )
            self._clear_session_target(session, group)

        entry = self._get_cached_target_entity(account, group)
        if entry is not None:
            if session is not None and grp_id is not None:
                session.resolved_targets[grp_id] = (entry.input_peer, entry.topic_id)
                session.cached_target_group_ids.add(grp_id)
                session._cached_target_entries[grp_id] = entry
                session._resolved_target_fingerprints[grp_id] = cur_fp
            logger.debug(
                f"Entity cache hit: account_id={acc_id}, group_id={grp_id}, topic_id={entry.topic_id}"
            )
            return entry.input_peer, entry.topic_id, True, entry
        return None

    async def _resolve_target_for_session(
        self,
        client: Any,
        account: Account,
        group: Group,
        *,
        session: Optional[TelethonSendSession] = None,
        allow_process_cache: bool = True,
    ) -> tuple[Any, Optional[int], bool, Optional[_CachedTargetEntity]]:
        """统一目标实体与论坛主题解析入口，返回 (entity, topic_id, from_process_cache, cached_entry)。"""
        if allow_process_cache:
            hit = self._try_get_cached_target_for_session(account, group, session=session)
            if hit is not None:
                return hit

        raw_acc_id = getattr(account, "id", None)
        acc_id = (
            int(raw_acc_id)
            if isinstance(raw_acc_id, int) and not isinstance(raw_acc_id, bool)
            else None
        )
        cur_fp = (
            acc_id,
            self._build_session_fingerprint(account),
            self._build_group_fingerprint(group),
        )
        grp_id = getattr(group, "id", None)

        entity = await self._resolve_entity(client, group)
        topic_id = await self._resolve_topic_id(client, group, entity)
        cacheable_peer = self._extract_cacheable_input_peer(entity)
        new_entry: Optional[_CachedTargetEntity] = None
        if cacheable_peer is not None:
            new_entry = self._set_cached_target_entity(account, group, cacheable_peer, topic_id)
            target_entity: Any = cacheable_peer
        else:
            target_entity = entity

        if session is not None and grp_id is not None:
            session.resolved_targets[grp_id] = (target_entity, topic_id)
            session._resolved_target_fingerprints[grp_id] = cur_fp
            session.cached_target_group_ids.discard(grp_id)
            if new_entry is not None:
                session._cached_target_entries[grp_id] = new_entry
            else:
                session._cached_target_entries.pop(grp_id, None)

        return target_entity, topic_id, False, new_entry

    @asynccontextmanager
    async def batch_session(self, account: Account):
        """在多条消息发送期间复用同一个 Telethon 客户端连接，退出时统一断开。"""
        session = TelethonSendSession(account=account)
        try:
            yield session
        finally:
            await session.close()

    @staticmethod
    def _marked_id_to_typed_peer(value: Any) -> Optional[TypedPeer]:
        """将 Telethon marked ID 转换为强类型 TypedPeer，严格对齐 telethon.utils.resolve_id。"""
        if not isinstance(value, int) or isinstance(value, bool):
            return None
        if value == 0:
            return None
        if value > 0:
            return ("user", value)
        if value < -1_000_000_000_000:
            raw_channel_id = -value - 1_000_000_000_000
            return ("channel", raw_channel_id) if raw_channel_id > 0 else None
        return ("chat", -value)

    @staticmethod
    def _peer_obj_to_typed_peer(peer_obj: Any) -> Optional[TypedPeer]:
        if peer_obj is None:
            return None
        if isinstance(peer_obj, types.PeerUser):
            uid = getattr(peer_obj, "user_id", None)
            return ("user", uid) if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0 else None
        if isinstance(peer_obj, types.PeerChannel):
            cid = getattr(peer_obj, "channel_id", None)
            return ("channel", cid) if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0 else None
        if isinstance(peer_obj, types.PeerChat):
            gid = getattr(peer_obj, "chat_id", None)
            return ("chat", gid) if isinstance(gid, int) and not isinstance(gid, bool) and gid > 0 else None
        uid = getattr(peer_obj, "user_id", None)
        if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0:
            return ("user", uid)
        cid = getattr(peer_obj, "channel_id", None)
        if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
            return ("channel", cid)
        gid = getattr(peer_obj, "chat_id", None)
        if isinstance(gid, int) and not isinstance(gid, bool) and gid > 0:
            return ("chat", gid)
        return None

    @staticmethod
    def _entity_to_typed_peer(entity: Any) -> Optional[TypedPeer]:
        if entity is None or isinstance(entity, (str, bytes, bool, int, float)):
            return None
        if isinstance(entity, types.User):
            uid = getattr(entity, "id", None)
            return ("user", uid) if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0 else None
        if isinstance(entity, (types.Channel, types.ChannelForbidden)):
            cid = getattr(entity, "id", None)
            return ("channel", cid) if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0 else None
        if isinstance(entity, (types.Chat, types.ChatForbidden)):
            gid = getattr(entity, "id", None)
            return ("chat", gid) if isinstance(gid, int) and not isinstance(gid, bool) and gid > 0 else None
        peer_from_attr = MessageEngine._peer_obj_to_typed_peer(entity)
        if peer_from_attr is not None:
            return peer_from_attr
        raw_id = getattr(entity, "id", None)
        if not isinstance(raw_id, int) or isinstance(raw_id, bool) or raw_id == 0:
            return None
        if (
            getattr(entity, "broadcast", None) is not None
            or getattr(entity, "megagroup", None) is not None
        ):
            if raw_id > 0:
                return ("channel", raw_id)
            return MessageEngine._marked_id_to_typed_peer(raw_id)
        return MessageEngine._marked_id_to_typed_peer(raw_id)

    @staticmethod
    def _extract_message_sender_peer(msg: Any) -> Optional[TypedPeer]:
        """提取消息发送者强类型 TypedPeer：from_id > sender > sender_id。"""
        from_id = getattr(msg, "from_id", None)
        peer = MessageEngine._peer_obj_to_typed_peer(from_id)
        if peer is not None:
            return peer
        sender = getattr(msg, "sender", None)
        peer = MessageEngine._entity_to_typed_peer(sender)
        if peer is not None:
            return peer
        sender_id = getattr(msg, "sender_id", None)
        return MessageEngine._marked_id_to_typed_peer(sender_id)

    @staticmethod
    def _is_self_message(
        msg: Any,
        self_user_id: Optional[int],
        sender_peer: Optional[TypedPeer] = None,
    ) -> bool:
        if getattr(msg, "out", False) is True:
            return True
        if self_user_id is not None:
            effective_peer = (
                sender_peer
                if sender_peer is not None
                else MessageEngine._extract_message_sender_peer(msg)
            )
            if effective_peer == ("user", int(self_user_id)):
                return True
        return False

    @staticmethod
    def _extract_active_usernames(entity: Any) -> list[str]:
        """仅提取实体活跃 username / usernames，绝不读取 first_name / last_name / title。"""
        if entity is None:
            return []
        result: list[str] = []
        primary = getattr(entity, "username", None)
        if isinstance(primary, str) and primary.strip():
            cleaned = primary.strip().lstrip("@").lower()
            if cleaned:
                result.append(cleaned)
        for item in getattr(entity, "usernames", None) or []:
            if getattr(item, "active", True) is False:
                continue
            raw_u = item if isinstance(item, str) else getattr(item, "username", None)
            if isinstance(raw_u, str) and raw_u.strip():
                cleaned = raw_u.strip().lstrip("@").lower()
                if cleaned and cleaned not in result:
                    result.append(cleaned)
        return result

    @staticmethod
    def _match_username_wildcard(candidate: str, segments: tuple[str, ...]) -> bool:
        """无回溯 O(N+M) 顺序查找通配符匹配：首尾锚定 + 中间字面段单向前进，允许 * 匹配空串。"""
        if not isinstance(candidate, str) or not segments:
            return False
        cand = candidate.strip().lstrip("@").lower()
        if not cand or not _VALID_USERNAME_CHARS_RE.fullmatch(cand):
            return False
        if len(segments) == 1:
            return cand == segments[0]
        prefix = segments[0]
        suffix = segments[-1]
        middles = segments[1:-1]
        if prefix:
            if not cand.startswith(prefix):
                return False
            pos = len(prefix)
        else:
            pos = 0
        if suffix:
            if len(cand) - pos < len(suffix) or not cand.endswith(suffix):
                return False
            end = len(cand) - len(suffix)
        else:
            end = len(cand)
        for seg in middles:
            if not seg:
                continue
            idx = cand.find(seg, pos, end)
            if idx == -1:
                return False
            pos = idx + len(seg)
        return True

    @staticmethod
    def _parse_bot_identifiers(bot_identifier: Optional[str]) -> ResolvedBotFilter:
        """解析单个或多个显式 Bot 标识及受限线性 * 通配符；全非法 token 保持 Fail-Closed（绝不等同留空）。"""
        if bot_identifier is None:
            return ResolvedBotFilter(unrestricted=True, raw_identifier=None)
        raw_str = str(bot_identifier)
        clauses = [c.strip() for c in _BOT_CLAUSE_SPLIT_RE.split(raw_str) if c.strip()]
        if not clauses:
            return ResolvedBotFilter(unrestricted=True, raw_identifier=raw_str)

        specs: list[BotTargetSpec] = []
        resolved_peers: set[TypedPeer] = set()
        username_patterns: list[tuple[str, tuple[str, ...]]] = []
        seen_patterns: set[str] = set()
        invalid_tokens: list[str] = []
        seen_invalid: set[str] = set()
        seen_raw: set[str] = set()

        def _record_invalid(raw_tok: str) -> None:
            if raw_tok in seen_raw:
                return
            seen_raw.add(raw_tok)
            specs.append(BotTargetSpec(raw=raw_tok, kind="invalid"))
            if raw_tok not in seen_invalid:
                seen_invalid.add(raw_tok)
                invalid_tokens.append(raw_tok)

        # 按子句拆词：优先识别完整 3 词 Authorization: Bearer/Basic/Token/Digest <值>（及紧凑 2 词 Authorization:Bearer <值>），
        # 再识别独立 2 词凭据对，整组拒绝解析且不误伤相邻合法 Bot
        normalized_tokens: list[tuple[str, bool]] = []  # (token, force_invalid)
        for clause in clauses:
            parts = [p for p in clause.split() if p]
            p_idx = 0
            while p_idx < len(parts):
                part = parts[p_idx]
                bare_kw = part.rstrip(":=").lower()
                if (
                    bare_kw == "authorization"
                    and p_idx + 2 < len(parts)
                    and parts[p_idx + 1].rstrip(":=").lower() in _AUTH_SUB_SCHEMES
                    and not parts[p_idx + 2].startswith("@")
                    and not parts[p_idx + 2].startswith("http")
                    and "*" not in parts[p_idx + 2]
                ):
                    cred_triple = f"{part} {parts[p_idx + 1]} {parts[p_idx + 2]}"
                    p_idx += 3
                    normalized_tokens.append((cred_triple, True))
                    continue
                if (
                    _COMPACT_AUTH_SCHEME_RE.fullmatch(part)
                    and p_idx + 1 < len(parts)
                    and not parts[p_idx + 1].startswith("@")
                    and not parts[p_idx + 1].startswith("http")
                    and "*" not in parts[p_idx + 1]
                ):
                    cred_pair = f"{part} {parts[p_idx + 1]}"
                    p_idx += 2
                    normalized_tokens.append((cred_pair, True))
                    continue
                if (
                    bare_kw in _CREDENTIAL_SCHEME_KEYWORDS
                    and p_idx + 1 < len(parts)
                    and not parts[p_idx + 1].startswith("@")
                    and not parts[p_idx + 1].startswith("http")
                    and "*" not in parts[p_idx + 1]
                ):
                    cred_pair = f"{part} {parts[p_idx + 1]}"
                    p_idx += 2
                    normalized_tokens.append((cred_pair, True))
                    continue
                p_idx += 1
                normalized_tokens.append((part, False))

        for token, force_invalid in normalized_tokens:
            if force_invalid:
                _record_invalid(token)
                continue

            if token in seen_raw:
                continue
            seen_raw.add(token)

            if _BOT_INT_RE.fullmatch(token):
                peer = MessageEngine._marked_id_to_typed_peer(int(token))
                if peer is not None:
                    specs.append(BotTargetSpec(raw=token, kind="peer", peer=peer))
                    resolved_peers.add(peer)
                else:
                    specs.append(BotTargetSpec(raw=token, kind="invalid"))
                    if token not in seen_invalid:
                        seen_invalid.add(token)
                        invalid_tokens.append(token)
                continue

            link_m = _BOT_LINK_RE.fullmatch(token)
            if link_m:
                uname = link_m.group(1).lower()
                if uname in _BOT_LINK_RESERVED_SEGMENTS:
                    specs.append(BotTargetSpec(raw=token, kind="invalid"))
                    if token not in seen_invalid:
                        seen_invalid.add(token)
                        invalid_tokens.append(token)
                else:
                    specs.append(BotTargetSpec(raw=token, kind="username", username=uname))
                continue

            uname_m = _BOT_USERNAME_RE.fullmatch(token)
            if uname_m:
                uname = uname_m.group(1).lower()
                specs.append(BotTargetSpec(raw=token, kind="username", username=uname))
                continue

            body = token[1:] if token.startswith("@") else token
            if "*" in body and _BOT_WILDCARD_BODY_RE.fullmatch(body):
                collapsed = re.sub(r"\*+", "*", body).lower()
                literal_chars = collapsed.replace("*", "")
                if len(literal_chars) >= 2:
                    segments = tuple(collapsed.split("*"))
                    specs.append(
                        BotTargetSpec(
                            raw=token,
                            kind="username_pattern",
                            pattern_raw=collapsed,
                            pattern_segments=segments,
                        )
                    )
                    if collapsed not in seen_patterns:
                        seen_patterns.add(collapsed)
                        username_patterns.append((collapsed, segments))
                    continue

            specs.append(BotTargetSpec(raw=token, kind="invalid"))
            if token not in seen_invalid:
                seen_invalid.add(token)
                invalid_tokens.append(token)

        return ResolvedBotFilter(
            unrestricted=False,
            raw_identifier=raw_str,
            specs=specs,
            resolved_peers=resolved_peers,
            username_patterns=username_patterns,
            invalid_tokens=invalid_tokens,
        )

    async def _resolve_bot_filter(
        self,
        client: Any,
        session: TelethonSendSession,
        bot_identifier: Optional[str],
    ) -> ResolvedBotFilter:
        """结合会话与实例有界 TTL 强类型缓存解析精确 Bot 标识；通配符与非法项不发 RPC，失败不写负缓存。"""
        bot_filter = self._parse_bot_identifiers(bot_identifier)
        if bot_filter.unrestricted:
            return bot_filter

        seen_usernames: set[str] = set()
        for spec in bot_filter.specs:
            if spec.kind == "peer" and spec.peer is not None:
                bot_filter.resolved_peers.add(spec.peer)
                continue
            if spec.kind != "username" or not spec.username:
                continue
            uname = spec.username
            if uname in seen_usernames:
                continue
            seen_usernames.add(uname)

            now_cache = self._cache_clock()
            cached_session_peer = session.resolved_bot_peers.get(uname)
            if cached_session_peer is not None:
                sess_ts = session._resolved_bot_peer_ts.get(uname)
                if sess_ts is None or (now_cache - sess_ts) < self.BOT_PEER_CACHE_TTL_SECONDS:
                    bot_filter.resolved_peers.add(cached_session_peer)
                    continue
                session.resolved_bot_peers.pop(uname, None)
                session._resolved_bot_peer_ts.pop(uname, None)

            cached_engine_peer = self._get_cached_bot_peer(uname, now=now_cache)
            if cached_engine_peer is not None:
                session.resolved_bot_peers[uname] = cached_engine_peer
                session._resolved_bot_peer_ts[uname] = now_cache
                bot_filter.resolved_peers.add(cached_engine_peer)
                continue

            if client is None or not hasattr(client, "get_entity"):
                bot_filter.unresolved_usernames.add(uname)
                continue

            try:
                entity = await client.get_entity(f"@{uname}")
                peer = self._entity_to_typed_peer(entity)
                if peer is not None:
                    session.resolved_bot_peers[uname] = peer
                    session._resolved_bot_peer_ts[uname] = now_cache
                    self._set_cached_bot_peer(uname, peer, now=now_cache)
                    bot_filter.resolved_peers.add(peer)
                    if peer[0] == "user":
                        session.resolved_bots[f"@{uname}"] = peer[1]
                else:
                    bot_filter.unresolved_usernames.add(uname)
            except Exception as exc:
                logger.debug(f"Could not resolve bot username=@{uname} via get_entity: {exc}")
                bot_filter.unresolved_usernames.add(uname)

        return bot_filter

    async def _message_matches_bot_filter(
        self,
        msg: Any,
        bot_filter: ResolvedBotFilter,
        fetched_senders: dict[Any, Any],
    ) -> tuple[bool, Optional[TypedPeer], Optional[Any]]:
        """强类型 Peer + 多 Bot 白名单 + 线性通配符（仅 PeerUser + bot=True + 活跃用户名）+ 去重按需补拉。"""
        sender_peer = self._extract_message_sender_peer(msg)
        sender = getattr(msg, "sender", None)
        if bot_filter.unrestricted:
            return True, sender_peer, sender

        if sender_peer is not None and sender_peer in bot_filter.resolved_peers:
            return True, sender_peer, sender

        if not bot_filter.unresolved_usernames and not bot_filter.username_patterns:
            return False, sender_peer, sender

        # 仅剩通配符且已知非 PeerUser 时立即短路，避免无意义补拉
        if (
            not bot_filter.unresolved_usernames
            and bot_filter.username_patterns
            and sender_peer is not None
            and sender_peer[0] != "user"
        ):
            return False, sender_peer, sender

        # 按需去重补拉完整 sender（sender 缺失或 min=True）
        if sender is None or getattr(sender, "min", False) is True:
            dedup_key = (
                ("peer", sender_peer)
                if sender_peer is not None
                else ("msg", getattr(msg, "id", id(msg)))
            )
            if dedup_key in fetched_senders:
                fetched = fetched_senders[dedup_key]
            else:
                get_sender_fn = getattr(msg, "get_sender", None)
                if callable(get_sender_fn):
                    try:
                        fetched = await get_sender_fn()
                    except Exception:
                        fetched = None
                else:
                    fetched = None
                fetched_senders[dedup_key] = fetched
            if fetched is not None:
                sender = fetched
                if sender_peer is None:
                    sender_peer = self._entity_to_typed_peer(sender)

        effective_peer = sender_peer or self._entity_to_typed_peer(sender)
        if effective_peer is not None and effective_peer in bot_filter.resolved_peers:
            return True, effective_peer, sender

        active_usernames = self._extract_active_usernames(sender)

        # 未解析精确用户名回退：仅校验活跃用户名（兼容简化 mock 的 sender_username），绝不校验显示名/频道标题
        if bot_filter.unresolved_usernames:
            candidate_exact_usernames = list(active_usernames)
            raw_mu = getattr(msg, "sender_username", None)
            if isinstance(raw_mu, str) and raw_mu.strip():
                cleaned_mu = raw_mu.strip().lstrip("@").lower()
                if cleaned_mu and cleaned_mu not in candidate_exact_usernames:
                    candidate_exact_usernames.append(cleaned_mu)
            if any(u in bot_filter.unresolved_usernames for u in candidate_exact_usernames):
                return True, effective_peer, sender

        # 通配符三重硬门禁：(1) PeerUser (2) sender.bot is True (3) 仅活跃 username/usernames
        if bot_filter.username_patterns:
            if (
                effective_peer is not None
                and effective_peer[0] == "user"
                and sender is not None
                and getattr(sender, "bot", False) is True
                and active_usernames
            ):
                for uname in active_usernames:
                    for _pat_raw, segments in bot_filter.username_patterns:
                        if self._match_username_wildcard(uname, segments):
                            return True, effective_peer, sender

        return False, effective_peer, sender

    @staticmethod
    def _sanitize_diagnostic_token(raw: Optional[str], *, max_len: int = MAX_DIAGNOSTIC_BOT_ID_LENGTH) -> Optional[str]:
        if raw is None:
            return None
        cleaned = _CTRL_CHARS_RE.sub(" ", str(raw)).strip()
        # 优先遮蔽完整 3 词 Authorization: Bearer/Basic/Token/Digest <值>，再做通用键值与独立双词遮蔽
        cleaned = _DIAG_AUTH_SCHEME_RE.sub("[REDACTED_AUTH]", cleaned)
        cleaned = _DIAG_SECRET_KV_RE.sub(r"\1=[REDACTED]", cleaned)
        cleaned = _DIAG_BEARER_RE.sub("Bearer [REDACTED]", cleaned)
        cleaned = _DIAG_SPACE_CRED_RE.sub(r"\1 [REDACTED]", cleaned)
        cleaned = _DIAG_PHONE_RE.sub("[REDACTED_PHONE]", cleaned)
        cleaned = _DIAG_LONG_OPAQUE_RE.sub("[REDACTED_SECRET]", cleaned)
        if len(cleaned) > max_len:
            return cleaned[:max_len] + "..."
        return cleaned

    @classmethod
    def _sanitize_diagnostic_peer(cls, peer_type: str, raw_id: int) -> str:
        raw_str = str(raw_id)
        if _DIAG_PURE_PHONE_RE.fullmatch(raw_str):
            return f"{peer_type}:[REDACTED_PHONE]"
        return f"{peer_type}:{raw_str}"

    @classmethod
    def _emit_timeout_diagnostics(
        cls,
        *,
        event: str,
        level: str,
        account: Account,
        group: Group,
        topic_id: Optional[int],
        sent_msg_id: Optional[int],
        min_id: int,
        bot_filter: ResolvedBotFilter,
        diag: _PollDiagnostics,
        elapsed_ms: float,
        deadline_expired: bool,
        extra: Optional[dict[str, Any]] = None,
    ) -> None:
        try:
            payload: dict[str, Any] = {
                "event": event,
                "account_id": getattr(account, "id", None),
                "group_id": getattr(group, "id", None),
                "chat_id": getattr(group, "chat_id", None),
                "topic_id": topic_id,
                "sent_msg_id": sent_msg_id,
                "min_id": min_id,
                "bot_identifier": cls._sanitize_diagnostic_token(
                    bot_filter.raw_identifier, max_len=MAX_DIAGNOSTIC_BOT_ID_LENGTH
                ),
                "resolved_bot_peers": sorted(
                    cls._sanitize_diagnostic_peer(ptype, pid)
                    for ptype, pid in bot_filter.resolved_peers
                ),
                "bot_username_patterns": [
                    cls._sanitize_diagnostic_token(pat, max_len=40)
                    for pat, _ in bot_filter.username_patterns
                ],
                "unresolved_bot_usernames": sorted(
                    cls._sanitize_diagnostic_token(u, max_len=40) or ""
                    for u in bot_filter.unresolved_usernames
                ),
                "invalid_bot_tokens": [
                    cls._sanitize_diagnostic_token(tok, max_len=40)
                    for tok in bot_filter.invalid_tokens[:10]
                ],
                "elapsed_ms": round(float(elapsed_ms), 2),
                "deadline_expired": bool(deadline_expired),
                "poll_rounds": diag.poll_rounds,
                "topic_polls": diag.topic_polls,
                "global_fallback_polls": diag.global_fallback_polls,
                "recheck_polls": diag.recheck_polls,
                "total_fetched": diag.total_fetched,
                "counts": dict(diag.counts),
                "samples": list(diag.samples[:MAX_DIAGNOSTIC_SAMPLES]),
            }
            if extra:
                payload.update(extra)
            serialized = json.dumps(payload, ensure_ascii=False, default=str)
            if level == "INFO":
                logger.info(f"{event} {serialized}")
            else:
                logger.warning(f"{event} {serialized}")
        except Exception:
            pass

    @staticmethod
    def _extract_sent_message_id(
        updates: Any,
        expected_random_id: Optional[int] = None,
    ) -> Optional[int]:
        """从 Telethon SendMessageRequest 返回值中提取消息 ID（支持 random_id 全量匹配、UpdateShort 解包及模糊安全回退）。"""
        if updates is None:
            return None
        if isinstance(updates, types.UpdateShortSentMessage):
            msg_id = getattr(updates, "id", None)
            if isinstance(msg_id, int) and not isinstance(msg_id, bool) and msg_id > 0:
                return msg_id
            return None

        if isinstance(updates, types.UpdateShort):
            inner = getattr(updates, "update", None)
            update_items = [inner] if inner is not None else []
        else:
            update_items = list(getattr(updates, "updates", []) or [])

        # 先完整扫描全部 UpdateMessageID
        msg_id_updates = [
            u for u in update_items if isinstance(u, types.UpdateMessageID)
        ]

        if expected_random_id is not None:
            if msg_id_updates:
                matched_ids: set[int] = set()
                for u in msg_id_updates:
                    if getattr(u, "random_id", None) == expected_random_id:
                        uid = getattr(u, "id", None)
                        if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0:
                            matched_ids.add(uid)
                if len(matched_ids) == 1:
                    return next(iter(matched_ids))
                # 存在 UpdateMessageID 映射但无匹配或存在冲突重复映射：绝不借用其他消息或容器 ID
                return None

            out_true_ids: set[int] = set()
            out_none_ids: set[int] = set()
            for u in update_items:
                if isinstance(
                    u, (types.UpdateNewMessage, types.UpdateNewChannelMessage)
                ):
                    msg = getattr(u, "message", None)
                    mid = getattr(msg, "id", None)
                    if not (isinstance(mid, int) and not isinstance(mid, bool) and mid > 0):
                        continue
                    out_flag = getattr(msg, "out", None)
                    if out_flag is True:
                        out_true_ids.add(mid)
                    elif out_flag is None:
                        out_none_ids.add(mid)
            if out_true_ids:
                return next(iter(out_true_ids)) if len(out_true_ids) == 1 else None
            if out_none_ids:
                return next(iter(out_none_ids)) if len(out_none_ids) == 1 else None
            if not update_items:
                direct_id = getattr(updates, "id", None)
                if isinstance(direct_id, int) and not isinstance(direct_id, bool) and direct_id > 0:
                    return direct_id
            return None

        # 兼容未传 expected_random_id 的旧直接调用
        for u in msg_id_updates:
            uid = getattr(u, "id", None)
            if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0:
                return uid
        for update_item in update_items:
            if isinstance(
                update_item,
                (types.UpdateNewMessage, types.UpdateNewChannelMessage),
            ):
                msg = getattr(update_item, "message", None)
                mid = getattr(msg, "id", None)
                if getattr(msg, "out", False) is True and isinstance(mid, int) and not isinstance(mid, bool) and mid > 0:
                    return mid
        for update_item in update_items:
            if isinstance(
                update_item,
                (types.UpdateNewMessage, types.UpdateNewChannelMessage),
            ):
                msg = getattr(update_item, "message", None)
                mid = getattr(msg, "id", None)
                if getattr(msg, "out", None) is not False and isinstance(mid, int) and not isinstance(mid, bool) and mid > 0:
                    return mid
        direct_id = getattr(updates, "id", None)
        if isinstance(direct_id, int) and not isinstance(direct_id, bool) and direct_id > 0:
            return direct_id
        return None

    @staticmethod
    def _message_matches_bot(
        msg: Any,
        bot_identifier: Optional[str],
        bot_user_id: Optional[int],
    ) -> bool:
        """向后兼容辅助方法：保留旧静态签名，内部使用强类型 Peer 与严格用户名比对。"""
        bot_filter = MessageEngine._parse_bot_identifiers(bot_identifier)
        if bot_filter.unrestricted:
            return True
        sender_peer = MessageEngine._extract_message_sender_peer(msg)
        if bot_user_id is not None:
            target_peer = MessageEngine._marked_id_to_typed_peer(bot_user_id)
            if target_peer is not None:
                bot_filter.resolved_peers.add(target_peer)
        if sender_peer is not None and sender_peer in bot_filter.resolved_peers:
            return True
        sender = getattr(msg, "sender", None)
        active_usernames = MessageEngine._extract_active_usernames(sender)
        raw_mu = getattr(msg, "sender_username", None)
        if isinstance(raw_mu, str) and raw_mu.strip():
            cleaned = raw_mu.strip().lstrip("@").lower()
            if cleaned and cleaned not in active_usernames:
                active_usernames.append(cleaned)
        exact_usernames = {s.username for s in bot_filter.specs if s.kind == "username" and s.username}
        if exact_usernames and any(u in exact_usernames for u in active_usernames):
            return True
        if (
            bot_filter.username_patterns
            and sender_peer is not None
            and sender_peer[0] == "user"
            and sender is not None
            and getattr(sender, "bot", False) is True
        ):
            for uname in MessageEngine._extract_active_usernames(sender):
                for _pat, segs in bot_filter.username_patterns:
                    if MessageEngine._match_username_wildcard(uname, segs):
                        return True
        return False

    @staticmethod
    def _message_matches_topic(
        msg: Any,
        topic_id: Optional[int],
        sent_message_id: Optional[int] = None,
        own_sent_msg_ids: Optional[set[int]] = None,
    ) -> bool:
        if not topic_id:
            return True
        reply_to = getattr(msg, "reply_to", None)
        if not reply_to:
            # Telegram 论坛 General 主题（topic_id == 1）顶层非 Reply 消息通常无 reply_to 字段
            return int(topic_id) == 1
        top_id = getattr(reply_to, "reply_to_top_id", None)
        reply_msg_id = getattr(reply_to, "reply_to_msg_id", None)
        # D3 / R01：直接引用本方消息优先于 top_id 校验
        if sent_message_id is not None and reply_msg_id is not None and int(reply_msg_id) == int(sent_message_id):
            return True
        if own_sent_msg_ids and reply_msg_id is not None and int(reply_msg_id) in own_sent_msg_ids:
            return True
        if top_id is not None:
            return int(top_id) == int(topic_id)
        if reply_msg_id is not None and int(reply_msg_id) == int(topic_id):
            return True
        return False

    @staticmethod
    def _extract_message_date(msg: Any) -> Optional[datetime]:
        dt = getattr(msg, "date", None)
        if not isinstance(dt, datetime):
            return None
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    @staticmethod
    def _is_direct_reply(msg: Any, sent_message_id: Optional[int]) -> bool:
        if not sent_message_id:
            return False
        reply_to = getattr(msg, "reply_to", None)
        if not reply_to:
            return False
        reply_msg_id = getattr(reply_to, "reply_to_msg_id", None)
        return reply_msg_id is not None and int(reply_msg_id) == int(sent_message_id)

    @staticmethod
    def _is_reply_to_other_message(
        msg: Any,
        sent_message_id: Optional[int],
        topic_id: Optional[int],
    ) -> bool:
        """
        防串房核心规则：当消息不是直接回复本条 sent_message_id 时，
        若其 reply_to_msg_id 明确指向其他普通消息（既非 sent_message_id 也非论坛 topic_id，
        含 sent_message_id 缺失导致目标未知的情况），一律判定为非本方直回，防止误当广播放行。
        """
        reply_to = getattr(msg, "reply_to", None)
        if not reply_to:
            return False
        reply_msg_id = getattr(reply_to, "reply_to_msg_id", None)
        if reply_msg_id is None:
            return False
        if sent_message_id is not None and int(reply_msg_id) == int(sent_message_id):
            return False
        if topic_id is not None and int(reply_msg_id) == int(topic_id):
            # 论坛顶层普通发言在 Telethon 中表现为 reply_to_msg_id == topic_id
            return False
        return True

    @staticmethod
    def _utf16_span_to_py_span(text: str, offset: int, length: int) -> Optional[tuple[int, int]]:
        """将 Telegram UTF-16 码元区间 (offset, length) 精确映射为 Python 字符索引区间 [start, end)。"""
        if not text or offset < 0 or length <= 0:
            return None
        target_start = offset
        target_end = offset + length
        py_start: Optional[int] = None
        py_end: Optional[int] = None
        utf16_pos = 0
        for idx, ch in enumerate(text):
            if py_start is None and utf16_pos >= target_start:
                py_start = idx
            utf16_pos += 2 if ord(ch) > 0xFFFF else 1
            if py_start is not None and utf16_pos >= target_end:
                py_end = idx + 1
                break
        if py_start is None:
            return None
        if py_end is None:
            py_end = len(text)
        return (py_start, py_end)

    @staticmethod
    def _is_command_placeholder_mention(text: str, at_index: int) -> bool:
        """判断位于 at_index 的 @token 是否属于帮助文案中的命令参数占位符（如 `.请离 @道友`）。"""
        if not text or at_index <= 0:
            return False
        return bool(_CMD_PLACEHOLDER_PREFIX_RE.search(text[:at_index]))

    @staticmethod
    def _slice_utf16(text: str, offset: int, length: int) -> str:
        """按 Telegram UTF-16 码元偏移安全截取实体文本，避免 emoji（如 🗝️）导致 Python 索引错位。"""
        if not text or offset < 0 or length <= 0:
            return ""
        raw = text.encode("utf-16-le")
        start_byte = offset * 2
        end_byte = (offset + length) * 2
        if start_byte >= len(raw):
            return ""
        return raw[start_byte:end_byte].decode("utf-16-le", errors="ignore")

    @staticmethod
    def _extract_tg_user_id_from_url(url: Any) -> Optional[int]:
        """从 MessageEntityTextUrl 的 tg://user?id=... 或 tg://openmessage?user_id=... 解析目标用户 ID。"""
        if not isinstance(url, str):
            return None
        raw = url.strip()
        if not raw.lower().startswith("tg://"):
            return None
        parsed = urlparse(raw)
        host = (parsed.netloc or "").lower()
        qs = parse_qs(parsed.query)
        uid_values: list[str] = []
        if host == "user":
            uid_values = qs.get("id", [])
        elif host == "openmessage":
            uid_values = qs.get("user_id", [])
        for val in uid_values:
            val_clean = val.strip()
            if val_clean.isdigit():
                return int(val_clean)
        return None

    @staticmethod
    def _extract_account_identity_handles(account: Account) -> list[str]:
        """从 account.custom_vars_json 中仅按白名单身份键提取本方道号/昵称/用户名句柄。"""
        raw_vars = getattr(account, "custom_vars_json", None)
        if not raw_vars:
            return []
        parsed: Any = None
        if isinstance(raw_vars, dict):
            parsed = raw_vars
        elif isinstance(raw_vars, str):
            try:
                parsed = json.loads(raw_vars)
            except Exception:
                return []
        if not isinstance(parsed, dict):
            return []

        lower_key_map = {str(k).strip().lower(): v for k, v in parsed.items()}
        handles: list[str] = []
        for key in _ACCOUNT_IDENTITY_VAR_KEYS:
            val = parsed.get(key)
            if val is None:
                val = lower_key_map.get(key.lower())
            if isinstance(val, str) and val.strip():
                cleaned = val.strip().lstrip("@")
                if cleaned and cleaned not in handles:
                    handles.append(cleaned)
        return handles

    @staticmethod
    def _extract_account_usernames(account: Any) -> list[str]:
        """优先从 Account.username 提取 Telegram 用户名，再合并 custom_vars_json 中的 username / tg_username（去 @ 转小写并去重）。"""
        usernames: list[str] = []

        # 优先使用持久化列 Account.username（同时兼容 dict 形态对象）
        col_username = (
            account.get("username")
            if isinstance(account, dict)
            else getattr(account, "username", None)
        )
        if isinstance(col_username, str) and col_username.strip():
            cleaned = col_username.strip().lstrip("@").strip().lower()
            if cleaned:
                usernames.append(cleaned)

        raw_vars = (
            account.get("custom_vars_json", account.get("custom_vars"))
            if isinstance(account, dict)
            else getattr(account, "custom_vars_json", None)
        )
        if not raw_vars:
            return usernames
        custom_vars = raw_vars if isinstance(raw_vars, dict) else parse_json_dict(raw_vars)
        if not isinstance(custom_vars, dict) or not custom_vars:
            return usernames
        lower_map = {str(k).strip().lower(): v for k, v in custom_vars.items()}
        for key in ("username", "tg_username"):
            val = custom_vars.get(key)
            if val is None:
                val = lower_map.get(key)
            if isinstance(val, str) and val.strip():
                cleaned = val.strip().lstrip("@").strip().lower()
                if cleaned and cleaned not in usernames:
                    usernames.append(cleaned)
        return usernames

    @staticmethod
    def _backfill_account_identity(
        own_account_identities: Optional[dict[int, dict[str, Any]]],
        account_id: Optional[int],
        session: TelethonSendSession,
    ) -> None:
        """连接后将实采到的 self_user_id / username / 显示名动态回填至共享身份表。"""
        if own_account_identities is None or account_id is None:
            return
        aid = int(account_id)
        entry = own_account_identities.setdefault(
            aid,
            {
                "name": "",
                "usernames": set(),
                "user_id": None,
                "extra_handles": set(),
                "display_names": set(),
            },
        )
        if session.self_user_id is not None:
            entry["user_id"] = int(session.self_user_id)
        usernames = entry.setdefault("usernames", set())
        if not isinstance(usernames, set):
            usernames = set(usernames or ())
            entry["usernames"] = usernames
        if session.self_username:
            usernames.add(session.self_username.strip().lstrip("@").lower())
        for extra_u in session.self_extra_usernames or ():
            if isinstance(extra_u, str) and extra_u.strip():
                usernames.add(extra_u.strip().lstrip("@").lower())
        display_names = entry.setdefault("display_names", set())
        if not isinstance(display_names, set):
            display_names = set(display_names or ())
            entry["display_names"] = display_names
        for disp in (session.self_first_name, session.self_full_name):
            if isinstance(disp, str) and disp.strip():
                display_names.add(disp.strip())

    @staticmethod
    def _build_identity_index(
        *,
        own_account_names: Optional[dict[int, str]] = None,
        own_account_identities: Optional[dict[int, dict[str, Any]]] = None,
    ) -> dict[str, Any]:
        """构建参与账号多维身份索引并识别同局昵称碰撞集合。"""
        uid_to_accs: dict[int, set[int]] = {}
        username_to_accs: dict[str, set[int]] = {}
        display_name_to_accs: dict[str, set[int]] = {}
        raw_display_names_by_acc: dict[int, set[str]] = {}

        def _add_display(aid: int, raw_name: Any) -> None:
            if not isinstance(raw_name, str):
                return
            stripped = raw_name.strip()
            if not stripped:
                return
            norm = stripped.lstrip("@").lower()
            if not norm:
                return
            display_name_to_accs.setdefault(norm, set()).add(aid)
            raw_display_names_by_acc.setdefault(aid, set()).add(stripped)

        def _add_username(aid: int, raw_u: Any) -> None:
            if not isinstance(raw_u, str):
                return
            norm = raw_u.strip().lstrip("@").lower()
            if norm:
                username_to_accs.setdefault(norm, set()).add(aid)

        for aid_raw, name in (own_account_names or {}).items():
            if aid_raw is None:
                continue
            _add_display(int(aid_raw), name)

        for aid_raw, info in (own_account_identities or {}).items():
            if aid_raw is None or not isinstance(info, dict):
                continue
            aid = int(aid_raw)
            uid_val = info.get("user_id")
            if isinstance(uid_val, int) and not isinstance(uid_val, bool) and uid_val > 0:
                uid_to_accs.setdefault(uid_val, set()).add(aid)
            elif isinstance(uid_val, str) and uid_val.strip().isdigit():
                uid_int = int(uid_val.strip())
                if uid_int > 0:
                    uid_to_accs.setdefault(uid_int, set()).add(aid)
            for u in info.get("usernames") or ():
                _add_username(aid, u)
            _add_display(aid, info.get("name"))
            for dn in info.get("display_names") or ():
                _add_display(aid, dn)
            for eh in info.get("extra_handles") or ():
                if isinstance(eh, str) and eh.strip():
                    norm_eh = eh.strip().lstrip("@").lower()
                    if norm_eh and norm_eh not in username_to_accs:
                        _add_display(aid, eh)

        collided_names: set[str] = {
            norm for norm, accs in display_name_to_accs.items() if len(accs) >= 2
        }
        collided_raw_names: set[str] = {
            raw
            for names in raw_display_names_by_acc.values()
            for raw in names
            if raw.lstrip("@").lower() in collided_names
        }
        return {
            "uid_to_accs": uid_to_accs,
            "username_to_accs": username_to_accs,
            "display_name_to_accs": display_name_to_accs,
            "raw_display_names_by_acc": raw_display_names_by_acc,
            "collided_names": collided_names,
            "collided_raw_names": collided_raw_names,
        }

    @staticmethod
    def _get_message_text(msg: Any) -> str:
        text = getattr(msg, "raw_text", None)
        if text is None:
            text = getattr(msg, "message", None)
        if text is None:
            text = getattr(msg, "text", None)
        return str(text or "")

    @staticmethod
    def _classify_sender_mention(
        msg: Any,
        text: str,
        *,
        self_user_id: Optional[int] = None,
        self_username: Optional[str] = None,
        self_first_name: Optional[str] = None,
        account_name: Optional[str] = None,
        self_extra_handles: Optional[Iterable[str]] = None,
        collided_names: Optional[set[str]] = None,
        self_usernames: Optional[Iterable[str]] = None,
    ) -> tuple[bool, bool]:
        """
        识别非 Reply 消息中的 @mention / MentionName / TextUrl(tg://user) 归属：
        返回 (is_self_mention, mentions_other_only)。
        同局碰撞昵称（collided_names）绝不作为本方 @mention 匹配依据，仅保留权威 UID 与唯一 @username。
        """
        collided = collided_names or set()
        self_handles: set[str] = set()
        # 权威用户名始终保留
        for raw_u in [self_username, *(list(self_usernames) if self_usernames is not None else [])]:
            if isinstance(raw_u, str) and raw_u.strip():
                self_handles.add(raw_u.strip().lstrip("@").lower())
        # 显示名/自定义别名：若命中同局碰撞昵称则剔除
        raw_display_handles: list[Any] = [account_name, self_first_name]
        if self_extra_handles is not None:
            raw_display_handles.extend(self_extra_handles)
        for raw in raw_display_handles:
            if isinstance(raw, str) and raw.strip():
                norm = raw.strip().lstrip("@").lower()
                if norm and norm not in collided:
                    self_handles.add(norm)

        is_self = False
        mentions_other = False
        # 记录已由权威 UID 实体（user_id / tg://user）定性的 Python 文本跨度，禁止同一段文本被别名正则覆盖
        uid_entity_spans: list[tuple[int, int]] = []

        def _overlaps_uid_span(start_idx: int, end_idx: int) -> bool:
            return any(start_idx < ue and end_idx > us for us, ue in uid_entity_spans)

        entities = getattr(msg, "entities", None) or []
        non_uid_mention_entities: list[Any] = []

        # 第一遍：优先处理携带明确用户 ID 的权威实体，按跨度锁定归属
        for ent in entities:
            ent_uid = getattr(ent, "user_id", None)
            if ent_uid is None:
                # 兼容 HTML <a href="tg://user?id=..."> / tg://openmessage?user_id=... 的用户提及实体
                ent_uid = MessageEngine._extract_tg_user_id_from_url(getattr(ent, "url", None))
            if ent_uid is not None:
                if self_user_id is not None:
                    if int(ent_uid) == int(self_user_id):
                        is_self = True
                    else:
                        mentions_other = True
                    offset = getattr(ent, "offset", None)
                    length = getattr(ent, "length", None)
                    if isinstance(offset, int) and isinstance(length, int) and length > 0:
                        py_span = MessageEngine._utf16_span_to_py_span(text, offset, length)
                        if py_span is not None:
                            uid_entity_spans.append(py_span)
                else:
                    mentions_other = True
                continue
            cls_name = type(ent).__name__
            if "Mention" in cls_name:
                non_uid_mention_entities.append(ent)

        # 第二遍：处理无 UID 的 Mention 实体（跳过已由 UID 锁定的跨度及命令占位符）
        for ent in non_uid_mention_entities:
            offset = getattr(ent, "offset", None)
            length = getattr(ent, "length", None)
            if isinstance(offset, int) and isinstance(length, int) and length > 0:
                py_span = MessageEngine._utf16_span_to_py_span(text, offset, length)
                if py_span is None:
                    continue
                py_start, py_end = py_span
                if _overlaps_uid_span(py_start, py_end):
                    continue
                if MessageEngine._is_command_placeholder_mention(text, py_start):
                    continue
                token = text[py_start:py_end].strip().lstrip("@").lower()
                if token:
                    if token in self_handles:
                        is_self = True
                    else:
                        mentions_other = True

        # 第三遍：全文 @token 正则兜底（同样跳过已由 UID 锁定的跨度及命令占位符，保留其他独立真实提及）
        for match in re.finditer(r"(?<![A-Za-z0-9_])@([^\s@,:：，。!！?？()（）\[\]【】]+)", text):
            if _overlaps_uid_span(match.start(), match.end()):
                continue
            if MessageEngine._is_command_placeholder_mention(text, match.start()):
                continue
            token = match.group(1).strip().lower()
            if not token:
                continue
            if token in self_handles:
                is_self = True
            else:
                mentions_other = True

        return is_self, (mentions_other and not is_self)

    @staticmethod
    def _find_mentioned_account_id(
        text: str,
        own_account_names: Optional[dict[int, str]],
    ) -> Optional[int]:
        """在广播文本中按 @名称 或唯一名称匹配命中归属的己方参与账号 ID。"""
        if not own_account_names or not text:
            return None
        at_tokens = {
            m.group(1).strip().lower()
            for m in re.finditer(r"(?<![A-Za-z0-9_])@([^\s@,:：，。!！?？()（）\[\]【】]+)", text)
            if m.group(1).strip()
        }
        if at_tokens:
            at_hits = [
                int(aid)
                for aid, name in own_account_names.items()
                if isinstance(name, str) and name.strip() and name.strip().lstrip("@").lower() in at_tokens
            ]
            if len(at_hits) == 1:
                return at_hits[0]
        name_hits = [
            int(aid)
            for aid, name in own_account_names.items()
            if isinstance(name, str) and name.strip() and name.strip() in text
        ]
        if len(name_hits) == 1:
            return name_hits[0]
        return None

    @staticmethod
    def _resolve_p1_broadcast_target(
        msg: Any,
        text: str,
        *,
        self_acc_id: Optional[int],
        self_user_id: Optional[int] = None,
        self_username: Optional[str] = None,
        self_first_name: Optional[str] = None,
        self_full_name: Optional[str] = None,
        account_name: Optional[str] = None,
        self_extra_handles: Optional[Iterable[str]] = None,
        own_account_names: Optional[dict[int, str]] = None,
        ownership_token: Optional[str] = None,
        own_account_identities: Optional[dict[int, dict[str, Any]]] = None,
        self_usernames: Optional[Iterable[str]] = None,
    ) -> tuple[bool, Optional[int], bool, list[int]]:
        """
        CR-PLAN-01B / CR-CODE-01 / CR-01 统一广播 P1 身份裁决（返回 (matched, target_acc_id, ambiguous, candidates)）：
        1. 权威 UID 实体（MessageEntityMentionName / TextUrl tg://user）最高优先，锁定对应文本跨度；
           先匹配本方 self_user_id 与参战账号 uid_to_accs（支持首轮即精准识别队友 UID）；
           任一未知外部 UID 一律判外部身份冲突拒绝归因，绝不被文本昵称覆盖；
        2. 显式非 UID Mention 实体与全文 @token（跳过 UID 锁定跨度与命令占位符）按：
           唯一 @username > 碰撞昵称歧义标记 > 非碰撞显示名 核对；
           存在任何外部 @token 一律拒绝归因；
           仅命中碰撞昵称且无权威 UID / 唯一 @username 区分时返回 (True, None, True, sorted_candidates)，
           严禁回退观察者 self_acc_id；
        3. 纯文本无显式提及广播：先匹配参战账号显示名（命中 >=2 个账号时判碰撞歧义，严禁回退观察者），
           命中 1 个精准归因；无任何参战名命中时沿用本方非碰撞名 / 归属标识 / 无归属共享广播规则。
        """
        idx = MessageEngine._build_identity_index(
            own_account_names=own_account_names,
            own_account_identities=own_account_identities,
        )
        uid_to_accs: dict[int, set[int]] = idx["uid_to_accs"]
        username_to_accs: dict[str, set[int]] = idx["username_to_accs"]
        display_name_to_accs: dict[str, set[int]] = idx["display_name_to_accs"]
        raw_display_names_by_acc: dict[int, set[str]] = idx["raw_display_names_by_acc"]
        collided_names: set[str] = idx["collided_names"]

        local_self_usernames: set[str] = set()
        for raw_u in [self_username, *(list(self_usernames) if self_usernames is not None else [])]:
            if isinstance(raw_u, str) and raw_u.strip():
                local_self_usernames.add(raw_u.strip().lstrip("@").lower())

        local_self_unique_handles: set[str] = set()
        raw_self_handles: list[Any] = [account_name, self_first_name, self_full_name]
        if self_extra_handles is not None:
            raw_self_handles.extend(self_extra_handles)
        for raw in raw_self_handles:
            if isinstance(raw, str) and raw.strip():
                norm = raw.strip().lstrip("@").lower()
                if norm and norm not in collided_names:
                    local_self_unique_handles.add(norm)

        uid_entity_spans: list[tuple[int, int]] = []

        def _overlaps_uid_span(start_idx: int, end_idx: int) -> bool:
            return any(start_idx < ue and end_idx > us for us, ue in uid_entity_spans)

        self_uid_hit = False
        external_uid_hit = False
        uid_matched_accs: set[int] = set()
        non_uid_mention_entities: list[Any] = []
        entities = getattr(msg, "entities", None) or []

        for ent in entities:
            ent_uid = getattr(ent, "user_id", None)
            if ent_uid is None:
                ent_uid = MessageEngine._extract_tg_user_id_from_url(getattr(ent, "url", None))
            if ent_uid is not None:
                offset = getattr(ent, "offset", None)
                length = getattr(ent, "length", None)
                if isinstance(offset, int) and isinstance(length, int) and length > 0:
                    py_span = MessageEngine._utf16_span_to_py_span(text, offset, length)
                    if py_span is not None:
                        uid_entity_spans.append(py_span)
                ent_uid_int = int(ent_uid)
                matched_this_uid = False
                if self_user_id is not None and ent_uid_int == int(self_user_id):
                    self_uid_hit = True
                    matched_this_uid = True
                    if self_acc_id is not None:
                        uid_matched_accs.add(int(self_acc_id))
                if ent_uid_int in uid_to_accs:
                    matched_this_uid = True
                    uid_matched_accs.update(uid_to_accs[ent_uid_int])
                if not matched_this_uid:
                    external_uid_hit = True
                continue
            cls_name = type(ent).__name__
            if "Mention" in cls_name:
                non_uid_mention_entities.append(ent)

        if external_uid_hit:
            return False, None, False, []

        explicit_tokens: set[str] = set()
        for ent in non_uid_mention_entities:
            offset = getattr(ent, "offset", None)
            length = getattr(ent, "length", None)
            if isinstance(offset, int) and isinstance(length, int) and length > 0:
                py_span = MessageEngine._utf16_span_to_py_span(text, offset, length)
                if py_span is None:
                    continue
                py_start, py_end = py_span
                if _overlaps_uid_span(py_start, py_end):
                    continue
                if MessageEngine._is_command_placeholder_mention(text, py_start):
                    continue
                tok = text[py_start:py_end].strip().lstrip("@").lower()
                if tok:
                    explicit_tokens.add(tok)

        for match in re.finditer(
            r"(?<![A-Za-z0-9_])@([^\s@,:：，。!！?？()（）\[\]【】]+)", text
        ):
            if _overlaps_uid_span(match.start(), match.end()):
                continue
            if MessageEngine._is_command_placeholder_mention(text, match.start()):
                continue
            tok = match.group(1).strip().lower()
            if tok:
                explicit_tokens.add(tok)

        self_username_hit = False
        self_display_hit = False
        external_at_hit = False
        collided_at_hit = False
        collided_candidates: set[int] = set()
        username_matched_accs: set[int] = set()
        display_matched_accs: set[int] = set()

        for tok in explicit_tokens:
            u_accs = username_to_accs.get(tok) or set()
            is_self_u = tok in local_self_usernames
            if u_accs or is_self_u:
                if is_self_u:
                    self_username_hit = True
                    if self_acc_id is not None:
                        username_matched_accs.add(int(self_acc_id))
                if u_accs:
                    username_matched_accs.update(u_accs)
                continue

            d_accs = display_name_to_accs.get(tok) or set()
            if tok in collided_names:
                collided_at_hit = True
                collided_candidates.update(d_accs)
                continue

            is_self_d = tok in local_self_unique_handles
            if is_self_d or d_accs:
                if is_self_d:
                    self_display_hit = True
                    if self_acc_id is not None:
                        display_matched_accs.add(int(self_acc_id))
                if d_accs:
                    display_matched_accs.update(d_accs)
                continue

            external_at_hit = True

        if external_at_hit:
            return False, None, False, []

        # CR-C01：保留外人冲突排除后，严格按 UID > 唯一 @username > 非碰撞显式名 分层裁决；同级不唯一仅暂停本局
        if uid_matched_accs:
            if len(uid_matched_accs) == 1 and not (self_uid_hit and self_acc_id is None):
                return True, next(iter(uid_matched_accs)), False, []
            return True, None, True, sorted(uid_matched_accs)
        if self_uid_hit:
            return True, self_acc_id, False, []

        if username_matched_accs:
            if len(username_matched_accs) == 1 and not (self_username_hit and self_acc_id is None):
                return True, next(iter(username_matched_accs)), False, []
            return True, None, True, sorted(username_matched_accs)
        if self_username_hit:
            return True, self_acc_id, False, []

        if display_matched_accs or collided_at_hit:
            all_display_at_accs = display_matched_accs | collided_candidates
            if (
                len(all_display_at_accs) == 1
                and not collided_at_hit
                and not (self_display_hit and self_acc_id is None)
            ):
                return True, next(iter(all_display_at_accs)), False, []
            if all_display_at_accs:
                return True, None, True, sorted(all_display_at_accs)
            if self_display_hit and not collided_at_hit:
                return True, self_acc_id, False, []
            return True, None, True, []

        # 纯文本无显式提及广播：先匹配参战账号显示名（碰撞 >=2 直接判歧义停本局，绝不回退观察者）
        plain_hits = {
            aid
            for aid, names in raw_display_names_by_acc.items()
            if any(n in text for n in names)
        }
        if len(plain_hits) >= 2:
            return True, None, True, sorted(plain_hits)
        if len(plain_hits) == 1:
            return True, next(iter(plain_hits)), False, []

        mentions_self_name = any(
            isinstance(s, str)
            and bool(s)
            and s in text
            and s.strip().lstrip("@").lower() not in collided_names
            for s in (account_name, self_first_name, self_full_name)
        )
        ownership_is_collided = bool(
            ownership_token and ownership_token.strip().lstrip("@").lower() in collided_names
        )
        if (
            mentions_self_name
            or (ownership_token is not None and not ownership_is_collided and ownership_token in text)
            or ownership_token is None
        ):
            return True, self_acc_id, False, []
        return False, None, False, []

    @staticmethod
    async def _await_with_stop(
        coro: Awaitable[Any],
        *,
        stop_event: Optional[asyncio.Event],
        deadline: Optional[float] = None,
        clock: Optional[Callable[[], float]] = None,
    ) -> tuple[bool, bool, Any]:
        """
        CR-CODE-04：在 stop_event 与 deadline 双重约束下等待任意异步 Telegram I/O，
        返回 (aborted_by_stop, timed_out, result)，取消/超窗时立即取消挂起任务。
        """
        now_fn = clock or asyncio.get_running_loop().time
        if stop_event is not None and stop_event.is_set():
            close_fn = getattr(coro, "close", None)
            if callable(close_fn):
                close_fn()
            return True, False, None
        timeout: Optional[float] = None
        if deadline is not None:
            rem = float(deadline) - now_fn()
            if rem <= 0:
                close_fn = getattr(coro, "close", None)
                if callable(close_fn):
                    close_fn()
                return False, True, None
            timeout = rem

        io_task = asyncio.ensure_future(coro)
        stop_task: Optional[asyncio.Task[Any]] = None
        wait_set: set[asyncio.Future[Any]] = {io_task}
        if stop_event is not None:
            stop_task = asyncio.ensure_future(stop_event.wait())
            wait_set.add(stop_task)
        try:
            done, pending = await asyncio.wait(
                wait_set,
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task is not None and stop_task in done:
                io_task.cancel()
                try:
                    await io_task
                except (asyncio.CancelledError, Exception):
                    pass
                return True, False, None
            if io_task in done:
                if stop_task is not None and not stop_task.done():
                    stop_task.cancel()
                    try:
                        await stop_task
                    except (asyncio.CancelledError, Exception):
                        pass
                return False, False, io_task.result()
            for t in pending:
                t.cancel()
            for t in pending:
                try:
                    await t
                except (asyncio.CancelledError, Exception):
                    pass
            return False, True, None
        except asyncio.CancelledError:
            for t in wait_set:
                if not t.done():
                    t.cancel()
            for t in wait_set:
                try:
                    await t
                except (asyncio.CancelledError, Exception):
                    pass
            raise

    @staticmethod
    async def _interruptible_sleep(seconds: float, stop_event: Optional[asyncio.Event]) -> bool:
        if seconds <= 0:
            return True
        if stop_event is None:
            await asyncio.sleep(seconds)
            return True
        if stop_event.is_set():
            return False
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
            return False
        except TimeoutError:
            return True

    async def send(
        self,
        account: Account,
        group: Group,
        content: str,
        max_retries: int = 3,
        session: Optional[TelethonSendSession] = None,
        stop_event: Optional[asyncio.Event] = None,
        before_send_check: Optional[Callable[[], Awaitable[Optional[str]]]] = None,
    ) -> SendResult:
        start = time_module.time()

        # CR-01 防御底线：任何入口发信均拦截显式停用账号（兼容未落库测试对象 is_active=None）
        if getattr(account, "is_active", True) is False:
            return SendResult(
                success=False,
                error="Account is disabled/inactive",
                execution_time_ms=(time_module.time() - start) * 1000,
            )

        if not content or not content.strip():
            return SendResult(
                success=False,
                error="Empty message content",
                execution_time_ms=(time_module.time() - start) * 1000,
            )

        if account.account_type != AccountType.USER:
            return SendResult(
                success=False,
                error=f"Unsupported account type: {account.account_type}",
                execution_time_ms=(time_module.time() - start) * 1000,
            )
        return await self._send_via_telethon(
            account,
            group,
            content,
            max_retries,
            start,
            session=session,
            stop_event=stop_event,
            before_send_check=before_send_check,
        )

    async def send_and_wait_reply(
        self,
        account: Account,
        group: Group,
        content: str,
        *,
        bot_identifier: Optional[str] = None,
        timeout_seconds: float = 15.0,
        poll_interval_seconds: float = 1.0,
        extract_vars: Optional[dict[str, str]] = None,
        required_vars: Optional[list[str]] = None,
        success_keywords: Optional[list[str]] = None,
        failure_keywords: Optional[list[str]] = None,
        human_verify_keywords: Optional[list[str]] = None,
        quota_exhausted_keywords: Optional[list[str]] = None,
        quota_exhausted_regex: Optional[str] = None,
        regex_timeout_seconds: Optional[float] = None,
        retry_keywords: Optional[list[str]] = None,
        p1_after_message_id: Optional[int] = None,
        recheck_message_ids: Optional[set[int]] = None,
        own_sent_msg_ids: Optional[set[int]] = None,
        own_sent_msg_accounts: Optional[dict[int, int]] = None,
        own_account_names: Optional[dict[int, str]] = None,
        own_account_identities: Optional[dict[int, dict[str, Any]]] = None,
        match_contains: Optional[str] = None,
        reply_match_mode: str = "any",
        ownership_match: Optional[str] = None,
        allow_broadcast_keywords: Optional[list[str]] = None,
        absolute_deadline: Optional[float] = None,
        clock: Optional[Callable[[], float]] = None,
        normalize_dot_prefix: bool = False,
        ctx: Optional[dict[str, Any]] = None,
        vars_map: Optional[dict[str, Any]] = None,
        render: bool = False,
        max_retries: int = 1,
        session: Optional[TelethonSendSession] = None,
        stop_event: Optional[asyncio.Event] = None,
        before_send_check: Optional[Callable[[], Awaitable[Optional[str]]]] = None,
    ) -> InteractiveResult:
        """发送命令并复用同一 Telethon 短连接按 min_id 轮询 Bot 回复与提取变量。"""
        start = time_module.time()

        if getattr(account, "is_active", True) is False:
            return InteractiveResult(
                success=False,
                status="send_failed",
                error="Account is disabled/inactive",
                execution_time_ms=(time_module.time() - start) * 1000,
            )

        final_content = content
        if render or normalize_dot_prefix:
            try:
                if render:
                    final_content = render_template(
                        content,
                        ctx=ctx,
                        account=account,
                        vars_map=vars_map,
                        normalize_dot_prefix=normalize_dot_prefix,
                    )
                elif normalize_dot_prefix and final_content.startswith("。"):
                    final_content = "." + final_content[1:]
            except TemplateRenderError as exc:
                return InteractiveResult(
                    success=False,
                    status="send_failed",
                    error=str(exc),
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

        owns_session = session is None
        active_session = session or TelethonSendSession(account=account)
        loop = asyncio.get_running_loop()
        now_fn = clock or loop.time

        try:
            # CR-C03 / D-04 / R07：发送前统一预采新鲜边界并预解析 self_user_id 与多 Bot TypedPeer（严格前置在安全门禁与截止窗之前）
            pre_send_min_id: Optional[int] = None
            pre_resolved_bot_filter: Optional[ResolvedBotFilter] = None
            try:
                pre_client = await self._ensure_session_client_for_account(active_session, account)
                if pre_client is not None:
                    try:
                        pre_entity, pre_topic, pre_from_cache, pre_entry = (
                            await self._resolve_target_for_session(
                                pre_client,
                                account,
                                group,
                                session=active_session,
                                allow_process_cache=True,
                            )
                        )
                    except Exception as pre_resolve_exc:
                        if self._is_deterministic_target_resolve_error(
                            pre_resolve_exc, has_topic=True
                        ):
                            return InteractiveResult(
                                success=False,
                                status="send_failed",
                                sent_message_id=None,
                                error=str(pre_resolve_exc),
                                execution_time_ms=(time_module.time() - start) * 1000,
                            )
                        raise
                    try:
                        latest_before = await self._fetch_recent_messages(
                            pre_client, pre_entity, min_id=0, limit=1
                        )
                    except Exception as fetch_exc:
                        if pre_from_cache and self._is_entity_cache_invalid_error(
                            fetch_exc, has_topic=bool(pre_topic)
                        ):
                            prev_pre_topic = pre_topic
                            self._evict_target_cache(
                                account,
                                group,
                                session=active_session,
                                expected_entry=pre_entry,
                            )
                            if stop_event is not None and stop_event.is_set():
                                return InteractiveResult(
                                    success=False,
                                    status="aborted",
                                    sent_message_id=None,
                                    error="发送前运行已被中止或失锁",
                                    execution_time_ms=(time_module.time() - start) * 1000,
                                )
                            if absolute_deadline is not None and now_fn() > float(absolute_deadline):
                                return InteractiveResult(
                                    success=False,
                                    status="aborted",
                                    sent_message_id=None,
                                    error="发送前预解析已超过批次截止时间窗",
                                    execution_time_ms=(time_module.time() - start) * 1000,
                                )
                            new_pre_entry: Optional[_CachedTargetEntity] = None
                            try:
                                pre_entity, pre_topic, _, new_pre_entry = (
                                    await self._resolve_target_for_session(
                                        pre_client,
                                        account,
                                        group,
                                        session=active_session,
                                        allow_process_cache=False,
                                    )
                                )
                                latest_before = await self._fetch_recent_messages(
                                    pre_client, pre_entity, min_id=0, limit=1
                                )
                            except Exception as retry_exc:
                                if self._is_deterministic_target_resolve_error(
                                    retry_exc, has_topic=True
                                ):
                                    if new_pre_entry is not None:
                                        self._evict_target_cache(
                                            account,
                                            group,
                                            session=active_session,
                                            expected_entry=new_pre_entry,
                                        )
                                    else:
                                        self._clear_session_target(active_session, group)
                                    return InteractiveResult(
                                        success=False,
                                        status="send_failed",
                                        sent_message_id=None,
                                        error=str(retry_exc),
                                        execution_time_ms=(time_module.time() - start) * 1000,
                                    )
                                raise
                        else:
                            raise
                    if latest_before:
                        first_id = getattr(latest_before[0], "id", None)
                        if isinstance(first_id, int) and not isinstance(first_id, bool) and first_id > 0:
                            pre_send_min_id = first_id
                    await active_session.ensure_self_user_id(pre_client)
                    pre_resolved_bot_filter = await self._resolve_bot_filter(
                        pre_client, active_session, bot_identifier
                    )
            except asyncio.CancelledError:
                raise
            except _SessionAccountMismatchError as exc:
                return InteractiveResult(
                    success=False,
                    status="send_failed",
                    sent_message_id=None,
                    error=str(exc),
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            except FloodWaitError as exc:
                return InteractiveResult(
                    success=False,
                    status="send_failed",
                    sent_message_id=None,
                    error=f"FloodWait: {exc.seconds}s",
                    flood_wait_seconds=float(exc.seconds),
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            except _PROTECTED_TELETHON_ERRORS as exc:
                return InteractiveResult(
                    success=False,
                    status="send_failed",
                    sent_message_id=None,
                    error=str(exc),
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            except Exception as exc:
                logger.debug(f"Pre-send baseline/identity pre-resolve skipped: {exc}")

            # CR-C01 / R07：预采与预解析返回后、真正调用 send 前硬校验中止、失锁与绝对截止窗（跨窗 0 发信）
            if stop_event is not None and stop_event.is_set():
                return InteractiveResult(
                    success=False,
                    status="aborted",
                    sent_message_id=None,
                    error="发送前运行已被中止或失锁",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            if before_send_check is not None:
                pre_abort_err = await before_send_check()
                if pre_abort_err:
                    return InteractiveResult(
                        success=False,
                        status="aborted",
                        sent_message_id=None,
                        error=pre_abort_err,
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )
            if absolute_deadline is not None and now_fn() > float(absolute_deadline):
                return InteractiveResult(
                    success=False,
                    status="aborted",
                    sent_message_id=None,
                    error="发送前预解析已超过批次截止时间窗",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            send_res = await self.send(
                account,
                group,
                final_content,
                max_retries=max_retries,
                session=active_session,
                stop_event=stop_event,
                before_send_check=before_send_check,
            )
            if not send_res.success:
                return InteractiveResult(
                    success=False,
                    status="aborted" if send_res.aborted else "send_failed",
                    sent_message_id=send_res.message_id,
                    error=send_res.error or "发送失败",
                    flood_wait_seconds=send_res.flood_wait_seconds,
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            sent_msg_id = send_res.message_id
            # CR-C03：既无 sent_msg_id 又无发送前新鲜边界时，严禁 min_id=0 扫历史旧消息，必须 Fail-Closed
            if sent_msg_id is not None and sent_msg_id > 0:
                min_id = sent_msg_id
            elif pre_send_min_id is not None and pre_send_min_id > 0:
                min_id = pre_send_min_id
            else:
                diag_missing = _PollDiagnostics()
                fallback_filter = pre_resolved_bot_filter or self._parse_bot_identifiers(bot_identifier)
                cached_missing = active_session.resolved_targets.get(group.id)
                missing_topic_id = cached_missing[1] if cached_missing is not None else None
                self._emit_timeout_diagnostics(
                    event="send_and_wait_reply_timeout",
                    level="WARNING",
                    account=account,
                    group=group,
                    topic_id=missing_topic_id,
                    sent_msg_id=sent_msg_id,
                    min_id=0,
                    bot_filter=fallback_filter,
                    diag=diag_missing,
                    elapsed_ms=(time_module.time() - start) * 1000,
                    deadline_expired=False,
                    extra={
                        "reply_match_mode": str(reply_match_mode or "any"),
                        "timeout_seconds": timeout_seconds,
                        "fail_closed_reason": "missing_fresh_min_id",
                    },
                )
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    sent_message_id=sent_msg_id,
                    error="无法确定发送后消息新鲜边界（sent_message_id 缺失且无历史基线），已按安全策略终止轮询",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            client = await self._ensure_session_client_for_account(active_session, account)
            if not client:
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    sent_message_id=sent_msg_id,
                    error="发送成功但连接已断开，无法获取回复",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            entity, topic_id, from_process_cache, current_entry = (
                await self._resolve_target_for_session(
                    client,
                    account,
                    group,
                    session=active_session,
                    allow_process_cache=True,
                )
            )
            poll_cache_self_healed = False

            self_user_id = await active_session.ensure_self_user_id(client)
            self._backfill_account_identity(
                own_account_identities, getattr(account, "id", None), active_session
            )
            bot_filter = (
                pre_resolved_bot_filter
                if pre_resolved_bot_filter is not None
                else await self._resolve_bot_filter(client, active_session, bot_identifier)
            )
            account_name = (getattr(account, "name", None) or "").strip()
            self_usernames: list[str] = list(active_session.self_extra_usernames or ())
            self_usernames.extend(self._extract_account_usernames(account))
            identity_index = self._build_identity_index(
                own_account_names=own_account_names,
                own_account_identities=own_account_identities,
            )
            collided_names: set[str] = identity_index["collided_names"]
            collided_raw_names: set[str] = identity_index["collided_raw_names"]
            # 组装扩展本方句柄：last_name / 全名（含无空格拼接） / Telegram 附加用户名 / custom_vars 身份字段
            self_extra_handles: list[str] = []
            if active_session.self_last_name:
                self_extra_handles.append(active_session.self_last_name)
            if active_session.self_full_name:
                self_extra_handles.append(active_session.self_full_name)
            if active_session.self_first_name and active_session.self_last_name:
                self_extra_handles.append(
                    f"{active_session.self_first_name}{active_session.self_last_name}"
                )
            self_extra_handles.extend(active_session.self_extra_usernames)
            self_extra_handles.extend(self._extract_account_identity_handles(account))
            ownership_token = (
                ownership_match.strip()
                if isinstance(ownership_match, str) and ownership_match.strip()
                else None
            )
            ownership_is_collided = bool(
                ownership_token and ownership_token.lstrip("@").lower() in collided_names
            )
            match_token = (
                match_contains.strip()
                if isinstance(match_contains, str) and match_contains.strip()
                else None
            )
            allow_bcast_kws = [
                str(k).strip() for k in (allow_broadcast_keywords or []) if str(k).strip()
            ]
            effective_reply_mode = str(reply_match_mode or "any")

            poll_deadline = now_fn() + max(timeout_seconds, 0.1)
            if absolute_deadline is not None:
                deadline = min(poll_deadline, float(absolute_deadline))
            else:
                deadline = poll_deadline

            # 独立双游标 + P1 独立下界（CR-PLAN-01）+ 有界占位重查 + 单次调用 sender 补拉去重 + 诊断统计
            is_non_general_topic = topic_id is not None and int(topic_id) > 1
            self_acc_id = getattr(account, "id", None)
            own_ids_set: set[int] = {
                int(mid)
                for mid in (own_sent_msg_ids or set())
                if isinstance(mid, int) and not isinstance(mid, bool) and mid > 0
            }
            own_msg_acc_map: dict[int, int] = {
                int(k): int(v)
                for k, v in (own_sent_msg_accounts or {}).items()
                if isinstance(k, int) and not isinstance(k, bool) and k > 0 and v is not None
            }
            if isinstance(sent_msg_id, int) and not isinstance(sent_msg_id, bool) and sent_msg_id > 0:
                own_ids_set.add(sent_msg_id)
                if self_acc_id is not None:
                    own_msg_acc_map.setdefault(sent_msg_id, int(self_acc_id))
            scan_floor = min_id
            if (
                isinstance(p1_after_message_id, int)
                and not isinstance(p1_after_message_id, bool)
                and p1_after_message_id > 0
                and p1_after_message_id < min_id
            ):
                scan_floor = p1_after_message_id
            topic_scan_cursor = scan_floor
            global_scan_cursor = scan_floor
            max_seen_msg_id: int = max(min_id, scan_floor)
            unmatched_topic_polls = 0
            seen_msg_texts: dict[int, str] = {}
            pinned_recheck_ids: set[int] = {
                int(rid)
                for rid in (recheck_message_ids or set())
                if isinstance(rid, int) and not isinstance(rid, bool) and rid > 0
            }
            pending_recheck_ids: OrderedDict[int, None] = OrderedDict()
            fetched_senders: dict[Any, Any] = {}
            last_extract_failed: Optional[InteractiveResult] = None
            diag = _PollDiagnostics()

            def _track_pending_recheck(mid_int: int) -> None:
                if mid_int in pinned_recheck_ids:
                    return
                pending_recheck_ids[mid_int] = None
                pending_recheck_ids.move_to_end(mid_int)
                while len(pending_recheck_ids) > self.MAX_PENDING_RECHECK_IDS:
                    pending_recheck_ids.popitem(last=False)

            async def _classify_batch(msgs_to_classify: list[Any]) -> _SendReplyCandidatePool:
                pool = _SendReplyCandidatePool()
                for msg in msgs_to_classify:
                    msg_id = getattr(msg, "id", None)
                    if msg_id is None or not isinstance(msg_id, int) or isinstance(msg_id, bool):
                        diag.record("other_excluded")
                        continue
                    msg_id_int = int(msg_id)
                    is_pinned_recheck = msg_id_int in pinned_recheck_ids
                    if msg_id_int <= scan_floor and not is_pinned_recheck:
                        diag.record("other_excluded")
                        continue
                    is_p1_only_window = (msg_id_int <= min_id) or is_pinned_recheck
                    msg_text = self._get_message_text(msg)
                    if seen_msg_texts.get(msg_id_int) == msg_text:
                        diag.record("seen_unchanged")
                        continue
                    # 1. 跳过自身消息（强类型 PeerUser 比对，避免同号频道误判自身）
                    sender_peer = self._extract_message_sender_peer(msg)
                    if self._is_self_message(msg, self_user_id, sender_peer):
                        diag.record("self_skipped")
                        continue
                    # 2. 强类型多 Bot / 线性通配符匹配
                    bot_ok, effective_peer, effective_sender = await self._message_matches_bot_filter(
                        msg, bot_filter, fetched_senders
                    )
                    if not bot_ok:
                        diag.record(
                            "bot_mismatch",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(msg_text),
                            collect_sample=True,
                        )
                        continue
                    # 3. 直回优先 Topic 校验（包含本方历史消息直回）
                    if not self._message_matches_topic(
                        msg, topic_id, sent_msg_id, own_sent_msg_ids=own_ids_set
                    ):
                        diag.record(
                            "topic_mismatch",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(msg_text),
                            collect_sample=True,
                        )
                        continue

                    if not is_p1_only_window and self._is_direct_reply(msg, sent_msg_id):
                        pool.direct_candidates.append((msg, "direct"))
                        pool.hv_direct_candidates.append((msg, self_acc_id, False, []))
                        continue

                    # CR-PLAN-01：识别对本方历史消息（如前置 1 或上一轮占用失败消息）的迟到直回 -> 仅入 P1 并精准归因
                    reply_to = getattr(msg, "reply_to", None)
                    reply_msg_id = (
                        getattr(reply_to, "reply_to_msg_id", None) if reply_to else None
                    )
                    reply_msg_int = (
                        int(reply_msg_id)
                        if isinstance(reply_msg_id, int) and not isinstance(reply_msg_id, bool)
                        else None
                    )
                    if reply_msg_int is not None and reply_msg_int in own_ids_set:
                        hv_owner = own_msg_acc_map.get(reply_msg_int, self_acc_id)
                        pool.hv_direct_candidates.append((msg, hv_owner, False, []))
                        seen_msg_texts[msg_id_int] = msg_text
                        _track_pending_recheck(msg_id_int)
                        continue

                    is_unknown_reply_after_send = False
                    if self._is_reply_to_other_message(msg, sent_msg_id, topic_id):
                        if (
                            not is_p1_only_window
                            and sent_msg_id is None
                            and pre_send_min_id is not None
                            and reply_msg_int is not None
                            and reply_msg_int > int(pre_send_min_id)
                        ):
                            is_unknown_reply_after_send = True
                        else:
                            diag.record(
                                "reply_to_other",
                                msg=msg,
                                sender_peer=effective_peer,
                                sender=effective_sender,
                                text_len=len(msg_text),
                                collect_sample=True,
                            )
                            continue

                    is_self_mention, mentions_other_only = self._classify_sender_mention(
                        msg,
                        msg_text,
                        self_user_id=self_user_id,
                        self_username=active_session.self_username,
                        self_first_name=active_session.self_first_name,
                        account_name=account_name,
                        self_extra_handles=self_extra_handles,
                        collided_names=collided_names,
                        self_usernames=self_usernames,
                    )
                    text_hits_collided = bool(
                        collided_raw_names and any(cn in msg_text for cn in collided_raw_names)
                    )

                    if is_unknown_reply_after_send:
                        has_strong_self_evidence = not mentions_other_only and (
                            is_self_mention
                            or (
                                ownership_token is not None
                                and not ownership_is_collided
                                and ownership_token in msg_text
                            )
                        )
                        if not has_strong_self_evidence:
                            diag.record(
                                "reply_to_other",
                                msg=msg,
                                sender_peer=effective_peer,
                                sender=effective_sender,
                                text_len=len(msg_text),
                                collect_sample=True,
                            )
                            continue
                        p1_ok_unk, p1_target_unk, p1_amb_unk, p1_cands_unk = (
                            self._resolve_p1_broadcast_target(
                                msg,
                                msg_text,
                                self_acc_id=self_acc_id,
                                self_user_id=self_user_id,
                                self_username=active_session.self_username,
                                self_first_name=active_session.self_first_name,
                                self_full_name=active_session.self_full_name,
                                account_name=account_name,
                                self_extra_handles=self_extra_handles,
                                own_account_names=own_account_names,
                                ownership_token=ownership_token,
                                own_account_identities=own_account_identities,
                                self_usernames=self_usernames,
                            )
                        )
                        if p1_ok_unk:
                            pool.hv_broadcast_candidates.append(
                                (msg, p1_target_unk, p1_amb_unk, p1_cands_unk)
                            )
                        if effective_reply_mode == "direct_only":
                            diag.record(
                                "ownership_or_mode_filtered",
                                msg=msg,
                                sender_peer=effective_peer,
                                sender=effective_sender,
                                text_len=len(msg_text),
                                collect_sample=True,
                            )
                            continue
                        if is_self_mention:
                            pool.mention_candidates.append((msg, "mention"))
                        else:
                            pool.mention_candidates.append((msg, "owned_broadcast"))
                        continue

                    # CR-PLAN-01B / CR-CODE-01 / CR-01：统一广播 P1 身份裁决（权威 UID > 唯一 @username > 碰撞歧义停本局）
                    p1_ok, p1_target_acc_id, p1_ambiguous, p1_candidates = (
                        self._resolve_p1_broadcast_target(
                            msg,
                            msg_text,
                            self_acc_id=self_acc_id,
                            self_user_id=self_user_id,
                            self_username=active_session.self_username,
                            self_first_name=active_session.self_first_name,
                            self_full_name=active_session.self_full_name,
                            account_name=account_name,
                            self_extra_handles=self_extra_handles,
                            own_account_names=own_account_names,
                            ownership_token=ownership_token,
                            own_account_identities=own_account_identities,
                            self_usernames=self_usernames,
                        )
                    )
                    if p1_ok:
                        pool.hv_broadcast_candidates.append(
                            (msg, p1_target_acc_id, p1_ambiguous, p1_candidates)
                        )

                    # (scan_floor, min_id] 区间严禁进入业务候选池
                    if is_p1_only_window:
                        seen_msg_texts[msg_id_int] = msg_text
                        _track_pending_recheck(msg_id_int)
                        continue

                    if effective_reply_mode == "direct_only":
                        diag.record(
                            "ownership_or_mode_filtered",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(msg_text),
                            collect_sample=True,
                        )
                        continue

                    if effective_reply_mode == "direct_or_mention":
                        if mentions_other_only:
                            diag.record(
                                "ownership_or_mode_filtered",
                                msg=msg,
                                sender_peer=effective_peer,
                                sender=effective_sender,
                                text_len=len(msg_text),
                                collect_sample=True,
                            )
                            continue
                        if is_self_mention:
                            pool.mention_candidates.append((msg, "mention"))
                        elif (
                            ownership_token
                            and not ownership_is_collided
                            and ownership_token in msg_text
                        ):
                            pool.mention_candidates.append((msg, "owned_broadcast"))
                        elif (
                            match_token
                            and match_token in msg_text
                            and not ownership_token
                            and not text_hits_collided
                        ):
                            pool.mention_candidates.append((msg, "matched"))
                        elif (
                            allow_bcast_kws
                            and (
                                not ownership_token
                                or (not ownership_is_collided and ownership_token in msg_text)
                            )
                            and any(kw in msg_text for kw in allow_bcast_kws)
                        ):
                            pool.broadcast_candidates.append((msg, "broadcast"))
                        else:
                            diag.record(
                                "ownership_or_mode_filtered",
                                msg=msg,
                                sender_peer=effective_peer,
                                sender=effective_sender,
                                text_len=len(msg_text),
                                collect_sample=True,
                            )
                        continue

                    # effective_reply_mode == "any"（保留无碰撞旧语义；CR-C03 / CR-C05：区分非碰撞业务归属标记与同局碰撞昵称）
                    if collided_names:
                        if ownership_token and not ownership_is_collided:
                            # CR-C05：非碰撞显式归属标记（如船号等业务标记）严格遵守标记本身，不因 @本号 绕过也不因 @队友 丢弃
                            if ownership_token in msg_text:
                                pool.mention_candidates.append((msg, "owned_broadcast"))
                            else:
                                diag.record(
                                    "ownership_or_mode_filtered",
                                    msg=msg,
                                    sender_peer=effective_peer,
                                    sender=effective_sender,
                                    text_len=len(msg_text),
                                    collect_sample=True,
                                )
                        elif ownership_token:
                            # ownership_is_collided 为 True：仅权威自 UID / 唯一 @username 可替代碰撞昵称标记
                            if is_self_mention and not mentions_other_only:
                                pool.mention_candidates.append((msg, "mention"))
                            else:
                                diag.record(
                                    "ownership_or_mode_filtered",
                                    msg=msg,
                                    sender_peer=effective_peer,
                                    sender=effective_sender,
                                    text_len=len(msg_text),
                                    collect_sample=True,
                                )
                        elif is_self_mention and not mentions_other_only:
                            pool.mention_candidates.append((msg, "mention"))
                        elif mentions_other_only or text_hits_collided:
                            if (
                                not mentions_other_only
                                and allow_bcast_kws
                                and any(kw in msg_text for kw in allow_bcast_kws)
                            ):
                                pool.broadcast_candidates.append((msg, "broadcast"))
                            else:
                                diag.record(
                                    "ownership_or_mode_filtered",
                                    msg=msg,
                                    sender_peer=effective_peer,
                                    sender=effective_sender,
                                    text_len=len(msg_text),
                                    collect_sample=True,
                                )
                        else:
                            if allow_bcast_kws and any(kw in msg_text for kw in allow_bcast_kws):
                                pool.broadcast_candidates.append((msg, "broadcast"))
                            else:
                                pool.mention_candidates.append((msg, "fallback"))
                        continue

                    if (
                        ownership_token
                        and not is_self_mention
                        and (ownership_is_collided or ownership_token not in msg_text)
                    ):
                        diag.record(
                            "ownership_or_mode_filtered",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(msg_text),
                            collect_sample=True,
                        )
                        continue
                    pool.mention_candidates.append((msg, "fallback"))
                return pool

            def _check_p1_pool(pool: _SendReplyCandidatePool) -> Optional[InteractiveResult]:
                if not human_verify_keywords:
                    return None
                for msg, hv_target_acc_id, hv_ambiguous, hv_candidates in (
                    pool.hv_direct_candidates + pool.hv_broadcast_candidates
                ):
                    msg_id = getattr(msg, "id", None)
                    msg_date = self._extract_message_date(msg)
                    text = self._get_message_text(msg)
                    stored_text = text[:MAX_STORED_BOT_REPLY_LENGTH]
                    hv_eval = evaluate_reply_text(
                        text,
                        human_verify_keywords=human_verify_keywords,
                    )
                    if hv_eval["matched_status"] == "human_verify":
                        seen_msg_texts[msg_id] = text
                        return InteractiveResult(
                            success=False,
                            status="human_verify",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            matched_keywords=hv_eval["matched_keywords"],
                            error=f"命中反挂机验证关键词: {', '.join(hv_eval['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            human_verify_account_id=(
                                None
                                if hv_ambiguous
                                else (
                                    hv_target_acc_id
                                    if hv_target_acc_id is not None
                                    else self_acc_id
                                )
                            ),
                            max_seen_msg_id=max_seen_msg_id,
                            human_verify_ambiguous=hv_ambiguous,
                            human_verify_candidate_account_ids=(
                                list(hv_candidates) if hv_ambiguous else []
                            ),
                        )
                return None

            while True:
                if stop_event is not None and stop_event.is_set():
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error="等待 Bot 回复被中止",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                if absolute_deadline is not None and now_fn() > float(absolute_deadline):
                    elapsed_ms = (time_module.time() - start) * 1000
                    self._emit_timeout_diagnostics(
                        event="send_and_wait_reply_timeout",
                        level="WARNING",
                        account=account,
                        group=group,
                        topic_id=topic_id,
                        sent_msg_id=sent_msg_id,
                        min_id=min_id,
                        bot_filter=bot_filter,
                        diag=diag,
                        elapsed_ms=elapsed_ms,
                        deadline_expired=True,
                        extra={
                            "reply_match_mode": effective_reply_mode,
                            "timeout_seconds": timeout_seconds,
                        },
                    )
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error="等待 Bot 回复已超过批次截止时间窗",
                        execution_time_ms=elapsed_ms,
                    )

                diag.poll_rounds += 1
                round_msgs: dict[int, Any] = {}

                async def _poll_with_self_heal(
                    op: Callable[[Any, Optional[int]], Awaitable[Any]],
                ) -> Any:
                    nonlocal entity, topic_id, from_process_cache, current_entry
                    nonlocal poll_cache_self_healed, is_non_general_topic
                    try:
                        return await op(entity, topic_id)
                    except Exception as poll_exc:
                        if (
                            from_process_cache
                            and not poll_cache_self_healed
                            and self._is_entity_cache_invalid_error(
                                poll_exc, has_topic=bool(topic_id)
                            )
                        ):
                            prev_topic_id = topic_id
                            poll_cache_self_healed = True
                            self._evict_target_cache(
                                account,
                                group,
                                session=active_session,
                                expected_entry=current_entry,
                            )
                            if stop_event is not None and stop_event.is_set():
                                raise _PollSelfHealInterrupt("aborted")
                            if now_fn() >= deadline:
                                raise _PollSelfHealInterrupt("timeout")
                            entity, topic_id, from_process_cache, current_entry = (
                                await self._resolve_target_for_session(
                                    client,
                                    account,
                                    group,
                                    session=active_session,
                                    allow_process_cache=False,
                                )
                            )
                            is_non_general_topic = topic_id is not None and int(topic_id) > 1
                            if stop_event is not None and stop_event.is_set():
                                raise _PollSelfHealInterrupt("aborted")
                            if now_fn() >= deadline:
                                raise _PollSelfHealInterrupt("timeout")
                            try:
                                return await op(entity, topic_id)
                            except Exception as retry_exc:
                                if self._is_entity_cache_invalid_error(
                                    retry_exc, has_topic=bool(topic_id or prev_topic_id)
                                ):
                                    if current_entry is not None:
                                        self._evict_target_cache(
                                            account,
                                            group,
                                            session=active_session,
                                            expected_entry=current_entry,
                                        )
                                    else:
                                        self._clear_session_target(active_session, group)
                                raise
                        raise

                # 阶段 1A：刷新 pinned_recheck_ids（永不淘汰）与有界 pending_recheck_ids（暂存不提前返回，与本轮统一仲裁 P1）
                recheck_targets = sorted(pinned_recheck_ids | set(pending_recheck_ids.keys()))
                if recheck_targets:
                    diag.recheck_polls += 1
                    rechecked = await _poll_with_self_heal(
                        lambda cur_e, _cur_t: self._fetch_messages_by_ids(
                            client, cur_e, recheck_targets
                        )
                    )
                    for msg in rechecked:
                        mid = getattr(msg, "id", None)
                        if not isinstance(mid, int) or isinstance(mid, bool):
                            continue
                        if mid <= scan_floor and mid not in pinned_recheck_ids:
                            continue
                        if seen_msg_texts.get(mid) != self._get_message_text(msg):
                            round_msgs[mid] = msg

                # 阶段 1B：主游标有界升序分页
                used_topic_filter = False
                if is_non_general_topic:
                    diag.topic_polls += 1
                fetched_main, topic_scan_cursor, used_topic_filter, aborted_mid = (
                    await _poll_with_self_heal(
                        lambda cur_e, cur_t: self._poll_paginated_messages(
                            client,
                            cur_e,
                            cursor=topic_scan_cursor,
                            reply_to=(
                                int(cur_t) if (cur_t is not None and int(cur_t) > 1) else None
                            ),
                            stop_event=stop_event,
                            page_limit=self.POLL_PAGE_LIMIT,
                            max_pages=self.POLL_MAX_PAGES,
                        )
                    )
                )
                if not is_non_general_topic:
                    used_topic_filter = False
                if aborted_mid:
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error="等待 Bot 回复被中止",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )
                diag.total_fetched += len(fetched_main)
                for msg in fetched_main:
                    mid = getattr(msg, "id", None)
                    if isinstance(mid, int) and not isinstance(mid, bool) and mid > scan_floor:
                        if mid > max_seen_msg_id:
                            max_seen_msg_id = mid
                        new_text = self._get_message_text(msg)
                        if mid not in round_msgs:
                            round_msgs[mid] = msg
                        else:
                            # CR-C01：同轮后续拉取若文本已变化且非上轮旧快照，以较新版本替换旧候选
                            if new_text != self._get_message_text(round_msgs[mid]) and new_text != seen_msg_texts.get(mid):
                                round_msgs[mid] = msg

                if is_non_general_topic and not used_topic_filter:
                    global_scan_cursor = max(global_scan_cursor, topic_scan_cursor)

                # 阶段 1C：合并去重后首轮快速 P1 反挂机检查（命中立即返回）
                stage1_ordered = [round_msgs[k] for k in sorted(round_msgs.keys())]
                eval_pool = await _classify_batch(stage1_ordered)
                hv_res = _check_p1_pool(eval_pool)
                if hv_res is not None:
                    return hv_res

                # 阶段 2：未命中 P1 且非 General 主题服务端 Topic 过滤生效且本轮到期 -> 独立 global_scan_cursor 全群补扫并复查 P1
                did_global_fallback = False
                remaining_before_fb = deadline - now_fn()
                need_global_fallback = (
                    is_non_general_topic
                    and used_topic_filter
                    and (
                        (unmatched_topic_polls + 1) >= self.TOPIC_FALLBACK_POLL_INTERVAL
                        or remaining_before_fb <= max(poll_interval_seconds * 1.5, 1.5)
                    )
                )
                if need_global_fallback:
                    did_global_fallback = True
                    diag.global_fallback_polls += 1
                    unmatched_topic_polls = 0
                    fetched_global, global_scan_cursor, _, aborted_mid = (
                        await _poll_with_self_heal(
                            lambda cur_e, _cur_t: self._poll_paginated_messages(
                                client,
                                cur_e,
                                cursor=global_scan_cursor,
                                reply_to=None,
                                stop_event=stop_event,
                                page_limit=self.POLL_PAGE_LIMIT,
                                max_pages=self.POLL_MAX_PAGES,
                            )
                        )
                    )
                    if aborted_mid:
                        return InteractiveResult(
                            success=False,
                            status="timeout",
                            sent_message_id=sent_msg_id,
                            error="等待 Bot 回复被中止",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    diag.total_fetched += len(fetched_global)
                    newly_merged: list[Any] = []
                    replaced_ids: set[int] = set()
                    for msg in fetched_global:
                        mid = getattr(msg, "id", None)
                        if isinstance(mid, int) and not isinstance(mid, bool) and mid > scan_floor:
                            if mid > max_seen_msg_id:
                                max_seen_msg_id = mid
                            if mid not in round_msgs:
                                round_msgs[mid] = msg
                                newly_merged.append(msg)
                            else:
                                # CR-C01：同轮全群补扫见到同 ID 较新编辑版本时替换旧候选并清除过期业务候选后重判 P1
                                new_text = self._get_message_text(msg)
                                if new_text != self._get_message_text(round_msgs[mid]) and new_text != seen_msg_texts.get(mid):
                                    round_msgs[mid] = msg
                                    replaced_ids.add(mid)
                                    newly_merged.append(msg)
                    if replaced_ids:
                        eval_pool.remove_ids(replaced_ids)
                    if newly_merged:
                        newly_merged.sort(key=lambda m: int(getattr(m, "id")))
                        extra_pool = await _classify_batch(newly_merged)
                        hv_res2 = _check_p1_pool(extra_pool)
                        if hv_res2 is not None:
                            return hv_res2
                        eval_pool.merge(extra_pool)

                # 阶段 3：统一绝对截止窗硬闸（P1 已全部优先检出，窗外业务结果一律拒收）
                poll_now = now_fn()
                deadline_expired = (
                    absolute_deadline is not None and poll_now > float(absolute_deadline)
                )
                if deadline_expired:
                    elapsed_ms = (time_module.time() - start) * 1000
                    self._emit_timeout_diagnostics(
                        event="send_and_wait_reply_timeout",
                        level="WARNING",
                        account=account,
                        group=group,
                        topic_id=topic_id,
                        sent_msg_id=sent_msg_id,
                        min_id=min_id,
                        bot_filter=bot_filter,
                        diag=diag,
                        elapsed_ms=elapsed_ms,
                        deadline_expired=True,
                        extra={
                            "reply_match_mode": effective_reply_mode,
                            "timeout_seconds": timeout_seconds,
                        },
                    )
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error="等待 Bot 回复已超过批次截止时间窗",
                        execution_time_ms=elapsed_ms,
                    )

                # 阶段 4：按既定优先级 direct > mention/owned > broadcast 评估合并后的业务候选
                ordered_candidates = (
                    eval_pool.direct_candidates
                    + eval_pool.mention_candidates
                    + eval_pool.broadcast_candidates
                )
                for msg, cand_kind in ordered_candidates:
                    msg_id = getattr(msg, "id", None)
                    msg_date = self._extract_message_date(msg)
                    is_direct = cand_kind == "direct"
                    text = self._get_message_text(msg)
                    stored_text = text[:MAX_STORED_BOT_REPLY_LENGTH]

                    if not is_direct and match_contains and match_contains not in text:
                        seen_msg_texts[msg_id] = text
                        if isinstance(msg_id, int) and not isinstance(msg_id, bool):
                            _track_pending_recheck(msg_id)
                        diag.record(
                            "ownership_or_mode_filtered",
                            msg=msg,
                            sender_peer=self._extract_message_sender_peer(msg),
                            sender=getattr(msg, "sender", None),
                            text_len=len(text),
                            collect_sample=True,
                        )
                        continue

                    # CR-CODE-01：所有合格 P1 消息已在阶段 1C/2 经统一身份裁决检出；此处严禁重判 human_verify 以防已拒绝外部身份泄漏触发误停
                    seen_msg_texts[msg_id] = text

                    # P2 次数已满判定（次于 P1 反挂机，高于 retry/failure/extract/success；先关键词零子进程开销，再子进程防 ReDoS 正则）
                    # CR-C01 / CR-C03：在 direct_or_mention / direct_only 或同局存在昵称碰撞时，严禁无归属放行广播/fallback 触发次数已满冷却
                    quota_owned = (
                        True
                        if (effective_reply_mode == "any" and not collided_names)
                        else (cand_kind in ("direct", "mention", "owned_broadcast"))
                    )
                    if quota_owned:
                        q_kws = [
                            str(k).strip()
                            for k in (quota_exhausted_keywords or [])
                            if str(k).strip()
                        ]
                        matched_q_kws = [kw for kw in q_kws if kw in text]
                        if matched_q_kws:
                            return InteractiveResult(
                                success=False,
                                status="quota_exhausted",
                                sent_message_id=sent_msg_id,
                                bot_reply_text=stored_text,
                                bot_reply_msg_id=msg_id,
                                bot_reply_date=msg_date,
                                matched_keywords=matched_q_kws,
                                error=f"命中次数已满关键词: {', '.join(matched_q_kws)}",
                                execution_time_ms=(time_module.time() - start) * 1000,
                                max_seen_msg_id=max_seen_msg_id,
                            )
                        if quota_exhausted_regex and str(quota_exhausted_regex).strip():
                            cfg_regex_timeout = (
                                float(regex_timeout_seconds)
                                if regex_timeout_seconds is not None
                                else float(get_settings().REGEX_TEST_TIMEOUT_SECONDS)
                            )
                            rem_for_regex = max(0.05, deadline - now_fn())
                            matched_q_re = await match_regex_in_subprocess(
                                text,
                                str(quota_exhausted_regex),
                                timeout_seconds=min(cfg_regex_timeout, rem_for_regex),
                            )
                            if matched_q_re is not None:
                                return InteractiveResult(
                                    success=False,
                                    status="quota_exhausted",
                                    sent_message_id=sent_msg_id,
                                    bot_reply_text=stored_text,
                                    bot_reply_msg_id=msg_id,
                                    bot_reply_date=msg_date,
                                    matched_keywords=[matched_q_re],
                                    error=f"命中次数已满正则: {matched_q_re}",
                                    execution_time_ms=(time_module.time() - start) * 1000,
                                    max_seen_msg_id=max_seen_msg_id,
                                )

                    eval_res = evaluate_reply_text(
                        text,
                        extract_vars=extract_vars,
                        required_vars=required_vars,
                        success_keywords=success_keywords,
                        failure_keywords=failure_keywords,
                        human_verify_keywords=[],
                        retry_keywords=retry_keywords,
                    )
                    matched_status = eval_res["matched_status"]

                    if matched_status == "human_verify":
                        return InteractiveResult(
                            success=False,
                            status="human_verify",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"命中反挂机验证关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            human_verify_account_id=self_acc_id,
                            max_seen_msg_id=max_seen_msg_id,
                        )
                    if matched_status == "retry":
                        return InteractiveResult(
                            success=False,
                            status="retry",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"命中占用/可重试提示关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            max_seen_msg_id=max_seen_msg_id,
                        )
                    if matched_status == "failure":
                        return InteractiveResult(
                            success=False,
                            status="failure",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"命中失败关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            max_seen_msg_id=max_seen_msg_id,
                        )
                    if matched_status == "success":
                        return InteractiveResult(
                            success=True,
                            status="success",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            extracted_vars=eval_res["extracted_vars"],
                            matched_keywords=eval_res["matched_keywords"],
                            execution_time_ms=(time_module.time() - start) * 1000,
                            matched_via_broadcast=(cand_kind in ("broadcast", "owned_broadcast")),
                            max_seen_msg_id=max_seen_msg_id,
                        )
                    if matched_status == "extract_failed":
                        res_obj = InteractiveResult(
                            success=False,
                            status="extract_failed",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            extracted_vars=eval_res["extracted_vars"],
                            error=f"缺少必填提取变量: {', '.join(eval_res['missing_required_vars'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                        if is_direct:
                            return res_obj
                        last_extract_failed = res_obj
                        if isinstance(msg_id, int) and not isinstance(msg_id, bool):
                            _track_pending_recheck(msg_id)
                        diag.record(
                            "evaluated_no_match",
                            msg=msg,
                            sender_peer=self._extract_message_sender_peer(msg),
                            sender=getattr(msg, "sender", None),
                            text_len=len(text),
                            collect_sample=True,
                        )
                    elif matched_status == "error":
                        return InteractiveResult(
                            success=False,
                            status="failure",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            bot_reply_date=msg_date,
                            error="; ".join(eval_res["errors"]),
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    else:
                        if isinstance(msg_id, int) and not isinstance(msg_id, bool):
                            _track_pending_recheck(msg_id)
                        diag.record(
                            "evaluated_no_match",
                            msg=msg,
                            sender_peer=self._extract_message_sender_peer(msg),
                            sender=getattr(msg, "sender", None),
                            text_len=len(text),
                            collect_sample=True,
                        )

                if is_non_general_topic and used_topic_filter and not did_global_fallback:
                    unmatched_topic_polls += 1

                if now_fn() >= deadline:
                    if last_extract_failed is not None:
                        last_extract_failed.execution_time_ms = (time_module.time() - start) * 1000
                        return last_extract_failed
                    elapsed_ms = (time_module.time() - start) * 1000
                    self._emit_timeout_diagnostics(
                        event="send_and_wait_reply_timeout",
                        level="WARNING",
                        account=account,
                        group=group,
                        topic_id=topic_id,
                        sent_msg_id=sent_msg_id,
                        min_id=min_id,
                        bot_filter=bot_filter,
                        diag=diag,
                        elapsed_ms=elapsed_ms,
                        deadline_expired=False,
                        extra={
                            "reply_match_mode": effective_reply_mode,
                            "timeout_seconds": timeout_seconds,
                        },
                    )
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error=f"等待 Bot 回复超时（>{timeout_seconds}s）",
                        execution_time_ms=elapsed_ms,
                        max_seen_msg_id=max_seen_msg_id,
                    )

                remaining = deadline - now_fn()
                await self._interruptible_sleep(
                    min(max(poll_interval_seconds, 0.05), max(remaining, 0.0)), stop_event
                )
        except asyncio.CancelledError:
            raise
        except _PollSelfHealInterrupt as intr:
            return InteractiveResult(
                success=False,
                status="timeout",
                sent_message_id=locals().get("sent_msg_id"),
                error=(
                    "等待 Bot 回复被中止"
                    if intr.reason == "aborted"
                    else f"等待 Bot 回复超时（>{timeout_seconds}s）"
                ),
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=locals().get("max_seen_msg_id"),
            )
        except Exception as exc:
            # CR-C04：轮询通信异常不得上抛绕过剧本失败清理，转为规范失败结果
            logger.error(f"send_and_wait_reply polling error: {exc}")
            return InteractiveResult(
                success=False,
                status="failure",
                sent_message_id=locals().get("sent_msg_id"),
                error=f"等待 Bot 回复通信异常: {exc}",
                flood_wait_seconds=float(exc.seconds) if isinstance(exc, FloodWaitError) else 0.0,
                execution_time_ms=(time_module.time() - start) * 1000,
            )
        finally:
            if owns_session:
                # CR-CODE-04：观察器退出断连清理有界等待，超时或异常绝不阻塞取消且绝不覆盖已判定的观察结果
                try:
                    await asyncio.wait_for(
                        active_session.close(),
                        timeout=self.WATCH_CLOSE_TIMEOUT_SECONDS,
                    )
                except (asyncio.TimeoutError, Exception) as close_exc:
                    logger.warning(
                        f"watch_human_verify session close timed out or failed: {close_exc}"
                    )
                    active_session.client = None

    async def watch_human_verify(
        self,
        account: Account,
        group: Group,
        *,
        bot_identifier: Optional[str] = None,
        human_verify_keywords: Optional[list[str]] = None,
        duration_seconds: float,
        poll_interval_seconds: float = 2.0,
        after_message_id: Optional[int] = None,
        recheck_message_ids: Optional[set[int]] = None,
        own_sent_msg_ids: Optional[set[int]] = None,
        own_sent_msg_accounts: Optional[dict[int, int]] = None,
        own_account_names: Optional[dict[int, str]] = None,
        own_account_identities: Optional[dict[int, dict[str, Any]]] = None,
        stop_event: Optional[asyncio.Event] = None,
        absolute_deadline: Optional[float] = None,
        clock: Optional[Callable[[], float]] = None,
        session: Optional[TelethonSendSession] = None,
    ) -> InteractiveResult:
        """
        CR-PLAN-01 专用可中断 P1 反挂机等待观察器（用于前置唤醒间隔与占用跨分钟等待期）：
        - 零 DB Session，仅只读轮询 Telegram 并响应 stop_event / absolute_deadline；
        - 覆盖 Bot 强类型过滤、Topic 双游标全群补扫、recheck_message_ids 原地编辑重判及跨参与账号精准归因；
        - 瞬时通信异常记录 WARNING 并退化为可中断等待至剩余时间结束，不提前跳过等待或误中断正常重试。
        """
        start = time_module.time()
        loop = asyncio.get_running_loop()
        now_fn = clock or loop.time
        wait_dur = max(0.0, float(duration_seconds))
        wait_deadline = now_fn() + wait_dur
        if absolute_deadline is not None:
            wait_deadline = min(wait_deadline, float(absolute_deadline))
        # CR-CODE-09：区分正常等待结束时间 wait_deadline 与有界 I/O 截止时间 io_deadline：
        # 允许最后一个轮询间隔结束后完成一次有界 P1 复检与新消息拉取，但仍严格受 stop_event 与业务 absolute_deadline 约束
        final_sweep_grace = min(
            self.WATCH_FINAL_SWEEP_GRACE_SECONDS,
            max(float(poll_interval_seconds), 0.5),
        )
        io_deadline = wait_deadline + final_sweep_grace
        if absolute_deadline is not None:
            io_deadline = min(io_deadline, float(absolute_deadline))

        if stop_event is not None and stop_event.is_set():
            return InteractiveResult(
                success=False,
                status="aborted",
                error="等待期间被中止",
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=after_message_id,
            )

        hv_kws = [str(k).strip() for k in (human_verify_keywords or []) if str(k).strip()]
        if wait_dur <= 0.0:
            return InteractiveResult(
                success=True,
                status="completed",
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=after_message_id,
            )

        if not hv_kws:
            rem = max(0.0, wait_deadline - now_fn())
            ok_sleep = await self._interruptible_sleep(rem, stop_event)
            if not ok_sleep:
                return InteractiveResult(
                    success=False,
                    status="aborted",
                    error="等待期间被中止",
                    execution_time_ms=(time_module.time() - start) * 1000,
                    max_seen_msg_id=after_message_id,
                )
            return InteractiveResult(
                success=True,
                status="completed",
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=after_message_id,
            )

        owns_session = session is None
        active_session = session or TelethonSendSession(account=account)
        self_acc_id = getattr(account, "id", None)
        own_ids: set[int] = {
            int(mid)
            for mid in (own_sent_msg_ids or set())
            if isinstance(mid, int) and not isinstance(mid, bool) and mid > 0
        }
        own_msg_acc_map: dict[int, int] = {
            int(k): int(v)
            for k, v in (own_sent_msg_accounts or {}).items()
            if isinstance(k, int) and not isinstance(k, bool) and k > 0 and v is not None
        }
        pinned_recheck_ids: set[int] = {
            int(x)
            for x in (recheck_message_ids or set())
            if isinstance(x, int) and not isinstance(x, bool) and x > 0
        }
        recent_recheck_ids: OrderedDict[int, None] = OrderedDict()

        max_seen = int(after_message_id) if isinstance(after_message_id, int) and after_message_id > 0 else 0
        seen_msg_texts: dict[int, str] = {}
        fetched_senders: dict[Any, Any] = {}
        account_name = (getattr(account, "name", None) or "").strip()

        def _track_recheck(mid_int: int) -> None:
            if mid_int in pinned_recheck_ids:
                return
            recent_recheck_ids[mid_int] = None
            recent_recheck_ids.move_to_end(mid_int)
            while len(recent_recheck_ids) > self.MAX_PENDING_RECHECK_IDS:
                recent_recheck_ids.popitem(last=False)

        def _make_aborted_res() -> InteractiveResult:
            return InteractiveResult(
                success=False,
                status="aborted",
                error="等待期间被中止",
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=max_seen or after_message_id,
            )

        def _make_completed_res() -> InteractiveResult:
            return InteractiveResult(
                success=True,
                status="completed",
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=max_seen or after_message_id,
            )

        def _make_failure_res(
            err_msg: str,
            *,
            flood_wait_seconds: float = 0.0,
        ) -> InteractiveResult:
            return InteractiveResult(
                success=False,
                status="failure",
                error=err_msg,
                flood_wait_seconds=flood_wait_seconds,
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=max_seen or after_message_id,
            )

        try:
            aborted_io, timed_out_io, client = await self._await_with_stop(
                self._ensure_session_client_for_account(active_session, account),
                stop_event=stop_event,
                deadline=io_deadline,
                clock=now_fn,
            )
            if aborted_io:
                return _make_aborted_res()
            if timed_out_io:
                return _make_completed_res()
            if not client:
                rem = max(0.0, wait_deadline - now_fn())
                ok_sleep = await self._interruptible_sleep(rem, stop_event)
                return InteractiveResult(
                    success=ok_sleep,
                    status="completed" if ok_sleep else "aborted",
                    error=None if ok_sleep else "等待期间被中止",
                    execution_time_ms=(time_module.time() - start) * 1000,
                    max_seen_msg_id=max_seen or after_message_id,
                )

            fast_cached = self._try_get_cached_target_for_session(
                account, group, session=active_session
            )
            if fast_cached is not None:
                entity, topic_id, from_process_cache, current_entry = fast_cached
            else:
                aborted_io, timed_out_io, resolved_target = await self._await_with_stop(
                    self._resolve_target_for_session(
                        client,
                        account,
                        group,
                        session=active_session,
                        allow_process_cache=False,
                    ),
                    stop_event=stop_event,
                    deadline=io_deadline,
                    clock=now_fn,
                )
                if aborted_io:
                    return _make_aborted_res()
                if timed_out_io:
                    return _make_completed_res()
                entity, topic_id, from_process_cache, current_entry = resolved_target

            watch_cache_self_healed = False

            async def _watch_with_self_heal(
                op: Callable[[Any, Optional[int]], Awaitable[tuple[bool, bool, Any]]],
            ) -> tuple[bool, bool, Any]:
                nonlocal entity, topic_id, from_process_cache, current_entry
                nonlocal watch_cache_self_healed
                try:
                    return await op(entity, topic_id)
                except Exception as watch_exc:
                    if (
                        from_process_cache
                        and not watch_cache_self_healed
                        and self._is_entity_cache_invalid_error(
                            watch_exc, has_topic=bool(topic_id)
                        )
                    ):
                        prev_topic_id = topic_id
                        watch_cache_self_healed = True
                        self._evict_target_cache(
                            account,
                            group,
                            session=active_session,
                            expected_entry=current_entry,
                        )
                        ab_res, to_res, resolved_new = await self._await_with_stop(
                            self._resolve_target_for_session(
                                client,
                                account,
                                group,
                                session=active_session,
                                allow_process_cache=False,
                            ),
                            stop_event=stop_event,
                            deadline=io_deadline,
                            clock=now_fn,
                        )
                        if ab_res:
                            return True, False, None
                        if to_res:
                            return False, True, None
                        entity, topic_id, from_process_cache, current_entry = resolved_new
                        try:
                            return await op(entity, topic_id)
                        except Exception as retry_exc:
                            if self._is_entity_cache_invalid_error(
                                retry_exc, has_topic=bool(topic_id or prev_topic_id)
                            ):
                                if current_entry is not None:
                                    self._evict_target_cache(
                                        account,
                                        group,
                                        session=active_session,
                                        expected_entry=current_entry,
                                    )
                                else:
                                    self._clear_session_target(active_session, group)
                            raise
                    raise

            aborted_io, timed_out_io, self_user_id = await self._await_with_stop(
                active_session.ensure_self_user_id(client),
                stop_event=stop_event,
                deadline=io_deadline,
                clock=now_fn,
            )
            if aborted_io:
                return _make_aborted_res()
            if timed_out_io:
                return _make_completed_res()
            self._backfill_account_identity(
                own_account_identities, self_acc_id, active_session
            )
            aborted_io, timed_out_io, bot_filter = await self._await_with_stop(
                self._resolve_bot_filter(client, active_session, bot_identifier),
                stop_event=stop_event,
                deadline=io_deadline,
                clock=now_fn,
            )
            if aborted_io:
                return _make_aborted_res()
            if timed_out_io:
                return _make_completed_res()
            self_usernames: list[str] = list(active_session.self_extra_usernames or ())
            self_usernames.extend(self._extract_account_usernames(account))
            self_extra_handles: list[str] = []
            if active_session.self_last_name:
                self_extra_handles.append(active_session.self_last_name)
            if active_session.self_full_name:
                self_extra_handles.append(active_session.self_full_name)
            if active_session.self_first_name and active_session.self_last_name:
                self_extra_handles.append(
                    f"{active_session.self_first_name}{active_session.self_last_name}"
                )
            self_extra_handles.extend(active_session.self_extra_usernames)
            self_extra_handles.extend(self._extract_account_identity_handles(account))

            min_id = max_seen
            if min_id <= 0:
                aborted_io, timed_out_io, latest = await _watch_with_self_heal(
                    lambda cur_e, _cur_t: self._await_with_stop(
                        self._fetch_recent_messages(client, cur_e, min_id=0, limit=1),
                        stop_event=stop_event,
                        deadline=io_deadline,
                        clock=now_fn,
                    )
                )
                if aborted_io:
                    return _make_aborted_res()
                if timed_out_io:
                    return _make_completed_res()
                if latest:
                    fid = getattr(latest[0], "id", None)
                    if isinstance(fid, int) and not isinstance(fid, bool) and fid > 0:
                        min_id = fid
                        max_seen = fid

            is_non_general_topic = topic_id is not None and int(topic_id) > 1
            topic_scan_cursor = min_id
            global_scan_cursor = min_id
            unmatched_topic_polls = 0

            async def _scan_p1_messages(msgs: list[Any]) -> Optional[InteractiveResult]:
                for msg in msgs:
                    mid = getattr(msg, "id", None)
                    if not isinstance(mid, int) or isinstance(mid, bool):
                        continue
                    if mid <= min_id and mid not in pinned_recheck_ids and mid not in recent_recheck_ids:
                        continue
                    text = self._get_message_text(msg)
                    if seen_msg_texts.get(mid) == text:
                        continue
                    sender_peer = self._extract_message_sender_peer(msg)
                    if self._is_self_message(msg, self_user_id, sender_peer):
                        continue
                    ab_bf, to_bf, bf_res = await self._await_with_stop(
                        self._message_matches_bot_filter(msg, bot_filter, fetched_senders),
                        stop_event=stop_event,
                        deadline=io_deadline,
                        clock=now_fn,
                    )
                    if ab_bf:
                        return _make_aborted_res()
                    if to_bf:
                        return _make_completed_res()
                    bot_ok, _eff_peer, _eff_sender = bf_res
                    if not bot_ok:
                        continue
                    if not self._message_matches_topic(
                        msg, topic_id, None, own_sent_msg_ids=own_ids
                    ):
                        continue

                    seen_msg_texts[mid] = text
                    _track_recheck(mid)

                    reply_to = getattr(msg, "reply_to", None)
                    reply_msg_id = (
                        getattr(reply_to, "reply_to_msg_id", None) if reply_to else None
                    )
                    reply_msg_int = (
                        int(reply_msg_id)
                        if isinstance(reply_msg_id, int) and not isinstance(reply_msg_id, bool)
                        else None
                    )
                    hv_target_acc_id: Optional[int] = None
                    hv_ambiguous = False
                    hv_candidates: list[int] = []
                    if reply_msg_int is not None and reply_msg_int in own_ids:
                        hv_target_acc_id = own_msg_acc_map.get(reply_msg_int, self_acc_id)
                    elif reply_msg_int is not None and (
                        topic_id is None or reply_msg_int != int(topic_id)
                    ):
                        # 回复他人非本方消息：严格排除
                        continue
                    else:
                        p1_ok, p1_target, p1_ambiguous, p1_cands = (
                            self._resolve_p1_broadcast_target(
                                msg,
                                text,
                                self_acc_id=self_acc_id,
                                self_user_id=self_user_id,
                                self_username=active_session.self_username,
                                self_first_name=active_session.self_first_name,
                                self_full_name=active_session.self_full_name,
                                account_name=account_name,
                                self_extra_handles=self_extra_handles,
                                own_account_names=own_account_names,
                                ownership_token=None,
                                own_account_identities=own_account_identities,
                                self_usernames=self_usernames,
                            )
                        )
                        if not p1_ok:
                            continue
                        hv_target_acc_id = p1_target
                        hv_ambiguous = p1_ambiguous
                        hv_candidates = p1_cands

                    hv_eval = evaluate_reply_text(text, human_verify_keywords=hv_kws)
                    if hv_eval["matched_status"] == "human_verify":
                        return InteractiveResult(
                            success=False,
                            status="human_verify",
                            bot_reply_text=text[:MAX_STORED_BOT_REPLY_LENGTH],
                            bot_reply_msg_id=mid,
                            bot_reply_date=self._extract_message_date(msg),
                            matched_keywords=hv_eval["matched_keywords"],
                            error=f"等待期间命中反挂机验证关键词: {', '.join(hv_eval['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            human_verify_account_id=(
                                None
                                if hv_ambiguous
                                else (
                                    hv_target_acc_id
                                    if hv_target_acc_id is not None
                                    else self_acc_id
                                )
                            ),
                            max_seen_msg_id=max(max_seen, mid),
                            human_verify_ambiguous=hv_ambiguous,
                            human_verify_candidate_account_ids=(
                                list(hv_candidates) if hv_ambiguous else []
                            ),
                        )
                return None

            while True:
                if stop_event is not None and stop_event.is_set():
                    return _make_aborted_res()
                # CR-CODE-09：在每轮入口判定本轮是否已处于 wait_deadline 之后的最终复检轮
                is_final_sweep = now_fn() >= wait_deadline

                round_msgs: dict[int, Any] = {}
                watch_recheck_targets = sorted(pinned_recheck_ids | set(recent_recheck_ids.keys()))
                if watch_recheck_targets:
                    aborted_io, timed_out_io, rechecked = await _watch_with_self_heal(
                        lambda cur_e, _cur_t: self._await_with_stop(
                            self._fetch_messages_by_ids(client, cur_e, watch_recheck_targets),
                            stop_event=stop_event,
                            deadline=io_deadline,
                            clock=now_fn,
                        )
                    )
                    if aborted_io:
                        return _make_aborted_res()
                    if timed_out_io:
                        return _make_completed_res()
                    for msg in rechecked:
                        mid = getattr(msg, "id", None)
                        if isinstance(mid, int) and not isinstance(mid, bool):
                            if seen_msg_texts.get(mid) != self._get_message_text(msg):
                                round_msgs[mid] = msg

                async def _poll_main_watch(
                    cur_e: Any, cur_t: Optional[int]
                ) -> tuple[bool, bool, Any]:
                    cur_reply_to = (
                        int(cur_t) if (cur_t is not None and int(cur_t) > 1) else None
                    )
                    f_msgs, next_cur, u_tf, ab_mid = await self._poll_paginated_messages(
                        client,
                        cur_e,
                        cursor=topic_scan_cursor,
                        reply_to=cur_reply_to,
                        stop_event=stop_event,
                        page_limit=self.POLL_PAGE_LIMIT,
                        max_pages=self.POLL_MAX_PAGES,
                        deadline=io_deadline,
                        clock=now_fn,
                    )
                    return ab_mid, False, (f_msgs, next_cur, u_tf)

                aborted_mid, timed_out_io, main_poll_res = await _watch_with_self_heal(
                    _poll_main_watch
                )
                if aborted_mid:
                    return _make_aborted_res()
                if timed_out_io:
                    return _make_completed_res()
                fetched_main, topic_scan_cursor, used_topic_filter = main_poll_res
                is_non_general_topic = topic_id is not None and int(topic_id) > 1
                if not is_non_general_topic:
                    used_topic_filter = False
                for msg in fetched_main:
                    mid = getattr(msg, "id", None)
                    if isinstance(mid, int) and not isinstance(mid, bool) and mid > min_id:
                        if mid > max_seen:
                            max_seen = mid
                        round_msgs[mid] = msg
                if is_non_general_topic and not used_topic_filter:
                    global_scan_cursor = max(global_scan_cursor, topic_scan_cursor)

                ordered_stage1 = [round_msgs[k] for k in sorted(round_msgs.keys())]
                hv_hit = await _scan_p1_messages(ordered_stage1)
                if hv_hit is not None:
                    return hv_hit

                did_global_fallback = False
                rem_before_fb = wait_deadline - now_fn()
                need_global_fb = (
                    is_non_general_topic
                    and used_topic_filter
                    and (
                        (unmatched_topic_polls + 1) >= self.TOPIC_FALLBACK_POLL_INTERVAL
                        or rem_before_fb <= max(poll_interval_seconds * 1.5, 1.5)
                    )
                )
                if need_global_fb:
                    did_global_fallback = True
                    unmatched_topic_polls = 0

                    async def _poll_global_watch(
                        cur_e: Any, _cur_t: Optional[int]
                    ) -> tuple[bool, bool, Any]:
                        f_msgs, next_cur, u_tf, ab_mid = await self._poll_paginated_messages(
                            client,
                            cur_e,
                            cursor=global_scan_cursor,
                            reply_to=None,
                            stop_event=stop_event,
                            page_limit=self.POLL_PAGE_LIMIT,
                            max_pages=self.POLL_MAX_PAGES,
                            deadline=io_deadline,
                            clock=now_fn,
                        )
                        return ab_mid, False, (f_msgs, next_cur, u_tf)

                    aborted_mid, timed_out_io, global_poll_res = await _watch_with_self_heal(
                        _poll_global_watch
                    )
                    if aborted_mid:
                        return _make_aborted_res()
                    if timed_out_io:
                        return _make_completed_res()
                    fetched_global, global_scan_cursor, _ = global_poll_res
                    extra_msgs: list[Any] = []
                    for msg in fetched_global:
                        mid = getattr(msg, "id", None)
                        if isinstance(mid, int) and not isinstance(mid, bool) and mid > min_id:
                            if mid > max_seen:
                                max_seen = mid
                            if mid not in round_msgs or self._get_message_text(msg) != self._get_message_text(round_msgs[mid]):
                                round_msgs[mid] = msg
                                extra_msgs.append(msg)
                    if extra_msgs:
                        extra_msgs.sort(key=lambda m: int(getattr(m, "id")))
                        hv_hit2 = await _scan_p1_messages(extra_msgs)
                        if hv_hit2 is not None:
                            return hv_hit2

                if is_non_general_topic and used_topic_filter and not did_global_fallback:
                    unmatched_topic_polls += 1

                if is_final_sweep:
                    # 已完成 wait_deadline 之后的最终有界复检轮，直接退出（严禁无限循环）
                    return _make_completed_res()

                remaining = wait_deadline - now_fn()
                if remaining <= 0:
                    # CR-CODE-09：本轮在 wait_deadline 之前开始、网络 I/O 期间跨过 wait_deadline：
                    # 若仍在 io_deadline 预算内，不睡眠立即补跑一次以 wait_deadline 之后为起点的最终复检
                    if now_fn() < io_deadline:
                        continue
                    return _make_completed_res()
                ok_sleep = await self._interruptible_sleep(
                    min(max(poll_interval_seconds, 0.05), remaining), stop_event
                )
                if not ok_sleep:
                    return _make_aborted_res()
        except asyncio.CancelledError:
            raise
        except _SessionAccountMismatchError as exc:
            logger.error(f"watch_human_verify session account mismatch: {exc}")
            return _make_failure_res(str(exc))
        except FloodWaitError as exc:
            logger.warning(f"watch_human_verify hit FloodWait {exc.seconds}s: {exc}")
            return _make_failure_res(
                f"FloodWait: {exc.seconds}s",
                flood_wait_seconds=float(exc.seconds),
            )
        except _PROTECTED_TELETHON_ERRORS as exc:
            logger.error(f"watch_human_verify hit protected Telethon error: {exc}")
            return _make_failure_res(str(exc))
        except Exception as exc:
            if self._is_deterministic_target_resolve_error(exc, has_topic=True):
                logger.error(f"watch_human_verify fatal entity/topic error: {exc}")
                return _make_failure_res(str(exc))
            logger.warning(f"watch_human_verify polling transient error, degrading to sleep: {exc}")
            rem = max(0.0, wait_deadline - now_fn())
            ok_sleep = await self._interruptible_sleep(rem, stop_event)
            return InteractiveResult(
                success=ok_sleep,
                status="completed" if ok_sleep else "aborted",
                error=None if ok_sleep else "等待期间被中止",
                execution_time_ms=(time_module.time() - start) * 1000,
                max_seen_msg_id=max_seen or after_message_id,
            )
        finally:
            if owns_session:
                # CR-CODE-04：观察器退出断连清理有界等待，超时或异常绝不阻塞取消且绝不覆盖已判定的观察结果
                try:
                    await asyncio.wait_for(
                        active_session.close(),
                        timeout=self.WATCH_CLOSE_TIMEOUT_SECONDS,
                    )
                except (asyncio.TimeoutError, Exception) as close_exc:
                    logger.warning(
                        f"watch_human_verify session close timed out or failed: {close_exc}"
                    )
                    active_session.client = None

    async def wait_for_bot_message(
        self,
        account: Account,
        group: Group,
        *,
        bot_identifier: Optional[str] = None,
        keywords: Optional[list[str]] = None,
        human_verify_keywords: Optional[list[str]] = None,
        duration_seconds: float = 60.0,
        poll_interval_seconds: float = 15.0,
        session: Optional[TelethonSendSession] = None,
        stop_event: Optional[asyncio.Event] = None,
        after_message_id: Optional[int] = None,
        exclude_message_ids: Optional[set[int]] = None,
        own_sent_msg_ids: Optional[set[int]] = None,
        own_sent_msg_accounts: Optional[dict[int, int]] = None,
        own_account_names: Optional[dict[int, str]] = None,
        own_account_identities: Optional[dict[int, dict[str, Any]]] = None,
        ignore_replies_to_others: bool = False,
        ownership_match: Optional[str] = None,
        early_exit_require_ownership: bool = False,
        match_contains: Optional[str] = None,
        extract_vars: Optional[dict[str, str]] = None,
        required_vars: Optional[list[str]] = None,
        failure_keywords: Optional[list[str]] = None,
        early_exit_keywords: Optional[list[str]] = None,
        early_exit_exclude_keywords: Optional[list[str]] = None,
        on_timeout: str = "continue",
    ) -> InteractiveResult:
        """
        不发送消息，仅按低频轮询监听目标群/主题的新 Bot 消息（CR-01/CR-02/R01-B）：
        - 默认参数 100% 保持旧语义（after_message_id=None 初始化为当前最新 ID、ignore_replies_to_others=False、on_timeout="continue"）；
        - 显式传入 after_message_id 时从给定游标升序分页扫描（单轮最多 10 页 = 300 条）；
        - 拆分「消息归属」与「当前轮内容匹配」：
          1) P1 反挂机红线（human_verify_keywords）：本方直回与归属/共享广播优先检出，绝不被 ignore_replies_to_others 或 match_contains 屏蔽；
          2) P2 业务早停（early_exit_keywords 且未命中 early_exit_exclude_keywords）：先验归属，不要求匹配当前轮 match_contains/keywords；
          3) P3 当前轮内容匹配（match_contains + failure_keywords + extract_vars/required_vars + keywords）；
          4) P4 超时按 on_timeout（continue -> success=True / fail -> success=False）返回。
        """
        start = time_module.time()

        if getattr(account, "is_active", True) is False:
            return InteractiveResult(
                success=False,
                status="send_failed",
                error="Account is disabled/inactive",
                execution_time_ms=(time_module.time() - start) * 1000,
            )

        owns_session = session is None
        active_session = session or TelethonSendSession(account=account)

        try:
            client = await self._ensure_session_client_for_account(active_session, account)
            if not client:
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    error="Account not authorized",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            entity, topic_id, from_process_cache, current_entry = (
                await self._resolve_target_for_session(
                    client,
                    account,
                    group,
                    session=active_session,
                    allow_process_cache=True,
                )
            )
            wait_cache_self_healed = False

            async def _wait_with_self_heal(
                op: Callable[[Any, Optional[int]], Awaitable[Any]],
                *,
                check_deadline: Optional[Callable[[], bool]] = None,
            ) -> Any:
                nonlocal entity, topic_id, from_process_cache, current_entry
                nonlocal wait_cache_self_healed
                try:
                    return await op(entity, topic_id)
                except Exception as wait_exc:
                    if (
                        from_process_cache
                        and not wait_cache_self_healed
                        and self._is_entity_cache_invalid_error(
                            wait_exc, has_topic=bool(topic_id)
                        )
                    ):
                        prev_topic_id = topic_id
                        wait_cache_self_healed = True
                        self._evict_target_cache(
                            account,
                            group,
                            session=active_session,
                            expected_entry=current_entry,
                        )
                        if stop_event is not None and stop_event.is_set():
                            raise _PollSelfHealInterrupt("aborted")
                        if check_deadline is not None and check_deadline():
                            raise _PollSelfHealInterrupt("timeout")
                        entity, topic_id, from_process_cache, current_entry = (
                            await self._resolve_target_for_session(
                                client,
                                account,
                                group,
                                session=active_session,
                                allow_process_cache=False,
                            )
                        )
                        if stop_event is not None and stop_event.is_set():
                            raise _PollSelfHealInterrupt("aborted")
                        if check_deadline is not None and check_deadline():
                            raise _PollSelfHealInterrupt("timeout")
                        try:
                            return await op(entity, topic_id)
                        except Exception as retry_exc:
                            if self._is_entity_cache_invalid_error(
                                retry_exc, has_topic=bool(topic_id or prev_topic_id)
                            ):
                                if current_entry is not None:
                                    self._evict_target_cache(
                                        account,
                                        group,
                                        session=active_session,
                                        expected_entry=current_entry,
                                    )
                                else:
                                    self._clear_session_target(active_session, group)
                            raise
                    raise

            self_user_id = await active_session.ensure_self_user_id(client)
            self._backfill_account_identity(
                own_account_identities, getattr(account, "id", None), active_session
            )
            bot_filter = await self._resolve_bot_filter(client, active_session, bot_identifier)

            if after_message_id is not None and int(after_message_id) > 0:
                min_id = int(after_message_id)
            else:
                # 严格保持旧逻辑：after_message_id=None 时仅关注开始等待之后的新消息
                latest = await _wait_with_self_heal(
                    lambda cur_e, _cur_t: self._fetch_recent_messages(
                        client, cur_e, min_id=0, limit=1
                    )
                )
                min_id = getattr(latest[0], "id", 0) if latest else 0

            exclude_set = {int(mid) for mid in (exclude_message_ids or set()) if mid is not None}
            own_msg_acc_map = {
                int(mid): int(aid)
                for mid, aid in (own_sent_msg_accounts or {}).items()
                if mid is not None and aid is not None
            }
            own_ids = {int(mid) for mid in (own_sent_msg_ids or set()) if mid is not None} | set(
                own_msg_acc_map.keys()
            )
            ownership_token = ownership_match.strip() if isinstance(ownership_match, str) and ownership_match.strip() else None
            match_token = match_contains.strip() if isinstance(match_contains, str) and match_contains.strip() else None
            early_kws = [str(k).strip() for k in (early_exit_keywords or []) if str(k).strip()]
            early_excl_kws = [str(k).strip() for k in (early_exit_exclude_keywords or []) if str(k).strip()]
            has_success_matcher = bool(keywords or extract_vars or match_token)
            account_name = (getattr(account, "name", None) or "").strip()
            observer_acc_id = getattr(account, "id", None)
            self_usernames: list[str] = list(active_session.self_extra_usernames or ())
            self_usernames.extend(self._extract_account_usernames(account))
            wait_identity_index = self._build_identity_index(
                own_account_names=own_account_names,
                own_account_identities=own_account_identities,
            )
            wait_collided_names: set[str] = wait_identity_index["collided_names"]
            wait_collided_raw_names: set[str] = wait_identity_index["collided_raw_names"]
            wait_ownership_is_collided = bool(
                ownership_token and ownership_token.lstrip("@").lower() in wait_collided_names
            )
            self_extra_handles: list[str] = []
            if active_session.self_last_name:
                self_extra_handles.append(active_session.self_last_name)
            if active_session.self_full_name:
                self_extra_handles.append(active_session.self_full_name)
            if active_session.self_first_name and active_session.self_last_name:
                self_extra_handles.append(
                    f"{active_session.self_first_name}{active_session.self_last_name}"
                )
            self_extra_handles.extend(active_session.self_extra_usernames)
            self_extra_handles.extend(self._extract_account_identity_handles(account))

            loop = asyncio.get_running_loop()
            deadline = loop.time() + max(duration_seconds, 0.05)
            # CR-C01 / CR-PLAN-02 / CR-CODE-02：分离永不淘汰的 pinned_recheck_ids（exclude_set）与有界近期重查队列
            seen_msg_texts: dict[int, str] = {}
            pinned_recheck_ids: set[int] = {
                int(ex_id)
                for ex_id in exclude_set
                if isinstance(ex_id, int) and not isinstance(ex_id, bool) and ex_id > 0
            }
            recheck_ids: OrderedDict[int, None] = OrderedDict()
            is_non_general_topic = topic_id is not None and int(topic_id) > 1
            topic_scan_cursor = min_id
            global_scan_cursor = min_id
            unmatched_topic_polls = 0
            fetched_senders: dict[Any, Any] = {}
            diag = _PollDiagnostics()

            def _track_wait_recheck(mid_int: int) -> None:
                if mid_int in pinned_recheck_ids:
                    return
                recheck_ids[mid_int] = None
                recheck_ids.move_to_end(mid_int)
                while len(recheck_ids) > self.MAX_PENDING_RECHECK_IDS:
                    recheck_ids.popitem(last=False)

            async def _prepare_wait_candidates(batch_msgs: list[Any]) -> list[dict[str, Any]]:
                prepared: list[dict[str, Any]] = []
                for msg in batch_msgs:
                    msg_id = getattr(msg, "id", None)
                    if msg_id is None or not isinstance(msg_id, int) or isinstance(msg_id, bool):
                        diag.record("other_excluded")
                        continue
                    msg_id_int = int(msg_id)
                    is_business_excluded = msg_id_int in exclude_set
                    if msg_id_int <= min_id and not is_business_excluded:
                        diag.record("other_excluded")
                        continue

                    sender_peer = self._extract_message_sender_peer(msg)
                    if self._is_self_message(msg, self_user_id, sender_peer):
                        diag.record("self_skipped")
                        continue

                    text = self._get_message_text(msg)
                    if seen_msg_texts.get(msg_id_int) == text:
                        diag.record("seen_unchanged")
                        continue
                    bot_ok, effective_peer, effective_sender = await self._message_matches_bot_filter(
                        msg, bot_filter, fetched_senders
                    )
                    if not bot_ok:
                        diag.record(
                            "bot_mismatch",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(text),
                            collect_sample=True,
                        )
                        continue
                    if not self._message_matches_topic(
                        msg, topic_id, None, own_sent_msg_ids=own_ids
                    ):
                        diag.record(
                            "topic_mismatch",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(text),
                            collect_sample=True,
                        )
                        continue

                    reply_to = getattr(msg, "reply_to", None)
                    reply_msg_id = getattr(reply_to, "reply_to_msg_id", None) if reply_to else None
                    reply_msg_int = int(reply_msg_id) if reply_msg_id is not None else None

                    if reply_msg_int is not None and reply_msg_int in own_ids:
                        ownership = "direct_own_reply"
                    elif reply_msg_int is not None and (topic_id is None or reply_msg_int != int(topic_id)):
                        ownership = "reply_to_other"
                    else:
                        if ownership_token and not wait_ownership_is_collided:
                            # CR-C05：非碰撞显式归属标记（如船号「青舟号」等业务标记）严格遵守原始标记契约，
                            # 绝不因提及观察者绕过标记校验，也不因点名队友而误丢弃带正确标记的广播
                            ownership = (
                                "owned_broadcast"
                                if (ownership_token in text)
                                else "unowned_broadcast"
                            )
                        elif wait_collided_names:
                            is_wait_self_mention, wait_mentions_other_only = (
                                self._classify_sender_mention(
                                    msg,
                                    text,
                                    self_user_id=self_user_id,
                                    self_username=active_session.self_username,
                                    self_first_name=active_session.self_first_name,
                                    account_name=account_name,
                                    self_extra_handles=self_extra_handles,
                                    collided_names=wait_collided_names,
                                    self_usernames=self_usernames,
                                )
                            )
                            wait_text_hits_collided = bool(
                                wait_collided_raw_names
                                and any(cn in text for cn in wait_collided_raw_names)
                            )
                            if ownership_token:
                                # wait_ownership_is_collided 为 True：仅权威自 UID / 唯一 @username 可替代碰撞昵称标记
                                ownership = (
                                    "owned_broadcast"
                                    if (is_wait_self_mention and not wait_mentions_other_only)
                                    else "unowned_broadcast"
                                )
                            elif is_wait_self_mention and not wait_mentions_other_only:
                                ownership = "owned_broadcast"
                            elif wait_mentions_other_only or wait_text_hits_collided:
                                # CR-C03：同局昵称碰撞时无权威归属的碰撞/点名文本禁止按 shared_broadcast 放行
                                ownership = "unowned_broadcast"
                            else:
                                ownership = "shared_broadcast"
                        else:
                            ownership = "shared_broadcast"

                    if ownership == "reply_to_other" and ignore_replies_to_others:
                        diag.record(
                            "reply_to_other",
                            msg=msg,
                            sender_peer=effective_peer,
                            sender=effective_sender,
                            text_len=len(text),
                            collect_sample=True,
                        )
                        continue

                    hv_ambiguous = False
                    hv_candidates: list[int] = []
                    if ownership == "direct_own_reply":
                        hv_target_acc_id: Optional[int] = own_msg_acc_map.get(
                            reply_msg_int, observer_acc_id
                        )
                        check_hv = True
                    elif ownership == "reply_to_other":
                        hv_target_acc_id = observer_acc_id
                        check_hv = not ignore_replies_to_others
                    else:
                        # CR-CODE-01 / CR-01：普通 wait 广播统一复用 _resolve_p1_broadcast_target，杜绝外部 @X 与碰撞昵称误停观察账号
                        p1_ok, p1_target, p1_ambiguous, p1_cands = (
                            self._resolve_p1_broadcast_target(
                                msg,
                                text,
                                self_acc_id=observer_acc_id,
                                self_user_id=self_user_id,
                                self_username=active_session.self_username,
                                self_first_name=active_session.self_first_name,
                                self_full_name=active_session.self_full_name,
                                account_name=account_name,
                                self_extra_handles=self_extra_handles,
                                own_account_names=own_account_names,
                                ownership_token=ownership_token,
                                own_account_identities=own_account_identities,
                                self_usernames=self_usernames,
                            )
                        )
                        check_hv = p1_ok
                        hv_target_acc_id = p1_target
                        hv_ambiguous = p1_ambiguous
                        hv_candidates = p1_cands

                    prepared.append(
                        {
                            "msg": msg,
                            "msg_id": msg_id_int,
                            "text": text,
                            "stored_text": text[:MAX_STORED_BOT_REPLY_LENGTH],
                            "msg_date": self._extract_message_date(msg),
                            "ownership": ownership,
                            "hv_target_acc_id": hv_target_acc_id,
                            "hv_ambiguous": hv_ambiguous,
                            "hv_candidates": hv_candidates,
                            "check_hv": check_hv,
                            "effective_peer": effective_peer,
                            "effective_sender": effective_sender,
                            "business_excluded": is_business_excluded or (msg_id_int <= min_id),
                        }
                    )
                return prepared

            def _check_wait_p1(items: list[dict[str, Any]]) -> Optional[InteractiveResult]:
                if not human_verify_keywords:
                    return None
                for item in items:
                    if not item["check_hv"]:
                        continue
                    hv_eval = evaluate_reply_text(
                        item["text"],
                        human_verify_keywords=human_verify_keywords,
                    )
                    if hv_eval["matched_status"] == "human_verify":
                        is_amb = bool(item.get("hv_ambiguous"))
                        return InteractiveResult(
                            success=False,
                            status="human_verify",
                            bot_reply_text=item["stored_text"],
                            bot_reply_msg_id=item["msg_id"],
                            bot_reply_date=item["msg_date"],
                            matched_keywords=hv_eval["matched_keywords"],
                            error=f"等待观察期间命中反挂机验证关键词: {', '.join(hv_eval['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            human_verify_account_id=None if is_amb else item["hv_target_acc_id"],
                            human_verify_ambiguous=is_amb,
                            human_verify_candidate_account_ids=(
                                list(item.get("hv_candidates") or []) if is_amb else []
                            ),
                        )
                return None

            while True:
                if stop_event is not None and stop_event.is_set():
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        error="等待观察被中止",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                diag.poll_rounds += 1
                used_topic_filter = False
                if is_non_general_topic:
                    diag.topic_polls += 1
                fetched_main, topic_scan_cursor, used_topic_filter, aborted_mid = (
                    await _wait_with_self_heal(
                        lambda cur_e, cur_t: self._poll_paginated_messages(
                            client,
                            cur_e,
                            cursor=topic_scan_cursor,
                            reply_to=(
                                int(cur_t) if (cur_t is not None and int(cur_t) > 1) else None
                            ),
                            stop_event=stop_event,
                            page_limit=self.POLL_PAGE_LIMIT,
                            max_pages=self.POLL_MAX_PAGES,
                        ),
                        check_deadline=lambda: loop.time() >= deadline,
                    )
                )
                is_non_general_topic = topic_id is not None and int(topic_id) > 1
                if not is_non_general_topic:
                    used_topic_filter = False
                if aborted_mid:
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        error="等待观察被中止",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )
                diag.total_fetched += len(fetched_main)
                if is_non_general_topic and not used_topic_filter:
                    global_scan_cursor = max(global_scan_cursor, topic_scan_cursor)

                round_msgs: dict[int, Any] = {}
                stage1_msgs: list[Any] = []
                # CR-PLAN-02 / CR-CODE-02：重查 pinned_recheck_ids（永不淘汰）与有界近期重查队列以检出原地编辑为反挂机
                wait_recheck_targets = sorted(pinned_recheck_ids | set(recheck_ids.keys()))
                if wait_recheck_targets:
                    diag.recheck_polls += 1
                    rechecked_wait = await _wait_with_self_heal(
                        lambda cur_e, _cur_t: self._fetch_messages_by_ids(
                            client, cur_e, wait_recheck_targets
                        ),
                        check_deadline=lambda: loop.time() >= deadline,
                    )
                    is_non_general_topic = topic_id is not None and int(topic_id) > 1
                    for msg in rechecked_wait:
                        mid = getattr(msg, "id", None)
                        if not isinstance(mid, int) or isinstance(mid, bool):
                            continue
                        if seen_msg_texts.get(mid) != self._get_message_text(msg):
                            round_msgs[mid] = msg
                            stage1_msgs.append(msg)

                for msg in fetched_main:
                    mid = getattr(msg, "id", None)
                    if not isinstance(mid, int) or isinstance(mid, bool):
                        diag.record("other_excluded")
                        continue
                    if mid <= min_id and mid not in exclude_set:
                        diag.record("other_excluded")
                        continue
                    new_text = self._get_message_text(msg)
                    if seen_msg_texts.get(mid) == new_text:
                        diag.record("seen_unchanged")
                        continue
                    if mid not in round_msgs:
                        round_msgs[mid] = msg
                        stage1_msgs.append(msg)
                    elif new_text != self._get_message_text(round_msgs[mid]):
                        round_msgs[mid] = msg
                        stage1_msgs = [m for m in stage1_msgs if getattr(m, "id", None) != mid]
                        stage1_msgs.append(msg)

                stage1_msgs.sort(key=lambda m: int(getattr(m, "id")))
                prepared_items = await _prepare_wait_candidates(stage1_msgs)
                hv_res = _check_wait_p1(prepared_items)
                if hv_res is not None:
                    return hv_res

                did_global_fallback = False
                remaining_before_fb = deadline - loop.time()
                need_global_fallback = (
                    is_non_general_topic
                    and used_topic_filter
                    and (
                        (unmatched_topic_polls + 1) >= self.TOPIC_FALLBACK_POLL_INTERVAL
                        or remaining_before_fb <= max(poll_interval_seconds * 1.5, 1.5)
                    )
                )
                if need_global_fallback:
                    did_global_fallback = True
                    diag.global_fallback_polls += 1
                    unmatched_topic_polls = 0
                    fetched_global, global_scan_cursor, _, aborted_mid = (
                        await _wait_with_self_heal(
                            lambda cur_e, _cur_t: self._poll_paginated_messages(
                                client,
                                cur_e,
                                cursor=global_scan_cursor,
                                reply_to=None,
                                stop_event=stop_event,
                                page_limit=self.POLL_PAGE_LIMIT,
                                max_pages=self.POLL_MAX_PAGES,
                            ),
                            check_deadline=lambda: loop.time() >= deadline,
                        )
                    )
                    if aborted_mid:
                        return InteractiveResult(
                            success=False,
                            status="timeout",
                            error="等待观察被中止",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    diag.total_fetched += len(fetched_global)
                    stage2_delta: list[Any] = []
                    replaced_ids: set[int] = set()
                    for msg in fetched_global:
                        mid = getattr(msg, "id", None)
                        if not isinstance(mid, int) or isinstance(mid, bool):
                            diag.record("other_excluded")
                            continue
                        if mid <= min_id and mid not in exclude_set:
                            diag.record("other_excluded")
                            continue
                        new_text = self._get_message_text(msg)
                        if seen_msg_texts.get(mid) == new_text:
                            diag.record("seen_unchanged")
                            continue
                        if mid not in round_msgs:
                            round_msgs[mid] = msg
                            stage2_delta.append(msg)
                        elif new_text != self._get_message_text(round_msgs[mid]):
                            # CR-C01：同轮全群补扫看到同 ID 较新版本时替换旧候选，清除过期业务候选并重判 P1
                            round_msgs[mid] = msg
                            replaced_ids.add(mid)
                            stage2_delta.append(msg)
                    if replaced_ids:
                        prepared_items = [
                            it for it in prepared_items if it["msg_id"] not in replaced_ids
                        ]
                    if stage2_delta:
                        stage2_delta.sort(key=lambda m: int(getattr(m, "id")))
                        extra_items = await _prepare_wait_candidates(stage2_delta)
                        hv_res2 = _check_wait_p1(extra_items)
                        if hv_res2 is not None:
                            return hv_res2
                        prepared_items.extend(extra_items)
                        prepared_items.sort(key=lambda it: it["msg_id"])

                # 合并去重并按 msg_id 升序排列后：全轮 P1 已优先查毕；按用户裁决保留原版逐条升序 P2(early_exit) -> P3(内容匹配) 契约
                for item in prepared_items:
                    if item.get("business_excluded"):
                        diag.record("other_excluded")
                        continue
                    text = item["text"]
                    stored_text = item["stored_text"]
                    msg_id_int = item["msg_id"]
                    msg_date = item["msg_date"]
                    ownership = item["ownership"]
                    hv_target_acc_id = item["hv_target_acc_id"]

                    if early_kws:
                        allow_early_exit = ownership in ("direct_own_reply", "owned_broadcast") or (
                            not early_exit_require_ownership
                            and ownership == "shared_broadcast"
                        )
                        if allow_early_exit:
                            excluded_early = any(ek in text for ek in early_excl_kws)
                            if not excluded_early:
                                hit_early = [kw for kw in early_kws if kw in text]
                                if hit_early:
                                    return InteractiveResult(
                                        success=True,
                                        status="early_exit",
                                        bot_reply_text=stored_text,
                                        bot_reply_msg_id=msg_id_int,
                                        bot_reply_date=msg_date,
                                        matched_keywords=hit_early,
                                        execution_time_ms=(time_module.time() - start) * 1000,
                                    )

                    if ownership == "unowned_broadcast":
                        diag.record(
                            "ownership_or_mode_filtered",
                            msg=item["msg"],
                            sender_peer=item["effective_peer"],
                            sender=item["effective_sender"],
                            text_len=len(text),
                            collect_sample=True,
                        )
                        continue
                    if match_token and match_token not in text:
                        diag.record(
                            "ownership_or_mode_filtered",
                            msg=item["msg"],
                            sender_peer=item["effective_peer"],
                            sender=item["effective_sender"],
                            text_len=len(text),
                            collect_sample=True,
                        )
                        continue

                    # CR-CODE-01：所有合格 P1 消息已在 _check_wait_p1 经统一身份裁决检出；此处严禁重判 human_verify
                    eval_res = evaluate_reply_text(
                        text,
                        extract_vars=extract_vars,
                        required_vars=required_vars,
                        success_keywords=keywords or [],
                        failure_keywords=failure_keywords or [],
                        human_verify_keywords=[],
                    )
                    m_status = eval_res["matched_status"]
                    if m_status == "human_verify":
                        return InteractiveResult(
                            success=False,
                            status="human_verify",
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id_int,
                            bot_reply_date=msg_date,
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"等待观察期间命中反挂机验证关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            human_verify_account_id=hv_target_acc_id,
                        )
                    if m_status == "failure":
                        return InteractiveResult(
                            success=False,
                            status="failure",
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id_int,
                            bot_reply_date=msg_date,
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"命中失败关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    if m_status == "error":
                        return InteractiveResult(
                            success=False,
                            status="failure",
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id_int,
                            bot_reply_date=msg_date,
                            error="; ".join(eval_res["errors"]),
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    if has_success_matcher and m_status == "success":
                        return InteractiveResult(
                            success=True,
                            status="success",
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id_int,
                            bot_reply_date=msg_date,
                            extracted_vars=eval_res["extracted_vars"],
                            matched_keywords=eval_res["matched_keywords"],
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    diag.record(
                        "evaluated_no_match",
                        msg=item["msg"],
                        sender_peer=item["effective_peer"],
                        sender=item["effective_sender"],
                        text_len=len(text),
                        collect_sample=True,
                    )

                # 单轮结束未命中终态时，更新 seen_msg_texts（允许原地编辑重判 P1）并登记有界重查
                for r_mid, r_msg in round_msgs.items():
                    seen_msg_texts[r_mid] = self._get_message_text(r_msg)
                    _track_wait_recheck(r_mid)

                if is_non_general_topic and used_topic_filter and not did_global_fallback:
                    unmatched_topic_polls += 1

                if loop.time() >= deadline:
                    elapsed_ms = (time_module.time() - start) * 1000
                    self._emit_timeout_diagnostics(
                        event="wait_for_bot_message_timeout",
                        level="WARNING" if on_timeout == "fail" else "INFO",
                        account=account,
                        group=group,
                        topic_id=topic_id,
                        sent_msg_id=None,
                        min_id=min_id,
                        bot_filter=bot_filter,
                        diag=diag,
                        elapsed_ms=elapsed_ms,
                        deadline_expired=False,
                        extra={
                            "on_timeout": on_timeout,
                            "duration_seconds": duration_seconds,
                        },
                    )
                    if on_timeout == "fail":
                        return InteractiveResult(
                            success=False,
                            status="timeout",
                            error=f"等待 Bot 消息超时（>{duration_seconds}s）",
                            execution_time_ms=elapsed_ms,
                        )
                    return InteractiveResult(
                        success=True,
                        status="timeout",
                        error=None,
                        execution_time_ms=elapsed_ms,
                    )

                remaining = deadline - loop.time()
                await self._interruptible_sleep(
                    min(max(poll_interval_seconds, 0.05), max(remaining, 0.0)), stop_event
                )
        except asyncio.CancelledError:
            raise
        except _PollSelfHealInterrupt as intr:
            if intr.reason == "aborted":
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    error="等待观察被中止",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            if on_timeout == "fail":
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    error=f"等待观察超时（>{duration_seconds}s）未等到预期 Bot 消息",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            return InteractiveResult(
                success=True,
                status="timeout",
                error=None,
                execution_time_ms=(time_module.time() - start) * 1000,
            )
        except Exception as exc:
            # CR-C04：观察轮询异常转为规范失败结果，避免绕过状态收口与失败清理
            logger.error(f"wait_for_bot_message polling error: {exc}")
            return InteractiveResult(
                success=False,
                status="failure",
                error=f"观察轮询通信异常: {exc}",
                flood_wait_seconds=float(exc.seconds) if isinstance(exc, FloodWaitError) else 0.0,
                execution_time_ms=(time_module.time() - start) * 1000,
            )
        finally:
            if owns_session:
                # CR-CODE-04：观察器退出断连清理有界等待，超时或异常绝不阻塞取消且绝不覆盖已判定的观察结果
                try:
                    await asyncio.wait_for(
                        active_session.close(),
                        timeout=self.WATCH_CLOSE_TIMEOUT_SECONDS,
                    )
                except (asyncio.TimeoutError, Exception) as close_exc:
                    logger.warning(
                        f"watch_human_verify session close timed out or failed: {close_exc}"
                    )
                    active_session.client = None

    @staticmethod
    async def _fetch_messages_after_with_meta(
        client,
        entity,
        *,
        min_id: int = 0,
        limit: int = 30,
        reply_to: Optional[int] = None,
    ) -> tuple[list[Any], bool]:
        """按 ID 严格升序拉取 min_id 之后的消息，支持可选论坛主题 reply_to 过滤与多级 TypeError 降级。"""
        used_topic_filter = False
        res: Any = None
        if reply_to is not None:
            try:
                if min_id and min_id > 0:
                    res = await client.get_messages(
                        entity, limit=limit, min_id=min_id, reverse=True, reply_to=reply_to
                    )
                else:
                    res = await client.get_messages(
                        entity, limit=limit, reply_to=reply_to
                    )
                used_topic_filter = True
            except TypeError:
                try:
                    if min_id and min_id > 0:
                        res = await client.get_messages(
                            entity, limit=limit, min_id=min_id, reply_to=reply_to
                        )
                    else:
                        res = await client.get_messages(
                            entity, limit=limit, reply_to=reply_to
                        )
                    used_topic_filter = True
                except TypeError:
                    used_topic_filter = False
                    res = None

        if not used_topic_filter:
            try:
                if min_id and min_id > 0:
                    res = await client.get_messages(
                        entity, limit=limit, min_id=min_id, reverse=True
                    )
                else:
                    res = await client.get_messages(entity, limit=limit)
            except TypeError:
                res = await MessageEngine._fetch_recent_messages(
                    client, entity, min_id=min_id, limit=limit
                )

        if res is None:
            items: list[Any] = []
        elif isinstance(res, list):
            items = list(res)
        else:
            try:
                items = list(res)
            except TypeError:
                items = [res]

        filtered = [
            m
            for m in items
            if getattr(m, "id", None) is not None
            and isinstance(getattr(m, "id", None), int)
            and not isinstance(getattr(m, "id", None), bool)
            and int(getattr(m, "id")) > int(min_id or 0)
        ]
        filtered.sort(key=lambda m: int(getattr(m, "id")))
        return filtered, used_topic_filter

    @staticmethod
    async def _fetch_messages_after(
        client,
        entity,
        *,
        min_id: int = 0,
        limit: int = 30,
    ) -> list[Any]:
        """按 ID 严格升序拉取 min_id 之后的消息（R01-B），旧 Mock 不支持 reverse 时自动降级。"""
        items, _ = await MessageEngine._fetch_messages_after_with_meta(
            client, entity, min_id=min_id, limit=limit, reply_to=None
        )
        return items

    @staticmethod
    async def _fetch_messages_by_ids(
        client,
        entity,
        ids: Iterable[int],
    ) -> list[Any]:
        """按消息 ID 精准刷新占位消息（捕获旧 Mock 异常并仅保留命中目标 ID 集合的消息）。"""
        target_ids = [
            int(i) for i in ids if isinstance(i, int) and not isinstance(i, bool) and i > 0
        ]
        if not target_ids:
            return []
        target_set = set(target_ids)
        try:
            res = await client.get_messages(entity, ids=target_ids)
        except asyncio.CancelledError:
            raise
        except _PROTECTED_TELETHON_ERRORS:
            raise
        except Exception as exc:
            if MessageEngine._is_entity_cache_invalid_error(exc, has_topic=True):
                raise
            logger.debug(f"_fetch_messages_by_ids skipped: {exc}")
            return []
        if res is None:
            return []
        if isinstance(res, list):
            items = res
        else:
            try:
                items = list(res)
            except TypeError:
                items = [res]
        matched: list[Any] = []
        for m in items:
            if m is None:
                continue
            mid = getattr(m, "id", None)
            if isinstance(mid, int) and not isinstance(mid, bool) and mid in target_set:
                matched.append(m)
        matched.sort(key=lambda m: int(getattr(m, "id")))
        return matched

    @classmethod
    async def _poll_paginated_messages(
        cls,
        client,
        entity,
        *,
        cursor: int,
        reply_to: Optional[int],
        stop_event: Optional[asyncio.Event],
        page_limit: int = POLL_PAGE_LIMIT,
        max_pages: int = POLL_MAX_PAGES,
        deadline: Optional[float] = None,
        clock: Optional[Callable[[], float]] = None,
    ) -> tuple[list[Any], int, bool, bool]:
        """有界升序分页拉取新消息，返回 (messages, next_cursor, used_topic_filter, aborted)。"""
        collected: list[Any] = []
        cur = int(cursor)
        used_topic_filter = False
        for _page in range(max_pages):
            if stop_event is not None and stop_event.is_set():
                return collected, cur, used_topic_filter, True
            fetch_coro = cls._fetch_messages_after_with_meta(
                client,
                entity,
                min_id=cur,
                limit=page_limit,
                reply_to=reply_to,
            )
            if stop_event is not None or deadline is not None:
                aborted_io, timed_out_io, fetch_res = await cls._await_with_stop(
                    fetch_coro,
                    stop_event=stop_event,
                    deadline=deadline,
                    clock=clock,
                )
                if aborted_io:
                    return collected, cur, used_topic_filter, True
                if timed_out_io:
                    return collected, cur, used_topic_filter, False
                batch, used_tf = fetch_res
            else:
                batch, used_tf = await fetch_coro
            used_topic_filter = used_tf
            if not batch:
                break
            collected.extend(batch)
            max_batch_id = max(int(getattr(m, "id")) for m in batch)
            if max_batch_id <= cur:
                break
            cur = max_batch_id
            if len(batch) < page_limit:
                break
        return collected, cur, used_topic_filter, False

    @staticmethod
    async def _fetch_recent_messages(client, entity, *, min_id: int = 0, limit: int = 25) -> list[Any]:
        try:
            if min_id and min_id > 0:
                res = await client.get_messages(entity, limit=limit, min_id=min_id)
            else:
                res = await client.get_messages(entity, limit=limit)
        except TypeError:
            # 兼容简化 mock 的 get_messages(entity, limit=...)
            res = await client.get_messages(entity, limit=limit)
        if res is None:
            return []
        if isinstance(res, list):
            return res
        try:
            return list(res)
        except TypeError:
            return [res]

    async def _send_via_telethon(
        self,
        account: Account,
        group: Group,
        content: str,
        max_retries: int,
        start: float,
        session: Optional[TelethonSendSession] = None,
        stop_event: Optional[asyncio.Event] = None,
        before_send_check: Optional[Callable[[], Awaitable[Optional[str]]]] = None,
    ) -> SendResult:
        last_error = None
        owns_client = session is None
        cache_self_healed = False

        async def _check_pre_send_abort() -> Optional[str]:
            if stop_event is not None and stop_event.is_set():
                return "发送前运行已被中止或失锁"
            if before_send_check is not None:
                return await before_send_check()
            return None

        for attempt in range(max_retries + 1):
            abort_err = await _check_pre_send_abort()
            if abort_err:
                return SendResult(
                    success=False,
                    error=abort_err,
                    execution_time_ms=(time_module.time() - start) * 1000,
                    aborted=True,
                )

            client = None
            try:
                if session is not None:
                    client = await self._ensure_session_client_for_account(session, account)
                else:
                    client = await telethon_manager.get_client(account.session_data)

                if not client:
                    return SendResult(
                        success=False,
                        error="Account not authorized",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                try:
                    entity, topic_id, from_process_cache, cached_entry = (
                        await self._resolve_target_for_session(
                            client,
                            account,
                            group,
                            session=session,
                            allow_process_cache=True,
                        )
                    )
                except Exception as initial_resolve_exc:
                    if self._is_deterministic_target_resolve_error(
                        initial_resolve_exc, has_topic=True
                    ):
                        logger.error(
                            f"Telethon deterministic target resolve failed: {initial_resolve_exc}"
                        )
                        return SendResult(
                            success=False,
                            error=str(initial_resolve_exc),
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    raise

                # CR-C01：完成所有连接与实体/主题解析后、真正发信前最后一次硬校验（含重试）
                abort_err = await _check_pre_send_abort()
                if abort_err:
                    return SendResult(
                        success=False,
                        error=abort_err,
                        execution_time_ms=(time_module.time() - start) * 1000,
                        aborted=True,
                    )

                async def _deliver_once(
                    target_entity: Any, target_topic_id: Optional[int]
                ) -> Optional[int]:
                    if target_topic_id:
                        # 论坛主题使用 top_msg_id 约束目标线程；若主题不存在则直接失败，不降级到主群。
                        req = functions.messages.SendMessageRequest(
                            peer=target_entity,
                            message=content,
                            reply_to=types.InputReplyToMessage(
                                reply_to_msg_id=target_topic_id,
                                top_msg_id=target_topic_id,
                            ),
                        )
                        updates = await client(req)
                        return self._extract_sent_message_id(
                            updates,
                            expected_random_id=getattr(req, "random_id", None),
                        )
                    msg = await client.send_message(target_entity, content)
                    return getattr(msg, "id", None)

                sent_message_id = None
                try:
                    sent_message_id = await _deliver_once(entity, topic_id)
                except Exception as send_exc:
                    if (
                        from_process_cache
                        and not cache_self_healed
                        and self._is_entity_cache_invalid_error(
                            send_exc, has_topic=bool(topic_id)
                        )
                    ):
                        prev_topic_id = topic_id
                        cache_self_healed = True
                        self._evict_target_cache(
                            account,
                            group,
                            session=session,
                            expected_entry=cached_entry,
                        )
                        abort_err = await _check_pre_send_abort()
                        if abort_err:
                            return SendResult(
                                success=False,
                                error=abort_err,
                                execution_time_ms=(time_module.time() - start) * 1000,
                                aborted=True,
                            )
                        new_entry: Optional[_CachedTargetEntity] = None
                        try:
                            entity, topic_id, _, new_entry = (
                                await self._resolve_target_for_session(
                                    client,
                                    account,
                                    group,
                                    session=session,
                                    allow_process_cache=False,
                                )
                            )
                        except Exception as resolve_exc:
                            if self._is_deterministic_target_resolve_error(
                                resolve_exc, has_topic=True
                            ):
                                logger.error(
                                    f"Telethon entity cache self-heal re-resolve failed: {resolve_exc}"
                                )
                                return SendResult(
                                    success=False,
                                    error=str(resolve_exc),
                                    execution_time_ms=(time_module.time() - start) * 1000,
                                )
                            raise

                        abort_err = await _check_pre_send_abort()
                        if abort_err:
                            return SendResult(
                                success=False,
                                error=abort_err,
                                execution_time_ms=(time_module.time() - start) * 1000,
                                aborted=True,
                            )
                        try:
                            sent_message_id = await _deliver_once(entity, topic_id)
                        except Exception as retry_exc:
                            if self._is_entity_cache_invalid_error(
                                retry_exc, has_topic=bool(topic_id or prev_topic_id)
                            ):
                                if new_entry is not None:
                                    self._evict_target_cache(
                                        account,
                                        group,
                                        session=session,
                                        expected_entry=new_entry,
                                    )
                                else:
                                    self._clear_session_target(session, group)
                                logger.error(
                                    f"Telethon entity cache self-heal retry failed: {retry_exc}"
                                )
                                return SendResult(
                                    success=False,
                                    error=str(retry_exc),
                                    execution_time_ms=(time_module.time() - start) * 1000,
                                )
                            raise
                    else:
                        raise

                if owns_client:
                    # CR-CODE-03：已确认发送成功后的连接清理异常绝不得回退进入重试循环触发重复发送
                    try:
                        await client.disconnect()
                    except Exception as disc_exc:
                        logger.warning(
                            f"Telethon post-send disconnect failed (msg_id={sent_message_id}): {disc_exc}"
                        )

                logger.info(
                    f"Telethon: sent to {group.chat_id or group.username}, msg_id={sent_message_id}"
                )
                return SendResult(
                    success=True,
                    message_id=sent_message_id,
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            except _SessionAccountMismatchError as e:
                logger.error(f"Telethon send session account mismatch: {e}")
                return SendResult(
                    success=False,
                    error=str(e),
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            except FloodWaitError as e:
                logger.warning(f"FloodWait {e.seconds}s, attempt {attempt + 1}")
                last_error = f"FloodWait: {e.seconds}s"
                max_flood_sleep = await self._resolve_flood_wait_max_sleep_seconds()
                if (
                    attempt < max_retries
                    and e.seconds <= max_flood_sleep
                ):
                    ok_sleep = await self._interruptible_sleep(e.seconds + 1, stop_event)
                    if not ok_sleep:
                        return SendResult(
                            success=False,
                            error="FloodWait 等待期间运行被中止或失锁",
                            flood_wait_seconds=e.seconds,
                            execution_time_ms=(time_module.time() - start) * 1000,
                            aborted=True,
                        )
                    continue
                return SendResult(
                    success=False,
                    error=last_error,
                    flood_wait_seconds=e.seconds,
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            except PeerFloodError:
                return SendResult(
                    success=False,
                    error="Peer flood error - too many requests",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            except UserBannedInChannelError:
                return SendResult(
                    success=False,
                    error="Account banned in this channel",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            except ChatWriteForbiddenError:
                return SendResult(
                    success=False,
                    error="Cannot write in this chat",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            except Exception as e:
                logger.error(f"Telethon send error (attempt {attempt + 1}): {e}")
                last_error = str(e)
                if session is not None:
                    await session.reset()
                if attempt < max_retries:
                    ok_sleep = await self._interruptible_sleep(2 ** attempt, stop_event)
                    if not ok_sleep:
                        return SendResult(
                            success=False,
                            error="发送重试等待期间运行被中止或失锁",
                            execution_time_ms=(time_module.time() - start) * 1000,
                            aborted=True,
                        )

            finally:
                if owns_client:
                    try:
                        if client and client.is_connected():
                            await client.disconnect()
                    except Exception:
                        pass

        return SendResult(
            success=False,
            error=last_error or "Max retries exceeded",
            execution_time_ms=(time_module.time() - start) * 1000,
        )

    async def _resolve_entity(self, client, group: Group):
        topic_target = self._parse_topic_link(group.invite_link)
        if topic_target:
            if topic_target["entity_ref"] is not None:
                return await client.get_entity(topic_target["entity_ref"])

        if group.chat_id:
            try:
                return await client.get_entity(group.chat_id)
            except (asyncio.CancelledError, *_PROTECTED_TELETHON_ERRORS):
                raise
            except Exception:
                pass
        if group.username:
            return await client.get_entity(group.username)
        if group.invite_link:
            return await client.get_entity(group.invite_link)
        raise ValueError(f"Cannot resolve entity for group {group.id}")

    def _parse_topic_link(self, raw_link: Optional[str]) -> Optional[dict[str, int | str | None]]:
        if not raw_link:
            return None

        normalized = raw_link.strip()
        if not normalized:
            return None

        if re.match(r"^https?://t\.me/c/[A-Za-z_][^/]+/\d+/?(?:\?.*)?$", normalized):
            raise ValueError("主题链接格式无效：/c/ 后面应为内部数值 ID，不应为用户名")

        match = self._TOPIC_LINK_PATTERN.match(normalized)
        if not match:
            return None

        if match.group("internal"):
            internal_chat = match.group("internal_chat")
            if not internal_chat or not internal_chat.isdigit():
                raise ValueError("主题链接中的内部频道 ID 无效")
            return {
                "entity_ref": int(f"-100{internal_chat}"),
                "message_id": int(match.group("internal_msg")),
            }

        return {
            "entity_ref": match.group("username"),
            "message_id": int(match.group("public_msg")),
        }

    async def _resolve_topic_id(self, client, group: Group, entity) -> Optional[int]:
        topic_target = self._parse_topic_link(group.invite_link)
        if not topic_target:
            return None

        message_id = topic_target["message_id"]
        message = await client.get_messages(entity, ids=message_id)
        if not message:
            logger.warning(
                f"Topic creation message {message_id} not found, "
                f"but the topic may still exist. Will try sending with topic_id={message_id}"
            )
            return message_id

        reply_to = getattr(message, "reply_to", None)
        if reply_to and getattr(reply_to, "forum_topic", False):
            top_id = getattr(reply_to, "reply_to_top_id", None) or getattr(
                reply_to, "reply_to_msg_id", None
            )
            if top_id:
                return top_id

        action = getattr(message, "action", None)
        if isinstance(action, (types.MessageActionTopicCreate, types.MessageActionTopicEdit)):
            return message.id

        raise ValueError("给定链接不是论坛主题消息，或主题上下文不可识别")

    async def validate_target(
        self,
        account: Account,
        group: Group,
    ) -> tuple[bool, str]:
        """校验目标群是否能被当前发送通道解析，真正发信能力以测试发送结果为准。"""
        if account.account_type == AccountType.USER:
            if not account.session_data:
                self._evict_target_cache(account, group)
                return False, "账号未登录或缺少会话信息"
            client = await telethon_manager.get_client(account.session_data)
            if not client:
                self._evict_target_cache(account, group)
                return False, "账号未登录或登录态已失效"
            try:
                entity = await self._resolve_entity(client, group)
                topic_id = await self._resolve_topic_id(client, group, entity)
                cacheable_peer = self._extract_cacheable_input_peer(entity)
                if cacheable_peer is not None:
                    self._set_cached_target_entity(account, group, cacheable_peer, topic_id)
                else:
                    self._evict_target_cache(account, group)
                if topic_id:
                    return True, f"目标主题可解析，topic_id={topic_id}，可继续测试发送"
                return True, "目标群可解析，可进一步使用测试发送确认发言权限"
            except Exception as exc:
                self._evict_target_cache(account, group)
                logger.error(f"Validate group target failed: group={group.id}, error={exc}")
                return False, str(exc)
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass

        self._evict_target_cache(account, group)
        return False, f"Unsupported account type: {account.account_type}"

    async def send_direct(
        self,
        account: Account,
        target: Union[int, str],
        content: str,
    ) -> SendResult:
        """Send to a raw target without a Group record."""
        start = time_module.time()

        if getattr(account, "is_active", True) is False:
            return SendResult(
                success=False,
                error="Account is disabled/inactive",
                execution_time_ms=(time_module.time() - start) * 1000,
            )

        if account.account_type == AccountType.USER:
            client = await telethon_manager.get_client(account.session_data)
            if not client:
                return SendResult(
                    success=False,
                    error="Account not authorized",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            try:
                entity = await client.get_entity(target)
                msg = await client.send_message(entity, content)
                return SendResult(
                    success=True,
                    message_id=msg.id,
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            except Exception as e:
                return SendResult(
                    success=False,
                    error=str(e),
                    execution_time_ms=(time_module.time() - start) * 1000,
                )
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass
        return SendResult(
            success=False,
            error=f"Unsupported account type: {account.account_type}",
            execution_time_ms=(time_module.time() - start) * 1000,
        )


message_engine = MessageEngine()
