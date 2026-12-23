import asyncio
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import re
import time as time_module
from typing import Any, Awaitable, Callable, Iterable, Iterator, Optional, Union
from urllib.parse import parse_qs, urlparse

from loguru import logger
from telethon import functions, types
from telethon.errors import (
    ChatWriteForbiddenError,
    FloodWaitError,
    PeerFloodError,
    UserBannedInChannelError,
)

from app.core.config import get_settings
from app.models.account import Account, AccountType
from app.models.group import Group
from app.services.regex_matcher import evaluate_reply_text
from app.services.system_setting_service import SystemSettingService
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import TemplateRenderError, render_template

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
    status: str  # success | failure | timeout | extract_failed | human_verify | send_failed | no_match | early_exit | aborted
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

    async def ensure_client(self):
        if self.client is not None:
            if not hasattr(self.client, "is_connected") or self.client.is_connected():
                return self.client
            await self.close()
        self.client = await telethon_manager.get_client(self.account.session_data)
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
            if entity is not None and getattr(entity, "id", None) is not None:
                bot_id = int(entity.id)
                self.resolved_bots[key] = bot_id
                return bot_id
        except Exception as exc:
            logger.debug(f"Could not resolve bot_identifier={key} via get_entity: {exc}")
        return None

    async def reset(self) -> None:
        await self.close()
        self.resolved_targets.clear()
        self.resolved_bots.clear()
        self.self_user_id = None
        self.self_username = None
        self.self_first_name = None
        self.self_last_name = None
        self.self_full_name = None
        self.self_extra_usernames.clear()

    async def close(self) -> None:
        if self.client is not None:
            try:
                if not hasattr(self.client, "is_connected") or self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            finally:
                self.client = None


# 识别紧跟在命令用法示例后的参数占位符（如 ".请离 @道友"），仅限同行空白，避免误伤换行后的真实 @提及
_CMD_PLACEHOLDER_PREFIX_RE = re.compile(
    r"(?:^|[ \t\n（(\[【：:;；,，、可发用])[\.。][^\s@，。；、!！?？()（）\[\]【】]{1,12}[ \t]+$"
)


class MessageEngine:
    _TOPIC_LINK_PATTERN = re.compile(
        r"^https?://t\.me/(?:(?P<internal>c)/(?P<internal_chat>\d+)/(?P<internal_msg>\d+)|(?P<username>[A-Za-z0-9_]+)/(?P<public_msg>\d+))/?(?:\?.*)?$"
    )

    def __init__(self):
        self._db_factory: Any = None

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

    @asynccontextmanager
    async def batch_session(self, account: Account):
        """在多条消息发送期间复用同一个 Telethon 客户端连接，退出时统一断开。"""
        session = TelethonSendSession(account=account)
        try:
            yield session
        finally:
            await session.close()

    @staticmethod
    def _extract_sent_message_id(updates: Any) -> Optional[int]:
        """从 Telethon SendMessageRequest 返回值中提取消息 ID（优先 UpdateMessageID 与 out=True，防活跃群误取他人消息 ID）。"""
        if updates is None:
            return None
        if isinstance(updates, types.UpdateShortSentMessage):
            return updates.id
        update_items = list(getattr(updates, "updates", []) or [])
        # 1. 优先提取 UpdateMessageID（MTProto 显式对应本次发送请求）
        for update_item in update_items:
            if isinstance(update_item, types.UpdateMessageID):
                return update_item.id
        # 2. 次选显式标记为己方发出（out=True）的新消息
        for update_item in update_items:
            if isinstance(
                update_item,
                (types.UpdateNewMessage, types.UpdateNewChannelMessage),
            ):
                msg = getattr(update_item, "message", None)
                if getattr(msg, "out", False) is True and getattr(msg, "id", None) is not None:
                    return msg.id
        # 3. 兜底兼容未标注 out 的简化对象（仍排除明确标记 out=False 的他人消息）
        for update_item in update_items:
            if isinstance(
                update_item,
                (types.UpdateNewMessage, types.UpdateNewChannelMessage),
            ):
                msg = getattr(update_item, "message", None)
                if getattr(msg, "out", None) is not False and getattr(msg, "id", None) is not None:
                    return msg.id
        direct_id = getattr(updates, "id", None)
        if isinstance(direct_id, int):
            return direct_id
        return None

    @staticmethod
    def _message_matches_bot(
        msg: Any,
        bot_identifier: Optional[str],
        bot_user_id: Optional[int],
    ) -> bool:
        if not bot_identifier:
            return True
        sender_id = getattr(msg, "sender_id", None)
        if sender_id is None:
            from_id = getattr(msg, "from_id", None)
            sender_id = getattr(from_id, "user_id", None)
        if bot_user_id is not None and sender_id is not None:
            if int(sender_id) == int(bot_user_id):
                return True
            return False

        # 回退按 username 比较（兼容测试 mock 或未解析出 user_id 的场景）
        normalized = str(bot_identifier).strip().lstrip("@").lower()
        sender = getattr(msg, "sender", None)
        username = getattr(sender, "username", None) or getattr(msg, "sender_username", None)
        if username:
            return str(username).strip().lstrip("@").lower() == normalized
        if normalized.lstrip("-").isdigit() and sender_id is not None:
            return int(sender_id) == int(normalized)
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
        if top_id is not None:
            return int(top_id) == int(topic_id)
        if reply_msg_id is not None and int(reply_msg_id) == int(topic_id):
            return True
        if sent_message_id is not None and reply_msg_id is not None and int(reply_msg_id) == int(sent_message_id):
            return True
        if own_sent_msg_ids and reply_msg_id is not None and int(reply_msg_id) in own_sent_msg_ids:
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
    ) -> tuple[bool, bool]:
        """
        识别非 Reply 消息中的 @mention / MentionName / TextUrl(tg://user) 归属：
        返回 (is_self_mention, mentions_other_only)。
        """
        self_handles: set[str] = set()
        raw_handles: list[Any] = [self_username, account_name, self_first_name]
        if self_extra_handles is not None:
            raw_handles.extend(self_extra_handles)
        for raw in raw_handles:
            if isinstance(raw, str) and raw.strip():
                self_handles.add(raw.strip().lstrip("@").lower())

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

        try:
            # CR-C03：发送前先探测当前群最新消息 ID 作为兜底新鲜边界（若 sent_message_id 为空时防扫历史旧消息）
            pre_send_min_id: Optional[int] = None
            try:
                pre_client = await active_session.ensure_client()
                if pre_client is not None:
                    cached_pre = active_session.resolved_targets.get(group.id)
                    if cached_pre is not None:
                        pre_entity, _ = cached_pre
                    else:
                        pre_entity = await self._resolve_entity(pre_client, group)
                        pre_topic = await self._resolve_topic_id(pre_client, group, pre_entity)
                        if group.id is not None:
                            active_session.resolved_targets[group.id] = (pre_entity, pre_topic)
                    latest_before = await self._fetch_recent_messages(
                        pre_client, pre_entity, min_id=0, limit=1
                    )
                    if latest_before:
                        first_id = getattr(latest_before[0], "id", None)
                        if isinstance(first_id, int) and first_id > 0:
                            pre_send_min_id = first_id
            except Exception as exc:
                logger.debug(f"Pre-send baseline fetch skipped: {exc}")

            # CR-C01：网络预采返回后、真正调用 send 前立即检查中止/失锁与全员状态，拦截预采期间并发取消或强解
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
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    sent_message_id=sent_msg_id,
                    error="无法确定发送后消息新鲜边界（sent_message_id 缺失且无历史基线），已按安全策略终止轮询",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            client = await active_session.ensure_client()
            if not client:
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    sent_message_id=sent_msg_id,
                    error="发送成功但连接已断开，无法获取回复",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            cached = active_session.resolved_targets.get(group.id)
            if cached is not None:
                entity, topic_id = cached
            else:
                entity = await self._resolve_entity(client, group)
                topic_id = await self._resolve_topic_id(client, group, entity)
                if group.id is not None:
                    active_session.resolved_targets[group.id] = (entity, topic_id)

            self_user_id = await active_session.ensure_self_user_id(client)
            bot_user_id = await active_session.resolve_bot_user_id(client, bot_identifier)
            account_name = (getattr(account, "name", None) or "").strip()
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
            match_token = (
                match_contains.strip()
                if isinstance(match_contains, str) and match_contains.strip()
                else None
            )
            allow_bcast_kws = [
                str(k).strip() for k in (allow_broadcast_keywords or []) if str(k).strip()
            ]
            effective_reply_mode = str(reply_match_mode or "any")

            loop = asyncio.get_running_loop()
            now_fn = clock or loop.time
            poll_deadline = now_fn() + max(timeout_seconds, 0.1)
            if absolute_deadline is not None:
                deadline = min(poll_deadline, float(absolute_deadline))
            else:
                deadline = poll_deadline
            # 记录已评估消息的文本快照，支持 Bot 先发占位消息再编辑为正式回复时重新评估
            seen_msg_texts: dict[int, str] = {}
            last_extract_failed: Optional[InteractiveResult] = None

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
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error=f"等待 Bot 回复已超过批次截止时间窗",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                messages = await self._fetch_recent_messages(client, entity, min_id=min_id, limit=25)
                poll_now = now_fn()
                deadline_expired = (
                    absolute_deadline is not None and poll_now > float(absolute_deadline)
                )

                filtered: list[Any] = []
                for msg in messages:
                    msg_id = getattr(msg, "id", None)
                    if msg_id is None:
                        continue
                    if msg_id <= min_id:
                        continue
                    msg_text = self._get_message_text(msg)
                    if seen_msg_texts.get(msg_id) == msg_text:
                        continue
                    # 1. 跳过自身消息
                    if getattr(msg, "out", False):
                        continue
                    msg_sender_id = getattr(msg, "sender_id", None)
                    if self_user_id is not None and msg_sender_id is not None and int(msg_sender_id) == int(self_user_id):
                        continue
                    # 2. 匹配 bot_identifier
                    if not self._message_matches_bot(msg, bot_identifier, bot_user_id):
                        continue
                    # 3. 匹配论坛 topic_id
                    if not self._message_matches_topic(msg, topic_id, sent_msg_id):
                        continue
                    filtered.append(msg)

                # CR-CODE-01 / CR-CODE-07：
                # 1) 业务回执候选（direct / mention / owned / allow_broadcast_keywords）严格按 reply_match_mode 约束，绝不放宽普通成功匹配；
                # 2) 反挂机红线候选（P1）在 Bot/主题及归属校验后独立收集，不依赖业务回执模式或允许广播词，覆盖纯文本非 Reply 无 @ 的本方/共享验证广播，同时保留他船与 @他人 隔离。
                direct_candidates: list[tuple[Any, str]] = []
                mention_candidates: list[tuple[Any, str]] = []
                broadcast_candidates: list[tuple[Any, str]] = []
                hv_direct_candidates: list[Any] = []
                hv_broadcast_candidates: list[Any] = []

                for msg in filtered:
                    if self._is_direct_reply(msg, sent_msg_id):
                        direct_candidates.append((msg, "direct"))
                        hv_direct_candidates.append(msg)
                        continue
                    is_unknown_reply_after_send = False
                    if self._is_reply_to_other_message(msg, sent_msg_id, topic_id):
                        reply_to = getattr(msg, "reply_to", None)
                        reply_msg_id = (
                            getattr(reply_to, "reply_to_msg_id", None) if reply_to else None
                        )
                        if (
                            sent_msg_id is None
                            and pre_send_min_id is not None
                            and reply_msg_id is not None
                            and int(reply_msg_id) > int(pre_send_min_id)
                        ):
                            # sent_msg_id 缺失回退 pre_send_min_id 时，先标记为“未知目标新回复”，
                            # 仅在后续通过可靠本方归属证据校验后才允许受限回退。
                            is_unknown_reply_after_send = True
                        else:
                            continue

                    text = self._get_message_text(msg)
                    is_self_mention, mentions_other_only = self._classify_sender_mention(
                        msg,
                        text,
                        self_user_id=self_user_id,
                        self_username=active_session.self_username,
                        self_first_name=active_session.self_first_name,
                        account_name=account_name,
                        self_extra_handles=self_extra_handles,
                    )

                    if is_unknown_reply_after_send:
                        # 新鲜度不等于归属：未知目标回复绝不走 any 默认放行、allow_broadcast_keywords 或共享反挂机，
                        # 仅当存在可靠本方证据（明确本方提及或命中本方 ownership_token 且非仅提及他人）时才允许回退。
                        has_strong_self_evidence = not mentions_other_only and (
                            is_self_mention
                            or (ownership_token is not None and ownership_token in text)
                        )
                        if not has_strong_self_evidence:
                            continue
                        hv_broadcast_candidates.append(msg)
                        if effective_reply_mode == "direct_only":
                            continue
                        if is_self_mention:
                            mention_candidates.append((msg, "mention"))
                        else:
                            mention_candidates.append((msg, "owned_broadcast"))
                        continue

                    mentions_self_name = (
                        (bool(account_name) and account_name in text)
                        or (
                            bool(active_session.self_first_name)
                            and active_session.self_first_name in text
                        )
                        or (
                            bool(active_session.self_full_name)
                            and active_session.self_full_name in text
                        )
                    )

                    # P1 反挂机独立归属判定（与 wait_for_bot_message:P1 对齐）：
                    # 排除明确 @他人；本方 @/纯文本本号名、命中 ownership_token 的本方广播、或未配置 ownership_token 时的共享广播均纳入 P1 检查
                    if not mentions_other_only and (
                        is_self_mention
                        or mentions_self_name
                        or (ownership_token is not None and ownership_token in text)
                        or ownership_token is None
                    ):
                        hv_broadcast_candidates.append(msg)

                    if effective_reply_mode == "direct_only":
                        continue

                    if effective_reply_mode == "direct_or_mention":
                        if mentions_other_only:
                            continue
                        if is_self_mention:
                            mention_candidates.append((msg, "mention"))
                        elif ownership_token and ownership_token in text:
                            mention_candidates.append((msg, "owned_broadcast"))
                        elif match_token and match_token in text and not ownership_token:
                            mention_candidates.append((msg, "matched"))
                        elif (
                            allow_bcast_kws
                            and (not ownership_token or ownership_token in text)
                            and any(kw in text for kw in allow_bcast_kws)
                        ):
                            broadcast_candidates.append((msg, "broadcast"))
                        continue

                    # effective_reply_mode == "any"（严格保留旧默认语义）
                    if ownership_token and not is_self_mention and ownership_token not in text:
                        continue
                    mention_candidates.append((msg, "fallback"))

                ordered_candidates = direct_candidates + mention_candidates + broadcast_candidates

                # CR-C03 / CR-CODE-07：无论是否已超批次截止窗或处于何种业务回执模式，均先独立检本方/共享反挂机验证红线
                if human_verify_keywords:
                    for msg in hv_direct_candidates + hv_broadcast_candidates:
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
                                human_verify_account_id=getattr(account, "id", None),
                            )

                # CR-CODE-03：慢回复跨过绝对截止时间窗后严禁判定为窗内成功
                if deadline_expired:
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error="等待 Bot 回复已超过批次截止时间窗",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                for msg, cand_kind in ordered_candidates:
                    msg_id = getattr(msg, "id", None)
                    msg_date = self._extract_message_date(msg)
                    is_direct = cand_kind == "direct"
                    text = self._get_message_text(msg)
                    stored_text = text[:MAX_STORED_BOT_REPLY_LENGTH]

                    if not is_direct and match_contains and match_contains not in text:
                        continue

                    seen_msg_texts[msg_id] = text
                    eval_res = evaluate_reply_text(
                        text,
                        extract_vars=extract_vars,
                        required_vars=required_vars,
                        success_keywords=success_keywords,
                        failure_keywords=failure_keywords,
                        human_verify_keywords=human_verify_keywords,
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
                            human_verify_account_id=getattr(account, "id", None),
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

                if now_fn() >= deadline:
                    if last_extract_failed is not None:
                        last_extract_failed.execution_time_ms = (time_module.time() - start) * 1000
                        return last_extract_failed
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        sent_message_id=sent_msg_id,
                        error=f"等待 Bot 回复超时（>{timeout_seconds}s）",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                remaining = deadline - now_fn()
                await self._interruptible_sleep(
                    min(max(poll_interval_seconds, 0.05), max(remaining, 0.0)), stop_event
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # CR-C04：轮询通信异常不得上抛绕过剧本失败清理，转为规范失败结果
            logger.error(f"send_and_wait_reply polling error: {exc}")
            return InteractiveResult(
                success=False,
                status="failure",
                sent_message_id=locals().get("sent_msg_id"),
                error=f"等待 Bot 回复通信异常: {exc}",
                execution_time_ms=(time_module.time() - start) * 1000,
            )
        finally:
            if owns_session:
                await active_session.close()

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
            client = await active_session.ensure_client()
            if not client:
                return InteractiveResult(
                    success=False,
                    status="timeout",
                    error="Account not authorized",
                    execution_time_ms=(time_module.time() - start) * 1000,
                )

            cached = active_session.resolved_targets.get(group.id)
            if cached is not None:
                entity, topic_id = cached
            else:
                entity = await self._resolve_entity(client, group)
                topic_id = await self._resolve_topic_id(client, group, entity)
                if group.id is not None:
                    active_session.resolved_targets[group.id] = (entity, topic_id)

            self_user_id = await active_session.ensure_self_user_id(client)
            bot_user_id = await active_session.resolve_bot_user_id(client, bot_identifier)

            if after_message_id is not None and int(after_message_id) > 0:
                min_id = int(after_message_id)
            else:
                # 严格保持旧逻辑：after_message_id=None 时仅关注开始等待之后的新消息
                latest = await self._fetch_recent_messages(client, entity, min_id=0, limit=1)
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

            loop = asyncio.get_running_loop()
            deadline = loop.time() + max(duration_seconds, 0.05)
            seen_ids: set[int] = set()
            scan_cursor = min_id
            page_limit = 30
            max_pages_per_poll = 10

            while True:
                if stop_event is not None and stop_event.is_set():
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        error="等待观察被中止",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                for _page in range(max_pages_per_poll):
                    if stop_event is not None and stop_event.is_set():
                        return InteractiveResult(
                            success=False,
                            status="timeout",
                            error="等待观察被中止",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )

                    batch = await self._fetch_messages_after(
                        client, entity, min_id=scan_cursor, limit=page_limit
                    )
                    if not batch:
                        break

                    max_batch_id = scan_cursor
                    for msg in batch:
                        msg_id = getattr(msg, "id", None)
                        if msg_id is None:
                            continue
                        msg_id_int = int(msg_id)
                        if msg_id_int > max_batch_id:
                            max_batch_id = msg_id_int
                        if msg_id_int <= min_id or msg_id_int in seen_ids or msg_id_int in exclude_set:
                            continue
                        seen_ids.add(msg_id_int)

                        if getattr(msg, "out", False):
                            continue
                        msg_sender_id = getattr(msg, "sender_id", None)
                        if self_user_id is not None and msg_sender_id is not None and int(msg_sender_id) == int(self_user_id):
                            continue
                        if not self._message_matches_bot(msg, bot_identifier, bot_user_id):
                            continue
                        if not self._message_matches_topic(
                            msg, topic_id, None, own_sent_msg_ids=own_ids
                        ):
                            continue

                        text = self._get_message_text(msg)
                        stored_text = text[:MAX_STORED_BOT_REPLY_LENGTH]
                        msg_date = self._extract_message_date(msg)

                        # 归属分类（CR-02）：本方直接回复永不被 ignore_replies_to_others 排除
                        reply_to = getattr(msg, "reply_to", None)
                        reply_msg_id = getattr(reply_to, "reply_to_msg_id", None) if reply_to else None
                        reply_msg_int = int(reply_msg_id) if reply_msg_id is not None else None

                        if reply_msg_int is not None and reply_msg_int in own_ids:
                            ownership = "direct_own_reply"
                        elif reply_msg_int is not None and (topic_id is None or reply_msg_int != int(topic_id)):
                            ownership = "reply_to_other"
                        else:
                            if ownership_token:
                                ownership = (
                                    "owned_broadcast"
                                    if ownership_token in text
                                    else "unowned_broadcast"
                                )
                            else:
                                ownership = "shared_broadcast"

                        if ownership == "reply_to_other" and ignore_replies_to_others:
                            continue

                        # CR-CODE-02：解析反挂机归属账号（本方直回按 sent_msg_id->account_id 精确落到实际发信账号）
                        mentioned_participant_id = self._find_mentioned_account_id(
                            text, own_account_names
                        )
                        if ownership == "direct_own_reply" and reply_msg_int in own_msg_acc_map:
                            hv_target_acc_id: Optional[int] = own_msg_acc_map[reply_msg_int]
                        elif mentioned_participant_id is not None:
                            hv_target_acc_id = mentioned_participant_id
                        else:
                            hv_target_acc_id = observer_acc_id

                        # P1：反挂机红线最高优先级（本方直回、归属/共享广播、含任一己方参与账号名的广播或旧兼容模式均检出）
                        check_hv = ownership in (
                            "direct_own_reply",
                            "owned_broadcast",
                            "shared_broadcast",
                        ) or (
                            ownership == "reply_to_other" and not ignore_replies_to_others
                        ) or (
                            ownership == "unowned_broadcast"
                            and (
                                (bool(account_name) and account_name in text)
                                or mentioned_participant_id is not None
                            )
                        )
                        if check_hv and human_verify_keywords:
                            hv_eval = evaluate_reply_text(
                                text,
                                human_verify_keywords=human_verify_keywords,
                            )
                            if hv_eval["matched_status"] == "human_verify":
                                return InteractiveResult(
                                    success=False,
                                    status="human_verify",
                                    bot_reply_text=stored_text,
                                    bot_reply_msg_id=msg_id_int,
                                    bot_reply_date=msg_date,
                                    matched_keywords=hv_eval["matched_keywords"],
                                    error=f"等待观察期间命中反挂机验证关键词: {', '.join(hv_eval['matched_keywords'])}",
                                    execution_time_ms=(time_module.time() - start) * 1000,
                                    human_verify_account_id=hv_target_acc_id,
                                )

                        # P2：业务早停（严格遵循 design §3.3 P2：reply_to_other 绝不可触发早停，与普通匹配分离）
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

                        # P3：当前轮内容匹配（忽略明确属于他人的广播）
                        if ownership == "unowned_broadcast":
                            continue
                        if match_token and match_token not in text:
                            continue

                        eval_res = evaluate_reply_text(
                            text,
                            extract_vars=extract_vars,
                            required_vars=required_vars,
                            success_keywords=keywords or [],
                            failure_keywords=failure_keywords or [],
                            human_verify_keywords=human_verify_keywords or [],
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

                    if max_batch_id <= scan_cursor:
                        break
                    scan_cursor = max_batch_id
                    if len(batch) < page_limit:
                        break

                if loop.time() >= deadline:
                    if on_timeout == "fail":
                        return InteractiveResult(
                            success=False,
                            status="timeout",
                            error=f"等待 Bot 消息超时（>{duration_seconds}s）",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    return InteractiveResult(
                        success=True,
                        status="timeout",
                        error=None,
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                remaining = deadline - loop.time()
                await self._interruptible_sleep(
                    min(max(poll_interval_seconds, 0.05), remaining), stop_event
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # CR-C04：观察轮询异常转为规范失败结果，避免绕过状态收口与失败清理
            logger.error(f"wait_for_bot_message polling error: {exc}")
            return InteractiveResult(
                success=False,
                status="failure",
                error=f"观察轮询通信异常: {exc}",
                execution_time_ms=(time_module.time() - start) * 1000,
            )
        finally:
            if owns_session:
                await active_session.close()

    @staticmethod
    async def _fetch_messages_after(
        client,
        entity,
        *,
        min_id: int = 0,
        limit: int = 30,
    ) -> list[Any]:
        """按 ID 严格升序拉取 min_id 之后的消息（R01-B），旧 Mock 不支持 reverse 时自动降级。"""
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
            if getattr(m, "id", None) is not None and int(getattr(m, "id")) > int(min_id or 0)
        ]
        filtered.sort(key=lambda m: int(getattr(m, "id")))
        return filtered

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
                    client = await session.ensure_client()
                else:
                    client = await telethon_manager.get_client(account.session_data)

                if not client:
                    return SendResult(
                        success=False,
                        error="Account not authorized",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                cached = session.resolved_targets.get(group.id) if session is not None else None
                if cached is not None:
                    entity, topic_id = cached
                else:
                    entity = await self._resolve_entity(client, group)
                    topic_id = await self._resolve_topic_id(client, group, entity)
                    if session is not None and group.id is not None:
                        session.resolved_targets[group.id] = (entity, topic_id)

                # CR-C01：完成所有连接与实体/主题解析后、真正发信前最后一次硬校验（含重试）
                abort_err = await _check_pre_send_abort()
                if abort_err:
                    return SendResult(
                        success=False,
                        error=abort_err,
                        execution_time_ms=(time_module.time() - start) * 1000,
                        aborted=True,
                    )

                sent_message_id = None
                if topic_id:
                    # 论坛主题使用 top_msg_id 约束目标线程；若主题不存在则直接失败，不降级到主群。
                    updates = await client(
                        functions.messages.SendMessageRequest(
                            peer=entity,
                            message=content,
                            reply_to=types.InputReplyToMessage(
                                reply_to_msg_id=topic_id,
                                top_msg_id=topic_id,
                            ),
                        )
                    )
                    sent_message_id = self._extract_sent_message_id(updates)
                else:
                    msg = await client.send_message(entity, content)
                    sent_message_id = getattr(msg, "id", None)

                if owns_client:
                    await client.disconnect()

                logger.info(
                    f"Telethon: sent to {group.chat_id or group.username}, msg_id={sent_message_id}"
                )
                return SendResult(
                    success=True,
                    message_id=sent_message_id,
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
                return False, "账号未登录或缺少会话信息"
            client = await telethon_manager.get_client(account.session_data)
            if not client:
                return False, "账号未登录或登录态已失效"
            try:
                entity = await self._resolve_entity(client, group)
                topic_id = await self._resolve_topic_id(client, group, entity)
                if topic_id:
                    return True, f"目标主题可解析，topic_id={topic_id}，可继续测试发送"
                return True, "目标群可解析，可进一步使用测试发送确认发言权限"
            except Exception as exc:
                logger.error(f"Validate group target failed: group={group.id}, error={exc}")
                return False, str(exc)
            finally:
                try:
                    await client.disconnect()
                except Exception:
                    pass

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
