from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from loguru import logger
from telethon.errors import FloodWaitError
from telethon.tl import types as tl_types
from telethon.utils import get_peer_id

from app.services.message_engine import MessageEngine, message_engine
from app.services.session_store import decrypt_session
from app.services.system_setting_service import (
    TelegramApiCredentialError,
    TelegramApiDecryptError,
)
from app.services.telethon_client import telethon_manager


class TranscriptCaptureClientError(Exception):
    """只读群实录拉取客户端业务异常（面向用户可读提示）。"""


@dataclass
class GroupTargetSnapshot:
    """脱离 SQLAlchemy Session 的目标群只读快照，杜绝跨网络 I/O 持有 ORM 对象。"""

    id: int
    name: str
    chat_id: Optional[int]
    username: Optional[str]
    invite_link: Optional[str]


@dataclass
class RawCapturedMessage:
    telegram_message_id: int
    chat_id: Optional[int]
    topic_id: Optional[int]
    reply_to_msg_id: Optional[int]
    reply_to_top_id: Optional[int]
    sender_id: Optional[int]
    sender_username: Optional[str]
    sender_name: Optional[str]
    is_bot_message: bool
    text_content: str
    media_type: Optional[str]
    message_date: datetime
    edit_date: Optional[datetime]


@dataclass
class TranscriptFetchBatch:
    messages: list[RawCapturedMessage] = field(default_factory=list)
    # 活跃窗口轻量回扫快照（仅用于刷新已归档消息的编辑正文，绝不新增窗口外无关旧消息）
    refresh_messages: list[RawCapturedMessage] = field(default_factory=list)
    chat_id: Optional[int] = None
    topic_id: Optional[int] = None
    fetched_raw_count: int = 0
    max_seen_message_id: Optional[int] = None
    min_seen_message_id: Optional[int] = None
    reached_history_start: bool = False
    partial: bool = False
    truncated: bool = False
    flood_wait_seconds: Optional[int] = None


@dataclass
class _ReadOnlyBotCache:
    resolved_bot_peers: dict[str, Any] = field(default_factory=dict)
    _resolved_bot_peer_ts: dict[str, float] = field(default_factory=dict)
    resolved_bots: dict[str, int] = field(default_factory=dict)


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if not isinstance(dt, datetime):
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _extract_media_type(msg: Any) -> Optional[str]:
    media = getattr(msg, "media", None)
    if media is None:
        return None
    if isinstance(media, tl_types.MessageMediaPhoto):
        return "photo"
    if isinstance(media, tl_types.MessageMediaDocument):
        doc = getattr(media, "document", None)
        mime = str(getattr(doc, "mime_type", "") or "").lower()
        attrs = getattr(doc, "attributes", None) or []
        for attr in attrs:
            if isinstance(attr, tl_types.DocumentAttributeSticker):
                return "sticker"
            if isinstance(attr, tl_types.DocumentAttributeAudio):
                return "voice" if getattr(attr, "voice", False) else "audio"
            if isinstance(attr, tl_types.DocumentAttributeVideo):
                return "video"
            if isinstance(attr, tl_types.DocumentAttributeAnimated):
                return "gif"
        if mime.startswith("image/"):
            return "image"
        if mime.startswith("video/"):
            return "video"
        if mime.startswith("audio/"):
            return "audio"
        return "document"
    if isinstance(media, tl_types.MessageMediaWebPage):
        return "webpage"
    if isinstance(media, tl_types.MessageMediaPoll):
        return "poll"
    if isinstance(media, tl_types.MessageMediaGeo):
        return "location"
    if isinstance(media, tl_types.MessageMediaContact):
        return "contact"
    cls_name = type(media).__name__.lower()
    if "photo" in cls_name:
        return "photo"
    if "video" in cls_name:
        return "video"
    if "sticker" in cls_name:
        return "sticker"
    if "document" in cls_name:
        return "document"
    return "media"


def _extract_sender_display(
    sender: Any, fallback_sender_id: Optional[int]
) -> tuple[Optional[int], Optional[str], Optional[str]]:
    if sender is None:
        return fallback_sender_id, None, None
    sid_raw = getattr(sender, "id", None)
    sid = int(sid_raw) if isinstance(sid_raw, int) else fallback_sender_id
    uname_raw = getattr(sender, "username", None)
    username = (
        str(uname_raw).strip().lstrip("@")
        if isinstance(uname_raw, str) and uname_raw.strip()
        else None
    )
    if not username:
        active_usernames = MessageEngine._extract_active_usernames(sender)
        if active_usernames:
            username = active_usernames[0]

    first_name = str(getattr(sender, "first_name", "") or "").strip()
    last_name = str(getattr(sender, "last_name", "") or "").strip()
    title = str(getattr(sender, "title", "") or "").strip()
    full_name = " ".join(part for part in (first_name, last_name) if part).strip()
    display_name = full_name or title or (f"@{username}" if username else None)
    if display_name:
        display_name = display_name[:200]
    if username:
        username = username[:120]
    return sid, username, display_name


def _matches_topic(msg: Any, target_topic_id: Optional[int]) -> bool:
    if not target_topic_id:
        return True
    if MessageEngine._message_matches_topic(msg, target_topic_id):
        return True
    # Telegram 论坛 General 主题（topic_id == 1）内的普通回复消息通常 reply_to.forum_topic=False 且 reply_to_top_id=None
    if int(target_topic_id) == 1:
        reply_to = getattr(msg, "reply_to", None)
        if reply_to is not None:
            is_forum_topic = bool(getattr(reply_to, "forum_topic", False))
            top_id = getattr(reply_to, "reply_to_top_id", None)
            if not is_forum_topic and top_id is None:
                return True
    return False


def _extract_topic_and_reply(
    msg: Any, target_topic_id: Optional[int]
) -> tuple[Optional[int], Optional[int], Optional[int]]:
    """
    区分 Telegram 论坛主题根 ID 与普通消息回复 ID：
    返回 (topic_id, reply_to_top_id, reply_to_msg_id)。
    """
    reply_to = getattr(msg, "reply_to", None)
    if reply_to is None:
        return (int(target_topic_id) if target_topic_id else None), None, None

    is_forum_topic = bool(getattr(reply_to, "forum_topic", False))
    raw_top_id = getattr(reply_to, "reply_to_top_id", None)
    raw_reply_id = getattr(reply_to, "reply_to_msg_id", None)

    top_id_int = int(raw_top_id) if raw_top_id is not None else None
    reply_id_int = int(raw_reply_id) if raw_reply_id is not None else None

    if is_forum_topic:
        if top_id_int is not None:
            actual_reply = (
                reply_id_int
                if (reply_id_int is not None and reply_id_int != top_id_int)
                else None
            )
            return top_id_int, top_id_int, actual_reply
        inferred_topic = (
            reply_id_int
            if reply_id_int is not None
            else (int(target_topic_id) if target_topic_id else None)
        )
        return inferred_topic, inferred_topic, None

    effective_topic = (
        top_id_int
        if top_id_int is not None
        else (int(target_topic_id) if target_topic_id else None)
    )
    if (
        target_topic_id is not None
        and reply_id_int is not None
        and top_id_int is None
        and int(reply_id_int) == int(target_topic_id)
        and int(target_topic_id) != 1
    ):
        return effective_topic, int(target_topic_id), None
    return effective_topic, top_id_int, reply_id_int


class TranscriptCaptureClient:
    """
    严格只读群实录拉取客户端：
    - 复用 TelethonManager 凭据解析与内存态 StringSession 短连接范式；
    - 仅在采集实例上设置 flood_sleep_threshold=0（CR-04），杜绝 Telethon 静默 sleep 吞掉限流；
    - 客户端创建即建立外层 finally 有界断连责任（CR-05），杜绝鉴权失败/超时/取消导致连接泄漏；
    - 仅暴露只读拉取方法，绝不调用也不暴露 send_message / send_file / edit_message / delete_messages；
    - 不获取 account_send_lock / AccountLockService，不消耗 RateLimiter。
    """

    DEFAULT_PAGE_SIZE = 100
    DEFAULT_INCREMENTAL_MAX_MESSAGES = 500
    DEFAULT_BACKFILL_MAX_MESSAGES = 2000
    DEFAULT_RECENT_REFRESH_LIMIT = 20
    DEFAULT_PAGE_DELAY_SECONDS = 0.3

    def __init__(self, *, page_delay_seconds: float = DEFAULT_PAGE_DELAY_SECONDS):
        self._page_delay_seconds = page_delay_seconds

    async def _build_readonly_client(self, encrypted_session: str) -> Any:
        api_id, api_hash = await telethon_manager._resolve_api_credentials()
        try:
            session_str = decrypt_session(encrypted_session)
        except TelegramApiDecryptError:
            raise
        except Exception as exc:
            raise TranscriptCaptureClientError(f"账号会话解密失败，请重新登录：{exc}") from exc

        if not session_str:
            raise TranscriptCaptureClientError("该账号缺少有效会话凭据，请先重新登录")

        client = telethon_manager._create_client(
            session_str, api_id=api_id, api_hash=api_hash
        )
        # CR-04：仅在只读采集实例关闭 Telethon 默认 60s 内自动 sleep，确保 FloodWaitError 立即抛出并落盘冷却
        client.flood_sleep_threshold = 0
        return client

    @staticmethod
    async def _connect_and_authorize(client: Any) -> None:
        await client.connect()
        if not await client.is_user_authorized():
            raise TranscriptCaptureClientError("该账号会话已失效或未登录，请先重新登录")

    @staticmethod
    async def _safe_disconnect(client: Any) -> None:
        if client is None:
            return
        try:
            await asyncio.wait_for(client.disconnect(), timeout=5.0)
        except Exception as exc:
            logger.warning(f"Failed to disconnect readonly capture client: {exc}")

    @staticmethod
    async def _resolve_group_and_topic(
        client: Any, group_snapshot: GroupTargetSnapshot
    ) -> tuple[Any, Optional[int], Optional[int]]:
        entity = await message_engine._resolve_entity(client, group_snapshot)  # type: ignore[arg-type]
        topic_id = await message_engine._resolve_topic_id(client, group_snapshot, entity)  # type: ignore[arg-type]
        resolved_chat_id = group_snapshot.chat_id
        if resolved_chat_id is None:
            try:
                resolved_chat_id = int(get_peer_id(entity))
            except Exception:
                raw_eid = getattr(entity, "id", None)
                resolved_chat_id = int(raw_eid) if isinstance(raw_eid, int) else None
        return entity, resolved_chat_id, topic_id

    @staticmethod
    async def _convert_message(
        msg: Any,
        *,
        chat_id: Optional[int],
        target_topic_id: Optional[int],
        bot_filter: Any,
        fetched_senders: dict[Any, Any],
    ) -> Optional[RawCapturedMessage]:
        msg_id = getattr(msg, "id", None)
        if not isinstance(msg_id, int) or msg_id <= 0:
            return None
        if not _matches_topic(msg, target_topic_id):
            return None

        text_content = str(getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "")
        media_type = _extract_media_type(msg)
        if not text_content.strip() and media_type is None:
            return None

        msg_date = MessageEngine._extract_message_date(msg) or datetime.now(timezone.utc)
        edit_date = _as_utc(getattr(msg, "edit_date", None))

        if not bot_filter.unrestricted:
            is_bot_match, sender_peer, sender = await message_engine._message_matches_bot_filter(
                msg, bot_filter, fetched_senders
            )
            is_bot_message = bool(is_bot_match)
        else:
            sender_peer = MessageEngine._extract_message_sender_peer(msg)
            sender = getattr(msg, "sender", None)
            is_bot_message = False

        if sender is None or getattr(sender, "min", False) is True:
            dedup_key = (
                ("peer", sender_peer)
                if sender_peer is not None
                else ("msg", msg_id)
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

        if bot_filter.unrestricted:
            is_bot_message = bool(
                sender is not None and getattr(sender, "bot", False) is True
            )

        raw_sender_id = getattr(msg, "sender_id", None)
        fallback_sid = (
            int(raw_sender_id)
            if isinstance(raw_sender_id, int)
            else (int(sender_peer[1]) if sender_peer is not None else None)
        )
        sender_id, sender_username, sender_name = _extract_sender_display(
            sender, fallback_sid
        )
        if not sender_username:
            raw_mu = getattr(msg, "sender_username", None)
            if isinstance(raw_mu, str) and raw_mu.strip():
                sender_username = raw_mu.strip().lstrip("@")[:120]
        if not sender_name and sender_username:
            sender_name = f"@{sender_username}"

        msg_topic_id, reply_to_top_id, reply_to_msg_id = _extract_topic_and_reply(
            msg, target_topic_id
        )

        return RawCapturedMessage(
            telegram_message_id=msg_id,
            chat_id=chat_id,
            topic_id=msg_topic_id,
            reply_to_msg_id=reply_to_msg_id,
            reply_to_top_id=reply_to_top_id,
            sender_id=sender_id,
            sender_username=sender_username,
            sender_name=sender_name,
            is_bot_message=is_bot_message,
            text_content=text_content,
            media_type=media_type,
            message_date=msg_date,
            edit_date=edit_date,
        )

    async def fetch_latest_message_id(
        self,
        encrypted_session: str,
        group_snapshot: GroupTargetSnapshot,
        *,
        timeout_seconds: float = 25.0,
    ) -> tuple[Optional[int], Optional[int], Optional[int]]:
        """
        首次启用静默锚定：仅查询群内最新 1 条消息的 ID，不落库任何历史消息。
        返回 (latest_message_id, resolved_chat_id, topic_id)。
        """
        # CR-05：先建客户端再进入 try/finally，保证任何连接/鉴权/超时/取消都必走有界断连
        client = await self._build_readonly_client(encrypted_session)

        async def _run() -> tuple[Optional[int], Optional[int], Optional[int]]:
            await self._connect_and_authorize(client)
            entity, resolved_chat_id, topic_id = await self._resolve_group_and_topic(
                client, group_snapshot
            )
            latest_msgs = await client.get_messages(entity, limit=1)
            latest_id: Optional[int] = None
            if latest_msgs:
                first_msg = (
                    latest_msgs[0]
                    if isinstance(latest_msgs, (list, tuple))
                    else latest_msgs
                )
                raw_id = getattr(first_msg, "id", None)
                if isinstance(raw_id, int) and raw_id > 0:
                    latest_id = raw_id
            return latest_id, resolved_chat_id, topic_id

        try:
            return await asyncio.wait_for(_run(), timeout=timeout_seconds)
        except (
            TranscriptCaptureClientError,
            TelegramApiDecryptError,
            TelegramApiCredentialError,
            FloodWaitError,
        ):
            raise
        except asyncio.TimeoutError as exc:
            raise TranscriptCaptureClientError("连接或锚定 Telegram 群消息超时，请稍后重试") from exc
        except Exception as exc:
            raise TranscriptCaptureClientError(f"锚定群最新消息失败：{exc}") from exc
        finally:
            await self._safe_disconnect(client)

    async def fetch_messages_incremental(
        self,
        encrypted_session: str,
        group_snapshot: GroupTargetSnapshot,
        *,
        min_id: int,
        bot_identifier: Optional[str] = None,
        max_messages: int = DEFAULT_INCREMENTAL_MAX_MESSAGES,
        page_size: int = DEFAULT_PAGE_SIZE,
        include_recent_refresh: bool = False,
        recent_refresh_limit: int = DEFAULT_RECENT_REFRESH_LIMIT,
        timeout_seconds: float = 45.0,
    ) -> TranscriptFetchBatch:
        """
        基于 min_id 升序分页拉取增量消息；遇 FloodWaitError 立即中止并返回已拉取部分。
        """
        client = await self._build_readonly_client(encrypted_session)
        batch = TranscriptFetchBatch()

        async def _run() -> TranscriptFetchBatch:
            await self._connect_and_authorize(client)
            entity, resolved_chat_id, topic_id = await self._resolve_group_and_topic(
                client, group_snapshot
            )
            batch.chat_id = resolved_chat_id
            batch.topic_id = topic_id

            bot_cache = _ReadOnlyBotCache()
            bot_filter = await message_engine._resolve_bot_filter(
                client, bot_cache, bot_identifier  # type: ignore[arg-type]
            )
            fetched_senders: dict[Any, Any] = {}
            by_id: dict[int, RawCapturedMessage] = {}

            current_min_id = int(min_id)
            fetched_total = 0
            page_index = 0

            while fetched_total < max_messages:
                remaining = max_messages - fetched_total
                req_limit = min(page_size, remaining)
                if page_index > 0 and self._page_delay_seconds > 0:
                    await asyncio.sleep(self._page_delay_seconds)
                try:
                    raw_page = await client.get_messages(
                        entity,
                        limit=req_limit,
                        min_id=current_min_id,
                        reverse=True,
                    )
                except FloodWaitError as exc:
                    batch.partial = True
                    batch.flood_wait_seconds = int(getattr(exc, "seconds", 30) or 30)
                    break

                page_list = list(raw_page or [])
                if not page_list:
                    break

                page_max_id = current_min_id
                for msg in page_list:
                    mid = getattr(msg, "id", None)
                    if isinstance(mid, int) and mid > 0:
                        if mid > page_max_id:
                            page_max_id = mid
                        if batch.max_seen_message_id is None or mid > batch.max_seen_message_id:
                            batch.max_seen_message_id = mid
                        if batch.min_seen_message_id is None or mid < batch.min_seen_message_id:
                            batch.min_seen_message_id = mid
                    converted = await self._convert_message(
                        msg,
                        chat_id=resolved_chat_id,
                        target_topic_id=topic_id,
                        bot_filter=bot_filter,
                        fetched_senders=fetched_senders,
                    )
                    if converted is not None:
                        by_id[converted.telegram_message_id] = converted

                fetched_total += len(page_list)
                batch.fetched_raw_count = fetched_total
                page_index += 1

                if len(page_list) < req_limit or page_max_id <= current_min_id:
                    break
                current_min_id = page_max_id
                if fetched_total >= max_messages:
                    batch.truncated = True
                    break

            # RISK-04：活跃窗口内轻量回扫最近 20 条，分离放入 refresh_messages（服务层仅更新已归档 ID，绝不拉入窗口前无关旧消息）
            refresh_by_id: dict[int, RawCapturedMessage] = {}
            if include_recent_refresh and not batch.partial and recent_refresh_limit > 0:
                try:
                    if page_index > 0 and self._page_delay_seconds > 0:
                        await asyncio.sleep(self._page_delay_seconds)
                    recent_msgs = await client.get_messages(
                        entity, limit=recent_refresh_limit
                    )
                    for msg in list(recent_msgs or []):
                        converted = await self._convert_message(
                            msg,
                            chat_id=resolved_chat_id,
                            target_topic_id=topic_id,
                            bot_filter=bot_filter,
                            fetched_senders=fetched_senders,
                        )
                        if converted is None:
                            continue
                        if converted.telegram_message_id in by_id:
                            by_id[converted.telegram_message_id] = converted
                        else:
                            refresh_by_id[converted.telegram_message_id] = converted
                except FloodWaitError as exc:
                    batch.partial = True
                    batch.flood_wait_seconds = int(getattr(exc, "seconds", 30) or 30)

            batch.messages = sorted(by_id.values(), key=lambda m: m.telegram_message_id)
            batch.refresh_messages = sorted(
                refresh_by_id.values(), key=lambda m: m.telegram_message_id
            )
            return batch

        try:
            return await asyncio.wait_for(_run(), timeout=timeout_seconds)
        except (
            TranscriptCaptureClientError,
            TelegramApiDecryptError,
            TelegramApiCredentialError,
            FloodWaitError,
        ):
            raise
        except asyncio.TimeoutError as exc:
            raise TranscriptCaptureClientError("拉取 Telegram 增量消息超时，请稍后重试") from exc
        except Exception as exc:
            raise TranscriptCaptureClientError(f"拉取增量消息失败：{exc}") from exc
        finally:
            await self._safe_disconnect(client)

    async def fetch_messages_backfill(
        self,
        encrypted_session: str,
        group_snapshot: GroupTargetSnapshot,
        *,
        mode: str = "hours",
        hours: Optional[int] = 24,
        limit: Optional[int] = 200,
        bot_identifier: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_messages: int = DEFAULT_BACKFILL_MAX_MESSAGES,
        timeout_seconds: float = 100.0,
    ) -> TranscriptFetchBatch:
        """
        有界手动历史回溯：
        - mode='hours'：按最近 hours 小时（硬上限 max_messages=2000 条）向过去翻页；
        - mode='count'：按最近 limit 条（10~2000）向过去翻页；
        遇 FloodWaitError 立即中止，返回已拉取批次与冷却秒数供服务层部分落盘。
        """
        client = await self._build_readonly_client(encrypted_session)
        batch = TranscriptFetchBatch()

        effective_cap = (
            min(int(limit or 200), max_messages) if mode == "count" else max_messages
        )
        cutoff_dt: Optional[datetime] = (
            datetime.now(timezone.utc) - timedelta(hours=int(hours or 24))
            if mode == "hours"
            else None
        )

        async def _run() -> TranscriptFetchBatch:
            await self._connect_and_authorize(client)
            entity, resolved_chat_id, topic_id = await self._resolve_group_and_topic(
                client, group_snapshot
            )
            batch.chat_id = resolved_chat_id
            batch.topic_id = topic_id

            bot_cache = _ReadOnlyBotCache()
            bot_filter = await message_engine._resolve_bot_filter(
                client, bot_cache, bot_identifier  # type: ignore[arg-type]
            )
            fetched_senders: dict[Any, Any] = {}
            by_id: dict[int, RawCapturedMessage] = {}

            offset_id = 0
            fetched_total = 0
            page_index = 0
            reached_cutoff = False

            while fetched_total < effective_cap:
                remaining = effective_cap - fetched_total
                req_limit = min(page_size, remaining)
                if page_index > 0 and self._page_delay_seconds > 0:
                    await asyncio.sleep(self._page_delay_seconds)

                try:
                    kwargs: dict[str, Any] = {"limit": req_limit}
                    if offset_id > 0:
                        kwargs["offset_id"] = offset_id
                    raw_page = await client.get_messages(entity, **kwargs)
                except FloodWaitError as exc:
                    batch.partial = True
                    batch.flood_wait_seconds = int(getattr(exc, "seconds", 30) or 30)
                    break

                page_list = list(raw_page or [])
                if not page_list:
                    batch.reached_history_start = True
                    break

                page_min_id: Optional[int] = None
                for msg in page_list:
                    mid = getattr(msg, "id", None)
                    if isinstance(mid, int) and mid > 0:
                        if page_min_id is None or mid < page_min_id:
                            page_min_id = mid

                    msg_date = MessageEngine._extract_message_date(msg)
                    # CR-01：先判断时间截止线，越过截止时间的消息绝不计入 min_seen/max_seen
                    if cutoff_dt is not None and msg_date is not None and msg_date < cutoff_dt:
                        reached_cutoff = True
                        continue

                    if isinstance(mid, int) and mid > 0:
                        if batch.max_seen_message_id is None or mid > batch.max_seen_message_id:
                            batch.max_seen_message_id = mid
                        if batch.min_seen_message_id is None or mid < batch.min_seen_message_id:
                            batch.min_seen_message_id = mid

                    converted = await self._convert_message(
                        msg,
                        chat_id=resolved_chat_id,
                        target_topic_id=topic_id,
                        bot_filter=bot_filter,
                        fetched_senders=fetched_senders,
                    )
                    if converted is not None:
                        by_id[converted.telegram_message_id] = converted

                fetched_total += len(page_list)
                batch.fetched_raw_count = fetched_total
                page_index += 1

                if reached_cutoff:
                    break
                if len(page_list) < req_limit:
                    batch.reached_history_start = True
                    break
                if page_min_id is None or (offset_id > 0 and page_min_id >= offset_id):
                    break
                offset_id = page_min_id

                if fetched_total >= effective_cap:
                    if mode == "hours":
                        batch.truncated = True
                    break

            batch.messages = sorted(by_id.values(), key=lambda m: m.telegram_message_id)
            return batch

        try:
            return await asyncio.wait_for(_run(), timeout=timeout_seconds)
        except (
            TranscriptCaptureClientError,
            TelegramApiDecryptError,
            TelegramApiCredentialError,
            FloodWaitError,
        ):
            raise
        except asyncio.TimeoutError as exc:
            raise TranscriptCaptureClientError("历史消息回溯超时，请缩小时间范围或条数后重试") from exc
        except Exception as exc:
            raise TranscriptCaptureClientError(f"历史消息回溯失败：{exc}") from exc
        finally:
            await self._safe_disconnect(client)


transcript_capture_client = TranscriptCaptureClient()
