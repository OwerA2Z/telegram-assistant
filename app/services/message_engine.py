import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import re
import time as time_module
from typing import Any, Optional, Union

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
from app.services.telethon_client import telethon_manager

settings = get_settings()


@dataclass
class SendResult:
    success: bool
    message_id: Optional[int] = None
    error: Optional[str] = None
    flood_wait_seconds: float = 0.0
    execution_time_ms: float = 0.0


@dataclass
class TelethonSendSession:
    """单批次消息复用的 Telethon 连接与目标实体缓存。"""

    account: Account
    client: Any = None
    resolved_targets: dict[int, tuple[Any, Optional[int]]] = field(default_factory=dict)

    async def ensure_client(self):
        if self.client is not None:
            if not hasattr(self.client, "is_connected") or self.client.is_connected():
                return self.client
            await self.close()
        self.client = await telethon_manager.get_client(self.account.session_data)
        return self.client

    async def reset(self) -> None:
        await self.close()
        self.resolved_targets.clear()

    async def close(self) -> None:
        if self.client is not None:
            try:
                if not hasattr(self.client, "is_connected") or self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            finally:
                self.client = None


class MessageEngine:
    _TOPIC_LINK_PATTERN = re.compile(
        r"^https?://t\.me/(?:(?P<internal>c)/(?P<internal_chat>\d+)/(?P<internal_msg>\d+)|(?P<username>[A-Za-z0-9_]+)/(?P<public_msg>\d+))/?(?:\?.*)?$"
    )

    @asynccontextmanager
    async def batch_session(self, account: Account):
        """在多条消息发送期间复用同一个 Telethon 客户端连接，退出时统一断开。"""
        session = TelethonSendSession(account=account)
        try:
            yield session
        finally:
            await session.close()

    async def send(
        self,
        account: Account,
        group: Group,
        content: str,
        max_retries: int = 3,
        session: Optional[TelethonSendSession] = None,
    ) -> SendResult:
        start = time_module.time()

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
            account, group, content, max_retries, start, session=session
        )

    async def _send_via_telethon(
        self,
        account: Account,
        group: Group,
        content: str,
        max_retries: int,
        start: float,
        session: Optional[TelethonSendSession] = None,
    ) -> SendResult:
        last_error = None
        owns_client = session is None

        for attempt in range(max_retries + 1):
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
                    for update in getattr(updates, "updates", []):
                        if isinstance(
                            update,
                            (types.UpdateNewMessage, types.UpdateNewChannelMessage),
                        ):
                            sent_message_id = update.message.id
                            break
                else:
                    msg = await client.send_message(entity, content)
                    sent_message_id = msg.id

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
                # 仅在等待秒数处于可容忍上限内且仍有重试次数时休眠并继续重试，否则快速失败避免长时间占协程。
                if (
                    attempt < max_retries
                    and e.seconds <= settings.FLOOD_WAIT_MAX_SLEEP_SECONDS
                ):
                    await asyncio.sleep(e.seconds + 1)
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
                    # 发生连接或实体异常时重置复用会话，确保下一次重试重新建连与解析。
                    await session.reset()
                if attempt < max_retries:
                    await asyncio.sleep(2 ** attempt)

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
            # 话题创建消息可能已被删除，但话题本身可能还在。
            # 尝试直接用 message_id 作为 top_msg_id 发送，Telegram 会返回错误如果话题不存在。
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
