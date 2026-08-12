import asyncio
import time as time_module
from dataclasses import dataclass
import re
from typing import Optional, Union
from urllib.parse import urlparse

from loguru import logger
from telethon import functions, types
from telethon.errors import (
    ChatWriteForbiddenError,
    FloodWaitError,
    PeerFloodError,
    UserBannedInChannelError,
)

from app.models.account import Account, AccountType
from app.models.group import Group
from app.services.telethon_client import telethon_manager


@dataclass
class SendResult:
    success: bool
    message_id: Optional[int] = None
    error: Optional[str] = None
    flood_wait_seconds: float = 0.0
    execution_time_ms: float = 0.0


class MessageEngine:
    _TOPIC_LINK_PATTERN = re.compile(
        r"^https?://t\.me/(?:(?P<internal>c)/(?P<internal_chat>\d+)/(?P<internal_msg>\d+)|(?P<username>[A-Za-z0-9_]+)/(?P<public_msg>\d+))/?(?:\?.*)?$"
    )

    async def send(
        self,
        account: Account,
        group: Group,
        content: str,
        max_retries: int = 3,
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
            account, group, content, max_retries, start
        )

    async def _send_via_telethon(
        self,
        account: Account,
        group: Group,
        content: str,
        max_retries: int,
        start: float,
    ) -> SendResult:
        last_error = None

        for attempt in range(max_retries + 1):
            client = None
            try:
                client = await telethon_manager.get_client(account.session_data)
                if not client:
                    return SendResult(
                        success=False,
                        error="Account not authorized",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                entity = await self._resolve_entity(client, group)
                topic_id = await self._resolve_topic_id(client, group, entity)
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
                last_error = str(e)
                if attempt < max_retries:
                    await asyncio.sleep(e.seconds + 1)
                return SendResult(
                    success=False,
                    error=f"FloodWait: {e.seconds}s",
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
                if attempt < max_retries:
                    await asyncio.sleep(2 ** attempt)

            finally:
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
