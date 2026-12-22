import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import re
import time as time_module
from typing import Any, Awaitable, Callable, Optional, Union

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
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import TemplateRenderError, render_template

settings = get_settings()

MAX_STORED_BOT_REPLY_LENGTH = 2000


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
    status: str  # success | failure | timeout | extract_failed | human_verify | send_failed | no_match
    sent_message_id: Optional[int] = None
    bot_reply_text: Optional[str] = None
    bot_reply_msg_id: Optional[int] = None
    extracted_vars: dict[str, str] = field(default_factory=dict)
    matched_keywords: list[str] = field(default_factory=list)
    error: Optional[str] = None
    flood_wait_seconds: float = 0.0
    execution_time_ms: float = 0.0


@dataclass
class TelethonSendSession:
    """单批次消息或交互式步骤复用的 Telethon 连接与目标实体缓存。"""

    account: Account
    client: Any = None
    resolved_targets: dict[int, tuple[Any, Optional[int]]] = field(default_factory=dict)
    resolved_bots: dict[str, int] = field(default_factory=dict)
    self_user_id: Optional[int] = None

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

    @staticmethod
    def _extract_sent_message_id(updates: Any) -> Optional[int]:
        """从 Telethon SendMessageRequest 返回值中提取消息 ID（含 UpdateShortSentMessage 兜底）。"""
        if updates is None:
            return None
        if isinstance(updates, types.UpdateShortSentMessage):
            return updates.id
        for update_item in getattr(updates, "updates", []) or []:
            if isinstance(
                update_item,
                (types.UpdateNewMessage, types.UpdateNewChannelMessage),
            ):
                return update_item.message.id
            if isinstance(update_item, types.UpdateMessageID):
                return update_item.id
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
    ) -> bool:
        if not topic_id:
            return True
        reply_to = getattr(msg, "reply_to", None)
        if not reply_to:
            return False
        top_id = getattr(reply_to, "reply_to_top_id", None)
        reply_msg_id = getattr(reply_to, "reply_to_msg_id", None)
        if top_id is not None:
            return int(top_id) == int(topic_id)
        if reply_msg_id is not None and int(reply_msg_id) == int(topic_id):
            return True
        if sent_message_id is not None and reply_msg_id is not None and int(reply_msg_id) == int(sent_message_id):
            return True
        return False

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
        若其 reply_to_msg_id 明确指向其他普通消息（既非 sent_message_id 也非论坛 topic_id），
        说明 Bot 正在回复群内他人，必须排除！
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
    def _get_message_text(msg: Any) -> str:
        text = getattr(msg, "raw_text", None)
        if text is None:
            text = getattr(msg, "message", None)
        if text is None:
            text = getattr(msg, "text", None)
        return str(text or "")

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

            loop = asyncio.get_running_loop()
            deadline = loop.time() + max(timeout_seconds, 0.1)
            seen_ids: set[int] = set()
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

                messages = await self._fetch_recent_messages(client, entity, min_id=min_id, limit=25)
                filtered: list[Any] = []
                for msg in messages:
                    msg_id = getattr(msg, "id", None)
                    if msg_id is None:
                        continue
                    if msg_id <= min_id:
                        continue
                    if msg_id in seen_ids:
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

                # 直接回复优先，其次非直接回复（且排除明确回复群内他人的消息）
                direct_replies = [m for m in filtered if self._is_direct_reply(m, sent_msg_id)]
                fallback_replies = [
                    m
                    for m in filtered
                    if not self._is_direct_reply(m, sent_msg_id)
                    and not self._is_reply_to_other_message(m, sent_msg_id, topic_id)
                ]
                ordered_candidates = direct_replies + fallback_replies

                for msg in ordered_candidates:
                    msg_id = getattr(msg, "id", None)
                    is_direct = self._is_direct_reply(msg, sent_msg_id)
                    text = self._get_message_text(msg)
                    stored_text = text[:MAX_STORED_BOT_REPLY_LENGTH]

                    # CR-C03：先判反挂机验证关键词，严禁被 match_contains 提前滤掉
                    if human_verify_keywords:
                        hv_eval = evaluate_reply_text(
                            text,
                            human_verify_keywords=human_verify_keywords,
                        )
                        if hv_eval["matched_status"] == "human_verify":
                            seen_ids.add(msg_id)
                            return InteractiveResult(
                                success=False,
                                status="human_verify",
                                sent_message_id=sent_msg_id,
                                bot_reply_text=stored_text,
                                bot_reply_msg_id=msg_id,
                                matched_keywords=hv_eval["matched_keywords"],
                                error=f"命中反挂机验证关键词: {', '.join(hv_eval['matched_keywords'])}",
                                execution_time_ms=(time_module.time() - start) * 1000,
                            )

                    if not is_direct and match_contains and match_contains not in text:
                        continue

                    seen_ids.add(msg_id)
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
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"命中反挂机验证关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    if matched_status == "failure":
                        return InteractiveResult(
                            success=False,
                            status="failure",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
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
                            extracted_vars=eval_res["extracted_vars"],
                            matched_keywords=eval_res["matched_keywords"],
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    if matched_status == "extract_failed":
                        res_obj = InteractiveResult(
                            success=False,
                            status="extract_failed",
                            sent_message_id=sent_msg_id,
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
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
                            error="; ".join(eval_res["errors"]),
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )

                if loop.time() >= deadline:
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

                remaining = deadline - loop.time()
                await self._interruptible_sleep(
                    min(max(poll_interval_seconds, 0.05), remaining), stop_event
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
    ) -> InteractiveResult:
        """
        不发送消息，仅按低频轮询监听目标群/主题的新 Bot 消息：
        - 优先检测 human_verify_keywords -> 返回 human_verify（CR-01）；
        - 命中 keywords -> 提前返回 success；
        - 超时未命中 -> 返回 timeout。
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

            # 记录开始等待时的最新消息 ID，仅关注之后的新消息
            latest = await self._fetch_recent_messages(client, entity, min_id=0, limit=1)
            min_id = getattr(latest[0], "id", 0) if latest else 0

            loop = asyncio.get_running_loop()
            deadline = loop.time() + max(duration_seconds, 0.1)
            seen_ids: set[int] = set()

            while True:
                if stop_event is not None and stop_event.is_set():
                    return InteractiveResult(
                        success=False,
                        status="timeout",
                        error="等待观察被中止",
                        execution_time_ms=(time_module.time() - start) * 1000,
                    )

                messages = await self._fetch_recent_messages(client, entity, min_id=min_id, limit=30)
                for msg in messages:
                    msg_id = getattr(msg, "id", None)
                    if msg_id is None or msg_id <= min_id or msg_id in seen_ids:
                        continue
                    if getattr(msg, "out", False):
                        continue
                    msg_sender_id = getattr(msg, "sender_id", None)
                    if self_user_id is not None and msg_sender_id is not None and int(msg_sender_id) == int(self_user_id):
                        continue
                    if not self._message_matches_bot(msg, bot_identifier, bot_user_id):
                        continue
                    if not self._message_matches_topic(msg, topic_id, None):
                        continue

                    seen_ids.add(msg_id)
                    text = self._get_message_text(msg)
                    stored_text = text[:MAX_STORED_BOT_REPLY_LENGTH]
                    eval_res = evaluate_reply_text(
                        text,
                        success_keywords=keywords or [],
                        human_verify_keywords=human_verify_keywords or [],
                    )
                    if eval_res["matched_status"] == "human_verify":
                        return InteractiveResult(
                            success=False,
                            status="human_verify",
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            matched_keywords=eval_res["matched_keywords"],
                            error=f"等待观察期间命中反挂机验证关键词: {', '.join(eval_res['matched_keywords'])}",
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )
                    if keywords and eval_res["matched_status"] == "success":
                        return InteractiveResult(
                            success=True,
                            status="success",
                            bot_reply_text=stored_text,
                            bot_reply_msg_id=msg_id,
                            matched_keywords=eval_res["matched_keywords"],
                            execution_time_ms=(time_module.time() - start) * 1000,
                        )

                if loop.time() >= deadline:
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
                if (
                    attempt < max_retries
                    and e.seconds <= settings.FLOOD_WAIT_MAX_SLEEP_SECONDS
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
