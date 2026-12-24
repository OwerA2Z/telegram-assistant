import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import time
from typing import Any, Iterator, Optional

from loguru import logger
from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    SessionPasswordNeededError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
)
from telethon.sessions import StringSession
from telethon.tl.types import User
from telethon.utils import get_peer_id

from app.core.config import get_settings
from app.services.session_store import decrypt_session, encrypt_session
from app.services.system_setting_service import (
    SystemSettingService,
    TelegramApiCredentialError,
    TelegramApiDecryptError,
)

settings = get_settings()
_INITIAL_SETTINGS = settings
_telethon_db_factory_ctx: ContextVar[Any] = ContextVar(
    "telethon_db_factory_ctx", default=None
)


@contextmanager
def bind_telethon_db_factory(db_factory: Any) -> Iterator[None]:
    token = _telethon_db_factory_ctx.set(db_factory)
    try:
        yield
    finally:
        _telethon_db_factory_ctx.reset(token)


PENDING_CLIENT_TTL_SECONDS = 600


class TelegramDialogsError(RuntimeError):
    """拉取 Telegram 群组/频道列表失败（超时、限流、未授权或网络异常）。"""


@dataclass
class ClientState:
    phone: str
    client: Optional[TelegramClient] = None
    phone_code_hash: str = ""
    is_authorized: bool = False
    user_info: Optional[dict] = field(default_factory=dict)
    created_at: float = field(default_factory=time.monotonic)


class TelethonManager:
    def __init__(self):
        self._clients: dict[str, ClientState] = {}
        self._lock = asyncio.Lock()
        self._db_factory: Any = None

    def set_db_factory(self, db_factory: Any) -> None:
        self._db_factory = db_factory

    async def _resolve_api_credentials(self) -> tuple[int, str]:
        """
        CR-04 三态解析 Telegram API 凭据：
        - 绑定了 db_factory 时走 DB 缓存（缺键回退 Env、显式清空返回 0/"" 绝不回退 Env、解密失败 Fail-Closed 抛错）；
        - 未绑定 db_factory 时兼容直接读 settings（支持测试 monkeypatch）。
        """
        ctx_factory = _telethon_db_factory_ctx.get()
        active_factory = ctx_factory if ctx_factory is not None else self._db_factory
        if active_factory is not None:
            return await SystemSettingService.get_cached_telegram_api_config(active_factory)

        cfg = settings if settings is not _INITIAL_SETTINGS else get_settings()
        return cfg.TELEGRAM_API_ID, cfg.TELEGRAM_API_HASH

    def _create_client(
        self,
        session_str: str = "",
        *,
        api_id: Optional[int] = None,
        api_hash: Optional[str] = None,
    ) -> TelegramClient:
        if api_id is None or api_hash is None:
            cfg = settings if settings is not _INITIAL_SETTINGS else get_settings()
            effective_api_id = cfg.TELEGRAM_API_ID if api_id is None else api_id
            effective_api_hash = cfg.TELEGRAM_API_HASH if api_hash is None else api_hash
        else:
            effective_api_id = api_id
            effective_api_hash = api_hash

        if not effective_api_id or not effective_api_hash:
            raise TelegramApiCredentialError(
                "TELEGRAM_API_ID 和 TELEGRAM_API_HASH 未配置或已被清空禁用，无法建立 Telegram 连接"
            )

        if session_str:
            return TelegramClient(
                StringSession(session_str),
                effective_api_id,
                effective_api_hash,
                system_version="4.16.30-vxCUSTOM",
            )
        return TelegramClient(
            StringSession(),
            effective_api_id,
            effective_api_hash,
            system_version="4.16.30-vxCUSTOM",
        )

    async def cleanup_expired_pending_clients(
        self, ttl_seconds: float = PENDING_CLIENT_TTL_SECONDS
    ) -> int:
        """回收长时间未完成验证码登录的临时客户端，避免内存与 TCP 连接泄漏。"""
        now = time.monotonic()
        expired_phones = [
            phone
            for phone, state in self._clients.items()
            if (now - state.created_at) >= ttl_seconds
        ]
        for phone in expired_phones:
            await self.disconnect_phone(phone)
        return len(expired_phones)

    async def send_code(self, phone: str) -> dict:
        async with self._lock:
            await self.cleanup_expired_pending_clients()
            if phone in self._clients and self._clients[phone].client:
                await self._clients[phone].client.disconnect()

            api_id, api_hash = await self._resolve_api_credentials()
            client = self._create_client(api_id=api_id, api_hash=api_hash)
            await client.connect()

            try:
                sent = await client.send_code_request(phone)
                phone_code_hash = sent.phone_code_hash

                self._clients[phone] = ClientState(
                    phone=phone,
                    client=client,
                    phone_code_hash=phone_code_hash,
                )

                logger.info(f"Verification code sent to {phone}")
                return {
                    "success": True,
                    "phone_code_hash": phone_code_hash,
                    "timeout": getattr(sent, "timeout", 60),
                }
            except Exception as e:
                await client.disconnect()
                logger.error(f"Failed to send code to {phone}: {e}")
                raise

    async def sign_in(self, phone: str, code: str, password: str = "") -> dict:
        state = self._clients.get(phone)
        if not state or not state.client:
            raise ValueError("No pending login for this phone. Call send_code first.")

        try:
            await state.client.sign_in(
                phone=phone,
                code=code,
                phone_code_hash=state.phone_code_hash,
            )
        except SessionPasswordNeededError:
            if not password:
                return {"success": False, "need_2fa": True, "message": "2FA password required"}
            await state.client.sign_in(
                password=password,
            )
        except PhoneCodeInvalidError:
            return {"success": False, "message": "Invalid verification code"}
        except PhoneCodeExpiredError:
            return {"success": False, "message": "Verification code expired"}
        except FloodWaitError as e:
            return {"success": False, "message": f"Flood wait: {e.seconds}s"}

        me: User = await state.client.get_me()
        state.is_authorized = True
        state.user_info = {
            "id": me.id,
            "username": me.username,
            "first_name": me.first_name,
            "last_name": me.last_name,
            "phone": me.phone,
        }

        session_str = state.client.session.save()
        encrypted = encrypt_session(session_str)
        user_info = state.user_info

        # 登录凭据已持久化为 StringSession，立即断开并清理临时登录客户端，防止连接泄漏。
        await self.disconnect_phone(phone)

        logger.info(f"Login successful for {phone} (user_id={me.id})")
        return {
            "success": True,
            "session_data": encrypted,
            "user_info": user_info,
        }

    async def get_client(self, encrypted_session: str) -> Optional[TelegramClient]:
        # CR-04：数据库密文解密失败必须 Fail-Closed 向上抛错，绝不静默回退或吞掉。
        api_id, api_hash = await self._resolve_api_credentials()
        try:
            session_str = decrypt_session(encrypted_session)
            client = self._create_client(session_str, api_id=api_id, api_hash=api_hash)
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                return None
            return client
        except TelegramApiDecryptError:
            raise
        except Exception as exc:
            logger.error(f"Failed to restore Telegram session: {exc}")
            return None

    async def check_status(self, encrypted_session: str) -> dict:
        client = await self.get_client(encrypted_session)
        if not client:
            return {"status": "logged_out", "user_info": None}
        try:
            me = await client.get_me()
            result = {
                "status": "active",
                "user_info": {
                    "id": me.id,
                    "username": me.username,
                    "first_name": me.first_name,
                    "last_name": me.last_name,
                    "phone": me.phone,
                },
            }
        finally:
            await client.disconnect()
        return result

    async def list_dialogs(
        self,
        encrypted_session: str,
        *,
        limit: int = 200,
        timeout_seconds: float = 20.0,
    ) -> dict[str, Any]:
        """
        使用独立短生命周期客户端只读拉取账号已加入的群组/频道列表：
        - 保留 API 凭据与 Session 解密 Fail-Closed 语义；
        - connect() + is_user_authorized() + get_dialogs(limit+1) 整体受统一 timeout_seconds 覆盖；
        - finally 无论成功/超时/异常均执行有界 disconnect()，防止连接泄漏。
        """
        api_id, api_hash = await self._resolve_api_credentials()
        try:
            session_str = decrypt_session(encrypted_session)
        except TelegramApiDecryptError:
            raise
        except Exception as exc:
            raise TelegramDialogsError(f"账号会话解密失败，请重新登录：{exc}") from exc

        if not session_str:
            raise TelegramDialogsError("该账号缺少有效会话凭据，请先重新登录")

        client = self._create_client(session_str, api_id=api_id, api_hash=api_hash)

        async def _fetch() -> dict[str, Any]:
            await client.connect()
            if not await client.is_user_authorized():
                raise TelegramDialogsError("该账号会话已失效或未登录，请先重新登录")

            raw_dialogs = await client.get_dialogs(limit=limit + 1)
            truncated = len(raw_dialogs) > limit
            sliced_dialogs = list(raw_dialogs[:limit])

            items: list[dict[str, Any]] = []
            seen_chat_ids: set[int] = set()
            for dialog in sliced_dialogs:
                is_group = bool(getattr(dialog, "is_group", False))
                is_channel = bool(getattr(dialog, "is_channel", False))
                if not (is_group or is_channel):
                    continue
                entity = getattr(dialog, "entity", None)
                if entity is None:
                    continue
                try:
                    chat_id = int(get_peer_id(entity))
                except Exception:
                    fallback_id = getattr(dialog, "id", None)
                    if fallback_id is None:
                        fallback_id = getattr(entity, "id", None)
                    if fallback_id is None:
                        continue
                    chat_id = int(fallback_id)

                if chat_id in seen_chat_ids:
                    continue
                seen_chat_ids.add(chat_id)

                megagroup = bool(getattr(entity, "megagroup", False))
                broadcast = bool(getattr(entity, "broadcast", False))
                is_forum = bool(getattr(entity, "forum", False))
                if megagroup:
                    chat_type = "supergroup"
                elif is_channel and broadcast:
                    chat_type = "channel"
                else:
                    chat_type = "group"

                can_send_hint = True
                creator = bool(getattr(entity, "creator", False))
                admin_rights = getattr(entity, "admin_rights", None)
                if chat_type == "channel":
                    can_post = bool(creator or (admin_rights and getattr(admin_rights, "post_messages", False)))
                    can_send_hint = can_post
                else:
                    banned = getattr(entity, "default_banned_rights", None)
                    if banned is not None and bool(getattr(banned, "send_messages", False)):
                        can_send_hint = bool(creator or admin_rights is not None)

                title = str(
                    getattr(dialog, "name", None)
                    or getattr(dialog, "title", None)
                    or getattr(entity, "title", None)
                    or chat_id
                ).strip()
                raw_username = getattr(entity, "username", None)
                username = str(raw_username).strip() if raw_username else None

                items.append(
                    {
                        "chat_id": chat_id,
                        "title": title or str(chat_id),
                        "username": username,
                        "chat_type": chat_type,
                        "is_forum": is_forum,
                        "can_send_hint": can_send_hint,
                    }
                )

            return {
                "items": items,
                "truncated": truncated,
            }

        try:
            return await asyncio.wait_for(_fetch(), timeout=timeout_seconds)
        except TelegramDialogsError:
            raise
        except (TelegramApiDecryptError, TelegramApiCredentialError):
            raise
        except FloodWaitError as exc:
            raise TelegramDialogsError(
                f"Telegram 接口触发限流，请等待 {exc.seconds} 秒后重试"
            ) from exc
        except asyncio.TimeoutError as exc:
            raise TelegramDialogsError(
                "连接或拉取 Telegram 群组列表超时，请稍后重试"
            ) from exc
        except Exception as exc:
            logger.error(f"Failed to list Telegram dialogs: {exc}")
            raise TelegramDialogsError(f"拉取 Telegram 群组列表失败：{exc}") from exc
        finally:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=5.0)
            except Exception as disc_exc:
                logger.warning(f"Failed to disconnect Telegram client after list_dialogs: {disc_exc}")

    async def disconnect_phone(self, phone: str) -> None:
        state = self._clients.pop(phone, None)
        if state and state.client:
            await state.client.disconnect()


telethon_manager = TelethonManager()
