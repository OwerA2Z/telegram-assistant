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

    async def disconnect_phone(self, phone: str) -> None:
        state = self._clients.pop(phone, None)
        if state and state.client:
            await state.client.disconnect()


telethon_manager = TelethonManager()
