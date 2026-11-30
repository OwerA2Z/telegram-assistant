import asyncio
from dataclasses import dataclass, field
import time
from typing import Optional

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

settings = get_settings()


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

    def _create_client(self, session_str: str = "") -> TelegramClient:
        api_id = settings.TELEGRAM_API_ID
        api_hash = settings.TELEGRAM_API_HASH
        if not api_id or not api_hash:
            raise ValueError("TELEGRAM_API_ID and TELEGRAM_API_HASH must be set")

        if session_str:
            return TelegramClient(
                StringSession(session_str), api_id, api_hash,
                system_version="4.16.30-vxCUSTOM",
            )
        return TelegramClient(
            StringSession(), api_id, api_hash,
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

            client = self._create_client()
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
        try:
            session_str = decrypt_session(encrypted_session)
            client = self._create_client(session_str)
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                return None
            return client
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
