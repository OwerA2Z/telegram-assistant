import asyncio
import io
from dataclasses import dataclass, field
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


@dataclass
class ClientState:
    phone: str
    api_id: int
    client: Optional[TelegramClient] = None
    phone_code_hash: str = ""
    is_authorized: bool = False
    user_info: Optional[dict] = field(default_factory=dict)


class TelethonManager:
    def __init__(self):
        self._clients: dict[str, ClientState] = {}
        self._lock = asyncio.Lock()

    def _normalize_api_credentials(self, api_id: int, api_hash: str) -> tuple[int, str]:
        normalized_hash = (api_hash or "").strip()
        if not api_id or not normalized_hash:
            raise ValueError("账号未配置 Telegram API ID 或 API HASH")
        return int(api_id), normalized_hash

    def _build_login_key(self, phone: str, api_id: int) -> str:
        # 同一个手机号可能被不同后台重复录入，登录态缓存要把 API ID 一并纳入隔离键。
        return f"{phone}:{api_id}"

    def _normalize_api_id(self, api_id: int) -> int:
        if not api_id:
            raise ValueError("账号未配置 Telegram API ID")
        return int(api_id)

    def _create_client(self, api_id: int, api_hash: str, session_str: str = "") -> TelegramClient:
        api_id, api_hash = self._normalize_api_credentials(api_id, api_hash)

        if session_str:
            return TelegramClient(
                StringSession(session_str), api_id, api_hash,
                system_version="4.16.30-vxCUSTOM",
            )
        return TelegramClient(
            StringSession(), api_id, api_hash,
            system_version="4.16.30-vxCUSTOM",
        )

    async def send_code(self, phone: str, api_id: int, api_hash: str) -> dict:
        async with self._lock:
            api_id, api_hash = self._normalize_api_credentials(api_id, api_hash)
            login_key = self._build_login_key(phone, api_id)
            if login_key in self._clients and self._clients[login_key].client:
                await self._clients[login_key].client.disconnect()

            client = self._create_client(api_id, api_hash)
            await client.connect()

            try:
                sent = await client.send_code_request(phone)
                phone_code_hash = sent.phone_code_hash

                self._clients[login_key] = ClientState(
                    phone=phone,
                    api_id=api_id,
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

    async def sign_in(self, phone: str, api_id: int, code: str, password: str = "") -> dict:
        api_id = self._normalize_api_id(api_id)
        login_key = self._build_login_key(phone, api_id)
        state = self._clients.get(login_key)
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

        self._clients[login_key] = state

        logger.info(f"Login successful for {phone} (user_id={me.id})")
        return {
            "success": True,
            "session_data": encrypted,
            "user_info": state.user_info,
        }

    async def get_client(
        self, encrypted_session: str, api_id: int, api_hash: str
    ) -> Optional[TelegramClient]:
        try:
            api_id, api_hash = self._normalize_api_credentials(api_id, api_hash)
            session_str = decrypt_session(encrypted_session)
            client = self._create_client(api_id, api_hash, session_str)
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                return None
            return client
        except Exception as exc:
            logger.error(f"Failed to restore Telegram session: {exc}")
            return None

    async def check_status(self, encrypted_session: str, api_id: int, api_hash: str) -> dict:
        client = await self.get_client(encrypted_session, api_id, api_hash)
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

    async def disconnect_phone(self, phone: str, api_id: int) -> None:
        login_key = self._build_login_key(phone, int(api_id))
        state = self._clients.pop(login_key, None)
        if state and state.client:
            await state.client.disconnect()


telethon_manager = TelethonManager()
