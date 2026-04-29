import base64
import os
import hashlib

from cryptography.fernet import Fernet

from app.core.config import get_settings

settings = get_settings()


def _get_fernet() -> Fernet:
    key = settings.SESSION_ENCRYPT_KEY
    if not key:
        # 若未显式配置会话密钥，则退化为基于 SECRET_KEY 的稳定派生值。
        # 这样同一部署内的会话可持续解密，不会因每次调用随机生成 key 而失效。
        source = settings.SECRET_KEY or "telegram-assistant-session-key"
        key = base64.urlsafe_b64encode(hashlib.sha256(source.encode()).digest()).decode()
    try:
        return Fernet(key.encode() if isinstance(key, str) else key)
    except Exception:
        # 兼容用户传入非 Fernet 标准格式的 SESSION_ENCRYPT_KEY，做一次稳定补齐派生。
        derived = base64.urlsafe_b64encode(
            key.encode().ljust(32, b"\x00")[:32] if isinstance(key, str) else key.ljust(32, b"\x00")[:32]
        )
        return Fernet(derived)


def encrypt_session(session_str: str) -> str:
    fernet = _get_fernet()
    return fernet.encrypt(session_str.encode()).decode()


def decrypt_session(encrypted: str) -> str:
    fernet = _get_fernet()
    return fernet.decrypt(encrypted.encode()).decode()


def encrypt_secret(secret: str) -> str:
    return encrypt_session(secret)


def decrypt_secret(secret: str) -> str:
    return decrypt_session(secret)


def decrypt_secret_or_plaintext(secret: str) -> str:
    # 历史数据里可能仍是明文，读取时先兼容，后续由启动迁移自动收口成加密值。
    try:
        return decrypt_secret(secret)
    except Exception:
        return secret


def is_encrypted_secret(secret: str) -> bool:
    try:
        decrypt_secret(secret)
        return True
    except Exception:
        return False
