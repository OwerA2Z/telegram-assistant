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
        # 保持历史默认派生源。未配置 SESSION_ENCRYPT_KEY 的既有部署依赖该值，
        # 改名会导致升级后无法恢复原有会话与已加密的兼容字段。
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


def encrypt_secret(secret: str) -> str:
    """加密需要存储到数据库的敏感文本。"""
    fernet = _get_fernet()
    return fernet.encrypt(secret.encode()).decode()


def decrypt_secret(encrypted: str) -> str:
    """解密数据库中的敏感文本，仅供需要实际使用该值的服务调用。"""
    fernet = _get_fernet()
    return fernet.decrypt(encrypted.encode()).decode()


def decrypt_secret_or_plaintext(secret: str) -> str:
    """读取历史兼容字段时兼容旧明文，启动迁移会将其收口为密文。"""
    try:
        return decrypt_secret(secret)
    except Exception:
        return secret


def is_encrypted_secret(secret: str) -> bool:
    """通过当前部署密钥验证字段是否已是可用的 Fernet 密文。"""
    try:
        decrypt_secret(secret)
        return True
    except Exception:
        return False


def encrypt_session(session_str: str) -> str:
    return encrypt_secret(session_str)


def decrypt_session(encrypted: str) -> str:
    return decrypt_secret(encrypted)
