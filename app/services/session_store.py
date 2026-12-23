from cryptography.fernet import Fernet

from app.core.config import get_settings
from app.core.secrets_manager import (
    LEGACY_EMPTY_SEED,
    build_fernet_from_key,
    derive_fernet_key_from_secret,
    get_runtime_secret_key,
    get_runtime_session_encrypt_key,
    looks_like_fernet_token,
)

settings = get_settings()
_INITIAL_SETTINGS = settings


def _get_fernet() -> Fernet:
    # 兼容测试直接 monkeypatch app.services.session_store.settings
    if settings is not _INITIAL_SETTINGS:
        key = settings.SESSION_ENCRYPT_KEY
        if not key:
            source = settings.SECRET_KEY or LEGACY_EMPTY_SEED
            key = derive_fernet_key_from_secret(source)
        return build_fernet_from_key(key)

    key = get_runtime_session_encrypt_key()
    if not key:
        # 象限 2（显式 SECRET_KEY + 空 SESSION_ENCRYPT_KEY）或未引导轻量测试场景：
        # 严格保持基于原始字节 SECRET_KEY 的稳定派生值。
        source = get_runtime_secret_key() or LEGACY_EMPTY_SEED
        key = derive_fernet_key_from_secret(source)
    return build_fernet_from_key(key)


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
