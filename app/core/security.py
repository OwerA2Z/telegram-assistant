from datetime import datetime, timedelta, timezone
from typing import Optional

import jwt
from fastapi import Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.config import get_settings
from app.core.secrets_manager import get_runtime_secret_key
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.services.admin_user_service import AdminUserService

settings = get_settings()
_INITIAL_SETTINGS = settings
security = HTTPBearer(auto_error=False)

ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60 * 24  # 24 hours


def _resolve_jwt_secret_key() -> str:
    # 兼容测试直接 monkeypatch app.core.security.settings
    if settings is not _INITIAL_SETTINGS:
        return settings.SECRET_KEY
    return get_runtime_secret_key()


def create_access_token(data: dict, expires_delta: Optional[timedelta] = None) -> str:
    to_encode = data.copy()
    expire = datetime.now(timezone.utc) + (
        expires_delta or timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    )
    to_encode.update({"exp": expire})
    return jwt.encode(to_encode, _resolve_jwt_secret_key(), algorithm=ALGORITHM)


def decode_access_token(token: str) -> dict:
    try:
        return jwt.decode(token, _resolve_jwt_secret_key(), algorithms=[ALGORITHM])
    except jwt.PyJWTError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
        )


async def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(security),
) -> dict:
    if credentials is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated",
        )
    return decode_access_token(credentials.credentials)


async def get_current_admin_user(
    db: AsyncSession = Depends(get_db),
    payload: dict = Depends(get_current_user),
) -> AdminUser:
    user_id = payload.get("uid")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload",
        )
    user = await AdminUserService.get_by_id(db, int(user_id))
    if not user or not user.is_active:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User not found or inactive",
        )
    return user


def get_update_allowed_usernames(settings_override=None) -> set[str]:
    """返回有权执行系统在线更新且受身份保护的管理员白名单（留空时严格默认仅 ADMIN_USERNAME）。"""
    cfg = settings_override or get_settings()
    raw = (getattr(cfg, "SYSTEM_UPDATE_ALLOWED_USERS", "") or "").strip()
    if raw:
        allowed = {item.strip() for item in raw.split(",") if item.strip()}
        if allowed:
            return allowed
    default_admin = (getattr(cfg, "ADMIN_USERNAME", "") or "").strip()
    return {default_admin} if default_admin else set()


def is_system_update_allowed_user(
    user: Optional[AdminUser], settings_override=None
) -> bool:
    if user is None or not user.is_active:
        return False
    username = (user.username or "").strip()
    if not username:
        return False
    return username in get_update_allowed_usernames(settings_override)


async def require_system_update_admin(
    current_user: AdminUser = Depends(get_current_admin_user),
) -> AdminUser:
    if not is_system_update_allowed_user(current_user):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="当前管理员不在系统在线更新白名单中，无权执行该操作",
        )
    return current_user
