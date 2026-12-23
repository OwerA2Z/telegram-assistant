from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import secrets
from typing import Any, Iterator

from cryptography.fernet import Fernet
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings

DEFAULT_SECRET_KEY = "change-me-in-production"
LEGACY_EMPTY_SEED = "telegram-assistant-session-key"
DOCKER_DEFAULT_SECRETS_PATH = Path("/app/sessions/.secrets.json")


class SecretPersistenceError(RuntimeError):
    """需要密钥文件但路径不可用、目录不可写、文件损坏或写入失败（Fail-Closed）。"""


class SecretKeyMismatchError(RuntimeError):
    """当前密钥或任何合法旧派生候选均无法解密数据库存量密文（Fail-Closed）。"""


@dataclass(frozen=True)
class RuntimeSecrets:
    secret_key: str
    session_encrypt_key: str
    source: str
    secrets_file_path: Path | None = None
    legacy_session_compat: bool = False


_runtime_secrets: RuntimeSecrets | None = None


def reset_runtime_secrets_cache() -> None:
    """重置进程内运行时密钥缓存（仅供测试与显式重载使用）。"""
    global _runtime_secrets
    _runtime_secrets = None


def derive_fernet_key_from_secret(source: str) -> str:
    """保持与历史 session_store 完全一致的原始字节 SHA-256 Fernet 密钥派生。"""
    return base64.urlsafe_b64encode(hashlib.sha256(source.encode()).digest()).decode("ascii")


def build_fernet_from_key(raw_key: str, *, allow_non_standard_padding: bool = True) -> Fernet:
    """按历史兼容规则构造 Fernet 实例；读取密钥文件校验时关闭非标准补齐。"""
    key_bytes = raw_key.encode() if isinstance(raw_key, str) else raw_key
    try:
        return Fernet(key_bytes)
    except Exception:
        if not allow_non_standard_padding:
            raise
        derived = base64.urlsafe_b64encode(key_bytes.ljust(32, b"\x00")[:32])
        return Fernet(derived)


def looks_like_fernet_token(value: str) -> bool:
    """
    判断字符串是否具备 Fernet v1 密文形态：
    - 合法 URL-safe base64 ASCII 编码；
    - 首字节为版本标记 0x80；
    - 解码长度 >= 73 字节（1B version + 8B ts + 16B IV + >=16B ciphertext + 32B HMAC）且 (len - 57) % 16 == 0。
    """
    if not isinstance(value, str) or len(value) < 96:
        return False
    try:
        raw = base64.urlsafe_b64decode(value.encode("ascii"))
    except Exception:
        return False
    return len(raw) >= 73 and raw[0] == 0x80 and (len(raw) - 57) % 16 == 0


def resolve_secrets_file_path(cfg: Settings | None = None) -> Path | None:
    """解析持久化密钥文件路径：显式 SECRETS_FILE_PATH 优先，其次容器默认 /app/sessions/.secrets.json。"""
    effective_cfg = cfg or get_settings()
    configured = (effective_cfg.SECRETS_FILE_PATH or "").strip()
    if configured:
        return Path(configured)
    if DOCKER_DEFAULT_SECRETS_PATH.parent.is_dir():
        return DOCKER_DEFAULT_SECRETS_PATH
    return None


def _classify_env_secrets(cfg: Settings) -> tuple[str, str, bool, bool, bool]:
    # 严格保留原始字节（不做 .strip()），区分省略缺省、显式空串与含空格自定义值
    raw_secret = cfg.SECRET_KEY
    raw_session = cfg.SESSION_ENCRYPT_KEY
    is_explicit_empty_secret = (
        "SECRET_KEY" in getattr(cfg, "model_fields_set", set()) and raw_secret == ""
    )
    has_explicit_custom_secret = bool(raw_secret != "" and raw_secret != DEFAULT_SECRET_KEY)
    has_explicit_session = bool(raw_session != "")
    return (
        raw_secret,
        raw_session,
        is_explicit_empty_secret,
        has_explicit_custom_secret,
        has_explicit_session,
    )


async def _collect_existing_ciphertexts(db: AsyncSession) -> list[tuple[str, str]]:
    """严格只读收集数据库中全部存量密文（accounts.session_data / 密文型 api_hash / system_settings.telegram_api_hash）。"""
    from app.models.account import Account
    from app.models.system_setting import SystemSetting

    ciphertexts: list[tuple[str, str]] = []

    acc_res = await db.execute(select(Account.id, Account.session_data, Account.api_hash))
    for acc_id, session_data, api_hash in acc_res.all():
        if session_data:
            ciphertexts.append((f"accounts[{acc_id}].session_data", session_data))
        if api_hash and looks_like_fernet_token(api_hash):
            ciphertexts.append((f"accounts[{acc_id}].api_hash", api_hash))

    setting_res = await db.execute(
        select(SystemSetting.value).where(SystemSetting.key == "telegram_api_hash")
    )
    tg_hash = setting_res.scalar_one_or_none()
    if tg_hash:
        ciphertexts.append(("system_settings.telegram_api_hash", tg_hash))

    return ciphertexts


def _verify_all_ciphertexts(fernet: Fernet, ciphertexts: list[tuple[str, str]]) -> bool:
    for _, ct in ciphertexts:
        try:
            fernet.decrypt(ct.encode())
        except Exception:
            return False
    return True


def _validate_strict_fernet_key(value: Any, *, field_name: str, path: Path) -> str:
    if not isinstance(value, str) or not value:
        raise SecretPersistenceError(
            f"密钥文件 {path} 缺少合法的 {field_name} 字段；为防止破坏存量密文已停止启动，请修复或恢复密钥文件（不会自动覆盖原文件）。"
        )
    try:
        Fernet(value.encode("ascii"))
    except Exception as exc:
        raise SecretPersistenceError(
            f"密钥文件 {path} 中的 {field_name} 不是合法的 Fernet 密钥；已停止启动，请检查或恢复备份文件。"
        ) from exc
    return value


def _read_and_validate_secrets_file(
    path: Path,
    *,
    require_session_key: bool,
) -> dict[str, Any]:
    if not path.exists():
        raise SecretPersistenceError(
            f"未找到持久化密钥文件 {path}；请确认初始化阶段已执行且挂载卷可访问，或显式配置 SECRET_KEY / SESSION_ENCRYPT_KEY。"
        )
    if path.is_dir():
        raise SecretPersistenceError(
            f"密钥文件路径 {path} 是目录而非文件；请修正 SECRETS_FILE_PATH 配置。"
        )
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise SecretPersistenceError(
            f"无法读取持久化密钥文件 {path}：{exc}"
        ) from exc

    try:
        data = json.loads(raw_text)
    except Exception as exc:
        raise SecretPersistenceError(
            f"持久化密钥文件 {path} JSON 损坏，已拒绝启动且未覆盖原文件，请检查或从备份恢复。"
        ) from exc

    if not isinstance(data, dict):
        raise SecretPersistenceError(
            f"持久化密钥文件 {path} 结构非法，已拒绝启动且未覆盖原文件。"
        )

    secret_key = data.get("secret_key")
    if not isinstance(secret_key, str) or not secret_key or secret_key == DEFAULT_SECRET_KEY:
        raise SecretPersistenceError(
            f"持久化密钥文件 {path} 缺少有效的非默认 secret_key，已拒绝启动且未覆盖原文件。"
        )

    session_key = data.get("session_encrypt_key")
    if require_session_key:
        _validate_strict_fernet_key(session_key, field_name="session_encrypt_key", path=path)
    elif session_key is not None and session_key != "":
        _validate_strict_fernet_key(session_key, field_name="session_encrypt_key", path=path)

    return data


@contextmanager
def _acquire_secrets_lock(target_path: Path) -> Iterator[None]:
    try:
        target_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise SecretPersistenceError(
            f"无法创建密钥目录 {target_path.parent}：{exc}；请确认挂载卷可写，或显式配置 SECRET_KEY / SESSION_ENCRYPT_KEY。"
        ) from exc

    lock_path = target_path.parent / ".secrets.lock"
    fd: int | None = None
    try:
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
    except OSError as exc:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        raise SecretPersistenceError(
            f"密钥目录 {target_path.parent} 不可写或无法获取持久化文件锁：{exc}；"
            "请确认挂载卷具备写权限，或显式配置 SECRET_KEY 与 SESSION_ENCRYPT_KEY。"
        ) from exc

    try:
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _atomic_write_secrets_file(target_path: Path, payload: dict[str, Any]) -> None:
    tmp_path = target_path.parent / f".secrets.{os.getpid()}.{secrets.token_hex(8)}.tmp"
    content = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    fd: int | None = None
    try:
        fd = os.open(tmp_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.write(fd, content)
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, target_path)
    except OSError as exc:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        raise SecretPersistenceError(
            f"无法原子写入持久化密钥文件 {target_path}：{exc}；已停止启动，请检查目录写权限。"
        ) from exc


async def bootstrap_runtime_secrets(
    db: AsyncSession,
    cfg: Settings | None = None,
) -> RuntimeSecrets:
    """
    在 prepare_database() 阶段解析、验真并持久化运行时高敏密钥。
    四象限策略 + 老库 100% 密文验真 + 严格 Fail-Closed。
    """
    global _runtime_secrets
    effective_cfg = cfg or get_settings()
    (
        raw_secret,
        raw_session,
        is_explicit_empty_secret,
        has_explicit_custom_secret,
        has_explicit_session,
    ) = _classify_env_secrets(effective_cfg)

    ciphertexts = await _collect_existing_ciphertexts(db)

    # 象限 1：双显式 Env（不强求密钥文件，但须校验存量密文防错配二次加密）
    if has_explicit_custom_secret and has_explicit_session:
        if ciphertexts:
            fernet = build_fernet_from_key(raw_session)
            if not _verify_all_ciphertexts(fernet, ciphertexts):
                raise SecretKeyMismatchError(
                    "显式配置的 SESSION_ENCRYPT_KEY 无法解密数据库中的全部存量密文，已停止启动以防止二次加密或会话损坏。"
                )
        resolved = RuntimeSecrets(
            secret_key=raw_secret,
            session_encrypt_key=raw_session,
            source="env",
        )
        _runtime_secrets = resolved
        return resolved

    # 象限 2：仅显式自定义 SECRET_KEY（不强求密钥文件，沿用原始字节派生 Fernet）
    if has_explicit_custom_secret and not has_explicit_session:
        if ciphertexts:
            derived = derive_fernet_key_from_secret(raw_secret)
            if not _verify_all_ciphertexts(Fernet(derived.encode("ascii")), ciphertexts):
                raise SecretKeyMismatchError(
                    "由显式 SECRET_KEY 派生的加密密钥无法解密数据库中的全部存量密文，已停止启动以防止二次加密。"
                )
        resolved = RuntimeSecrets(
            secret_key=raw_secret,
            session_encrypt_key="",
            source="env_derived",
        )
        _runtime_secrets = resolved
        return resolved

    # 象限 3：仅显式 SESSION_ENCRYPT_KEY（无自定义 SECRET_KEY，JWT 密钥须持久化到文件）
    if not has_explicit_custom_secret and has_explicit_session:
        if ciphertexts:
            fernet = build_fernet_from_key(raw_session)
            if not _verify_all_ciphertexts(fernet, ciphertexts):
                raise SecretKeyMismatchError(
                    "显式配置的 SESSION_ENCRYPT_KEY 无法解密数据库中的全部存量密文，已停止启动以防止二次加密。"
                )
        target_path = resolve_secrets_file_path(effective_cfg)
        if target_path is None:
            raise SecretPersistenceError(
                "未配置自定义 SECRET_KEY 且无可用的持久化密钥文件路径（SECRETS_FILE_PATH 未设置且 /app/sessions 不存在）；"
                "已拒绝回退公开默认弱密钥并停止启动。请配置显式 SECRET_KEY 或可写的 SECRETS_FILE_PATH。"
            )
        with _acquire_secrets_lock(target_path):
            if target_path.exists():
                data = _read_and_validate_secrets_file(target_path, require_session_key=False)
                persisted_secret = data["secret_key"]
            else:
                persisted_secret = secrets.token_urlsafe(48)
                payload = {
                    "version": 1,
                    "secret_key": persisted_secret,
                    "legacy_session_compat": False,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
                _atomic_write_secrets_file(target_path, payload)
                logger.info(f"Generated and persisted JWT secret key to {target_path} (mode 0600)")

        resolved = RuntimeSecrets(
            secret_key=persisted_secret,
            session_encrypt_key=raw_session,
            source="mixed_env_session_file_jwt",
            secrets_file_path=target_path,
        )
        _runtime_secrets = resolved
        return resolved

    # 象限 4：无自定义 SECRET_KEY 且无 SESSION_ENCRYPT_KEY（无 .env 核心路径）
    target_path = resolve_secrets_file_path(effective_cfg)
    if target_path is None:
        raise SecretPersistenceError(
            "未配置 SECRET_KEY / SESSION_ENCRYPT_KEY 且无可用的持久化密钥文件路径（SECRETS_FILE_PATH 未设置且 /app/sessions 不存在）；"
            "为防止密钥失忆或回退公开弱默认值已停止启动。请配置显式环境变量或可写的 SECRETS_FILE_PATH。"
        )

    with _acquire_secrets_lock(target_path):
        if target_path.exists():
            data = _read_and_validate_secrets_file(target_path, require_session_key=True)
            persisted_secret = data["secret_key"]
            persisted_session = data["session_encrypt_key"]
            legacy_compat = bool(data.get("legacy_session_compat", False))
            if ciphertexts:
                if not _verify_all_ciphertexts(Fernet(persisted_session.encode("ascii")), ciphertexts):
                    raise SecretKeyMismatchError(
                        f"持久化密钥文件 {target_path} 中的 session_encrypt_key 无法解密数据库中的全部存量密文；"
                        "已停止启动且未修改数据库密文。请恢复原始密钥文件或通过环境变量提供原密钥。"
                    )
            resolved = RuntimeSecrets(
                secret_key=persisted_secret,
                session_encrypt_key=persisted_session,
                source="secrets_file",
                secrets_file_path=target_path,
                legacy_session_compat=legacy_compat,
            )
            _runtime_secrets = resolved
            return resolved

        # 密钥文件尚不存在
        if not ciphertexts:
            new_secret = secrets.token_urlsafe(48)
            new_session = Fernet.generate_key().decode("ascii")
            legacy_compat = False
            logger.info(f"Generated strong runtime secrets and persisted to {target_path} (mode 0600)")
        else:
            # 存量老库：按显式空串/缺省顺序测试两个受允许历史派生候选，必须 100% 验真通过
            if is_explicit_empty_secret:
                candidates = [
                    ("legacy_empty_seed", derive_fernet_key_from_secret(LEGACY_EMPTY_SEED)),
                    ("legacy_default_seed", derive_fernet_key_from_secret(DEFAULT_SECRET_KEY)),
                ]
            else:
                candidates = [
                    ("legacy_default_seed", derive_fernet_key_from_secret(DEFAULT_SECRET_KEY)),
                    ("legacy_empty_seed", derive_fernet_key_from_secret(LEGACY_EMPTY_SEED)),
                ]

            matched_key: str | None = None
            matched_label: str | None = None
            for label, cand_key in candidates:
                if _verify_all_ciphertexts(Fernet(cand_key.encode("ascii")), ciphertexts):
                    matched_key = cand_key
                    matched_label = label
                    break

            if matched_key is None:
                raise SecretKeyMismatchError(
                    f"检测到数据库存在 {len(ciphertexts)} 条存量密文，但无持久化密钥文件且历史默认派生密钥均无法全部解密；"
                    "可能由于原自定义 SECRET_KEY/SESSION_ENCRYPT_KEY 缺失或持久化卷丢失。"
                    "已严格停止启动以防止二次加密破坏数据（未创建密钥文件，未改动数据库密文）。"
                    "恢复方式：请恢复原持久化密钥文件 /app/sessions/.secrets.json，或通过环境变量显式提供原 SECRET_KEY / SESSION_ENCRYPT_KEY 后重启。"
                )

            new_secret = secrets.token_urlsafe(48)
            new_session = matched_key
            legacy_compat = True
            logger.warning(
                f"检测到存量数据库使用历史默认派生加密（{matched_label}，共验证 {len(ciphertexts)} 条密文 100% 通过），"
                f"已兼容持久化原会话加密密钥至 {target_path} 并升级为强随机 JWT 密钥。"
                "原有基于公开默认弱密钥签发的登录会话将失效，请管理员重新登录；建议备份该密钥卷。"
            )

        payload = {
            "version": 1,
            "secret_key": new_secret,
            "session_encrypt_key": new_session,
            "legacy_session_compat": legacy_compat,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        _atomic_write_secrets_file(target_path, payload)

        resolved = RuntimeSecrets(
            secret_key=new_secret,
            session_encrypt_key=new_session,
            source="secrets_file",
            secrets_file_path=target_path,
            legacy_session_compat=legacy_compat,
        )
        _runtime_secrets = resolved
        return resolved


def ensure_runtime_secrets_ready(cfg: Settings | None = None) -> RuntimeSecrets:
    """
    供应用进程（uvicorn lifespan）在启动阶段强校验并加载密钥：
    - 象限 1/2 直接使用显式 Env；
    - 象限 3/4 强制读取并校验已落盘的 .secrets.json，缺失或损坏直接 Fail-Closed 抛出 SecretPersistenceError。
    """
    global _runtime_secrets
    effective_cfg = cfg or get_settings()
    (
        raw_secret,
        raw_session,
        _is_explicit_empty_secret,
        has_explicit_custom_secret,
        has_explicit_session,
    ) = _classify_env_secrets(effective_cfg)

    if has_explicit_custom_secret and has_explicit_session:
        resolved = RuntimeSecrets(
            secret_key=raw_secret,
            session_encrypt_key=raw_session,
            source="env",
        )
        _runtime_secrets = resolved
        return resolved

    if has_explicit_custom_secret and not has_explicit_session:
        resolved = RuntimeSecrets(
            secret_key=raw_secret,
            session_encrypt_key="",
            source="env_derived",
        )
        _runtime_secrets = resolved
        return resolved

    target_path = resolve_secrets_file_path(effective_cfg)
    if target_path is None:
        raise SecretPersistenceError(
            "应用进程启动校验失败：未配置自定义 SECRET_KEY 且无可用持久化密钥文件路径（SECRETS_FILE_PATH 未设置且 /app/sessions 不存在）。"
        )

    if not has_explicit_custom_secret and has_explicit_session:
        data = _read_and_validate_secrets_file(target_path, require_session_key=False)
        resolved = RuntimeSecrets(
            secret_key=data["secret_key"],
            session_encrypt_key=raw_session,
            source="mixed_env_session_file_jwt",
            secrets_file_path=target_path,
        )
        _runtime_secrets = resolved
        return resolved

    data = _read_and_validate_secrets_file(target_path, require_session_key=True)
    resolved = RuntimeSecrets(
        secret_key=data["secret_key"],
        session_encrypt_key=data["session_encrypt_key"],
        source="secrets_file",
        secrets_file_path=target_path,
        legacy_session_compat=bool(data.get("legacy_session_compat", False)),
    )
    _runtime_secrets = resolved
    return resolved


def get_runtime_secrets_snapshot() -> RuntimeSecrets | None:
    return _runtime_secrets


def get_runtime_secret_key(cfg: Settings | None = None) -> str:
    if _runtime_secrets is not None:
        return _runtime_secrets.secret_key
    effective_cfg = cfg or get_settings()
    raw_secret, _, _, has_explicit_custom_secret, _ = _classify_env_secrets(effective_cfg)
    if has_explicit_custom_secret:
        return raw_secret
    target_path = resolve_secrets_file_path(effective_cfg)
    if target_path is not None and target_path.exists():
        data = _read_and_validate_secrets_file(target_path, require_session_key=False)
        return data["secret_key"]
    return raw_secret


def get_runtime_session_encrypt_key(cfg: Settings | None = None) -> str:
    if _runtime_secrets is not None:
        return _runtime_secrets.session_encrypt_key
    effective_cfg = cfg or get_settings()
    _, raw_session, _, _, has_explicit_session = _classify_env_secrets(effective_cfg)
    if has_explicit_session:
        return raw_session
    target_path = resolve_secrets_file_path(effective_cfg)
    if target_path is not None and target_path.exists():
        data = _read_and_validate_secrets_file(target_path, require_session_key=False)
        if data.get("session_encrypt_key"):
            return data["session_encrypt_key"]
    return raw_session
