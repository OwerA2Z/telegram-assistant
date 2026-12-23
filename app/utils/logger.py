from __future__ import annotations

from pathlib import Path
import sys
import threading
from typing import Any

from loguru import logger

ALLOWED_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR"})
LOG_FORMAT = (
    "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
    "<level>{level: <8}</level> | "
    "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - "
    "<level>{message}</level>"
)

_lock = threading.Lock()
_stdout_sink_id: int | None = None
_file_sink_id: int | None = None
_removed_default_sink: bool = False
_current_level: str = "INFO"
_current_retention_days: int = 30


def _sanitize_level(level: str | None) -> str:
    if isinstance(level, str):
        normalized = level.strip().upper()
        if normalized in ALLOWED_LOG_LEVELS:
            return normalized
    return "INFO"


def _sanitize_retention(retention_days: int | None) -> int:
    try:
        val = int(retention_days) if retention_days is not None else 30
    except (TypeError, ValueError):
        return 30
    if val < 1:
        return 1
    if val > 365:
        return 365
    return val


def configure_logging(
    level: str = "INFO",
    retention_days: int = 30,
    *,
    log_dir: str | Path = "logs",
    enable_file_sink: bool = True,
) -> dict[str, Any]:
    """
    按需配置/热重建 Loguru sink（模块导入零副作用）：
    - 仅精准替换自身管理的 stdout/file sink ID，不误删外部/单测挂载的 sink；
    - 文件日志目录不可写时优雅降级为仅 stdout 并记录告警，绝不阻断主进程或配置保存。
    """
    global _stdout_sink_id, _file_sink_id, _removed_default_sink, _current_level, _current_retention_days

    safe_level = _sanitize_level(level)
    safe_retention = _sanitize_retention(retention_days)
    file_sink_enabled = False
    degraded = False

    with _lock:
        if not _removed_default_sink:
            try:
                logger.remove(0)
            except ValueError:
                pass
            _removed_default_sink = True

        if _stdout_sink_id is not None:
            try:
                logger.remove(_stdout_sink_id)
            except ValueError:
                pass
            _stdout_sink_id = None

        if _file_sink_id is not None:
            try:
                logger.remove(_file_sink_id)
            except ValueError:
                pass
            _file_sink_id = None

        min_level_no = logger.level(safe_level).no

        def _level_or_audit_filter(record) -> bool:
            # CR-CODE-03：安全审计日志（extra.audit=True）不受普通 WARNING/ERROR 日志阈值过滤
            if record["extra"].get("audit"):
                return True
            return record["level"].no >= min_level_no

        _stdout_sink_id = logger.add(
            sys.stdout,
            level="DEBUG",
            filter=_level_or_audit_filter,
            format=LOG_FORMAT,
        )

        if enable_file_sink:
            target_dir = Path(log_dir)
            try:
                target_dir.mkdir(parents=True, exist_ok=True)
                # 提前探测目录可写性，避免 loguru 延迟打开文件时静默或延后报错
                probe_path = target_dir / ".write_probe"
                probe_path.touch(exist_ok=True)
                probe_path.unlink(missing_ok=True)
                _file_sink_id = logger.add(
                    str(target_dir / "app_{time:YYYY-MM-DD}.log"),
                    rotation="00:00",
                    retention=f"{safe_retention} days",
                    level="DEBUG",
                    filter=_level_or_audit_filter,
                    encoding="utf-8",
                )
                file_sink_enabled = True
            except OSError as exc:
                degraded = True
                logger.warning(
                    f"日志目录 {target_dir} 不可写（{exc}），已降级为仅标准输出 stdout"
                )

        _current_level = safe_level
        _current_retention_days = safe_retention

        return {
            "level": safe_level,
            "retention_days": safe_retention,
            "stdout_sink_id": _stdout_sink_id,
            "file_sink_id": _file_sink_id,
            "file_sink_enabled": file_sink_enabled,
            "degraded": degraded,
        }


def log_security_audit(message: str) -> None:
    """CR-CODE-03：记录已提交生效的脱敏安全审计事件（在任何普通日志级别下均持久化输出）。"""
    logger.bind(audit=True).info(f"[AUDIT] {message}")


def get_active_logging_state() -> dict[str, Any]:
    with _lock:
        return {
            "level": _current_level,
            "retention_days": _current_retention_days,
            "stdout_sink_id": _stdout_sink_id,
            "file_sink_id": _file_sink_id,
        }


def reset_managed_logging_sinks() -> None:
    """清理本模块管理的 sink（仅供单测清理使用）。"""
    global _stdout_sink_id, _file_sink_id
    with _lock:
        for sink_id in (_stdout_sink_id, _file_sink_id):
            if sink_id is not None:
                try:
                    logger.remove(sink_id)
                except ValueError:
                    pass
        _stdout_sink_id = None
        _file_sink_id = None
