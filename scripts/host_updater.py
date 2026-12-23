#!/usr/bin/env python3
"""
凡人修仙助手 — 宿主机受限在线更新器（纯 Python 3 标准库实现，无第三方依赖）。

安全设计（CR-09 / CR-10 / CR-13）：
- 生产环境仅监听受限 Unix Domain Socket（./.updater/updater.sock），不暴露公网/TCP 端口；
- 强制 Authorization: Bearer <token> 恒时比对鉴权；
- 所有子进程严格 shell=False 固定参数数组，拒绝任意命令/分支/路径注入；
- 更新前强制校验：当前部署分支一致、全量 git status --untracked-files=all 干净、
  生产 Compose 合并配置与运行中 telegram_app 均无宿主机源码挂载；
- 使用隔离临时 git worktree --detach <target_sha> 构建至暂存 tag，构建失败活目录/旧容器/旧镜像标签零变动；
- 切换后限时执行 4 项整站健康联合验收，失败保留现场与脱敏诊断日志，严禁自动降级数据库。
"""

from __future__ import annotations

import argparse
import fcntl
import hmac
import json
import os
import posixpath
import re
import shutil
import socketserver
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable, Optional

BRANCH_PATTERN = re.compile(r"^[A-Za-z0-9._/-]+$")
SHA40_PATTERN = re.compile(r"^[0-9a-fA-F]{40}$")
FORBIDDEN_MOUNT_TARGETS = frozenset({"/app", "/app/app", "/app/alembic"})
MAX_LOG_TAIL_BYTES = 16 * 1024
MAX_HISTORY_ITEMS = 20

APP_IMAGE_LATEST = "telegram-assistant-app:latest"
WEB_IMAGE_LATEST = "telegram-assistant-web:latest"
COMPOSE_PROD_FILES = ("docker-compose.yml", "docker-compose.prod.yml")


class UpdaterError(RuntimeError):
    def __init__(self, message: str, *, stage: str = "preflight", status_code: int = 400):
        super().__init__(message)
        self.stage = stage
        self.status_code = status_code


@dataclass
class CmdResult:
    returncode: int
    stdout: str
    stderr: str


def default_cmd_runner(
    args: list[str],
    *,
    cwd: Optional[str] = None,
    timeout: float = 600.0,
) -> CmdResult:
    proc = subprocess.run(
        args,
        cwd=cwd,
        shell=False,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    return CmdResult(returncode=proc.returncode, stdout=proc.stdout, stderr=proc.stderr)


def default_http_getter(url: str, *, timeout: float = 5.0) -> tuple[int, str]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    req = urllib.request.Request(url, method="GET")
    try:
        with opener.open(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            return int(resp.status), body
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        return int(exc.code), body
    except Exception as exc:
        return 0, str(exc)


def validate_branch_name(branch: str) -> str:
    b = (branch or "").strip()
    if not b or b.startswith("-") or ".." in b or not BRANCH_PATTERN.fullmatch(b):
        raise ValueError(f"非法的部署分支名：{branch!r}")
    return b


def validate_sha40(sha: str) -> str:
    s = (sha or "").strip().lower()
    if not SHA40_PATTERN.fullmatch(s):
        raise ValueError(f"非法的 40 位 Commit SHA：{sha!r}")
    return s


def sanitize_secrets(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """统一脱敏日志与错误信息中的 Token、密码、数据库/代理凭据。"""
    if not text:
        return ""
    masked = str(text)
    for secret in extra_secrets:
        if secret and len(secret) >= 4:
            masked = masked.replace(secret, "***REDACTED***")

    # Bearer Token
    masked = re.sub(
        r"(?i)(Authorization\s*:\s*Bearer\s+)[^\s\"']+",
        r"\1***REDACTED***",
        masked,
    )
    # 含账号密码的 URL（HTTP/HTTPS 代理、PostgreSQL、Redis）
    masked = re.sub(
        r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]+):([^/\s@]+)@",
        r"\1***:***@",
        masked,
    )
    # 常见敏感环境变量键值
    masked = re.sub(
        r"(?i)\b(SECRET_KEY|SESSION_ENCRYPT_KEY|SYSTEM_UPDATE_TOKEN|TELEGRAM_API_HASH|ADMIN_PASSWORD|POSTGRES_PASSWORD)(\s*[:=]\s*)([^\s,;\"']+)",
        r"\1\2***REDACTED***",
        masked,
    )
    return masked


def _truncate_log_tail(text: str, max_bytes: int = MAX_LOG_TAIL_BYTES) -> str:
    encoded = text.encode("utf-8", errors="replace")
    if len(encoded) <= max_bytes:
        return text
    return encoded[-max_bytes:].decode("utf-8", errors="ignore")


def _normalize_mount_target(target: str) -> str:
    cleaned = (target or "").strip()
    if not cleaned:
        return ""
    cleaned = posixpath.normpath(re.sub(r"/+", "/", cleaned))
    if cleaned != "/":
        cleaned = cleaned.rstrip("/")
    return cleaned


def _is_forbidden_mount_target(target: str) -> bool:
    """判定挂载目标是否命中禁止的源码根路径或其子路径。"""
    return (
        target in FORBIDDEN_MOUNT_TARGETS
        or target.startswith("/app/app/")
        or target.startswith("/app/alembic/")
    )


def _is_unsupported_no_env_resolution_error(res: CmdResult) -> bool:
    """判定 `docker compose config` 是否因低版本（< v2.35.0）不支持 `--no-env-resolution` 而失败。"""
    if res.returncode == 0:
        return False
    combined = f"{res.stderr or ''}\n{res.stdout or ''}".lower()
    if "no-env-resolution" not in combined:
        return False
    return any(
        marker in combined
        for marker in (
            "unknown flag",
            "unknown option",
            "flag provided but not defined",
            "unrecognized option",
            "unexpected flag",
        )
    )


def _is_missing_env_file_error(res: CmdResult, target_dir: Path) -> bool:
    """判定 `docker compose config` 是否仅因目标目录缺少确切的 `.env` 文件而失败。"""
    if res.returncode == 0:
        return False
    lower = f"{res.stderr or ''}\n{res.stdout or ''}".lower()
    has_missing_marker = any(
        marker in lower
        for marker in (
            "not found",
            "no such file or directory",
            "couldn't find",
            "could not find",
            "does not exist",
        )
    )
    if not has_missing_marker:
        return False

    exact_candidates = {
        str(target_dir / ".env").lower(),
        str(target_dir.resolve() / ".env").lower(),
    }
    for candidate in exact_candidates:
        if re.search(rf"(?:^|[\s'\"`:]){re.escape(candidate)}(?:$|[\s'\"`:,])", lower):
            return True
    return re.search(r"(?:^|[\s'\"`:])(?:\./)?\.env(?:$|[\s'\"`:,])", lower) is not None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class HostUpdaterEngine:
    def __init__(
        self,
        *,
        repo_dir: Path,
        branch: str = "main",
        token: str,
        state_file: Path,
        lock_file: Path,
        app_container_name: str = "telegram_app",
        app_health_url: str = "http://127.0.0.1:13000/health",
        web_home_url: str = "http://127.0.0.1:18080/",
        web_health_url: str = "http://127.0.0.1:18080/health",
        health_timeout_seconds: float = 90.0,
        health_poll_interval_seconds: float = 2.0,
        cmd_runner: Callable[..., CmdResult] = default_cmd_runner,
        http_getter: Callable[..., tuple[int, str]] = default_http_getter,
        extra_secrets: tuple[str, ...] = (),
    ) -> None:
        self.repo_dir = Path(repo_dir).resolve()
        self.branch = validate_branch_name(branch)
        self.token = token
        self.state_file = Path(state_file)
        self.lock_file = Path(lock_file)
        self.app_container_name = app_container_name
        self.app_health_url = app_health_url
        self.web_home_url = web_home_url
        self.web_health_url = web_health_url
        self.health_timeout_seconds = float(health_timeout_seconds)
        self.health_poll_interval_seconds = float(health_poll_interval_seconds)
        self._run = cmd_runner
        self._http_get = http_getter
        self._secrets = tuple(s for s in (token, *extra_secrets) if s)
        self._state_lock = threading.Lock()
        self._state = self._load_state()
        self._active_thread: Optional[threading.Thread] = None

    def _sanitize(self, text: str) -> str:
        return sanitize_secrets(text, self._secrets)

    def _load_state(self) -> dict[str, Any]:
        if self.state_file.exists():
            try:
                data = json.loads(self.state_file.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    data.setdefault("current_job", None)
                    data.setdefault("history", [])
                    return data
            except Exception:
                pass
        return {"current_job": None, "history": []}

    def _save_state_locked(self) -> None:
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.state_file.with_suffix(".json.tmp")
        content = json.dumps(self._state, ensure_ascii=False, indent=2)
        with open(tmp_path, "w", encoding="utf-8") as fp:
            fp.write(content)
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp_path, self.state_file)

    def _update_job(self, job_id: str, **updates: Any) -> dict[str, Any]:
        with self._state_lock:
            cur = self._state.get("current_job")
            if not isinstance(cur, dict) or cur.get("job_id") != job_id:
                cur = {"job_id": job_id}
                self._state["current_job"] = cur
            for k, v in updates.items():
                if k in ("error", "log_tail", "current_step", "diagnostic_hint") and isinstance(v, str):
                    v = self._sanitize(v)
                    if k == "log_tail":
                        v = _truncate_log_tail(v)
                cur[k] = v
            if cur.get("status") in ("succeeded", "failed"):
                history = [
                    h for h in (self._state.get("history") or [])
                    if isinstance(h, dict) and h.get("job_id") != job_id
                ]
                history.insert(0, dict(cur))
                self._state["history"] = history[:MAX_HISTORY_ITEMS]
            self._save_state_locked()
            return dict(cur)

    def _append_log(self, job_id: str, chunk: str) -> None:
        if not chunk:
            return
        with self._state_lock:
            cur = self._state.get("current_job")
            if not isinstance(cur, dict) or cur.get("job_id") != job_id:
                return
            existing = cur.get("log_tail") or ""
            combined = self._sanitize((existing + "\n" + chunk).strip())
            cur["log_tail"] = _truncate_log_tail(combined)
            self._save_state_locked()

    def get_latest_job(self) -> Optional[dict[str, Any]]:
        with self._state_lock:
            cur = self._state.get("current_job")
            return dict(cur) if isinstance(cur, dict) else None

    def get_history(self) -> list[dict[str, Any]]:
        with self._state_lock:
            return [dict(item) for item in (self._state.get("history") or [])]

    def get_job(self, job_id: str) -> Optional[dict[str, Any]]:
        with self._state_lock:
            cur = self._state.get("current_job")
            if isinstance(cur, dict) and cur.get("job_id") == job_id:
                return dict(cur)
            for item in self._state.get("history") or []:
                if isinstance(item, dict) and item.get("job_id") == job_id:
                    return dict(item)
            return None

    def verify_token(self, header_value: Optional[str]) -> bool:
        if not header_value or not header_value.startswith("Bearer "):
            return False
        supplied = header_value[len("Bearer "):].strip()
        if not supplied or not self.token:
            return False
        return hmac.compare_digest(supplied, self.token)

    def _git(self, *args: str, cwd: Optional[Path] = None, timeout: float = 60.0) -> CmdResult:
        return self._run(
            ["git", "-C", str(cwd or self.repo_dir), *args],
            cwd=str(cwd or self.repo_dir),
            timeout=timeout,
        )

    def check_branch(self) -> str:
        """CR-10：强校验当前仓库位于配置的部署分支（拒绝 detached HEAD 或错误分支）。"""
        res = self._git("symbolic-ref", "--short", "HEAD")
        if res.returncode != 0:
            raise UpdaterError(
                "当前仓库处于 detached HEAD 或无法识别分支，拒绝执行在线更新",
                stage="preflight",
            )
        current_branch = res.stdout.strip()
        if current_branch != self.branch:
            raise UpdaterError(
                f"当前仓库分支为 '{current_branch}'，与配置的部署分支 '{self.branch}' 不一致，已拒绝更新",
                stage="preflight",
            )
        return current_branch

    def check_working_tree_clean(self) -> None:
        """CR-10：使用 --untracked-files=all 全量校验工作树干净（.env 与 .updater/ 由 .gitignore 忽略不误拒）。"""
        res = self._git("status", "--porcelain", "--untracked-files=all")
        if res.returncode != 0:
            raise UpdaterError(
                f"无法检查 Git 工作树状态：{self._sanitize(res.stderr or res.stdout)}",
                stage="preflight",
            )
        dirty_lines = [line for line in res.stdout.splitlines() if line.strip()]
        if dirty_lines:
            preview = "; ".join(dirty_lines[:5])
            raise UpdaterError(
                f"宿主机工作树存在未提交改动或未跟踪文件（{preview}），已拒绝更新",
                stage="preflight",
            )

    def _run_prod_compose_config(
        self,
        target_dir: Path,
        *,
        allow_no_env_resolution: bool,
    ) -> tuple[Optional[CmdResult], Optional[str]]:
        """
        解析生产 Compose 合并配置（`docker compose -f ... config --format json`）。

        - allow_no_env_resolution=False（活目录）：严格使用宿主机真实 `.env` 解析，不附加跳过参数。
        - allow_no_env_resolution=True（无 `.env` 的隔离临时目标 worktree）：
          1. 优先尝试 `--no-env-resolution --no-interpolate`（Compose v2.35+），禁用变量插值以防
             `${VAR:-/tmp/safe}` 默认值展开绕过未展开变量拦截；
          2. 仅当低版本 Compose 报错不支持 `--no-env-resolution` 时，回退在目标目录执行 `--no-interpolate`；
          3. 若旧版 Compose 在 `--no-interpolate` 下仍要求 `.env` 存在，则在独立临时目录仅拷贝
             `COMPOSE_PROD_FILES` 并放置 0 字节空 `.env` 占位后执行 `--no-interpolate`；绝不写入目标
             worktree，也绝不读取/复制宿主机 `.env`；
          4. 其他任意解析失败均保持 Fail-Closed。
        """
        base_cmd = [
            "docker",
            "compose",
            "-f",
            COMPOSE_PROD_FILES[0],
            "-f",
            COMPOSE_PROD_FILES[1],
            "config",
        ]
        if not allow_no_env_resolution:
            return (
                self._run([*base_cmd, "--format", "json"], cwd=str(target_dir), timeout=30.0),
                None,
            )

        primary_cmd = [*base_cmd, "--no-env-resolution", "--no-interpolate", "--format", "json"]
        cfg_res = self._run(primary_cmd, cwd=str(target_dir), timeout=30.0)
        if cfg_res.returncode == 0:
            return cfg_res, None

        fallback_cmd = [*base_cmd, "--no-interpolate", "--format", "json"]
        if _is_unsupported_no_env_resolution_error(cfg_res):
            # 低版本 Docker Compose（< v2.35.0）不支持 --no-env-resolution：先在目标目录尝试 --no-interpolate
            cfg_res = self._run(fallback_cmd, cwd=str(target_dir), timeout=30.0)
            if cfg_res.returncode == 0:
                return cfg_res, None

            if _is_missing_env_file_error(cfg_res, target_dir):
                # 旧版 Compose 在 --no-interpolate 下仍校验 env_file 中的确切 .env：
                # 仅在独立临时目录拷贝生产 Compose 文件并放置 0 字节空 .env 占位，确保目标 worktree 零 .env
                resolved_target = target_dir.resolve()
                src_files: list[tuple[str, Path]] = []
                for rel_name in COMPOSE_PROD_FILES:
                    src_file = target_dir / rel_name
                    try:
                        resolved_src = src_file.resolve(strict=True)
                    except OSError:
                        return None, f"无法解析生产 Compose 合并配置：目标目录缺少 {rel_name}"
                    if (
                        not resolved_src.is_file()
                        or os.path.commonpath([str(resolved_target), str(resolved_src)]) != str(resolved_target)
                    ):
                        return None, f"无法解析生产 Compose 合并配置：目标文件 {rel_name} 非法"
                    src_files.append((rel_name, resolved_src))

                with tempfile.TemporaryDirectory(prefix="compose-check-") as temp_cfg_dir:
                    temp_path = Path(temp_cfg_dir)
                    for rel_name, resolved_src in src_files:
                        shutil.copyfile(resolved_src, temp_path / rel_name)
                    (temp_path / ".env").write_bytes(b"")
                    cfg_res = self._run(fallback_cmd, cwd=str(temp_path), timeout=30.0)

        return cfg_res, None

    def check_mount_isolation(
        self,
        *,
        compose_dir: Optional[Path] = None,
        check_running_container: bool = True,
        allow_no_env_resolution: bool = False,
    ) -> tuple[bool, Optional[str]]:
        """
        CR-09 / CR-C07：Fail-Closed 双检生产合并配置与运行中 telegram_app 容器挂载，
        杜绝任何宿主机源码挂载；任何无法解析或 inspect 非零/空列表均直接拒判为未隔离。
        对无 .env 的隔离临时目标 worktree 使用禁用插值的静态挂载核验（兼容低版本 Compose 回退），
        绝不复制宿主机凭据进入临时构建目录。
        """
        target_dir = compose_dir or self.repo_dir
        cfg_res, pre_err = self._run_prod_compose_config(
            target_dir,
            allow_no_env_resolution=allow_no_env_resolution,
        )
        if pre_err is not None:
            return False, pre_err
        if cfg_res is None or cfg_res.returncode != 0:
            err_detail = self._sanitize((cfg_res.stderr or cfg_res.stdout) if cfg_res else "")
            return False, f"无法解析生产 Compose 合并配置：{err_detail}"
        try:
            cfg_json = json.loads(cfg_res.stdout or "{}")
        except ValueError as exc:
            return False, f"生产 Compose 配置 JSON 解析失败：{exc}"

        services = cfg_json.get("services") if isinstance(cfg_json, dict) else None
        if not isinstance(services, dict) or not isinstance(services.get("app"), dict):
            return False, "生产 Compose 合并配置缺少 services.app 定义，拒绝放行"

        app_svc = services["app"]
        volumes_cfg = app_svc.get("volumes")
        if volumes_cfg is None:
            volumes_cfg = []
        elif not isinstance(volumes_cfg, list):
            return (
                False,
                "生产 Compose 合并配置 services.app.volumes 格式异常，无法证明零源码挂载，拒绝更新",
            )

        for vol in volumes_cfg:
            raw_source = ""
            raw_target = ""
            if isinstance(vol, dict):
                raw_source = str(vol.get("source") or "")
                raw_target = str(vol.get("target") or "")
            elif isinstance(vol, str):
                if allow_no_env_resolution and "$" in vol:
                    return (
                        False,
                        f"目标生产 Compose 挂载配置包含未展开变量 '{vol}'，无法证明零源码挂载，拒绝更新",
                    )
                parts = vol.split(":")
                if len(parts) >= 2:
                    raw_source = parts[0]
                    raw_target = parts[1]
                elif len(parts) == 1:
                    # 兼容单段匿名挂载（如 "/app/app"）
                    raw_target = parts[0]
            else:
                return (
                    False,
                    f"生产 Compose 合并配置存在无法识别的挂载项 '{vol!r}'，无法证明零源码挂载，拒绝更新",
                )

            if allow_no_env_resolution and ("$" in raw_target or "$" in raw_source):
                bad_ref = raw_target if "$" in raw_target else raw_source
                return (
                    False,
                    f"目标生产 Compose 挂载配置包含未展开变量 '{bad_ref}'，无法证明零源码挂载，拒绝更新",
                )
            target = _normalize_mount_target(raw_target)
            if not target or not target.startswith("/"):
                return (
                    False,
                    f"生产 Compose 合并配置存在无效挂载目标 '{raw_target}'，无法证明零源码挂载，拒绝更新",
                )
            if _is_forbidden_mount_target(target):
                return (
                    False,
                    f"生产 Compose 合并配置仍包含源码挂载目标 '{target}'，请先移除源码挂载后再启用在线更新",
                )

        if check_running_container:
            insp_res = self._run(
                ["docker", "inspect", self.app_container_name],
                cwd=str(self.repo_dir),
                timeout=15.0,
            )
            if insp_res.returncode != 0:
                return (
                    False,
                    f"无法检查运行中容器 {self.app_container_name} 挂载状态"
                    f"（returncode={insp_res.returncode}）：{self._sanitize(insp_res.stderr or insp_res.stdout)}",
                )
            try:
                insp_list = json.loads(insp_res.stdout or "[]")
            except ValueError as exc:
                return False, f"解析运行容器挂载信息失败：{exc}"
            if not isinstance(insp_list, list) or not insp_list:
                return (
                    False,
                    f"运行中容器 {self.app_container_name} 检查结果为空，无法证明源码挂载已隔离，拒绝更新",
                )
            mounts = insp_list[0].get("Mounts")
            if not isinstance(mounts, list):
                return False, f"运行中容器 {self.app_container_name} 缺少 Mounts 字段，无法证明挂载隔离"
            for m in mounts:
                dest = _normalize_mount_target(str((m or {}).get("Destination") or ""))
                if _is_forbidden_mount_target(dest):
                    return (
                        False,
                        f"运行中容器 {self.app_container_name} 仍挂载宿主机源码目录 '{dest}'，"
                        "请先按 DEPLOYMENT.md 以生产配置重建容器解除源码挂载",
                    )

        return True, None

    def _verify_target_worktree_safety(self, worktree_dir: Path) -> None:
        """
        CR-C07：在切换标签/合并前，对目标临时 worktree 复核生产 Compose 合并配置与镜像防泄密规则，
        防止目标提交引入源码挂载或缺失 .dockerignore / 恢复通配 COPY . . 导致凭据泄露。
        """
        for marker_file in (".env", ".updater"):
            if (worktree_dir / marker_file).exists():
                raise UpdaterError(
                    f"目标临时构建目录异常包含敏感路径 '{marker_file}'，拒绝构建与切换",
                    stage="building",
                )

        root_ignore = worktree_dir / ".dockerignore"
        web_ignore = worktree_dir / "web" / ".dockerignore"
        if not root_ignore.is_file() or not web_ignore.is_file():
            raise UpdaterError(
                "目标版本缺少 .dockerignore 或 web/.dockerignore，拒绝构建与切换",
                stage="building",
            )
        ignore_text = root_ignore.read_text(encoding="utf-8", errors="ignore")
        for required_pat in (".env", ".updater"):
            if required_pat not in ignore_text:
                raise UpdaterError(
                    f"目标版本 .dockerignore 未排除 '{required_pat}'，拒绝构建与切换",
                    stage="building",
                )

        dockerfile_path = worktree_dir / "Dockerfile"
        if not dockerfile_path.is_file():
            raise UpdaterError("目标版本缺少 Dockerfile，拒绝构建与切换", stage="building")
        df_text = dockerfile_path.read_text(encoding="utf-8", errors="ignore")
        if re.search(r"(?m)^\s*COPY\s+\.\s+\.", df_text):
            raise UpdaterError(
                "目标版本 Dockerfile 包含整目录通配 'COPY . .'，存在凭据打包风险，拒绝构建与切换",
                stage="building",
            )

        isolated, mount_err = self.check_mount_isolation(
            compose_dir=worktree_dir,
            check_running_container=False,
            allow_no_env_resolution=True,
        )
        if not isolated:
            raise UpdaterError(
                f"目标版本生产 Compose 配置未通过挂载隔离复核：{mount_err}",
                stage="building",
            )

    def health_summary(self) -> dict[str, Any]:
        isolated, err = self.check_mount_isolation()
        return {
            "status": "ok",
            "branch": self.branch,
            "mount_isolated": isolated,
            "mount_check_error": self._sanitize(err) if err else None,
        }

    def check_updates(self) -> dict[str, Any]:
        self.check_branch()
        isolated, mount_err = self.check_mount_isolation()
        if not isolated:
            raise UpdaterError(mount_err or "生产容器源码挂载未隔离", stage="preflight")

        head_res = self._git("rev-parse", "HEAD")
        if head_res.returncode != 0:
            raise UpdaterError(f"读取本地 HEAD 失败：{head_res.stderr}", stage="fetching")
        current_sha = validate_sha40(head_res.stdout.strip())

        fetch_res = self._git("fetch", "origin", self.branch, timeout=120.0)
        if fetch_res.returncode != 0:
            raise UpdaterError(
                f"拉取远端分支 origin/{self.branch} 失败：{self._sanitize(fetch_res.stderr or fetch_res.stdout)}",
                stage="fetching",
            )

        remote_res = self._git("rev-parse", f"origin/{self.branch}")
        if remote_res.returncode != 0:
            raise UpdaterError(f"读取远端提交失败：{remote_res.stderr}", stage="fetching")
        latest_sha = validate_sha40(remote_res.stdout.strip())

        commits: list[dict[str, str]] = []
        behind_count = 0
        if latest_sha != current_sha:
            cnt_res = self._git("rev-list", "--count", f"{current_sha}..{latest_sha}")
            if cnt_res.returncode == 0 and cnt_res.stdout.strip().isdigit():
                behind_count = int(cnt_res.stdout.strip())

            log_res = self._git(
                "log",
                f"{current_sha}..{latest_sha}",
                "-n",
                "20",
                "--format=%H%x1f%h%x1f%s%x1f%an%x1f%cI",
            )
            if log_res.returncode == 0:
                for line in log_res.stdout.splitlines():
                    parts = line.split("\x1f")
                    if len(parts) >= 5:
                        commits.append(
                            {
                                "sha": parts[0],
                                "short_sha": parts[1],
                                "subject": self._sanitize(parts[2]),
                                "author": parts[3],
                                "date": parts[4],
                            }
                        )

        return {
            "branch": self.branch,
            "current_sha": current_sha,
            "current_short_sha": current_sha[:8],
            "latest_sha": latest_sha,
            "latest_short_sha": latest_sha[:8],
            "update_available": latest_sha != current_sha and behind_count > 0,
            "behind_count": behind_count,
            "commits": commits,
            "mount_isolated": True,
        }

    def start_apply(
        self,
        *,
        job_id: str,
        expected_target_sha: str,
        triggered_by: str,
        run_sync: bool = False,
    ) -> dict[str, Any]:
        target_sha = validate_sha40(expected_target_sha)
        clean_job_id = re.sub(r"[^A-Za-z0-9._-]", "", (job_id or "").strip())
        if not clean_job_id:
            raise UpdaterError("缺少合法的 job_id", stage="preflight", status_code=400)

        self.lock_file.parent.mkdir(parents=True, exist_ok=True)
        lock_fd = open(self.lock_file, "a+", encoding="utf-8")
        try:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock_fd.close()
            raise UpdaterError("已有在线更新作业正在执行中，请勿并发触发", stage="preflight", status_code=409)

        # CR-C08：取得单飞锁后立即先持久化登记作业，再在后台线程执行 git 等慢操作，
        # 杜绝请求超时后宿主机慢 git 仍继续建单却在瞬间返回 404 的竞态窗口。
        try:
            job = self._update_job(
                clean_job_id,
                status="queued",
                failed_stage=None,
                branch=self.branch,
                from_sha="pending",
                to_sha=target_sha,
                triggered_by=triggered_by or "admin",
                started_at=_now_iso(),
                finished_at=None,
                current_step="更新作业已登记，准备前置检查",
                error=None,
                diagnostic_hint=None,
                log_tail="",
            )
        except Exception:
            try:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
            finally:
                lock_fd.close()
            raise

        if run_sync:
            self._run_apply_job(clean_job_id, target_sha, lock_fd)
            return self.get_job(clean_job_id) or job

        thread = threading.Thread(
            target=self._run_apply_job,
            args=(clean_job_id, target_sha, lock_fd),
            daemon=True,
        )
        self._active_thread = thread
        thread.start()
        return job

    def _collect_proxy_build_args(self) -> list[str]:
        args: list[str] = []
        for env_key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
            val = os.environ.get(env_key, "").strip()
            if val:
                args.extend(["--build-arg", f"{env_key}={val}"])
        return args

    def _verify_4point_health(self, target_sha: str) -> tuple[bool, str]:
        """CR-13：限时执行 4 项整站联合验收（容器运行+SHA、app直连healthy、web首页HTML、web反代healthy）。"""
        deadline = time.monotonic() + max(self.health_timeout_seconds, 1.0)
        last_reason = "等待服务就绪"

        while True:
            # 1. docker inspect telegram_app: Running == true 且 APP_GIT_SHA == target_sha
            insp = self._run(
                ["docker", "inspect", self.app_container_name],
                cwd=str(self.repo_dir),
                timeout=15.0,
            )
            check1_ok = False
            if insp.returncode != 0:
                last_reason = f"检查容器 {self.app_container_name} 失败：{self._sanitize(insp.stderr)}"
            else:
                try:
                    info = json.loads(insp.stdout or "[]")[0]
                    running = bool((info.get("State") or {}).get("Running"))
                    env_list = (info.get("Config") or {}).get("Env") or []
                    sha_env = ""
                    for item in env_list:
                        if isinstance(item, str) and item.startswith("APP_GIT_SHA="):
                            sha_env = item.split("=", 1)[1].strip().lower()
                            break
                    if not running:
                        last_reason = f"容器 {self.app_container_name} 尚未处于 Running 状态"
                    elif sha_env != target_sha.lower():
                        last_reason = (
                            f"容器 {self.app_container_name} 版本未切换到目标 SHA "
                            f"（期望 {target_sha[:8]}，实际 {sha_env[:8] or 'unknown'}）"
                        )
                    else:
                        check1_ok = True
                except Exception as exc:
                    last_reason = f"解析容器状态失败：{exc}"

            if check1_ok:
                # 2. 直连 app /health 返回 200 且 data.status == "healthy" (database=ok, redis=ok)
                s2, b2 = self._http_get(self.app_health_url, timeout=5.0)
                check2_ok = False
                if s2 != 200:
                    last_reason = f"后端直连 /health 返回 HTTP {s2}"
                else:
                    try:
                        d2 = (json.loads(b2) or {}).get("data") or {}
                        if (
                            d2.get("status") == "healthy"
                            and d2.get("database") == "ok"
                            and d2.get("redis") == "ok"
                        ):
                            check2_ok = True
                        else:
                            last_reason = f"后端健康状态非 healthy：{d2}"
                    except Exception as exc:
                        last_reason = f"后端 /health JSON 解析失败：{exc}"

                if check2_ok:
                    # 3. web / 返回 200 且包含有效 HTML
                    s3, b3 = self._http_get(self.web_home_url, timeout=5.0)
                    lower_b3 = (b3 or "").lower()
                    if s3 != 200 or ("<html" not in lower_b3 and "<!doctype html" not in lower_b3):
                        last_reason = f"前端首页校验失败（HTTP {s3}，非有效 HTML）"
                    else:
                        # 4. web /health 反代返回 200 且 data.status == "healthy"
                        s4, b4 = self._http_get(self.web_health_url, timeout=5.0)
                        if s4 != 200:
                            last_reason = f"前端反代 /health 返回 HTTP {s4}"
                        else:
                            try:
                                d4 = (json.loads(b4) or {}).get("data") or {}
                                if d4.get("status") == "healthy":
                                    return True, "4 项整站健康联合验收全部通过"
                                last_reason = f"前端反代 /health 状态非 healthy：{d4}"
                            except Exception as exc:
                                last_reason = f"前端反代 /health 解析失败：{exc}"

            if time.monotonic() >= deadline:
                return False, last_reason
            time.sleep(min(self.health_poll_interval_seconds, max(deadline - time.monotonic(), 0.05)))

    def _run_apply_job(self, job_id: str, target_sha: str, lock_fd) -> None:
        current_stage = "preflight"
        short_sha = target_sha[:8]
        app_staging_tag = f"telegram-assistant-app:staging-{short_sha}"
        web_staging_tag = f"telegram-assistant-web:staging-{short_sha}"
        tmp_worktree: Optional[Path] = None

        try:
            # 1. preflight（在登记作业后再执行 git rev-parse 等慢命令）
            current_stage = "preflight"
            head_res = self._git("rev-parse", "HEAD")
            from_sha = head_res.stdout.strip() if head_res.returncode == 0 else "unknown"
            self._update_job(
                job_id,
                status="preflight",
                from_sha=from_sha,
                current_step="校验分支、工作树与生产无源码挂载",
            )
            self.check_branch()
            self.check_working_tree_clean()
            isolated, mount_err = self.check_mount_isolation()
            if not isolated:
                raise UpdaterError(mount_err or "生产容器源码挂载未隔离", stage="preflight")

            # 2. fetching
            current_stage = "fetching"
            self._update_job(job_id, status="fetching", current_step=f"拉取 origin/{self.branch} 并校验快进")
            fetch_res = self._git("fetch", "origin", self.branch, timeout=120.0)
            self._append_log(job_id, fetch_res.stdout + "\n" + fetch_res.stderr)
            if fetch_res.returncode != 0:
                raise UpdaterError(f"git fetch 失败：{fetch_res.stderr or fetch_res.stdout}", stage="fetching")

            remote_res = self._git("rev-parse", f"origin/{self.branch}")
            if remote_res.returncode != 0:
                raise UpdaterError("无法解析远端分支最新提交", stage="fetching")
            actual_remote_sha = validate_sha40(remote_res.stdout.strip())
            if actual_remote_sha != target_sha:
                raise UpdaterError(
                    f"远端最新提交已变更为 {actual_remote_sha[:8]}（与确认的 {target_sha[:8]} 不一致），请重新检查更新",
                    stage="fetching",
                )

            anc_res = self._git("merge-base", "--is-ancestor", "HEAD", target_sha)
            if anc_res.returncode != 0:
                raise UpdaterError("当前提交无法快进到目标版本（非祖先关系），拒绝更新", stage="fetching")

            # 3. building（隔离临时 worktree + 暂存镜像 tag，失败绝对不触碰活目录、旧容器与 :latest 标签）
            current_stage = "building"
            self._update_job(job_id, status="building", current_step="在隔离纯净工作树中构建新版本镜像")
            tmp_root = Path(tempfile.mkdtemp(prefix="tg-updater-wt-"))
            tmp_worktree = tmp_root / "src"
            wt_add = self._git("worktree", "add", "--detach", str(tmp_worktree), target_sha, timeout=120.0)
            self._append_log(job_id, wt_add.stdout + "\n" + wt_add.stderr)
            if wt_add.returncode != 0:
                raise UpdaterError(f"创建临时隔离工作树失败：{wt_add.stderr or wt_add.stdout}", stage="building")

            # CR-C07：在构建与切换标签前，先用目标 worktree 实跑目标生产 Compose 挂载复核与构建防泄密检查
            self._verify_target_worktree_safety(tmp_worktree)

            build_time = _now_iso()
            proxy_args = self._collect_proxy_build_args()

            app_build_cmd = [
                "docker",
                "build",
                "-f",
                str(tmp_worktree / "Dockerfile"),
                "-t",
                app_staging_tag,
                "--build-arg",
                f"APP_GIT_SHA={target_sha}",
                "--build-arg",
                f"APP_BUILD_TIME={build_time}",
                *proxy_args,
                str(tmp_worktree),
            ]
            app_build_res = self._run(app_build_cmd, cwd=str(tmp_worktree), timeout=900.0)
            self._append_log(job_id, app_build_res.stdout + "\n" + app_build_res.stderr)
            if app_build_res.returncode != 0:
                self._run(["docker", "rmi", "-f", app_staging_tag], cwd=str(self.repo_dir), timeout=30.0)
                raise UpdaterError(
                    f"后端镜像构建失败（旧容器与旧版本保持运行未受影响）：{app_build_res.stderr or app_build_res.stdout}",
                    stage="building",
                )

            web_build_cmd = [
                "docker",
                "build",
                "-f",
                str(tmp_worktree / "web" / "Dockerfile"),
                "-t",
                web_staging_tag,
                *proxy_args,
                str(tmp_worktree / "web"),
            ]
            web_build_res = self._run(web_build_cmd, cwd=str(tmp_worktree), timeout=900.0)
            self._append_log(job_id, web_build_res.stdout + "\n" + web_build_res.stderr)
            if web_build_res.returncode != 0:
                self._run(
                    ["docker", "rmi", "-f", app_staging_tag, web_staging_tag],
                    cwd=str(self.repo_dir),
                    timeout=30.0,
                )
                raise UpdaterError(
                    f"前端镜像构建失败（已清理暂存镜像，宿主机工作目录、旧容器与旧版本均零变动）：{web_build_res.stderr or web_build_res.stdout}",
                    stage="building",
                )

            # 双镜像构建成功后立即移除临时 worktree
            self._cleanup_worktree(tmp_worktree)
            tmp_worktree = None

            # 4. switching
            current_stage = "switching"
            self._update_job(job_id, status="switching", current_step="切换镜像标签、快进工作树并重启 app/web 容器")
            for src_tag, dst_tag in (
                (app_staging_tag, APP_IMAGE_LATEST),
                (web_staging_tag, WEB_IMAGE_LATEST),
            ):
                tag_res = self._run(["docker", "tag", src_tag, dst_tag], cwd=str(self.repo_dir), timeout=30.0)
                if tag_res.returncode != 0:
                    raise UpdaterError(f"切换镜像标签 {dst_tag} 失败：{tag_res.stderr}", stage="switching")
            self._run(["docker", "rmi", "-f", app_staging_tag, web_staging_tag], cwd=str(self.repo_dir), timeout=30.0)

            merge_res = self._git("merge", "--ff-only", target_sha, timeout=60.0)
            self._append_log(job_id, merge_res.stdout + "\n" + merge_res.stderr)
            if merge_res.returncode != 0:
                raise UpdaterError(f"git merge --ff-only 失败：{merge_res.stderr or merge_res.stdout}", stage="switching")

            up_res = self._run(
                [
                    "docker",
                    "compose",
                    "-f",
                    COMPOSE_PROD_FILES[0],
                    "-f",
                    COMPOSE_PROD_FILES[1],
                    "up",
                    "-d",
                    "--no-deps",
                    "--no-build",
                    "app",
                    "web",
                ],
                cwd=str(self.repo_dir),
                timeout=180.0,
            )
            self._append_log(job_id, up_res.stdout + "\n" + up_res.stderr)
            if up_res.returncode != 0:
                raise UpdaterError(f"docker compose up 切换失败：{up_res.stderr or up_res.stdout}", stage="switching")

            # 5. health_checking（CR-13 4 项整站联合验收）
            current_stage = "health_checking"
            self._update_job(job_id, status="health_checking", current_step="执行 4 项整站健康联合验收")
            ok_health, health_msg = self._verify_4point_health(target_sha)
            if not ok_health:
                logs_res = self._run(
                    [
                        "docker",
                        "compose",
                        "-f",
                        COMPOSE_PROD_FILES[0],
                        "-f",
                        COMPOSE_PROD_FILES[1],
                        "logs",
                        "--tail=80",
                        "app",
                        "web",
                    ],
                    cwd=str(self.repo_dir),
                    timeout=30.0,
                )
                self._append_log(job_id, logs_res.stdout + "\n" + logs_res.stderr)
                raise UpdaterError(f"切换后整站健康验收失败：{health_msg}", stage="health_checking")

            self._update_job(
                job_id,
                status="succeeded",
                failed_stage=None,
                finished_at=_now_iso(),
                current_step="更新成功，4 项整站健康联合验收通过",
                error=None,
                diagnostic_hint=None,
            )
        except Exception as exc:
            failed_stage = exc.stage if isinstance(exc, UpdaterError) else current_stage
            hint = (
                "本次失败发生在切换前，旧容器与运行版本未受影响，排查后可直接重试。"
                if failed_stage in ("preflight", "fetching", "building")
                else "切换或启动验收异常（严禁自动降级数据库），请在宿主机执行："
                "cat .updater/state.json && docker compose -f docker-compose.yml -f docker-compose.prod.yml logs --tail=100 app web"
            )
            self._update_job(
                job_id,
                status="failed",
                failed_stage=failed_stage,
                finished_at=_now_iso(),
                current_step=f"失败（阶段：{failed_stage}）",
                error=str(exc),
                diagnostic_hint=hint,
            )
        finally:
            if tmp_worktree is not None:
                self._cleanup_worktree(tmp_worktree)
            try:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
            finally:
                lock_fd.close()

    def _cleanup_worktree(self, wt_path: Path) -> None:
        try:
            self._git("worktree", "remove", "--force", str(wt_path), timeout=30.0)
        except Exception:
            pass
        shutil.rmtree(wt_path.parent, ignore_errors=True)


def _make_handler(engine: HostUpdaterEngine):
    class UpdaterHTTPHandler(BaseHTTPRequestHandler):
        def address_string(self) -> str:
            if isinstance(self.client_address, tuple) and self.client_address:
                return str(self.client_address[0])
            return "unix-socket"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, data: dict[str, Any]) -> None:
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _require_auth(self) -> bool:
            if not engine.verify_token(self.headers.get("Authorization")):
                self._send_json(401, {"error": "Unauthorized"})
                return False
            return True

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0:
                return {}
            raw = self.rfile.read(min(length, 1024 * 1024))
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("JSON body must be an object")
            return parsed

        def do_GET(self) -> None:
            if not self._require_auth():
                return
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self._send_json(200, engine.health_summary())
                return
            if path == "/jobs/latest":
                self._send_json(200, {"job": engine.get_latest_job()})
                return
            if path == "/jobs/history":
                self._send_json(200, {"items": engine.get_history()})
                return
            if path.startswith("/jobs/"):
                job_id = path[len("/jobs/"):].strip("/")
                job = engine.get_job(job_id)
                if not job:
                    self._send_json(404, {"error": f"Job {job_id} not found"})
                    return
                self._send_json(200, {"job": job})
                return
            self._send_json(404, {"error": "Not found"})

        def do_POST(self) -> None:
            if not self._require_auth():
                return
            path = self.path.split("?", 1)[0]
            try:
                body = self._read_json_body()
            except Exception as exc:
                self._send_json(400, {"error": f"请求体 JSON 无效：{exc}"})
                return

            if path == "/check":
                try:
                    data = engine.check_updates()
                    self._send_json(200, data)
                except UpdaterError as exc:
                    self._send_json(exc.status_code, {"error": str(exc), "stage": exc.stage})
                except Exception as exc:
                    self._send_json(500, {"error": engine._sanitize(str(exc))})
                return

            if path == "/apply":
                try:
                    job = engine.start_apply(
                        job_id=str(body.get("job_id") or ""),
                        expected_target_sha=str(body.get("expected_target_sha") or ""),
                        triggered_by=str(body.get("triggered_by") or "admin"),
                    )
                    self._send_json(202, {"job": job})
                except (UpdaterError, ValueError) as exc:
                    code = exc.status_code if isinstance(exc, UpdaterError) else 400
                    self._send_json(code, {"error": str(exc)})
                except Exception as exc:
                    self._send_json(500, {"error": engine._sanitize(str(exc))})
                return

            self._send_json(404, {"error": "Not found"})

    return UpdaterHTTPHandler


class ThreadingUnixHTTPServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True

    def server_bind(self) -> None:
        super().server_bind()
        self.server_name = "updater.local"
        self.server_port = 0


class ThreadingTCPHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def create_updater_server(
    engine: HostUpdaterEngine,
    *,
    socket_path: Optional[Path] = None,
    listen_http: Optional[str] = None,
    allow_insecure_test_http: bool = False,
):
    handler = _make_handler(engine)
    if listen_http:
        if not allow_insecure_test_http:
            raise ValueError("生产模式仅允许 Unix Domain Socket；仅测试模式允许 --allow-insecure-test-http")
        host, port_str = listen_http.rsplit(":", 1)
        if host not in ("127.0.0.1", "localhost"):
            raise ValueError("测试 HTTP 模式仅允许绑定回环地址 127.0.0.1")
        return ThreadingTCPHTTPServer((host, int(port_str)), handler)

    if socket_path is None:
        raise ValueError("必须指定 Unix Socket 路径")
    sock = Path(socket_path)
    sock.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(sock.parent, 0o750)
    if sock.exists():
        sock.unlink()
    server = ThreadingUnixHTTPServer(str(sock), handler)
    os.chmod(sock, 0o660)
    return server


def main() -> int:
    parser = argparse.ArgumentParser(description="Telegram Assistant Host Updater Service")
    parser.add_argument("--repo-dir", default=os.environ.get("UPDATER_REPO_DIR", "."))
    parser.add_argument("--branch", default=os.environ.get("SYSTEM_UPDATE_BRANCH", "main"))
    parser.add_argument("--token", default=os.environ.get("SYSTEM_UPDATE_TOKEN", ""))
    parser.add_argument(
        "--socket",
        default=os.environ.get("UPDATER_SOCKET_PATH", ".updater/updater.sock"),
    )
    parser.add_argument("--listen-http", default="")
    parser.add_argument("--allow-insecure-test-http", action="store_true")
    parser.add_argument("--app-health-url", default=os.environ.get("UPDATER_APP_HEALTH_URL", "http://127.0.0.1:13000/health"))
    parser.add_argument("--web-home-url", default=os.environ.get("UPDATER_WEB_HOME_URL", "http://127.0.0.1:18080/"))
    parser.add_argument("--web-health-url", default=os.environ.get("UPDATER_WEB_HEALTH_URL", "http://127.0.0.1:18080/health"))
    parser.add_argument("--health-timeout", type=float, default=90.0)
    args = parser.parse_args()

    if len((args.token or "").strip()) < 24 and not args.allow_insecure_test_http:
        print("ERROR: SYSTEM_UPDATE_TOKEN 长度至少需要 24 个字符", file=sys.stderr)
        return 2

    repo_dir = Path(args.repo_dir).resolve()
    updater_dir = repo_dir / ".updater"
    updater_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(updater_dir, 0o750)

    sock_path = Path(args.socket)
    if not sock_path.is_absolute():
        sock_path = repo_dir / sock_path

    engine = HostUpdaterEngine(
        repo_dir=repo_dir,
        branch=args.branch,
        token=args.token.strip(),
        state_file=updater_dir / "state.json",
        lock_file=updater_dir / "updater.lock",
        app_health_url=args.app_health_url,
        web_home_url=args.web_home_url,
        web_health_url=args.web_health_url,
        health_timeout_seconds=args.health_timeout,
    )
    server = create_updater_server(
        engine,
        socket_path=sock_path if not args.listen_http else None,
        listen_http=args.listen_http or None,
        allow_insecure_test_http=args.allow_insecure_test_http,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
