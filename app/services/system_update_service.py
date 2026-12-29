from __future__ import annotations

import asyncio
import secrets
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.security import is_system_update_allowed_user
from app.core.version import (
    HEX40_PATTERN,
    SEMVER_TAG_PATTERN,
    get_app_git_sha,
    get_raw_app_version,
    get_version_info,
    is_exact_semver_tag,
)
from app.models.admin_user import AdminUser
from app.services.maintenance_state import MaintenanceState, maintenance_gate

PRE_SWITCH_FAILED_STAGES = frozenset({"preflight", "fetching", "building"})
ACTIVE_UPDATER_STATUSES = frozenset(
    {"queued", "preflight", "fetching", "building", "switching", "health_checking"}
)
VALID_UPDATE_CHANNELS = frozenset({"tag", "branch"})


def _resolve_container_channel(cfg: Any) -> str:
    raw = str(getattr(cfg, "SYSTEM_UPDATE_CHANNEL", "tag") or "tag").strip().lower()
    return raw if raw in VALID_UPDATE_CHANNELS else "tag"


def _classify_updater_protocol(
    health_payload: Optional[dict[str, Any]],
    container_channel: str,
) -> dict[str, Any]:
    """
    CR-P03：三态区分宿主机更新器协议（不可达 / 旧协议缺合法 channel / 合法新通道）：
    - 不可达：updater_channel=None, updater_legacy_protocol=False, channel=container_channel
    - 旧协议（缺合法 channel）：明确标为 legacy_branch（绝不误填默认 tag）；
      若容器为 tag 则标 channel_mismatch=True 并在 /check 与 /apply 双端拦截；
      若容器为 branch 则向后兼容放行并附升级建议。
    - 新通道：以宿主机 channel 为权威，若与容器通道不一致则标 channel_mismatch=True。
    """
    if health_payload is None:
        return {
            "channel": container_channel,
            "updater_channel": None,
            "updater_legacy_protocol": False,
            "channel_mismatch": False,
            "channel_mismatch_warning": None,
        }

    raw_ch = health_payload.get("channel")
    normalized_ch = raw_ch.strip().lower() if isinstance(raw_ch, str) else ""
    if normalized_ch not in VALID_UPDATE_CHANNELS:
        if container_channel == "tag":
            warning = (
                "检测到宿主机更新器仍为旧版本（仅支持分支模式，尚未切换到双通道协议），"
                "为防止误放行未打标提交，默认稳定版（tag）通道已拦截检查与更新。"
                "请在宿主机执行：sudo systemctl restart telegram-updater.service"
            )
            return {
                "channel": "legacy_branch",
                "updater_channel": None,
                "updater_legacy_protocol": True,
                "channel_mismatch": True,
                "channel_mismatch_warning": warning,
            }
        warning = (
            "检测到宿主机更新器仍为旧版本（兼容分支模式），建议尽快在宿主机执行 "
            "sudo systemctl restart telegram-updater.service 以启用双通道版本管理"
        )
        return {
            "channel": "legacy_branch",
            "updater_channel": None,
            "updater_legacy_protocol": True,
            "channel_mismatch": False,
            "channel_mismatch_warning": warning,
        }

    if normalized_ch != container_channel:
        warning = (
            f"容器更新通道（{container_channel}）与宿主机更新器通道（{normalized_ch}）不一致。"
            "请先统一项目根目录 .env 中的 SYSTEM_UPDATE_CHANNEL，并在宿主机执行："
            "sudo systemctl restart telegram-updater.service && "
            "docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-deps --no-build app"
        )
        return {
            "channel": normalized_ch,
            "updater_channel": normalized_ch,
            "updater_legacy_protocol": False,
            "channel_mismatch": True,
            "channel_mismatch_warning": warning,
        }

    return {
        "channel": normalized_ch,
        "updater_channel": normalized_ch,
        "updater_legacy_protocol": False,
        "channel_mismatch": False,
        "channel_mismatch_warning": None,
    }


def _pick_aligned_current_version(
    *,
    container_sha: str,
    container_version: str,
    raw_container_version: str,
    health_payload: Optional[dict[str, Any]],
) -> str:
    """RSK-07：仅在宿主机可达且 HEAD SHA 与容器精确一致、且容器无精确正式版 APP_VERSION 时补齐宿主机版本。"""
    if not health_payload:
        return container_version
    if is_exact_semver_tag(raw_container_version):
        return container_version
    head_sha = str(health_payload.get("head_sha") or "").strip().lower()
    head_ver = str(health_payload.get("head_version") or "").strip()
    c_sha = (container_sha or "").strip().lower()
    if (
        not head_sha
        or not HEX40_PATTERN.fullmatch(head_sha)
        or c_sha != head_sha
        or not head_ver
        or head_ver.lower() == "unknown"
    ):
        return container_version
    if is_exact_semver_tag(head_ver):
        return head_ver
    if "-dev+" in head_ver and "-dev+" not in raw_container_version:
        return head_ver
    if not raw_container_version and not ("-dev+" in container_version and head_ver.startswith("dev+")):
        return head_ver
    return container_version


def _fallback_version_from_sha(sha: str) -> str:
    cleaned = (sha or "").strip().lower()
    if HEX40_PATTERN.fullmatch(cleaned):
        return f"dev+{cleaned[:8]}"
    return "unknown"


class UpdaterRequestError(RuntimeError):
    """宿主机更新器调用异常，区分明确拒单与通信未知。"""

    def __init__(self, message: str, *, kind: str = "unknown", status_code: Optional[int] = None):
        super().__init__(message)
        self.kind = kind  # "rejected" | "unreachable" | "unknown"
        self.status_code = status_code


class SystemUpdateService:
    """
    R09 / CR-11 / CR-12 在线更新编排服务：
    - 生产默认通过受限 Unix Domain Socket + Bearer Token 调用宿主机 updater；
    - 仅本地隔离测试/Mock 显式配置 SYSTEM_UPDATE_URL 时走 HTTP；
    - 严格维护原子排空、cancel-drain 与 submitting_apply 互斥、未知态 Fail-Closed 阻断与新旧实例启动区分。
    """

    def __init__(self) -> None:
        self._drain_tasks: dict[str, asyncio.Task] = {}
        self._watch_tasks: dict[str, asyncio.Task] = {}
        self._drain_to_job: dict[str, str] = {}
        self._drain_records: dict[str, dict[str, Any]] = {}
        self.poll_interval_seconds: float = 2.0
        self.drain_poll_interval_seconds: float = 0.2

    def _build_client(self, *, timeout: float = 10.0) -> tuple[httpx.AsyncClient, dict[str, str]]:
        cfg = get_settings()
        headers = {
            "Authorization": f"Bearer {cfg.SYSTEM_UPDATE_TOKEN}",
            "Content-Type": "application/json",
        }
        if cfg.SYSTEM_UPDATE_URL and cfg.SYSTEM_UPDATE_URL.strip():
            base_url = cfg.SYSTEM_UPDATE_URL.strip().rstrip("/")
            client = httpx.AsyncClient(base_url=base_url, timeout=timeout, trust_env=False)
        else:
            transport = httpx.AsyncHTTPTransport(uds=cfg.SYSTEM_UPDATE_SOCKET_PATH)
            client = httpx.AsyncClient(
                transport=transport,
                base_url="http://updater.local",
                timeout=timeout,
                trust_env=False,
            )
        return client, headers

    def is_configured(self) -> bool:
        cfg = get_settings()
        has_endpoint = bool((cfg.SYSTEM_UPDATE_URL or "").strip() or (cfg.SYSTEM_UPDATE_SOCKET_PATH or "").strip())
        return bool(cfg.SYSTEM_UPDATE_ENABLED and len((cfg.SYSTEM_UPDATE_TOKEN or "").strip()) >= 8 and has_endpoint)

    async def _request_updater(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        client, headers = self._build_client(timeout=timeout)
        try:
            async with client:
                resp = await client.request(method, path, json=json_body, headers=headers)
        except (httpx.ConnectError, FileNotFoundError, ConnectionRefusedError, OSError) as exc:
            raise UpdaterRequestError(
                f"无法连接宿主机更新器：{exc}", kind="unreachable"
            ) from exc
        except (httpx.TimeoutException, httpx.RemoteProtocolError, httpx.ReadError, httpx.WriteError) as exc:
            raise UpdaterRequestError(
                f"与宿主机更新器通信超时或中断：{exc}", kind="unknown"
            ) from exc
        except httpx.HTTPError as exc:
            raise UpdaterRequestError(
                f"调用宿主机更新器发生网络异常：{exc}", kind="unknown"
            ) from exc

        try:
            payload = resp.json()
        except Exception:
            payload = {}

        if resp.status_code in (200, 202):
            return payload if isinstance(payload, dict) else {"data": payload}

        msg = (
            payload.get("error")
            or payload.get("message")
            or f"更新器返回 HTTP {resp.status_code}"
        )
        if 400 <= resp.status_code < 500:
            raise UpdaterRequestError(str(msg), kind="rejected", status_code=resp.status_code)
        raise UpdaterRequestError(str(msg), kind="unknown", status_code=resp.status_code)

    async def reconcile_startup_maintenance(self) -> None:
        """
        CR-12 & Round 4 Review 残余风险 #2：应用启动时先于 worker/scheduler 核查更新器状态。
        - 未启用更新功能：直接 idle，零额外网络调用；
        - 已启用更新功能：限时 2s 查 updater GET /jobs/latest：
          1. 通信超时/失败 -> Fail-Closed 保持 update_unknown；
          2. 存在活跃切换/健康检查作业且 current_sha == to_sha -> 新容器，直接 idle（不互等！）；
          3. 存在任意活跃作业（含 building/switching）且 current_sha != to_sha -> 旧容器异常重启，保持 update_unknown 并持续对账；
          4. 切换/健康阶段失败 -> 保持 update_unknown 等待人工诊断复位；
          5. 无作业、已成功或切换前失败 -> idle。
        """
        cfg = get_settings()
        if not cfg.SYSTEM_UPDATE_ENABLED:
            return

        current_sha = get_app_git_sha()
        try:
            payload = await self._request_updater("GET", "/jobs/latest", timeout=2.0)
        except UpdaterRequestError as exc:
            logger.warning(f"Startup updater reconciliation failed ({exc.kind}): {exc}")
            await maintenance_gate.mark_unknown(
                reason=f"启动时无法核验宿主机更新器状态（{exc}），已按安全策略保持维护阻断"
            )
            return

        latest = payload.get("job") if isinstance(payload, dict) else None
        if not latest or not isinstance(latest, dict):
            return

        status = str(latest.get("status") or "")
        failed_stage = latest.get("failed_stage")
        to_sha = str(latest.get("to_sha") or "")
        job_id = str(latest.get("job_id") or "")

        if status == "succeeded":
            return
        if status == "failed" and failed_stage in PRE_SWITCH_FAILED_STAGES:
            return

        if status in ACTIVE_UPDATER_STATUSES:
            if status in ("switching", "health_checking") and to_sha and current_sha == to_sha:
                logger.info(
                    f"Startup detected new container matching target SHA {to_sha[:8]}; starting in idle"
                )
                return
            await maintenance_gate.mark_unknown(
                job_id=job_id or None,
                expected_target_sha=to_sha or None,
                reason=f"检测到未完成的更新作业 {job_id}（阶段：{status}），当前实例保持维护阻断并自动对账",
            )
            if job_id:
                self._ensure_watch_task(job_id, to_sha)
            return

        # 其余终态失败（switching / health_checking / 未知阶段）
        await maintenance_gate.mark_unknown(
            job_id=job_id or None,
            expected_target_sha=to_sha or None,
            reason=f"上次更新作业 {job_id} 在切换或健康验收阶段失败（{failed_stage or 'unknown'}），请检查宿主机日志后人工复位",
        )

    async def get_status(
        self,
        db: AsyncSession,
        current_user: AdminUser,
    ) -> dict[str, Any]:
        cfg = get_settings()
        ver = get_version_info()
        raw_container_ver = get_raw_app_version()
        container_channel = _resolve_container_channel(cfg)
        can_update = is_system_update_allowed_user(current_user)
        in_flight = await maintenance_gate.get_full_in_flight(db)
        configured = self.is_configured()

        updater_reachable = False
        health_payload: Optional[dict[str, Any]] = None
        mount_isolated: Optional[bool] = None
        mount_check_error: Optional[str] = None
        latest_job: Optional[dict[str, Any]] = None
        diagnostic_hint: Optional[str] = None

        if configured:
            try:
                res = await self._request_updater("GET", "/health", timeout=2.0)
                updater_reachable = True
                health_payload = res if isinstance(res, dict) else {}
                mount_isolated = health_payload.get("mount_isolated")
                mount_check_error = health_payload.get("mount_check_error")
            except UpdaterRequestError as exc:
                updater_reachable = False
                mount_check_error = str(exc)

            if can_update and updater_reachable:
                try:
                    lat = await self._request_updater("GET", "/jobs/latest", timeout=2.0)
                    latest_job = lat.get("job") if isinstance(lat, dict) else None
                    if isinstance(latest_job, dict):
                        diagnostic_hint = latest_job.get("diagnostic_hint")
                except UpdaterRequestError:
                    latest_job = None

        proto = _classify_updater_protocol(health_payload if updater_reachable else None, container_channel)
        current_version = _pick_aligned_current_version(
            container_sha=ver["current_sha"],
            container_version=ver["current_version"],
            raw_container_version=raw_container_ver,
            health_payload=health_payload if updater_reachable else None,
        )

        return {
            "enabled": bool(cfg.SYSTEM_UPDATE_ENABLED),
            "configured": configured,
            "can_update": can_update,
            "current_version": current_version,
            "current_sha": ver["current_sha"],
            "current_short_sha": ver["current_short_sha"],
            "build_time": ver["build_time"],
            "channel": proto["channel"],
            "container_channel": container_channel,
            "updater_channel": proto["updater_channel"],
            "updater_legacy_protocol": proto["updater_legacy_protocol"],
            "channel_mismatch": proto["channel_mismatch"],
            "channel_mismatch_warning": proto["channel_mismatch_warning"] if can_update else None,
            "branch": cfg.SYSTEM_UPDATE_BRANCH,
            "drain_timeout_seconds": int(getattr(cfg, "SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS", 60)),
            "maintenance_state": maintenance_gate.state,
            "maintenance_reason": maintenance_gate.reason,
            "active_job_id": maintenance_gate.active_job_id or maintenance_gate.drain_id,
            "in_flight_counts": in_flight,
            "updater_reachable": updater_reachable,
            "mount_isolated": mount_isolated,
            "mount_check_error": mount_check_error if can_update else None,
            "latest_job": latest_job if can_update else None,
            "diagnostic_hint": diagnostic_hint if can_update else None,
        }

    async def check_updates(self) -> dict[str, Any]:
        if not self.is_configured():
            raise UpdaterRequestError("系统在线更新功能未启用或未完整配置", kind="rejected")

        cfg = get_settings()
        container_channel = _resolve_container_channel(cfg)
        health_payload = await self._request_updater("GET", "/health", timeout=2.0)
        proto = _classify_updater_protocol(
            health_payload if isinstance(health_payload, dict) else {},
            container_channel,
        )

        # CR-P03：默认 tag 通道下遇到旧更新器或宿主机 branch 通道时，直接 Fail-Closed 拦截（绝不透传未打标分支更新）
        if container_channel == "tag" and (
            proto["updater_legacy_protocol"] or proto["updater_channel"] != "tag"
        ):
            ver = get_version_info()
            blocked = proto["channel_mismatch_warning"] or "容器与宿主机更新通道不一致，已拦截更新检查"
            return {
                "channel": proto["channel"],
                "branch": str((health_payload or {}).get("branch") or cfg.SYSTEM_UPDATE_BRANCH),
                "current_sha": ver["current_sha"],
                "current_short_sha": ver["current_short_sha"],
                "current_version": ver["current_version"],
                "latest_sha": ver["current_sha"],
                "latest_short_sha": ver["current_short_sha"],
                "latest_version": ver["current_version"],
                "target_tag": None,
                "update_available": False,
                "behind_count": 0,
                "commits": [],
                "release_notes": [],
                "release_notes_truncated": False,
                "warning": blocked,
                "blocked_reason": blocked,
                "mount_isolated": bool((health_payload or {}).get("mount_isolated", False)),
                "updater_legacy_protocol": bool(proto["updater_legacy_protocol"]),
            }

        # 统一 /check 超时预算（宿主机两次 fetch 各 20s，后端 45s）
        res = await self._request_updater("POST", "/check", timeout=45.0)
        result = dict(res) if isinstance(res, dict) else {}

        if proto["updater_legacy_protocol"]:
            # container_channel == "branch" 显式兼容旧版无 channel 宿主机更新器
            cur_sha = str(result.get("current_sha") or get_app_git_sha())
            lat_sha = str(result.get("latest_sha") or cur_sha)
            result["channel"] = "legacy_branch"
            result.setdefault("current_version", _fallback_version_from_sha(cur_sha))
            result.setdefault("latest_version", _fallback_version_from_sha(lat_sha))
            result["target_tag"] = None
            result.setdefault("release_notes", [])
            result.setdefault("release_notes_truncated", False)
            result.setdefault("blocked_reason", None)
            existing_warn = result.get("warning")
            legacy_warn = proto["channel_mismatch_warning"]
            result["warning"] = (
                f"{existing_warn}；{legacy_warn}" if existing_warn and legacy_warn else (existing_warn or legacy_warn)
            )
            result["updater_legacy_protocol"] = True
            return result

        result.setdefault("channel", proto["channel"])
        result.setdefault("current_version", _fallback_version_from_sha(str(result.get("current_sha") or "")))
        result.setdefault("latest_version", _fallback_version_from_sha(str(result.get("latest_sha") or "")))
        result.setdefault("target_tag", None)
        result.setdefault("release_notes", [])
        result.setdefault("release_notes_truncated", False)
        result.setdefault("blocked_reason", None)
        result["updater_legacy_protocol"] = False

        if proto["channel_mismatch"] and proto["channel_mismatch_warning"]:
            existing_warn = result.get("warning")
            mismatch_warn = proto["channel_mismatch_warning"]
            result["warning"] = (
                f"{existing_warn}；{mismatch_warn}" if existing_warn else mismatch_warn
            )
        else:
            result.setdefault("warning", None)
        return result

    async def _verify_updater_channel_for_apply(self, container_channel: str) -> dict[str, Any]:
        health_payload = await self._request_updater("GET", "/health", timeout=2.0)
        proto = _classify_updater_protocol(
            health_payload if isinstance(health_payload, dict) else {},
            container_channel,
        )
        if proto["updater_legacy_protocol"]:
            if container_channel == "tag":
                raise UpdaterRequestError(
                    proto["channel_mismatch_warning"]
                    or "宿主机更新器仍为旧版本，默认稳定版通道拒绝直接更新，请先重启宿主机更新器",
                    kind="rejected",
                    status_code=400,
                )
            return proto
        if proto["channel_mismatch"]:
            raise UpdaterRequestError(
                proto["channel_mismatch_warning"]
                or "容器与宿主机更新通道不一致，请先统一 .env 并重启宿主机更新器与重建 app 容器",
                kind="rejected",
                status_code=400,
            )
        return proto

    async def get_history(self) -> list[dict[str, Any]]:
        if not self.is_configured():
            raise UpdaterRequestError("系统在线更新功能未启用或未完整配置", kind="rejected")
        res = await self._request_updater("GET", "/jobs/history", timeout=5.0)
        items = res.get("items") if isinstance(res, dict) else []
        return list(items) if isinstance(items, list) else []

    async def get_job(self, job_id: str) -> dict[str, Any]:
        if not self.is_configured():
            raise UpdaterRequestError("系统在线更新功能未启用或未完整配置", kind="rejected")
        # 若调用方查询的是排空期 drain_id，则优先映射至已转交的真实 job_id 或返回内存排空状态
        mapped = self._drain_to_job.get(job_id)
        if mapped:
            job = await self._request_updater("GET", f"/jobs/{mapped}", timeout=5.0)
            if isinstance(job, dict) and "job" in job:
                result = dict(job["job"])
                result["drain_id"] = job_id
                return result
            return job
        if job_id in self._drain_records:
            return dict(self._drain_records[job_id])
        res = await self._request_updater("GET", f"/jobs/{job_id}", timeout=5.0)
        return res.get("job", res) if isinstance(res, dict) else {}

    async def apply_update(
        self,
        db: AsyncSession,
        current_user: AdminUser,
        *,
        expected_target_sha: str,
        wait_for_drain: bool,
        db_factory,
        expected_target_tag: Optional[str] = None,
    ) -> dict[str, Any]:
        cfg = get_settings()
        if not self.is_configured():
            raise UpdaterRequestError("系统在线更新功能未启用或未完整配置", kind="rejected")

        container_channel = _resolve_container_channel(cfg)
        normalized_tag: Optional[str] = None
        if container_channel == "tag":
            raw_tag = (expected_target_tag or "").strip()
            if not raw_tag or not SEMVER_TAG_PATTERN.fullmatch(raw_tag):
                raise UpdaterRequestError(
                    "稳定版通道（tag）更新必须指定合法的正式版目标标签（vX.Y.Z），请刷新页面重新检查更新",
                    kind="rejected",
                    status_code=400,
                )
            normalized_tag = raw_tag
        elif expected_target_tag is not None:
            raw_tag = expected_target_tag.strip()
            if raw_tag:
                raise UpdaterRequestError(
                    "当前处于开发分支通道（branch），拒绝携带正式版目标标签的跨通道请求，请刷新页面重新检查更新",
                    kind="rejected",
                    status_code=400,
                )
            normalized_tag = None

        target_sha = expected_target_sha.strip().lower()
        current_sha = get_app_git_sha().lower()
        if current_sha == target_sha:
            raise UpdaterRequestError("当前已是目标版本，无需重复更新", kind="rejected")

        drain_id = f"drain_{secrets.token_hex(6)}"
        # CR-11 / CR-C08：无论在途是否为 0，均先在锁内原子关门（draining），再清点全部内存计数与 DB 活跃记录；
        # 若清点阶段发生任何异常，立即按 drain_id 恢复 idle 并记录可见错误，严禁永久卡死在 draining。
        ok, err_msg, _ = await maintenance_gate.begin_drain(
            drain_id=drain_id,
            expected_target_sha=target_sha,
            reason="正在核对并排空在途任务以准备在线更新",
        )
        if not ok:
            raise UpdaterRequestError(err_msg, kind="rejected")

        try:
            in_flight = await maintenance_gate.get_full_in_flight(db)
        except Exception as exc:
            await maintenance_gate.abort_drain_to_idle(drain_id=drain_id)
            now_iso = datetime.now(timezone.utc).isoformat()
            self._drain_records[drain_id] = {
                "job_id": drain_id,
                "status": "failed",
                "failed_stage": "preflight",
                "channel": container_channel,
                "branch": cfg.SYSTEM_UPDATE_BRANCH,
                "from_sha": get_app_git_sha(),
                "to_sha": target_sha,
                "target_tag": normalized_tag,
                "triggered_by": current_user.username,
                "started_at": now_iso,
                "finished_at": now_iso,
                "current_step": "清点在途任务异常，已自动恢复正常调度",
                "error": f"清点在途任务失败：{exc}",
                "in_flight_counts": maintenance_gate.get_memory_counts(),
                "log_tail": "",
            }
            raise UpdaterRequestError(f"清点在途任务失败，已恢复正常调度：{exc}", kind="rejected") from exc

        if in_flight["total"] > 0 and not wait_for_drain:
            await maintenance_gate.abort_drain_to_idle(drain_id=drain_id)
            return {
                "requires_drain_confirm": True,
                "accepted": False,
                "in_flight_counts": in_flight,
                "message": (
                    f"当前仍有 {in_flight['total']} 个在途发送/任务/剧本正在执行，"
                    "请确认是否进入维护排空（等待自然完成后再切换，绝不强杀）"
                ),
            }

        # CR-P03：在进入排空等待或正式提交前核验宿主机协议与通道一致性，避免通道不匹配/旧更新器绕过或空等排空
        try:
            proto = await self._verify_updater_channel_for_apply(container_channel)
        except UpdaterRequestError:
            await maintenance_gate.abort_drain_to_idle(drain_id=drain_id)
            raise

        now_iso = datetime.now(timezone.utc).isoformat()
        self._drain_records[drain_id] = {
            "job_id": drain_id,
            "status": "draining",
            "failed_stage": None,
            "channel": proto["channel"],
            "branch": cfg.SYSTEM_UPDATE_BRANCH,
            "from_sha": get_app_git_sha(),
            "to_sha": target_sha,
            "from_version": get_version_info()["current_version"],
            "to_version": normalized_tag or _fallback_version_from_sha(target_sha),
            "target_tag": normalized_tag,
            "triggered_by": current_user.username,
            "started_at": now_iso,
            "finished_at": None,
            "current_step": "等待在途任务排空",
            "error": None,
            "in_flight_counts": in_flight,
            "log_tail": "",
        }

        if in_flight["total"] == 0:
            # 零在途快路径：门已关闭，立即原子转 submitting_apply 并提交更新器
            return await self._submit_to_updater(
                drain_id=drain_id,
                expected_target_sha=target_sha,
                expected_target_tag=normalized_tag,
                triggered_by=current_user.username,
            )

        # 有在途且用户已确认 wait_for_drain=True：启动异步排空协程
        task = asyncio.create_task(
            self._drain_and_submit_worker(
                drain_id=drain_id,
                expected_target_sha=target_sha,
                expected_target_tag=normalized_tag,
                triggered_by=current_user.username,
                timeout_seconds=float(cfg.SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS),
                db_factory=db_factory,
            )
        )
        self._drain_tasks[drain_id] = task
        task.add_done_callback(lambda _t, did=drain_id: self._drain_tasks.pop(did, None))
        return {
            "requires_drain_confirm": False,
            "accepted": True,
            "status": "draining",
            "drain_id": drain_id,
            "job_id": drain_id,
            "in_flight_counts": in_flight,
            "message": "已进入维护排空模式，等待在途任务完成后自动开始构建与更新",
        }

    async def cancel_drain(self) -> tuple[bool, str]:
        """CR-12：与 draining -> submitting_apply 持同一锁互斥；已提交或未知态禁止取消。"""
        current_drain_id = maintenance_gate.drain_id
        cancelled = await maintenance_gate.abort_drain_to_idle()
        if not cancelled:
            return (
                False,
                f"当前状态为 {maintenance_gate.state}，仅维护排空阶段（draining）允许取消",
            )
        if current_drain_id and current_drain_id in self._drain_records:
            rec = self._drain_records[current_drain_id]
            rec["status"] = "cancelled"
            rec["finished_at"] = datetime.now(timezone.utc).isoformat()
            rec["current_step"] = "管理员已取消维护排空"
        return True, "已取消维护排空并恢复正常调度（原在途任务不受影响）"

    async def reset_maintenance(self, *, confirm: bool) -> tuple[bool, str]:
        if not confirm:
            return False, "人工解除未知阻断状态必须显式传入 confirm=true"
        ok, msg = await maintenance_gate.reset_unknown_to_idle()
        if ok:
            # CR-C08：人工复位递增代次并废止全部旧观察者，避免旧轮询回包覆写新排空/新作业状态
            old_watchers = list(self._watch_tasks.values())
            for t in old_watchers:
                if not t.done():
                    t.cancel()
            if old_watchers:
                await asyncio.gather(*old_watchers, return_exceptions=True)
            self._watch_tasks.clear()
        return ok, msg

    async def _drain_and_submit_worker(
        self,
        *,
        drain_id: str,
        expected_target_sha: str,
        expected_target_tag: Optional[str],
        triggered_by: str,
        timeout_seconds: float,
        db_factory,
    ) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(timeout_seconds, 0.1)

        try:
            while True:
                if (
                    maintenance_gate.state != MaintenanceState.DRAINING
                    or maintenance_gate.drain_id != drain_id
                ):
                    return

                async with db_factory() as db:
                    in_flight = await maintenance_gate.get_full_in_flight(db)

                if drain_id in self._drain_records:
                    self._drain_records[drain_id]["in_flight_counts"] = in_flight

                if in_flight["total"] == 0:
                    # CR-C01：慢路径排空完成后提交前复核容器/宿主机通道与协议一致性，防排空期间切通道或退回旧协议
                    current_channel = _resolve_container_channel(get_settings())
                    try:
                        if current_channel == "branch" and expected_target_tag:
                            raise UpdaterRequestError(
                                "当前处于开发分支通道（branch），拒绝提交携带正式版目标标签的跨通道请求，请刷新页面重新检查更新",
                                kind="rejected",
                                status_code=400,
                            )
                        if current_channel == "tag" and not expected_target_tag:
                            raise UpdaterRequestError(
                                "当前处于稳定版通道（tag），拒绝提交缺少正式版目标标签的更新请求，请刷新页面重新检查更新",
                                kind="rejected",
                                status_code=400,
                            )
                        await self._verify_updater_channel_for_apply(current_channel)
                    except UpdaterRequestError as exc:
                        aborted = await maintenance_gate.abort_drain_to_idle(drain_id=drain_id)
                        if drain_id in self._drain_records:
                            rec = self._drain_records[drain_id]
                            rec["status"] = "failed"
                            rec["failed_stage"] = "preflight"
                            rec["finished_at"] = datetime.now(timezone.utc).isoformat()
                            rec["current_step"] = "排空后复核更新通道/协议失败，已恢复正常调度"
                            rec["error"] = str(exc)
                        logger.warning(
                            f"Drain {drain_id} channel/protocol re-verify failed before submit (aborted={aborted}): {exc}"
                        )
                        return

                    try:
                        await self._submit_to_updater(
                            drain_id=drain_id,
                            expected_target_sha=expected_target_sha,
                            expected_target_tag=expected_target_tag,
                            triggered_by=triggered_by,
                        )
                    except Exception as exc:
                        logger.warning(f"Drain {drain_id} submit failed: {exc}")
                    return

                if loop.time() >= deadline:
                    aborted = await maintenance_gate.abort_drain_to_idle(drain_id=drain_id)
                    if aborted and drain_id in self._drain_records:
                        rec = self._drain_records[drain_id]
                        rec["status"] = "failed"
                        rec["failed_stage"] = "preflight"
                        rec["finished_at"] = datetime.now(timezone.utc).isoformat()
                        rec["error"] = f"等待在途任务排空超时（>{timeout_seconds:.0f}s），已自动恢复调度，原在途任务未被中断"
                    logger.warning(f"Drain {drain_id} timed out; restored idle without killing tasks")
                    return

                await maintenance_gate.wait_memory_zero_step(
                    timeout=min(self.drain_poll_interval_seconds, max(deadline - loop.time(), 0.01))
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # CR-C08：排空清点期间发生 DB/未知异常须立即按 drain_id 恢复 idle 并留存可见错误，禁止永久卡死 draining
            aborted = await maintenance_gate.abort_drain_to_idle(drain_id=drain_id)
            if drain_id in self._drain_records:
                rec = self._drain_records[drain_id]
                rec["status"] = "failed"
                rec["failed_stage"] = "preflight"
                rec["finished_at"] = datetime.now(timezone.utc).isoformat()
                rec["current_step"] = "维护排空清点异常，已自动恢复正常调度"
                rec["error"] = f"排空清点异常：{exc}"
            logger.error(
                f"Drain {drain_id} worker crashed before submit (aborted={aborted}): {exc}"
            )

    async def _submit_to_updater(
        self,
        *,
        drain_id: str,
        expected_target_sha: str,
        triggered_by: str,
        expected_target_tag: Optional[str] = None,
    ) -> dict[str, Any]:
        job_id = f"upd_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}_{secrets.token_hex(4)}"
        transitioned, generation = await maintenance_gate.transition_draining_to_submitting_with_gen(
            drain_id=drain_id,
            job_id=job_id,
        )
        if not transitioned:
            return {
                "requires_drain_confirm": False,
                "accepted": False,
                "status": "cancelled",
                "message": "排空已被取消，未向宿主机更新器提交作业",
            }

        self._drain_to_job[drain_id] = job_id
        apply_payload: dict[str, Any] = {
            "job_id": job_id,
            "expected_target_sha": expected_target_sha,
            "triggered_by": triggered_by,
        }
        if expected_target_tag:
            apply_payload["expected_target_tag"] = expected_target_tag
        try:
            res = await self._request_updater(
                "POST",
                "/apply",
                json_body=apply_payload,
                timeout=10.0,
            )
        except UpdaterRequestError as exc:
            # CR-12 / CR-C08 三类分流：
            # 1. 明确拒单 (4xx) 或连接拒绝 (unreachable) -> 确认未受理，按代次+job_id 恢复 idle；
            # 2. 响应超时 / 读中断 / 5xx (unknown) -> 严禁恢复 idle！进入 update_unknown 并按同 job_id/代次持续对账！
            if exc.kind in ("rejected", "unreachable"):
                await maintenance_gate.mark_idle(
                    expected_job_id=job_id, expected_generation=generation
                )
                self._drain_to_job.pop(drain_id, None)
                if drain_id in self._drain_records:
                    rec = self._drain_records[drain_id]
                    rec["status"] = "failed"
                    rec["failed_stage"] = "preflight"
                    rec["finished_at"] = datetime.now(timezone.utc).isoformat()
                    rec["error"] = str(exc)
                raise

            await maintenance_gate.mark_unknown(
                job_id=job_id,
                expected_target_sha=expected_target_sha,
                reason=f"提交更新作业 {job_id} 后通信状态未知（{exc}），保持维护阻断并自动对账",
                expected_generation=generation,
                expected_job_id=job_id,
            )
            self._ensure_watch_task(job_id, expected_target_sha, generation=generation)
            return {
                "requires_drain_confirm": False,
                "accepted": True,
                "unknown_submission": True,
                "status": "update_unknown",
                "job_id": job_id,
                "drain_id": drain_id,
                "message": f"更新请求提交后未收到完整响应（{exc}），已保持维护阻断并持续对账作业 {job_id}",
            }

        await maintenance_gate.mark_updating(
            job_id=job_id,
            expected_generation=generation,
            expected_job_id=job_id,
        )
        self._ensure_watch_task(job_id, expected_target_sha, generation=generation)
        job_data = res.get("job") if isinstance(res, dict) and "job" in res else res
        return {
            "requires_drain_confirm": False,
            "accepted": True,
            "status": job_data.get("status", "queued") if isinstance(job_data, dict) else "queued",
            "job_id": job_id,
            "drain_id": drain_id,
            "job": job_data,
            "message": "宿主机更新器已受理更新作业",
        }

    def _ensure_watch_task(
        self,
        job_id: str,
        expected_target_sha: str,
        *,
        generation: Optional[int] = None,
    ) -> None:
        existing = self._watch_tasks.get(job_id)
        if existing is not None and not existing.done():
            return
        watch_gen = maintenance_gate.generation if generation is None else generation
        task = asyncio.create_task(
            self._watch_updater_job(job_id, expected_target_sha, generation=watch_gen)
        )
        self._watch_tasks[job_id] = task
        task.add_done_callback(lambda _t, jid=job_id: self._watch_tasks.pop(jid, None))

    async def _watch_updater_job(
        self,
        job_id: str,
        expected_target_sha: str,
        *,
        generation: int,
    ) -> None:
        """
        CR-12 / CR-C08：按同一 (generation, job_id) 持续对账：
        - 任意时刻若代次已变更或 active_job_id 已不匹配（如已人工复位并开启新排空），立即退出绝不覆写；
        - 404 或通信中断严禁借瞬时“查无”自动放行，保持 update_unknown 等待真实终态或人工复位；
        - 仅拿到本 job_id 的明确切换前失败（preflight/fetching/building）或新容器已切到目标 SHA 且 succeeded 才自动回 idle。
        """
        while True:
            if (
                maintenance_gate.generation != generation
                or maintenance_gate.state == MaintenanceState.IDLE
                or maintenance_gate.active_job_id != job_id
            ):
                return

            try:
                res = await self._request_updater("GET", f"/jobs/{job_id}", timeout=5.0)
                job = res.get("job", res) if isinstance(res, dict) else {}
            except UpdaterRequestError as exc:
                # CR-C08：无论 404 还是超时/断连，严禁自动放开调度，按代次条件维持 update_unknown
                reason = (
                    f"暂未在宿主机查询到作业 {job_id}（HTTP 404），为防请求仍在途或稍后建单，保持维护阻断等待对账或人工复位"
                    if exc.status_code == 404
                    else f"轮询作业 {job_id} 状态暂时中断（{exc}），保持维护阻断等待对账"
                )
                still_owner = await maintenance_gate.mark_unknown(
                    job_id=job_id,
                    expected_target_sha=expected_target_sha,
                    reason=reason,
                    expected_generation=generation,
                    expected_job_id=job_id,
                )
                if not still_owner:
                    return
                await asyncio.sleep(self.poll_interval_seconds)
                continue

            status = str(job.get("status") or "")
            failed_stage = job.get("failed_stage")

            if status == "failed":
                if failed_stage in PRE_SWITCH_FAILED_STAGES:
                    logger.warning(
                        f"Update job {job_id} failed before switch (stage={failed_stage}); restoring idle"
                    )
                    await maintenance_gate.mark_idle(
                        expected_job_id=job_id,
                        expected_generation=generation,
                    )
                else:
                    await maintenance_gate.mark_unknown(
                        job_id=job_id,
                        expected_target_sha=expected_target_sha,
                        reason=f"更新作业 {job_id} 在切换/验收阶段失败（stage={failed_stage or 'unknown'}），请检查宿主机日志后人工复位",
                        expected_generation=generation,
                        expected_job_id=job_id,
                    )
                return

            if status == "succeeded":
                if expected_target_sha and get_app_git_sha().lower() == expected_target_sha.lower():
                    await maintenance_gate.mark_idle(
                        expected_job_id=job_id,
                        expected_generation=generation,
                    )
                else:
                    await maintenance_gate.mark_unknown(
                        job_id=job_id,
                        expected_target_sha=expected_target_sha,
                        reason=f"更新作业 {job_id} 已标记成功，但当前旧容器尚未退出，保持阻断防止双活发送",
                        expected_generation=generation,
                        expected_job_id=job_id,
                    )
                return

            await asyncio.sleep(self.poll_interval_seconds)

    async def shutdown(self) -> None:
        tasks = [*self._drain_tasks.values(), *self._watch_tasks.values()]
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._drain_tasks.clear()
        self._watch_tasks.clear()


system_update_service = SystemUpdateService()
