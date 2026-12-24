from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Optional

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.playbook_run import ACTIVE_PLAYBOOK_RUN_STATUSES, PlaybookRun
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus


class MaintenanceState(StrEnum):
    IDLE = "idle"
    DRAINING = "draining"
    SUBMITTING_APPLY = "submitting_apply"
    UPDATING = "updating"
    UPDATE_UNKNOWN = "update_unknown"


class MaintenanceBlockedError(RuntimeError):
    """系统处于维护排空、更新切换或未知阻断状态，拒绝接纳新的发送/执行请求。"""


class AdmissionHandle:
    """原子在途引用计数句柄；支持显式移交与幂等释放，防止提前返回漏计。"""

    def __init__(self, gate: "MaintenanceGate", kind: str, admitted_generation: int = 0) -> None:
        self._gate = gate
        self._kind = kind
        self._admitted_generation = admitted_generation
        self._released = False

    @property
    def admitted_generation(self) -> int:
        return self._admitted_generation

    @property
    def released(self) -> bool:
        return self._released

    async def release(self) -> None:
        if self._released:
            return
        self._released = True
        await self._gate._release_admission(self._kind)


class MaintenanceGate:
    """
    CR-11 / CR-12 原子维护门与在途引用计数器：
    - 全部状态转换与准入登记共用同一 asyncio.Lock；
    - 覆盖 test-send 直发、队列认领执行、剧本 trigger_run -> _execute_run 三条链路；
    - 通信未知/响应丢失/切换期异常进入 update_unknown 保持 Fail-Closed 阻断，
      直到对账确认未受理/切换前失败，或白名单管理员人工复位。
    """

    VALID_KINDS = ("direct_send", "queue", "playbook")

    def __init__(self) -> None:
        self._bound_loop: Optional[asyncio.AbstractEventLoop] = None
        self._lock = asyncio.Lock()
        self.generation: int = 0
        self.state: str = MaintenanceState.IDLE
        self.active_job_id: Optional[str] = None
        self.drain_id: Optional[str] = None
        self.expected_target_sha: Optional[str] = None
        self.reason: Optional[str] = None
        self.started_at: Optional[datetime] = None
        self._in_flight: dict[str, int] = {k: 0 for k in self.VALID_KINDS}
        self._zero_event = asyncio.Event()
        self._zero_event.set()
        self._drain_cancel_event = asyncio.Event()
        self._drain_started_event = asyncio.Event()

    def _ensure_loop_primitives(self) -> None:
        loop = asyncio.get_running_loop()
        if self._bound_loop is loop:
            return
        self._bound_loop = loop
        self._lock = asyncio.Lock()
        self._zero_event = asyncio.Event()
        if sum(self._in_flight.values()) == 0:
            self._zero_event.set()
        self._drain_cancel_event = asyncio.Event()
        self._drain_started_event = asyncio.Event()
        if self.state != MaintenanceState.IDLE:
            self._drain_started_event.set()

    @property
    def drain_started_event(self) -> asyncio.Event:
        self._ensure_loop_primitives()
        return self._drain_started_event

    def is_blocking(self) -> bool:
        return self.state != MaintenanceState.IDLE

    def get_memory_counts(self) -> dict[str, int]:
        counts = dict(self._in_flight)
        counts["total"] = sum(counts.values())
        return counts

    def snapshot(self) -> dict[str, Any]:
        return {
            "generation": self.generation,
            "state": self.state,
            "active_job_id": self.active_job_id,
            "drain_id": self.drain_id,
            "expected_target_sha": self.expected_target_sha,
            "reason": self.reason,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "in_flight": self.get_memory_counts(),
        }

    async def try_admit(self, kind: str) -> Optional[AdmissionHandle]:
        if kind not in self._in_flight:
            raise ValueError(f"Unknown admission kind: {kind}")
        self._ensure_loop_primitives()
        async with self._lock:
            if self.state != MaintenanceState.IDLE:
                return None
            self._in_flight[kind] += 1
            self._zero_event.clear()
            return AdmissionHandle(self, kind, admitted_generation=self.generation)

    @asynccontextmanager
    async def admit(self, kind: str):
        handle = await self.try_admit(kind)
        if handle is None:
            raise MaintenanceBlockedError(
                f"系统正在维护或更新中（当前状态：{self.state}），暂不接受新的发送或执行请求"
            )
        try:
            yield handle
        finally:
            await handle.release()

    async def _release_admission(self, kind: str) -> None:
        self._ensure_loop_primitives()
        async with self._lock:
            cur = self._in_flight.get(kind, 0)
            self._in_flight[kind] = max(cur - 1, 0)
            if sum(self._in_flight.values()) == 0:
                self._zero_event.set()

    async def begin_drain(
        self,
        *,
        drain_id: str,
        expected_target_sha: str,
        reason: str = "等待在途任务排空以执行在线更新",
    ) -> tuple[bool, str, dict[str, int]]:
        self._ensure_loop_primitives()
        async with self._lock:
            if self.state != MaintenanceState.IDLE:
                return (
                    False,
                    f"当前维护状态为 {self.state}，无法重复发起更新",
                    self.get_memory_counts(),
                )
            self.generation += 1
            self.state = MaintenanceState.DRAINING
            self.drain_id = drain_id
            self.active_job_id = None
            self.expected_target_sha = expected_target_sha
            self.reason = reason
            self.started_at = datetime.now(timezone.utc)
            self._drain_cancel_event.clear()
            self._drain_started_event.set()
            return True, "", self.get_memory_counts()

    async def abort_drain_to_idle(self, drain_id: Optional[str] = None) -> bool:
        """与 draining -> submitting_apply 持同一锁严格互斥，仅 draining 态可取消。"""
        self._ensure_loop_primitives()
        async with self._lock:
            if self.state != MaintenanceState.DRAINING:
                return False
            if drain_id is not None and self.drain_id != drain_id:
                return False
            self.generation += 1
            self.state = MaintenanceState.IDLE
            self.drain_id = None
            self.active_job_id = None
            self.expected_target_sha = None
            self.reason = None
            self.started_at = None
            self._drain_cancel_event.set()
            self._drain_started_event.clear()
            return True

    async def transition_draining_to_submitting_with_gen(
        self,
        *,
        drain_id: str,
        job_id: str,
    ) -> tuple[bool, int]:
        self._ensure_loop_primitives()
        async with self._lock:
            if self.state != MaintenanceState.DRAINING or self.drain_id != drain_id:
                return False, self.generation
            self.state = MaintenanceState.SUBMITTING_APPLY
            self.active_job_id = job_id
            self.reason = "正在向宿主机更新器提交更新作业"
            return True, self.generation

    async def transition_draining_to_submitting(
        self,
        *,
        drain_id: str,
        job_id: str,
    ) -> bool:
        ok, _ = await self.transition_draining_to_submitting_with_gen(
            drain_id=drain_id, job_id=job_id
        )
        return ok

    async def mark_updating(
        self,
        *,
        job_id: str,
        reason: str = "宿主机更新器正在执行更新",
        expected_generation: Optional[int] = None,
        expected_job_id: Optional[str] = None,
    ) -> bool:
        self._ensure_loop_primitives()
        async with self._lock:
            if expected_generation is not None and self.generation != expected_generation:
                return False
            if expected_job_id is not None and self.active_job_id != expected_job_id:
                return False
            self.state = MaintenanceState.UPDATING
            self.active_job_id = job_id
            self.reason = reason
            if self.started_at is None:
                self.started_at = datetime.now(timezone.utc)
            self._drain_started_event.set()
            return True

    async def mark_unknown(
        self,
        *,
        job_id: Optional[str] = None,
        expected_target_sha: Optional[str] = None,
        reason: str = "与宿主机更新器通信状态未知，已保持维护阻断等待对账",
        expected_generation: Optional[int] = None,
        expected_job_id: Optional[str] = None,
    ) -> bool:
        self._ensure_loop_primitives()
        async with self._lock:
            if expected_generation is not None and self.generation != expected_generation:
                return False
            if expected_job_id is not None and self.active_job_id != expected_job_id:
                return False
            if expected_generation is None and expected_job_id is None:
                self.generation += 1
            self.state = MaintenanceState.UPDATE_UNKNOWN
            if job_id is not None:
                self.active_job_id = job_id
            if expected_target_sha is not None:
                self.expected_target_sha = expected_target_sha
            self.reason = reason
            if self.started_at is None:
                self.started_at = datetime.now(timezone.utc)
            self._drain_started_event.set()
            return True

    async def mark_idle(
        self,
        *,
        expected_job_id: Optional[str] = None,
        expected_generation: Optional[int] = None,
        force: bool = False,
    ) -> bool:
        """
        CR-C08：锁内按代次与严格 job_id（禁止 None 通配）条件复位，
        杜绝旧观察者在人工复位后覆写新排空/新作业状态。
        """
        self._ensure_loop_primitives()
        async with self._lock:
            if not force:
                if expected_generation is not None and self.generation != expected_generation:
                    return False
                if expected_job_id is not None and self.active_job_id != expected_job_id:
                    return False
            self.generation += 1
            self.state = MaintenanceState.IDLE
            self.drain_id = None
            self.active_job_id = None
            self.expected_target_sha = None
            self.reason = None
            self.started_at = None
            self._drain_started_event.clear()
            return True

    async def reset_unknown_to_idle(self) -> tuple[bool, str]:
        self._ensure_loop_primitives()
        async with self._lock:
            if self.state != MaintenanceState.UPDATE_UNKNOWN:
                return (
                    False,
                    f"仅 update_unknown 状态允许人工复位（当前状态：{self.state}）",
                )
            self.generation += 1
            self.state = MaintenanceState.IDLE
            self.drain_id = None
            self.active_job_id = None
            self.expected_target_sha = None
            self.reason = None
            self.started_at = None
            self._drain_started_event.clear()
            return True, "已人工解除维护未知阻断状态并恢复调度"

    async def wait_memory_zero_step(self, timeout: float = 0.2) -> bool:
        self._ensure_loop_primitives()
        if self._zero_event.is_set():
            return True
        if self._drain_cancel_event.is_set():
            return False
        w_zero = asyncio.create_task(self._zero_event.wait())
        w_cancel = asyncio.create_task(self._drain_cancel_event.wait())
        try:
            await asyncio.wait(
                [w_zero, w_cancel],
                timeout=max(timeout, 0.01),
                return_when=asyncio.FIRST_COMPLETED,
            )
            return self._zero_event.is_set()
        finally:
            for w in (w_zero, w_cancel):
                if not w.done():
                    w.cancel()
            await asyncio.gather(w_zero, w_cancel, return_exceptions=True)

    @staticmethod
    async def query_db_in_flight(db: AsyncSession) -> dict[str, int]:
        running_queue = (
            await db.execute(
                select(func.count(TaskQueueItem.id)).where(
                    TaskQueueItem.status == TaskQueueStatus.RUNNING
                )
            )
        ).scalar() or 0
        active_playbooks = (
            await db.execute(
                select(func.count(PlaybookRun.id)).where(
                    PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES)
                )
            )
        ).scalar() or 0
        return {
            "queue_running": int(running_queue),
            "playbook_active": int(active_playbooks),
        }

    async def get_full_in_flight(self, db: AsyncSession) -> dict[str, int]:
        mem = self.get_memory_counts()
        db_counts = await self.query_db_in_flight(db)
        queue_count = max(mem["queue"], db_counts["queue_running"])
        playbook_count = max(mem["playbook"], db_counts["playbook_active"])
        return {
            "direct_send": mem["direct_send"],
            "queue": queue_count,
            "playbook": playbook_count,
            "queue_memory": mem["queue"],
            "queue_db_running": db_counts["queue_running"],
            "playbook_memory": mem["playbook"],
            "playbook_db_active": db_counts["playbook_active"],
            "total": mem["direct_send"] + queue_count + playbook_count,
        }

    def reset_for_tests(self) -> None:
        self._bound_loop = None
        self.generation = 0
        self.state = MaintenanceState.IDLE
        self.active_job_id = None
        self.drain_id = None
        self.expected_target_sha = None
        self.reason = None
        self.started_at = None
        self._in_flight = {k: 0 for k in self.VALID_KINDS}
        self._lock = asyncio.Lock()
        self._zero_event = asyncio.Event()
        self._zero_event.set()
        self._drain_cancel_event = asyncio.Event()
        self._drain_started_event = asyncio.Event()


maintenance_gate = MaintenanceGate()
