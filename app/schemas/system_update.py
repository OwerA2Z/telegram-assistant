from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, Field


class SystemUpdateApplyRequest(BaseModel):
    expected_target_sha: str = Field(pattern=r"^[0-9a-fA-F]{40}$")
    wait_for_drain: bool = False


class SystemUpdateResetMaintenanceRequest(BaseModel):
    confirm: bool = False


class SystemUpdateCommitOut(BaseModel):
    sha: str
    short_sha: str
    subject: str
    author: str = ""
    date: str = ""


class SystemUpdateJobOut(BaseModel):
    job_id: str
    status: str
    failed_stage: Optional[str] = None
    branch: str = ""
    from_sha: str = ""
    to_sha: str = ""
    triggered_by: str = ""
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    current_step: str = ""
    error: Optional[str] = None
    diagnostic_hint: Optional[str] = None
    log_tail: str = ""


class SystemUpdateStatusOut(BaseModel):
    enabled: bool = False
    configured: bool = False
    can_update: bool = False
    current_sha: str = "unknown"
    current_short_sha: str = "unknown"
    build_time: str = "unknown"
    branch: str = "main"
    maintenance_state: str = "idle"
    maintenance_reason: Optional[str] = None
    active_job_id: Optional[str] = None
    in_flight_counts: dict[str, int] = Field(default_factory=dict)
    updater_reachable: bool = False
    mount_isolated: Optional[bool] = None
    mount_check_error: Optional[str] = None
    latest_job: Optional[dict[str, Any]] = None
    diagnostic_hint: Optional[str] = None
