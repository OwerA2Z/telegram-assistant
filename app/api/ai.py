from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status
from loguru import logger

from app.core.config import get_settings
from app.core.security import get_current_user
from app.db.session import get_db_session_factory
from app.schemas.ai import (
    AiStatusOut,
    LogDiagnoseRequest,
    LogDiagnoseResponseData,
)
from app.services.admin_user_service import AdminUserService
from app.services.dify_client import dify_client, is_dify_configured
from app.services.log_diagnosis_service import (
    LogDiagnosisValidationError,
    collect_sanitized_logs_snapshot,
)
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/ai", tags=["AI"])


async def _resolve_active_admin_user_id(payload: dict, db_factory) -> int:
    """在独立短事务内校验激活管理员后立即释放 DB Session，避免跨网络 I/O 持锁。"""
    user_id = payload.get("uid")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload",
        )
    async with db_factory() as db:
        user = await AdminUserService.get_by_id(db, int(user_id))
        if not user or not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="User not found or inactive",
            )
        return int(user.id)


@router.get("/status")
async def get_ai_status(
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    await _resolve_active_admin_user_id(payload, db_factory)
    cfg = get_settings()
    out = AiStatusOut(
        enabled=bool(cfg.DIFY_ENABLED),
        configured=is_dify_configured(cfg),
        provider="dify",
        timeout_seconds=cfg.DIFY_TIMEOUT_SECONDS,
        max_logs=cfg.DIFY_MAX_LOGS,
        max_chars=cfg.DIFY_MAX_CHARS,
    )
    return success_response(out.model_dump())


@router.post("/logs/diagnose")
async def diagnose_logs(
    body: LogDiagnoseRequest,
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    # 短事务 1：校验激活管理员并立即释放连接
    admin_user_id = await _resolve_active_admin_user_id(payload, db_factory)
    cfg = get_settings()

    # 未启用或配置不完整时早退（无需查库，也不外呼 Dify）
    if not cfg.DIFY_ENABLED:
        return success_response(
            LogDiagnoseResponseData(
                status="disabled",
                degraded_code="ai_disabled",
                degraded_message="AI 发送日志失败诊断当前未启用，请在后端 .env 配置 DIFY_ENABLED=true 及 Dify 参数后重建服务",
                elapsed_ms=0,
            ).model_dump()
        )

    if not is_dify_configured(cfg):
        return success_response(
            LogDiagnoseResponseData(
                status="degraded",
                degraded_code="invalid_config",
                degraded_message="Dify 服务配置不完整或地址协议非法（仅支持 http/https），请检查 DIFY_BASE_URL 与 DIFY_API_KEY",
                elapsed_ms=0,
            ).model_dump()
        )

    # 短事务 2：只读聚合日志与白名单摘要，关闭 DB Session 后纯内存脱敏裁剪
    try:
        prepared = await collect_sanitized_logs_snapshot(
            db_factory,
            owner_user_id=admin_user_id,
            request=body,
            max_logs=cfg.DIFY_MAX_LOGS,
            max_chars=cfg.DIFY_MAX_CHARS,
        )
    except LogDiagnosisValidationError as exc:
        return error_response(str(exc))

    # 零 DB 持锁出网调用 Dify Workflow
    outcome = await dify_client.run_log_diagnosis(
        base_url=cfg.DIFY_BASE_URL,
        api_key=cfg.DIFY_API_KEY,
        timeout_seconds=cfg.DIFY_TIMEOUT_SECONDS,
        admin_user_id=admin_user_id,
        logs_payload=prepared.logs_payload,
        scope_summary=prepared.scope_summary,
        user_question=prepared.sanitized_user_question,
    )

    # 仅记录脱敏元数据与耗时日志，绝不输出密钥、URL 或原始日志正文
    logger.info(
        "AI log diagnosis finished | owner_user_id={} mode={} requested={} included={} "
        "failed={} chars={} truncated={} status={} degraded_code={} elapsed_ms={}",
        admin_user_id,
        prepared.input_stats.mode,
        prepared.input_stats.requested_count,
        prepared.input_stats.included_count,
        prepared.input_stats.failed_count,
        prepared.input_stats.char_count,
        prepared.input_stats.truncated,
        outcome.status,
        outcome.degraded_code or "-",
        outcome.elapsed_ms,
    )

    resp_data = LogDiagnoseResponseData(
        status=outcome.status,
        degraded_code=outcome.degraded_code,
        degraded_message=outcome.degraded_message,
        elapsed_ms=outcome.elapsed_ms,
        workflow_run_id=outcome.workflow_run_id,
        input_stats=prepared.input_stats,
        result=outcome.result,
        raw_output_preview=outcome.raw_output_preview,
    )
    return success_response(resp_data.model_dump())
