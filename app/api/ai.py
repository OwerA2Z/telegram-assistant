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
from app.services.dify_client import dify_client
from app.services.log_diagnosis_service import (
    LogDiagnosisValidationError,
    collect_sanitized_logs_snapshot,
)
from app.services.system_setting_service import SystemSettingService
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
    runtime_cfg = await SystemSettingService.get_cached_ai_diagnosis_config(
        db_factory, env_cfg=get_settings()
    )
    out = AiStatusOut(
        enabled=runtime_cfg.enabled,
        configured=runtime_cfg.is_configured,
        provider="dify",
        timeout_seconds=int(runtime_cfg.timeout_seconds),
        max_logs=runtime_cfg.max_logs,
        max_chars=runtime_cfg.max_chars,
    )
    return success_response(out.model_dump())


@router.post("/logs/diagnose")
async def diagnose_logs(
    body: LogDiagnoseRequest,
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    # 短事务 1：校验激活管理员并读取运行时配置后立即释放连接
    admin_user_id = await _resolve_active_admin_user_id(payload, db_factory)
    runtime_cfg = await SystemSettingService.get_cached_ai_diagnosis_config(
        db_factory, env_cfg=get_settings()
    )

    # CR-01：DB 配置查询异常时严格 Fail-Closed，绝不回退旧 .env 或发起外呼
    if runtime_cfg.config_load_error:
        return success_response(
            LogDiagnoseResponseData(
                status="degraded",
                degraded_code="invalid_config",
                degraded_message="读取 AI 诊断配置失败（数据库暂不可用），出于安全策略已拒绝外呼，请稍后重试",
                elapsed_ms=0,
            ).model_dump()
        )

    # 未启用或配置不完整时早退（无需查日志表，也不外呼 Dify）
    if not runtime_cfg.enabled:
        return success_response(
            LogDiagnoseResponseData(
                status="disabled",
                degraded_code="ai_disabled",
                degraded_message="AI 发送日志失败诊断当前未启用，请前往「系统设置 → AI 诊断接入」开启并完成配置（也可通过后端 .env 提供默认兜底）",
                elapsed_ms=0,
            ).model_dump()
        )

    if not runtime_cfg.is_configured:
        msg = (
            "数据库中的 Dify API Key 密文无法解密，请前往「系统设置 → AI 诊断接入」重新保存密钥"
            if runtime_cfg.api_key_decrypt_error
            else "Dify 服务配置不完整或地址被安全策略拦截，请前往「系统设置 → AI 诊断接入」检查 Base URL 与 API Key"
        )
        return success_response(
            LogDiagnoseResponseData(
                status="degraded",
                degraded_code="invalid_config",
                degraded_message=msg,
                elapsed_ms=0,
            ).model_dump()
        )

    # 短事务 2：只读聚合日志与白名单摘要，关闭 DB Session 后纯内存脱敏裁剪
    try:
        prepared = await collect_sanitized_logs_snapshot(
            db_factory,
            owner_user_id=admin_user_id,
            request=body,
            max_logs=runtime_cfg.max_logs,
            max_chars=runtime_cfg.max_chars,
        )
    except LogDiagnosisValidationError as exc:
        return error_response(str(exc))

    # 零 DB 持锁出网调用 Dify Workflow
    outcome = await dify_client.run_log_diagnosis(
        base_url=runtime_cfg.base_url,
        api_key=runtime_cfg.api_key,
        timeout_seconds=runtime_cfg.timeout_seconds,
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
