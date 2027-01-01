from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import async_session_factory, get_db, make_session_factory
from app.models.admin_user import AdminUser
from app.models.playbook import Playbook
from app.services.account_selector_service import TaskSetSelectorError
from app.services.maintenance_state import MaintenanceBlockedError
from app.schemas.playbook import (
    ClearQuotaCooldownRequest,
    PlaybookCreate,
    PlaybookListResponse,
    PlaybookManualBatchListResponse,
    PlaybookRunListResponse,
    PlaybookRunNowRequest,
    PlaybookUpdate,
    TestRegexRequest,
    TestRegexResponse,
)
from app.services.group_service import GroupService
from app.services.owner_lock import owner_write_guard
from app.services.playbook_output_template_service import PlaybookOutputTemplateService
from app.services.playbook_quota import (
    batch_get_playbook_runtime_meta,
    clear_playbook_quota_cooldowns,
)
from app.services.playbook_service import PlaybookService
from app.services.regex_matcher import test_regex_in_subprocess
from app.services.system_setting_service import SystemSettingService
from app.services.template_renderer import get_app_timezone
from app.utils.logger import log_security_audit
from app.utils.response import error_response, success_response
from app.workers.playbook_executor import (
    PlaybookAlreadyRunningError,
    PlaybookCapacityBlockedError,
    PlaybookInvalidConfigError,
    PlaybookQuotaExceededError,
    playbook_executor,
)

router = APIRouter(prefix="/api/playbooks", tags=["Playbooks"])


@router.get("")
async def list_playbooks(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await PlaybookService.get_all(db, current_user.id, skip=skip, limit=limit)
    total = await PlaybookService.count(db, current_user.id)
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, items)
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, items
    )
    tz = get_app_timezone()
    tz_label = str(getattr(tz, "key", None) or tz)
    return success_response(
        PlaybookListResponse(
            items=[
                PlaybookService.build_playbook_out(
                    pb,
                    rate_limit_overrides=rl_overrides,
                    playbook_engine_overrides=pb_overrides,
                    runtime_meta=runtime_meta_map.get(pb.id),
                    output_templates_map=tpl_map,
                )
                for pb in items
            ],
            total=total,
            app_timezone=tz_label,
        ).model_dump()
    )


@router.post("")
async def create_playbook(
    body: PlaybookCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    if body.group_id is not None:
        group = await GroupService.get_by_id(db, body.group_id, current_user.id)
        if not group:
            return error_response("Group not found")

    existing = await PlaybookService.get_by_code(db, current_user.id, body.code.strip())
    if existing:
        return error_response(f"剧本代码 '{body.code.strip()}' 已存在")

    try:
        # CR-04：与模板删除共享同 owner 串行保护至 commit，防止悬空挂载
        async with owner_write_guard(db, current_user.id, scope="output_template_mounts"):
            pb = await PlaybookService.create(
                db,
                owner_user_id=current_user.id,
                sync_scheduler=False,
                **body.model_dump(),
            )
            await db.commit()
    except ValueError as exc:
        await db.rollback()
        return error_response(str(exc))
    except Exception as exc:
        await db.rollback()
        return error_response(f"创建剧本失败: {exc}")

    await PlaybookService.sync_scheduler_job(pb)
    fresh = await PlaybookService.get_by_id(db, pb.id, current_user.id)
    target_pb = fresh or pb
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, [target_pb])
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, [target_pb]
    )
    return success_response(
        PlaybookService.build_playbook_out(
            target_pb,
            rate_limit_overrides=rl_overrides,
            playbook_engine_overrides=pb_overrides,
            runtime_meta=runtime_meta_map.get(target_pb.id),
            output_templates_map=tpl_map,
        ).model_dump()
    )


# R08：以下静态/运行子路由必须注册在 /{playbook_id} 之前
@router.get("/stats")
async def get_playbook_stats(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    stats = await PlaybookService.get_stats(db, current_user.id)
    return success_response(stats.model_dump())


@router.post("/test-regex")
async def test_playbook_regex(
    body: TestRegexRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    _ = current_user
    pb_cfg = await SystemSettingService.get_playbook_engine_settings(db)
    res = await test_regex_in_subprocess(
        body.sample_text,
        extract_vars=body.extract_vars,
        required_vars=body.required_vars,
        success_keywords=body.success_keywords,
        failure_keywords=body.failure_keywords,
        human_verify_keywords=body.human_verify_keywords,
        quota_exhausted_keywords=body.quota_exhausted_keywords,
        quota_exhausted_regex=body.quota_exhausted_regex,
        retry_keywords=body.retry_keywords,
        retry_delay_regex=body.retry_delay_regex,
        retry_delay_unit=body.retry_delay_unit,
        retry_delay_buffer_seconds=body.retry_delay_buffer_seconds,
        retry_default_delay_seconds=body.retry_default_delay_seconds,
        retry_max_delay_seconds=body.retry_max_delay_seconds,
        timeout_seconds=pb_cfg.regex_test_timeout_seconds,
    )
    return success_response(TestRegexResponse(**res).model_dump())


@router.get("/runs")
async def list_playbook_runs(
    playbook_id: int | None = None,
    status: str | None = None,
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    runs, total = await PlaybookService.list_runs(
        db,
        current_user.id,
        playbook_id=playbook_id,
        status=status,
        skip=skip,
        limit=limit,
    )
    return success_response(
        PlaybookRunListResponse(
            items=[PlaybookService.build_run_out(r) for r in runs],
            total=total,
        ).model_dump()
    )


@router.get("/runs/{run_id}")
async def get_playbook_run_detail(
    run_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    run = await PlaybookService.get_run_detail(db, run_id, current_user.id)
    if not run:
        return error_response("Playbook run not found")
    return success_response(PlaybookService.build_run_detail_out(run).model_dump())


@router.post("/runs/{run_id}/cancel")
async def cancel_playbook_run(
    run_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    ok, msg, run = await playbook_executor.cancel_run(
        run_id, current_user.id, make_session_factory(db)
    )
    if not ok:
        return error_response(msg)
    return success_response(
        PlaybookService.build_run_out(run).model_dump() if run else {"run_id": run_id},
        message=msg,
    )


@router.get("/manual-batches")
async def list_manual_batches(
    playbook_id: int | None = None,
    status: str | None = None,
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    batches, total = await PlaybookService.list_manual_batches(
        db,
        current_user.id,
        playbook_id=playbook_id,
        status=status,
        skip=skip,
        limit=limit,
    )
    return success_response(
        PlaybookManualBatchListResponse(
            items=[PlaybookService.build_manual_batch_out(b) for b in batches],
            total=total,
        ).model_dump()
    )


@router.get("/manual-batches/{batch_id}")
async def get_manual_batch_detail(
    batch_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    batch, runs = await PlaybookService.get_manual_batch_detail(
        db, batch_id, current_user.id
    )
    if not batch:
        return JSONResponse(status_code=404, content=error_response("循环批次不存在"))
    return success_response(
        PlaybookService.build_manual_batch_detail_out(batch, runs).model_dump()
    )


@router.post("/manual-batches/{batch_id}/cancel")
async def cancel_manual_batch(
    batch_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    ok, msg, batch = await playbook_executor.cancel_manual_batch(
        batch_id, current_user.id, make_session_factory(db)
    )
    if not ok:
        return JSONResponse(status_code=404, content=error_response(msg))
    return success_response(
        PlaybookService.build_manual_batch_out(batch).model_dump()
        if batch
        else {"batch_id": batch_id},
        message=msg,
    )


@router.get("/{playbook_id}")
async def get_playbook(
    playbook_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    pb = await PlaybookService.get_by_id(db, playbook_id, current_user.id)
    if not pb:
        return JSONResponse(status_code=404, content=error_response("Playbook not found"))
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, [pb])
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, [pb]
    )
    return success_response(
        PlaybookService.build_playbook_out(
            pb,
            rate_limit_overrides=rl_overrides,
            playbook_engine_overrides=pb_overrides,
            runtime_meta=runtime_meta_map.get(pb.id),
            output_templates_map=tpl_map,
        ).model_dump()
    )


@router.put("/{playbook_id}")
async def update_playbook(
    playbook_id: int,
    body: PlaybookUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    updates = body.model_dump(exclude_unset=True)
    if "group_id" in updates and updates["group_id"] is not None:
        group = await GroupService.get_by_id(db, updates["group_id"], current_user.id)
        if not group:
            return error_response("Group not found")

    if "code" in updates and updates["code"]:
        dup = await PlaybookService.get_by_code(
            db, current_user.id, str(updates["code"]).strip()
        )
        if dup and dup.id != playbook_id:
            return error_response(f"剧本代码 '{updates['code']}' 已被占用")

    try:
        # CR-04：与模板删除共享同 owner 串行保护至 commit，防止悬空挂载
        async with owner_write_guard(db, current_user.id, scope="output_template_mounts"):
            pb = await PlaybookService.update(
                db,
                playbook_id,
                current_user.id,
                sync_scheduler=False,
                **updates,
            )
            if not pb:
                await db.rollback()
                return JSONResponse(status_code=404, content=error_response("Playbook not found"))
            await db.commit()
    except ValueError as exc:
        await db.rollback()
        return error_response(str(exc))
    except Exception as exc:
        await db.rollback()
        return error_response(f"更新剧本失败: {exc}")

    await PlaybookService.sync_scheduler_job(pb)
    fresh = await PlaybookService.get_by_id(db, pb.id, current_user.id)
    target_pb = fresh or pb
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, [target_pb])
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, [target_pb]
    )
    return success_response(
        PlaybookService.build_playbook_out(
            target_pb,
            rate_limit_overrides=rl_overrides,
            playbook_engine_overrides=pb_overrides,
            runtime_meta=runtime_meta_map.get(target_pb.id),
            output_templates_map=tpl_map,
        ).model_dump()
    )


@router.delete("/{playbook_id}")
async def delete_playbook(
    playbook_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted = await PlaybookService.delete(db, playbook_id, current_user.id)
    if not deleted:
        return error_response("Playbook not found")
    return success_response(message="Playbook deleted")


@router.post("/{playbook_id}/run-now")
async def run_playbook_now(
    playbook_id: int,
    body: PlaybookRunNowRequest | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    pb = await PlaybookService.get_by_id(db, playbook_id, current_user.id)
    if not pb:
        return error_response("Playbook not found")

    loop_count = int(body.loop_count) if body else 1
    interval_seconds = int(body.interval_seconds) if body else 60
    continue_on_error = bool(body.continue_on_error) if body else False

    try:
        if loop_count > 1:
            started = await playbook_executor.start_manual_batch(
                playbook_id=pb.id,
                owner_user_id=current_user.id,
                db_factory=make_session_factory(db),
                loop_count=loop_count,
                interval_seconds=interval_seconds,
                continue_on_error=continue_on_error,
                override_vars=body.vars if body else None,
                wait_completion=False,
                enforce_quota_check=True,
                ignore_quota_check=bool(body.ignore_quota_check) if body else False,
                enforce_rate_limit_check=True,
                ignore_rate_limit_check=bool(body.ignore_rate_limit_check) if body else False,
            )
            if not started:
                return error_response("触发手动循环执行失败")
            batch, run = started
            return success_response(
                {
                    "run_id": run.id,
                    "status": run.status,
                    "batch_id": batch.id,
                    "batch_status": batch.status,
                    "total_rounds": batch.total_rounds,
                    "current_round": batch.current_round,
                    "interval_seconds": batch.interval_seconds,
                },
                message=f"已启动手动循环执行（共 {batch.total_rounds} 轮，轮间间隔 {batch.interval_seconds} 秒）",
            )

        run = await playbook_executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=current_user.id,
            db_factory=make_session_factory(db),
            override_vars=body.vars if body else None,
            wait_completion=False,
            trigger_source="manual",
            enforce_quota_check=True,
            ignore_quota_check=bool(body.ignore_quota_check) if body else False,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=bool(body.ignore_rate_limit_check) if body else False,
        )
    except PlaybookAlreadyRunningError as exc:
        err_data: dict = {
            "already_running": True,
            "active_run_id": exc.active_run_id,
        }
        if exc.active_batch_id is not None:
            err_data["active_batch_id"] = exc.active_batch_id
        return error_response(str(exc), data=err_data)
    except PlaybookQuotaExceededError as exc:
        return error_response(
            str(exc),
            data={
                "quota_blocked": True,
                "quota_status": exc.quota_status.model_dump(),
            },
        )
    except PlaybookCapacityBlockedError as exc:
        return error_response(
            str(exc),
            data={
                "rate_limit_blocked": True,
                "capacity_check": exc.capacity_check.model_dump(),
            },
        )
    except TaskSetSelectorError as exc:
        return error_response(str(exc))
    except PlaybookInvalidConfigError as exc:
        return error_response(str(exc))
    except MaintenanceBlockedError as exc:
        return error_response(str(exc))
    if not run:
        return error_response("触发剧本运行失败")
    return success_response(
        {"run_id": run.id, "status": run.status},
        message="协同剧本已开始执行",
    )


@router.post("/{playbook_id}/clear-quota-cooldown")
async def clear_playbook_quota_cooldown(
    playbook_id: int,
    body: ClearQuotaCooldownRequest | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    pb = await PlaybookService.get_by_id(db, playbook_id, current_user.id)
    if not pb:
        return error_response("Playbook not found")

    target_account_id = body.account_id if body else None
    async with playbook_executor._get_playbook_trigger_lock(pb.id):
        bind = db.get_bind()
        if bind is not None and bind.dialect.name != "sqlite":
            await db.execute(
                select(Playbook.id).where(Playbook.id == pb.id).with_for_update()
            )
        cleared_count = await clear_playbook_quota_cooldowns(
            db,
            owner_user_id=current_user.id,
            playbook_id=pb.id,
            account_id=target_account_id,
        )
        await db.commit()

    scope_desc = (
        f"account_id={target_account_id}" if target_account_id is not None else "all"
    )
    log_security_audit(
        f"admin_user_id={current_user.id} cleared playbook quota cooldown: "
        f"playbook_id={pb.id} scope={scope_desc} cleared_count={cleared_count}"
    )

    fresh = await PlaybookService.get_by_id(db, pb.id, current_user.id)
    target_pb = fresh or pb
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, [target_pb])
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, [target_pb]
    )
    msg = (
        f"已清除 {cleared_count} 条次数已满冷却记录"
        if cleared_count > 0
        else "当前无需要清除的次数已满冷却记录"
    )
    return success_response(
        {
            "cleared_count": cleared_count,
            "playbook": PlaybookService.build_playbook_out(
                target_pb,
                rate_limit_overrides=rl_overrides,
                playbook_engine_overrides=pb_overrides,
                runtime_meta=runtime_meta_map.get(target_pb.id),
                output_templates_map=tpl_map,
            ).model_dump(),
        },
        message=msg,
    )


@router.post("/{playbook_id}/pause")
async def pause_playbook(
    playbook_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    pb = await PlaybookService.pause(db, playbook_id, current_user.id)
    if not pb:
        return error_response("Playbook not found")
    fresh = await PlaybookService.get_by_id(db, pb.id, current_user.id)
    target_pb = fresh or pb
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, [target_pb])
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, [target_pb]
    )
    return success_response(
        PlaybookService.build_playbook_out(
            target_pb,
            rate_limit_overrides=rl_overrides,
            playbook_engine_overrides=pb_overrides,
            runtime_meta=runtime_meta_map.get(target_pb.id),
            output_templates_map=tpl_map,
        ).model_dump()
    )


@router.post("/{playbook_id}/resume")
async def resume_playbook(
    playbook_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    pb = await PlaybookService.resume(db, playbook_id, current_user.id)
    if not pb:
        return error_response("Playbook not found")
    fresh = await PlaybookService.get_by_id(db, pb.id, current_user.id)
    target_pb = fresh or pb
    rl_overrides = await SystemSettingService.get_rate_limit_overrides(db)
    pb_overrides = await SystemSettingService.get_playbook_engine_overrides(db)
    runtime_meta_map = await batch_get_playbook_runtime_meta(db, [target_pb])
    tpl_map = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(
        db, current_user.id, [target_pb]
    )
    return success_response(
        PlaybookService.build_playbook_out(
            target_pb,
            rate_limit_overrides=rl_overrides,
            playbook_engine_overrides=pb_overrides,
            runtime_meta=runtime_meta_map.get(target_pb.id),
            output_templates_map=tpl_map,
        ).model_dump()
    )
