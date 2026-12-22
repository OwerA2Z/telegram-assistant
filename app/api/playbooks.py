from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import async_session_factory, get_db, make_session_factory
from app.models.account import Account
from app.models.admin_user import AdminUser
from app.services.maintenance_state import MaintenanceBlockedError
from app.schemas.playbook import (
    PlaybookCreate,
    PlaybookListResponse,
    PlaybookRunListResponse,
    PlaybookRunNowRequest,
    PlaybookUpdate,
    TestRegexRequest,
    TestRegexResponse,
)
from app.services.group_service import GroupService
from app.services.playbook_service import PlaybookService
from app.services.regex_matcher import test_regex_in_subprocess
from app.utils.response import error_response, success_response
from app.workers.playbook_executor import PlaybookCapacityBlockedError, playbook_executor

router = APIRouter(prefix="/api/playbooks", tags=["Playbooks"])


async def _validate_roles_ownership(
    db: AsyncSession,
    owner_user_id: int,
    roles: dict,
) -> str | None:
    explicit_ids: set[int] = set()
    for role_cfg in (roles or {}).values():
        cfg_dict = role_cfg.model_dump() if hasattr(role_cfg, "model_dump") else role_cfg
        selector = cfg_dict.get("selector") or {}
        if selector.get("mode") == "explicit":
            explicit_ids.update(int(aid) for aid in (selector.get("account_ids") or []))
    if not explicit_ids:
        return None
    res = await db.execute(
        select(Account.id).where(
            Account.id.in_(sorted(explicit_ids)),
            Account.owner_user_id == owner_user_id,
        )
    )
    found = set(res.scalars().all())
    missing = [str(aid) for aid in sorted(explicit_ids) if aid not in found]
    if missing:
        return f"角色中引用的账号 ID {', '.join(missing)} 不存在或不属于当前管理员"
    return None


@router.get("")
async def list_playbooks(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await PlaybookService.get_all(db, current_user.id, skip=skip, limit=limit)
    total = await PlaybookService.count(db, current_user.id)
    return success_response(
        PlaybookListResponse(
            items=[PlaybookService.build_playbook_out(pb) for pb in items],
            total=total,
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

    role_err = await _validate_roles_ownership(db, current_user.id, body.roles)
    if role_err:
        return error_response(role_err)

    try:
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
    return success_response(PlaybookService.build_playbook_out(fresh or pb).model_dump())


# R08：以下静态/运行子路由必须注册在 /{playbook_id} 之前
@router.post("/test-regex")
async def test_playbook_regex(
    body: TestRegexRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
):
    _ = current_user
    res = await test_regex_in_subprocess(
        body.sample_text,
        extract_vars=body.extract_vars,
        required_vars=body.required_vars,
        success_keywords=body.success_keywords,
        failure_keywords=body.failure_keywords,
        human_verify_keywords=body.human_verify_keywords,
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
):
    ok, msg, run = await playbook_executor.cancel_run(
        run_id, current_user.id, async_session_factory
    )
    if not ok:
        return error_response(msg)
    return success_response(
        PlaybookService.build_run_out(run).model_dump() if run else {"run_id": run_id},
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
        return error_response("Playbook not found")
    return success_response(PlaybookService.build_playbook_out(pb).model_dump())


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

    if "roles" in updates and updates["roles"] is not None:
        role_err = await _validate_roles_ownership(db, current_user.id, updates["roles"])
        if role_err:
            return error_response(role_err)

    try:
        pb = await PlaybookService.update(
            db,
            playbook_id,
            current_user.id,
            sync_scheduler=False,
            **updates,
        )
        if not pb:
            await db.rollback()
            return error_response("Playbook not found")
        await db.commit()
    except ValueError as exc:
        await db.rollback()
        return error_response(str(exc))
    except Exception as exc:
        await db.rollback()
        return error_response(f"更新剧本失败: {exc}")

    await PlaybookService.sync_scheduler_job(pb)
    fresh = await PlaybookService.get_by_id(db, pb.id, current_user.id)
    return success_response(PlaybookService.build_playbook_out(fresh or pb).model_dump())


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

    try:
        run = await playbook_executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=current_user.id,
            db_factory=make_session_factory(db),
            override_vars=body.vars if body else None,
            wait_completion=False,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=bool(body.ignore_rate_limit_check) if body else False,
        )
    except PlaybookCapacityBlockedError as exc:
        return error_response(
            str(exc),
            data={
                "rate_limit_blocked": True,
                "capacity_check": exc.capacity_check.model_dump(),
            },
        )
    except MaintenanceBlockedError as exc:
        return error_response(str(exc))
    if not run:
        return error_response("触发剧本运行失败")
    return success_response(
        {"run_id": run.id, "status": run.status},
        message="协同剧本已开始执行",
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
    return success_response(PlaybookService.build_playbook_out(fresh or pb).model_dump())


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
    return success_response(PlaybookService.build_playbook_out(fresh or pb).model_dump())
