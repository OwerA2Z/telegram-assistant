from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.output_template import (
    OutputTemplateCreate,
    OutputTemplateListResponse,
    OutputTemplateRestorePresetsResponse,
    OutputTemplateUpdate,
)
from app.services.owner_lock import owner_write_guard
from app.services.playbook_output_template_service import (
    OutputTemplateReferencedByPlaybookError,
    PlaybookOutputTemplateService,
)
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/output-templates", tags=["OutputTemplates"])


@router.get("")
async def list_output_templates(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    async with owner_write_guard(db, current_user.id, scope="output_template_seed"):
        seeded = await PlaybookOutputTemplateService.ensure_presets_seeded(
            db, current_user.id
        )
        if seeded:
            await db.commit()

    items = await PlaybookOutputTemplateService.list_all(db, current_user.id)
    ref_map = await PlaybookOutputTemplateService.get_referencing_playbooks_map(
        db, current_user.id
    )
    out_items = [
        PlaybookOutputTemplateService.build_out(
            tpl, referencing_playbooks=ref_map.get(tpl.id, [])
        )
        for tpl in items
    ]
    return success_response(
        OutputTemplateListResponse(items=out_items, total=len(out_items)).model_dump()
    )


@router.post("/restore-presets")
async def restore_preset_output_templates(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    async with owner_write_guard(db, current_user.id, scope="output_template_mounts"):
        restored, skipped_codes = await PlaybookOutputTemplateService.restore_presets(
            db, current_user.id
        )
        await db.commit()

    return success_response(
        OutputTemplateRestorePresetsResponse(
            restored=[
                PlaybookOutputTemplateService.build_out(tpl) for tpl in restored
            ],
            restored_count=len(restored),
            skipped_codes=skipped_codes,
        ).model_dump(),
        message=(
            f"已恢复 {len(restored)} 条内置预设模板"
            if restored
            else "所有内置预设模板均已存在，无需恢复"
        ),
    )


@router.post("")
async def create_output_template(
    body: OutputTemplateCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        tpl = await PlaybookOutputTemplateService.create(
            db,
            current_user.id,
            code=body.code,
            name=body.name,
            description=body.description,
            template_type=body.template_type,
            default_mount_point=body.default_mount_point,
            config=body.config,
            is_active=body.is_active,
        )
        await db.commit()
    except ValueError as exc:
        await db.rollback()
        return error_response(str(exc))

    return success_response(
        PlaybookOutputTemplateService.build_out(tpl).model_dump(),
        message="共用输出模板创建成功",
    )


@router.get("/{template_id}")
async def get_output_template(
    template_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    tpl = await PlaybookOutputTemplateService.get_by_id(
        db, template_id, current_user.id
    )
    if not tpl:
        return error_response("共用输出模板不存在")
    refs = await PlaybookOutputTemplateService.get_referencing_playbooks(
        db, template_id, current_user.id
    )
    return success_response(
        PlaybookOutputTemplateService.build_out(
            tpl, referencing_playbooks=refs
        ).model_dump()
    )


@router.put("/{template_id}")
async def update_output_template(
    template_id: int,
    body: OutputTemplateUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    updates = body.model_dump(exclude_unset=True)
    try:
        async with owner_write_guard(db, current_user.id, scope="output_template_mounts"):
            tpl = await PlaybookOutputTemplateService.update(
                db, template_id, current_user.id, **updates
            )
            if not tpl:
                await db.rollback()
                return error_response("共用输出模板不存在")
            await db.commit()
    except ValueError as exc:
        await db.rollback()
        return error_response(str(exc))

    refs = await PlaybookOutputTemplateService.get_referencing_playbooks(
        db, template_id, current_user.id
    )
    return success_response(
        PlaybookOutputTemplateService.build_out(
            tpl, referencing_playbooks=refs
        ).model_dump(),
        message="共用输出模板更新成功",
    )


@router.delete("/{template_id}")
async def delete_output_template(
    template_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """CR-04：与剧本创建/更新/正式导入共享同 owner 串行保护至 commit，彻底杜绝悬空挂载。"""
    try:
        async with owner_write_guard(db, current_user.id, scope="output_template_mounts"):
            deleted = await PlaybookOutputTemplateService.delete(
                db, template_id, current_user.id
            )
            if not deleted:
                await db.rollback()
                return error_response("共用输出模板不存在")
            await db.commit()
    except OutputTemplateReferencedByPlaybookError as exc:
        await db.rollback()
        return error_response(
            str(exc),
            data={"referencing_playbooks": exc.referencing_playbooks},
        )
    return success_response(message="共用输出模板已删除")
