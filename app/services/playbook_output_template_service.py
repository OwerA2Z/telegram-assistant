from __future__ import annotations

import copy
import json
from typing import Any, Iterable, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.playbook import Playbook
from app.models.playbook_output_template import (
    PlaybookOutputTemplate,
    PlaybookOutputTemplateMountPoint,
    PlaybookOutputTemplateType,
)
from app.models.system_setting import SystemSetting
from app.schemas.output_template import (
    OutputTemplateOut,
    OutputTemplateReferenceItem,
    PlaybookOutputTemplateMountOut,
    validate_output_template_config,
    validate_template_mount_compatibility,
)
from app.schemas.playbook import DEFAULT_PRE_SEND_DELAY_SECONDS
from app.services.output_template_presets import BUILTIN_OUTPUT_TEMPLATE_PRESETS
from app.services.template_renderer import parse_json_dict, parse_json_list

SEED_SETTING_PREFIX = "output_templates_seeded_user_"


class OutputTemplateReferencedByPlaybookError(ValueError):
    def __init__(self, referencing_playbooks: list[dict[str, Any]]) -> None:
        self.referencing_playbooks = referencing_playbooks
        names = "、".join(
            f"#{pb['id']} {pb['name']}" for pb in referencing_playbooks
        )
        super().__init__(
            f"该共用输出模板正被协同剧本引用（{names}），请先在相关剧本中取消挂载后再删除"
        )


def parse_playbook_mounts(raw: Any) -> list[dict[str, Any]]:
    """安全解析剧本 output_template_mounts_json 为规范字典列表。"""
    if raw is None:
        return []
    items = parse_json_list(raw) if isinstance(raw, str) else list(raw)
    result: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict) and item.get("template_id") is not None:
            result.append(
                {
                    "template_id": int(item["template_id"]),
                    "mount_point": str(item.get("mount_point") or ""),
                    "enabled": bool(item.get("enabled", True)),
                }
            )
    return result


def expand_playbook_with_output_templates(
    steps: list[dict[str, Any]],
    mounted_entries: list[tuple[dict[str, Any], PlaybookOutputTemplate | dict[str, Any]]],
) -> dict[str, Any]:
    """
    共用输出模板统一展开纯函数（深拷贝，绝不修改原 steps）：
    - 完整执行顺序：effective_steps = before_steps + copy(steps) + after_steps；
    - before_first_send 冻结为独立运行期唤醒元数据 output_template_warmup（取首条生效项，其余记入 skipped_notes）；
    - 仅处理 mount.enabled=True 且 template.is_active=True 的挂载项。
    """
    before_steps: list[dict[str, Any]] = []
    after_steps: list[dict[str, Any]] = []
    output_template_warmup: Optional[dict[str, Any]] = None
    skipped_notes: list[str] = []

    for mount_idx, (mount, tpl) in enumerate(mounted_entries):
        if not bool(mount.get("enabled", True)):
            continue

        if isinstance(tpl, dict):
            tpl_id = int(tpl["id"])
            tpl_code = str(tpl.get("code") or "")
            tpl_name = str(tpl.get("name") or "")
            tpl_type = str(tpl.get("template_type") or "")
            tpl_active = bool(tpl.get("is_active", True))
            raw_cfg = tpl.get("config")
            cfg = raw_cfg if isinstance(raw_cfg, dict) else parse_json_dict(tpl.get("config_json"))
        else:
            tpl_id = int(tpl.id)
            tpl_code = str(tpl.code)
            tpl_name = str(tpl.name)
            tpl_type = str(tpl.template_type)
            tpl_active = bool(tpl.is_active)
            cfg = parse_json_dict(tpl.config_json)

        if not tpl_active:
            skipped_notes.append(f"模板 #{tpl_id}({tpl_name}) 已停用，本次跳过")
            continue

        mount_point = str(mount.get("mount_point") or "")
        if (
            mount_point == PlaybookOutputTemplateMountPoint.BEFORE_FIRST_SEND.value
            and tpl_type == PlaybookOutputTemplateType.PRE_SEND_WARMUP.value
        ):
            cmd = str(cfg.get("pre_send_command") or "").strip()
            if not cmd:
                skipped_notes.append(f"模板 #{tpl_id}({tpl_name}) 缺少前置唤醒命令，已跳过")
                continue
            if output_template_warmup is not None:
                skipped_notes.append(
                    f"模板 #{tpl_id}({tpl_name}) 为重复的“首条发信前”唤醒挂载，仅保留排在最前的唤醒模板"
                )
                continue
            raw_delay = cfg.get("pre_send_delay_seconds", DEFAULT_PRE_SEND_DELAY_SECONDS)
            delay = max(0.0, float(raw_delay if raw_delay is not None else DEFAULT_PRE_SEND_DELAY_SECONDS))
            output_template_warmup = {
                "template_id": tpl_id,
                "template_code": tpl_code,
                "template_name": tpl_name,
                "pre_send_command": cmd,
                "pre_send_delay_seconds": delay,
            }
            continue

        if (
            mount_point
            in (
                PlaybookOutputTemplateMountPoint.BEFORE_STEPS.value,
                PlaybookOutputTemplateMountPoint.AFTER_STEPS.value,
            )
            and tpl_type == PlaybookOutputTemplateType.STEP_SNIPPET.value
        ):
            snippet_steps = cfg.get("steps") or []
            if not isinstance(snippet_steps, list):
                continue
            target_bucket = (
                before_steps
                if mount_point == PlaybookOutputTemplateMountPoint.BEFORE_STEPS.value
                else after_steps
            )
            for s_idx, raw_step in enumerate(snippet_steps):
                if not isinstance(raw_step, dict):
                    continue
                cloned = copy.deepcopy(raw_step)
                orig_id = str(cloned.get("id") or f"s{s_idx}").strip()
                cloned["id"] = f"tpl_{tpl_id}_{mount_idx}_{orig_id}"[:100]
                target_bucket.append(cloned)

    effective_steps = before_steps + copy.deepcopy(steps) + after_steps
    return {
        "effective_steps": effective_steps,
        "output_template_warmup": output_template_warmup,
        "skipped_notes": skipped_notes,
    }


class PlaybookOutputTemplateService:

    @staticmethod
    def _seed_key(owner_user_id: int) -> str:
        return f"{SEED_SETTING_PREFIX}{int(owner_user_id)}"

    @staticmethod
    async def ensure_presets_seeded(
        db: AsyncSession, owner_user_id: int
    ) -> list[PlaybookOutputTemplate]:
        """首次使用时幂等播种内置预设；一旦记录已初始化标记，删除/编辑后绝不复活。"""
        seed_key = PlaybookOutputTemplateService._seed_key(owner_user_id)
        existing_flag = await db.get(SystemSetting, seed_key)
        if existing_flag is not None:
            return []

        existing_codes_res = await db.execute(
            select(PlaybookOutputTemplate.code).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id
            )
        )
        existing_codes = set(existing_codes_res.scalars().all())

        created: list[PlaybookOutputTemplate] = []
        for preset in BUILTIN_OUTPUT_TEMPLATE_PRESETS:
            if preset["code"] in existing_codes:
                continue
            tpl = PlaybookOutputTemplate(
                owner_user_id=owner_user_id,
                code=preset["code"],
                name=preset["name"],
                description=preset["description"],
                template_type=preset["template_type"],
                default_mount_point=preset["default_mount_point"],
                config_json=json.dumps(preset["config"], ensure_ascii=False),
                is_preset=True,
                is_active=bool(preset.get("is_active", True)),
            )
            db.add(tpl)
            created.append(tpl)

        db.add(
            SystemSetting(
                key=seed_key,
                value="1",
                description="共用输出模板内置预设已完成初始化",
            )
        )
        await db.flush()
        return created

    @staticmethod
    async def restore_presets(
        db: AsyncSession, owner_user_id: int
    ) -> tuple[list[PlaybookOutputTemplate], list[str]]:
        """按 code 幂等补齐缺失内置预设，不覆盖用户已存在或已修改的同 code 模板。"""
        existing_codes_res = await db.execute(
            select(PlaybookOutputTemplate.code).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id
            )
        )
        existing_codes = set(existing_codes_res.scalars().all())

        restored: list[PlaybookOutputTemplate] = []
        skipped_codes: list[str] = []
        for preset in BUILTIN_OUTPUT_TEMPLATE_PRESETS:
            if preset["code"] in existing_codes:
                skipped_codes.append(preset["code"])
                continue
            tpl = PlaybookOutputTemplate(
                owner_user_id=owner_user_id,
                code=preset["code"],
                name=preset["name"],
                description=preset["description"],
                template_type=preset["template_type"],
                default_mount_point=preset["default_mount_point"],
                config_json=json.dumps(preset["config"], ensure_ascii=False),
                is_preset=True,
                is_active=bool(preset.get("is_active", True)),
            )
            db.add(tpl)
            restored.append(tpl)

        seed_key = PlaybookOutputTemplateService._seed_key(owner_user_id)
        if await db.get(SystemSetting, seed_key) is None:
            db.add(
                SystemSetting(
                    key=seed_key,
                    value="1",
                    description="共用输出模板内置预设已完成初始化",
                )
            )
        await db.flush()
        for item in restored:
            await db.refresh(item)
        return restored, skipped_codes

    @staticmethod
    async def get_by_id(
        db: AsyncSession, template_id: int, owner_user_id: int
    ) -> Optional[PlaybookOutputTemplate]:
        res = await db.execute(
            select(PlaybookOutputTemplate).where(
                PlaybookOutputTemplate.id == template_id,
                PlaybookOutputTemplate.owner_user_id == owner_user_id,
            )
        )
        return res.scalar_one_or_none()

    @staticmethod
    async def get_by_code(
        db: AsyncSession, owner_user_id: int, code: str
    ) -> Optional[PlaybookOutputTemplate]:
        res = await db.execute(
            select(PlaybookOutputTemplate).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id,
                PlaybookOutputTemplate.code == code,
            )
        )
        return res.scalar_one_or_none()

    @staticmethod
    async def list_all(
        db: AsyncSession, owner_user_id: int
    ) -> list[PlaybookOutputTemplate]:
        res = await db.execute(
            select(PlaybookOutputTemplate)
            .where(PlaybookOutputTemplate.owner_user_id == owner_user_id)
            .order_by(PlaybookOutputTemplate.is_preset.desc(), PlaybookOutputTemplate.id.asc())
        )
        return list(res.scalars().all())

    @staticmethod
    async def get_referencing_playbooks_map(
        db: AsyncSession, owner_user_id: int
    ) -> dict[int, list[dict[str, Any]]]:
        """扫描当前 owner 全部剧本的挂载记录，构建 template_id -> 引用剧本列表映射。"""
        res = await db.execute(
            select(
                Playbook.id,
                Playbook.code,
                Playbook.name,
                Playbook.output_template_mounts_json,
            )
            .where(Playbook.owner_user_id == owner_user_id)
            .order_by(Playbook.id.asc())
        )
        ref_map: dict[int, list[dict[str, Any]]] = {}
        for pb_id, pb_code, pb_name, mounts_json in res.all():
            mounts = parse_playbook_mounts(mounts_json)
            seen_tids: set[int] = set()
            for m in mounts:
                tid = int(m["template_id"])
                if tid in seen_tids:
                    continue
                seen_tids.add(tid)
                ref_map.setdefault(tid, []).append(
                    {"id": int(pb_id), "code": str(pb_code), "name": str(pb_name)}
                )
        return ref_map

    @staticmethod
    async def get_referencing_playbooks(
        db: AsyncSession, template_id: int, owner_user_id: int
    ) -> list[dict[str, Any]]:
        ref_map = await PlaybookOutputTemplateService.get_referencing_playbooks_map(
            db, owner_user_id
        )
        return list(ref_map.get(int(template_id), []))

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        *,
        code: str,
        name: str,
        description: str,
        template_type: str,
        default_mount_point: str,
        config: dict[str, Any],
        is_active: bool = True,
    ) -> PlaybookOutputTemplate:
        clean_code = code.strip()
        if await PlaybookOutputTemplateService.get_by_code(db, owner_user_id, clean_code):
            raise ValueError(f"模板代码 '{clean_code}' 已存在")
        validate_template_mount_compatibility(template_type, default_mount_point)
        clean_config = validate_output_template_config(template_type, config)

        tpl = PlaybookOutputTemplate(
            owner_user_id=owner_user_id,
            code=clean_code,
            name=name.strip(),
            description=description or "",
            template_type=template_type,
            default_mount_point=default_mount_point,
            config_json=json.dumps(clean_config, ensure_ascii=False),
            is_preset=False,
            is_active=bool(is_active),
        )
        db.add(tpl)
        await db.flush()
        await db.refresh(tpl)
        return tpl

    @staticmethod
    async def update(
        db: AsyncSession,
        template_id: int,
        owner_user_id: int,
        **updates: Any,
    ) -> Optional[PlaybookOutputTemplate]:
        tpl = await PlaybookOutputTemplateService.get_by_id(
            db, template_id, owner_user_id
        )
        if not tpl:
            return None

        merged_code = (
            str(updates["code"]).strip()
            if updates.get("code") is not None
            else tpl.code
        )
        if merged_code != tpl.code:
            dup = await PlaybookOutputTemplateService.get_by_code(
                db, owner_user_id, merged_code
            )
            if dup and dup.id != tpl.id:
                raise ValueError(f"模板代码 '{merged_code}' 已被占用")

        merged_type = (
            str(updates["template_type"])
            if updates.get("template_type") is not None
            else tpl.template_type
        )
        merged_mp = (
            str(updates["default_mount_point"])
            if updates.get("default_mount_point") is not None
            else tpl.default_mount_point
        )
        merged_cfg = (
            updates["config"]
            if updates.get("config") is not None
            else parse_json_dict(tpl.config_json)
        )

        # 若更改了 template_type，且该模板已被剧本挂载到不兼容挂载点，必须拒绝以保证挂载一致性
        if merged_type != tpl.template_type:
            refs = await PlaybookOutputTemplateService.get_referencing_playbooks(
                db, tpl.id, owner_user_id
            )
            if refs:
                names = "、".join(f"#{r['id']} {r['name']}" for r in refs)
                raise ValueError(
                    f"该模板正被剧本引用（{names}），不允许变更模板类型"
                )

        validate_template_mount_compatibility(merged_type, merged_mp)
        clean_cfg = validate_output_template_config(merged_type, merged_cfg)

        merged_active = (
            bool(updates["is_active"])
            if updates.get("is_active") is not None
            else bool(tpl.is_active)
        )

        # CR-C03：模板内容/类型/启用态变化时，在 owner_write_guard 保护下立即校验所有引用剧本的展开配置
        # （防保存后在真实发信中途因缺失 target_role / 重名步骤 ID 等越过保存期校验才失败）
        should_revalidate_refs = (
            merged_active
            and (
                updates.get("config") is not None
                or updates.get("template_type") is not None
                or updates.get("default_mount_point") is not None
                or (updates.get("is_active") is not None and not tpl.is_active)
            )
        )
        if should_revalidate_refs:
            from app.services.playbook_service import PlaybookService

            pb_res = await db.execute(
                select(Playbook)
                .where(Playbook.owner_user_id == owner_user_id)
                .order_by(Playbook.id.asc())
            )
            referencing_pbs: list[tuple[Playbook, list[dict[str, Any]]]] = []
            for pb in pb_res.scalars().all():
                mounts = parse_playbook_mounts(getattr(pb, "output_template_mounts_json", "[]"))
                if any(int(m["template_id"]) == tpl.id and m.get("enabled", True) for m in mounts):
                    referencing_pbs.append((pb, mounts))

            if referencing_pbs:
                all_tids = sorted(
                    {
                        int(m["template_id"])
                        for _pb, mounts in referencing_pbs
                        for m in mounts
                    }
                )
                tpl_res = await db.execute(
                    select(PlaybookOutputTemplate).where(
                        PlaybookOutputTemplate.owner_user_id == owner_user_id,
                        PlaybookOutputTemplate.id.in_(all_tids),
                    )
                )
                tpl_map = {t.id: t for t in tpl_res.scalars().all()}
                candidate_tpl = PlaybookOutputTemplate(
                    id=tpl.id,
                    owner_user_id=tpl.owner_user_id,
                    code=merged_code,
                    name=(
                        str(updates["name"]).strip()
                        if updates.get("name") is not None
                        else tpl.name
                    ),
                    description=(
                        str(updates["description"])
                        if updates.get("description") is not None
                        else tpl.description
                    ),
                    template_type=merged_type,
                    default_mount_point=merged_mp,
                    config_json=json.dumps(clean_cfg, ensure_ascii=False),
                    is_preset=tpl.is_preset,
                    is_active=merged_active,
                )
                tpl_map[tpl.id] = candidate_tpl

                for pb, mounts in referencing_pbs:
                    entries = [
                        (m, tpl_map[int(m["template_id"])])
                        for m in mounts
                        if int(m["template_id"]) in tpl_map
                    ]
                    roles_cfg = parse_json_dict(pb.roles_json)
                    expanded = expand_playbook_with_output_templates(
                        parse_json_list(pb.steps_json), entries
                    )
                    try:
                        PlaybookService.validate_playbook_config(
                            code=pb.code,
                            trigger_type=str(pb.trigger_type),
                            trigger_config=pb.trigger_config or "{}",
                            roles=roles_cfg,
                            steps=expanded["effective_steps"],
                            on_failure_steps=parse_json_list(pb.on_failure_steps_json),
                            vars=parse_json_dict(pb.vars_json),
                            exclusive_lock=bool(pb.exclusive_lock),
                            quota_period=str(getattr(pb, "quota_period", None) or "none"),
                            quota_max_runs=getattr(pb, "quota_max_runs", None),
                            quota_reset_time=str(getattr(pb, "quota_reset_time", None) or "00:00"),
                            quota_week_start_day=int(getattr(pb, "quota_week_start_day", None) or 1),
                        )
                    except ValueError as exc:
                        raise ValueError(
                            f"无法保存：引用该模板的剧本「{pb.name}」(#{pb.id}) 展开后配置无效：{exc}"
                        ) from exc

        tpl.code = merged_code
        if updates.get("name") is not None:
            tpl.name = str(updates["name"]).strip()
        if updates.get("description") is not None:
            tpl.description = str(updates["description"])
        tpl.template_type = merged_type
        tpl.default_mount_point = merged_mp
        tpl.config_json = json.dumps(clean_cfg, ensure_ascii=False)
        if updates.get("is_active") is not None:
            tpl.is_active = merged_active

        await db.flush()
        await db.refresh(tpl)
        return tpl

    @staticmethod
    async def delete(
        db: AsyncSession, template_id: int, owner_user_id: int
    ) -> bool:
        """必须在 owner_write_guard(db, owner_user_id, scope='output_template_mounts') 内调用。"""
        tpl = await PlaybookOutputTemplateService.get_by_id(
            db, template_id, owner_user_id
        )
        if not tpl:
            return False
        refs = await PlaybookOutputTemplateService.get_referencing_playbooks(
            db, template_id, owner_user_id
        )
        if refs:
            raise OutputTemplateReferencedByPlaybookError(refs)
        await db.delete(tpl)
        await db.flush()
        return True

    @staticmethod
    async def validate_and_resolve_mounts(
        db: AsyncSession,
        owner_user_id: int,
        raw_mounts: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], PlaybookOutputTemplate]]]:
        """校验挂载列表：所有模板必须存在且归属当前 owner，挂载点与模板类型严格匹配。"""
        if not raw_mounts:
            return [], []

        normalized: list[dict[str, Any]] = []
        seen_pairs: set[tuple[int, str]] = set()
        tids: list[int] = []
        for idx, m in enumerate(raw_mounts):
            if not isinstance(m, dict):
                raise ValueError(f"第 {idx + 1} 条共用模板挂载配置必须为对象")
            raw_tid = m.get("template_id")
            if type(raw_tid) is not int or raw_tid < 1:
                raise ValueError(f"第 {idx + 1} 条共用模板挂载的 template_id 必须为正整数")
            mp = str(m.get("mount_point") or "").strip()
            if mp not in (
                PlaybookOutputTemplateMountPoint.BEFORE_FIRST_SEND.value,
                PlaybookOutputTemplateMountPoint.BEFORE_STEPS.value,
                PlaybookOutputTemplateMountPoint.AFTER_STEPS.value,
            ):
                raise ValueError(f"第 {idx + 1} 条共用模板挂载的挂载点 '{mp}' 无效")
            pair = (raw_tid, mp)
            if pair in seen_pairs:
                raise ValueError(f"共用模板 #{raw_tid} 在挂载点 '{mp}' 重复挂载")
            seen_pairs.add(pair)
            tids.append(raw_tid)
            normalized.append(
                {
                    "template_id": raw_tid,
                    "mount_point": mp,
                    "enabled": bool(m.get("enabled", True)),
                }
            )

        unique_tids = sorted(set(tids))
        res = await db.execute(
            select(PlaybookOutputTemplate).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id,
                PlaybookOutputTemplate.id.in_(unique_tids),
            )
        )
        tpl_map = {t.id: t for t in res.scalars().all()}
        missing = [str(tid) for tid in unique_tids if tid not in tpl_map]
        if missing:
            raise ValueError(
                f"引用的共用输出模板 ID {', '.join(missing)} 不存在或不属于当前管理员"
            )

        entries: list[tuple[dict[str, Any], PlaybookOutputTemplate]] = []
        enabled_warmup_count = 0
        for m in normalized:
            tpl = tpl_map[m["template_id"]]
            validate_template_mount_compatibility(tpl.template_type, m["mount_point"])
            if (
                m.get("enabled", True)
                and tpl.template_type == PlaybookOutputTemplateType.PRE_SEND_WARMUP.value
            ):
                enabled_warmup_count += 1
                if enabled_warmup_count > 1:
                    raise ValueError(
                        "同一剧本仅允许启用 1 个前置唤醒模板，请停用或移除多余的唤醒模板"
                    )
            entries.append((m, tpl))
        return normalized, entries

    @staticmethod
    async def load_templates_map_for_playbooks(
        db: AsyncSession,
        owner_user_id: int,
        playbooks: Iterable[Playbook],
    ) -> dict[int, PlaybookOutputTemplate]:
        """批量加载一批剧本挂载涉及的全部共用模板，零 N+1 查询。"""
        tids: set[int] = set()
        for pb in playbooks:
            for m in parse_playbook_mounts(getattr(pb, "output_template_mounts_json", "[]")):
                tids.add(int(m["template_id"]))
        if not tids:
            return {}
        res = await db.execute(
            select(PlaybookOutputTemplate).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id,
                PlaybookOutputTemplate.id.in_(sorted(tids)),
            )
        )
        return {t.id: t for t in res.scalars().all()}

    @staticmethod
    def build_mount_out_list(
        mounts: list[dict[str, Any]],
        templates_map: dict[int, PlaybookOutputTemplate],
    ) -> list[PlaybookOutputTemplateMountOut]:
        out: list[PlaybookOutputTemplateMountOut] = []
        for m in mounts:
            tid = int(m["template_id"])
            tpl = templates_map.get(tid)
            out.append(
                PlaybookOutputTemplateMountOut(
                    template_id=tid,
                    mount_point=str(m["mount_point"]),
                    enabled=bool(m.get("enabled", True)),
                    template_code=tpl.code if tpl else None,
                    template_name=tpl.name if tpl else None,
                    template_type=tpl.template_type if tpl else None,
                    template_active=bool(tpl.is_active) if tpl else None,
                )
            )
        return out

    @staticmethod
    def build_out(
        tpl: PlaybookOutputTemplate,
        *,
        referencing_playbooks: Optional[list[dict[str, Any]]] = None,
    ) -> OutputTemplateOut:
        refs = referencing_playbooks or []
        return OutputTemplateOut(
            id=tpl.id,
            code=tpl.code,
            name=tpl.name,
            description=tpl.description or "",
            template_type=tpl.template_type,
            default_mount_point=tpl.default_mount_point,
            config=parse_json_dict(tpl.config_json),
            is_preset=bool(tpl.is_preset),
            is_active=bool(tpl.is_active),
            referencing_playbook_count=len(refs),
            referencing_playbooks=[
                OutputTemplateReferenceItem(**r) for r in refs
            ],
            created_at=tpl.created_at,
            updated_at=tpl.updated_at,
        )
