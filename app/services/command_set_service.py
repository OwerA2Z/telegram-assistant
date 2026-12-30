from contextlib import nullcontext
import hashlib
import json
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.account import Account
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_output_template import PlaybookOutputTemplate
from app.models.task import Task, TaskStatus
from app.schemas.command_set import (
    CommandSetBundleV1,
    CommandSetConflictMode,
    CommandSetDiffItem,
    CommandSetImportResult,
)
from app.schemas.output_template import validate_template_mount_compatibility
from app.services.owner_lock import owner_write_guard
from app.services.playbook_output_template_service import (
    PlaybookOutputTemplateService,
    parse_playbook_mounts,
)
from app.services.playbook_service import PlaybookService
from app.services.task_service import TaskService
from app.services.task_set_schedule import (
    DEFAULT_INTERVAL_SECONDS,
    normalize_manual_interval_config,
)
from app.services.template_renderer import parse_json_dict, parse_json_list
from app.workers.scheduler import build_trigger


VALID_CONFLICT_MODES: tuple[str, ...] = ("preserve", "skip", "overwrite")
PRESERVED_TASK_FIELDS: tuple[str, ...] = ("all_task_config",)
PRESERVED_PLAYBOOK_SKIP_FIELDS: tuple[str, ...] = ("all_playbook_config",)
PRESERVED_PLAYBOOK_MERGE_FIELDS: tuple[str, ...] = (
    "name",
    "schedule",
    "roles",
    "group_bot",
    "is_active",
    "quota",
    "vars",
    "lock_policy",
    "output_template_mounts",
)


class CommandSetValidationError(ValueError):
    """命令集 JSON 校验或资源解析失败。"""


class CommandSetSchedulerSyncError(RuntimeError):
    """命令集配置已提交，但部分任务调度对账失败。"""

    def __init__(self, message: str, *, result, failed_task_ids: list[int], errors: dict[int, str]):
        super().__init__(message)
        self.result = result
        self.failed_task_ids = failed_task_ids
        self.errors = errors


class CommandSetService:
    """
    命令集 JSON 导入/导出服务（CR-05 / CR-C06）：
    - dry_run=True：纯只读校验并预览 create/update diff，零数据库写操作与零调度器变动；
    - dry_run=False：单事务内 sync_scheduler=False 全量 upsert，commit 成功后才统一刷新 APScheduler；
    - 群组解析严格条目优先（条目的 group_name 不被 defaults.group_id 压过）；
    - 导出全量无 1000 条截断、无 code 历史任务无碰撞稳定回导且不复制旧任务、暂停任务状态保真。
    """

    @staticmethod
    def _normalize_trigger_config(raw: dict[str, Any] | str) -> str:
        if isinstance(raw, str):
            raw_str = raw.strip() or "{}"
            parsed = json.loads(raw_str)
            if not isinstance(parsed, dict):
                raise CommandSetValidationError("trigger_config 必须为 JSON 对象")
            return json.dumps(parsed, ensure_ascii=False)
        if isinstance(raw, dict):
            return json.dumps(raw, ensure_ascii=False)
        raise CommandSetValidationError("trigger_config 格式无效")

    @staticmethod
    async def _resolve_group(
        db: AsyncSession,
        owner_user_id: int,
        group_id: Optional[int],
        group_name: Optional[str],
        default_group_id: Optional[int],
        default_group_name: Optional[str],
        label: str,
    ) -> Group:
        # CR-C06：条目自身指定 group_id 或 group_name 时优先使用条目配置，不被 defaults.group_id 覆盖
        item_name = group_name.strip() if isinstance(group_name, str) and group_name.strip() else None
        def_name = (
            default_group_name.strip()
            if isinstance(default_group_name, str) and default_group_name.strip()
            else None
        )

        if group_id is not None or item_name is not None:
            target_id = group_id
            target_name = item_name
        else:
            target_id = default_group_id
            target_name = def_name

        if target_id is not None:
            res = await db.execute(
                select(Group).where(
                    Group.id == target_id,
                    Group.owner_user_id == owner_user_id,
                )
            )
            group = res.scalar_one_or_none()
            if not group:
                raise CommandSetValidationError(
                    f"{label}: 群组 ID={target_id} 不存在或不属于当前管理员"
                )
            return group

        if target_name:
            res = await db.execute(
                select(Group).where(
                    Group.name == target_name,
                    Group.owner_user_id == owner_user_id,
                )
            )
            groups = list(res.scalars().all())
            if not groups:
                raise CommandSetValidationError(
                    f"{label}: 找不到名为 '{target_name}' 的群组，请先在群组管理中创建"
                )
            if len(groups) > 1:
                raise CommandSetValidationError(
                    f"{label}: 存在多个同名群组 '{target_name}'，请改用 group_id 明确指定"
                )
            return groups[0]

        raise CommandSetValidationError(f"{label}: 必须通过 group_id 或 group_name 指定目标群组")

    @staticmethod
    async def _validate_owned_accounts(
        db: AsyncSession,
        owner_user_id: int,
        account_ids: list[int],
        label: str,
    ) -> None:
        unique_ids = sorted({int(aid) for aid in account_ids if aid is not None})
        if not unique_ids:
            return
        res = await db.execute(
            select(Account.id).where(
                Account.id.in_(unique_ids),
                Account.owner_user_id == owner_user_id,
            )
        )
        found = set(res.scalars().all())
        missing = [str(aid) for aid in unique_ids if aid not in found]
        if missing:
            raise CommandSetValidationError(
                f"{label}: 账号 ID {', '.join(missing)} 不存在或不属于当前管理员"
            )

    @staticmethod
    def _validate_and_normalize_task_trigger(
        trigger_type: str,
        raw_trigger_config: Optional[dict[str, Any] | str],
        label: str,
        *,
        omitted: bool = False,
    ) -> str:
        if raw_trigger_config is None:
            if omitted:
                try:
                    return TaskService.validate_and_normalize_schedule_config(
                        trigger_type,
                        None,
                        allow_omitted_default=True,
                    )
                except ValueError as exc:
                    raise CommandSetValidationError(f"{label}: 触发器配置无效: {exc}") from exc
            if trigger_type == "interval":
                raise CommandSetValidationError(
                    f"{label}: 触发器配置无效: 固定间隔周期不能为空，请至少配置小时、分钟或秒"
                )
            raw_trigger_config = {}

        if trigger_type == "interval":
            if isinstance(raw_trigger_config, str):
                raw_str = raw_trigger_config
            elif isinstance(raw_trigger_config, dict):
                raw_str = json.dumps(raw_trigger_config, ensure_ascii=False)
            else:
                raise CommandSetValidationError(
                    f"{label}: 触发器配置无效: trigger_config 格式无效"
                )
            try:
                return TaskService.validate_and_normalize_schedule_config(
                    trigger_type,
                    raw_str,
                    allow_omitted_default=False,
                )
            except ValueError as exc:
                raise CommandSetValidationError(f"{label}: 触发器配置无效: {exc}") from exc

        try:
            normalized_str = CommandSetService._normalize_trigger_config(raw_trigger_config)
        except Exception as exc:
            raise CommandSetValidationError(f"{label}: 触发器配置无效: {exc}") from exc
        CommandSetService._validate_trigger(trigger_type, normalized_str, label)
        return normalized_str

    @staticmethod
    def _validate_trigger(trigger_type: str, trigger_config: str, label: str) -> None:
        if trigger_type == "manual":
            return
        dummy = type("_Dummy", (), {"trigger_type": trigger_type, "trigger_config": trigger_config})()
        try:
            build_trigger(dummy)
        except Exception as exc:
            raise CommandSetValidationError(f"{label}: 触发器配置无效: {exc}") from exc

    @staticmethod
    async def import_bundle(
        db: AsyncSession,
        owner_user_id: int,
        bundle: CommandSetBundleV1,
        *,
        dry_run: bool = False,
        conflict_mode: CommandSetConflictMode = "preserve",
    ) -> CommandSetImportResult:
        if conflict_mode not in VALID_CONFLICT_MODES:
            raise CommandSetValidationError(
                f"不支持的冲突处理模式 conflict_mode='{conflict_mode}'，仅支持 preserve / skip / overwrite"
            )
        # CR-04：正式导入（dry_run=False）与模板删除共享同 owner 串行保护直至 commit，
        # dry_run=True 纯只读不加写锁。
        guard_cm = (
            nullcontext()
            if dry_run
            else owner_write_guard(db, owner_user_id, scope="output_template_mounts")
        )
        async with guard_cm:
            result, affected_tasks, affected_playbooks = (
                await CommandSetService._import_bundle_core(
                    db,
                    owner_user_id,
                    bundle,
                    dry_run=dry_run,
                    conflict_mode=conflict_mode,
                )
            )

        if dry_run:
            return result

        if affected_tasks:
            from app.db.session import make_session_factory
            from app.workers.scheduler import reconcile_task_jobs

            reconcile_res = await reconcile_task_jobs(
                [t.id for t in affected_tasks],
                db_factory=make_session_factory(db),
            )
            if not reconcile_res.ok:
                for pb in affected_playbooks:
                    await PlaybookService.sync_scheduler_job(pb)
                raise CommandSetSchedulerSyncError(
                    "命令集已保存，但部分任务调度对账失败，请重试恢复或重启调度器",
                    result=result,
                    failed_task_ids=reconcile_res.failed_task_ids,
                    errors=reconcile_res.errors,
                )
        for pb in affected_playbooks:
            await PlaybookService.sync_scheduler_job(pb)

        return result

    @staticmethod
    async def _import_bundle_core(
        db: AsyncSession,
        owner_user_id: int,
        bundle: CommandSetBundleV1,
        *,
        dry_run: bool = False,
        conflict_mode: CommandSetConflictMode = "preserve",
    ) -> tuple[CommandSetImportResult, list[Task], list[Playbook]]:
        if conflict_mode not in VALID_CONFLICT_MODES:
            raise CommandSetValidationError(
                f"不支持的冲突处理模式 conflict_mode='{conflict_mode}'，仅支持 preserve / skip / overwrite"
            )

        defaults = bundle.defaults
        seen_task_codes: set[str] = set()
        seen_playbook_codes: set[str] = set()
        diff_items: list[CommandSetDiffItem] = []
        warnings: list[str] = []

        prepared_tasks: list[tuple[Optional[Task], dict[str, Any], CommandSetDiffItem]] = []
        prepared_playbooks: list[
            tuple[Optional[Playbook], dict[str, Any], CommandSetDiffItem, bool]
        ] = []
        tasks_created = 0
        tasks_updated = 0
        tasks_skipped = 0
        playbooks_created = 0
        playbooks_updated = 0
        playbooks_skipped = 0

        # 预加载当前 owner 模板 code -> 对象映射（位于锁内，防并发删模板 TOCTOU）
        tpl_res = await db.execute(
            select(PlaybookOutputTemplate).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id
            )
        )
        tpl_by_code = {t.code: t for t in tpl_res.scalars().all()}

        # 1. 全量前置校验（dry_run 与 正式导入完全共用）
        for t_item in bundle.tasks:
            code = t_item.code.strip()
            if not code:
                raise CommandSetValidationError("任务 code 不能为空白字符串")
            if code in seen_task_codes:
                raise CommandSetValidationError(f"导入包内存在重复的任务 code: {code}")
            seen_task_codes.add(code)

            label = f"任务[{code}]"

            # CR-C06：严格按 (owner_user_id, code) 匹配；普通 code 绝不凭数字 id 覆盖历史无 code 任务；
            # 仅当显式携带同源 legacy_task_id + 匹配的 legacy_source_fingerprint 且 code 为 legacy_task_{id} 前缀时才允许回绑旧任务。
            # 所有 conflict_mode 均强制先执行上述安全校验。
            existing = await TaskService.get_by_code(db, owner_user_id, code)
            if existing is None and t_item.legacy_task_id is not None:
                expected_prefix = f"legacy_task_{t_item.legacy_task_id}"
                if not (code == expected_prefix or code.startswith(f"{expected_prefix}_")):
                    raise CommandSetValidationError(
                        f"{label}: 普通 code 任务禁止通过 legacy_task_id={t_item.legacy_task_id} 回绑历史任务"
                    )
                if not t_item.legacy_source_fingerprint:
                    raise CommandSetValidationError(
                        f"{label}: 缺少 legacy_source_fingerprint，无法确认同源历史任务，拒绝回绑"
                    )
                candidate = await TaskService.get_owned_by_id(
                    db, t_item.legacy_task_id, owner_user_id
                )
                if candidate is None:
                    raise CommandSetValidationError(
                        f"{label}: 指定的历史任务 legacy_task_id={t_item.legacy_task_id} 不存在，拒绝跨环境模糊导入"
                    )
                if candidate.task_set_id is not None:
                    raise CommandSetValidationError(
                        f"{label}: 目标任务 id={candidate.id} 属于任务集合受管派生任务，禁止通过命令集回绑覆盖"
                    )
                if candidate.code is not None:
                    raise CommandSetValidationError(
                        f"{label}: 目标任务 id={candidate.id} 已绑定 code='{candidate.code}'，拒绝冲突回绑"
                    )
                expected_fp = CommandSetService._legacy_task_fingerprint(candidate)
                if t_item.legacy_source_fingerprint != expected_fp:
                    raise CommandSetValidationError(
                        f"{label}: 历史任务 id={candidate.id} 同源指纹不匹配（可能来自其他环境），拒绝静默覆盖"
                    )
                existing = candidate

            # preserve / skip 模式下命中已有普通任务直接跳过，保留全部运行配置且不因模板默认群/账号缺失误报错
            if existing is not None and conflict_mode in ("preserve", "skip"):
                tasks_skipped += 1
                diff_items.append(
                    CommandSetDiffItem(
                        resource_type="task",
                        code=code,
                        name=existing.name,
                        action="skip",
                        id=existing.id,
                        preserved_fields=list(PRESERVED_TASK_FIELDS),
                    )
                )
                continue

            group = await CommandSetService._resolve_group(
                db,
                owner_user_id,
                t_item.group_id,
                t_item.group_name,
                defaults.group_id,
                defaults.group_name,
                label,
            )

            if t_item.account_selector is None and t_item.account_id is None:
                raise CommandSetValidationError(f"{label}: 必须指定 account_selector 或 account_id")
            if t_item.account_id is not None:
                await CommandSetService._validate_owned_accounts(
                    db, owner_user_id, [t_item.account_id], label
                )
            if t_item.account_selector is not None and t_item.account_selector.mode == "explicit":
                await CommandSetService._validate_owned_accounts(
                    db, owner_user_id, t_item.account_selector.account_ids, label
                )

            messages_norm = TaskService.normalize_messages(t_item.messages, t_item.message_content)
            if not messages_norm:
                raise CommandSetValidationError(f"{label}: 至少需配置一条非空消息")

            trigger_cfg_str = CommandSetService._validate_and_normalize_task_trigger(
                t_item.trigger_type,
                t_item.trigger_config,
                label,
                omitted="trigger_config" not in getattr(t_item, "model_fields_set", set()),
            )

            effective_normalize_dot = (
                t_item.normalize_dot_prefix
                if t_item.normalize_dot_prefix is not None
                else (
                    defaults.normalize_dot_prefix
                    if defaults.normalize_dot_prefix is not None
                    else False
                )
            )
            effective_bot = (
                t_item.bot_identifier if t_item.bot_identifier is not None else defaults.bot_identifier
            )

            # CR-C06：暂停状态保真，防止已暂停任务回导复活为运行态
            if t_item.status == TaskStatus.PAUSED or not t_item.is_active:
                effective_status = (
                    t_item.status
                    if t_item.status in (TaskStatus.PAUSED, TaskStatus.COMPLETED, TaskStatus.FAILED)
                    else TaskStatus.PAUSED
                )
                effective_is_active = False
            else:
                effective_status = t_item.status or TaskStatus.ACTIVE
                effective_is_active = effective_status == TaskStatus.ACTIVE

            payload = {
                "code": code,
                "name": t_item.name,
                "group_id": group.id,
                "account_id": t_item.account_id,
                "account_selector": (
                    t_item.account_selector.model_dump() if t_item.account_selector is not None else None
                ),
                "trigger_type": t_item.trigger_type,
                "trigger_config": trigger_cfg_str,
                "daily_window_start": t_item.daily_window_start,
                "daily_window_end": t_item.daily_window_end,
                "stagger_min_seconds": t_item.stagger_min_seconds,
                "stagger_max_seconds": max(t_item.stagger_max_seconds, t_item.stagger_min_seconds),
                "conflict_policy": t_item.conflict_policy,
                "skip_duplicate_enqueue": t_item.skip_duplicate_enqueue,
                "send_strategy": t_item.send_strategy,
                "random_delay_min": t_item.random_delay_min,
                "random_delay_max": max(t_item.random_delay_max, t_item.random_delay_min),
                "max_retries": t_item.max_retries,
                "capture_reply": t_item.capture_reply,
                "bot_identifier": effective_bot,
                "pause_keywords": t_item.pause_keywords,
                "normalize_dot_prefix": bool(effective_normalize_dot),
                "status": effective_status,
                "is_active": effective_is_active,
                "messages": messages_norm,
            }
            diff_item = CommandSetDiffItem(
                resource_type="task",
                code=code,
                name=t_item.name,
                action="update" if existing else "create",
                id=existing.id if existing else None,
                preserved_fields=[],
            )
            if existing is not None:
                tasks_updated += 1
            else:
                tasks_created += 1
            prepared_tasks.append((existing, payload, diff_item))
            diff_items.append(diff_item)

        for pb_item in bundle.playbooks:
            code = pb_item.code.strip()
            if not code:
                raise CommandSetValidationError("剧本 code 不能为空白字符串")
            if code in seen_playbook_codes:
                raise CommandSetValidationError(f"导入包内存在重复的剧本 code: {code}")
            seen_playbook_codes.add(code)

            label = f"剧本[{code}]"
            existing = await PlaybookService.get_by_code(db, owner_user_id, code)

            # skip 模式命中已有剧本直接跳过
            if existing is not None and conflict_mode == "skip":
                playbooks_skipped += 1
                diff_items.append(
                    CommandSetDiffItem(
                        resource_type="playbook",
                        code=code,
                        name=existing.name,
                        action="skip",
                        id=existing.id,
                        preserved_fields=list(PRESERVED_PLAYBOOK_SKIP_FIELDS),
                    )
                )
                continue

            # preserve 模式命中已有剧本：保留本地全部运行配置与名称，按名合并 roles、按键合并 vars，仅升级模板步骤与描述
            if existing is not None and conflict_mode == "preserve":
                existing_roles = parse_json_dict(existing.roles_json)
                existing_vars = parse_json_dict(existing.vars_json)
                incoming_roles = {k: v.model_dump() for k, v in pb_item.roles.items()}
                incoming_vars = dict(pb_item.vars)

                merged_roles: dict[str, Any] = dict(existing_roles)
                added_role_names: list[str] = []
                for role_name, role_cfg in incoming_roles.items():
                    if role_name not in merged_roles:
                        merged_roles[role_name] = role_cfg
                        added_role_names.append(role_name)

                merged_vars: dict[str, Any] = dict(incoming_vars)
                merged_vars.update(existing_vars)

                new_steps = [s.model_dump() for s in pb_item.steps]
                new_cleanup = [s.model_dump() for s in pb_item.on_failure_steps]

                existing_trigger_config = existing.trigger_config or "{}"
                existing_sched_count = int(getattr(existing, "schedule_run_count", None) or 1)
                existing_sched_interval = int(
                    getattr(existing, "schedule_run_interval_seconds", None) or 60
                )
                existing_sched_continue = bool(
                    getattr(existing, "schedule_continue_on_error", False)
                )
                existing_quota_period = getattr(existing, "quota_period", None) or "none"
                existing_quota_max_runs = (
                    None
                    if existing_quota_period == "none"
                    else getattr(existing, "quota_max_runs", None)
                )
                existing_quota_reset_time = getattr(existing, "quota_reset_time", None) or "00:00"
                existing_quota_week_start_day = int(
                    getattr(existing, "quota_week_start_day", None) or 1
                )

                try:
                    PlaybookService.validate_playbook_config(
                        code=code,
                        trigger_type=existing.trigger_type,
                        trigger_config=existing_trigger_config,
                        roles=merged_roles,
                        steps=new_steps,
                        on_failure_steps=new_cleanup,
                        vars=merged_vars,
                        exclusive_lock=bool(existing.exclusive_lock),
                        schedule_run_count=existing_sched_count,
                        schedule_run_interval_seconds=existing_sched_interval,
                        schedule_continue_on_error=existing_sched_continue,
                        quota_period=existing_quota_period,
                        quota_max_runs=existing_quota_max_runs,
                        quota_reset_time=existing_quota_reset_time,
                        quota_week_start_day=existing_quota_week_start_day,
                    )
                except ValueError as exc:
                    raise CommandSetValidationError(f"{label}: {exc}") from exc

                # 统一校验保留的本地 output_template_mounts 与新版 steps 展开后的兼容性（dry_run 与 apply 100% 对齐）
                existing_mounts = parse_playbook_mounts(
                    getattr(existing, "output_template_mounts_json", "[]")
                )
                try:
                    _, mounted_entries = (
                        await PlaybookOutputTemplateService.validate_and_resolve_mounts(
                            db, owner_user_id, existing_mounts
                        )
                    )
                except ValueError as exc:
                    raise CommandSetValidationError(
                        f"{label}（校验本地共用输出模板挂载）: {exc}"
                    ) from exc

                if mounted_entries:
                    from app.services.playbook_output_template_service import (
                        expand_playbook_with_output_templates,
                    )

                    expanded = expand_playbook_with_output_templates(
                        new_steps, mounted_entries
                    )
                    try:
                        PlaybookService.validate_playbook_config(
                            code=code,
                            trigger_type=existing.trigger_type,
                            trigger_config=existing_trigger_config,
                            roles=merged_roles,
                            steps=expanded["effective_steps"],
                            on_failure_steps=new_cleanup,
                            vars=merged_vars,
                            exclusive_lock=bool(existing.exclusive_lock),
                            schedule_run_count=existing_sched_count,
                            schedule_run_interval_seconds=existing_sched_interval,
                            schedule_continue_on_error=existing_sched_continue,
                            quota_period=existing_quota_period,
                            quota_max_runs=existing_quota_max_runs,
                            quota_reset_time=existing_quota_reset_time,
                            quota_week_start_day=existing_quota_week_start_day,
                        )
                    except ValueError as exc:
                        raise CommandSetValidationError(
                            f"{label}（展开共用输出模板后）: {exc}"
                        ) from exc

                try:
                    ts_refs = await PlaybookService.validate_roles_resources(
                        db,
                        owner_user_id,
                        merged_roles,
                        check_explicit=bool(added_role_names),
                        check_task_set=True,
                        label_prefix=f"{label}.",
                    )
                except ValueError as exc:
                    raise CommandSetValidationError(str(exc)) from exc

                added_role_set = set(added_role_names)
                for r_name in added_role_names:
                    warnings.append(
                        f"{label}: 新版模板新增角色 '{r_name}'，已按模板默认补入，请前往剧本配置核对并绑定账号"
                    )
                for r_name, ts_id, ts_name in ts_refs:
                    if r_name in added_role_set:
                        warnings.append(
                            f"{label}.角色[{r_name}] 引用任务集合 #{ts_id}（{ts_name}），跨环境导入请核对目标任务集合是否一致"
                        )

                payload: dict[str, Any] = {
                    "description": pb_item.description,
                    "vars": merged_vars,
                    "steps": new_steps,
                    "on_failure_steps": new_cleanup,
                }
                if added_role_names:
                    payload["roles"] = merged_roles

                diff_item = CommandSetDiffItem(
                    resource_type="playbook",
                    code=code,
                    name=existing.name,
                    action="update",
                    id=existing.id,
                    preserved_fields=list(PRESERVED_PLAYBOOK_MERGE_FIELDS),
                )
                playbooks_updated += 1
                # preserve 模式未修改调度与启停，sync_scheduler_after=False 避免冗余刷新 APScheduler
                prepared_playbooks.append((existing, payload, diff_item, False))
                diff_items.append(diff_item)
                continue

            # 创建新剧本 或 overwrite 全量覆盖已有剧本
            group = await CommandSetService._resolve_group(
                db,
                owner_user_id,
                pb_item.group_id,
                pb_item.group_name,
                defaults.group_id,
                defaults.group_name,
                label,
            )

            roles_dumped = {k: v.model_dump() for k, v in pb_item.roles.items()}
            trigger_cfg_str = CommandSetService._normalize_trigger_config(pb_item.trigger_config)
            raw_sched_count = getattr(pb_item, "schedule_run_count", None)
            raw_sched_interval = getattr(pb_item, "schedule_run_interval_seconds", None)
            raw_sched_continue = getattr(pb_item, "schedule_continue_on_error", None)
            eff_sched_count = raw_sched_count if raw_sched_count is not None else 1
            eff_sched_interval = raw_sched_interval if raw_sched_interval is not None else 60
            eff_sched_continue = raw_sched_continue if raw_sched_continue is not None else False
            try:
                PlaybookService.validate_playbook_config(
                    code=code,
                    trigger_type=pb_item.trigger_type,
                    trigger_config=trigger_cfg_str,
                    roles=roles_dumped,
                    steps=[s.model_dump() for s in pb_item.steps],
                    on_failure_steps=[s.model_dump() for s in pb_item.on_failure_steps],
                    vars=dict(pb_item.vars),
                    exclusive_lock=pb_item.exclusive_lock,
                    schedule_run_count=eff_sched_count,
                    schedule_run_interval_seconds=eff_sched_interval,
                    schedule_continue_on_error=eff_sched_continue,
                    quota_period=pb_item.quota_period,
                    quota_max_runs=pb_item.quota_max_runs,
                    quota_reset_time=pb_item.quota_reset_time,
                    quota_week_start_day=pb_item.quota_week_start_day,
                )
            except ValueError as exc:
                raise CommandSetValidationError(f"{label}: {exc}") from exc

            try:
                ts_refs = await PlaybookService.validate_roles_resources(
                    db,
                    owner_user_id,
                    roles_dumped,
                    check_explicit=True,
                    check_task_set=True,
                    label_prefix=f"{label}.",
                )
            except ValueError as exc:
                raise CommandSetValidationError(str(exc)) from exc

            for r_name, ts_id, ts_name in ts_refs:
                warnings.append(
                    f"{label}.角色[{r_name}] 引用任务集合 #{ts_id}（{ts_name}），跨环境导入请核对目标任务集合是否一致"
                )

            effective_normalize_dot = (
                pb_item.normalize_dot_prefix
                if pb_item.normalize_dot_prefix is not None
                else (
                    defaults.normalize_dot_prefix
                    if defaults.normalize_dot_prefix is not None
                    else True
                )
            )
            effective_bot = (
                pb_item.bot_identifier if pb_item.bot_identifier is not None else defaults.bot_identifier
            )
            effective_hv = (
                pb_item.human_verify_keywords
                if pb_item.human_verify_keywords is not None
                else (
                    defaults.human_verify_keywords
                    if defaults.human_verify_keywords is not None
                    else ["自证", "验证码", "举报机器人"]
                )
            )

            # R09：output_template_mounts=None（旧版 JSON 省略该字段）更新已有剧本时保留原挂载，
            # 显式传 [] 清空挂载；传入非空列表时按 (owner_user_id, template_code) 解析。
            resolved_mounts: Optional[list[dict[str, Any]]] = None
            if pb_item.output_template_mounts is not None:
                resolved_mounts = []
                seen_mount_pairs: set[tuple[int, str]] = set()
                for m_item in pb_item.output_template_mounts:
                    tpl = tpl_by_code.get(m_item.template_code)
                    if tpl is None:
                        raise CommandSetValidationError(
                            f"{label}: 引用的共用输出模板 code='{m_item.template_code}' 不存在或不属于当前管理员"
                        )
                    try:
                        validate_template_mount_compatibility(
                            tpl.template_type, m_item.mount_point
                        )
                    except ValueError as exc:
                        raise CommandSetValidationError(f"{label}: {exc}") from exc
                    pair = (tpl.id, m_item.mount_point)
                    if pair in seen_mount_pairs:
                        raise CommandSetValidationError(
                            f"{label}: 共用输出模板 '{m_item.template_code}' 在挂载点 '{m_item.mount_point}' 重复挂载"
                        )
                    seen_mount_pairs.add(pair)
                    resolved_mounts.append(
                        {
                            "template_id": tpl.id,
                            "mount_point": m_item.mount_point,
                            "enabled": bool(m_item.enabled),
                        }
                    )
            elif existing is None:
                resolved_mounts = []

            payload = {
                "code": code,
                "name": pb_item.name,
                "description": pb_item.description,
                "group_id": group.id,
                "bot_identifier": effective_bot,
                "trigger_type": pb_item.trigger_type,
                "trigger_config": trigger_cfg_str,
                "daily_window_start": pb_item.daily_window_start,
                "daily_window_end": pb_item.daily_window_end,
                "quota_period": pb_item.quota_period,
                "quota_max_runs": pb_item.quota_max_runs,
                "quota_reset_time": pb_item.quota_reset_time,
                "quota_week_start_day": pb_item.quota_week_start_day,
                "is_active": pb_item.is_active,
                "exclusive_lock": pb_item.exclusive_lock,
                "max_lock_ttl_seconds": pb_item.max_lock_ttl_seconds,
                "cancel_queued_conflict_tasks": pb_item.cancel_queued_conflict_tasks,
                "normalize_dot_prefix": bool(effective_normalize_dot),
                "human_verify_keywords": list(effective_hv),
                "vars": dict(pb_item.vars),
                "roles": {k: v.model_dump() for k, v in pb_item.roles.items()},
                "steps": [s.model_dump() for s in pb_item.steps],
                "on_failure_steps": [s.model_dump() for s in pb_item.on_failure_steps],
            }
            if raw_sched_count is not None:
                payload["schedule_run_count"] = raw_sched_count
            elif existing is None:
                payload["schedule_run_count"] = 1
            if raw_sched_interval is not None:
                payload["schedule_run_interval_seconds"] = raw_sched_interval
            elif existing is None:
                payload["schedule_run_interval_seconds"] = 60
            if raw_sched_continue is not None:
                payload["schedule_continue_on_error"] = raw_sched_continue
            elif existing is None:
                payload["schedule_continue_on_error"] = False

            mounted_entries: list[tuple[dict[str, Any], PlaybookOutputTemplate]] = []
            if resolved_mounts is not None:
                payload["output_template_mounts"] = resolved_mounts
                # 同步校验展开后的步骤与剧本角色兼容性（防止片段引用了不存在的角色）
                tpl_id_map = {t.id: t for t in tpl_by_code.values()}
                mounted_entries = [
                    (m, tpl_id_map[m["template_id"]])
                    for m in resolved_mounts
                    if m["template_id"] in tpl_id_map
                ]
            elif existing is not None:
                # CR-01：overwrite 更新已有剧本且省略 output_template_mounts 时，
                # 仍保留本地挂载不写入 payload，但须在 dry_run 与正式导入预检中统一展开本地挂载校验，
                # 确保与 PlaybookService.update 校验结果 100% 一致。
                existing_mounts = parse_playbook_mounts(
                    getattr(existing, "output_template_mounts_json", "[]")
                )
                try:
                    _, mounted_entries = (
                        await PlaybookOutputTemplateService.validate_and_resolve_mounts(
                            db, owner_user_id, existing_mounts
                        )
                    )
                except ValueError as exc:
                    raise CommandSetValidationError(
                        f"{label}（校验本地共用输出模板挂载）: {exc}"
                    ) from exc

            if mounted_entries:
                from app.services.playbook_output_template_service import (
                    expand_playbook_with_output_templates,
                )

                expanded = expand_playbook_with_output_templates(
                    payload["steps"], mounted_entries
                )
                try:
                    PlaybookService.validate_playbook_config(
                        code=code,
                        trigger_type=pb_item.trigger_type,
                        trigger_config=trigger_cfg_str,
                        roles=roles_dumped,
                        steps=expanded["effective_steps"],
                        on_failure_steps=payload["on_failure_steps"],
                        vars=dict(pb_item.vars),
                        exclusive_lock=pb_item.exclusive_lock,
                        schedule_run_count=eff_sched_count,
                        schedule_run_interval_seconds=eff_sched_interval,
                        schedule_continue_on_error=eff_sched_continue,
                        quota_period=pb_item.quota_period,
                        quota_max_runs=pb_item.quota_max_runs,
                        quota_reset_time=pb_item.quota_reset_time,
                        quota_week_start_day=pb_item.quota_week_start_day,
                    )
                except ValueError as exc:
                    raise CommandSetValidationError(
                        f"{label}（展开共用输出模板后）: {exc}"
                    ) from exc

            diff_item = CommandSetDiffItem(
                resource_type="playbook",
                code=code,
                name=pb_item.name,
                action="update" if existing else "create",
                id=existing.id if existing else None,
                preserved_fields=[],
            )
            if existing is not None:
                playbooks_updated += 1
            else:
                playbooks_created += 1
            prepared_playbooks.append((existing, payload, diff_item, True))
            diff_items.append(diff_item)

        result = CommandSetImportResult(
            dry_run=dry_run,
            conflict_mode=conflict_mode,
            pack_name=bundle.pack_name,
            tasks_created=tasks_created,
            tasks_updated=tasks_updated,
            tasks_skipped=tasks_skipped,
            playbooks_created=playbooks_created,
            playbooks_updated=playbooks_updated,
            playbooks_skipped=playbooks_skipped,
            items=diff_items,
            warnings=warnings,
        )

        if dry_run:
            return result, [], []

        # 2. 正式导入：单事务内 sync_scheduler=False 全量 upsert -> commit -> 再统一刷调度器（CR-05）
        affected_tasks: list[Task] = []
        affected_playbooks: list[Playbook] = []
        try:
            for existing, payload, diff_item in prepared_tasks:
                if existing is not None:
                    updated = await TaskService.update(
                        db,
                        existing.id,
                        owner_user_id,
                        sync_scheduler=False,
                        **payload,
                    )
                    if updated:
                        affected_tasks.append(updated)
                        diff_item.id = updated.id
                else:
                    created = await TaskService.create(
                        db,
                        owner_user_id=owner_user_id,
                        sync_scheduler=False,
                        **payload,
                    )
                    affected_tasks.append(created)
                    diff_item.id = created.id

            for existing, payload, diff_item, sync_scheduler_after in prepared_playbooks:
                if existing is not None:
                    updated = await PlaybookService.update(
                        db,
                        existing.id,
                        owner_user_id,
                        sync_scheduler=False,
                        **payload,
                    )
                    if updated:
                        if sync_scheduler_after:
                            affected_playbooks.append(updated)
                        diff_item.id = updated.id
                else:
                    created = await PlaybookService.create(
                        db,
                        owner_user_id=owner_user_id,
                        sync_scheduler=False,
                        **payload,
                    )
                    if sync_scheduler_after:
                        affected_playbooks.append(created)
                    diff_item.id = created.id

            await db.commit()
        except Exception:
            await db.rollback()
            raise

        return result, affected_tasks, affected_playbooks

    @staticmethod
    def _export_task_trigger_config(
        trigger_type: str,
        raw_trigger_config: Optional[str],
    ) -> dict[str, Any]:
        """CR-02：导出普通任务触发器配置；interval 存量空 {} 按运行语义导出 {"seconds": 3600}，
        合法时分秒组合归一化为 {"seconds": N}，损坏 JSON/非法配置不洗白为合法值。"""
        if trigger_type != "interval":
            try:
                parsed = json.loads(raw_trigger_config or "{}")
                return parsed if isinstance(parsed, dict) else {}
            except (TypeError, ValueError):
                return {}

        if raw_trigger_config is None or (
            isinstance(raw_trigger_config, str) and not raw_trigger_config.strip()
        ):
            return {"seconds": DEFAULT_INTERVAL_SECONDS}

        try:
            parsed = json.loads(raw_trigger_config)
        except (TypeError, ValueError):
            # 损坏 JSON 绝不洗白为合法 3600
            return {}

        if not isinstance(parsed, dict):
            return {}

        if len(parsed) == 0:
            # 存量老库 {} 按运行期 3600s 语义导出，保证回导不中断
            return {"seconds": DEFAULT_INTERVAL_SECONDS}

        try:
            return normalize_manual_interval_config(parsed)
        except ValueError:
            # 非法/超界/未知键等配置原样导出，不伪装为有效默认配置
            return parsed

    @staticmethod
    def _legacy_task_fingerprint(task: Task) -> str:
        """为历史无 code 任务生成同源校验指纹，防止异源环境同数字 ID 误覆盖。"""
        created_part = (
            task.created_at.replace(tzinfo=None).isoformat()
            if getattr(task, "created_at", None) is not None
            else ""
        )
        raw = (
            f"legacy-task|{task.owner_user_id}|{task.id}|{created_part}|"
            f"{task.group_id}|{task.name}|{task.message_content}"
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _allocate_non_colliding_code(base_id: int, used_codes: set[str]) -> str:
        candidate = f"legacy_task_{base_id}"
        if candidate not in used_codes:
            used_codes.add(candidate)
            return candidate
        suffix = 2
        while f"{candidate}_{suffix}" in used_codes:
            suffix += 1
        allocated = f"{candidate}_{suffix}"
        used_codes.add(allocated)
        return allocated

    @staticmethod
    async def export_bundle(
        db: AsyncSession,
        owner_user_id: int,
        *,
        pack_name: str = "exported-command-set",
    ) -> dict[str, Any]:
        # D07 / CR-C06：全量查询普通手动任务（排除任务集合受管派生任务，无 1000 条截断）
        tasks_res = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(
                Task.owner_user_id == owner_user_id,
                Task.task_set_id.is_(None),
            )
            .order_by(Task.id.asc())
        )
        tasks = list(tasks_res.scalars().all())

        pbs_res = await db.execute(
            select(Playbook)
            .options(selectinload(Playbook.group))
            .where(Playbook.owner_user_id == owner_user_id)
            .order_by(Playbook.id.asc())
        )
        playbooks = list(pbs_res.scalars().all())

        groups_res = await db.execute(select(Group).where(Group.owner_user_id == owner_user_id))
        group_map = {g.id: g.name for g in groups_res.scalars().all()}

        tpl_res = await db.execute(
            select(PlaybookOutputTemplate).where(
                PlaybookOutputTemplate.owner_user_id == owner_user_id
            )
        )
        tpl_code_by_id = {t.id: t.code for t in tpl_res.scalars().all()}

        # 收集已有全部非空 code，确保为历史无 code 任务生成的标识绝对无碰撞
        used_task_codes = {t.code.strip() for t in tasks if t.code and t.code.strip()}

        exported_tasks: list[dict[str, Any]] = []
        for t in tasks:
            out = TaskService.build_task_out(t)
            trig_cfg = CommandSetService._export_task_trigger_config(
                out.trigger_type, out.trigger_config
            )

            is_legacy_no_code = not (out.code and out.code.strip())
            export_code = (
                CommandSetService._allocate_non_colliding_code(out.id, used_task_codes)
                if is_legacy_no_code
                else out.code.strip()
            )
            effective_active = bool(out.is_active and out.status == TaskStatus.ACTIVE)

            t_dict: dict[str, Any] = {
                "code": export_code,
                "name": out.name,
                "group_id": out.group_id,
                "group_name": group_map.get(out.group_id) if out.group_id else None,
                "account_id": out.account_id,
                "account_selector": out.account_selector,
                "trigger_type": out.trigger_type,
                "trigger_config": trig_cfg,
                "daily_window_start": out.daily_window_start,
                "daily_window_end": out.daily_window_end,
                "stagger_min_seconds": out.stagger_min_seconds,
                "stagger_max_seconds": out.stagger_max_seconds,
                "conflict_policy": out.conflict_policy,
                "skip_duplicate_enqueue": out.skip_duplicate_enqueue,
                "send_strategy": out.send_strategy,
                "random_delay_min": out.random_delay_min,
                "random_delay_max": out.random_delay_max,
                "max_retries": out.max_retries,
                "capture_reply": out.capture_reply,
                "bot_identifier": out.bot_identifier,
                "pause_keywords": out.pause_keywords,
                "normalize_dot_prefix": out.normalize_dot_prefix,
                "status": out.status,
                "is_active": effective_active,
                "messages": [
                    {
                        "content": m.content,
                        "delay_after_min": m.delay_after_min,
                        "delay_after_max": m.delay_after_max,
                    }
                    for m in out.messages
                ],
            }
            if is_legacy_no_code:
                t_dict["legacy_task_id"] = out.id
                t_dict["legacy_source_fingerprint"] = CommandSetService._legacy_task_fingerprint(t)
            exported_tasks.append(t_dict)

        exported_playbooks: list[dict[str, Any]] = []
        for pb in playbooks:
            try:
                trig_cfg = json.loads(pb.trigger_config or "{}")
            except (TypeError, ValueError):
                trig_cfg = {}
            pb_dict: dict[str, Any] = {
                "code": pb.code,
                "name": pb.name,
                "description": pb.description or "",
                "group_id": pb.group_id,
                "group_name": group_map.get(pb.group_id) if pb.group_id else None,
                "bot_identifier": pb.bot_identifier,
                "trigger_type": pb.trigger_type,
                "trigger_config": trig_cfg,
                "daily_window_start": pb.daily_window_start,
                "daily_window_end": pb.daily_window_end,
                "schedule_run_count": int(getattr(pb, "schedule_run_count", None) or 1),
                "schedule_run_interval_seconds": int(
                    getattr(pb, "schedule_run_interval_seconds", None) or 60
                ),
                "schedule_continue_on_error": bool(
                    getattr(pb, "schedule_continue_on_error", False)
                ),
                "quota_period": str(getattr(pb, "quota_period", None) or "none"),
                "quota_max_runs": getattr(pb, "quota_max_runs", None),
                "quota_reset_time": str(getattr(pb, "quota_reset_time", None) or "00:00"),
                "quota_week_start_day": int(getattr(pb, "quota_week_start_day", None) or 1),
                "is_active": bool(pb.is_active),
                "exclusive_lock": bool(pb.exclusive_lock),
                "max_lock_ttl_seconds": int(pb.max_lock_ttl_seconds or 600),
                "cancel_queued_conflict_tasks": bool(pb.cancel_queued_conflict_tasks),
                "normalize_dot_prefix": bool(pb.normalize_dot_prefix),
                "human_verify_keywords": parse_json_list(pb.human_verify_keywords_json),
                "vars": parse_json_dict(pb.vars_json),
                "roles": parse_json_dict(pb.roles_json),
                "steps": parse_json_list(pb.steps_json),
                "on_failure_steps": parse_json_list(pb.on_failure_steps_json),
            }
            raw_mounts = parse_playbook_mounts(
                getattr(pb, "output_template_mounts_json", "[]")
            )
            exported_mounts = [
                {
                    "template_code": tpl_code_by_id[m["template_id"]],
                    "mount_point": m["mount_point"],
                    "enabled": bool(m.get("enabled", True)),
                }
                for m in raw_mounts
                if m["template_id"] in tpl_code_by_id
            ]
            if exported_mounts:
                pb_dict["output_template_mounts"] = exported_mounts
            exported_playbooks.append(pb_dict)

        return {
            "schema_version": "1.0",
            "pack_name": pack_name,
            "defaults": {},
            "tasks": exported_tasks,
            "playbooks": exported_playbooks,
        }
