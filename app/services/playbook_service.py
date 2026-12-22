import json
from typing import Any, Optional

from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.playbook import Playbook, PlaybookTriggerType
from app.models.playbook_run import PlaybookRun
from app.models.playbook_run_step import PlaybookRunStep
from app.schemas.playbook import (
    PlaybookOut,
    PlaybookRunDetailOut,
    PlaybookRunOut,
    PlaybookRunStepOut,
)
from app.services.regex_matcher import RegexValidationError, validate_regex_pattern
from app.services.template_renderer import parse_json_dict, parse_json_list
from app.workers.scheduler import (
    add_playbook_job,
    build_trigger,
    pause_playbook_job,
    remove_playbook_job,
    resume_playbook_job,
)


def _dump_json(value: Any, default: str) -> str:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    if hasattr(value, "model_dump"):
        value = value.model_dump()
    return json.dumps(value, ensure_ascii=False)


def _to_plain_dict(mapping: Any) -> dict[str, Any]:
    if not mapping:
        return {}
    if isinstance(mapping, str):
        return parse_json_dict(mapping)
    return {
        str(k): (v.model_dump() if hasattr(v, "model_dump") else v)
        for k, v in mapping.items()
    }


def _to_plain_list(items: Any) -> list[dict[str, Any]]:
    if not items:
        return []
    if isinstance(items, str):
        return parse_json_list(items)
    return [item.model_dump() if hasattr(item, "model_dump") else item for item in items]


class PlaybookService:
    NON_NULLABLE_UPDATE_FIELDS = {
        "code",
        "name",
        "description",
        "trigger_type",
        "trigger_config",
        "is_active",
        "exclusive_lock",
        "max_lock_ttl_seconds",
        "cancel_queued_conflict_tasks",
        "normalize_dot_prefix",
    }

    @staticmethod
    def validate_steps_regex(steps: list[dict[str, Any]]) -> None:
        for step in steps or []:
            step_dict = step.model_dump() if hasattr(step, "model_dump") else step
            if not isinstance(step_dict, dict):
                continue
            wait_reply = step_dict.get("wait_reply")
            if isinstance(wait_reply, dict):
                for var_name, pattern in (wait_reply.get("extract_vars") or {}).items():
                    try:
                        validate_regex_pattern(str(pattern))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_dict.get('id')} 变量 {var_name} 正则无效: {exc}"
                        ) from exc

    @staticmethod
    def validate_playbook_config(
        *,
        code: str,
        trigger_type: str,
        trigger_config: str,
        roles: dict[str, Any],
        steps: list[dict[str, Any]],
        on_failure_steps: list[dict[str, Any]],
    ) -> None:
        """
        CR-C08：在修改任何 ORM 字段和 flush 之前，完成全量合并配置校验：
        1. code 非空白；
        2. 全部步骤（主步骤与清理步骤）引用的角色存在于 roles；
        3. 全部正则语法与 ReDoS 预检；
        4. 非 manual 触发器可正常构造 APScheduler Trigger。
        """
        if not code or not str(code).strip():
            raise ValueError("剧本 code 不能为空白字符串")

        role_names = set((roles or {}).keys())
        for step in list(steps or []) + list(on_failure_steps or []):
            s_dict = step.model_dump() if hasattr(step, "model_dump") else step
            if not isinstance(s_dict, dict):
                continue
            s_id = s_dict.get("id") or "unknown"
            s_type = s_dict.get("type")
            if s_type == "send_command":
                target_role = s_dict.get("target_role")
                if not target_role or target_role not in role_names:
                    raise ValueError(f"步骤 {s_id} 引用了未定义的角色 '{target_role}'")
            elif s_type == "wait" and s_dict.get("mode") == "bot_keyword_or_timeout":
                obs_role = s_dict.get("observer_role")
                if not obs_role or obs_role not in role_names:
                    raise ValueError(f"等待步骤 {s_id} 引用了未定义的观察角色 '{obs_role}'")

        PlaybookService.validate_steps_regex(steps)
        PlaybookService.validate_steps_regex(on_failure_steps)

        if trigger_type != PlaybookTriggerType.MANUAL:
            try:
                cfg_obj = json.loads(trigger_config or "{}")
                if not isinstance(cfg_obj, dict):
                    raise ValueError("trigger_config 必须为 JSON 对象")
            except (TypeError, ValueError) as exc:
                raise ValueError(f"触发器配置 JSON 无效: {exc}") from exc
            dummy = type(
                "_DummyPB", (), {"trigger_type": trigger_type, "trigger_config": trigger_config}
            )()
            try:
                build_trigger(dummy)
            except Exception as exc:
                raise ValueError(f"触发器配置无效: {exc}") from exc

    @staticmethod
    def build_playbook_out(pb: Playbook) -> PlaybookOut:
        return PlaybookOut(
            id=pb.id,
            code=pb.code,
            name=pb.name,
            description=pb.description or "",
            group_id=pb.group_id,
            group_name=pb.group.name if getattr(pb, "group", None) else None,
            bot_identifier=pb.bot_identifier,
            trigger_type=pb.trigger_type,
            trigger_config=pb.trigger_config or "{}",
            daily_window_start=pb.daily_window_start,
            daily_window_end=pb.daily_window_end,
            is_active=bool(pb.is_active),
            exclusive_lock=bool(pb.exclusive_lock),
            max_lock_ttl_seconds=int(pb.max_lock_ttl_seconds or 600),
            cancel_queued_conflict_tasks=bool(pb.cancel_queued_conflict_tasks),
            normalize_dot_prefix=bool(pb.normalize_dot_prefix),
            human_verify_keywords=parse_json_list(pb.human_verify_keywords_json),
            vars=parse_json_dict(pb.vars_json),
            roles=parse_json_dict(pb.roles_json),
            steps=parse_json_list(pb.steps_json),
            on_failure_steps=parse_json_list(pb.on_failure_steps_json),
            last_run_at=pb.last_run_at,
            created_at=pb.created_at,
            updated_at=pb.updated_at,
        )

    @staticmethod
    def build_run_step_out(step: PlaybookRunStep) -> PlaybookRunStepOut:
        return PlaybookRunStepOut(
            id=step.id,
            run_id=step.run_id,
            step_index=step.step_index,
            step_id=step.step_id,
            step_type=step.step_type,
            phase=step.phase,
            role_name=step.role_name,
            account_id=step.account_id,
            account_name=(
                step.account.name or step.account.phone
                if getattr(step, "account", None)
                else None
            ),
            rendered_command=step.rendered_command,
            telegram_message_id=step.telegram_message_id,
            bot_reply_text=step.bot_reply_text,
            bot_reply_msg_id=step.bot_reply_msg_id,
            extracted_vars=parse_json_dict(step.extracted_vars_json),
            status=step.status,
            error_message=step.error_message,
            duration_ms=step.duration_ms,
            started_at=step.started_at,
            completed_at=step.completed_at,
        )

    @staticmethod
    def build_run_out(run: PlaybookRun) -> PlaybookRunOut:
        snap = parse_json_dict(run.snapshot_json)
        pb_name = run.playbook.name if getattr(run, "playbook", None) else snap.get("name")
        pb_code = run.playbook.code if getattr(run, "playbook", None) else snap.get("code")
        return PlaybookRunOut(
            id=run.id,
            playbook_id=run.playbook_id,
            playbook_name=pb_name,
            playbook_code=pb_code,
            status=run.status,
            current_step_index=run.current_step_index,
            resolved_roles=parse_json_dict(run.resolved_roles_json),
            context_vars=parse_json_dict(run.context_vars_json),
            error_message=run.error_message,
            started_at=run.started_at,
            completed_at=run.completed_at,
            heartbeat_at=run.heartbeat_at,
            created_at=run.created_at,
        )

    @staticmethod
    def build_run_detail_out(run: PlaybookRun) -> PlaybookRunDetailOut:
        base = PlaybookService.build_run_out(run)
        steps = [
            PlaybookService.build_run_step_out(s)
            for s in sorted(getattr(run, "steps", []) or [], key=lambda row: row.id)
        ]
        return PlaybookRunDetailOut(**base.model_dump(), steps=steps)

    @staticmethod
    async def get_by_id(
        db: AsyncSession,
        playbook_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[Playbook]:
        stmt = select(Playbook).options(selectinload(Playbook.group)).where(Playbook.id == playbook_id)
        if owner_user_id is not None:
            stmt = stmt.where(Playbook.owner_user_id == owner_user_id)
        res = await db.execute(stmt)
        return res.scalar_one_or_none()

    @staticmethod
    async def get_by_code(
        db: AsyncSession,
        owner_user_id: int,
        code: str,
    ) -> Optional[Playbook]:
        res = await db.execute(
            select(Playbook)
            .options(selectinload(Playbook.group))
            .where(Playbook.owner_user_id == owner_user_id, Playbook.code == code)
        )
        return res.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 100,
    ) -> list[Playbook]:
        res = await db.execute(
            select(Playbook)
            .options(selectinload(Playbook.group))
            .where(Playbook.owner_user_id == owner_user_id)
            .order_by(Playbook.id.desc())
            .offset(skip)
            .limit(limit)
        )
        return list(res.scalars().all())

    @staticmethod
    async def count(db: AsyncSession, owner_user_id: int) -> int:
        res = await db.execute(
            select(func.count(Playbook.id)).where(Playbook.owner_user_id == owner_user_id)
        )
        return res.scalar() or 0

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
        **kwargs,
    ) -> Playbook:
        code = str(kwargs["code"]).strip()
        trigger_type = kwargs.get("trigger_type", PlaybookTriggerType.MANUAL)
        trigger_config = _dump_json(kwargs.get("trigger_config"), "{}")
        roles_plain = _to_plain_dict(kwargs.pop("roles", {}))
        steps_plain = _to_plain_list(kwargs.pop("steps", []))
        cleanup_plain = _to_plain_list(kwargs.pop("on_failure_steps", []))

        # CR-C08：入库前一次性全量校验合并配置
        PlaybookService.validate_playbook_config(
            code=code,
            trigger_type=trigger_type,
            trigger_config=trigger_config,
            roles=roles_plain,
            steps=steps_plain,
            on_failure_steps=cleanup_plain,
        )

        pb = Playbook(
            owner_user_id=owner_user_id,
            code=code,
            name=str(kwargs["name"]).strip(),
            description=str(kwargs.get("description") or ""),
            group_id=kwargs.get("group_id"),
            bot_identifier=kwargs.get("bot_identifier"),
            trigger_type=trigger_type,
            trigger_config=trigger_config,
            daily_window_start=kwargs.get("daily_window_start"),
            daily_window_end=kwargs.get("daily_window_end"),
            is_active=bool(kwargs.get("is_active", True)),
            exclusive_lock=bool(kwargs.get("exclusive_lock", True)),
            max_lock_ttl_seconds=int(kwargs.get("max_lock_ttl_seconds", 600)),
            cancel_queued_conflict_tasks=bool(kwargs.get("cancel_queued_conflict_tasks", False)),
            normalize_dot_prefix=bool(kwargs.get("normalize_dot_prefix", True)),
            human_verify_keywords_json=_dump_json(
                kwargs.get("human_verify_keywords"), '["自证","验证码","举报机器人"]'
            ),
            vars_json=_dump_json(kwargs.get("vars"), "{}"),
            roles_json=json.dumps(roles_plain, ensure_ascii=False),
            steps_json=json.dumps(steps_plain, ensure_ascii=False),
            on_failure_steps_json=json.dumps(cleanup_plain, ensure_ascii=False),
        )
        db.add(pb)
        await db.flush()

        if sync_scheduler:
            await PlaybookService.sync_scheduler_job(pb)

        logger.info(f"Playbook created: id={pb.id} code={pb.code}")
        return pb

    @staticmethod
    async def update(
        db: AsyncSession,
        playbook_id: int,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
        **kwargs,
    ) -> Optional[Playbook]:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return None

        # CR-C08：先在内存中组装完整合并配置并做全量校验，任何失败不触碰 ORM 对象
        merged_code = (
            str(kwargs["code"]).strip()
            if "code" in kwargs and kwargs["code"] is not None
            else pb.code
        )
        merged_trigger_type = (
            kwargs["trigger_type"]
            if "trigger_type" in kwargs and kwargs["trigger_type"] is not None
            else pb.trigger_type
        )
        merged_trigger_config = (
            _dump_json(kwargs["trigger_config"], "{}")
            if "trigger_config" in kwargs and kwargs["trigger_config"] is not None
            else (pb.trigger_config or "{}")
        )
        merged_roles = (
            _to_plain_dict(kwargs["roles"])
            if "roles" in kwargs and kwargs["roles"] is not None
            else parse_json_dict(pb.roles_json)
        )
        merged_steps = (
            _to_plain_list(kwargs["steps"])
            if "steps" in kwargs and kwargs["steps"] is not None
            else parse_json_list(pb.steps_json)
        )
        merged_cleanup = (
            _to_plain_list(kwargs["on_failure_steps"])
            if "on_failure_steps" in kwargs and kwargs["on_failure_steps"] is not None
            else parse_json_list(pb.on_failure_steps_json)
        )

        PlaybookService.validate_playbook_config(
            code=merged_code,
            trigger_type=merged_trigger_type,
            trigger_config=merged_trigger_config,
            roles=merged_roles,
            steps=merged_steps,
            on_failure_steps=merged_cleanup,
        )

        # 全部校验通过后才写入 ORM 对象
        pb.code = merged_code
        pb.trigger_type = merged_trigger_type
        pb.trigger_config = merged_trigger_config
        if "roles" in kwargs and kwargs["roles"] is not None:
            pb.roles_json = json.dumps(merged_roles, ensure_ascii=False)
        if "steps" in kwargs and kwargs["steps"] is not None:
            pb.steps_json = json.dumps(merged_steps, ensure_ascii=False)
        if "on_failure_steps" in kwargs and kwargs["on_failure_steps"] is not None:
            pb.on_failure_steps_json = json.dumps(merged_cleanup, ensure_ascii=False)
        if "vars" in kwargs and kwargs["vars"] is not None:
            pb.vars_json = _dump_json(kwargs["vars"], "{}")
        if "human_verify_keywords" in kwargs and kwargs["human_verify_keywords"] is not None:
            pb.human_verify_keywords_json = _dump_json(
                kwargs["human_verify_keywords"], '["自证","验证码","举报机器人"]'
            )

        skip_keys = {
            "code",
            "trigger_type",
            "trigger_config",
            "roles",
            "steps",
            "on_failure_steps",
            "vars",
            "human_verify_keywords",
        }
        for key, value in kwargs.items():
            if key in skip_keys:
                continue
            if value is None and key in PlaybookService.NON_NULLABLE_UPDATE_FIELDS:
                continue
            if hasattr(pb, key):
                setattr(pb, key, value)

        await db.flush()
        if sync_scheduler:
            await PlaybookService.sync_scheduler_job(pb)
        return pb

    @staticmethod
    async def sync_scheduler_job(pb: Playbook) -> None:
        if pb.is_active and pb.trigger_type != PlaybookTriggerType.MANUAL:
            await add_playbook_job(pb)
        else:
            await remove_playbook_job(pb.id)

    @staticmethod
    async def delete(db: AsyncSession, playbook_id: int, owner_user_id: int) -> bool:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return False
        await remove_playbook_job(pb.id)
        await db.delete(pb)
        await db.flush()
        return True

    @staticmethod
    async def pause(db: AsyncSession, playbook_id: int, owner_user_id: int) -> Optional[Playbook]:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return None
        pb.is_active = False
        await pause_playbook_job(pb.id)
        await db.flush()
        return pb

    @staticmethod
    async def resume(db: AsyncSession, playbook_id: int, owner_user_id: int) -> Optional[Playbook]:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return None
        pb.is_active = True
        if pb.trigger_type != PlaybookTriggerType.MANUAL:
            resumed = await resume_playbook_job(pb.id)
            if not resumed:
                await add_playbook_job(pb)
        await db.flush()
        return pb

    @staticmethod
    async def list_runs(
        db: AsyncSession,
        owner_user_id: int,
        *,
        playbook_id: Optional[int] = None,
        status: Optional[str] = None,
        skip: int = 0,
        limit: int = 50,
    ) -> tuple[list[PlaybookRun], int]:
        stmt = (
            select(PlaybookRun)
            .options(selectinload(PlaybookRun.playbook))
            .where(PlaybookRun.owner_user_id == owner_user_id)
        )
        count_stmt = select(func.count(PlaybookRun.id)).where(
            PlaybookRun.owner_user_id == owner_user_id
        )
        if playbook_id is not None:
            stmt = stmt.where(PlaybookRun.playbook_id == playbook_id)
            count_stmt = count_stmt.where(PlaybookRun.playbook_id == playbook_id)
        if status:
            stmt = stmt.where(PlaybookRun.status == status)
            count_stmt = count_stmt.where(PlaybookRun.status == status)

        res = await db.execute(
            stmt.order_by(PlaybookRun.id.desc()).offset(skip).limit(limit)
        )
        total_res = await db.execute(count_stmt)
        return list(res.scalars().all()), int(total_res.scalar() or 0)

    @staticmethod
    async def get_run_detail(
        db: AsyncSession,
        run_id: int,
        owner_user_id: int,
    ) -> Optional[PlaybookRun]:
        res = await db.execute(
            select(PlaybookRun)
            .options(
                selectinload(PlaybookRun.playbook),
                selectinload(PlaybookRun.steps).selectinload(PlaybookRunStep.account),
            )
            .where(PlaybookRun.id == run_id, PlaybookRun.owner_user_id == owner_user_id)
        )
        return res.scalar_one_or_none()
