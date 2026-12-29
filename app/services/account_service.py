import json
from datetime import datetime, timezone
from typing import Optional

from loguru import logger
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.account import Account, AccountStatus, AccountType
from app.models.playbook_quota_cooldown import PlaybookQuotaCooldown
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_account_override import TaskSetAccountOverride
from app.models.task_set_item import TaskSetItem
from app.core.secrets_manager import SecretKeyMismatchError
from app.schemas.account import normalize_telegram_username
from app.services.account_lock_service import lock_db_rows_in_order, three_level_serial_guard
from app.services.session_store import (
    encrypt_secret,
    is_encrypted_secret,
    looks_like_fernet_token,
)
from app.services.task_set_schedule import parse_iso_datetime
from app.services.telethon_client import telethon_manager
from app.services.template_renderer import get_app_timezone


class AccountService:
    NON_NULLABLE_UPDATE_FIELDS = {"account_type", "name", "api_id", "api_hash", "status", "is_active"}
    normalize_telegram_username = staticmethod(normalize_telegram_username)

    @staticmethod
    def _serialize_tags(tags: Optional[list[str]]) -> str:
        if not tags:
            return "[]"
        cleaned = list(dict.fromkeys(str(t).strip() for t in tags if str(t).strip()))
        return json.dumps(cleaned, ensure_ascii=False)

    @staticmethod
    def _serialize_custom_vars(custom_vars: Optional[dict[str, str]]) -> str:
        if not custom_vars:
            return "{}"
        cleaned = {str(k).strip(): str(v) for k, v in custom_vars.items() if str(k).strip()}
        return json.dumps(cleaned, ensure_ascii=False)

    @staticmethod
    async def encrypt_existing_secrets(db: AsyncSession) -> None:
        """将历史或发布窗口写入的明文兼容字段收口为密文；严禁对不可解密的 Fernet 形态密文执行二次加密。"""
        result = await db.execute(select(Account))
        for account in result.scalars():
            if not account.api_hash or is_encrypted_secret(account.api_hash):
                continue
            if looks_like_fernet_token(account.api_hash):
                raise SecretKeyMismatchError(
                    f"账号 {account.id} 的 api_hash 为 Fernet 密文但无法用当前密钥解密，已拒绝二次加密并停止迁移。"
                )
            account.api_hash = encrypt_secret(account.api_hash)
        await db.flush()

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        account_type: str = AccountType.USER,
        name: str = "",
        username: Optional[str] = None,
        phone: Optional[str] = None,
        api_id: int = 0,
        api_hash: str = "",
        tags: Optional[list[str]] = None,
        custom_vars: Optional[dict[str, str]] = None,
    ) -> Account:
        account = Account(
            owner_user_id=owner_user_id,
            account_type=account_type,
            name=name,
            username=normalize_telegram_username(username),
            phone=phone,
            # 兼容旧账户 API 的字段仍可能写入数据库，必须在服务边界加密，
            # 不能依赖调用方自行处理。
            api_id=api_id,
            api_hash=encrypt_secret(api_hash) if api_hash else api_hash,
            tags_json=AccountService._serialize_tags(tags),
            custom_vars_json=AccountService._serialize_custom_vars(custom_vars),
        )
        db.add(account)
        await db.flush()
        logger.info(f"Account created: id={account.id} type={account_type}")
        return account

    @staticmethod
    async def get_by_id(
        db: AsyncSession,
        account_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[Account]:
        stmt = select(Account).where(Account.id == account_id)
        if owner_user_id is not None:
            stmt = stmt.where(Account.owner_user_id == owner_user_id)
        result = await db.execute(stmt)
        return result.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 100,
    ) -> list[Account]:
        result = await db.execute(
            select(Account)
            .where(Account.owner_user_id == owner_user_id)
            .offset(skip)
            .limit(limit)
            .order_by(Account.id.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def count(db: AsyncSession, owner_user_id: int) -> int:
        result = await db.execute(
            select(func.count(Account.id)).where(
                Account.owner_user_id == owner_user_id
            )
        )
        return result.scalar() or 0

    @staticmethod
    async def update(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
        **kwargs,
    ) -> Optional[Account]:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account:
            return None
        for key, value in kwargs.items():
            if key == "tags":
                account.tags_json = AccountService._serialize_tags(value)
                continue
            if key == "custom_vars":
                account.custom_vars_json = AccountService._serialize_custom_vars(value)
                continue
            if key == "username":
                # username 不在 NON_NULLABLE_UPDATE_FIELDS 中，允许显式传 None/空串清空
                account.username = normalize_telegram_username(value)
                continue
            if value is None and key in AccountService.NON_NULLABLE_UPDATE_FIELDS:
                continue
            if hasattr(account, key):
                # 旧 API 可以更新该兼容字段；统一在此加密，避免新增调用方
                # 绕过 API 层时把 Telegram 凭据以明文写入数据库。
                if key == "api_hash" and value:
                    value = encrypt_secret(value)
                setattr(account, key, value)
        await db.flush()
        return account

    @staticmethod
    async def deactivate_for_human_verify(
        db: AsyncSession,
        account_id: int,
        reason: str = "命中反挂机验证关键词，已自动停用账号等待人工处理",
        *,
        _locks_already_held: bool = False,
    ) -> list[int]:
        """
        CR-01 / CR-03 / CR-04 / D05：命中反挂机关键词时在三层锁序下写跨绑定风控事实：
        1. Account.is_active = False、Account.risk_paused = True（保留原因与时间）；
        2. 该账号所有已有 TaskSetAccount.risk_paused = True；
        3. 单账号任务（含受管任务）：保留已有 FAILED 熔断态不覆写，其余置 PAUSED；受管任务置 is_active=False 并递增 managed_version；
        4. 先改状态递增版本，再取消所有待执行 PENDING/DELAYED 队列项。
        """
        if not _locks_already_held:
            set_ids = list(
                (
                    await db.execute(
                        select(TaskSetAccount.task_set_id).where(
                            TaskSetAccount.account_id == account_id
                        )
                    )
                ).scalars().all()
            )
            task_ids = list(
                (
                    await db.execute(
                        select(Task.id).where(
                            Task.account_id == account_id,
                            Task.account_selector_json.is_(None),
                        )
                    )
                ).scalars().all()
            )
            async with three_level_serial_guard(
                account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
            ):
                return await AccountService.deactivate_for_human_verify(
                    db, account_id, reason=reason, _locks_already_held=True
                )

        now = datetime.now(timezone.utc)
        reason_trimmed = (reason or "命中反挂机验证关键词，已自动停用账号")[:4000]

        # 按三层锁序锁定账号、绑定集合与单账号任务行
        set_ids = list(
            (
                await db.execute(
                    select(TaskSetAccount.task_set_id).where(
                        TaskSetAccount.account_id == account_id
                    )
                )
            ).scalars().all()
        )
        single_tasks_res = await db.execute(
            select(Task).where(
                Task.account_id == account_id,
                Task.account_selector_json.is_(None),
            )
        )
        single_tasks = list(single_tasks_res.scalars().all())
        await lock_db_rows_in_order(
            db,
            account_ids=[account_id],
            task_set_ids=set_ids,
            task_ids=[t.id for t in single_tasks],
        )

        account = await db.get(Account, account_id)
        if account:
            account.is_active = False
            account.risk_paused = True
            account.risk_paused_reason = reason_trimmed
            account.risk_paused_at = now

        # 冻结该账号在全部任务集合中的绑定
        await db.execute(
            update(TaskSetAccount)
            .where(TaskSetAccount.account_id == account_id)
            .values(
                risk_paused=True,
                risk_paused_reason=reason_trimmed,
                risk_paused_at=now,
            )
        )

        # 先改任务状态与受管版本，再取消待发队列（保留已有 FAILED 熔断态）
        paused_task_ids: list[int] = []
        for task in single_tasks:
            changed = False
            if task.task_set_id is not None:
                task.managed_version = int(task.managed_version or 0) + 1
                if task.is_active:
                    task.is_active = False
                if task.status != TaskStatus.FAILED:
                    task.status = TaskStatus.PAUSED
                changed = True
            elif task.is_active and task.status == TaskStatus.ACTIVE:
                task.status = TaskStatus.PAUSED
                task.is_active = False
                changed = True
            if changed:
                paused_task_ids.append(task.id)

        await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.account_id == account_id,
                TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
            )
            .values(
                status=TaskQueueStatus.CANCELLED,
                completed_at=now,
                last_error=reason_trimmed,
            )
        )

        await db.flush()
        logger.warning(
            f"Account {account_id} deactivated due to human verify: {reason_trimmed}; "
            f"paused_single_tasks={paused_task_ids}"
        )
        return paused_task_ids

    @staticmethod
    async def sync_tasks_for_account_state(
        db: AsyncSession,
        account: Account,
        *,
        manual_deactivated: bool = False,
        reason: str = "账号状态变更",
    ) -> list[int]:
        """
        D05 / D06 / 建议 3：在账号已加锁事务内同步受管任务及手动停号止血，返回需提交后对账的 task_ids。
        - manual_deactivated=True（is_active True -> False）：暂停所有单账号任务（保留 FAILED）、递增受管版本、取消待发队列，不写 risk_paused；
        - is_active == True 且未登录/待验证/登出：暂停受管任务（保留 FAILED）、递增受管版本、取消受管待发队列；
        - is_active == True 且已登录（ACTIVE + session_data）：仅自动激活非 risk_paused、非 FAILED、非过期 date 且集合/项/绑定/覆写全启用的受管任务。
        """
        now = datetime.now(timezone.utc)
        now_tz = now.astimezone(get_app_timezone())
        affected_task_ids: list[int] = []

        if manual_deactivated or not account.is_active:
            tasks_res = await db.execute(
                select(Task).where(
                    Task.account_id == account.id,
                    Task.account_selector_json.is_(None),
                )
            )
            tasks = list(tasks_res.scalars().all())
            for task in tasks:
                if task.task_set_id is not None:
                    task.managed_version = int(task.managed_version or 0) + 1
                    task.is_active = False
                    if task.status != TaskStatus.FAILED:
                        task.status = TaskStatus.PAUSED
                    affected_task_ids.append(task.id)
                elif task.is_active or task.status == TaskStatus.ACTIVE:
                    task.is_active = False
                    if task.status != TaskStatus.FAILED:
                        task.status = TaskStatus.PAUSED
                    affected_task_ids.append(task.id)

            await db.execute(
                update(TaskQueueItem)
                .where(
                    TaskQueueItem.account_id == account.id,
                    TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
                )
                .values(
                    status=TaskQueueStatus.CANCELLED,
                    completed_at=now,
                    last_error=reason[:4000],
                )
            )
            await db.flush()
            return affected_task_ids

        # 账号处于启用态：按登录状态同步受管派生任务
        logged_in = account.status == AccountStatus.ACTIVE and bool(account.session_data)
        managed_tasks_res = await db.execute(
            select(Task).where(
                Task.account_id == account.id,
                Task.task_set_id.is_not(None),
            )
        )
        managed_tasks = list(managed_tasks_res.scalars().all())
        if not managed_tasks:
            return []

        if not logged_in:
            to_cancel_ids: list[int] = []
            for task in managed_tasks:
                task.managed_version = int(task.managed_version or 0) + 1
                task.is_active = False
                if task.status != TaskStatus.FAILED:
                    task.status = TaskStatus.PAUSED
                affected_task_ids.append(task.id)
                to_cancel_ids.append(task.id)
            if to_cancel_ids:
                await db.execute(
                    update(TaskQueueItem)
                    .where(
                        TaskQueueItem.task_id.in_(to_cancel_ids),
                        TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
                    )
                    .values(
                        status=TaskQueueStatus.CANCELLED,
                        completed_at=now,
                        last_error=reason[:4000],
                    )
                )
            await db.flush()
            return affected_task_ids

        # 已登录且账号启用：检查每个受管任务能否恢复活跃（绝不触碰 risk_paused 或 FAILED）
        set_ids = {t.task_set_id for t in managed_tasks if t.task_set_id is not None}
        sets_map = {
            ts.id: ts
            for ts in (
                await db.execute(select(TaskSet).where(TaskSet.id.in_(set_ids)))
            ).scalars().all()
        }
        items_map = {
            it.id: it
            for it in (
                await db.execute(
                    select(TaskSetItem).where(TaskSetItem.task_set_id.in_(set_ids))
                )
            ).scalars().all()
        }
        bindings_map = {
            b.task_set_id: b
            for b in (
                await db.execute(
                    select(TaskSetAccount).where(
                        TaskSetAccount.task_set_id.in_(set_ids),
                        TaskSetAccount.account_id == account.id,
                    )
                )
            ).scalars().all()
        }
        overrides_map = {
            ov.task_set_item_id: ov
            for ov in (
                await db.execute(
                    select(TaskSetAccountOverride).where(
                        TaskSetAccountOverride.task_set_id.in_(set_ids),
                        TaskSetAccountOverride.account_id == account.id,
                    )
                )
            ).scalars().all()
        }

        for task in managed_tasks:
            if task.status == TaskStatus.FAILED:
                continue
            ts = sets_map.get(task.task_set_id)
            it = items_map.get(task.task_set_item_id)
            binding = bindings_map.get(task.task_set_id)
            override = overrides_map.get(task.task_set_item_id)
            if (
                not ts
                or not ts.is_active
                or not it
                or not it.is_active
                or not binding
                or not binding.is_active
                or binding.risk_paused
                or (override is not None and override.enabled is False)
            ):
                continue

            if task.trigger_type == TriggerType.DATE:
                try:
                    cfg = json.loads(task.trigger_config or "{}")
                    run_dt = parse_iso_datetime(cfg.get("run_date"), tz=get_app_timezone())
                    if run_dt <= now_tz:
                        task.is_active = False
                        task.status = TaskStatus.COMPLETED
                        affected_task_ids.append(task.id)
                        continue
                except Exception:
                    continue

            if not task.is_active or task.status != TaskStatus.ACTIVE:
                task.is_active = True
                task.status = TaskStatus.ACTIVE
                task.managed_version = int(task.managed_version or 0) + 1
                affected_task_ids.append(task.id)

        await db.flush()
        return affected_task_ids

    @staticmethod
    async def clear_risk(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
    ) -> tuple[bool, str, Optional[Account]]:
        """CR-03：仅当账号启用且无任何风控冻结集合绑定时，允许显式清除 Account.risk_paused。"""
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account:
            return False, "账号不存在", None
        if not account.is_active:
            return False, "请先启用该账号，再清除风控状态", account

        frozen_count = (
            await db.execute(
                select(func.count(TaskSetAccount.id)).where(
                    TaskSetAccount.account_id == account.id,
                    TaskSetAccount.risk_paused.is_(True),
                )
            )
        ).scalar() or 0
        if frozen_count > 0:
            return (
                False,
                f"该账号仍有 {frozen_count} 个处于风控待恢复状态的任务集合绑定，请先在对应任务集合中恢复风控",
                account,
            )

        account.risk_paused = False
        account.risk_paused_reason = None
        account.risk_paused_at = None
        await db.flush()
        return True, "账号跨绑定风控状态已清除", account

    @staticmethod
    async def delete_with_cleanup(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
    ) -> tuple[bool, list[int]]:
        """
        D06 / CR-04：删号前在锁内原子取消待发队列、递增受管版本、删除集合绑定/覆写与受管派生任务，
        返回 (deleted, affected_task_ids) 供调用方 commit() 后统一 reconcile_task_jobs。
        """
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account:
            return False, []

        now = datetime.now(timezone.utc)
        await db.flush()
        managed_tasks = list(
            (
                await db.execute(
                    select(Task)
                    .options(selectinload(Task.messages))
                    .execution_options(populate_existing=True)
                    .where(
                        Task.account_id == account.id,
                        Task.task_set_id.is_not(None),
                    )
                )
            ).scalars().all()
        )
        manual_single_tasks = list(
            (
                await db.execute(
                    select(Task).where(
                        Task.account_id == account.id,
                        Task.task_set_id.is_(None),
                        Task.account_selector_json.is_(None),
                    )
                )
            ).scalars().all()
        )
        affected_task_ids = [t.id for t in managed_tasks] + [t.id for t in manual_single_tasks]

        for t in managed_tasks:
            t.managed_version = int(t.managed_version or 0) + 1
            t.is_active = False
            t.status = TaskStatus.PAUSED
        for t in manual_single_tasks:
            t.is_active = False
            if t.status != TaskStatus.FAILED:
                t.status = TaskStatus.PAUSED

        # 取消该账号与相关派生任务全部待发队列（受管队列保留 managed_task_set_id 审计列）
        await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.account_id == account.id,
                TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
            )
            .values(
                status=TaskQueueStatus.CANCELLED,
                completed_at=now,
                last_error="关联账号已删除，队列任务已自动取消",
            )
        )
        if affected_task_ids:
            await db.execute(
                update(TaskQueueItem)
                .where(
                    TaskQueueItem.task_id.in_(affected_task_ids),
                    TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
                )
                .values(
                    status=TaskQueueStatus.CANCELLED,
                    completed_at=now,
                    last_error="关联账号已删除，队列任务已自动取消",
                )
            )

        # 删除该账号的集合覆写、绑定与受管派生任务
        await db.execute(
            delete(TaskSetAccountOverride).where(
                TaskSetAccountOverride.account_id == account.id
            )
        )
        await db.execute(
            delete(TaskSetAccount).where(TaskSetAccount.account_id == account.id)
        )
        # CR-C03：显式清理该账号关联的账号级冷却并置空触发账号引用，防 SQLite 外键关闭下删号复用 ID 继承旧冷却
        await db.execute(
            delete(PlaybookQuotaCooldown).where(
                PlaybookQuotaCooldown.scope_type == "account",
                PlaybookQuotaCooldown.account_id == account.id,
            )
        )
        await db.execute(
            update(PlaybookQuotaCooldown)
            .where(PlaybookQuotaCooldown.triggered_account_id == account.id)
            .values(triggered_account_id=None)
        )
        # D05：松耦合停用并置空关联实录采集规则的账号外键，完整保留历史实录
        from app.services.transcript_capture_service import TranscriptCaptureService

        await TranscriptCaptureService.detach_deleted_account(
            db, account.id, owner_user_id
        )
        for mt in managed_tasks:
            await db.delete(mt)

        await db.delete(account)
        await db.flush()
        return True, affected_task_ids

    @staticmethod
    async def delete(db: AsyncSession, account_id: int, owner_user_id: int) -> bool:
        deleted, _ = await AccountService.delete_with_cleanup(db, account_id, owner_user_id)
        return deleted

    @staticmethod
    async def _collect_lock_targets(
        db: AsyncSession, account_id: int
    ) -> tuple[list[int], list[int]]:
        set_ids = list(
            (
                await db.execute(
                    select(TaskSetAccount.task_set_id).where(
                        TaskSetAccount.account_id == account_id
                    )
                )
            ).scalars().all()
        )
        task_ids = list(
            (
                await db.execute(
                    select(Task.id).where(
                        Task.account_id == account_id,
                        Task.account_selector_json.is_(None),
                    )
                )
            ).scalars().all()
        )
        return sorted(set(set_ids)), sorted(set(task_ids))

    @staticmethod
    async def send_login_code(db: AsyncSession, account_id: int, owner_user_id: int) -> dict:
        """
        CR-C04：先只读读取手机号并执行远端 send_code（不持锁、不预写 DB）；
        仅在远端返回 success=True 后，才按三层统一锁序（本地锁 -> DB FOR UPDATE）重读账号、
        置 PENDING_CODE、同步受管任务并提交；远端失败严禁改写旧态。
        """
        row = (
            await db.execute(
                select(Account.phone).where(
                    Account.id == account_id,
                    Account.owner_user_id == owner_user_id,
                )
            )
        ).first()
        if not row or not row[0]:
            return {"success": False, "message": "Account not found or no phone number"}

        result = await telethon_manager.send_code(row[0])
        if not result.get("success"):
            return result

        set_ids, task_ids = await AccountService._collect_lock_targets(db, account_id)
        async with three_level_serial_guard(
            account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
                )
                account = await AccountService.get_by_id(db, account_id, owner_user_id)
                if not account:
                    await db.rollback()
                    return {"success": False, "message": "Account not found"}
                account.status = AccountStatus.PENDING_CODE
                await db.flush()
                affected_ids = await AccountService.sync_tasks_for_account_state(
                    db, account, reason="账号进入待验证码登录态，暂停受管调度"
                )
                await db.commit()
            except Exception:
                await db.rollback()
                raise

        out = dict(result)
        out["_affected_task_ids"] = affected_ids
        return out

    @staticmethod
    async def verify_code(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
        code: str,
        password: str = "",
    ) -> dict:
        """
        CR-C04：远端 sign_in 绝不持有 DB 行锁或预 flush；仅成功后按统一三层锁序重读写入并提交。
        """
        row = (
            await db.execute(
                select(Account.phone).where(
                    Account.id == account_id,
                    Account.owner_user_id == owner_user_id,
                )
            )
        ).first()
        if not row or not row[0]:
            return {"success": False, "message": "Account not found"}

        result = await telethon_manager.sign_in(row[0], code, password)
        if result.get("need_2fa") or not result.get("success"):
            return result

        set_ids, task_ids = await AccountService._collect_lock_targets(db, account_id)
        async with three_level_serial_guard(
            account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
                )
                account = await AccountService.get_by_id(db, account_id, owner_user_id)
                if not account:
                    await db.rollback()
                    return {"success": False, "message": "Account not found"}
                account.session_data = result["session_data"]
                account.status = AccountStatus.ACTIVE
                user_info = result.get("user_info")
                if isinstance(user_info, dict):
                    account.name = (
                        user_info.get("first_name", "")
                        or account.name
                    )
                    # 仅在远端返回显式包含 username 键时写入/变更/清空，避免不完整 mock 误清空存量值
                    if "username" in user_info:
                        account.username = normalize_telegram_username(
                            user_info.get("username")
                        )
                await db.flush()
                affected_ids = await AccountService.sync_tasks_for_account_state(
                    db, account, reason="账号登录成功，同步预绑定受管任务"
                )
                await db.commit()
            except Exception:
                await db.rollback()
                raise

        from app.services.message_engine import message_engine

        message_engine.invalidate_entity_cache(account_id=account_id)

        out = dict(result)
        out["_affected_task_ids"] = affected_ids
        return out

    @staticmethod
    async def check_status(db: AsyncSession, account_id: int, owner_user_id: int) -> dict:
        """
        CR-C04：先无锁只读 session_data 执行远端巡检；返回后按统一三层锁序重读账号（核对 session 未被并发更换）、
        更新状态与受管同步并提交。
        """
        row = (
            await db.execute(
                select(Account.session_data).where(
                    Account.id == account_id,
                    Account.owner_user_id == owner_user_id,
                )
            )
        ).first()
        if not row or not row[0]:
            return {"status": "logged_out", "user_info": None, "_affected_task_ids": []}

        probed_session = row[0]
        status_res = await telethon_manager.check_status(probed_session)

        set_ids, task_ids = await AccountService._collect_lock_targets(db, account_id)
        affected_ids: list[int] = []
        async with three_level_serial_guard(
            account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
                )
                account = await AccountService.get_by_id(db, account_id, owner_user_id)
                if not account:
                    await db.rollback()
                    return {"status": "logged_out", "user_info": None, "_affected_task_ids": []}
                # 若巡检期间并发重新登录更换了 session_data，则不以旧巡检覆盖新会话
                if account.session_data == probed_session:
                    if status_res.get("status") == "active":
                        account.status = AccountStatus.ACTIVE
                        user_info = status_res.get("user_info")
                        # 活跃巡检且远端返回显式携带 username 键时同步刷新/清空；登出或 mock 无键保留原值
                        if isinstance(user_info, dict) and "username" in user_info:
                            account.username = normalize_telegram_username(
                                user_info.get("username")
                            )
                    else:
                        account.status = AccountStatus.LOGGED_OUT
                    await db.flush()
                    affected_ids = await AccountService.sync_tasks_for_account_state(
                        db, account, reason="账号状态巡检更新受管调度"
                    )
                await db.commit()
            except Exception:
                await db.rollback()
                raise

        out = dict(status_res)
        out["_affected_task_ids"] = affected_ids
        return out

    @staticmethod
    async def logout(db: AsyncSession, account_id: int, owner_user_id: int) -> dict:
        """
        CR-C04：远端断连在锁外执行；返回后按统一三层锁序重读账号、清空会话置 LOGGED_OUT、
        同步暂停受管任务并提交。
        """
        row = (
            await db.execute(
                select(Account.phone).where(
                    Account.id == account_id,
                    Account.owner_user_id == owner_user_id,
                )
            )
        ).first()
        if not row:
            return {"success": False, "message": "Account not found"}

        if row[0]:
            await telethon_manager.disconnect_phone(row[0])

        set_ids, task_ids = await AccountService._collect_lock_targets(db, account_id)
        async with three_level_serial_guard(
            account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
                )
                account = await AccountService.get_by_id(db, account_id, owner_user_id)
                if not account:
                    await db.rollback()
                    return {"success": False, "message": "Account not found"}
                account.session_data = None
                account.status = AccountStatus.LOGGED_OUT
                await db.flush()
                affected_ids = await AccountService.sync_tasks_for_account_state(
                    db, account, reason="账号已登出，暂停受管调度并取消待发队列"
                )
                await db.commit()
            except Exception:
                await db.rollback()
                raise

        from app.services.message_engine import message_engine

        message_engine.invalidate_entity_cache(account_id=account_id)

        return {"success": True, "message": "Logged out", "_affected_task_ids": affected_ids}
