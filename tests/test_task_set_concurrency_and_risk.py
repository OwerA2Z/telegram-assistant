import asyncio
import sys
from datetime import datetime, timezone

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_item import TaskSetItem
from app.schemas.task_set import (
    TaskSetAccountBindingInput,
    TaskSetCreateRequest,
    TaskSetItemInput,
    TaskSetItemMessageInput,
)
from app.services.account_service import AccountService
from app.services.message_engine import InteractiveResult, SendResult
from app.services.task_queue_service import TaskQueueService
from app.services.task_set_service import TaskSetService, TaskSetValidationError
from app.workers import scheduler as scheduler_module
import app.workers.task_executor  # noqa: F401
from app.workers.task_executor import TaskExecutor

executor_module = sys.modules["app.workers.task_executor"]


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as db:
        u1 = AdminUser(id=1, username="admin", password_hash="h", is_active=True)
        db.add(u1)
        db.add(
            Account(
                id=1,
                owner_user_id=1,
                name="大号",
                phone="+8610001",
                session_data="sess1",
                status=AccountStatus.ACTIVE,
                is_active=True,
            )
        )
        db.add(Group(id=1, owner_user_id=1, name="主群", chat_id=-1001, is_active=True))
        await db.commit()
    return engine, factory


@pytest.mark.asyncio
async def test_cr01_terminal_cancel_during_resolve_and_retry_wait_both_paths(monkeypatch):
    """AC05 / CR-01: 普通 send 与回复捕获 send_and_wait_reply 双路径在目标解析与重试等待期间停用，零发包、队列 CANCELLED、retry_count=0、日志收口。"""
    engine, factory = await _make_db()
    executor = TaskExecutor()
    monkeypatch.setattr(executor, "acquire_account_lock", lambda _a: asyncio.sleep(0, result="tok"))
    monkeypatch.setattr(executor, "release_account_lock", lambda _a, _t: asyncio.sleep(0))
    monkeypatch.setattr(executor, "renew_account_lock", lambda _a, _t: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        executor_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )

    try:
        # 路径 1：普通 send 在 before_send_check 发现停用（模拟解析/重试等待后二次复核）
        async with factory() as db:
            ts1, ids1 = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="普通路径集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="普通项",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".普通测试")],
                            random_delay_min=0,
                            random_delay_max=0,
                            capture_reply=False,
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            t1_id = ids1[0]
            enq = await TaskQueueService.enqueue_for_task(db, t1_id, require_active=True)
            q1_id = enq["items"][0].id
            await db.commit()

        telethon_send_calls = 0

        async def fake_send_with_check(account, group, content, **kwargs):
            nonlocal telethon_send_calls
            before_check = kwargs.get("before_send_check")
            assert before_check is not None
            # 模拟连接/目标解析或重试等待期间管理员停用集合
            async with factory() as ddb:
                await TaskSetService.set_status(ddb, 1, ts1.id, is_active=False)
            abort_err = await before_check()
            if abort_err:
                return SendResult(success=False, aborted=True, error=abort_err, execution_time_ms=1.0)
            telethon_send_calls += 1
            return SendResult(success=True, message_id=999, execution_time_ms=1.0)

        monkeypatch.setattr(executor_module.message_engine, "send", fake_send_with_check)

        async with factory() as db:
            claimed = await TaskQueueService.claim(db, q1_id)
        assert claimed is not None
        await executor._run_queue_item(
            claimed.id, factory, execution_token=claimed.execution_token
        )

        assert telethon_send_calls == 0
        async with factory() as db:
            q1_row = await db.get(TaskQueueItem, q1_id)
            t1_row = await db.get(Task, t1_id)
            logs1 = (await db.execute(select(MessageLog).where(MessageLog.task_id == t1_id))).scalars().all()
            assert q1_row.status == TaskQueueStatus.CANCELLED
            assert t1_row.retry_count == 0
            assert len(logs1) == 1 and logs1[0].status == LogStatus.FAILED

        # 路径 2：capture_reply=True（send_and_wait_reply）在重试等待期间停用集合
        async with factory() as db:
            ts2, ids2 = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="回复路径集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="回复项",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".回复测试")],
                            random_delay_min=0,
                            random_delay_max=0,
                            capture_reply=True,
                            bot_identifier="@bot",
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            t2_id = ids2[0]
            enq2 = await TaskQueueService.enqueue_for_task(db, t2_id, require_active=True)
            q2_id = enq2["items"][0].id
            await db.commit()

        async def fake_interactive_with_check(account, group, content, **kwargs):
            nonlocal telethon_send_calls
            before_check = kwargs.get("before_send_check")
            assert before_check is not None
            async with factory() as ddb:
                await TaskSetService.set_status(ddb, 1, ts2.id, is_active=False)
            abort_err = await before_check()
            if abort_err:
                return InteractiveResult(
                    success=False, status="aborted", sent_message_id=None, error=abort_err, execution_time_ms=1.0
                )
            telethon_send_calls += 1
            return InteractiveResult(success=True, status="success", sent_message_id=1000, execution_time_ms=1.0)

        monkeypatch.setattr(
            executor_module.message_engine, "send_and_wait_reply", fake_interactive_with_check
        )

        async with factory() as db:
            claimed2 = await TaskQueueService.claim(db, q2_id)
        assert claimed2 is not None
        await executor._run_queue_item(
            claimed2.id, factory, execution_token=claimed2.execution_token
        )

        assert telethon_send_calls == 0
        async with factory() as db:
            q2_row = await db.get(TaskQueueItem, q2_id)
            t2_row = await db.get(Task, t2_id)
            logs2 = (await db.execute(select(MessageLog).where(MessageLog.task_id == t2_id))).scalars().all()
            assert q2_row.status == TaskQueueStatus.CANCELLED
            assert t2_row.retry_count == 0
            assert len(logs2) == 1 and logs2[0].status == LogStatus.FAILED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr02_managed_version_invalidates_stale_callbacks_defer_requeue_and_retry():
    """AC05 / CR-02: 停后即启递增 managed_version，旧回调/限流顺延/优雅重排/队列重试全链路失效。"""
    engine, factory = await _make_db()
    executor = TaskExecutor()
    try:
        async with factory() as db:
            ts, ids = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="版本守卫集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="打坐",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".打坐")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            t_id = ids[0]
            task_v1 = await db.get(Task, t_id)
            v1 = task_v1.managed_version
            enq = await TaskQueueService.enqueue_for_task(db, t_id, require_active=True)
            q_id = enq["items"][0].id
            await db.commit()

        # 认领后在运行中执行“停后即启”（版本从 v1 -> v2 -> v3）
        async with factory() as db:
            claimed = await TaskQueueService.claim(db, q_id)
            assert claimed is not None and claimed.managed_version == v1

        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts.id, is_active=False)
            await TaskSetService.set_status(db, 1, ts.id, is_active=True)

        # 1. 旧回调携带 expected_managed_version=v1 必被拒绝入队
        stale_enq = await executor.enqueue_for_task(
            t_id, factory, require_active=True, expected_managed_version=v1
        )
        assert stale_enq["enqueued_count"] == 0

        # 2. 限流顺延发现版本过期 -> 返回 "cancelled" 而非 "deferred" 或 "limit_reached"
        async with factory() as db:
            defer_status, _ = await TaskQueueService.defer_for_rate_limit(
                db,
                q_id,
                claimed.execution_token,
                delay_seconds=5.0,
                max_deferrals=5,
                reason="group rate limit",
            )
            assert defer_status == "cancelled"
            refreshed = await db.get(TaskQueueItem, q_id)
            assert refreshed.status == TaskQueueStatus.CANCELLED

        # 3. 历史旧版本已取消项调用 retry_item 必被拒绝（版本不一致）
        async with factory() as db:
            ok_retry, msg_retry, _ = await TaskQueueService.retry_item(db, q_id, 1)
            assert ok_retry is False
            assert "版本" in msg_retry or "变更" in msg_retry or "不可重试" in msg_retry

        # 4. 删集合后，旧快照（保留 managed_task_set_id）调用 retry_item 同样被拒
        async with factory() as db:
            await TaskSetService.delete_set(db, 1, ts.id)
        async with factory() as db:
            ok_del_retry, _, _ = await TaskQueueService.retry_item(db, q_id, 1)
            assert ok_del_retry is False
            q_audit = await db.get(TaskQueueItem, q_id)
            assert q_audit.managed_task_set_id == ts.id
            assert q_audit.task_id is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_cross_binding_risk_pause_independent_resume_and_circuit_breaker(monkeypatch):
    """AC06 / CR-03 / RISK-05 / RISK-14: 跨绑定风控双保险、重绑/新集继承、单集独立恢复不解冻他集与 FAILED、熔断显式重置。"""
    engine, factory = await _make_db()
    executor = TaskExecutor()
    scheduled_jobs: dict[int, bool] = {}

    async def fake_add_job(task: Task) -> bool:
        scheduled_jobs[task.id] = True
        return True

    async def fake_remove_job(task_id: int) -> bool:
        scheduled_jobs.pop(task_id, None)
        return True

    monkeypatch.setattr(scheduler_module, "add_task_job", fake_add_job)
    monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)
    monkeypatch.setattr(executor, "acquire_account_lock", lambda _a: asyncio.sleep(0, result="tok"))
    monkeypatch.setattr(executor, "release_account_lock", lambda _a, _t: asyncio.sleep(0))
    monkeypatch.setattr(executor, "renew_account_lock", lambda _a, _t: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        executor_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )

    try:
        # 创建集合 A（2 个命令项：项1正常、项2设为已熔断）与集合 B（1 个命令项）
        async with factory() as db:
            set_a, ids_a = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="集合A",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="A项1",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".A1")],
                            random_delay_min=0,
                            random_delay_max=0,
                            capture_reply=True,
                            pause_keywords="自证",
                        ),
                        TaskSetItemInput(
                            name="A项2",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".A2")],
                            max_retries=2,
                        ),
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            set_b, ids_b = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="集合B",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="B项1",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".B1")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            ta1_id, ta2_id = ids_a[0], ids_a[1]
            tb1_id = ids_b[0]

            # 令 A项2 先进入 FAILED 熔断态
            ta2 = await db.get(Task, ta2_id)
            ta2.status = TaskStatus.FAILED
            ta2.is_active = False
            ta2.retry_count = 2
            await db.commit()

        await scheduler_module.reconcile_task_jobs([ta1_id, ta2_id, tb1_id], db_factory=factory)
        assert ta1_id in scheduled_jobs and tb1_id in scheduled_jobs and ta2_id not in scheduled_jobs

        # 触发 A项1 命中反挂机风控暂停词
        async def fake_hv(*args, **kwargs):
            return InteractiveResult(
                success=False,
                status="human_verify",
                sent_message_id=501,
                bot_reply_text="请完成 .自证",
                error="命中反挂机暂停词: 自证",
                execution_time_ms=2.0,
            )

        monkeypatch.setattr(executor_module.message_engine, "send_and_wait_reply", fake_hv)
        async with factory() as db:
            enq = await TaskQueueService.enqueue_for_task(db, ta1_id, require_active=True)
            q_hv_id = enq["items"][0].id
            await db.commit()
        async with factory() as db:
            claimed = await TaskQueueService.claim(db, q_hv_id)
        await executor._run_queue_item(claimed.id, factory, execution_token=claimed.execution_token)

        # 验证：① Account.is_active=False + Account.risk_paused=True；② ta1 保持 PAUSED（未被 _finalize 覆写 FAILED）；③ 全部绑定 risk_paused=True；④ 调度全撤
        async with factory() as db:
            acc = await db.get(Account, 1)
            assert acc.is_active is False and acc.risk_paused is True
            ta1 = await db.get(Task, ta1_id)
            ta2 = await db.get(Task, ta2_id)
            assert ta1.status == TaskStatus.PAUSED and ta1.retry_count == 0
            assert ta2.status == TaskStatus.FAILED  # 已有熔断态保留
        assert ta1_id not in scheduled_jobs and tb1_id not in scheduled_jobs

        # 人工改回 Account.is_active=True -> 仍不能自动复活；编辑模板、解绑重绑、新建集合 C 全部继承风控冻结！
        async with factory() as db:
            acc = await db.get(Account, 1)
            acc.is_active = True
            await db.commit()

        async with factory() as db:
            _, sync_ids = await TaskSetService.sync_set(db, 1, set_a.id)
        await scheduler_module.reconcile_task_jobs(sync_ids, db_factory=factory)
        assert ta1_id not in scheduled_jobs

        # 解绑重绑到集合 B -> 仍继承 risk_paused=True
        async with factory() as db:
            await TaskSetService.remove_account_binding(db, 1, set_b.id, 1)
            _, rebind_ids = await TaskSetService.replace_accounts(
                db, 1, set_b.id, [TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)]
            )
        await scheduler_module.reconcile_task_jobs(rebind_ids, db_factory=factory)
        assert rebind_ids[0] not in scheduled_jobs
        async with factory() as db:
            b_bind = (
                await db.execute(
                    select(TaskSetAccount).where(
                        TaskSetAccount.task_set_id == set_b.id,
                        TaskSetAccount.account_id == 1,
                    )
                )
            ).scalar_one()
            assert b_bind.risk_paused is True

        # 新建集合 C 绑定账号 1 -> 同样继承 Account.risk_paused=True，绝不绕过
        async with factory() as db:
            set_c, ids_c = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="集合C",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="C项1",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".C1")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
        await scheduler_module.reconcile_task_jobs(ids_c, db_factory=factory)
        assert ids_c[0] not in scheduled_jobs

        # 集合 A 显式 resume-risk：仅恢复 A项1，不恢复 A项2(FAILED)、不解冻集合 B/C、Account.risk_paused 仍保持 True
        async with factory() as db:
            _, resumed_a_ids = await TaskSetService.resume_risk(db, 1, set_a.id, 1)
        await scheduler_module.reconcile_task_jobs(resumed_a_ids, db_factory=factory)
        assert ta1_id in scheduled_jobs
        assert ta2_id not in scheduled_jobs  # FAILED 熔断项保持熔断
        assert rebind_ids[0] not in scheduled_jobs
        assert ids_c[0] not in scheduled_jobs
        async with factory() as db:
            acc = await db.get(Account, 1)
            assert acc.risk_paused is True
            # 仍有冻结绑定时 clear_risk 拒绝
            ok_clr, _, _ = await AccountService.clear_risk(db, 1, 1)
            assert ok_clr is False

        # 显式重置 A项2 熔断 -> 清零 retry_count 并恢复调度
        async with factory() as db:
            item_a2_id = (await db.get(Task, ta2_id)).task_set_item_id
            _, reset_ids = await TaskSetService.reset_failure(db, 1, set_a.id, 1, item_a2_id)
        await scheduler_module.reconcile_task_jobs(reset_ids, db_factory=factory)
        assert ta2_id in scheduled_jobs
        async with factory() as db:
            ta2_fresh = await db.get(Task, ta2_id)
            assert ta2_fresh.status == TaskStatus.ACTIVE and ta2_fresh.retry_count == 0

        # 恢复集合 B 与集合 C 后，Account.risk_paused 自动清零
        async with factory() as db:
            await TaskSetService.resume_risk(db, 1, set_b.id, 1)
            await TaskSetService.resume_risk(db, 1, set_c.id, 1)
        async with factory() as db:
            acc = await db.get(Account, 1)
            assert acc.risk_paused is False
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr02_requeue_running_cancels_stale_and_cr04_concurrent_races(monkeypatch):
    """AC05 / CR-02 / CR-04: requeue_running 对失效受管项标 CANCELLED；迟到对账不误删重置后新 Job；并发入队与停用零残留。"""
    engine, factory = await _make_db()
    executor = TaskExecutor()
    scheduled_jobs: dict[int, list] = {}

    async def fake_add_job(task: Task) -> bool:
        scheduled_jobs[task.id] = [task.id, int(task.managed_version or 0)]
        return True

    async def fake_remove_job(task_id: int) -> bool:
        scheduled_jobs.pop(task_id, None)
        return True

    monkeypatch.setattr(scheduler_module, "add_task_job", fake_add_job)
    monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)

    try:
        async with factory() as db:
            ts, ids = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="并发竞态集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="竞态项",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".竞态")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            t_id = ids[0]
            enq = await TaskQueueService.enqueue_for_task(db, t_id, require_active=True)
            q_id = enq["items"][0].id
            await db.commit()

        # 1. requeue_running 遇受管集合停用 -> 标 CANCELLED 而非 PENDING
        async with factory() as db:
            claimed = await TaskQueueService.claim(db, q_id)
            assert claimed is not None
        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts.id, is_active=False)
        async with factory() as db:
            await TaskQueueService.requeue_running(db, q_id, claimed.execution_token)
            q_row = await db.get(TaskQueueItem, q_id)
            assert q_row.status == TaskQueueStatus.CANCELLED

        # 2. 迟到对账 vs 恢复启用：无论两路 reconcile_task_jobs 谁先谁后，最新已提交为启用态则最终 Job 必定存在
        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts.id, is_active=True)
        await asyncio.gather(
            scheduler_module.reconcile_task_jobs([t_id], db_factory=factory),
            scheduler_module.reconcile_task_jobs([t_id], db_factory=factory),
        )
        assert t_id in scheduled_jobs

        # 3. 并发入队与停用：三层锁序持锁至 commit()，停用完成后绝无残留 PENDING/DELAYED 待发项
        async def do_enqueue():
            return await executor.enqueue_for_task(t_id, factory, require_active=True)

        async def do_disable():
            async with factory() as ddb:
                await TaskSetService.set_status(ddb, 1, ts.id, is_active=False)

        await asyncio.gather(do_enqueue(), do_disable())
        await scheduler_module.reconcile_task_jobs([t_id], db_factory=factory)
        assert t_id not in scheduled_jobs
        async with factory() as db:
            pending_rows = (
                await db.execute(
                    select(TaskQueueItem).where(
                        TaskQueueItem.task_id == t_id,
                        TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
                    )
                )
            ).scalars().all()
            # 若先停用则入队被拒(0)；若先入队则停用将其标 CANCELLED(0) —— 无论顺序均必为 0！
            assert len(pending_rows) == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c05_c06_barriers_defer_requeue_retry_dedup_reset_and_reconcile_faults(monkeypatch):
    """CR-C05 / CR-C06 / CR-C10: 可控屏障测顺延/复排并发停用、双击重试去重与互斥、reset_failure 幂等、读库异常保活 Job 与 _execute_task 不降级守卫。"""
    engine, factory = await _make_db()
    scheduled_jobs: dict[int, list] = {}

    async def fake_add_job(task: Task) -> bool:
        scheduled_jobs[task.id] = [task.id, int(task.managed_version or 0)]
        return True

    async def fake_remove_job(task_id: int) -> bool:
        scheduled_jobs.pop(task_id, None)
        return True

    monkeypatch.setattr(scheduler_module, "add_task_job", fake_add_job)
    monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)

    try:
        async with factory() as db:
            ts, ids = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="锁屏障回归集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="屏障项",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".屏障")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            t_id = ids[0]
            item_id = (
                await db.execute(select(TaskSetItem.id).where(TaskSetItem.task_set_id == ts.id))
            ).scalar_one()
        await scheduler_module.reconcile_task_jobs([t_id], db_factory=factory)
        assert t_id in scheduled_jobs

        # 1. CR-C05 可控屏障：defer_for_rate_limit 在校验后暂停，期间发起 set_status(False) 必须等锁释放；
        # 无论哪方先拿锁，最终均不可能出现“集合已停用但队列残留 DELAYED”的脏态！
        async with factory() as db:
            enq = await TaskQueueService.enqueue_for_task(db, t_id, require_active=True)
            q1_id = enq["items"][0].id
            await db.commit()
        async with factory() as db:
            claimed1 = await TaskQueueService.claim(db, q1_id)
            assert claimed1 is not None

        val_entered = asyncio.Event()
        val_release = asyncio.Event()
        orig_validate = TaskQueueService.validate_managed_queue_item_live

        async def barrier_validate(db_arg, item_arg, **kwargs):
            res = await orig_validate(db_arg, item_arg, **kwargs)
            if not val_entered.is_set():
                val_entered.set()
                await val_release.wait()
            return res

        monkeypatch.setattr(TaskQueueService, "validate_managed_queue_item_live", staticmethod(barrier_validate))

        async def run_defer():
            async with factory() as ddb:
                return await TaskQueueService.defer_for_rate_limit(
                    ddb, q1_id, claimed1.execution_token, delay_seconds=30, max_deferrals=3, reason="rl"
                )

        async def run_disable():
            await asyncio.wait_for(val_entered.wait(), timeout=2.0)
            # 在 defer 持有三层锁期间发起停用，停用必须等待 defer 提交后才能进入并取消其写回的 DELAYED！
            async with factory() as ddb:
                return await TaskSetService.set_status(ddb, 1, ts.id, is_active=False)

        defer_task = asyncio.create_task(run_defer())
        disable_task = asyncio.create_task(run_disable())
        await asyncio.wait_for(val_entered.wait(), timeout=2.0)
        await asyncio.sleep(0.03)
        assert not disable_task.done()  # 证明三层锁确实阻塞了并发停用！
        val_release.set()
        await asyncio.gather(defer_task, disable_task)
        monkeypatch.setattr(TaskQueueService, "validate_managed_queue_item_live", staticmethod(orig_validate))

        async with factory() as db:
            q1_after = await db.get(TaskQueueItem, q1_id)
            # 停用在 defer 提交后接管并将其取消 -> 绝无残留 DELAYED！
            assert q1_after.status == TaskQueueStatus.CANCELLED

        # 2. CR-C05 同样用可控屏障验证 requeue_running 与 set_status(False) 无间隙残留
        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts.id, is_active=True)
        async with factory() as db:
            enq2 = await TaskQueueService.enqueue_for_task(db, t_id, require_active=True)
            q2_id = enq2["items"][0].id
            await db.commit()
        async with factory() as db:
            claimed2 = await TaskQueueService.claim(db, q2_id)
            assert claimed2 is not None

        val_entered.clear()
        val_release.clear()
        monkeypatch.setattr(TaskQueueService, "validate_managed_queue_item_live", staticmethod(barrier_validate))

        async def run_requeue():
            async with factory() as ddb:
                await TaskQueueService.requeue_running(ddb, q2_id, claimed2.execution_token)

        req_task = asyncio.create_task(run_requeue())
        dis_task2 = asyncio.create_task(run_disable())
        await asyncio.wait_for(val_entered.wait(), timeout=2.0)
        await asyncio.sleep(0.03)
        assert not dis_task2.done()
        val_release.set()
        await asyncio.gather(req_task, dis_task2)
        monkeypatch.setattr(TaskQueueService, "validate_managed_queue_item_live", staticmethod(orig_validate))

        async with factory() as db:
            q2_after = await db.get(TaskQueueItem, q2_id)
            assert q2_after.status == TaskQueueStatus.CANCELLED

        # 3. CR-C05 双击并发 retry_item 同一失败受管项 -> 严格去重仅生成 1 条 PENDING，且受互斥锁保护
        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts.id, is_active=True)
        async with factory() as db:
            enq3 = await TaskQueueService.enqueue_for_task(db, t_id, require_active=True)
            q3_id = enq3["items"][0].id
            await db.commit()
        async with factory() as db:
            claimed3 = await TaskQueueService.claim(db, q3_id)
            await TaskQueueService.fail(db, q3_id, "sim fail", claimed3.execution_token)

        # D06：持互斥锁时 retry_item 改为入队等待，持锁不可 claim，解锁后可正常 claim；
        # 随后收口该等待项以隔离下方并发双击去重断言
        from app.services.account_lock_service import AccountLockService

        async with factory() as db:
            ok_lk, tok_lk, _ = await AccountLockService.acquire_locks(
                db, 1, [1], holder_type="playbook_run", holder_id=99, ttl_seconds=60
            )
            assert ok_lk and tok_lk
        async with factory() as db:
            ok_rt_lk, msg_rt_lk, rt_item = await TaskQueueService.retry_item(db, q3_id, 1)
            assert ok_rt_lk is True and "剧本" in msg_rt_lk and rt_item is not None
            rt_item_id = rt_item.id
        async with factory() as db:
            assert await TaskQueueService.claim(db, rt_item_id) is None
        async with factory() as db:
            await AccountLockService.release_locks_by_token(db, tok_lk)
        async with factory() as db:
            claimed_after_unlock = await TaskQueueService.claim(db, rt_item_id)
            assert claimed_after_unlock is not None
            await TaskQueueService.complete(
                db, rt_item_id, claimed_after_unlock.execution_token
            )

        # 并发双击同一失败项 -> 仅一条成功、另一条去重拒绝
        async def do_retry():
            async with factory() as rdb:
                return await TaskQueueService.retry_item(rdb, q3_id, 1)

        r1, r2 = await asyncio.gather(do_retry(), do_retry())
        assert sum(1 for r in (r1, r2) if r[0]) == 1
        assert sum(1 for r in (r1, r2) if not r[0] and "去重" in r[1]) == 1

        # 4. CR-C05 reset_failure 目标态幂等：对非 FAILED 项重放不升版本、不取消刚重试入队的 PENDING 项
        async with factory() as db:
            ver_before = int((await db.get(Task, t_id)).managed_version)
            _, reset_ids = await TaskSetService.reset_failure(db, 1, ts.id, 1, item_id)
            assert reset_ids == []
            assert int((await db.get(Task, t_id)).managed_version) == ver_before
            pending_cnt = len(
                (
                    await db.execute(
                        select(TaskQueueItem).where(
                            TaskQueueItem.task_id == t_id,
                            TaskQueueItem.status == TaskQueueStatus.PENDING,
                        )
                    )
                ).scalars().all()
            )
            assert pending_cnt == 1

        # 5. CR-C06 reconcile_task_jobs 读库异常绝不误删健康 Job 且必报失败
        await scheduler_module.reconcile_task_jobs([t_id], db_factory=factory)
        assert t_id in scheduled_jobs

        class BrokenFactory:
            def __call__(self):
                return self

            async def __aenter__(self):
                raise RuntimeError("simulated DB disconnect")

            async def __aexit__(self, *args):
                return False

        bad_rec = await scheduler_module.reconcile_task_jobs([t_id], db_factory=BrokenFactory())
        assert bad_rec.ok is False
        assert bad_rec.failed_task_ids == [t_id]
        # 健康 Job 完好保留！
        assert t_id in scheduled_jobs

        # 6. CR-C06 迟到撤 Job vs 停后即启并发对账：同 task_id 串行锁保最终与 DB 启用态一致
        add_started = asyncio.Event()
        add_release = asyncio.Event()

        async def slow_add(task: Task) -> bool:
            add_started.set()
            await add_release.wait()
            scheduled_jobs[task.id] = [task.id, int(task.managed_version or 0)]
            return True

        monkeypatch.setattr(scheduler_module, "add_task_job", slow_add)
        rec_a = asyncio.create_task(scheduler_module.reconcile_task_jobs([t_id], db_factory=factory))
        await asyncio.wait_for(add_started.wait(), timeout=2.0)
        rec_b = asyncio.create_task(scheduler_module.reconcile_task_jobs([t_id], db_factory=factory))
        await asyncio.sleep(0.02)
        assert not rec_b.done()  # 同 task_id 对账串行互斥
        add_release.set()
        res_a, res_b = await asyncio.gather(rec_a, rec_b)
        assert res_a.ok and res_b.ok and t_id in scheduled_jobs

        # 7. CR-C06 _execute_task 遇内部 TypeError 绝不去掉版本与活跃守卫重入
        monkeypatch.setattr(scheduler_module, "async_session_factory", factory)
        calls: list[dict] = []

        async def buggy_enqueue(task_id, db_factory, **kwargs):
            calls.append(dict(kwargs))
            raise TypeError("internal bug inside enqueue")

        monkeypatch.setattr(scheduler_module.task_executor, "enqueue_for_task", buggy_enqueue)
        await scheduler_module._execute_task(t_id, expected_managed_version=ver_before)
        # 仅调用一次（带完整守卫参数），绝不剥离守卫重入第二次！
        assert len(calls) == 1
        assert calls[0].get("require_active") is True
        assert calls[0].get("expected_managed_version") == ver_before
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c03_c10_expired_date_concurrent_edit_late_remove_and_disable_bind_races(monkeypatch):
    """CR-C03 / CR-C10: 到期 date 写回与并发改为未来时间屏障、真实迟到撤 Job vs 重启用交错、停号与并发建绑双向竞态。"""
    import json
    from datetime import timedelta

    engine, factory = await _make_db()
    scheduled_jobs: dict[int, list] = {}

    async def fake_add_job(task: Task) -> bool:
        scheduled_jobs[task.id] = [task.id, int(task.managed_version or 0)]
        return True

    async def fake_remove_job(task_id: int) -> bool:
        scheduled_jobs.pop(task_id, None)
        return True

    monkeypatch.setattr(scheduler_module, "add_task_job", fake_add_job)
    monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)
    monkeypatch.setattr(scheduler_module, "async_session_factory", factory)

    try:
        # ── A. CR-C03：到期 date 读后屏障期间并发改为未来时间 -> 绝不误标 COMPLETED ──
        past_iso = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        future_iso = (datetime.now(timezone.utc) + timedelta(hours=4)).isoformat()

        # A1. reconcile_task_jobs 场景（同时覆盖受管任务与手动任务 managed_version==0）
        async with factory() as db:
            ts_d, ids_d = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="到期并发编辑集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="一次任务",
                            default_trigger_type="date",
                            default_trigger_config={"run_date": future_iso},
                            messages=[TaskSetItemMessageInput(content=".once")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            managed_tid = ids_d[0]
            item_d_id = (
                await db.execute(select(TaskSetItem.id).where(TaskSetItem.task_set_id == ts_d.id))
            ).scalar_one()
            # 模拟该受管任务已运行到期
            t_m = await db.get(Task, managed_tid)
            t_m.trigger_config = json.dumps({"run_date": past_iso})

            # 再建一条手动 date 任务（managed_version=0），验证非受管任务改未来时间同样受 trigger_config 条件保护
            manual_t = Task(
                owner_user_id=1,
                name="手动一次任务",
                trigger_type=TriggerType.DATE,
                trigger_config=json.dumps({"run_date": past_iso}),
                message_content=".m_once",
                account_id=1,
                group_id=1,
                status=TaskStatus.ACTIVE,
                is_active=True,
                daily_window_start="09:00",
                daily_window_end="09:01",
            )
            db.add(manual_t)
            await db.commit()
            manual_tid = manual_t.id

        orig_mark = scheduler_module._mark_expired_date_completed
        mark_entered = asyncio.Event()
        mark_release = asyncio.Event()

        async def barrier_mark(task_id_arg, **kwargs):
            if not mark_entered.is_set():
                mark_entered.set()
                await mark_release.wait()
            return await orig_mark(task_id_arg, **kwargs)

        monkeypatch.setattr(scheduler_module, "_mark_expired_date_completed", barrier_mark)

        # 启动 reconcile_task_jobs，在旧读完过期 date 后暂停于写回前
        rec_task = asyncio.create_task(scheduler_module.reconcile_task_jobs([managed_tid], db_factory=factory))
        await asyncio.wait_for(mark_entered.wait(), timeout=2.0)

        # 并发把受管项改为未来时间并提交！
        new_future_iso = (datetime.now(timezone.utc) + timedelta(hours=6)).isoformat()
        async with factory() as db:
            await TaskSetService.update_item(
                db,
                1,
                ts_d.id,
                item_d_id,
                TaskSetItemInput(
                    name="一次任务",
                    default_trigger_type="date",
                    default_trigger_config={"run_date": new_future_iso},
                    messages=[TaskSetItemMessageInput(content=".once")],
                ),
            )

        mark_release.set()
        rec_res = await rec_task
        assert rec_res.ok is True
        async with factory() as db:
            t_after = await db.get(Task, managed_tid)
            assert t_after.status == TaskStatus.ACTIVE and t_after.is_active is True
            saved_dt = datetime.fromisoformat(json.loads(t_after.trigger_config)["run_date"])
            assert abs((saved_dt - datetime.fromisoformat(new_future_iso)).total_seconds()) < 1.0
        assert managed_tid in scheduled_jobs

        # A2. _execute_task 窗外跳过写回前屏障 + 并发更新手动 date 为未来时间 -> 手动任务仍 ACTIVE！
        mark_entered.clear()
        mark_release.clear()
        # 确保当前时间落在 manual_t 的 daily_window 外（构造一个严格不包含当前时刻的窗口）
        from app.services.template_renderer import get_app_timezone

        now_local = datetime.now(get_app_timezone())
        off_start = ((now_local.hour + 2) % 24)
        off_end = ((now_local.hour + 3) % 24)
        async with factory() as db:
            mt = await db.get(Task, manual_tid)
            mt.daily_window_start = f"{off_start:02d}:00"
            mt.daily_window_end = f"{off_end:02d}:00"
            await db.commit()

        exec_task = asyncio.create_task(scheduler_module._execute_task(manual_tid))
        await asyncio.wait_for(mark_entered.wait(), timeout=2.0)

        # 并发修改手动任务为未来时间（managed_version 仍为 0，仅 trigger_config 变化）
        async with factory() as db:
            mt = await db.get(Task, manual_tid)
            mt.trigger_config = json.dumps({"run_date": new_future_iso})
            await db.commit()

        mark_release.set()
        await exec_task
        monkeypatch.setattr(scheduler_module, "_mark_expired_date_completed", orig_mark)
        async with factory() as db:
            mt_after = await db.get(Task, manual_tid)
            assert mt_after.status == TaskStatus.ACTIVE and mt_after.is_active is True
            saved_mt_dt = datetime.fromisoformat(json.loads(mt_after.trigger_config)["run_date"])
            assert abs((saved_mt_dt - datetime.fromisoformat(new_future_iso)).total_seconds()) < 1.0

        # ── B. CR-C10：真实迟到撤 Job (remove_task_job) vs 重启用 (add_task_job) 交错 ──
        async with factory() as db:
            ts_r, ids_r = await TaskSetService.create_set(
                db,
                1,
                TaskSetCreateRequest(
                    name="迟到撤Job集",
                    group_id=1,
                    is_active=True,
                    items=[
                        TaskSetItemInput(
                            name="常驻项",
                            default_trigger_type="interval",
                            default_trigger_config={"seconds": 600},
                            messages=[TaskSetItemMessageInput(content=".alive")],
                        )
                    ],
                    accounts=[TaskSetAccountBindingInput(account_id=1, is_active=True, offset_minutes=0)],
                ),
            )
            race_tid = ids_r[0]
        await scheduler_module.reconcile_task_jobs([race_tid], db_factory=factory)
        assert race_tid in scheduled_jobs

        # Case B1：停用已触发 reconcile 并阻塞在 remove_task_job 内，期间重启用发起 reconcile 必须等 remove 完成再 add！
        rem_entered = asyncio.Event()
        rem_release = asyncio.Event()
        op_order: list[str] = []

        async def barrier_remove(task_id_arg: int) -> bool:
            op_order.append("remove_enter")
            rem_entered.set()
            await rem_release.wait()
            scheduled_jobs.pop(task_id_arg, None)
            op_order.append("remove_done")
            return True

        async def traced_add(task_arg: Task) -> bool:
            op_order.append("add")
            scheduled_jobs[task_arg.id] = [task_arg.id, int(task_arg.managed_version or 0)]
            return True

        monkeypatch.setattr(scheduler_module, "remove_task_job", barrier_remove)
        monkeypatch.setattr(scheduler_module, "add_task_job", traced_add)

        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts_r.id, is_active=False)
        rec_disable = asyncio.create_task(scheduler_module.reconcile_task_jobs([race_tid], db_factory=factory))
        await asyncio.wait_for(rem_entered.wait(), timeout=2.0)

        # 此时停用正阻塞在 remove_task_job，并发重启用并发起 reconcile
        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts_r.id, is_active=True)
        rec_enable = asyncio.create_task(scheduler_module.reconcile_task_jobs([race_tid], db_factory=factory))
        await asyncio.sleep(0.03)
        assert not rec_enable.done()  # 串行锁阻止 add 抢在迟到 remove 之前执行
        rem_release.set()
        res_d, res_e = await asyncio.gather(rec_disable, rec_enable)
        assert res_d.ok and res_e.ok
        assert op_order == ["remove_enter", "remove_done", "add"]
        assert race_tid in scheduled_jobs

        # Case B2：停用提交后未及时对账 -> 重启用提交并已 add_task_job -> 迟到旧停用对账此时才到达，重读最新 DB 绝不移除新 Job！
        monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)
        monkeypatch.setattr(scheduler_module, "add_task_job", fake_add_job)
        async with factory() as db:
            await TaskSetService.set_status(db, 1, ts_r.id, is_active=False)
            await TaskSetService.set_status(db, 1, ts_r.id, is_active=True)
        await scheduler_module.reconcile_task_jobs([race_tid], db_factory=factory)
        assert race_tid in scheduled_jobs
        # 模拟迟到旧停用对账再次执行
        late_res = await scheduler_module.reconcile_task_jobs([race_tid], db_factory=factory)
        assert late_res.ok is True and race_tid in scheduled_jobs

        # ── C. CR-C10：真实并发停号（is_active=False）vs 并发建集/绑定，双顺序屏障均零活跃残留 ──
        from app.services import account_lock_service as als_mod
        from app.services.account_lock_service import three_level_serial_guard

        # 顺序 C1：create_set 先拿 Account 锁并暂停 -> 并发停号被锁阻塞 -> create_set 提交后停号接管并止血
        async with factory() as db:
            acc2 = Account(
                id=2,
                owner_user_id=1,
                name="并发停号测试2",
                api_id=1,
                api_hash="h",
                session_data="sess2",
                status=AccountStatus.ACTIVE,
                is_active=True,
            )
            acc3 = Account(
                id=3,
                owner_user_id=1,
                name="并发停号测试3",
                api_id=1,
                api_hash="h",
                session_data="sess3",
                status=AccountStatus.ACTIVE,
                is_active=True,
            )
            db.add_all([acc2, acc3])
            await db.commit()

        from app.services import task_set_service as tss_mod

        orig_lock_rows = tss_mod.lock_db_rows_in_order
        c1_entered = asyncio.Event()
        c1_release = asyncio.Event()

        async def barrier_lock_c1(db_arg, **kwargs):
            await orig_lock_rows(db_arg, **kwargs)
            if 2 in (kwargs.get("account_ids") or ()) and not c1_entered.is_set():
                c1_entered.set()
                await c1_release.wait()

        monkeypatch.setattr(tss_mod, "lock_db_rows_in_order", barrier_lock_c1)

        async def run_create_acc2():
            async with factory() as cdb:
                return await TaskSetService.create_set(
                    cdb,
                    1,
                    TaskSetCreateRequest(
                        name="并发建集Acc2",
                        group_id=1,
                        is_active=True,
                        items=[
                            TaskSetItemInput(
                                name="项",
                                default_trigger_type="interval",
                                default_trigger_config={"seconds": 600},
                                messages=[TaskSetItemMessageInput(content=".c1")],
                            )
                        ],
                        accounts=[TaskSetAccountBindingInput(account_id=2, is_active=True, offset_minutes=0)],
                    ),
                )

        from app.api import accounts as accounts_api
        from app.schemas.account import AccountUpdate

        async def run_disable_acc2():
            await asyncio.wait_for(c1_entered.wait(), timeout=2.0)
            async with factory() as ddb:
                admin_user = await ddb.get(AdminUser, 1)
                return await accounts_api.update_account(
                    2,
                    AccountUpdate(is_active=False),
                    current_user=admin_user,
                    db=ddb,
                )

        t_c1_create = asyncio.create_task(run_create_acc2())
        t_c1_disable = asyncio.create_task(run_disable_acc2())
        await asyncio.wait_for(c1_entered.wait(), timeout=2.0)
        await asyncio.sleep(0.03)
        assert not t_c1_disable.done()  # 证明真实 update_account 在 Account 级三层锁上串行阻塞等待 create_set
        c1_release.set()
        (_, c1_ids), c1_resp = await asyncio.gather(t_c1_create, t_c1_disable)
        assert c1_resp["success"] is True
        monkeypatch.setattr(tss_mod, "lock_db_rows_in_order", orig_lock_rows)
        await scheduler_module.reconcile_task_jobs(c1_ids, db_factory=factory)
        async with factory() as db:
            for tid in c1_ids:
                row = await db.get(Task, tid)
                assert row.is_active is False and row.status == TaskStatus.PAUSED
                assert tid not in scheduled_jobs

        # 顺序 C2：停号先拿 Account 锁并暂停 -> 并发 create_set 绑定被锁阻塞 -> 停号提交后建绑必落暂停态、零活跃 Job
        c2_entered = asyncio.Event()
        c2_release = asyncio.Event()

        async def run_disable_acc3():
            async with three_level_serial_guard(account_ids=[3]):
                async with factory() as ddb:
                    await als_mod.lock_db_rows_in_order(ddb, account_ids=[3])
                    c2_entered.set()
                    await c2_release.wait()
                    acc = await AccountService.update(ddb, 3, 1, is_active=False)
                    aff = await AccountService.sync_tasks_for_account_state(
                        ddb, acc, manual_deactivated=True, reason="先停后绑"
                    )
                    await ddb.commit()
                    return aff

        async def run_create_acc3():
            await asyncio.wait_for(c2_entered.wait(), timeout=2.0)
            async with factory() as cdb:
                return await TaskSetService.create_set(
                    cdb,
                    1,
                    TaskSetCreateRequest(
                        name="并发建集Acc3",
                        group_id=1,
                        is_active=True,
                        items=[
                            TaskSetItemInput(
                                name="项",
                                default_trigger_type="interval",
                                default_trigger_config={"seconds": 600},
                                messages=[TaskSetItemMessageInput(content=".c2")],
                            )
                        ],
                        accounts=[TaskSetAccountBindingInput(account_id=3, is_active=True, offset_minutes=0)],
                    ),
                )

        t_c2_disable = asyncio.create_task(run_disable_acc3())
        t_c2_create = asyncio.create_task(run_create_acc3())
        await asyncio.wait_for(c2_entered.wait(), timeout=2.0)
        await asyncio.sleep(0.03)
        assert not t_c2_create.done()  # 证明 Account 级三层锁串行阻塞并发建绑
        c2_release.set()
        c2_dis_ids, (_, c2_ids) = await asyncio.gather(t_c2_disable, t_c2_create)
        await scheduler_module.reconcile_task_jobs(set(c2_ids) | set(c2_dis_ids), db_factory=factory)
        async with factory() as db:
            for tid in c2_ids:
                row = await db.get(Task, tid)
                assert row.is_active is False and row.status == TaskStatus.PAUSED
                assert tid not in scheduled_jobs
    finally:
        await engine.dispose()
