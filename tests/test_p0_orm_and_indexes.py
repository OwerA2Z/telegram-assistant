"""P0 批次 1 回归测试：ORM lazy='noload' 级联查询收敛、CR-01 同会话防护、message_logs 索引迁移与 bootstrap 补齐。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, event, inspect, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.api.accounts import _build_lock_out
from app.db.base import Base
from app.db.bootstrap import _ensure_message_log_indexes
from app.models.account import Account, AccountStatus
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.playbook import Playbook
from app.models.playbook_manual_batch import PlaybookManualBatch, PlaybookManualBatchStatus
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.models.task import ConflictPolicy, SendStrategy, Task, TaskStatus, TriggerType
from app.models.task_message import TaskMessage
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.schemas.task_set import (
    TaskSetAccountBindingInput,
    TaskSetCreateRequest,
    TaskSetItemInput,
    TaskSetItemMessageInput,
)
from app.services.account_lock_service import AccountLockService
from app.services.account_service import AccountService
from app.services.message_log_service import MessageLogService
from app.services.playbook_service import PlaybookService
from app.services.task_queue_service import TaskQueueService
from app.services.task_set_service import TaskSetService
from app.workers.playbook_executor import PlaybookExecutor

REPO_ROOT = Path(__file__).resolve().parent.parent

EXPECTED_NEW_INDEXES: dict[str, list[str]] = {
    "ix_message_logs_owner_id": ["owner_user_id", "id"],
    "ix_message_logs_owner_status_id": ["owner_user_id", "status", "id"],
    "ix_message_logs_task_id_id": ["task_id", "id"],
    "ix_message_logs_account_id_id": ["account_id", "id"],
}


async def _create_test_db(tmp_path: Path, name: str = "p0.db"):
    db_path = tmp_path / name
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return engine, session_factory


async def _seed_core_entities(session_factory):
    now = datetime.now(timezone.utc)
    async with session_factory() as db:
        owner = AdminUser(username="p0_admin", password_hash="hashed", is_active=True)
        db.add(owner)
        await db.flush()

        account = Account(
            owner_user_id=owner.id,
            name="主力测试号",
            phone="+8613800001111",
            api_id=12345,
            api_hash="hash_value",
            session_data="fake-encrypted-session",
            status=AccountStatus.ACTIVE,
            is_active=True,
        )
        group = Group(
            owner_user_id=owner.id,
            name="核心测试群",
            chat_id=-100100001,
            can_send=True,
            is_active=True,
        )
        db.add_all([account, group])
        await db.flush()

        task = Task(
            owner_user_id=owner.id,
            name="定时打怪任务",
            trigger_type=TriggerType.INTERVAL,
            trigger_config='{"seconds": 60}',
            message_content=".打怪",
            account_id=account.id,
            group_id=group.id,
            send_strategy=SendStrategy.FIXED,
            conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            status=TaskStatus.ACTIVE,
            is_active=True,
        )
        task.messages = [
            TaskMessage(sort_order=0, content=".打怪", delay_after_min=1.0, delay_after_max=2.0),
            TaskMessage(sort_order=1, content=".拾取", delay_after_min=2.5, delay_after_max=4.0),
        ]
        db.add(task)
        await db.flush()

        playbook = Playbook(
            owner_user_id=owner.id,
            code="pb_p0_perf",
            name="P0 性能测试剧本",
            group_id=group.id,
            bot_identifier="@test_bot",
            is_active=True,
        )
        db.add(playbook)
        await db.flush()

        run = PlaybookRun(
            playbook_id=playbook.id,
            owner_user_id=owner.id,
            snapshot_json=json.dumps({"playbook": {"name": playbook.name, "code": playbook.code}}),
            status=PlaybookRunStatus.RUNNING,
            heartbeat_at=now,
            started_at=now,
        )
        db.add(run)
        await db.flush()

        step1 = PlaybookRunStep(
            run_id=run.id,
            step_index=0,
            step_id="step_1",
            step_type="send_command",
            account_id=account.id,
            rendered_command=".打怪",
            status=PlaybookStepStatus.SUCCESS,
        )
        step2 = PlaybookRunStep(
            run_id=run.id,
            step_index=1,
            step_id="step_2",
            step_type="send_command",
            account_id=account.id,
            rendered_command=".拾取",
            status=PlaybookStepStatus.SUCCESS,
        )
        db.add_all([step1, step2])

        full_log = MessageLog(
            owner_user_id=owner.id,
            task_id=task.id,
            account_id=account.id,
            group_id=group.id,
            playbook_run_id=run.id,
            message_content=".打怪",
            status=LogStatus.PENDING,
        )
        nullable_log = MessageLog(
            owner_user_id=owner.id,
            task_id=None,
            account_id=None,
            group_id=None,
            playbook_run_id=None,
            message_content="无外键记录",
            status=LogStatus.SUCCESS,
        )
        queue_item = TaskQueueItem(
            task_id=task.id,
            owner_user_id=owner.id,
            account_id=account.id,
            group_id=group.id,
            message_content=".打怪",
            messages_json=json.dumps([{"content": ".打怪", "delay_after_min": 1.0, "delay_after_max": 2.0}]),
            status=TaskQueueStatus.PENDING,
            available_at=now,
        )
        lock = AccountExclusiveLock(
            account_id=account.id,
            owner_user_id=owner.id,
            lock_mode="playbook",
            holder_type="playbook_run",
            holder_id=run.id,
            lock_token="tok-p0-lock",
            acquired_at=now,
            expires_at=now + timedelta(minutes=5),
        )
        batch = PlaybookManualBatch(
            playbook_id=playbook.id,
            owner_user_id=owner.id,
            total_rounds=3,
            current_round=1,
            interval_seconds=60,
            status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
            next_round_at=now + timedelta(seconds=45),
            heartbeat_at=now,
            started_at=now,
        )
        db.add_all([full_log, nullable_log, queue_item, lock, batch])
        await db.commit()

        return {
            "owner_id": owner.id,
            "account_id": account.id,
            "group_id": group.id,
            "task_id": task.id,
            "playbook_id": playbook.id,
            "run_id": run.id,
            "full_log_id": full_log.id,
            "nullable_log_id": nullable_log.id,
            "queue_item_id": queue_item.id,
            "batch_id": batch.id,
        }


def _capture_sql(sync_engine):
    sqls: list[str] = []

    def _listener(_conn, _cursor, statement, _parameters, _context, _executemany):
        sqls.append(statement)

    event.listen(sync_engine, "before_cursor_execute", _listener)
    return sqls, lambda: event.remove(sync_engine, "before_cursor_execute", _listener)


@pytest.mark.asyncio
async def test_sql_count_and_no_cascade_on_hot_list_and_update_queries(tmp_path: Path):
    """AC01/V01：全新会话 + 完整外键样本下验证高频列表与 update_result 零多余级联查询。"""
    engine, session_factory = await _create_test_db(tmp_path, "ac01_sql.db")
    try:
        ids = await _seed_core_entities(session_factory)

        # 1) PlaybookService.list_runs
        sqls, detach = _capture_sql(engine.sync_engine)
        try:
            async with session_factory() as db:
                runs, total = await PlaybookService.list_runs(db, ids["owner_id"])
        finally:
            detach()

        assert total == 1
        assert len(runs) == 1
        assert len(sqls) == 3, f"list_runs SQL 应为 3 条，实际 {len(sqls)}: {sqls}"
        joined = "\n".join(sqls).lower()
        for forbidden in ("playbook_run_steps", "admin_users", "from groups"):
            assert forbidden not in joined, f"list_runs 不应查询 {forbidden}: {sqls}"
        run_out = PlaybookService.build_run_out(runs[0])
        assert run_out.playbook_name == "P0 性能测试剧本"
        assert run_out.playbook_code == "pb_p0_perf"
        assert runs[0].steps == []

        # 2) MessageLogService.get_all（同时覆盖完整外键行与可空外键合法空值行）
        sqls, detach = _capture_sql(engine.sync_engine)
        try:
            async with session_factory() as db:
                logs = await MessageLogService.get_all(db, ids["owner_id"])
        finally:
            detach()

        assert len(logs) == 2
        assert len(sqls) == 4, f"list_logs SQL 应为 4 条，实际 {len(sqls)}: {sqls}"
        joined = "\n".join(sqls).lower()
        for forbidden in ("playbook_runs", "playbook_run_steps", "task_messages", "admin_users"):
            assert forbidden not in joined, f"list_logs 不应查询 {forbidden}: {sqls}"
        by_id = {row.id: row for row in logs}
        full_row = by_id[ids["full_log_id"]]
        null_row = by_id[ids["nullable_log_id"]]
        assert full_row.task is not None and full_row.task.name == "定时打怪任务"
        assert full_row.account is not None and full_row.account.name == "主力测试号"
        assert full_row.group is not None and full_row.group.name == "核心测试群"
        assert full_row.playbook_run is None
        assert null_row.task is None and null_row.account is None and null_row.group is None

        # 3) TaskQueueService.get_all
        sqls, detach = _capture_sql(engine.sync_engine)
        try:
            async with session_factory() as db:
                items = await TaskQueueService.get_all(db, ids["owner_id"])
        finally:
            detach()

        assert len(items) == 1
        assert len(sqls) == 4, f"list_queue SQL 应为 4 条，实际 {len(sqls)}: {sqls}"
        joined = "\n".join(sqls).lower()
        for forbidden in ("task_messages", "admin_users"):
            assert forbidden not in joined, f"list_queue 不应查询 {forbidden}: {sqls}"
        assert items[0].task is not None and items[0].task.name == "定时打怪任务"
        assert items[0].task.messages == []
        assert items[0].account is not None and items[0].account.name == "主力测试号"
        assert items[0].group is not None and items[0].group.name == "核心测试群"

        # 4) MessageLogService.update_result
        sqls, detach = _capture_sql(engine.sync_engine)
        try:
            async with session_factory() as db:
                updated = await MessageLogService.update_result(
                    db,
                    ids["full_log_id"],
                    status=LogStatus.SUCCESS,
                    bot_reply_text="击杀成功",
                    execution_time_ms=123.4,
                )
        finally:
            detach()

        assert updated is not None
        assert updated.status == LogStatus.SUCCESS
        assert len(sqls) == 2, f"update_result SQL 应为 2 条（1 SELECT + 1 UPDATE），实际 {len(sqls)}: {sqls}"
        joined = "\n".join(sqls).lower()
        for forbidden in ("from tasks", "from accounts", "from groups", "playbook_runs", "admin_users"):
            assert forbidden not in joined, f"update_result 不应查询 {forbidden}: {sqls}"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_display_fields_non_empty_for_detail_locks_and_cancellations(tmp_path: Path):
    """AC02/V02：验证详情、账号互斥锁列表、cancel_run 与 cancel_manual_batch（活跃/终态）展示字段全部非空。"""
    engine, session_factory = await _create_test_db(tmp_path, "ac02_display.db")
    try:
        ids = await _seed_core_entities(session_factory)

        # 1) get_run_detail
        sqls, detach = _capture_sql(engine.sync_engine)
        try:
            async with session_factory() as db:
                detail = await PlaybookService.get_run_detail(db, ids["run_id"], ids["owner_id"])
        finally:
            detach()
        assert detail is not None
        detail_out = PlaybookService.build_run_detail_out(detail)
        assert detail_out.playbook_name == "P0 性能测试剧本"
        assert detail_out.playbook_code == "pb_p0_perf"
        assert len(detail_out.steps) == 2
        assert all(s.account_name == "主力测试号" for s in detail_out.steps)
        joined = "\n".join(sqls).lower()
        assert "admin_users" not in joined

        # 2) AccountLockService.list_active_locks
        async with session_factory() as db:
            locks = await AccountLockService.list_active_locks(db, ids["owner_id"])
        assert len(locks) == 1
        lock_out = _build_lock_out(locks[0])
        assert lock_out.account_name == "主力测试号"

        # 3) PlaybookExecutor.cancel_run & cancel_manual_batch（含终态路径）
        executor = PlaybookExecutor()
        ok_run, _, cancelled_run = await executor.cancel_run(
            ids["run_id"], ids["owner_id"], session_factory
        )
        assert ok_run is True and cancelled_run is not None
        cancelled_run_out = PlaybookService.build_run_out(cancelled_run)
        assert cancelled_run_out.playbook_name == "P0 性能测试剧本"
        assert cancelled_run_out.playbook_code == "pb_p0_perf"

        ok_batch, _, cancelled_batch = await executor.cancel_manual_batch(
            ids["batch_id"], ids["owner_id"], session_factory
        )
        assert ok_batch is True and cancelled_batch is not None
        batch_out = PlaybookService.build_manual_batch_out(cancelled_batch)
        assert batch_out.playbook_name == "P0 性能测试剧本"
        assert batch_out.playbook_code == "pb_p0_perf"

        # 再次调用取消（已处于终态分支）也必须保留 playbook 展示字段
        ok_batch_2, _, terminal_batch = await executor.cancel_manual_batch(
            ids["batch_id"], ids["owner_id"], session_factory
        )
        assert ok_batch_2 is True and terminal_batch is not None
        terminal_batch_out = PlaybookService.build_manual_batch_out(terminal_batch)
        assert terminal_batch_out.playbook_name == "P0 性能测试剧本"
        assert terminal_batch_out.playbook_code == "pb_p0_perf"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_same_session_reset_failure_idempotent_and_no_duplicate_messages(tmp_path: Path):
    """AC02/V02/CR-01：2 条不同正文与延时受管任务经 FAILED -> reset_failure -> 重放后无重复派生消息且严格幂等。"""
    engine, session_factory = await _create_test_db(tmp_path, "ac02_cr01_reset.db")
    try:
        ids = await _seed_core_entities(session_factory)
        async with session_factory() as db:
            req = TaskSetCreateRequest(
                name="CR01 集合",
                group_id=ids["group_id"],
                is_active=True,
                items=[
                    TaskSetItemInput(
                        name="双消息命令项",
                        default_trigger_type=TriggerType.INTERVAL,
                        default_trigger_config={"seconds": 120},
                        messages=[
                            TaskSetItemMessageInput(
                                content=".第一条指令",
                                delay_after_min=1.5,
                                delay_after_max=2.5,
                            ),
                            TaskSetItemMessageInput(
                                content=".第二条指令",
                                delay_after_min=4.0,
                                delay_after_max=6.0,
                            ),
                        ],
                    )
                ],
                accounts=[
                    TaskSetAccountBindingInput(
                        account_id=ids["account_id"],
                        offset_minutes=0,
                        is_active=True,
                    )
                ],
            )
            task_set, _ = await TaskSetService.create_set(db, ids["owner_id"], req)
            set_id = task_set.id
            loaded_set = await TaskSetService.get_owned_set(db, set_id, ids["owner_id"])
            assert loaded_set is not None and len(loaded_set.items) == 1
            item_id = loaded_set.items[0].id

        # 将受管派生任务置为 FAILED 熔断态
        async with session_factory() as db:
            derived = (
                await db.execute(
                    select(Task).where(
                        Task.task_set_id == set_id,
                        Task.task_set_item_id == item_id,
                        Task.account_id == ids["account_id"],
                    )
                )
            ).scalar_one()
            derived_task_id = derived.id
            derived.status = TaskStatus.FAILED
            derived.is_active = False
            derived.retry_count = 3
            await db.commit()

        # 首次重置熔断
        async with session_factory() as db:
            ts1, affected1 = await TaskSetService.reset_failure(
                db, ids["owner_id"], set_id, item_id, ids["account_id"]
            )
            assert ts1 is not None
            assert derived_task_id in affected1

        # 读取首次重置后的版本号并插入一条新待发队列，验证重放不升版本也不取消新队列
        async with session_factory() as db:
            fresh_task = (
                await db.execute(select(Task).where(Task.id == derived_task_id))
            ).scalar_one()
            version_after_first = fresh_task.managed_version
            q_item = await TaskQueueService.enqueue(db, fresh_task)
            new_queue_id = q_item.id
            await db.commit()

        # 重放第二次 reset_failure（应命中目标态幂等）
        async with session_factory() as db:
            ts2, affected2 = await TaskSetService.reset_failure(
                db, ids["owner_id"], set_id, item_id, ids["account_id"]
            )
            assert ts2 is not None
            assert affected2 == []

        # 全新会话严格核对 task_messages 行数、顺序、正文、延时、版本与新队列状态
        async with session_factory() as db:
            final_task = (
                await db.execute(select(Task).where(Task.id == derived_task_id))
            ).scalar_one()
            assert final_task.status == TaskStatus.ACTIVE
            assert final_task.retry_count == 0
            assert final_task.managed_version == version_after_first

            msg_rows = list(
                (
                    await db.execute(
                        select(TaskMessage)
                        .where(TaskMessage.task_id == derived_task_id)
                        .order_by(TaskMessage.sort_order.asc(), TaskMessage.id.asc())
                    )
                ).scalars().all()
            )
            assert len(msg_rows) == 2
            assert [(m.sort_order, m.content, m.delay_after_min, m.delay_after_max) for m in msg_rows] == [
                (0, ".第一条指令", 1.5, 2.5),
                (1, ".第二条指令", 4.0, 6.0),
            ]

            q_check = await db.get(TaskQueueItem, new_queue_id)
            assert q_check is not None
            assert q_check.status == TaskQueueStatus.PENDING
            assert json.loads(q_check.messages_json) == [
                {"content": ".第一条指令", "delay_after_min": 1.5, "delay_after_max": 2.5},
                {"content": ".第二条指令", "delay_after_min": 4.0, "delay_after_max": 6.0},
            ]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_same_session_enqueue_and_derived_delete_no_orphans(tmp_path: Path):
    """AC02/V02/CR-01：同会话无 selectinload 查出 Task 后调用 enqueue/enqueue_for_task 保留完整快照，删派生任务零孤儿消息。"""
    engine, session_factory = await _create_test_db(tmp_path, "ac02_cr01_enqueue.db")
    try:
        ids = await _seed_core_entities(session_factory)
        expected_msgs = [
            {"content": ".打怪", "delay_after_min": 1.0, "delay_after_max": 2.0},
            {"content": ".拾取", "delay_after_min": 2.5, "delay_after_max": 4.0},
        ]

        # 1) 同会话先无 selectinload 查询 Task（NoLoader 缓存空列表），再调用 enqueue
        async with session_factory() as db:
            bare_task = (
                await db.execute(select(Task).where(Task.id == ids["task_id"]))
            ).scalar_one()
            assert bare_task.messages == []
            q1 = await TaskQueueService.enqueue(db, bare_task)
            assert json.loads(q1.messages_json) == expected_msgs
            await db.commit()

        # 2) 同会话先无 selectinload 查询 Task，再调用 enqueue_for_task（关闭去重且忽略互斥锁以验证真实入队快照）
        async with session_factory() as db:
            bare_task = (
                await db.execute(select(Task).where(Task.id == ids["task_id"]))
            ).scalar_one()
            assert bare_task.messages == []
            bare_task.skip_duplicate_enqueue = False
            bare_task.conflict_policy = ConflictPolicy.IGNORE_BUSY
            res = await TaskQueueService.enqueue_for_task(
                db,
                ids["task_id"],
                require_active=True,
            )
            assert res["enqueued_count"] == 1
            assert json.loads(res["items"][0].messages_json) == expected_msgs
            await db.commit()

        # 3) SQLite（PRAGMA foreign_keys=0）下删除任务集合，核验派生 task_messages 零孤儿残留
        async with session_factory() as db:
            req = TaskSetCreateRequest(
                name="删除孤儿检查集合",
                group_id=ids["group_id"],
                is_active=True,
                items=[
                    TaskSetItemInput(
                        name="带消息项",
                        default_trigger_type=TriggerType.INTERVAL,
                        default_trigger_config={"seconds": 180},
                        messages=[
                            TaskSetItemMessageInput(content=".消息A", delay_after_min=1.0, delay_after_max=1.0),
                            TaskSetItemMessageInput(content=".消息B", delay_after_min=2.0, delay_after_max=2.0),
                        ],
                    )
                ],
                accounts=[
                    TaskSetAccountBindingInput(account_id=ids["account_id"], offset_minutes=0, is_active=True)
                ],
            )
            ts, _ = await TaskSetService.create_set(db, ids["owner_id"], req)
            del_set_id = ts.id

        async with session_factory() as db:
            derived_ids = list(
                (await db.execute(select(Task.id).where(Task.task_set_id == del_set_id))).scalars().all()
            )
            assert len(derived_ids) == 1
            before_cnt = len(
                (await db.execute(select(TaskMessage).where(TaskMessage.task_id.in_(derived_ids)))).scalars().all()
            )
            assert before_cnt == 2

            deleted, _ = await TaskSetService.delete_set(db, ids["owner_id"], del_set_id)
            assert deleted is True

        async with session_factory() as db:
            orphan_cnt = len(
                (await db.execute(select(TaskMessage).where(TaskMessage.task_id.in_(derived_ids)))).scalars().all()
            )
            assert orphan_cnt == 0, f"删除派生任务后不应遗留孤儿 task_messages，实际: {orphan_cnt}"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c01_account_delete_cleans_managed_task_messages_and_preserves_manual_tasks(tmp_path: Path):
    """CR-C01：SQLite 外键关闭 + 同会话先裸查受管 Task 后删号，受管派生 task_messages 零孤儿残留且手工任务消息完好保留。"""
    engine, session_factory = await _create_test_db(tmp_path, "cr_c01_account_delete.db")
    try:
        ids = await _seed_core_entities(session_factory)
        manual_task_id = ids["task_id"]

        # 为同一账号创建受管任务集合（生成含 2 条消息的派生受管 Task）
        async with session_factory() as db:
            req = TaskSetCreateRequest(
                name="CR-C01 删号清理集合",
                group_id=ids["group_id"],
                is_active=True,
                items=[
                    TaskSetItemInput(
                        name="受管双消息项",
                        default_trigger_type=TriggerType.INTERVAL,
                        default_trigger_config={"seconds": 180},
                        messages=[
                            TaskSetItemMessageInput(content=".受管消息1", delay_after_min=1.0, delay_after_max=2.0),
                            TaskSetItemMessageInput(content=".受管消息2", delay_after_min=3.0, delay_after_max=4.0),
                        ],
                    )
                ],
                accounts=[
                    TaskSetAccountBindingInput(account_id=ids["account_id"], offset_minutes=0, is_active=True)
                ],
            )
            ts, _ = await TaskSetService.create_set(db, ids["owner_id"], req)
            set_id = ts.id

        # 确认初始状态：SQLite 外键关闭，受管派生任务与手工单账号任务各有 2 条消息
        async with session_factory() as db:
            fk_status = (await db.execute(text("PRAGMA foreign_keys"))).scalar()
            assert fk_status == 0
            managed_task_id = (
                await db.execute(
                    select(Task.id).where(
                        Task.task_set_id == set_id,
                        Task.account_id == ids["account_id"],
                    )
                )
            ).scalar_one()
            assert len(
                (await db.execute(select(TaskMessage).where(TaskMessage.task_id == managed_task_id))).scalars().all()
            ) == 2
            assert len(
                (await db.execute(select(TaskMessage).where(TaskMessage.task_id == manual_task_id))).scalars().all()
            ) == 2

        # 关键回归：在同一会话内先不带 selectinload 裸查受管 Task（触发 NoLoader 缓存空集合），再调用 delete_with_cleanup
        async with session_factory() as db:
            bare_managed = (
                await db.execute(select(Task).where(Task.id == managed_task_id))
            ).scalar_one()
            bare_manual = (
                await db.execute(select(Task).where(Task.id == manual_task_id))
            ).scalar_one()
            assert bare_managed.messages == []
            assert bare_manual.messages == []

            deleted, affected_ids = await AccountService.delete_with_cleanup(
                db, ids["account_id"], ids["owner_id"]
            )
            assert deleted is True
            assert managed_task_id in affected_ids
            assert manual_task_id in affected_ids
            await db.commit()

        # 提交后全新会话核对：受管任务及其消息完全清空，手工任务停用保留且其 2 条消息原样留存
        async with session_factory() as db:
            assert await db.get(Account, ids["account_id"]) is None
            assert await db.get(Task, managed_task_id) is None
            managed_orphans = list(
                (
                    await db.execute(
                        select(TaskMessage).where(TaskMessage.task_id == managed_task_id)
                    )
                ).scalars().all()
            )
            assert managed_orphans == [], f"删号后受管任务遗留孤儿 task_messages: {managed_orphans}"

            kept_manual = await db.get(Task, manual_task_id)
            assert kept_manual is not None
            assert kept_manual.is_active is False
            assert kept_manual.status == TaskStatus.PAUSED
            manual_msgs = list(
                (
                    await db.execute(
                        select(TaskMessage)
                        .where(TaskMessage.task_id == manual_task_id)
                        .order_by(TaskMessage.sort_order.asc())
                    )
                ).scalars().all()
            )
            assert [(m.sort_order, m.content, m.delay_after_min, m.delay_after_max) for m in manual_msgs] == [
                (0, ".打怪", 1.0, 2.0),
                (1, ".拾取", 2.5, 4.0),
            ]
    finally:
        await engine.dispose()


def _create_legacy_message_logs_db(sync_url: str, *, with_alembic_version: bool) -> None:
    eng = create_engine(sync_url)
    try:
        with eng.begin() as conn:
            conn.execute(
                text(
                    """
                    CREATE TABLE message_logs (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        owner_user_id INTEGER,
                        task_id INTEGER,
                        account_id INTEGER,
                        group_id INTEGER,
                        playbook_run_id INTEGER,
                        message_content TEXT,
                        telegram_message_id INTEGER,
                        bot_reply_text TEXT,
                        bot_reply_msg_id INTEGER,
                        extracted_vars_json TEXT,
                        status VARCHAR(20),
                        error_message TEXT,
                        execution_time_ms FLOAT,
                        executed_at DATETIME,
                        created_at DATETIME,
                        updated_at DATETIME
                    )
                    """
                )
            )
            conn.execute(
                text(
                    "CREATE INDEX ix_message_logs_owner_user_id ON message_logs (owner_user_id)"
                )
            )
            conn.execute(
                text(
                    "CREATE INDEX ix_message_logs_playbook_run_id ON message_logs (playbook_run_id)"
                )
            )
            if with_alembic_version:
                conn.execute(
                    text("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL)")
                )
                conn.execute(
                    text("INSERT INTO alembic_version (version_num) VALUES ('20261225_pb_quota_cooldowns')")
                )
    finally:
        eng.dispose()


def _get_message_log_indexes(sync_url: str) -> dict[str, list[str]]:
    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            insp = inspect(conn)
            return {
                idx["name"]: list(idx["column_names"])
                for idx in insp.get_indexes("message_logs")
            }
    finally:
        eng.dispose()


def test_message_logs_alembic_migration_and_bootstrap_on_legacy_schema(tmp_path: Path):
    """AC03/V03：在仅含旧 message_logs 表与旧 2 索引的 SQLite 夹具上验证 Alembic 升级/重复/降级/重升与 bootstrap 补齐。"""
    alembic_db = tmp_path / "legacy_alembic.db"
    sync_url = f"sqlite:///{alembic_db}"
    async_url = f"sqlite+aiosqlite:///{alembic_db}"
    _create_legacy_message_logs_db(sync_url, with_alembic_version=True)

    alembic_bin = Path(sys.executable).parent / "alembic"
    env = {
        "PATH": str(Path(sys.executable).parent) + ":/usr/bin:/bin",
        "DATABASE_URL": async_url,
    }

    def _run_alembic(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )

    # 1) 唯一 head 与长度 <= 32
    heads = _run_alembic("heads")
    assert heads.returncode == 0, heads.stderr
    head_ids = [line.split()[0].strip() for line in heads.stdout.splitlines() if line.strip()]
    assert len(head_ids) == 1, f"expected single alembic head, got: {head_ids}"
    assert len(head_ids[0]) <= 32

    # 2) upgrade 至 20261225_msg_log_indexes 创建全部 4 个复合索引并保留原 2 索引
    up1 = _run_alembic("upgrade", "20261225_msg_log_indexes")
    assert up1.returncode == 0, f"{up1.stdout}\n{up1.stderr}"
    idx_after_up1 = _get_message_log_indexes(sync_url)
    for name, cols in EXPECTED_NEW_INDEXES.items():
        assert idx_after_up1.get(name) == cols, f"索引 {name} 列序不符: {idx_after_up1}"
    assert idx_after_up1.get("ix_message_logs_owner_user_id") == ["owner_user_id"]
    assert idx_after_up1.get("ix_message_logs_playbook_run_id") == ["playbook_run_id"]

    # 3) 重复 upgrade 幂等（即使索引已存在也零报错）
    up_noop = _run_alembic("upgrade", "20261225_msg_log_indexes")
    assert up_noop.returncode == 0, up_noop.stderr
    stamp_prev = _run_alembic("stamp", "20261225_pb_quota_cooldowns")
    assert stamp_prev.returncode == 0, stamp_prev.stderr
    up_idempotent = _run_alembic("upgrade", "20261225_msg_log_indexes")
    assert up_idempotent.returncode == 0, f"重复执行 IF NOT EXISTS 迁移失败: {up_idempotent.stderr}"

    # 4) downgrade -1 仅移除 4 个新索引，原 2 索引完好保留
    down1 = _run_alembic("downgrade", "-1")
    assert down1.returncode == 0, f"{down1.stdout}\n{down1.stderr}"
    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar() == "20261225_pb_quota_cooldowns"
    finally:
        eng.dispose()
    idx_after_down = _get_message_log_indexes(sync_url)
    for name in EXPECTED_NEW_INDEXES:
        assert name not in idx_after_down
    assert idx_after_down.get("ix_message_logs_owner_user_id") == ["owner_user_id"]
    assert idx_after_down.get("ix_message_logs_playbook_run_id") == ["playbook_run_id"]

    # 5) 再次 upgrade head 完整恢复（包含后续迁移）
    up2 = _run_alembic("upgrade", "head")
    assert up2.returncode == 0, up2.stderr
    idx_after_up2 = _get_message_log_indexes(sync_url)
    for name, cols in EXPECTED_NEW_INDEXES.items():
        assert idx_after_up2.get(name) == cols

    # 6) bootstrap._ensure_message_log_indexes 在无 Alembic 的旧表夹具上两次幂等执行
    boot_db = tmp_path / "legacy_bootstrap.db"
    boot_sync_url = f"sqlite:///{boot_db}"
    _create_legacy_message_logs_db(boot_sync_url, with_alembic_version=False)
    boot_eng = create_engine(boot_sync_url)
    try:
        with boot_eng.begin() as conn:
            _ensure_message_log_indexes(conn)
            _ensure_message_log_indexes(conn)
    finally:
        boot_eng.dispose()
    boot_indexes = _get_message_log_indexes(boot_sync_url)
    for name, cols in EXPECTED_NEW_INDEXES.items():
        assert boot_indexes.get(name) == cols
    assert boot_indexes.get("ix_message_logs_owner_user_id") == ["owner_user_id"]
    assert boot_indexes.get("ix_message_logs_playbook_run_id") == ["playbook_run_id"]
