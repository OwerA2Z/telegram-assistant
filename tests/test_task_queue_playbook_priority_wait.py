import asyncio
import json
import subprocess
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import Settings, get_settings
from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_queue_columns
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_manual_batch import PlaybookManualBatch, PlaybookManualBatchStatus
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.system_setting import SystemSetting
from app.models.task import ConflictPolicy, SendStrategy, Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_item import TaskSetItem
from app.schemas.system_setting import TelegramTaskQueueSettingsUpdate
from app.services.account_lock_service import AccountLockService
from app.services.message_engine import InteractiveResult, SendResult
from app.services.system_setting_service import SystemSettingService
from app.services.task_queue_service import TaskQueueService
from app.services.template_renderer import is_within_daily_window
from app.workers.playbook_executor import PlaybookExecutor
from app.workers.task_executor import TaskExecutor

REPO_ROOT = Path(__file__).resolve().parent.parent


async def _make_session_factory(tmp_path: Path | None = None, name: str = "test.db"):
    register_models()
    if tmp_path:
        url = f"sqlite+aiosqlite:///{tmp_path / name}"
        engine = create_async_engine(url, echo=False, connect_args={"timeout": 30})
    else:
        url = "sqlite+aiosqlite:///:memory:"
        engine = create_async_engine(url, echo=False)
    async with engine.begin() as conn:
        if tmp_path:
            await conn.execute(text("PRAGMA journal_mode=WAL"))
            await conn.execute(text("PRAGMA busy_timeout=30000"))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    return engine, factory


async def _seed_user_acc_group(db, username="admin1", acc_name="账号A", group_name="群A"):
    user = AdminUser(
        username=username,
        password_hash="test_hash",
        is_active=True,
    )
    db.add(user)
    await db.flush()
    acc = Account(
        owner_user_id=user.id,
        account_type=AccountType.USER,
        name=acc_name,
        phone=f"+861380000{user.id:04d}",
        session_data="fake_session",
        status=AccountStatus.ACTIVE,
        is_active=True,
    )
    grp = Group(
        owner_user_id=user.id,
        chat_id=f"-100100{user.id:04d}",
        name=group_name,
    )
    db.add_all([acc, grp])
    await db.flush()
    return user, acc, grp


def _make_outside_daily_window(now_utc: datetime) -> tuple[str, str]:
    """构造保证当前时刻一定落在窗口之外的 10 分钟 HH:MM 窗口。"""
    from zoneinfo import ZoneInfo

    tz = ZoneInfo(get_settings().APP_TIMEZONE)
    local_now = now_utc.astimezone(tz)
    start_dt = local_now + timedelta(hours=3)
    end_dt = start_dt + timedelta(minutes=10)
    w_start, w_end = start_dt.strftime("%H:%M"), end_dt.strftime("%H:%M")
    assert not is_within_daily_window(w_start, w_end, now=now_utc)
    return w_start, w_end


def _make_inside_daily_window(now_utc: datetime) -> tuple[str, str]:
    """构造保证当前时刻一定落在窗口之内的 HH:MM 窗口。"""
    from zoneinfo import ZoneInfo

    tz = ZoneInfo(get_settings().APP_TIMEZONE)
    local_now = now_utc.astimezone(tz)
    start_dt = local_now - timedelta(hours=1)
    end_dt = local_now + timedelta(hours=1)
    w_start, w_end = start_dt.strftime("%H:%M"), end_dt.strftime("%H:%M")
    assert is_within_daily_window(w_start, w_end, now=now_utc)
    return w_start, w_end


# ==============================================================================
# AC01: 持剧本锁期间触发单定时任务（含受管任务集合派生）改为入队等待而非跳过
# ==============================================================================


@pytest.mark.asyncio
async def test_ac01_locked_account_enqueues_instead_of_skipping_normal_and_managed():
    engine, factory = await _make_session_factory()
    try:
        now = datetime.now(timezone.utc)
        w_start, w_end = _make_inside_daily_window(now)
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db)

            # 普通单定时任务 T1
            t1 = Task(
                owner_user_id=user.id,
                name="单定时T1",
                account_id=acc.id,
                group_id=grp.id,
                message_content=".打坐",
                trigger_type=TriggerType.INTERVAL,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                daily_window_start=w_start,
                daily_window_end=w_end,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            # 受管任务集合派生任务 T2
            ts = TaskSet(owner_user_id=user.id, name="日常集合", group_id=grp.id, is_active=True)
            db.add_all([t1, ts])
            await db.flush()
            tsi = TaskSetItem(
                task_set_id=ts.id,
                name="集合命令",
                message_content=".闭关",
                default_trigger_type=TriggerType.INTERVAL,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
            )
            tsa = TaskSetAccount(task_set_id=ts.id, account_id=acc.id, is_active=True)
            db.add_all([tsi, tsa])
            await db.flush()
            t2 = Task(
                owner_user_id=user.id,
                name="受管T2",
                task_set_id=ts.id,
                task_set_item_id=tsi.id,
                managed_version=1,
                account_id=acc.id,
                group_id=grp.id,
                message_content=".闭关",
                trigger_type=TriggerType.INTERVAL,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                daily_window_start=w_start,
                daily_window_end=w_end,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add(t2)
            await db.commit()
            user_id, acc_id, t1_id, t2_id = user.id, acc.id, t1.id, t2.id

        # 账号 A 持剧本互斥锁
        async with factory() as db:
            ok, tok, err = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=101, ttl_seconds=120
            )
            assert ok and tok, err

        # 触发 T1、T2 定时入队
        async with factory() as db:
            r1 = await TaskQueueService.enqueue_for_task(
                db, t1_id, now=now, respect_daily_window=True, require_active=True
            )
            r2 = await TaskQueueService.enqueue_for_task(
                db, t2_id, now=now, respect_daily_window=True, require_active=True
            )
            await db.commit()

        assert r1["enqueued_count"] == 1
        assert r1["waiting_count"] == 1
        assert r1["waiting_account_ids"] == [acc_id]
        assert r2["enqueued_count"] == 1
        assert r2["waiting_count"] == 1
        assert r2["waiting_account_ids"] == [acc_id]
        q1_id = r1["items"][0].id
        q2_id = r2["items"][0].id
        assert r1["items"][0].daily_window_start == w_start
        assert r1["items"][0].daily_window_end == w_end
        assert r2["items"][0].daily_window_start == w_start
        assert r2["items"][0].daily_window_end == w_end

        # 持锁期间既不会被 find_candidates 选中，也不可被直接 claim
        async with factory() as db:
            cands = await TaskQueueService.find_candidates(db, limit=10)
            assert cands == []
        async with factory() as db:
            assert await TaskQueueService.claim(db, q1_id) is None
        async with factory() as db:
            assert await TaskQueueService.claim(db, q2_id) is None
    finally:
        await engine.dispose()


# ==============================================================================
# AC02: 6 路解锁唤醒 + 非零 queue_delay FIFO 顺序 + 等待期取消/暂停/改版拦截
# ==============================================================================


@pytest.mark.asyncio
async def test_ac02_all_six_unlock_paths_wakeup_fifo_delay_and_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, factory = await _make_session_factory(tmp_path, "ac02.db")
    wakeup_calls = 0

    from app.workers.task_executor import task_executor as global_task_executor

    orig_notify = global_task_executor.notify_wakeup

    def _spy_notify():
        nonlocal wakeup_calls
        wakeup_calls += 1
        orig_notify()

    monkeypatch.setattr(global_task_executor, "notify_wakeup", _spy_notify)

    try:
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db)
            await SystemSettingService.update_telegram_task_queue_settings(
                db, TelegramTaskQueueSettingsUpdate(queue_delay_min=2.0, queue_delay_max=2.0)
            )
            pb = Playbook(
                owner_user_id=user.id,
                code="pb_ac02",
                name="测试剧本",
                group_id=grp.id,
                exclusive_lock=True,
                steps_json=json.dumps([]),
                roles_json=json.dumps([{"name": "leader", "account_id": acc.id}]),
                is_active=True,
            )
            t1 = Task(
                owner_user_id=user.id,
                name="任务1",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m1",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t2 = Task(
                owner_user_id=user.id,
                name="任务2",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m2",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            ts = TaskSet(owner_user_id=user.id, name="集合", group_id=grp.id, is_active=True)
            db.add_all([pb, t1, t2, ts])
            await db.flush()
            tsi = TaskSetItem(
                task_set_id=ts.id,
                name="项",
                message_content="m_managed",
                default_trigger_type=TriggerType.INTERVAL,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
            )
            tsa = TaskSetAccount(task_set_id=ts.id, account_id=acc.id, is_active=True)
            db.add_all([tsi, tsa])
            await db.flush()
            t_managed = Task(
                owner_user_id=user.id,
                name="受管改版任务",
                task_set_id=ts.id,
                task_set_item_id=tsi.id,
                managed_version=1,
                account_id=acc.id,
                group_id=grp.id,
                message_content="m_managed",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add(t_managed)
            await db.commit()
            user_id, acc_id, grp_id, pb_id = user.id, acc.id, grp.id, pb.id
            t1_id, t2_id, t_managed_id = t1.id, t2.id, t_managed.id

        pb_exec = PlaybookExecutor()

        def _make_snapshot(steps):
            return {
                "name": "测试剧本",
                "group_id": grp_id,
                "exclusive_lock": True,
                "max_lock_ttl_seconds": 120,
                "cancel_queued_conflict_tasks": False,
                "steps": steps,
                "roles": {
                    "leader": {
                        "count": 1,
                        "selector": {"mode": "explicit", "account_ids": [acc_id]},
                    }
                },
                "vars": {},
            }

        # 路径 1：剧本正常完成 -> finally 释放锁并唤醒
        wakeup_calls = 0
        async with factory() as db:
            run1 = PlaybookRun(
                playbook_id=pb_id,
                owner_user_id=user_id,
                status=PlaybookRunStatus.PENDING,
                execution_token="tok_r1",
                resolved_roles_json=json.dumps({"leader": [acc_id]}),
                snapshot_json=json.dumps(_make_snapshot([])),
            )
            db.add(run1)
            await db.commit()
            run1_id = run1.id
        await pb_exec._execute_run(run1_id, "tok_r1", factory, asyncio.Event())
        assert wakeup_calls >= 1

        # 路径 2：剧本步骤真实异常 -> finally 释放锁并唤醒
        wakeup_calls = 0
        async with factory() as db:
            run2 = PlaybookRun(
                playbook_id=pb_id,
                owner_user_id=user_id,
                status=PlaybookRunStatus.PENDING,
                execution_token="tok_r2",
                resolved_roles_json=json.dumps({"leader": [acc_id]}),
                snapshot_json=json.dumps(
                    _make_snapshot([{"id": "s1", "type": "send_command", "role": "leader", "command": "boom"}])
                ),
            )
            db.add(run2)
            await db.commit()
            run2_id = run2.id

        orig_run_steps = pb_exec._run_step_list
        monkeypatch.setattr(
            pb_exec, "_run_step_list", AsyncMock(side_effect=RuntimeError("simulated step crash"))
        )
        await pb_exec._execute_run(run2_id, "tok_r2", factory, asyncio.Event())
        monkeypatch.setattr(pb_exec, "_run_step_list", orig_run_steps)
        assert wakeup_calls >= 1
        async with factory() as db:
            assert not await AccountLockService.is_account_locked(db, acc_id)

        # 路径 3：cancel_run 释放锁并唤醒
        wakeup_calls = 0
        async with factory() as db:
            ok, tok3, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=303, ttl_seconds=120
            )
            assert ok and tok3
            run3 = PlaybookRun(
                playbook_id=pb_id,
                owner_user_id=user_id,
                status=PlaybookRunStatus.RUNNING,
                lock_token=tok3,
                execution_token="tok_r3",
                snapshot_json="{}",
            )
            db.add(run3)
            await db.commit()
            run3_id = run3.id
        ok_cancel, _, _ = await pb_exec.cancel_run(run3_id, user_id, factory)
        assert ok_cancel and wakeup_calls >= 1

        # 路径 4：stop_manual_batch 释放锁并唤醒
        wakeup_calls = 0
        async with factory() as db:
            ok, tok4, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=404, ttl_seconds=120
            )
            assert ok and tok4
            run4 = PlaybookRun(
                playbook_id=pb_id,
                owner_user_id=user_id,
                status=PlaybookRunStatus.RUNNING,
                lock_token=tok4,
                execution_token="tok_r4",
                snapshot_json="{}",
            )
            db.add(run4)
            await db.flush()
            batch = PlaybookManualBatch(
                playbook_id=pb_id,
                owner_user_id=user_id,
                status=PlaybookManualBatchStatus.RUNNING,
                total_rounds=2,
                completed_rounds=0,
                current_run_id=run4.id,
            )
            db.add(batch)
            await db.commit()
            batch_id = batch.id
        ok_stop, _, _ = await pb_exec.cancel_manual_batch(batch_id, user_id, factory)
        assert ok_stop and wakeup_calls >= 1

        # 路径 5：recover_stale_runs_and_locks 释放锁并唤醒
        wakeup_calls = 0
        async with factory() as db:
            ok, tok5, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=505, ttl_seconds=120
            )
            assert ok and tok5
            stale_run = PlaybookRun(
                playbook_id=pb_id,
                owner_user_id=user_id,
                status=PlaybookRunStatus.RUNNING,
                lock_token=tok5,
                execution_token="tok_r5",
                snapshot_json="{}",
                heartbeat_at=datetime.now(timezone.utc) - timedelta(hours=1),
            )
            db.add(stale_run)
            await db.commit()
        rec = await PlaybookExecutor.recover_stale_runs_and_locks(factory, startup_recovery=True)
        assert rec["released_locks"] >= 1 and wakeup_calls >= 1

        # 路径 6：DELETE /api/accounts/{id}/lock 强制释放锁并唤醒
        wakeup_calls = 0
        async with factory() as db:
            ok, tok6, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=606, ttl_seconds=120
            )
            assert ok and tok6

        async def _override_get_db():
            async with factory() as s:
                yield s

        app.dependency_overrides[get_db] = _override_get_db
        try:
            token = create_access_token({"sub": "admin1", "uid": user_id})
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                resp = await client.delete(
                    f"/api/accounts/{acc_id}/lock",
                    headers={"Authorization": f"Bearer {token}"},
                )
            assert resp.status_code == 200 and resp.json()["success"] is True
            assert wakeup_calls >= 1
        finally:
            app.dependency_overrides.clear()

        # 路径 7：锁自然过期 + 等待期间手动取消 / 任务暂停 / 受管改版拦截 + 真实 TaskExecutor FIFO 完整执行
        async with factory() as db:
            expired_lock = AccountExclusiveLock(
                account_id=acc_id,
                owner_user_id=user_id,
                lock_mode="playbook",
                holder_type="playbook_run",
                holder_id=707,
                lock_token="expired_tok",
                acquired_at=datetime.now(timezone.utc) - timedelta(minutes=5),
                expires_at=datetime.now(timezone.utc) + timedelta(seconds=60),
            )
            t_cancel = Task(
                owner_user_id=user_id,
                name="等待期手动取消任务",
                account_id=acc_id,
                group_id=grp_id,
                message_content="m_manual_cancel",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t_pause = Task(
                owner_user_id=user_id,
                name="等待期暂停任务",
                account_id=acc_id,
                group_id=grp_id,
                message_content="m_paused",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add_all([expired_lock, t_cancel, t_pause])
            await db.commit()
            expired_lock_id = expired_lock.id
            t_cancel_id, t_pause_id = t_cancel.id, t_pause.id

        async with factory() as db:
            e_m = await TaskQueueService.enqueue_for_task(db, t_managed_id)
            e_c = await TaskQueueService.enqueue_for_task(db, t_cancel_id)
            e_p = await TaskQueueService.enqueue_for_task(db, t_pause_id)
            e1 = await TaskQueueService.enqueue_for_task(db, t1_id)
            e2 = await TaskQueueService.enqueue_for_task(db, t2_id)
            # 1) 受管任务等待期间版本递增失效
            tm_row = await db.get(Task, t_managed_id)
            tm_row.managed_version = 2
            await db.commit()
            qm_id = e_m["items"][0].id
            qc_id = e_c["items"][0].id
            qp_id = e_p["items"][0].id
            q1_id = e1["items"][0].id
            q2_id = e2["items"][0].id

        # 2) 等待期间管理员手动取消 qc_id；3) 暂停任务 t_pause（同步取消待发项 qp_id）
        async with factory() as db:
            ok_c, _, _ = await TaskQueueService.cancel_item(db, qc_id, user_id)
            assert ok_c is True
            tp_row = await db.get(Task, t_pause_id)
            tp_row.is_active = False
            tp_row.status = TaskStatus.PAUSED
            await TaskQueueService.cancel_pending_for_task(db, t_pause_id, reason="任务已暂停")
            await db.commit()

        # 锁自然过期
        async with factory() as db:
            lk = await db.get(AccountExclusiveLock, expired_lock_id)
            lk.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
            await db.commit()

        # 用真实 TaskExecutor 派发执行（外部发信走 message_engine.send 桩），验证失效/取消/暂停均不误发，T1 -> T2 按 FIFO 完成且遵守 queue_delay
        from app.services.message_engine import message_engine as global_message_engine
        from app.workers.rate_limiter import rate_limiter as global_rate_limiter

        @asynccontextmanager
        async def _fake_batch(_account):
            yield object()

        sent_payloads: list[str] = []

        async def _fake_send(_account, _group, content, **_kwargs):
            sent_payloads.append(content)
            return SendResult(success=True, message_id=100 + len(sent_payloads), execution_time_ms=1.0)

        monkeypatch.setattr(global_message_engine, "batch_session", _fake_batch)
        monkeypatch.setattr(global_message_engine, "send", _fake_send)
        monkeypatch.setattr(
            global_rate_limiter, "check_all", AsyncMock(return_value={"allowed": True})
        )

        # 使用 0.25s 非零 queue_delay 验证真实完整 FIFO 执行与间隔
        async with factory() as db:
            await SystemSettingService.update_telegram_task_queue_settings(
                db, TelegramTaskQueueSettingsUpdate(queue_delay_min=0.25, queue_delay_max=0.25)
            )
            await db.commit()

        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))
        monkeypatch.setattr(executor, "renew_account_lock", AsyncMock(return_value=True))

        # 第 1 轮派发：claim(qm_id) 识别受管改版失效直接收口 CANCELLED 并推进 q1_id
        await executor._dispatch_available_items(factory)
        if executor._running_tasks:
            await asyncio.gather(*list(executor._running_tasks))

        async with factory() as db:
            assert (await db.get(TaskQueueItem, qm_id)).status == TaskQueueStatus.CANCELLED
            assert (await db.get(TaskQueueItem, qc_id)).status == TaskQueueStatus.CANCELLED
            assert (await db.get(TaskQueueItem, qp_id)).status == TaskQueueStatus.CANCELLED

        # 等待 0.28s 超过 queue_delay，派发 T1 完整执行
        await asyncio.sleep(0.28)
        await executor._dispatch_available_items(factory)
        assert len(executor._running_tasks) == 1
        await asyncio.gather(*list(executor._running_tasks))

        # 验证 T1 完成后 T2 被延迟 >= 0.25s 且此时不可立即派发
        async with factory() as db:
            q1_done = await db.get(TaskQueueItem, q1_id)
            q2_next = await db.get(TaskQueueItem, q2_id)
            assert q1_done.status == TaskQueueStatus.COMPLETED
            assert q2_next.status == TaskQueueStatus.DELAYED
            delta = (
                q2_next.available_at.replace(tzinfo=timezone.utc)
                - q1_done.completed_at.replace(tzinfo=timezone.utc)
            ).total_seconds()
            assert delta >= 0.20

        # 等待超过 queue_delay 后派发 T2 完整执行
        await asyncio.sleep(0.28)
        await executor._dispatch_available_items(factory)
        assert len(executor._running_tasks) == 1
        await asyncio.gather(*list(executor._running_tasks))

        async with factory() as db:
            assert (await db.get(TaskQueueItem, q2_id)).status == TaskQueueStatus.COMPLETED
        assert sent_payloads == ["m1", "m2"]
    finally:
        await engine.dispose()


# ==============================================================================
# AC03: 单任务 RUNNING 时触发剧本抢锁排空 & 默认 30s 超时不覆写已持久化旧值
# ==============================================================================


@pytest.mark.asyncio
async def test_ac03_playbook_preempts_drains_running_and_default_30s_no_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    assert Settings().PLAYBOOK_DRAIN_TIMEOUT_SECONDS == 30.0
    engine, factory = await _make_session_factory(tmp_path, "ac03.db")
    try:
        async with factory() as db:
            # 空表读取默认 30.0s
            pb_cfg = await SystemSettingService.get_playbook_engine_settings(db)
            assert pb_cfg.playbook_drain_timeout_seconds == 30.0
            # 已持久化旧值 15.0 不被 ensure_playbook_engine_defaults 覆写
            db.add(
                SystemSetting(
                    key=SystemSettingService.PLAYBOOK_DRAIN_TIMEOUT_SECONDS,
                    value="15.0",
                    description="legacy",
                )
            )
            await db.commit()
        async with factory() as db:
            await SystemSettingService.ensure_playbook_engine_defaults(db)
            await db.commit()
            pb_cfg_legacy = await SystemSettingService.get_playbook_engine_settings(db)
            assert pb_cfg_legacy.playbook_drain_timeout_seconds == 15.0

        # 单任务 T1 RUNNING + T2 PENDING 时，接入真实 PlaybookExecutor._execute_run 抢锁插队并自然排空
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db)
            pb = Playbook(
                owner_user_id=user.id,
                code="pb_ac03",
                name="排空抢占剧本",
                group_id=grp.id,
                exclusive_lock=True,
                steps_json=json.dumps([]),
                roles_json=json.dumps({}),
                is_active=True,
            )
            t1 = Task(
                owner_user_id=user.id,
                name="在途T1",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m1",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t2 = Task(
                owner_user_id=user.id,
                name="待发T2",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m2",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add_all([pb, t1, t2])
            await db.flush()
            e1 = await TaskQueueService.enqueue_for_task(db, t1.id)
            e2 = await TaskQueueService.enqueue_for_task(db, t2.id)
            snapshot = {
                "name": "排空抢占剧本",
                "group_id": grp.id,
                "exclusive_lock": True,
                "max_lock_ttl_seconds": 120,
                "cancel_queued_conflict_tasks": False,
                "steps": [{"id": "s1", "type": "wait", "seconds": 0}],
                "roles": {
                    "leader": {
                        "count": 1,
                        "selector": {"mode": "explicit", "account_ids": [acc.id]},
                    }
                },
                "vars": {},
            }
            run = PlaybookRun(
                playbook_id=pb.id,
                owner_user_id=user.id,
                status=PlaybookRunStatus.PENDING,
                execution_token="tok_ac03",
                resolved_roles_json=json.dumps({"leader": [acc.id]}),
                snapshot_json=json.dumps(snapshot),
            )
            db.add(run)
            await db.commit()
            user_id, acc_id, run_id = user.id, acc.id, run.id
            q1_id, q2_id = e1["items"][0].id, e2["items"][0].id

        async with factory() as db:
            claimed1 = await TaskQueueService.claim(db, q1_id)
            assert claimed1 is not None

        events: list[str] = []
        pb_locked = asyncio.Event()
        pb_exec = PlaybookExecutor()

        orig_wait_drained = AccountLockService.wait_accounts_drained

        async def _spy_wait_drained(*args, **kwargs):
            pb_locked.set()
            return await orig_wait_drained(*args, **kwargs)

        async def _spy_run_step_list(**_kwargs):
            async with factory() as db:
                assert (await db.get(TaskQueueItem, q1_id)).status == TaskQueueStatus.COMPLETED
                # 剧本执行步骤期间 T2 仍被互斥锁阻塞不可认领
                assert await TaskQueueService.claim(db, q2_id) is None
            events.append("playbook_step_executed")
            return {"status": "completed", "error": None}

        monkeypatch.setattr(
            AccountLockService, "wait_accounts_drained", staticmethod(_spy_wait_drained)
        )
        monkeypatch.setattr(pb_exec, "_run_step_list", _spy_run_step_list)
        monkeypatch.setattr(pb_exec, "_prewarm_account_identities", AsyncMock(return_value=None))

        async def _finish_t1_after_pb_acquires_lock():
            await asyncio.wait_for(pb_locked.wait(), timeout=3.0)
            # 确认剧本已在 T1 RUNNING 期间抢锁并阻塞 T2
            async with factory() as db:
                assert await AccountLockService.is_account_locked(db, acc_id)
                assert await TaskQueueService.claim(db, q2_id) is None
            await asyncio.sleep(0.12)
            events.append("t1_done")
            async with factory() as db:
                await TaskQueueService.complete(db, q1_id, claimed1.execution_token)

        async def _run_real_playbook():
            await pb_exec._execute_run(run_id, "tok_ac03", factory, asyncio.Event())
            events.append("playbook_done")

        await asyncio.gather(_finish_t1_after_pb_acquires_lock(), _run_real_playbook())

        # 剧本结束后通过真实 TaskExecutor 派发执行 T2 至 COMPLETED
        from app.services.message_engine import message_engine as global_message_engine
        from app.workers.rate_limiter import rate_limiter as global_rate_limiter

        @asynccontextmanager
        async def _fake_batch(_account):
            yield object()

        async def _fake_send(_account, _group, content, **_kwargs):
            events.append(f"t2_sent:{content}")
            return SendResult(success=True, message_id=201, execution_time_ms=1.0)

        monkeypatch.setattr(global_message_engine, "batch_session", _fake_batch)
        monkeypatch.setattr(global_message_engine, "send", _fake_send)
        monkeypatch.setattr(
            global_rate_limiter, "check_all", AsyncMock(return_value={"allowed": True})
        )
        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))
        monkeypatch.setattr(executor, "renew_account_lock", AsyncMock(return_value=True))
        await executor._dispatch_available_items(factory)
        assert len(executor._running_tasks) == 1
        await asyncio.gather(*list(executor._running_tasks))

        assert events == ["t1_done", "playbook_step_executed", "playbook_done", "t2_sent:m2"]
        async with factory() as db:
            assert (await db.get(PlaybookRun, run_id)).status == PlaybookRunStatus.COMPLETED
            assert (await db.get(TaskQueueItem, q2_id)).status == TaskQueueStatus.COMPLETED
    finally:
        await engine.dispose()


# ==============================================================================
# AC04 / CR-01: 持锁 ignore_busy 无队头阻塞 + RUNNING 解锁不越序 + 双候选错峰下界
# ==============================================================================


@pytest.mark.asyncio
async def test_ac04_cr01_ignore_busy_no_hol_no_out_of_order_and_dual_delay(
    monkeypatch: pytest.MonkeyPatch,
):
    engine, factory = await _make_session_factory()
    try:
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db)
            await SystemSettingService.update_telegram_task_queue_settings(
                db, TelegramTaskQueueSettingsUpdate(queue_delay_min=2.0, queue_delay_max=2.0)
            )
            t_blk = Task(
                owner_user_id=user.id,
                name="等待项T1",
                account_id=acc.id,
                group_id=grp.id,
                message_content="blk1",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t_ign1 = Task(
                owner_user_id=user.id,
                name="忽略锁T2",
                account_id=acc.id,
                group_id=grp.id,
                message_content="ign2",
                conflict_policy=ConflictPolicy.IGNORE_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t_ign2 = Task(
                owner_user_id=user.id,
                name="忽略锁T3",
                account_id=acc.id,
                group_id=grp.id,
                message_content="ign3",
                conflict_policy=ConflictPolicy.IGNORE_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add_all([t_blk, t_ign1, t_ign2])
            await db.commit()
            user_id, acc_id = user.id, acc.id
            t_blk_id, t_ign1_id, t_ign2_id = t_blk.id, t_ign1.id, t_ign2.id

        # 1. 加锁后按序入队 Q1(block_when_busy), Q2(ignore_busy), Q3(ignore_busy)
        async with factory() as db:
            ok, tok1, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=401, ttl_seconds=60
            )
            assert ok and tok1

        async with factory() as db:
            q1 = (await TaskQueueService.enqueue_for_task(db, t_blk_id))["items"][0]
            q2 = (await TaskQueueService.enqueue_for_task(db, t_ign1_id))["items"][0]
            q3 = (await TaskQueueService.enqueue_for_task(db, t_ign2_id))["items"][0]
            await db.commit()
            q1_id, q2_id, q3_id = q1.id, q2.id, q3.id
            assert q1_id < q2_id < q3_id

        # 持锁期间：Q2 跳过队首 Q1 成为唯一候选，Q3 被 Q2 阻塞
        async with factory() as db:
            cands = await TaskQueueService.find_candidates(db, limit=10)
            assert [c.id for c in cands] == [q2_id]

        # 2. 认领 Q2 进入 RUNNING，随后在 Q2 仍 RUNNING 期间解锁
        async with factory() as db:
            q2_claimed = await TaskQueueService.claim(db, q2_id)
            assert q2_claimed is not None
        async with factory() as db:
            await AccountLockService.release_locks_by_token(db, tok1)

        # Q2 仍在 RUNNING 时：find_candidates 不得返回 Q1/Q3；直接 claim(Q1) 返回 None；真实派发也不得启动 Q1
        async with factory() as db:
            assert await TaskQueueService.find_candidates(db, limit=10) == []
        async with factory() as db:
            assert await TaskQueueService.claim(db, q1_id) is None

        dispatched_ids: list[int] = []
        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))

        async def _fake_run_queue_item(item_id, *_args, **_kwargs):
            dispatched_ids.append(item_id)

        monkeypatch.setattr(executor, "_run_queue_item", _fake_run_queue_item)
        await executor._dispatch_available_items(factory)
        assert dispatched_ids == []

        # 3. 在仍持锁状态下完成 Q2 -> 验证 _schedule_next 同时对 Q3(ignore_busy) 与 Q1(block_when_busy) 施加 >= 2.0s 下界
        async with factory() as db:
            ok2, tok2, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=402, ttl_seconds=60
            )
            assert ok2 and tok2

        async with factory() as db:
            await TaskQueueService.complete(db, q2_id, q2_claimed.execution_token)

        async with factory() as db:
            q2_done = await db.get(TaskQueueItem, q2_id)
            q1_after = await db.get(TaskQueueItem, q1_id)
            q3_after = await db.get(TaskQueueItem, q3_id)
            done_at = q2_done.completed_at.replace(tzinfo=timezone.utc)
            q1_delay = (q1_after.available_at.replace(tzinfo=timezone.utc) - done_at).total_seconds()
            q3_delay = (q3_after.available_at.replace(tzinfo=timezone.utc) - done_at).total_seconds()
            assert q3_after.status == TaskQueueStatus.DELAYED and q3_delay >= 1.9
            assert q1_after.status == TaskQueueStatus.DELAYED and q1_delay >= 1.9
            # 此时 Q3 尚未到 available_at，不可绕开队列间隔立即认领
            assert await TaskQueueService.find_candidates(db, limit=10) == []

        # 解锁后若立即到达可用时间，Q1 排在 Q3 之前（FIFO 恢复）
        async with factory() as db:
            await AccountLockService.release_locks_by_token(db, tok2)
            past = datetime.now(timezone.utc) - timedelta(seconds=1)
            (await db.get(TaskQueueItem, q1_id)).available_at = past
            (await db.get(TaskQueueItem, q3_id)).available_at = past
            await db.commit()
        async with factory() as db:
            cands_after_unlock = await TaskQueueService.find_candidates(db, limit=10)
            assert [c.id for c in cands_after_unlock] == [q1_id]
    finally:
        await engine.dispose()


# ==============================================================================
# AC05: 等待期间超 end_time / 跨出 daily_window 在 claim 收口 CANCELLED 不熔断
# ==============================================================================


@pytest.mark.asyncio
async def test_ac05_waiting_expired_end_time_and_daily_window_cancelled_no_breaker():
    engine, factory = await _make_session_factory()
    try:
        now = datetime.now(timezone.utc)
        w_in_start, w_in_end = _make_inside_daily_window(now)
        w_out_start, w_out_end = _make_outside_daily_window(now)

        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db)
            t1 = Task(
                owner_user_id=user.id,
                name="将过期T1",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m1",
                end_time=now + timedelta(seconds=30),
                max_retries=1,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t2 = Task(
                owner_user_id=user.id,
                name="将跨窗T2",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m2",
                daily_window_start=w_in_start,
                daily_window_end=w_in_end,
                max_retries=1,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t3 = Task(
                owner_user_id=user.id,
                name="正常T3",
                account_id=acc.id,
                group_id=grp.id,
                message_content="m3",
                max_retries=1,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add_all([t1, t2, t3])
            await db.commit()
            user_id, acc_id, t1_id, t2_id, t3_id = user.id, acc.id, t1.id, t2.id, t3.id

        async with factory() as db:
            ok, tok, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=501, ttl_seconds=60
            )
            assert ok and tok

        async with factory() as db:
            q1 = (await TaskQueueService.enqueue_for_task(db, t1_id, now=now, respect_daily_window=True))["items"][0]
            q2 = (await TaskQueueService.enqueue_for_task(db, t2_id, now=now, respect_daily_window=True))["items"][0]
            q3 = (await TaskQueueService.enqueue_for_task(db, t3_id, now=now, respect_daily_window=True))["items"][0]
            # 模拟等待期间 T1 已过 end_time、T2 快照窗口已跨出
            q1.end_time = now - timedelta(seconds=5)
            q2.daily_window_start = w_out_start
            q2.daily_window_end = w_out_end
            await db.commit()
            q1_id, q2_id, q3_id = q1.id, q2.id, q3.id

        async with factory() as db:
            await AccountLockService.release_locks_by_token(db, tok)

        # 依次认领：T1/T2 标 CANCELLED 不进 RUNNING 不熔断，T3 顺利推进认领
        async with factory() as db:
            assert await TaskQueueService.claim(db, q1_id) is None
        async with factory() as db:
            assert await TaskQueueService.claim(db, q2_id) is None
        async with factory() as db:
            q3_claimed = await TaskQueueService.claim(db, q3_id)
            assert q3_claimed is not None

        async with factory() as db:
            q1_row = await db.get(TaskQueueItem, q1_id)
            q2_row = await db.get(TaskQueueItem, q2_id)
            t1_row = await db.get(Task, t1_id)
            t2_row = await db.get(Task, t2_id)
            assert q1_row.status == TaskQueueStatus.CANCELLED and "结束时间" in (q1_row.last_error or "")
            assert q2_row.status == TaskQueueStatus.CANCELLED and "活跃窗口" in (q2_row.last_error or "")
            assert t1_row.retry_count == 0 and t1_row.status == TaskStatus.ACTIVE
            assert t2_row.retry_count == 0 and t2_row.status == TaskStatus.ACTIVE
    finally:
        await engine.dispose()


# ==============================================================================
# AC06: run-now 豁免 daily_window & _run 延迟期间过期无失败收口 CANCELLED 不熔断
# ==============================================================================


@pytest.mark.asyncio
async def test_ac06_run_now_exempt_window_and_delay_expiry_cancelled_no_breaker(
    monkeypatch: pytest.MonkeyPatch,
):
    engine, factory = await _make_session_factory()
    try:
        now = datetime.now(timezone.utc)
        w_out_start, w_out_end = _make_outside_daily_window(now)
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db)
            t_win = Task(
                owner_user_id=user.id,
                name="窗口外手动执行",
                account_id=acc.id,
                group_id=grp.id,
                message_content="manual_ok",
                daily_window_start=w_out_start,
                daily_window_end=w_out_end,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            t_delay_exp = Task(
                owner_user_id=user.id,
                name="延迟过期不熔断",
                account_id=acc.id,
                group_id=grp.id,
                message_content="exp_during_delay",
                random_delay_min=0.15,
                random_delay_max=0.15,
                end_time=now + timedelta(seconds=60),
                max_retries=1,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            db.add_all([t_win, t_delay_exp])
            await db.commit()
            user_id, acc_id = user.id, acc.id
            t_win_id, t_delay_exp_id = t_win.id, t_delay_exp.id

        # 1. 窗口外对持锁账号调 run-now -> 入队等待且 daily_window 快照为 None
        async with factory() as db:
            ok, tok, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=601, ttl_seconds=60
            )
            assert ok and tok

        async def _override_get_db():
            async with factory() as s:
                yield s

        app.dependency_overrides[get_db] = _override_get_db
        try:
            token = create_access_token({"sub": "admin1", "uid": user_id})
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                resp = await client.post(
                    f"/api/tasks/{t_win_id}/run-now",
                    headers={"Authorization": f"Bearer {token}"},
                )
            assert resp.status_code == 200
            payload = resp.json()["data"]
            assert payload["enqueued_count"] == 1
            assert payload["waiting_count"] == 1
            assert "剧本" in payload["message"]
            run_now_qid = payload["queue_id"]
        finally:
            app.dependency_overrides.clear()

        async with factory() as db:
            qi = await db.get(TaskQueueItem, run_now_qid)
            assert qi.daily_window_start is None and qi.daily_window_end is None
            await AccountLockService.release_locks_by_token(db, tok)

        # 解锁后窗口外通过真实 TaskExecutor._run_queue_item 执行并真正调用 message_engine.send 完成
        from app.services.message_engine import message_engine as global_message_engine
        from app.workers.rate_limiter import rate_limiter as global_rate_limiter

        @asynccontextmanager
        async def _fake_batch(_account):
            yield object()

        sent_normal: list[str] = []

        async def _fake_send(_account, _group, content, **kwargs):
            before_cb = kwargs.get("before_send_check")
            if before_cb is not None:
                err = await before_cb()
                if err:
                    return SendResult(success=False, aborted=True, error=err, execution_time_ms=1.0)
            sent_normal.append(content)
            return SendResult(success=True, message_id=301, execution_time_ms=1.0)

        monkeypatch.setattr(global_message_engine, "batch_session", _fake_batch)
        monkeypatch.setattr(global_message_engine, "send", _fake_send)
        monkeypatch.setattr(
            global_rate_limiter, "check_all", AsyncMock(return_value={"allowed": True})
        )

        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))
        monkeypatch.setattr(executor, "renew_account_lock", AsyncMock(return_value=True))

        async with factory() as db:
            claimed = await TaskQueueService.claim(db, run_now_qid)
            assert claimed is not None

        await executor._run_queue_item(
            run_now_qid,
            factory,
            account_lock_token="redis-tok",
            account_id_hint=acc_id,
            execution_token=claimed.execution_token,
        )
        assert sent_normal == ["manual_ok"]
        async with factory() as db:
            assert (await db.get(TaskQueueItem, run_now_qid)).status == TaskQueueStatus.COMPLETED

        # 2. _run_queue_item 延迟期间跨过 end_time 且无失败 -> CANCELLED、不调用 message_engine.send、retry_count == 0 不熔断
        sent_normal.clear()
        async with factory() as db:
            enq_exp = await TaskQueueService.enqueue_for_task(db, t_delay_exp_id)
            exp_qid = enq_exp["items"][0].id
            q_exp = await db.get(TaskQueueItem, exp_qid)
            q_exp.end_time = datetime.now(timezone.utc) + timedelta(milliseconds=60)
            await db.commit()

        async with factory() as db:
            claimed_exp = await TaskQueueService.claim(db, exp_qid)
            assert claimed_exp is not None

        await executor._run_queue_item(
            exp_qid,
            factory,
            account_lock_token="redis-tok",
            account_id_hint=acc_id,
            execution_token=claimed_exp.execution_token,
        )
        assert sent_normal == []
        async with factory() as db:
            q_after = await db.get(TaskQueueItem, exp_qid)
            t_after = await db.get(Task, t_delay_exp_id)
            assert q_after.status == TaskQueueStatus.CANCELLED
            assert t_after.retry_count == 0 and t_after.status == TaskStatus.ACTIVE
    finally:
        await engine.dispose()


# ==============================================================================
# AC07 / CR-03: 去重合并 + 单账号队列上限（0/3/50）+ 普通任务 RUNNING 重试去重
# ==============================================================================


@pytest.mark.asyncio
async def test_ac07_cr03_dedup_max_pending_and_normal_retry_running_dedup():
    engine, factory = await _make_session_factory()
    try:
        async with factory() as db:
            user, acc1, grp = await _seed_user_acc_group(db, username="u_ac07", acc_name="账号1")
            acc2 = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="账号2",
                phone="+8613800000002", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            acc3 = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="账号3",
                phone="+8613800000003", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            acc4 = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="账号4",
                phone="+8613800000004", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            acc5 = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="账号5",
                phone="+8613800000005", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            db.add_all([acc2, acc3, acc4, acc5])
            await db.flush()

            t_dedup = Task(
                owner_user_id=user.id, name="去重任务", account_id=acc1.id, group_id=grp.id,
                message_content="d", skip_duplicate_enqueue=True,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY, is_active=True, status=TaskStatus.ACTIVE,
            )
            t_cap = Task(
                owner_user_id=user.id, name="上限任务", account_id=acc2.id, group_id=grp.id,
                message_content="c", skip_duplicate_enqueue=False,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY, is_active=True, status=TaskStatus.ACTIVE,
            )
            t_unlimited = Task(
                owner_user_id=user.id, name="无限任务", account_id=acc3.id, group_id=grp.id,
                message_content="u", skip_duplicate_enqueue=False,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY, is_active=True, status=TaskStatus.ACTIVE,
            )
            t_norm_dedup = Task(
                owner_user_id=user.id, name="普通去重重试", account_id=acc4.id, group_id=grp.id,
                message_content="nd", skip_duplicate_enqueue=True,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY, is_active=True, status=TaskStatus.ACTIVE,
            )
            t_norm_nodedup = Task(
                owner_user_id=user.id, name="普通不去重重试", account_id=acc4.id, group_id=grp.id,
                message_content="nnd", skip_duplicate_enqueue=False,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY, is_active=True, status=TaskStatus.ACTIVE,
            )
            db.add_all([t_dedup, t_cap, t_unlimited, t_norm_dedup, t_norm_nodedup])
            await db.commit()
            user_id = user.id
            a1_id, a2_id, a3_id, a4_id, a5_id = acc1.id, acc2.id, acc3.id, acc4.id, acc5.id
            grp_id = grp.id
            td_id, tc_id, tu_id, tnd_id, tnnd_id = (
                t_dedup.id, t_cap.id, t_unlimited.id, t_norm_dedup.id, t_norm_nodedup.id
            )

        # 场景 1：持锁对 skip_duplicate_enqueue=True 连续触发 3 次 -> 只保留 1 条
        async with factory() as db:
            ok, tok1, _ = await AccountLockService.acquire_locks(
                db, user_id, [a1_id], holder_type="playbook_run", holder_id=701, ttl_seconds=60
            )
            assert ok and tok1
        async with factory() as db:
            r_list = [await TaskQueueService.enqueue_for_task(db, td_id) for _ in range(3)]
            await db.commit()
        assert [r["enqueued_count"] for r in r_list] == [1, 0, 0]
        assert [r["waiting_count"] for r in r_list] == [1, 0, 0]

        # 场景 2：独立账号 A2 设上限 3，连续触发 5 次 -> 成功 3 次、第 4/5 次被上限拦截
        async with factory() as db:
            db.add(
                SystemSetting(
                    key=SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT,
                    value="3",
                    description="cap",
                )
            )
            await db.commit()
        async with factory() as db:
            results_cap = [await TaskQueueService.enqueue_for_task(db, tc_id) for _ in range(5)]
            await db.commit()
        assert [r["enqueued_count"] for r in results_cap] == [1, 1, 1, 0, 0]
        assert "上限" in results_cap[3]["skipped_reasons"][0]

        # 场景 3：独立账号 A3 设上限 0（不限制），连续触发 5 次 -> 全部 5 次成功
        async with factory() as db:
            row = await db.get(SystemSetting, SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT)
            row.value = "0"
            await db.commit()
        async with factory() as db:
            results_unlim = [await TaskQueueService.enqueue_for_task(db, tu_id) for _ in range(5)]
            await db.commit()
        assert [r["enqueued_count"] for r in results_unlim] == [1, 1, 1, 1, 1]

        # 场景 4（CR-03）：同账号 A4 存在 RUNNING + 历史 FAILED，且 A4 持锁
        now = datetime.now(timezone.utc)
        async with factory() as db:
            row = await db.get(SystemSetting, SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT)
            row.value = "50"
            # 普通去重任务：A4 RUNNING + A4 FAILED + A5 FAILED
            q_nd_run = TaskQueueItem(
                task_id=tnd_id, owner_user_id=user_id, account_id=a4_id, group_id=grp_id,
                status=TaskQueueStatus.RUNNING, available_at=now, message_content="nd",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            )
            q_nd_fail_a4 = TaskQueueItem(
                task_id=tnd_id, owner_user_id=user_id, account_id=a4_id, group_id=grp_id,
                status=TaskQueueStatus.FAILED, available_at=now, message_content="nd",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            )
            q_nd_fail_a5 = TaskQueueItem(
                task_id=tnd_id, owner_user_id=user_id, account_id=a5_id, group_id=grp_id,
                status=TaskQueueStatus.FAILED, available_at=now, message_content="nd",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            )
            # 普通不去重任务：A4 RUNNING + A4 FAILED
            q_nnd_run = TaskQueueItem(
                task_id=tnnd_id, owner_user_id=user_id, account_id=a4_id, group_id=grp_id,
                status=TaskQueueStatus.RUNNING, available_at=now, message_content="nnd",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            )
            q_nnd_fail_a4 = TaskQueueItem(
                task_id=tnnd_id, owner_user_id=user_id, account_id=a4_id, group_id=grp_id,
                status=TaskQueueStatus.FAILED, available_at=now, message_content="nnd",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            )
            db.add_all([q_nd_run, q_nd_fail_a4, q_nd_fail_a5, q_nnd_run, q_nnd_fail_a4])
            await db.commit()
            f_a4_id, f_a5_id, f_nnd_id = q_nd_fail_a4.id, q_nd_fail_a5.id, q_nnd_fail_a4.id

        async with factory() as db:
            ok, tok4, _ = await AccountLockService.acquire_locks(
                db, user_id, [a4_id], holder_type="playbook_run", holder_id=704, ttl_seconds=60
            )
            assert ok and tok4

        # 开启去重 -> 因 A4 已有 RUNNING 被拒绝，且绝不返回等待剧本提示
        async with factory() as db:
            ok_r, msg_r, _ = await TaskQueueService.retry_item(db, f_a4_id, user_id)
            assert ok_r is False and "去重" in msg_r and "剧本" not in msg_r

        # 关闭去重 -> 允许入队等待并返回剧本等待提示
        async with factory() as db:
            ok_r2, msg_r2, new_nnd = await TaskQueueService.retry_item(db, f_nnd_id, user_id)
            assert ok_r2 is True and "剧本" in msg_r2 and new_nnd is not None

        # 不同账号 A5 -> 不受 A4 的 RUNNING 阻塞
        async with factory() as db:
            ok_r3, msg_r3, new_a5 = await TaskQueueService.retry_item(db, f_a5_id, user_id)
            assert ok_r3 is True and "剧本" not in msg_r3 and new_a5 is not None
    finally:
        await engine.dispose()


# ==============================================================================
# AC08 / CR-02: 同步屏障验证仅取消锁前 Q1 不误伤锁后 Q2 + 关闭开关/绑定失败守卫 + 多账号解锁
# ==============================================================================


@pytest.mark.asyncio
async def test_ac08_cr02_sync_barrier_cancel_preexisting_only_and_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, factory = await _make_session_factory(tmp_path, "ac08.db")
    try:
        async with factory() as db:
            user, acc1, grp = await _seed_user_acc_group(db, username="u_ac08", acc_name="主号")
            acc2 = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="副号",
                phone="+8613800008888", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            db.add(acc2)
            await db.flush()
            pb = Playbook(
                owner_user_id=user.id, code="pb_ac08", name="清理测试剧本", group_id=grp.id,
                exclusive_lock=True, cancel_queued_conflict_tasks=True,
                steps_json=json.dumps([]),
                roles_json=json.dumps([{"name": "r1", "account_id": acc1.id}]),
                is_active=True,
            )
            t1 = Task(
                owner_user_id=user.id, name="锁前Q1任务", account_id=acc1.id, group_id=grp.id,
                message_content="q1", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                skip_duplicate_enqueue=False, is_active=True, status=TaskStatus.ACTIVE,
            )
            t2 = Task(
                owner_user_id=user.id, name="锁后Q2任务", account_id=acc1.id, group_id=grp.id,
                message_content="q2", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                skip_duplicate_enqueue=False, is_active=True, status=TaskStatus.ACTIVE,
            )
            t_acc2 = Task(
                owner_user_id=user.id, name="副号等待任务", account_id=acc2.id, group_id=grp.id,
                message_content="acc2_msg", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True, status=TaskStatus.ACTIVE,
            )
            db.add_all([pb, t1, t2, t_acc2])
            await db.commit()
            user_id, a1_id, a2_id, grp_id, pb_id = user.id, acc1.id, acc2.id, grp.id, pb.id
            t1_id, t2_id, t_acc2_id = t1.id, t2.id, t_acc2.id

        # 先入队锁前 Q1
        async with factory() as db:
            q1_id = (await TaskQueueService.enqueue_for_task(db, t1_id))["items"][0].id
            await db.commit()

        # 空 item_ids 列表绝不清理任何记录
        async with factory() as db:
            assert (
                await TaskQueueService.cancel_pending_conflict_for_accounts(
                    db, [a1_id], item_ids=[]
                )
                == 0
            )
        async with factory() as db:
            assert (await db.get(TaskQueueItem, q1_id)).status == TaskQueueStatus.PENDING

        # 同步屏障：在 acquire_locks 提交后、cancel_pending_conflict_for_accounts 执行前插入 Q2
        pb_exec = PlaybookExecutor()
        reached_cancel = asyncio.Event()
        q2_enqueued = asyncio.Event()
        q2_holder: list[int] = []

        orig_cancel = TaskQueueService.cancel_pending_conflict_for_accounts

        async def _barrier_cancel(db, account_ids, reason="...", *, item_ids=None):
            reached_cancel.set()
            await q2_enqueued.wait()
            return await orig_cancel(db, account_ids, reason, item_ids=item_ids)

        monkeypatch.setattr(
            TaskQueueService, "cancel_pending_conflict_for_accounts", staticmethod(_barrier_cancel)
        )

        snapshot = {
            "name": "清理测试剧本",
            "group_id": grp_id,
            "exclusive_lock": True,
            "max_lock_ttl_seconds": 120,
            "cancel_queued_conflict_tasks": True,
            "steps": [],
            "roles": {
                "r1": {
                    "count": 1,
                    "selector": {"mode": "explicit", "account_ids": [a1_id]},
                }
            },
            "vars": {},
        }
        async with factory() as db:
            run = PlaybookRun(
                playbook_id=pb_id, owner_user_id=user_id,
                status=PlaybookRunStatus.PENDING, execution_token="tok_barrier",
                resolved_roles_json=json.dumps({"r1": [a1_id]}),
                snapshot_json=json.dumps(snapshot),
            )
            db.add(run)
            await db.commit()
            run_id = run.id

        async def _inject_q2():
            await reached_cancel.wait()
            async with factory() as db:
                enq2 = await TaskQueueService.enqueue_for_task(db, t2_id)
                q2_holder.append(enq2["items"][0].id)
                await db.commit()
            q2_enqueued.set()

        await asyncio.gather(
            pb_exec._execute_run(run_id, "tok_barrier", factory, asyncio.Event()),
            _inject_q2(),
        )
        monkeypatch.setattr(
            TaskQueueService, "cancel_pending_conflict_for_accounts", staticmethod(orig_cancel)
        )

        q2_id = q2_holder[0]
        async with factory() as db:
            q1_after = await db.get(TaskQueueItem, q1_id)
            q2_after = await db.get(TaskQueueItem, q2_id)
            assert q1_after.status == TaskQueueStatus.CANCELLED
            assert q2_after.status == TaskQueueStatus.PENDING
        # 剧本解锁后 Q2 可正常认领执行
        async with factory() as db:
            q2_claimed = await TaskQueueService.claim(db, q2_id)
            assert q2_claimed is not None
            await TaskQueueService.complete(db, q2_id, q2_claimed.execution_token)

        # 绑定失败 / 并发取消守卫（真实命中 playbook_executor.py:2605）：
        # 先让 PENDING run 成功 acquire_locks 并捕获 preexisting_conflict_ids=[q_guard_id]，
        # 在条件写入 lock_token 前将 run 置为 CANCELLED，使 L2605 条件绑定返回 False，
        # 验证 cancel_pending_conflict_for_accounts 绝不被调用、q_guard 保持 PENDING、finally 释放互斥锁。
        async with factory() as db:
            q_guard_id = (await TaskQueueService.enqueue_for_task(db, t1_id))["items"][0].id
            run_bind_fail = PlaybookRun(
                playbook_id=pb_id, owner_user_id=user_id,
                status=PlaybookRunStatus.PENDING,
                execution_token="tok_bind_fail",
                resolved_roles_json=json.dumps({"r1": [a1_id]}),
                snapshot_json=json.dumps(snapshot),
            )
            db.add(run_bind_fail)
            await db.commit()
            run_bind_fail_id = run_bind_fail.id

        orig_acquire = AccountLockService.acquire_locks
        captured_pre_ids_on_bind_fail: list[int] = []
        cancel_called_on_bind_fail = 0

        async def _acquire_then_cancel_run(*args, **kwargs):
            res = await orig_acquire(*args, **kwargs)
            pre_out = kwargs.get("preexisting_conflict_ids_out")
            if pre_out is not None:
                captured_pre_ids_on_bind_fail.extend(pre_out)
            # 模拟 acquire_locks 刚提交后管理员并发中止，使后续条件绑定 lock_token 返回 False
            async with factory() as cdb:
                r = await cdb.get(PlaybookRun, run_bind_fail_id)
                r.status = PlaybookRunStatus.CANCELLED
                await cdb.commit()
            return res

        async def _spy_cancel_should_not_run(*args, **kwargs):
            nonlocal cancel_called_on_bind_fail
            cancel_called_on_bind_fail += 1
            return await orig_cancel(*args, **kwargs)

        monkeypatch.setattr(
            AccountLockService, "acquire_locks", staticmethod(_acquire_then_cancel_run)
        )
        monkeypatch.setattr(
            TaskQueueService,
            "cancel_pending_conflict_for_accounts",
            staticmethod(_spy_cancel_should_not_run),
        )
        await pb_exec._execute_run(run_bind_fail_id, "tok_bind_fail", factory, asyncio.Event())
        monkeypatch.setattr(AccountLockService, "acquire_locks", staticmethod(orig_acquire))
        monkeypatch.setattr(
            TaskQueueService, "cancel_pending_conflict_for_accounts", staticmethod(orig_cancel)
        )

        assert captured_pre_ids_on_bind_fail == [q_guard_id]
        assert cancel_called_on_bind_fail == 0
        async with factory() as db:
            assert (await db.get(TaskQueueItem, q_guard_id)).status == TaskQueueStatus.PENDING
            assert not await AccountLockService.is_account_locked(db, a1_id)

        # 开关关闭（cancel_queued_conflict_tasks=False）+ 多账号解锁后真实执行（含错峰间隔与限流检查）
        async with factory() as db:
            await SystemSettingService.update_telegram_task_queue_settings(
                db, TelegramTaskQueueSettingsUpdate(queue_delay_min=0.2, queue_delay_max=0.2)
            )
            q_a1_second = (await TaskQueueService.enqueue_for_task(db, t2_id))["items"][0].id
            q_a2_id = (await TaskQueueService.enqueue_for_task(db, t_acc2_id))["items"][0].id
            snap_multi = dict(snapshot)
            snap_multi["cancel_queued_conflict_tasks"] = False
            snap_multi["roles"] = {
                "r1": {"count": 1, "selector": {"mode": "explicit", "account_ids": [a1_id]}},
                "r2": {"count": 1, "selector": {"mode": "explicit", "account_ids": [a2_id]}},
            }
            run_multi = PlaybookRun(
                playbook_id=pb_id, owner_user_id=user_id,
                status=PlaybookRunStatus.PENDING, execution_token="tok_multi",
                resolved_roles_json=json.dumps({"r1": [a1_id], "r2": [a2_id]}),
                snapshot_json=json.dumps(snap_multi),
            )
            db.add(run_multi)
            await db.commit()
            run_multi_id = run_multi.id

        await pb_exec._execute_run(run_multi_id, "tok_multi", factory, asyncio.Event())

        from app.services.message_engine import message_engine as global_message_engine
        from app.workers.rate_limiter import rate_limiter as global_rate_limiter

        @asynccontextmanager
        async def _fake_batch(_account):
            yield object()

        sent_by_acc: list[tuple[int, str]] = []
        rate_checked_accounts: list[int] = []

        async def _spy_rate_check(account_id, _group_id):
            rate_checked_accounts.append(account_id)
            return {"allowed": True}

        async def _fake_send(account, _group, content, **_kwargs):
            sent_by_acc.append((account.id, content))
            return SendResult(success=True, message_id=400 + len(sent_by_acc), execution_time_ms=1.0)

        monkeypatch.setattr(global_message_engine, "batch_session", _fake_batch)
        monkeypatch.setattr(global_message_engine, "send", _fake_send)
        monkeypatch.setattr(global_rate_limiter, "check_all", _spy_rate_check)

        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))
        monkeypatch.setattr(executor, "renew_account_lock", AsyncMock(return_value=True))

        # 解锁后双账号队首各自派发并经过限流检查，且账号 1 第二项 q_a1_second 受 queue_delay 延迟保护
        await executor._dispatch_available_items(factory)
        assert len(executor._running_tasks) == 2
        await asyncio.gather(*list(executor._running_tasks))
        assert set(rate_checked_accounts) == {a1_id, a2_id}
        assert {aid for aid, _ in sent_by_acc} == {a1_id, a2_id}
        async with factory() as db:
            q_a1_2 = await db.get(TaskQueueItem, q_a1_second)
            assert q_a1_2.status == TaskQueueStatus.DELAYED
            assert (await db.get(TaskQueueItem, q_guard_id)).status == TaskQueueStatus.COMPLETED
            assert (await db.get(TaskQueueItem, q_a2_id)).status == TaskQueueStatus.COMPLETED
    finally:
        await engine.dispose()


# ==============================================================================
# AC09: 同账号并发交错压测（多认领者 + 并发冲突清理 + 非空执行 + RR 游标与受管版本无污染）
# ==============================================================================


@pytest.mark.asyncio
async def test_ac09_concurrent_stress_no_deadlock_and_invariants(tmp_path: Path):
    engine, factory = await _make_session_factory(tmp_path, "ac09.db")
    try:
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db, username="u_ac09")
            t_rr = Task(
                owner_user_id=user.id,
                name="并发RR任务",
                account_id=acc.id,
                group_id=grp.id,
                message_content="msg1",
                send_strategy=SendStrategy.ROUND_ROBIN,
                skip_duplicate_enqueue=True,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            ts = TaskSet(owner_user_id=user.id, name="并发受管集", group_id=grp.id, is_active=True)
            db.add_all([t_rr, ts])
            await db.flush()
            tsi = TaskSetItem(
                task_set_id=ts.id,
                name="受管项",
                message_content="managed_msg",
                default_trigger_type=TriggerType.INTERVAL,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
            )
            tsa = TaskSetAccount(task_set_id=ts.id, account_id=acc.id, is_active=True)
            db.add_all([tsi, tsa])
            await db.flush()
            t_managed = Task(
                owner_user_id=user.id,
                name="并发受管任务",
                task_set_id=ts.id,
                task_set_item_id=tsi.id,
                managed_version=7,
                account_id=acc.id,
                group_id=grp.id,
                message_content="managed_msg",
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True,
                status=TaskStatus.ACTIVE,
            )
            from app.models.task_message import TaskMessage

            db.add_all(
                [
                    t_managed,
                    TaskMessage(task_id=t_rr.id, content="RR-1", sort_order=0),
                    TaskMessage(task_id=t_rr.id, content="RR-2", sort_order=1),
                    TaskMessage(task_id=t_rr.id, content="RR-3", sort_order=2),
                ]
            )
            q_failed = TaskQueueItem(
                task_id=t_rr.id, owner_user_id=user.id, account_id=acc.id, group_id=grp.id,
                status=TaskQueueStatus.FAILED, available_at=datetime.now(timezone.utc),
                message_content="RR-1", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
            )
            db.add(q_failed)
            await db.commit()
            user_id, acc_id, t_rr_id, t_managed_id, q_failed_id = (
                user.id, acc.id, t_rr.id, t_managed.id, q_failed.id
            )

        # 1. 确定性校验：去重/跳过不误推进 round_robin 游标（RR-1 后 2 次去重不跳号，完成后下一次命中 RR-2）
        async with factory() as db:
            first_enq = await TaskQueueService.enqueue_for_task(db, t_rr_id)
            dup_enq1 = await TaskQueueService.enqueue_for_task(db, t_rr_id)
            dup_enq2 = await TaskQueueService.enqueue_for_task(db, t_rr_id)
            await db.commit()
        assert first_enq["enqueued_count"] == 1 and first_enq["items"][0].message_content == "RR-1"
        assert dup_enq1["enqueued_count"] == 0 and dup_enq2["enqueued_count"] == 0
        async with factory() as db:
            c1 = await TaskQueueService.claim(db, first_enq["items"][0].id)
            assert c1 is not None
            await TaskQueueService.complete(db, c1.id, c1.execution_token)
        async with factory() as db:
            second_enq = await TaskQueueService.enqueue_for_task(db, t_rr_id)
            await db.commit()
        assert second_enq["enqueued_count"] == 1 and second_enq["items"][0].message_content == "RR-2"

        # 2. 并发交错压测：真实 TaskExecutor.enqueue_for_task 入队 + 重试 + 剧本加解锁 + 并发冲突清理 + 双并发认领者
        completed_ids: list[int] = []
        lock_worker_done = asyncio.Event()
        stress_executor = TaskExecutor()
        stress_executor.set_db_factory(factory)

        async def _worker_enqueue():
            for _ in range(6):
                await stress_executor.enqueue_for_task(t_rr_id, factory)
                await stress_executor.enqueue_for_task(t_managed_id, factory)
                await asyncio.sleep(0.005)

        async def _worker_retry():
            for _ in range(6):
                async with factory() as db:
                    await TaskQueueService.retry_item(db, q_failed_id, user_id)
                await asyncio.sleep(0.005)

        async def _worker_lock_and_cancel_conflict():
            try:
                for i in range(3):
                    pre_ids: list[int] = []
                    async with factory() as db:
                        ok, tok, _ = await AccountLockService.acquire_locks(
                            db, user_id, [acc_id], holder_type="playbook_run", holder_id=900 + i,
                            ttl_seconds=30, preexisting_conflict_ids_out=pre_ids,
                        )
                    if ok and tok:
                        async with factory() as db:
                            cands = await TaskQueueService.find_candidates(db, limit=10)
                            assert all(c.conflict_policy != ConflictPolicy.BLOCK_WHEN_BUSY for c in cands)
                        if pre_ids:
                            async with factory() as db:
                                await TaskQueueService.cancel_pending_conflict_for_accounts(
                                    db, [acc_id], item_ids=pre_ids[:1]
                                )
                        await asyncio.sleep(0.003)
                        async with factory() as db:
                            await AccountLockService.release_locks_by_token(db, tok)
                    await asyncio.sleep(0.01)
            finally:
                lock_worker_done.set()

        async def _worker_claim_complete():
            while True:
                async with factory() as db:
                    cands = await TaskQueueService.find_candidates(db, limit=5)
                for c in cands:
                    async with factory() as db:
                        claimed = await TaskQueueService.claim(db, c.id)
                    if claimed:
                        async with factory() as db:
                            running_rows = (
                                await db.execute(
                                    select(TaskQueueItem.id).where(
                                        TaskQueueItem.account_id == acc_id,
                                        TaskQueueItem.status == TaskQueueStatus.RUNNING,
                                    )
                                )
                            ).scalars().all()
                            assert len(running_rows) <= 1
                        async with factory() as db:
                            await TaskQueueService.complete(db, claimed.id, claimed.execution_token)
                        completed_ids.append(claimed.id)
                if lock_worker_done.is_set() and not cands:
                    break
                await asyncio.sleep(0.005)

        await asyncio.gather(
            _worker_enqueue(),
            _worker_retry(),
            _worker_lock_and_cancel_conflict(),
            _worker_claim_complete(),
            _worker_claim_complete(),
        )

        # 非空执行与受管版本完整性断言
        assert len(completed_ids) >= 1
        assert len(completed_ids) == len(set(completed_ids))
        async with factory() as db:
            tm_after = await db.get(Task, t_managed_id)
            assert int(tm_after.managed_version) == 7
    finally:
        await engine.dispose()


# ==============================================================================
# AC10 / CR-04: 新迁移升降级往返 + 旧 8 字段 PUT 保留非默认上限 + 422 校验 + 命令集兼容
# ==============================================================================


@pytest.mark.asyncio
async def test_ac10_migration_roundtrip_legacy_worker_put_and_validation(tmp_path: Path):
    # 1. 新迁移 20261228_queue_daily_window 升降级往返与 bootstrap 幂等
    db_file = tmp_path / "ac10_mig.db"
    async_url = f"sqlite+aiosqlite:///{db_file}"
    sync_url = f"sqlite:///{db_file}"
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = {
        "PATH": str(Path(sys.executable).parent) + ":/usr/bin:/bin",
        "DATABASE_URL": async_url,
    }

    def _run(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )

    heads = _run("heads")
    assert heads.returncode == 0, heads.stderr
    head_ids = [line.split()[0].strip() for line in heads.stdout.splitlines() if line.strip()]
    assert head_ids == ["20261229_pb_sched_run_count"]
    assert len(head_ids[0]) <= 32

    register_models()
    sync_eng = create_engine(sync_url)
    try:
        Base.metadata.create_all(sync_eng)
        with sync_eng.begin() as conn:
            # 模拟旧表尚未含两列
            conn.execute(text("CREATE TABLE _tmp_tqi AS SELECT id, task_id, status, available_at FROM task_queue_items"))
            conn.execute(text("DROP TABLE task_queue_items"))
            conn.execute(
                text(
                    "CREATE TABLE task_queue_items ("
                    "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                    "task_id INTEGER, status VARCHAR(20) NOT NULL DEFAULT 'pending', "
                    "available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)"
                )
            )
            conn.execute(text("DROP TABLE _tmp_tqi"))
    finally:
        sync_eng.dispose()

    assert _run("stamp", "20261226_transcript_capture").returncode == 0
    up1 = _run("upgrade", "head")
    assert up1.returncode == 0, f"{up1.stdout}\n{up1.stderr}"

    def _cols():
        eng = create_engine(sync_url)
        try:
            return {c["name"] for c in inspect(eng).get_columns("task_queue_items")}
        finally:
            eng.dispose()

    assert {"daily_window_start", "daily_window_end"}.issubset(_cols())

    down = _run("downgrade", "20261226_transcript_capture")
    assert down.returncode == 0, f"{down.stdout}\n{down.stderr}"
    assert "daily_window_start" not in _cols() and "daily_window_end" not in _cols()

    up2 = _run("upgrade", "head")
    assert up2.returncode == 0, f"{up2.stdout}\n{up2.stderr}"
    assert {"daily_window_start", "daily_window_end"}.issubset(_cols())

    # bootstrap 重复执行幂等
    sync_eng2 = create_engine(sync_url)
    try:
        with sync_eng2.begin() as conn:
            _ensure_queue_columns(conn)
            _ensure_queue_columns(conn)
    finally:
        sync_eng2.dispose()

    # 2. PUT /api/system-settings/worker 合并回显、旧 8 字段保留非默认上限、0 与 422 边界
    engine, factory = await _make_session_factory(tmp_path, "ac10_api.db")
    try:
        async with factory() as db:
            user_ac10, _, _ = await _seed_user_acc_group(db, username="admin_ac10")
            await db.commit()
            user_ac10_id = user_ac10.id

        async def _override_get_db():
            async with factory() as s:
                yield s

        app.dependency_overrides[get_db] = _override_get_db
        token = create_access_token({"sub": "admin_ac10", "uid": user_ac10_id})
        headers = {"Authorization": f"Bearer {token}"}
        base_8_fields = {
            "queue_lock_ttl_seconds": 180,
            "queue_running_lease_seconds": 180,
            "queue_heartbeat_interval_seconds": 30,
            "queue_poll_interval_seconds": 1.0,
            "queue_max_concurrency": 20,
            "queue_shutdown_timeout_seconds": 30.0,
            "flood_wait_max_sleep_seconds": 60,
            "rate_limit_max_deferrals": 6,
        }
        try:
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                # 先设置为 25
                r1 = await client.put(
                    "/api/system-settings/worker",
                    headers=headers,
                    json={**base_8_fields, "queue_max_pending_per_account": 25},
                )
                assert r1.status_code == 200
                assert r1.json()["data"]["queue_max_pending_per_account"] == 25

                # 旧 8 字段 PUT（省略新字段）-> 200 且合并回显保留 25
                r2 = await client.put(
                    "/api/system-settings/worker",
                    headers=headers,
                    json={**base_8_fields, "queue_max_concurrency": 12},
                )
                assert r2.status_code == 200
                assert r2.json()["data"]["queue_max_concurrency"] == 12
                assert r2.json()["data"]["queue_max_pending_per_account"] == 25

                r_get = await client.get("/api/system-settings/worker", headers=headers)
                assert r_get.status_code == 200
                assert r_get.json()["data"]["queue_max_pending_per_account"] == 25

                # 设为 0（不限制）
                r3 = await client.put(
                    "/api/system-settings/worker",
                    headers=headers,
                    json={**base_8_fields, "queue_max_pending_per_account": 0},
                )
                assert r3.status_code == 200
                assert r3.json()["data"]["queue_max_pending_per_account"] == 0

                # 非法值 -1 / 1001 / true -> 422
                for bad_val in (-1, 1001, True):
                    rb = await client.put(
                        "/api/system-settings/worker",
                        headers=headers,
                        json={**base_8_fields, "queue_max_pending_per_account": bad_val},
                    )
                    assert rb.status_code == 422
        finally:
            app.dependency_overrides.clear()
    finally:
        await engine.dispose()


# ==============================================================================
# AC11: GET /api/tasks/queue 逐项派生等待态（同账号混合状态不误继承）与跨管理员隔离
# ==============================================================================


@pytest.mark.asyncio
async def test_ac11_queue_api_derived_waiting_state_and_owner_isolation():
    engine, factory = await _make_session_factory()
    try:
        now = datetime.now(timezone.utc)
        async with factory() as db:
            user_a, acc_a1, grp_a = await _seed_user_acc_group(db, username="owner_a", acc_name="A1")
            acc_a2 = Account(
                owner_user_id=user_a.id, account_type=AccountType.USER, name="A2空闲",
                phone="+8613800001112", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            user_b, acc_b1, grp_b = await _seed_user_acc_group(db, username="owner_b", acc_name="B1")
            db.add(acc_a2)
            await db.flush()

            pb_a = Playbook(
                owner_user_id=user_a.id, code="pb_ac11", name="宗门秘境协同", group_id=grp_a.id,
                exclusive_lock=True, steps_json="[]", roles_json="[]", is_active=True,
            )
            db.add(pb_a)
            await db.flush()
            run_a = PlaybookRun(
                playbook_id=pb_a.id, owner_user_id=user_a.id,
                status=PlaybookRunStatus.RUNNING, execution_token="tok_a",
                snapshot_json="{}",
            )
            t_a = Task(
                owner_user_id=user_a.id, name="A定时任务", account_id=acc_a1.id, group_id=grp_a.id,
                message_content="hi", is_active=True, status=TaskStatus.ACTIVE,
            )
            t_b = Task(
                owner_user_id=user_b.id, name="B定时任务", account_id=acc_b1.id, group_id=grp_b.id,
                message_content="hi", is_active=True, status=TaskStatus.ACTIVE,
            )
            db.add_all([run_a, t_a, t_b])
            await db.flush()

            # A1 锁由 run_a 持有
            db.add(
                AccountExclusiveLock(
                    account_id=acc_a1.id, owner_user_id=user_a.id,
                    lock_mode="playbook", holder_type="playbook_run", holder_id=run_a.id,
                    lock_token="lk_a", acquired_at=now, expires_at=now + timedelta(minutes=10),
                )
            )

            q_wait = TaskQueueItem(
                task_id=t_a.id, owner_user_id=user_a.id, account_id=acc_a1.id, group_id=grp_a.id,
                status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now, message_content="w",
            )
            q_ign = TaskQueueItem(
                task_id=t_a.id, owner_user_id=user_a.id, account_id=acc_a1.id, group_id=grp_a.id,
                status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.IGNORE_BUSY,
                available_at=now, message_content="i",
            )
            q_done = TaskQueueItem(
                task_id=t_a.id, owner_user_id=user_a.id, account_id=acc_a1.id, group_id=grp_a.id,
                status=TaskQueueStatus.COMPLETED, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now, message_content="d",
            )
            q_idle = TaskQueueItem(
                task_id=t_a.id, owner_user_id=user_a.id, account_id=acc_a2.id, group_id=grp_a.id,
                status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now, message_content="idle",
            )
            q_b = TaskQueueItem(
                task_id=t_b.id, owner_user_id=user_b.id, account_id=acc_b1.id, group_id=grp_b.id,
                status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now, message_content="b",
            )
            db.add_all([q_wait, q_ign, q_done, q_idle, q_b])
            await db.commit()
            run_a_id = run_a.id
            user_a_id, user_b_id = user_a.id, user_b.id
            ids = {
                "wait": q_wait.id,
                "ign": q_ign.id,
                "done": q_done.id,
                "idle": q_idle.id,
                "b": q_b.id,
            }

        async def _override_get_db():
            async with factory() as s:
                yield s

        app.dependency_overrides[get_db] = _override_get_db
        try:
            tok_a = create_access_token({"sub": "owner_a", "uid": user_a_id})
            tok_b = create_access_token({"sub": "owner_b", "uid": user_b_id})
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                ra = await client.get(
                    "/api/tasks/queue", headers={"Authorization": f"Bearer {tok_a}"}
                )
                assert ra.status_code == 200
                items_a = {it["id"]: it for it in ra.json()["data"]["items"]}
                assert set(items_a.keys()) == {ids["wait"], ids["ign"], ids["done"], ids["idle"]}
                assert items_a[ids["wait"]]["waiting_for_playbook"] is True
                assert items_a[ids["wait"]]["lock_holder_id"] == run_a_id
                assert items_a[ids["wait"]]["lock_playbook_name"] == "宗门秘境协同"
                assert "宗门秘境协同" in (items_a[ids["wait"]]["waiting_reason"] or "")

                # 同账号 ignore_busy / 终态项 / 空闲账号项均不得误继承等待态
                assert items_a[ids["ign"]]["waiting_for_playbook"] is False
                assert items_a[ids["ign"]]["lock_playbook_name"] is None
                assert items_a[ids["done"]]["waiting_for_playbook"] is False
                assert items_a[ids["idle"]]["waiting_for_playbook"] is False

                # 管理员 B 严格隔离
                rb = await client.get(
                    "/api/tasks/queue", headers={"Authorization": f"Bearer {tok_b}"}
                )
                assert rb.status_code == 200
                items_b = rb.json()["data"]["items"]
                assert [it["id"] for it in items_b] == [ids["b"]]
                assert items_b[0]["waiting_for_playbook"] is False
                assert items_b[0]["lock_playbook_name"] is None
        finally:
            app.dependency_overrides.clear()
    finally:
        await engine.dispose()


# ==============================================================================
# CR-C01: _schedule_next 同步屏障并发取消不复活终态项，且重选真正队首施加错峰下界
# ==============================================================================


@pytest.mark.asyncio
async def test_cr_c01_schedule_next_concurrent_cancel_no_resurrect_and_delays_true_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, factory = await _make_session_factory(tmp_path, "cr_c01.db")
    try:
        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db, username="u_crc01")
            await SystemSettingService.update_telegram_task_queue_settings(
                db, TelegramTaskQueueSettingsUpdate(queue_delay_min=2.0, queue_delay_max=2.0)
            )
            t_blk = Task(
                owner_user_id=user.id, name="B任务", account_id=acc.id, group_id=grp.id,
                message_content="b", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                skip_duplicate_enqueue=False, is_active=True, status=TaskStatus.ACTIVE,
            )
            t_ign = Task(
                owner_user_id=user.id, name="I任务", account_id=acc.id, group_id=grp.id,
                message_content="i", conflict_policy=ConflictPolicy.IGNORE_BUSY,
                skip_duplicate_enqueue=False, is_active=True, status=TaskStatus.ACTIVE,
            )
            db.add_all([t_blk, t_ign])
            await db.commit()
            user_id, acc_id, t_blk_id, t_ign_id = user.id, acc.id, t_blk.id, t_ign.id

        # 场景 A（无锁）：Q1 RUNNING，Q2 PENDING，Q3 PENDING；屏障在选出 Q2 后并发取消 Q2
        async with factory() as db:
            q1_id = (await TaskQueueService.enqueue_for_task(db, t_blk_id))["items"][0].id
            q2_id = (await TaskQueueService.enqueue_for_task(db, t_blk_id))["items"][0].id
            q3_id = (await TaskQueueService.enqueue_for_task(db, t_blk_id))["items"][0].id
            await db.commit()

        async with factory() as db:
            claimed1 = await TaskQueueService.claim(db, q1_id)
            assert claimed1 is not None

        orig_pick = TaskQueueService._pick_schedule_next_target_ids
        pick_count = 0

        async def _barrier_pick_unlocked(db, account_id, now):
            nonlocal pick_count
            ids = await orig_pick(db, account_id, now)
            pick_count += 1
            if pick_count == 1:
                assert ids == [q2_id]
                # 模拟选出目标 ID 后、FOR UPDATE 锁定前并发取消已提交（SQLite 单写锁下同连接落库模拟 PG READ COMMITTED 并发可见结果）
                ok_c, _, _ = await TaskQueueService.cancel_item(db, q2_id, user_id)
                assert ok_c is True
            return ids

        monkeypatch.setattr(
            TaskQueueService,
            "_pick_schedule_next_target_ids",
            staticmethod(_barrier_pick_unlocked),
        )
        async with factory() as db:
            await TaskQueueService.complete(db, q1_id, claimed1.execution_token)
        monkeypatch.setattr(
            TaskQueueService, "_pick_schedule_next_target_ids", staticmethod(orig_pick)
        )

        assert pick_count >= 2
        async with factory() as db:
            q1_done = await db.get(TaskQueueItem, q1_id)
            q2_after = await db.get(TaskQueueItem, q2_id)
            q3_after = await db.get(TaskQueueItem, q3_id)
            assert q2_after.status == TaskQueueStatus.CANCELLED
            assert q3_after.status == TaskQueueStatus.DELAYED
            delta = (
                q3_after.available_at.replace(tzinfo=timezone.utc)
                - q1_done.completed_at.replace(tzinfo=timezone.utc)
            ).total_seconds()
            assert delta >= 1.9

        # 场景 B（持锁双候选）：Q_blk1 & Q_blk2 (block_when_busy) + Q_ign1 RUNNING & Q_ign2 (ignore_busy)
        # 屏障并发取消 Q_blk1 -> Q_blk1 不复活，且 Q_ign2 与 Q_blk2 均获得 >= 2.0s 错峰下界
        async with factory() as db:
            ok, tok, _ = await AccountLockService.acquire_locks(
                db, user_id, [acc_id], holder_type="playbook_run", holder_id=1001, ttl_seconds=60
            )
            assert ok and tok
            # 清理场景 A 遗留的 Q3，保证干净队列
            ok_c3, _, _ = await TaskQueueService.cancel_item(db, q3_id, user_id)
            assert ok_c3
            await db.commit()

        async with factory() as db:
            q_blk1 = (await TaskQueueService.enqueue_for_task(db, t_blk_id))["items"][0].id
            q_blk2 = (await TaskQueueService.enqueue_for_task(db, t_blk_id))["items"][0].id
            q_ign1 = (await TaskQueueService.enqueue_for_task(db, t_ign_id))["items"][0].id
            q_ign2 = (await TaskQueueService.enqueue_for_task(db, t_ign_id))["items"][0].id
            await db.commit()

        async with factory() as db:
            claimed_ign1 = await TaskQueueService.claim(db, q_ign1)
            assert claimed_ign1 is not None

        pick_count_locked = 0

        async def _barrier_pick_locked(db, account_id, now):
            nonlocal pick_count_locked
            ids = await orig_pick(db, account_id, now)
            pick_count_locked += 1
            if pick_count_locked == 1:
                assert set(ids) == {q_blk1, q_ign2}
                ok_c, _, _ = await TaskQueueService.cancel_item(db, q_blk1, user_id)
                assert ok_c is True
            return ids

        monkeypatch.setattr(
            TaskQueueService,
            "_pick_schedule_next_target_ids",
            staticmethod(_barrier_pick_locked),
        )
        async with factory() as db:
            await TaskQueueService.complete(db, q_ign1, claimed_ign1.execution_token)
        monkeypatch.setattr(
            TaskQueueService, "_pick_schedule_next_target_ids", staticmethod(orig_pick)
        )

        assert pick_count_locked >= 2
        async with factory() as db:
            q_ign1_done = await db.get(TaskQueueItem, q_ign1)
            qb1 = await db.get(TaskQueueItem, q_blk1)
            qb2 = await db.get(TaskQueueItem, q_blk2)
            qi2 = await db.get(TaskQueueItem, q_ign2)
            assert qb1.status == TaskQueueStatus.CANCELLED
            done_ts = q_ign1_done.completed_at.replace(tzinfo=timezone.utc)
            assert qb2.status == TaskQueueStatus.DELAYED
            assert (qb2.available_at.replace(tzinfo=timezone.utc) - done_ts).total_seconds() >= 1.9
            assert qi2.status == TaskQueueStatus.DELAYED
            assert (qi2.available_at.replace(tzinfo=timezone.utc) - done_ts).total_seconds() >= 1.9
    finally:
        await engine.dispose()


# ==============================================================================
# CR-C02: find_candidates 内层 NOT EXISTS 严格按账号关联，三账号有限 limit 零误选零饥饿
# ==============================================================================


@pytest.mark.asyncio
async def test_cr_c02_find_candidates_three_accounts_limited_scan_no_starvation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, factory = await _make_session_factory(tmp_path, "cr_c02.db")
    try:
        now = datetime.now(timezone.utc)
        async with factory() as db:
            user, acc_a, grp = await _seed_user_acc_group(db, username="u_crc02", acc_name="账号A")
            acc_b = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="账号B",
                phone="+8613800002222", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            acc_c = Account(
                owner_user_id=user.id, account_type=AccountType.USER, name="账号C",
                phone="+8613800003333", session_data="s", status=AccountStatus.ACTIVE, is_active=True,
            )
            db.add_all([acc_b, acc_c])
            await db.flush()

            t_a = Task(
                owner_user_id=user.id, name="TA", account_id=acc_a.id, group_id=grp.id,
                message_content="a", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True, status=TaskStatus.ACTIVE,
            )
            t_b = Task(
                owner_user_id=user.id, name="TB", account_id=acc_b.id, group_id=grp.id,
                message_content="b", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True, status=TaskStatus.ACTIVE,
            )
            t_c = Task(
                owner_user_id=user.id, name="TC", account_id=acc_c.id, group_id=grp.id,
                message_content="c", conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                is_active=True, status=TaskStatus.ACTIVE,
            )
            db.add_all([t_a, t_b, t_c])
            await db.flush()

            # 1) 账号 A 持剧本互斥锁且拥有队列记录
            db.add(
                AccountExclusiveLock(
                    account_id=acc_a.id, owner_user_id=user.id, lock_mode="playbook",
                    holder_type="playbook_run", holder_id=2001, lock_token="lk_a_crc02",
                    acquired_at=now, expires_at=now + timedelta(minutes=10),
                )
            )
            q_a = TaskQueueItem(
                task_id=t_a.id, owner_user_id=user.id, account_id=acc_a.id, group_id=grp.id,
                status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now - timedelta(seconds=1), message_content="a",
            )
            # 2) 账号 B（无锁）队首为 DELAYED（未来 60s 才可执行），其后积压 100 条已到点 PENDING block_when_busy 后项
            q_b_head = TaskQueueItem(
                task_id=t_b.id, owner_user_id=user.id, account_id=acc_b.id, group_id=grp.id,
                status=TaskQueueStatus.DELAYED, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now + timedelta(seconds=60), message_content="b_head",
            )
            db.add_all([q_a, q_b_head])
            await db.flush()

            b_followers = [
                TaskQueueItem(
                    task_id=t_b.id, owner_user_id=user.id, account_id=acc_b.id, group_id=grp.id,
                    status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                    available_at=now - timedelta(seconds=1), message_content=f"b_{i}",
                )
                for i in range(100)
            ]
            db.add_all(b_followers)
            await db.flush()

            # 3) 账号 C（无锁）在最后插入 1 条就绪 PENDING 项（ID 大于全部 100 条 B 后项）
            q_c = TaskQueueItem(
                task_id=t_c.id, owner_user_id=user.id, account_id=acc_c.id, group_id=grp.id,
                status=TaskQueueStatus.PENDING, conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                available_at=now - timedelta(seconds=1), message_content="c_ready",
            )
            db.add(q_c)
            await db.commit()
            q_c_id, acc_c_id = q_c.id, acc_c.id

        # 有限 limit=100 扫描：B 的 100 条后项绝不能误入候选，C 必须被精准返回
        async with factory() as db:
            cands = await TaskQueueService.find_candidates(db, limit=100)
            assert [c.id for c in cands] == [q_c_id]

        # 真实 TaskExecutor._dispatch_available_items 派发验证 C 零饥饿且成功执行
        from app.services.message_engine import message_engine as global_message_engine
        from app.workers.rate_limiter import rate_limiter as global_rate_limiter

        @asynccontextmanager
        async def _fake_batch(_account):
            yield object()

        sent_c: list[tuple[int, str]] = []

        async def _fake_send(account, _group, content, **_kwargs):
            sent_c.append((account.id, content))
            return SendResult(success=True, message_id=501, execution_time_ms=1.0)

        monkeypatch.setattr(global_message_engine, "batch_session", _fake_batch)
        monkeypatch.setattr(global_message_engine, "send", _fake_send)
        monkeypatch.setattr(
            global_rate_limiter, "check_all", AsyncMock(return_value={"allowed": True})
        )

        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))
        monkeypatch.setattr(executor, "renew_account_lock", AsyncMock(return_value=True))

        await executor._dispatch_available_items(factory)
        assert len(executor._running_tasks) == 1
        await asyncio.gather(*list(executor._running_tasks))
        assert sent_c == [(acc_c_id, "c_ready")]
        async with factory() as db:
            assert (await db.get(TaskQueueItem, q_c_id)).status == TaskQueueStatus.COMPLETED
    finally:
        await engine.dispose()


# ==============================================================================
# CR-C03: 末端 before_send_check 复用 end_time / daily_window 校验（普通与交互发送 + 失败保留）
# ==============================================================================


@pytest.mark.asyncio
async def test_cr_c03_before_send_check_enforces_time_window_for_normal_and_interactive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, factory = await _make_session_factory(tmp_path, "cr_c03.db")
    try:
        now = datetime.now(timezone.utc)
        w_in_s, w_in_e = _make_inside_daily_window(now)
        w_out_s, w_out_e = _make_outside_daily_window(now)

        async with factory() as db:
            user, acc, grp = await _seed_user_acc_group(db, username="u_crc03")
            t_norm = Task(
                owner_user_id=user.id, name="普通末端过期", account_id=acc.id, group_id=grp.id,
                message_content="norm_msg", max_retries=1, capture_reply=False,
                random_delay_min=0, random_delay_max=0,
                is_active=True, status=TaskStatus.ACTIVE,
            )
            t_inter = Task(
                owner_user_id=user.id, name="交互末端跨窗", account_id=acc.id, group_id=grp.id,
                message_content="inter_msg", max_retries=1, capture_reply=True,
                random_delay_min=0, random_delay_max=0,
                daily_window_start=w_in_s, daily_window_end=w_in_e,
                is_active=True, status=TaskStatus.ACTIVE,
            )
            t_partial_fail = Task(
                owner_user_id=user.id, name="先败后过期保留失败", account_id=acc.id, group_id=grp.id,
                message_content="p1", max_retries=2, capture_reply=False,
                random_delay_min=0, random_delay_max=0,
                send_strategy=SendStrategy.ALL, is_active=True, status=TaskStatus.ACTIVE,
            )
            db.add_all([t_norm, t_inter, t_partial_fail])
            await db.flush()
            from app.models.task_message import TaskMessage

            db.add_all(
                [
                    TaskMessage(task_id=t_partial_fail.id, content="msg_fail_first", sort_order=0),
                    TaskMessage(task_id=t_partial_fail.id, content="msg_expire_second", sort_order=1),
                ]
            )
            await db.commit()
            acc_id = acc.id
            t_norm_id, t_inter_id, t_pf_id = t_norm.id, t_inter.id, t_partial_fail.id

        from app.services.message_engine import message_engine as global_message_engine
        from app.workers.rate_limiter import rate_limiter as global_rate_limiter

        @asynccontextmanager
        async def _fake_batch(_account):
            yield object()

        monkeypatch.setattr(global_message_engine, "batch_session", _fake_batch)
        monkeypatch.setattr(
            global_rate_limiter, "check_all", AsyncMock(return_value={"allowed": True})
        )

        executor = TaskExecutor()
        executor.set_db_factory(factory)
        monkeypatch.setattr(executor, "acquire_account_lock", AsyncMock(return_value="redis-tok"))
        monkeypatch.setattr(executor, "release_account_lock", AsyncMock(return_value=None))
        monkeypatch.setattr(executor, "renew_account_lock", AsyncMock(return_value=True))

        # 1) 普通发送：进入 send() 后模拟连接/FloodWait 等待越过 end_time，再调 before_send_check -> 必须拦截取消不熔断
        actual_delivered: list[str] = []

        async def _delayed_normal_send(_acc, _grp, content, **kwargs):
            await asyncio.sleep(0.10)
            cb = kwargs.get("before_send_check")
            assert cb is not None
            abort_err = await cb()
            if abort_err:
                return SendResult(success=False, aborted=True, error=abort_err, execution_time_ms=10.0)
            actual_delivered.append(content)
            return SendResult(success=True, message_id=601, execution_time_ms=10.0)

        monkeypatch.setattr(global_message_engine, "send", _delayed_normal_send)

        async with factory() as db:
            q_norm = (await TaskQueueService.enqueue_for_task(db, t_norm_id))["items"][0]
            q_norm.end_time = datetime.now(timezone.utc) + timedelta(milliseconds=45)
            await db.commit()
            q_norm_id = q_norm.id

        async with factory() as db:
            c_norm = await TaskQueueService.claim(db, q_norm_id)
            assert c_norm is not None

        await executor._run_queue_item(
            q_norm_id, factory, account_lock_token="redis-tok",
            account_id_hint=acc_id, execution_token=c_norm.execution_token,
        )
        assert actual_delivered == []
        async with factory() as db:
            qn = await db.get(TaskQueueItem, q_norm_id)
            tn = await db.get(Task, t_norm_id)
            assert qn.status == TaskQueueStatus.CANCELLED and "结束时间" in (qn.last_error or "")
            assert tn.retry_count == 0 and tn.status == TaskStatus.ACTIVE

        # 2) 交互发送（capture_reply=True）：进入 send_and_wait_reply() 后模拟等待期间跨出 daily_window
        import importlib

        window_state = {"in_window": True}
        te_module = importlib.import_module("app.workers.task_executor")

        def _dynamic_window_check(_s, _e, now=None):
            return window_state["in_window"]

        monkeypatch.setattr(te_module, "is_within_daily_window", _dynamic_window_check)

        async def _delayed_interactive_send(_acc, _grp, content, **kwargs):
            # 模拟连接/FloodWait 期间越过每日活跃窗口
            window_state["in_window"] = False
            cb = kwargs.get("before_send_check")
            assert cb is not None
            abort_err = await cb()
            if abort_err:
                return InteractiveResult(
                    success=False, status="aborted", sent_message_id=None,
                    error=abort_err, execution_time_ms=10.0,
                )
            actual_delivered.append(content)
            return InteractiveResult(
                success=True, status="success", sent_message_id=602, execution_time_ms=10.0
            )

        monkeypatch.setattr(global_message_engine, "send_and_wait_reply", _delayed_interactive_send)

        async with factory() as db:
            q_inter = (
                await TaskQueueService.enqueue_for_task(
                    db, t_inter_id, respect_daily_window=True
                )
            )["items"][0]
            await db.commit()
            q_inter_id = q_inter.id

        async with factory() as db:
            c_inter = await TaskQueueService.claim(db, q_inter_id)
            assert c_inter is not None

        await executor._run_queue_item(
            q_inter_id, factory, account_lock_token="redis-tok",
            account_id_hint=acc_id, execution_token=c_inter.execution_token,
        )
        assert actual_delivered == []
        async with factory() as db:
            qi = await db.get(TaskQueueItem, q_inter_id)
            ti = await db.get(Task, t_inter_id)
            assert qi.status == TaskQueueStatus.CANCELLED and "活跃窗口" in (qi.last_error or "")
            assert ti.retry_count == 0 and ti.status == TaskStatus.ACTIVE

        # 恢复真实 is_within_daily_window
        monkeypatch.setattr(te_module, "is_within_daily_window", is_within_daily_window)

        # 3a) 多消息批：第 1 条成功、第 2 条进入 send() 后模拟连接/FloodWait 等待越过 end_time -> 末端拦截取消不熔断
        call_idx = 0

        async def _succeed_first_then_expire_second(_acc, _grp, content, **kwargs):
            nonlocal call_idx
            call_idx += 1
            if call_idx == 1:
                return SendResult(success=True, message_id=603, execution_time_ms=5.0)
            await asyncio.sleep(0.25)
            cb = kwargs.get("before_send_check")
            assert cb is not None
            abort_err = await cb()
            if abort_err:
                return SendResult(success=False, aborted=True, error=abort_err, execution_time_ms=5.0)
            return SendResult(success=True, message_id=604, execution_time_ms=5.0)

        monkeypatch.setattr(global_message_engine, "send", _succeed_first_then_expire_second)

        async with factory() as db:
            q_pf = (await TaskQueueService.enqueue_for_task(db, t_pf_id))["items"][0]
            q_pf.end_time = datetime.now(timezone.utc) + timedelta(milliseconds=180)
            await db.commit()
            q_pf_id = q_pf.id

        async with factory() as db:
            c_pf = await TaskQueueService.claim(db, q_pf_id)
            assert c_pf is not None

        await executor._run_queue_item(
            q_pf_id, factory, account_lock_token="redis-tok",
            account_id_hint=acc_id, execution_token=c_pf.execution_token,
        )
        assert call_idx == 2
        async with factory() as db:
            qpf_after = await db.get(TaskQueueItem, q_pf_id)
            tpf_after = await db.get(Task, t_pf_id)
            assert qpf_after.status == TaskQueueStatus.CANCELLED
            assert tpf_after.retry_count == 0 and tpf_after.status == TaskStatus.ACTIVE

        # 3b) 真实发送失败（非过期 aborted）保留 FAILED 与 retry_count 累加语义
        monkeypatch.setattr(
            global_message_engine,
            "send",
            AsyncMock(return_value=SendResult(success=False, error="real send error", execution_time_ms=5.0)),
        )
        async with factory() as db:
            q_rf = (await TaskQueueService.enqueue_for_task(db, t_pf_id))["items"][0]
            await db.commit()
            q_rf_id = q_rf.id
        async with factory() as db:
            c_rf = await TaskQueueService.claim(db, q_rf_id)
            assert c_rf is not None
        await executor._run_queue_item(
            q_rf_id, factory, account_lock_token="redis-tok",
            account_id_hint=acc_id, execution_token=c_rf.execution_token,
        )
        async with factory() as db:
            assert (await db.get(TaskQueueItem, q_rf_id)).status == TaskQueueStatus.FAILED
            assert (await db.get(Task, t_pf_id)).retry_count == 1
    finally:
        await engine.dispose()
