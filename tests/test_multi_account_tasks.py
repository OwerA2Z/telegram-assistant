import asyncio
from datetime import datetime, timedelta, timezone
import importlib
import json

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.system_setting import SystemSetting
from app.models.task import ConflictPolicy, SendStrategy, Task, TaskStatus, TriggerType
from app.models.task_message import TaskMessage
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.message_engine import SendResult
from app.services.task_queue_service import TaskQueueService, _LOCAL_RR_COUNTERS
from app.services.template_renderer import is_within_daily_window
from app.workers import scheduler as scheduler_module
from app.workers.task_executor import TaskExecutor

executor_module = importlib.import_module("app.workers.task_executor")


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


class _DummyBatchSession:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


@pytest.mark.asyncio
async def test_ac04_legacy_single_account_dedup_stagger_lower_bound_and_retry_snapshot(monkeypatch):
    """AC04 / CR-03 / CR-04 / CR-06：旧单号不改句号与原熔断、并发双触发去重、_schedule_next 保下界、retry_item 全快照。"""
    engine, session_factory = await _make_db()
    _LOCAL_RR_COUNTERS.clear()
    try:
        async with session_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="单号",
                        account_type=AccountType.USER,
                        status=AccountStatus.ACTIVE,
                        is_active=True,
                        tags_json='["挂机号"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="小号B",
                        account_type=AccountType.USER,
                        status=AccountStatus.ACTIVE,
                        is_active=True,
                        tags_json='["挂机号"]',
                    ),
                ]
            )
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="主群"))
            # 队列系统间隔设为 0s，验证 _schedule_next 仍保留错峰未来时间下界
            db.add_all(
                [
                    SystemSetting(key="telegram_task_queue_delay_min", value="0"),
                    SystemSetting(key="telegram_task_queue_delay_max", value="0"),
                ]
            )
            # 1. 旧单账号任务（默认 normalize_dot_prefix=False）
            legacy_task = Task(
                id=10,
                owner_user_id=1,
                name="legacy",
                account_id=1,
                group_id=1,
                message_content="。闭关修炼",
                random_delay_min=0,
                random_delay_max=0,
                max_retries=1,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            legacy_task.messages = [TaskMessage(sort_order=0, content="。闭关修炼")]

            # 2. 多账号 round_robin 任务（开启去重与错峰）
            multi_task = Task(
                id=20,
                owner_user_id=1,
                name="multi_rr",
                account_id=None,
                account_selector_json=json.dumps({"mode": "by_tags", "required_tags": ["挂机号"]}),
                group_id=1,
                send_strategy=SendStrategy.ROUND_ROBIN,
                stagger_min_seconds=60.0,
                stagger_max_seconds=60.0,
                skip_duplicate_enqueue=True,
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                capture_reply=True,
                bot_identifier="@game_bot",
                pause_keywords="额外词",
                normalize_dot_prefix=True,
                random_delay_min=0,
                random_delay_max=0,
                max_retries=1,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            multi_task.messages = [
                TaskMessage(sort_order=0, content="。命令A"),
                TaskMessage(sort_order=1, content="。命令B"),
            ]
            db.add_all([legacy_task, multi_task])
            await db.commit()

        # 验证旧单账号发送原文不改中文句号，且失败达 max_retries 后整任务熔断
        sent_contents: list[str] = []

        async def fake_send(account, group, content, max_retries=3, session=None):
            sent_contents.append(content)
            return SendResult(success=False, error="mock fail", execution_time_ms=5.0)

        async def fake_check_all(account_id, group_id):
            return {"allowed": True, "reason": ""}

        async def fake_remove_job(task_id):
            return True

        monkeypatch.setattr(executor_module.message_engine, "batch_session", lambda acc: _DummyBatchSession())
        monkeypatch.setattr(executor_module.message_engine, "send", fake_send)
        monkeypatch.setattr(executor_module.rate_limiter, "check_all", fake_check_all)
        monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)

        executor = TaskExecutor()
        async def fake_lock(_aid):
            return "tok"
        async def fake_unlock(_aid, _tok):
            return None
        monkeypatch.setattr(executor, "acquire_account_lock", fake_lock)
        monkeypatch.setattr(executor, "release_account_lock", fake_unlock)

        enq_legacy = await executor.enqueue_for_task(10, session_factory)
        assert enq_legacy["enqueued_count"] == 1
        legacy_qid = enq_legacy["items"][0].id
        async with session_factory() as db:
            claimed = await TaskQueueService.claim(db, legacy_qid)
            assert claimed is not None
        await executor._run_queue_item(claimed.id, session_factory, execution_token=claimed.execution_token)

        assert sent_contents == ["。闭关修炼"]  # CR-06：旧任务绝对不改中文句号
        async with session_factory() as db:
            t10 = await db.get(Task, 10)
            assert t10.status == TaskStatus.FAILED  # D04：单账号保持原熔断

        # CR-03：多账号并发双触发去重 + round_robin 游标不因跳过而多走
        async def _fake_redis_incr(_key):
            raise RuntimeError("use local rr counter")

        monkeypatch.setattr("app.services.task_queue_service.redis.incr", _fake_redis_incr)

        async def _enq_once():
            async with session_factory() as db:
                res = await TaskQueueService.enqueue_for_task(db, 20)
                await db.commit()
                return res

        r_a, r_b = await asyncio.gather(_enq_once(), _enq_once())
        assert r_a["enqueued_count"] + r_b["enqueued_count"] == 2  # 每号仅 1 条
        assert r_a["skipped_count"] + r_b["skipped_count"] == 2
        # 游标只走了 1 步（每号 1 次）
        assert _LOCAL_RR_COUNTERS["rr:task:20:account:1"] == 1
        assert _LOCAL_RR_COUNTERS["rr:task:20:account:2"] == 1

        # 关闭去重时允许再次入队，并检验 round_robin 轮换到第 2 条消息
        async with session_factory() as db:
            t20 = await db.get(Task, 20)
            t20.skip_duplicate_enqueue = False
            await db.commit()
        r_dup = await _enq_once()
        assert r_dup["enqueued_count"] == 2
        assert r_dup["items"][0].message_content == "。命令B"

        # CR-04：验证 _schedule_next（complete / fail / recover_stale_running）严格保留未来错峰下界
        future_time = datetime.now(timezone.utc) + timedelta(seconds=60)
        async with session_factory() as db:
            q1 = TaskQueueItem(
                owner_user_id=1,
                task_id=20,
                account_id=2,
                group_id=1,
                status=TaskQueueStatus.RUNNING,
                available_at=datetime.now(timezone.utc) - timedelta(seconds=10),
                heartbeat_at=datetime.now(timezone.utc) - timedelta(seconds=500),
                execution_token="tok-q1",
                message_content=".m1",
                messages_json='[{"content":".m1"}]',
            )
            q2 = TaskQueueItem(
                owner_user_id=1,
                task_id=20,
                account_id=2,
                group_id=1,
                status=TaskQueueStatus.DELAYED,
                available_at=future_time,
                message_content=".m2",
                messages_json='[{"content":".m2"}]',
            )
            # 先把账号 2 之前测试入队的记录置取消以免干扰 FIFO
            prev_items = (
                await db.execute(select(TaskQueueItem).where(TaskQueueItem.account_id == 2))
            ).scalars().all()
            for pi in prev_items:
                pi.status = TaskQueueStatus.CANCELLED
            db.add_all([q1, q2])
            await db.commit()
            q1_id, q2_id = q1.id, q2.id

        # 路径 1：complete 后第 2 项下界仍 >= future_time 且不可被提前 claim
        async with session_factory() as db:
            await TaskQueueService.complete(db, q1_id, "tok-q1")
            q2_fresh = await db.get(TaskQueueItem, q2_id)
            assert q2_fresh.status == TaskQueueStatus.DELAYED
            avail = q2_fresh.available_at.replace(tzinfo=timezone.utc) if q2_fresh.available_at.tzinfo is None else q2_fresh.available_at
            assert avail >= future_time - timedelta(seconds=1)
            assert await TaskQueueService.claim(db, q2_id) is None

        # 路径 2：fail 后同样保留未来下界（CR-C09）
        async with session_factory() as db:
            q_fail = TaskQueueItem(
                owner_user_id=1,
                task_id=20,
                account_id=2,
                group_id=1,
                status=TaskQueueStatus.RUNNING,
                available_at=datetime.now(timezone.utc) - timedelta(seconds=20),
                heartbeat_at=datetime.now(timezone.utc),
                execution_token="tok-fail",
                attempts=1,
                max_attempts=1,
                message_content=".f",
                messages_json='[{"content":".f"}]',
            )
            db.add(q_fail)
            await db.commit()
            await TaskQueueService.fail(db, q_fail.id, "boom", "tok-fail")
            q2_after_fail = await db.get(TaskQueueItem, q2_id)
            assert q2_after_fail.status == TaskQueueStatus.DELAYED
            avail_f = (
                q2_after_fail.available_at.replace(tzinfo=timezone.utc)
                if q2_after_fail.available_at.tzinfo is None
                else q2_after_fail.available_at
            )
            assert avail_f >= future_time - timedelta(seconds=1)

        # 路径 3：recover_stale_running 后同样保留未来下界
        async with session_factory() as db:
            q_stale = TaskQueueItem(
                owner_user_id=1,
                task_id=20,
                account_id=2,
                group_id=1,
                status=TaskQueueStatus.RUNNING,
                available_at=datetime.now(timezone.utc) - timedelta(seconds=100),
                heartbeat_at=datetime.now(timezone.utc) - timedelta(seconds=500),
                execution_token="tok-stale",
                message_content=".stale",
                messages_json='[{"content":".stale"}]',
            )
            db.add(q_stale)
            await db.commit()
            recovered = await TaskQueueService.recover_stale_running(db, lease_seconds=60)
            assert recovered == 1
            q2_fresh2 = await db.get(TaskQueueItem, q2_id)
            assert q2_fresh2.status == TaskQueueStatus.DELAYED
            avail2 = q2_fresh2.available_at.replace(tzinfo=timezone.utc) if q2_fresh2.available_at.tzinfo is None else q2_fresh2.available_at
            assert avail2 >= future_time - timedelta(seconds=1)

        # D04：多账号单号失败超过 max_retries 不停用整条多账号任务
        await executor._finalize_task_status(session_factory, 20, any_failed=True)
        await executor._finalize_task_status(session_factory, 20, any_failed=True)
        async with session_factory() as db:
            t20_after = await db.get(Task, 20)
            assert t20_after.status == TaskStatus.ACTIVE
            assert t20_after.retry_count == 0

        # CR-06：retry_item 完整保留所有新快照列并重置 rate_limit_deferrals=0
        async with session_factory() as db:
            failed_src = TaskQueueItem(
                owner_user_id=1,
                task_id=20,
                account_id=1,
                group_id=1,
                status=TaskQueueStatus.FAILED,
                available_at=datetime.now(timezone.utc),
                conflict_policy=ConflictPolicy.IGNORE_BUSY,
                rate_limit_deferrals=5,
                capture_reply=True,
                bot_identifier="@game_bot",
                pause_keywords="额外词",
                normalize_dot_prefix=True,
                message_content="。命令A",
                messages_json='[{"content":"。命令A"}]',
            )
            db.add(failed_src)
            await db.commit()
            ok_retry, _, retried = await TaskQueueService.retry_item(db, failed_src.id, 1)
            assert ok_retry is True and retried is not None
            assert retried.conflict_policy == ConflictPolicy.IGNORE_BUSY
            assert retried.rate_limit_deferrals == 0
            assert retried.capture_reply is True
            assert retried.bot_identifier == "@game_bot"
            assert retried.pause_keywords == "额外词"
            assert retried.normalize_dot_prefix is True

        # CR-C09：补齐 send_strategy="all" 与 "random" 策略验证
        async with session_factory() as db:
            t_all = Task(
                id=30,
                owner_user_id=1,
                name="strat_all",
                account_id=1,
                group_id=1,
                send_strategy=SendStrategy.ALL,
                skip_duplicate_enqueue=False,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            t_all.messages = [
                TaskMessage(sort_order=0, content=".a1"),
                TaskMessage(sort_order=1, content=".a2"),
            ]
            t_rand = Task(
                id=31,
                owner_user_id=1,
                name="strat_random",
                account_id=1,
                group_id=1,
                send_strategy=SendStrategy.RANDOM,
                skip_duplicate_enqueue=False,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            t_rand.messages = [
                TaskMessage(sort_order=0, content=".r1"),
                TaskMessage(sort_order=1, content=".r2"),
                TaskMessage(sort_order=2, content=".r3"),
            ]
            db.add_all([t_all, t_rand])
            await db.commit()

            enq_all = await TaskQueueService.enqueue_for_task(db, 30)
            assert enq_all["enqueued_count"] == 1
            decoded_all = TaskQueueService.decode_messages(enq_all["items"][0])
            assert [m["content"] for m in decoded_all] == [".a1", ".a2"]

            enq_rand = await TaskQueueService.enqueue_for_task(db, 31)
            assert enq_rand["enqueued_count"] == 1
            decoded_rand = TaskQueueService.decode_messages(enq_rand["items"][0])
            assert len(decoded_rand) == 1
            assert decoded_rand[0]["content"] in {".r1", ".r2", ".r3"}
    finally:
        await engine.dispose()


def test_ac05_timezone_cron_and_daily_window_cross_midnight():
    """AC05：验证 UTC 宿主下 APP_TIMEZONE=Asia/Shanghai 的 CronTrigger 与跨午夜每日窗口。"""
    t = Task(
        name="cron_cn",
        trigger_type=TriggerType.CRON,
        trigger_config=json.dumps({"hour": 8, "minute": 10}),
    )
    trigger = scheduler_module.build_trigger(t)
    # 模拟 UTC 00:00（即上海 08:00），下一次触发应为上海 08:10（UTC 00:10）
    utc_ref = datetime(2026, 12, 22, 0, 0, 0, tzinfo=timezone.utc)
    next_fire = trigger.get_next_fire_time(None, utc_ref)
    assert next_fire is not None
    assert next_fire.astimezone(timezone.utc) == datetime(2026, 12, 22, 0, 10, 0, tzinfo=timezone.utc)

    # 常规窗口 07:30 ~ 23:30（Asia/Shanghai）
    assert is_within_daily_window("07:30", "23:30", now=datetime(2026, 12, 22, 0, 0, tzinfo=timezone.utc), tz_name="Asia/Shanghai") is True  # 08:00
    assert is_within_daily_window("07:30", "23:30", now=datetime(2026, 12, 21, 18, 0, tzinfo=timezone.utc), tz_name="Asia/Shanghai") is False  # 02:00

    # 跨午夜窗口 22:00 ~ 02:00（Asia/Shanghai）
    assert is_within_daily_window("22:00", "02:00", now=datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc), tz_name="Asia/Shanghai") is True  # 23:00
    assert is_within_daily_window("22:00", "02:00", now=datetime(2026, 12, 22, 17, 30, tzinfo=timezone.utc), tz_name="Asia/Shanghai") is True  # 01:30
    assert is_within_daily_window("22:00", "02:00", now=datetime(2026, 12, 22, 6, 0, tzinfo=timezone.utc), tz_name="Asia/Shanghai") is False  # 14:00


@pytest.mark.asyncio
async def test_ac06_rate_limit_deferral_before_first_in_batch_no_resend_and_cap(monkeypatch):
    """AC06 / D05：首条前限流顺延 DELAYED、批内中途限流原地重试零重发、达上限转 FAILED 且不连坐多账号任务。"""
    engine, session_factory = await _make_db()
    try:
        async with session_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add(Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="G1"))
            t = Task(
                id=1,
                owner_user_id=1,
                name="multi_rl",
                account_selector_json=json.dumps({"mode": "explicit", "account_ids": [1]}),
                group_id=1,
                random_delay_min=0,
                random_delay_max=0,
                max_retries=1,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            t.messages = [
                TaskMessage(sort_order=0, content=".m1"),
                TaskMessage(sort_order=1, content=".m2"),
            ]
            db.add(t)
            await db.commit()

        executor = TaskExecutor()
        monkeypatch.setattr(executor_module.message_engine, "batch_session", lambda acc: _DummyBatchSession())
        monkeypatch.setattr(executor, "acquire_account_lock", lambda _aid: asyncio.sleep(0, result="tok"))
        monkeypatch.setattr(executor, "release_account_lock", lambda _aid, _tok: asyncio.sleep(0))
        monkeypatch.setattr(executor_module, "RATE_LIMIT_DEFER_MIN_SECONDS", 0.01)
        monkeypatch.setattr(executor_module, "RATE_LIMIT_DEFER_MAX_SECONDS", 0.02)

        # (a) 首条前触发 group 限流 -> DELAYED 且 rate_limit_deferrals=1、不写失败日志
        async def rl_group_block(_aid, _gid):
            return {"allowed": False, "reason": "Group 1 rate limit"}

        monkeypatch.setattr(executor_module.rate_limiter, "check_all", rl_group_block)

        enq = await executor.enqueue_for_task(1, session_factory)
        qid = enq["items"][0].id
        async with session_factory() as db:
            claimed = await TaskQueueService.claim(db, qid)
        await executor._run_queue_item(claimed.id, session_factory, execution_token=claimed.execution_token)

        async with session_factory() as db:
            q = await db.get(TaskQueueItem, qid)
            assert q.status == TaskQueueStatus.DELAYED
            assert q.rate_limit_deferrals == 1
            logs = (await db.execute(select(MessageLog))).scalars().all()
            assert len(logs) == 0

        # (b) 第 1 条发送成功后第 2 条触发 group 限流一次再放行 -> 第 1 条零重发，最终发送精确为 [".m1", ".m2"]
        sent_history: list[str] = []
        rl_sequence = [
            {"allowed": True, "reason": ""},
            {"allowed": False, "reason": "Group 1 rate limit"},
            {"allowed": True, "reason": ""},
        ]

        async def rl_mid_batch(_aid, _gid):
            return rl_sequence.pop(0)

        async def ok_send(account, group, content, max_retries=3, session=None):
            sent_history.append(content)
            return SendResult(success=True, message_id=len(sent_history), execution_time_ms=1.0)

        monkeypatch.setattr(executor_module.rate_limiter, "check_all", rl_mid_batch)
        monkeypatch.setattr(executor_module.message_engine, "send", ok_send)

        async with session_factory() as db:
            q = await db.get(TaskQueueItem, qid)
            q.available_at = datetime.now(timezone.utc) - timedelta(seconds=1)
            await db.commit()
            claimed2 = await TaskQueueService.claim(db, qid)

        await executor._run_queue_item(claimed2.id, session_factory, execution_token=claimed2.execution_token)
        assert sent_history == [".m1", ".m2"]
        async with session_factory() as db:
            q_done = await db.get(TaskQueueItem, qid)
            assert q_done.status == TaskQueueStatus.COMPLETED
            assert q_done.rate_limit_deferrals == 2  # 1(首条前) + 1(批内)

        # (c) 达到顺延上限（6次）后记 FAILED 且多账号任务仍保持 ACTIVE
        monkeypatch.setattr(executor_module.rate_limiter, "check_all", rl_group_block)
        async with session_factory() as db:
            q_cap = TaskQueueItem(
                owner_user_id=1,
                task_id=1,
                account_id=1,
                group_id=1,
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc) - timedelta(seconds=1),
                rate_limit_deferrals=executor_module.RATE_LIMIT_MAX_DEFERRALS,
                message_content=".m1",
                messages_json='[{"content":".m1"}]',
            )
            db.add(q_cap)
            await db.commit()
            cap_id = q_cap.id
            claimed_cap = await TaskQueueService.claim(db, cap_id)

        await executor._run_queue_item(claimed_cap.id, session_factory, execution_token=claimed_cap.execution_token)
        async with session_factory() as db:
            q_after = await db.get(TaskQueueItem, cap_id)
            assert q_after.status == TaskQueueStatus.FAILED
            task_after = await db.get(Task, 1)
            assert task_after.status == TaskStatus.ACTIVE

        # (d) CR-C09：旧单账号任务达限流顺延上限时，触发原单账号熔断置 FAILED
        monkeypatch.setattr(scheduler_module, "remove_task_job", lambda _tid: asyncio.sleep(0, result=True))
        async with session_factory() as db:
            t_single = Task(
                id=2,
                owner_user_id=1,
                name="single_rl",
                account_id=1,
                account_selector_json=None,
                group_id=1,
                random_delay_min=0,
                random_delay_max=0,
                max_retries=1,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            t_single.messages = [TaskMessage(sort_order=0, content=".s1")]
            db.add(t_single)
            await db.flush()
            q_single_cap = TaskQueueItem(
                owner_user_id=1,
                task_id=2,
                account_id=1,
                group_id=1,
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc) - timedelta(seconds=1),
                rate_limit_deferrals=executor_module.RATE_LIMIT_MAX_DEFERRALS,
                message_content=".s1",
                messages_json='[{"content":".s1"}]',
            )
            db.add(q_single_cap)
            await db.commit()
            s_cap_id = q_single_cap.id
            claimed_s_cap = await TaskQueueService.claim(db, s_cap_id)

        await executor._run_queue_item(
            claimed_s_cap.id, session_factory, execution_token=claimed_s_cap.execution_token
        )
        async with session_factory() as db:
            t2_after = await db.get(Task, 2)
            assert t2_after.status == TaskStatus.FAILED
    finally:
        await engine.dispose()
