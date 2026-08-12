import json
from datetime import datetime, timezone

from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.task_queue_service import TaskQueueService


def test_decode_messages_returns_valid_snapshot():
    item = TaskQueueItem(
        messages_json=json.dumps([
            {"content": "第一条", "delay_after_min": 1, "delay_after_max": 2},
        ], ensure_ascii=False)
    )

    assert TaskQueueService.decode_messages(item) == [
        {"content": "第一条", "delay_after_min": 1, "delay_after_max": 2},
    ]


def test_decode_messages_handles_legacy_or_invalid_snapshot():
    assert TaskQueueService.decode_messages(TaskQueueItem(messages_json="")) == []
    assert TaskQueueService.decode_messages(TaskQueueItem(messages_json="invalid")) == []
    assert TaskQueueService.decode_messages(TaskQueueItem(messages_json=json.dumps({}))) == []


def test_decode_messages_discards_invalid_entries_and_normalizes_delays():
    item = TaskQueueItem(
        messages_json=json.dumps([
            {"content": "有效消息", "delay_after_min": "2", "delay_after_max": 1},
            {"content": ""},
            {"content": "坏延迟", "delay_after_min": "not-a-number"},
            "not-a-message",
        ])
    )

    assert TaskQueueService.decode_messages(item) == [
        {"content": "有效消息", "delay_after_min": 2.0, "delay_after_max": 2.0},
        {"content": "坏延迟", "delay_after_min": 0.0, "delay_after_max": 0.0},
    ]


def test_queue_item_default_is_pending_and_available_fields_are_explicit():
    now = datetime.now(timezone.utc)
    item = TaskQueueItem(
        available_at=now,
        status=TaskQueueStatus.PENDING,
        max_attempts=1,
    )

    assert item.status == TaskQueueStatus.PENDING
    assert item.max_attempts == 1
    assert item.available_at == now
    assert item.execution_token is None
