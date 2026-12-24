from typing import Any

from app.models.playbook_output_template import (
    PlaybookOutputTemplateMountPoint,
    PlaybookOutputTemplateType,
)

BUILTIN_OUTPUT_TEMPLATE_PRESETS: list[dict[str, Any]] = [
    {
        "code": "builtin_warmup_prevent_swallow",
        "name": "长修行防吞消息唤醒",
        "description": (
            "在每个账号首条正式指令发出前，先自动发送一条唤醒消息“1”并停顿 1.5 秒，"
            "避免账号长时间未发言时被机器人吞掉首条正式指令。支持自由编辑、停用或删除。"
        ),
        "template_type": PlaybookOutputTemplateType.PRE_SEND_WARMUP.value,
        "default_mount_point": PlaybookOutputTemplateMountPoint.BEFORE_FIRST_SEND.value,
        "config": {
            "pre_send_command": "1",
            "pre_send_delay_seconds": 1.5,
        },
        "is_preset": True,
        "is_active": True,
    }
]
