from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.system_setting import SystemSetting
from app.schemas.system_setting import (
    TelegramTaskQueueSettingsOut,
    TelegramTaskQueueSettingsUpdate,
)


class SystemSettingService:
    TELEGRAM_TASK_QUEUE_DELAY_MIN = "telegram_task_queue_delay_min"
    TELEGRAM_TASK_QUEUE_DELAY_MAX = "telegram_task_queue_delay_max"

    DEFAULTS = {
        TELEGRAM_TASK_QUEUE_DELAY_MIN: ("0", "同账号任务排队时的最小随机等待秒数"),
        TELEGRAM_TASK_QUEUE_DELAY_MAX: ("0", "同账号任务排队时的最大随机等待秒数"),
    }

    @staticmethod
    async def ensure_defaults(db: AsyncSession) -> None:
        for key, (value, description) in SystemSettingService.DEFAULTS.items():
            setting = await db.get(SystemSetting, key)
            if not setting:
                db.add(SystemSetting(key=key, value=value, description=description))
        await db.flush()

    @staticmethod
    def _to_float(value: str | None) -> float:
        try:
            return max(float(value or 0), 0)
        except (TypeError, ValueError):
            return 0

    @staticmethod
    async def get_telegram_task_queue_settings(
        db: AsyncSession,
    ) -> TelegramTaskQueueSettingsOut:
        await SystemSettingService.ensure_defaults(db)
        values = {}
        for key, (default, _) in SystemSettingService.DEFAULTS.items():
            setting = await db.get(SystemSetting, key)
            values[key] = SystemSettingService._to_float(setting.value if setting else default)
        minimum = values[SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN]
        maximum = max(values[SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX], minimum)
        return TelegramTaskQueueSettingsOut(
            queue_delay_min=minimum,
            queue_delay_max=maximum,
        )

    @staticmethod
    async def update_telegram_task_queue_settings(
        db: AsyncSession,
        payload: TelegramTaskQueueSettingsUpdate,
    ) -> TelegramTaskQueueSettingsOut:
        await SystemSettingService.ensure_defaults(db)
        values = {
            SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN: str(payload.queue_delay_min),
            SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX: str(payload.queue_delay_max),
        }
        result = await db.execute(
            select(SystemSetting).where(SystemSetting.key.in_(tuple(values)))
        )
        existing = {item.key: item for item in result.scalars().all()}
        for key, value in values.items():
            existing[key].value = value
        await db.flush()
        return TelegramTaskQueueSettingsOut(
            queue_delay_min=payload.queue_delay_min,
            queue_delay_max=payload.queue_delay_max,
        )
