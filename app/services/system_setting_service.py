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
        TELEGRAM_TASK_QUEUE_DELAY_MIN: {
            "value": "0",
            "description": "同账号任务排队时，下一任务开始前的最小随机等待秒数",
        },
        TELEGRAM_TASK_QUEUE_DELAY_MAX: {
            "value": "0",
            "description": "同账号任务排队时，下一任务开始前的最大随机等待秒数",
        },
    }

    @staticmethod
    async def ensure_defaults(db: AsyncSession) -> None:
        for key, meta in SystemSettingService.DEFAULTS.items():
            setting = await db.get(SystemSetting, key)
            if setting:
                continue
            db.add(
                SystemSetting(
                    key=key,
                    value=meta["value"],
                    description=meta["description"],
                )
            )
        await db.flush()

    @staticmethod
    def _to_float(value: str | None, default: float = 0) -> float:
        try:
            parsed = float(value or default)
        except (TypeError, ValueError):
            return default
        return max(parsed, 0)

    @staticmethod
    async def _get_value(db: AsyncSession, key: str, default: str) -> str:
        setting = await db.get(SystemSetting, key)
        return setting.value if setting and setting.value is not None else default

    @staticmethod
    async def get_telegram_task_queue_settings(
        db: AsyncSession,
    ) -> TelegramTaskQueueSettingsOut:
        await SystemSettingService.ensure_defaults(db)
        delay_min = SystemSettingService._to_float(
            await SystemSettingService._get_value(
                db,
                SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN,
                SystemSettingService.DEFAULTS[SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN]["value"],
            )
        )
        delay_max = SystemSettingService._to_float(
            await SystemSettingService._get_value(
                db,
                SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX,
                SystemSettingService.DEFAULTS[SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX]["value"],
            )
        )
        if delay_max < delay_min:
            delay_max = delay_min
        return TelegramTaskQueueSettingsOut(
            queue_delay_min=delay_min,
            queue_delay_max=delay_max,
        )

    @staticmethod
    async def update_telegram_task_queue_settings(
        db: AsyncSession,
        payload: TelegramTaskQueueSettingsUpdate,
    ) -> TelegramTaskQueueSettingsOut:
        await SystemSettingService.ensure_defaults(db)
        queue_delay_min = max(payload.queue_delay_min, 0)
        queue_delay_max = max(payload.queue_delay_max, queue_delay_min)

        settings = {
            SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN: str(queue_delay_min),
            SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX: str(queue_delay_max),
        }
        result = await db.execute(
            select(SystemSetting).where(SystemSetting.key.in_(tuple(settings.keys())))
        )
        existing = {item.key: item for item in result.scalars().all()}

        for key, value in settings.items():
            setting = existing.get(key)
            if setting:
                setting.value = value
            else:
                db.add(
                    SystemSetting(
                        key=key,
                        value=value,
                        description=SystemSettingService.DEFAULTS[key]["description"],
                    )
                )

        await db.flush()
        return TelegramTaskQueueSettingsOut(
            queue_delay_min=queue_delay_min,
            queue_delay_max=queue_delay_max,
        )
