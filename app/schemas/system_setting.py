from pydantic import BaseModel, Field


class TelegramTaskQueueSettingsOut(BaseModel):
    queue_delay_min: float = Field(default=0, ge=0)
    queue_delay_max: float = Field(default=0, ge=0)


class TelegramTaskQueueSettingsUpdate(BaseModel):
    queue_delay_min: float = Field(default=0, ge=0)
    queue_delay_max: float = Field(default=0, ge=0)
