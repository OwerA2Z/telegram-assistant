from pydantic import BaseModel, Field, model_validator


class TelegramTaskQueueSettingsUpdate(BaseModel):
    queue_delay_min: float = Field(default=0, ge=0, le=86400)
    queue_delay_max: float = Field(default=0, ge=0, le=86400)

    @model_validator(mode="after")
    def normalize_range(self):
        if self.queue_delay_max < self.queue_delay_min:
            self.queue_delay_max = self.queue_delay_min
        return self


class TelegramTaskQueueSettingsOut(BaseModel):
    queue_delay_min: float
    queue_delay_max: float
