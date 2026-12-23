from pydantic import BaseModel, Field, StrictBool, StrictInt, model_validator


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


class RateLimitConfigValues(BaseModel):
    enabled: bool = True
    global_limit: int = Field(default=30, ge=0, le=100000)
    account_limit: int = Field(default=10, ge=0, le=100000)
    group_limit: int = Field(default=5, ge=0, le=100000)
    window_seconds: int = Field(default=60, ge=1, le=86400)


class RateLimitSettingsUpdate(BaseModel):
    enabled: StrictBool
    global_limit: StrictInt = Field(ge=0, le=100000)
    account_limit: StrictInt = Field(ge=0, le=100000)
    group_limit: StrictInt = Field(ge=0, le=100000)
    window_seconds: StrictInt = Field(ge=1, le=86400)


class RateLimitSettingsOut(RateLimitConfigValues):
    env_defaults: RateLimitConfigValues
