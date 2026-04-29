from datetime import datetime

from pydantic import BaseModel


class AccountSecretAuditLogOut(BaseModel):
    id: int
    account_id: int
    account_name: str = ""
    account_type: str
    secret_type: str
    updated_fields: list[str]
    created_at: datetime | None = None

    model_config = {"from_attributes": True}


class AccountSecretAuditLogListResponse(BaseModel):
    items: list[AccountSecretAuditLogOut]
    total: int
