from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import create_access_token
from app.db.session import get_db
from app.services.admin_user_service import AdminUserService
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/auth", tags=["Auth"])


class LoginRequest(BaseModel):
    username: str
    password: str


@router.post("/login")
async def login(body: LoginRequest, db: AsyncSession = Depends(get_db)):
    user = await AdminUserService.authenticate(db, body.username, body.password)
    if not user:
        return error_response("Invalid username or password")

    token = create_access_token({"sub": user.username, "uid": user.id})
    return success_response({"token": token, "username": user.username})
