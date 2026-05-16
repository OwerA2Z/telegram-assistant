from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger
from sqlalchemy import select, text
from starlette.status import HTTP_401_UNAUTHORIZED

from app.core.config import get_settings
from app.core.security import decode_access_token
from app.db.bootstrap import prepare_database
from app.db.redis import check_redis, redis
from app.db.session import async_session_factory, engine
from app.models.task import Task as TaskModel
from app.models.task import TaskStatus
from app.workers.bot_poller import start_bot_pollers, stop_bot_pollers
from app.workers.scheduler import (
    add_task_job,
    shutdown_scheduler,
    start_scheduler,
)
from app.api.accounts import router as accounts_router
from app.api.admin_users import router as admin_users_router
from app.api.groups import router as groups_router
from app.api.tasks import router as tasks_router
from app.api.auth import router as auth_router
from app.api.logs import router as logs_router
from app.api.bot_replies import router as bot_replies_router
from app.api.system_settings import router as system_settings_router

settings = get_settings()


async def _load_active_tasks():
    async with async_session_factory() as db:
        result = await db.execute(
            select(TaskModel).where(
                TaskModel.is_active == True,
                TaskModel.status == TaskStatus.ACTIVE,
            )
        )
        tasks = result.scalars().all()
        for task in tasks:
            await add_task_job(task)
        logger.info(f"Loaded {len(tasks)} active tasks into scheduler")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"{settings.APP_NAME} starting...")
    await prepare_database()
    start_scheduler()
    await _load_active_tasks()
    await start_bot_pollers()
    yield
    await stop_bot_pollers()
    shutdown_scheduler()
    await redis.close()
    await engine.dispose()
    logger.info(f"{settings.APP_NAME} shut down")


app = FastAPI(
    title=settings.APP_NAME,
    debug=settings.DEBUG,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(auth_router)
app.include_router(admin_users_router)
app.include_router(accounts_router)
app.include_router(groups_router)
app.include_router(tasks_router)
app.include_router(logs_router)
app.include_router(bot_replies_router)
app.include_router(system_settings_router)

# Auth middleware — protect all /api routes except auth/login
@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    if _should_skip_auth(request.url.path):
        return await call_next(request)

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        from starlette.responses import JSONResponse
        return JSONResponse(
            {"success": False, "data": None, "message": "Not authenticated"},
            status_code=HTTP_401_UNAUTHORIZED,
        )
    try:
        token = auth_header.removeprefix("Bearer ")
        decode_access_token(token)
    except Exception:
        from starlette.responses import JSONResponse
        return JSONResponse(
            {"success": False, "data": None, "message": "Invalid or expired token"},
            status_code=HTTP_401_UNAUTHORIZED,
        )
    return await call_next(request)


def _should_skip_auth(path: str) -> bool:
    return (
        path == "/health"
        or path == "/api/auth/login"
        or not path.startswith("/api")
    )


@app.get("/health")
async def health_check() -> dict[str, Any]:
    db_ok = True
    try:
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
    except Exception:
        db_ok = False

    redis_ok = await check_redis()

    return {
        "success": True,
        "data": {
            "status": "healthy" if (db_ok and redis_ok) else "degraded",
            "database": "ok" if db_ok else "error",
            "redis": "ok" if redis_ok else "error",
        },
        "message": "",
    }
