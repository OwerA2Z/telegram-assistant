from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger
from sqlalchemy import select, text

from app.api.accounts import router as accounts_router
from app.api.admin_users import router as admin_users_router
from app.api.auth import router as auth_router
from app.api.command_sets import router as command_sets_router
from app.api.groups import router as groups_router
from app.api.logs import router as logs_router
from app.api.playbooks import router as playbooks_router
from app.api.system_settings import router as system_settings_router
from app.api.tasks import router as tasks_router
from app.core.config import get_settings
from app.db.bootstrap import prepare_database
from app.db.redis import check_redis, redis
from app.db.session import async_session_factory, engine
from app.models.playbook import Playbook as PlaybookModel
from app.models.playbook import PlaybookTriggerType
from app.models.task import Task as TaskModel
from app.models.task import TaskStatus
from app.workers.playbook_executor import playbook_executor
from app.workers.scheduler import (
    add_playbook_job,
    add_task_job,
    shutdown_scheduler,
    start_scheduler,
)
from app.workers.task_executor import task_executor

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
        loaded = 0
        for task in tasks:
            try:
                await add_task_job(task)
                loaded += 1
            except Exception as exc:
                # 隔离单条损坏的触发器配置，避免个别脏任务阻断整个服务启动。
                logger.error(f"Failed to load task {task.id} ({task.name}) into scheduler: {exc}")
        logger.info(f"Loaded {loaded}/{len(tasks)} active tasks into scheduler")


async def _load_active_playbooks():
    async with async_session_factory() as db:
        result = await db.execute(
            select(PlaybookModel).where(
                PlaybookModel.is_active == True,
                PlaybookModel.trigger_type != PlaybookTriggerType.MANUAL,
            )
        )
        playbooks = result.scalars().all()
        loaded = 0
        for pb in playbooks:
            try:
                await add_playbook_job(pb)
                loaded += 1
            except Exception as exc:
                logger.error(f"Failed to load playbook {pb.id} ({pb.code}) into scheduler: {exc}")
        logger.info(f"Loaded {loaded}/{len(playbooks)} active scheduled playbooks into scheduler")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(f"{settings.APP_NAME} starting...")
    if not settings.SKIP_STARTUP_DB_PREPARE:
        await prepare_database()
    task_executor.start_worker()
    playbook_executor.start_worker()
    start_scheduler()
    await _load_active_tasks()
    await _load_active_playbooks()
    yield
    shutdown_scheduler()
    await playbook_executor.stop_worker()
    await task_executor.stop_worker()
    await redis.close()
    await engine.dispose()
    logger.info(f"{settings.APP_NAME} shut down")


app = FastAPI(
    title=settings.APP_NAME,
    debug=settings.DEBUG,
    lifespan=lifespan,
)

cors_origins = settings.cors_origins_list
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials="*" not in cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 除 /api/auth/login 与 /health 外，所有业务路由均通过 get_current_admin_user 统一完成鉴权。
app.include_router(auth_router)
app.include_router(admin_users_router)
app.include_router(accounts_router)
app.include_router(groups_router)
app.include_router(tasks_router)
app.include_router(playbooks_router)
app.include_router(command_sets_router)
app.include_router(logs_router)
app.include_router(system_settings_router)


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
