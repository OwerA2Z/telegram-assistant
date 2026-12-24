from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_settings

settings = get_settings()

_engine_kwargs: dict = {
    "echo": settings.DEBUG,
    "pool_pre_ping": True,
}
if not settings.DATABASE_URL.startswith("sqlite"):
    _engine_kwargs["pool_size"] = 20
    _engine_kwargs["max_overflow"] = 10

engine = create_async_engine(settings.DATABASE_URL, **_engine_kwargs)

async_session_factory = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_db() -> AsyncSession:
    async with async_session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


def get_db_session_factory() -> async_sessionmaker[AsyncSession]:
    """返回轻量会话工厂（不打开 DB Session，供跨网络 I/O 端点自行管理短事务，也便于测试覆写）。"""
    return async_session_factory


def make_session_factory(db: AsyncSession) -> async_sessionmaker[AsyncSession]:
    """基于当前请求 session 所绑定的引擎创建独立会话工厂（兼顾生产 PG 与测试隔离 SQLite）。"""
    bind = getattr(db, "bind", None)
    if bind is None:
        return async_session_factory
    return async_sessionmaker(
        bind=bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )
