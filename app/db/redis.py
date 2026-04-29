from redis.asyncio import Redis as AsyncRedis

from app.core.config import get_settings

settings = get_settings()

redis: AsyncRedis = AsyncRedis.from_url(
    settings.REDIS_URL,
    encoding="utf-8",
    decode_responses=True,
)


async def get_redis() -> AsyncRedis:
    return redis


async def check_redis() -> bool:
    try:
        await redis.ping()
        return True
    except Exception:
        return False
