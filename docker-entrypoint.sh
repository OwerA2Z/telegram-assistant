#!/bin/sh
set -e

echo "=== Auto-creating database tables ==="
python -c "
from app.db.bootstrap import prepare_database
import asyncio

async def init():
    await prepare_database()

asyncio.run(init())
print('Database tables ready')
"

echo "=== Running database migrations ==="
alembic upgrade head
echo "Migrations applied"

# 入口脚本已完成数据库初始化与迁移，通知应用进程跳过重复 prepare_database。
export SKIP_STARTUP_DB_PREPARE=true

echo "=== Starting application ==="
exec "$@"
