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

echo "=== Starting application ==="
exec "$@"
