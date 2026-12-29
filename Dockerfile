FROM python:3.12-slim

# 构建代理仅保留为 ARG（仅构建期 RUN 可用，绝不写入 ENV 防止凭据持久化进镜像层）
ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG APP_VERSION=unknown
ARG APP_GIT_SHA=unknown
ARG APP_BUILD_TIME=unknown

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    APP_VERSION=$APP_VERSION \
    APP_GIT_SHA=$APP_GIT_SHA \
    APP_BUILD_TIME=$APP_BUILD_TIME

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev curl && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# CR-10：显式复制运行时代码，物理杜绝 .env / .git / .updater 等文件进入镜像
COPY app /app/app
COPY alembic /app/alembic
COPY alembic.ini /app/alembic.ini
COPY docker-entrypoint.sh /app/docker-entrypoint.sh

RUN mkdir -p /app/logs /app/sessions && chmod +x /app/docker-entrypoint.sh

EXPOSE 8000

ENTRYPOINT ["/app/docker-entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
