# 凡人修仙助手 部署文档

本文档面向单台 Linux 服务器部署「凡人修仙助手」（`telegram-assistant`），默认使用 Docker Compose。

## 1. 部署目标

部署后默认对外提供：

- 管理后台：`18080`
- 后端 API：`13000`

生产默认不对外暴露：

- PostgreSQL：容器内 `5432`
- Redis：容器内 `6379`

## 2. 服务器要求

- Linux 服务器一台
- 已安装 Docker
- 已安装 Docker Compose 插件
- 服务器能够访问 Docker Hub
- 防火墙已放行你需要开放的端口

建议最低配置：

- 2 vCPU
- 2 GB 内存
- 10 GB 可用磁盘

## 3. 上传项目

把项目上传到服务器，例如：

```bash
mkdir -p /opt/telegram-auto-sender
cd /opt/telegram-auto-sender
```

然后把当前项目文件放到该目录，最终目录应包含：

```bash
/opt/telegram-auto-sender/
├── Dockerfile
├── docker-compose.yml
├── docker-compose.prod.yml
├── .env
├── web/
└── app/
```

## 4. 准备环境变量

复制环境变量模板：

```bash
cp .env.example .env
```

至少修改这些值：

```env
SECRET_KEY=请改成长度足够的随机字符串
SESSION_ENCRYPT_KEY=请改成固定的随机字符串
TELEGRAM_API_ID=你的 Telegram API ID
TELEGRAM_API_HASH=你的 Telegram API HASH
ADMIN_USERNAME=后台管理员账号
ADMIN_PASSWORD=后台管理员密码
```

说明：

- `SECRET_KEY` 用于后台登录 Token 签名
- `SESSION_ENCRYPT_KEY` 用于加密 Telegram 登录会话，生产环境不要留空

## 5. 启动命令

生产环境建议使用：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

说明：

- `docker-compose.yml` 作为基础配置
- `docker-compose.prod.yml` 作为生产覆盖配置
- 生产覆盖会移除数据库和 Redis 的宿主机端口暴露
- 生产覆盖会去掉 `app` 的源码目录挂载，只保留会话持久化卷

## 6. 查看状态

查看容器状态：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml ps
```

查看日志：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f app web
```

## 7. 验证部署

健康检查：

```bash
curl http://127.0.0.1:13000/health
```

预期返回：

```json
{"success":true,"data":{"status":"healthy","database":"ok","redis":"ok"},"message":""}
```

后台地址：

- `http://服务器IP:18080`

API 文档：

- `http://服务器IP:13000/docs`

## 8. 常用运维命令

停止服务：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml down
```

重启服务：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml restart
```

重新构建并启动：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

查看单个服务日志：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f app
docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f web
```

## 9. 反向代理建议

如果你准备挂域名，建议在服务器前面再接一层 Nginx 或 Caddy：

- `80/443` 对外
- 反代后台到 `127.0.0.1:18080`
- 如无必要，不要直接把 `13000` 暴露给公网

更稳的做法是：

- 只开放 `80/443`
- `18080/13000` 仅本机可访问

## 10. 数据与会话持久化

当前持久化卷：

- `postgres_data`
- `redis_data`
- `sessions_data`

建议定期备份：

- PostgreSQL 数据库
- `.env`
- Docker 卷中的 `sessions_data`

如果更换服务器但不迁移 `sessions_data`，Telegram 账号通常需要重新登录。

## 11. 升级步骤

### 方式一：命令行手动升级

拉取或替换新代码后执行：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

升级后建议立即检查：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml ps
curl http://127.0.0.1:13000/health
```

### 方式二：启用网站在线一键更新（一次性引导）

完成以下一次性配置后，后续推送新版本到部署分支即可直接在管理后台「系统设置」页一键更新，无需登录服务器：

1. **启前白名单身份核验（必做）**：
   - 登录管理后台确认 `ADMIN_USERNAME`（或 `SYSTEM_UPDATE_ALLOWED_USERS` 白名单账号）归属本人且已修改默认初始密码；
   - 普通非白名单管理员无法创建、改密或停启白名单受保护账号。
2. **在 `.env` 中配置并生成 ≥24 位随机共享密钥**：
   ```env
   SYSTEM_UPDATE_ENABLED=true
   SYSTEM_UPDATE_ALLOWED_USERS=admin
   SYSTEM_UPDATE_SOCKET_PATH=/var/run/telegram-updater/updater.sock
   SYSTEM_UPDATE_TOKEN=<至少 24 位随机字符串>
   SYSTEM_UPDATE_BRANCH=main
   SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=60
   ```
3. **安装宿主机受限更新器并解除旧容器源码挂载**：
   ```bash
   chmod +x scripts/install-updater.sh
   sudo bash scripts/install-updater.sh main
   docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
   ```
   > 说明：`docker-compose.yml` 基础配置已移除源码目录挂载（开发热更新位于 `docker-compose.override.yml`，仅裸跑 `docker compose up -d` 时生效）。若旧容器仍残留 `/app/app` 或 `/app/alembic` 宿主机挂载，更新器将拒绝执行更新，须先按上述生产命令重建容器。
4. **维护排空与失败诊断**：
   - 触发更新时系统会进入维护排空，停止接纳新发信/任务/剧本，等待在途操作自然完成后再于隔离临时工作树构建新镜像；维护期跳过的定时任务不批量补发（一次性过期 `date` 任务可人工重排）；
   - 若构建阶段失败，宿主机活目录、旧容器与 `:latest` 镜像零变动并自动恢复正常调度；
   - 若切换或整站健康验收阶段异常，严禁自动 `alembic downgrade`，请在宿主机执行：
     ```bash
     cat .updater/state.json
     docker compose -f docker-compose.yml -f docker-compose.prod.yml logs --tail=100 app web
     ```

## 12. 常见问题

### 1. Docker 拉镜像失败

服务器无法访问 Docker Hub 时，可临时配置代理：

```bash
export HTTP_PROXY=http://你的代理地址
export HTTPS_PROXY=http://你的代理地址
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

当前 `docker-compose.yml` 已支持按环境变量注入构建代理，不再写死本地代理地址。

### 2. 群组校验失败，提示账号未登录或登录态失效

说明 Telegram 用户账号会话不可用，需要在后台重新登录该发送账号。

### 3. 论坛主题发送失败

当前论坛主题发送要求填写具体的主题消息链接，例如：

```text
https://t.me/群用户名/消息ID
```

如果主题不存在或不可访问，系统会直接失败，不会降级发到整个群。
