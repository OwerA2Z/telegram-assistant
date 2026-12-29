# 凡人修仙助手 部署文档

本文档面向单台 Linux 服务器及本地开发环境的「凡人修仙助手」（`telegram-assistant`）部署与升级，默认使用 Docker Compose，**无需创建 `.env` 文件即可开箱启动**。

## 1. 部署目标

部署后默认对外提供：

- 管理后台：`18080`
- 后端 API：`13000`

生产默认不对外暴露：

- PostgreSQL：容器内 `5432`（本地开发通过 `docker-compose.override.yml` 映射到 `15432`）
- Redis：容器内 `6379`（本地开发通过 `docker-compose.override.yml` 映射到 `16379`）

## 2. 服务器要求

- Linux 服务器一台（或本机 macOS / Windows Docker Desktop）
- 已安装 Docker 与 Docker Compose 插件（兼容低版本 Compose，仅使用单层 `${VAR:-default}` 语法）
- 服务器能够访问 Docker Hub（或已配置代理）
- 防火墙已放行所需端口

建议最低配置：

- 2 vCPU / 2 GB 内存 / 10 GB 可用磁盘

## 3. 上传项目

把项目放到服务器目录，例如 `/opt/telegram-auto-sender`：

```bash
mkdir -p /opt/telegram-auto-sender
cd /opt/telegram-auto-sender
```

最终目录包含：

```bash
/opt/telegram-auto-sender/
├── Dockerfile
├── docker-compose.yml
├── docker-compose.prod.yml
├── web/
└── app/
# .env 为完全可选文件，无需提前创建即可启动
```

## 4. 无 `.env` 开箱启动（推荐）

### 4.1 生产环境启动

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

说明：

- 无需预先复制 `.env`，所有基础引导与运行期配置均有安全默认值；
- 生产覆盖（`docker-compose.prod.yml`）排除 `docker-compose.override.yml`，确保容器内**零宿主机源码挂载**，且 PostgreSQL / Redis **不暴露宿主机端口**；
- 首次启动会自动在持久化卷 `sessions_data`（`/app/sessions/.secrets.json`，权限 `0600`）中原子生成强随机 `secret_key` 与 `session_encrypt_key`，容器重启不会丢失 JWT 签名密钥或 Telegram Session 解密密钥。

### 4.2 本地开发启动

```bash
docker compose up -d --build
```

本地裸跑会自动加载 `docker-compose.override.yml`，启用 `./app:/app/app`、`./alembic:/app/alembic` 开发挂载并暴露 `postgres:15432`、`redis:16379`。

### 4.3 首次登录与后台初始化配置

1. 访问管理后台 `http://服务器IP:18080`；
2. 空库首次启动默认管理员为 `admin` / `admin123`；
3. **强烈建议第一时间修改默认密码**：登录后台后，顶栏与「系统设置」页会显示醒目的默认弱密码警告横幅，前往「管理员管理」修改为强密码后横幅自动消失；
4. 前往「**系统设置**」按 5 个标签页可视化管理全部运行期配置（无需再改 `.env`）：
   - **基础与 Telegram API**：配置应用名称（即时更新标题栏与登录页）、应用时区（已加载定时任务需重启容器完全生效）、`TELEGRAM_API_ID` 与 `TELEGRAM_API_HASH`（加密落库，永不回显明文；清空后持久化为禁用态，重启不会回退读取环境变量）；
   - **限流与队列**：配置发送限流开关、三层限流上限与滑动窗口、同账号排队等待区间（即时热生效）；
   - **执行器与剧本引擎**：配置并发数、轮询间隔、FloodWait 上限、限流顺延上限、正则测试超时及租期/心跳/锁组（强制满足 `TTL/租期 >= 心跳 × 3`，在途任务按原租期快照安全完成不被误杀）；
   - **日志策略**：实时切换 `LOG_LEVEL`（`DEBUG`/`INFO`/`WARNING`/`ERROR`）与日志文件保留天数（1~365 天，目录不可写时自动降级仅 stdout）；
   - **版本与在线更新**：查看当前版本与健康状态，按需启用宿主机一键更新。

## 5. 可选 `.env` 覆盖规则（按需使用）

如果希望外部固定密钥、接入外部数据库/Redis 或启用宿主机在线更新器，可在项目根目录创建最小 `.env`（**严禁将 `.env` 放到 `./.updater/` 目录**）：

```env
# 可选：自定义外部数据库（若自定义了 POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB，必须同步更新 DATABASE_URL！）
POSTGRES_USER=my_user
POSTGRES_PASSWORD=my_strong_db_password
POSTGRES_DB=my_db
DATABASE_URL=postgresql+asyncpg://my_user:my_strong_db_password@postgres:5432/my_db

# 可选：显式固定安全密钥（环境变量始终高于持久化密钥文件，且严格保留原始字节不做 strip）
SECRET_KEY=请改成至少32位随机字符串
SESSION_ENCRYPT_KEY=请改成固定的Fernet或自定义随机字符串
```

> **注意**：若仅修改了 `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` 而未同步修改 `DATABASE_URL`，`app` 容器仍会按默认凭据连库导致启动失败，请务必成对配置。

## 6. 查看状态与验证部署

查看容器状态与日志：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml ps
docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f app web
```

健康检查：

```bash
curl http://127.0.0.1:13000/health
```

预期返回：

```json
{"success":true,"data":{"status":"healthy","database":"ok","redis":"ok"},"message":""}
```

- 后台地址：`http://服务器IP:18080`
- API 文档：`http://服务器IP:13000/docs`

## 7. 常用运维命令

```bash
# 停止服务
docker compose -f docker-compose.yml -f docker-compose.prod.yml down
# 重启服务
docker compose -f docker-compose.yml -f docker-compose.prod.yml restart
# 重新构建并启动
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
# 查看单个服务日志
docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f app
```

## 8. 反向代理建议

建议在服务器前接一层 Nginx 或 Caddy：

- 仅 `80/443` 对公网开放，反代后台到 `127.0.0.1:18080`；
- 如无必要，不要直接把 `13000` 暴露给公网。

## 9. 数据、密钥持久化与备份（重要）

当前持久化卷：

- `postgres_data`：业务数据与 `system_settings` 运行期配置
- `redis_data`：限流滑窗与分布式锁临时态
- `sessions_data`：挂载至容器内 `/app/sessions`，**包含自动生成的持久化密钥文件 `/app/sessions/.secrets.json`（权限 `0600`）**

强烈建议定期备份：

1. PostgreSQL 数据库（`postgres_data`）
2. `sessions_data` 卷（其中包含 `.secrets.json`）
3. 项目根目录的 `.env`（若存在）

> **Fail-Closed 安全保护说明**：
> - 未通过环境变量固定密钥时，系统强依赖 `/app/sessions/.secrets.json`；若该目录不可写、文件损坏或 `sessions_data` 卷丢失且数据库存在存量密文，容器将**严格停止启动（Fail-Closed）**，不会回退公开弱默认密钥，也不会对已有密文执行二次加密。
> - 恢复方式：从备份恢复 `sessions_data` 中的 `.secrets.json`，或在 `.env` 中显式填写原有的 `SECRET_KEY` / `SESSION_ENCRYPT_KEY` 后重启。

## 10. 存量含 `.env` 部署升级指南（平滑兼容）

已有 `.env` 的老部署升级到本版本时，**无需删除既有 `.env`**，升级完全平滑兼容：

1. **配置优先级**：
   - 安全密钥（`SECRET_KEY`、`SESSION_ENCRYPT_KEY`）：`显式环境变量` > `/app/sessions/.secrets.json` > 经 100% 存量密文验真的旧默认派生兼容；
   - 运行期配置（26 项 `system_settings`）：首次升级启动时仅对数据库**缺失键**按 `.env` 幂等写入初始种子；之后以数据库为准，已存在的数据库键（含后台显式清空状态）重启绝不会被 `.env` 覆写。
2. **首次淘汰公开弱默认 JWT 密钥说明**：
   - 若旧部署此前未自定义 `SECRET_KEY`（一直沿用公开默认值 `change-me-in-production`），本版本会在验证存量加密会话 100% 可解密后兼容保留原 Session 加密密钥并持久化至 `.secrets.json`，同时**自动升级生成强随机 JWT 签名密钥**；
   - 升级完成后，旧的弱签名后台登录 Token 会立即失效，**管理员重新登录一次即可**（Telegram 账号会话不受影响，无需重新登录 Telegram）。
3. **升级后精简 `.env`（可选）**：
   - 确认后台「系统设置」已同步全部运行期参数后，可按需从 `.env` 中移除已迁入数据库的普通参数；若之前显式设置了 `SECRET_KEY` / `SESSION_ENCRYPT_KEY` 或自定义了数据库/在线更新器，请继续保留对应项。

## 11. 升级步骤与按需开启网站在线一键更新

### 方式一：命令行手动升级

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
docker compose -f docker-compose.yml -f docker-compose.prod.yml ps
curl http://127.0.0.1:13000/health
```

### 方式二：按需启用网站在线一键更新（默认关闭，支持 Tag/Branch 双通道）

宿主机在线更新器控制项（`SYSTEM_UPDATE_*`）属于高敏宿主机安全边界，**默认关闭且严禁迁入数据库**。本版本引入语义化版本号（SemVer）与双更新通道：

- **`tag` 通道（默认推荐）**：仅追踪远端符合严格三段式 `vX.Y.Z` 的正式版 Git Tag（忽略 `-alpha/-beta/-rc` 等预发布标签），日常向 `main` 推送未打标提交不会触发后台可更新提示；校验目标 Tag 必须位于受信任部署分支历史中且满足严格快进，支持跨版本直跳（如 `v1.0.0 → v1.2.0`）并聚合展示版本发布说明。
- **`branch` 通道（可选兜底）**：按配置部署分支追踪最新提交，适合无 Tag 过渡期或紧急热修。

仅当需要后台一键更新时，按以下步骤做一次性引导：

1. **白名单身份核验（必做）**：
   - 登录管理后台确认 `ADMIN_USERNAME`（或 `SYSTEM_UPDATE_ALLOWED_USERS` 白名单账号）归属本人且已修改默认密码；
   - 普通非白名单管理员无法创建、改密或停启白名单受保护账号。
2. **在项目根目录创建最小 `.env`（严禁放进 `./.updater/` 目录）**：
   ```env
   SYSTEM_UPDATE_ENABLED=true
   SYSTEM_UPDATE_ALLOWED_USERS=admin
   SYSTEM_UPDATE_SOCKET_PATH=/var/run/telegram-updater/updater.sock
   SYSTEM_UPDATE_TOKEN=<至少 24 位随机字符串>
   # 默认 tag（稳定版 Git Tag 通道）；如需临时切回分支追踪可设为 branch
   SYSTEM_UPDATE_CHANNEL=tag
   SYSTEM_UPDATE_BRANCH=main
   SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS=60
   ```
   > **单一事实源说明**：`telegram-updater.service` 直接通过 `EnvironmentFile=.env` 读取 `SYSTEM_UPDATE_CHANNEL`（不硬编码 `--channel`），容器侧由 `docker-compose.yml` 同步透传，保证宿主机与容器共源配置。
3. **安装宿主机受限更新器并确认生产隔离配置**：
   ```bash
   chmod +x scripts/install-updater.sh
   sudo bash scripts/install-updater.sh main
   docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
   ```
   > 说明：`docker-compose.yml` 基础配置仅保留 `sessions_data:/app/sessions` 与 `./.updater:/var/run/telegram-updater` 两项挂载，开发热更新挂载位于 `docker-compose.override.yml`。若旧容器仍残留 `/app/app` 或 `/app/alembic` 挂载，更新器会拒绝执行更新，请用上述生产命令重建。
4. **首次从旧版在线升级与修改 `.env` 通道后的必做操作（重要）**：
   - **首次从旧版在线升级完成后**：在线更新流程只重启 `app` 与 `web` 容器，不会自动重启宿主机 `telegram-updater.service` 进程；此时新 `app` 容器在默认 `tag` 通道下会安全识别旧版更新器（标示 `legacy_branch` 并拦截未打标更新）。请在宿主机执行一次重启切入双通道协议：
     ```bash
     sudo systemctl restart telegram-updater.service
     ```
   - **修改 `.env` 中的 `SYSTEM_UPDATE_CHANNEL`（或其他环境变量）后**：**`docker compose restart` 不会更新已有容器的环境变量**！必须同时重启宿主机更新器并使用生产 Compose 重建 `app` 容器：
     ```bash
     sudo systemctl restart telegram-updater.service
     docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-deps --no-build app
     ```
     执行完毕后，刷新管理后台「系统设置 → 版本与在线更新」核对通道徽标无告警且当前版本/SHA 对齐。
5. **规范发版打 Tag 与无 Tag 平滑迁移**：
   - 当仓库尚未发布任何 `vX.Y.Z` 正式版标签，或当前运行提交领先于最新标签时，后台状态卡会安全显示 `dev+<8位SHA>` 或 `vX.Y.Z-dev+<8位SHA>` 且绝不降级；
   - 推荐使用项目内置的跨平台发版脚本在本地安全创建带发布说明的 Annotated Tag 并推送：
     ```bash
     # 先预演检查（严格零副作用，不创建标签也不推送）
     bash scripts/release.sh v1.0.0 -m "首次正式版发布：引入语义化版本号与双通道更新" --dry-run
     # 确认无误后正式发版（交互确认后二次校验 HEAD 并显式绑定提交推送，绝不 --force）
     bash scripts/release.sh v1.0.0 -m "首次正式版发布：引入语义化版本号与双通道更新"
     ```
   - 推送正式版标签后，宿主机更新器会将其隔离同步至专属引用空间 `refs/telegram-updater/remote-tags/*`（绝不删改本地 `refs/tags/*`），并在构建 `app` 镜像时自动注入 `APP_VERSION`、`APP_GIT_SHA` 与 `APP_BUILD_TIME`。
6. **维护排空与失败诊断**：
   - 触发更新时进入维护排空，停止接纳新发信/任务/剧本，待在途操作完成后于隔离临时工作树（无 `.env`）复核挂载并构建双镜像；构建失败时活目录、旧容器与 `:latest` 镜像零变动；
   - 若切换或 4 项整站健康验收异常，严禁自动 `alembic downgrade`，请排查：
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

### 2. 启动报密钥持久化错误或密钥不匹配（Fail-Closed）

- 若提示目录不可写或无可用路径：确认 `sessions_data` 卷已正确挂载到 `/app/sessions` 且容器有写权限，或在 `.env` 中显式提供 `SECRET_KEY` 与 `SESSION_ENCRYPT_KEY`；
- 若提示存量密文无法解密：说明原密钥与数据库密文不匹配（如更换环境未迁移 `sessions_data` 或修改了 `SESSION_ENCRYPT_KEY`），请恢复原 `.secrets.json` 或原环境变量后重启，系统已自动保护原密文不被二次加密。

### 3. 群组校验失败，提示账号未登录或登录态失效

说明 Telegram 用户账号会话不可用，请在后台「账号管理」重新登录该发送账号，并确认「系统设置 → 基础与 Telegram API」中已正确配置 `TELEGRAM_API_ID` 与 `TELEGRAM_API_HASH`。

### 4. 论坛主题发送失败

当前论坛主题发送要求填写具体的主题消息链接，例如 `https://t.me/群用户名/消息ID`。若主题不存在或不可访问，系统会直接失败，不会降级发到整个群。
