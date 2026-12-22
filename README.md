# 凡人修仙助手

基于 Telegram 用户账号的多账号挂机与动态协同剧本助手，核心能力包括：
- 多账号标签池、自定义变量与定时错峰发送
- 账号级互斥锁（组队副本期间自动阻塞日常修炼等冲突任务）
- 交互式回复捕获与正则变量提取（支持主号开房确认并提取动态房间号后小号自动加入）
- 线性动态步骤流（协同剧本）与命令集 JSON 导入/导出

## 技术栈

| 层级 | 技术 |
|------|------|
| 后端 | FastAPI + SQLAlchemy 2.x + APScheduler + Telethon |
| 数据库 | PostgreSQL 16 + Redis 7 |
| 前端 | React 19 + TypeScript + Vite 6 + Ant Design 5 + TanStack Query |
| 部署 | Docker Compose |

## 快速启动

### 1. 配置环境变量

```bash
cp .env.example .env
# 编辑 .env 填入真实的 TELEGRAM_API_ID, TELEGRAM_API_HASH
# ADMIN_USERNAME / ADMIN_PASSWORD 仅用于首次空库启动时自动导入首个后台管理员
```

### 2. Docker Compose 一键启动

```bash
docker compose up -d
```

启动 4 个服务：
- `telegram_app` — FastAPI 后端 (13000 -> 8000)
- `telegram_web` — React 管理后台 (18080 -> 3000)
- `telegram_postgres` — PostgreSQL (15432 -> 5432)
- `telegram_redis` — Redis (16379 -> 6379)

生产部署建议使用：

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build
```

详细步骤见 [DEPLOYMENT.md](./DEPLOYMENT.md)。

首次启动时，系统会自动完成两件事：
- 自动补齐 `admin_users` 和业务表的归属字段
- 若管理员表为空，则把 `.env` 里的 `ADMIN_USERNAME / ADMIN_PASSWORD` 导入为首个后台管理员

导入完成后，后台登录以数据库中的管理员账号为准，不再把 `.env` 作为实时认证源。

### 3. 本地开发

```bash
# 后端（本地开发直跑时仍监听 8000）
pip install -r requirements.txt
cp .env.example .env
alembic upgrade head
uvicorn app.main:app --reload --port 8000

# 前端（本地开发直跑时仍监听 3000）
cd web
npm install
npm run dev
```

## 访问地址

- 管理后台: http://localhost:18080
- API 文档: http://localhost:13000/docs
- 健康检查: http://localhost:13000/health

## API 一览

| 模块 | 路径 |
|------|------|
| Accounts | `GET/POST /api/accounts` `GET/PUT/DELETE /api/accounts/{id}` `GET /api/accounts/locks` `DELETE /api/accounts/{id}/lock` |
| Login | `POST /api/accounts/{id}/send-code` `/verify-code` `/check-status` `/logout` |
| Groups | `GET/POST /api/groups` `GET/PUT/DELETE /api/groups/{id}` |
| Tasks | `GET/POST /api/tasks` `GET/PUT/DELETE /api/tasks/{id}` `POST .../pause` `/resume` |
| Playbooks | `GET/POST /api/playbooks` `POST /api/playbooks/{id}/run-now` `GET /api/playbooks/runs` |
| Command Sets | `POST /api/command-sets/import` `GET /api/command-sets/export` |
| Logs | `GET /api/logs` |

## 使用流程

1. **添加发送账号** — 账号管理 → 添加账号 → 输入 Telegram 用户手机号
2. **登录账号** — 点击"登录" → 接收验证码 → 输入验证码 → 验证通过
3. **添加群组** — 群组管理 → 添加群组 → 输入 Chat ID 或 Username
4. **创建任务** — 任务管理 → 创建任务 → 设置触发规则和消息内容
5. **查看日志** — 发送日志 → 实时查看执行结果

## 一期能力范围

- **Telegram 用户账号定时发送** — 通过 Telethon 登录用户账号，按任务配置周期发送消息
- **定时任务基础能力** — 支持 `interval / cron / date` 触发方式
- **多后台用户数据隔离** — 发送账号、群组、任务、日志均按后台用户隔离
- **发送日志与状态查看** — 可查看账号状态、任务执行结果与成功日志

## 当前不在一期范围

- 按账号单独配置 `api_id / api_hash`
- 复杂发送策略编排或多层风控策略的产品化配置

## 项目结构

```
telegram-auto-sender/
├── app/
│   ├── main.py              # FastAPI 入口
│   ├── core/config.py       # 配置管理
│   ├── db/                  # 数据库 & Redis 连接
│   ├── models/              # SQLAlchemy 模型
│   ├── schemas/             # Pydantic 模型
│   ├── api/                 # REST API 路由
│   ├── services/            # 业务逻辑层
│   ├── workers/             # 调度器 & 任务执行
│   └── utils/               # 工具
├── web/                     # React 前端
├── alembic/                 # 数据库迁移
├── docker-compose.yml
├── Dockerfile
└── .env.example
```

## 版权与许可

本项目基于 [The Unlicense](./LICENSE) 发布至公有领域（Public Domain），**没有任何使用限制**：

- 任何人均可自由复制、修改、发布、编译、商用或再分发本项目源码及编译产物，无需署名或额外授权。
- 本软件按“现状（AS IS）”提供，不附带任何明示或暗示的担保，使用者需自行承担使用风险并遵守相关法律法规与平台规则。
