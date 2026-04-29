# Telegram Assistant

一个面向 Telegram 的自动化发送与 Bot 管理后台，支持多后台用户隔离、定时发送、群组管理、Bot 自动回复和发送日志审计。

## 功能概览

- Telegram 用户账号登录与状态检测
- Telegram 群组 / 频道 / 论坛主题管理
- 定时任务发送，支持单条或多条消息顺序发送
- 发送间隔与随机延迟配置
- 多后台用户数据隔离
- 多 Bot 账号独立托管与自动回复
- 发送日志查看
- 账号密钥审计日志

## 技术栈

| 层级 | 技术 |
|------|------|
| 后端 | FastAPI、SQLAlchemy 2.x、APScheduler、Telethon、aiogram |
| 数据库 | PostgreSQL 16、Redis 7 |
| 前端 | React 19、TypeScript、Vite 6、Ant Design 5、TanStack Query |
| 部署 | Docker Compose |

## 界面能力

- `账号管理`：维护 Telegram 用户发送账号和 Bot 账号
- `群组管理`：维护发送目标群组、频道、论坛主题
- `任务管理`：配置一次性、周期性、Cron 任务
- `发送日志`：查看每次任务发送结果
- `Bot 回复规则`：配置每个后台用户名下 Bot 的自动回复规则
- `密钥审计日志`：记录账号密钥更新行为，不保存明文密钥
- `管理员管理`：维护后台管理员

## 项目结构

```text
telegram-assistant/
├── app/                     # FastAPI 后端
│   ├── api/                 # API 路由
│   ├── core/                # 配置与安全
│   ├── db/                  # 数据库与 Redis
│   ├── models/              # SQLAlchemy 模型
│   ├── schemas/             # Pydantic 模型
│   ├── services/            # 业务逻辑
│   ├── workers/             # 调度器与轮询任务
│   └── utils/               # 通用工具
├── web/                     # React 管理后台
├── alembic/                 # 数据库迁移
├── docker-compose.yml
├── docker-compose.prod.yml
├── DEPLOYMENT.md
└── .env.example
```

## 快速开始

### 1. 准备环境变量

```bash
cp .env.example .env
```

首次部署至少建议配置：

```env
SECRET_KEY=请替换为随机字符串
SESSION_ENCRYPT_KEY=请替换为固定随机字符串
ADMIN_USERNAME=admin
ADMIN_PASSWORD=请替换为强密码
```

说明：

- 管理员账号会在空库首次启动时自动导入数据库
- Telegram 用户账号 API ID / API HASH、Bot Token 也可以在后台中分别录入
- 历史版本遗留的全局 Telegram 配置会在启动时自动迁移到数据库

### 2. Docker 启动

```bash
docker compose up -d --build
```

默认服务端口：

- 管理后台：`18080`
- 后端 API：`13000`
- PostgreSQL：`15432`
- Redis：`16379`

### 3. 访问地址

- 管理后台：[http://localhost:18080](http://localhost:18080)
- API 文档：[http://localhost:13000/docs](http://localhost:13000/docs)
- 健康检查：[http://localhost:13000/health](http://localhost:13000/health)

## 本地开发

### 后端

```bash
pip install -r requirements.txt
cp .env.example .env
alembic upgrade head
uvicorn app.main:app --reload --port 8000
```

### 前端

```bash
cd web
npm install
npm run dev
```

本地开发默认端口：

- 前端：`3000`
- 后端：`8000`

## 典型使用流程

1. 进入后台并登录管理员账号
2. 在 `账号管理` 中添加 Telegram 用户发送账号或 Bot 账号
3. 对 Telegram 用户发送账号执行登录、验证码验证和状态检查
4. 在 `群组管理` 中添加目标群组、频道或论坛主题
5. 在 `任务管理` 中配置发送任务、消息列表、发送间隔和随机延迟
6. 在 `发送日志` 中查看任务执行结果
7. 在 `密钥审计日志` 中查看账号密钥更新记录

## 主要 API

| 模块 | 路径 |
|------|------|
| Auth | `POST /api/auth/login` |
| Accounts | `GET/POST /api/accounts` |
| Account Profile | `PUT /api/accounts/{id}/profile` |
| Account Secrets | `PUT /api/accounts/{id}/secrets` |
| Account Secret Audits | `GET /api/accounts/secret-audit-logs` |
| Groups | `GET/POST /api/groups` |
| Tasks | `GET/POST /api/tasks` |
| Logs | `GET /api/logs` |
| Bot Replies | `GET/POST /api/bot-replies` |
| Admin Users | `GET/POST /api/admin-users` |

## 安全说明

- `.env` 不应提交到代码仓库
- `api_hash`、`bot_token` 等敏感字段会加密存储到数据库
- 接口不会返回明文敏感字段
- 密钥更新有独立审计日志
- 多后台用户之间的数据按 `owner_user_id` 隔离

## 部署

生产部署说明见 [DEPLOYMENT.md](./DEPLOYMENT.md)。

生产环境建议：

- 使用 `docker-compose.yml + docker-compose.prod.yml`
- 只对外开放反向代理端口
- 不直接暴露数据库和 Redis
- 定期备份 PostgreSQL、会话数据和环境配置

## 注意事项

- Telegram 论坛主题发送需要填写具体主题消息链接
- 如果主题不存在或不可访问，系统会直接失败，不会自动降级到整个群
- 如果迁移旧版本数据，首次启动后建议检查账号、Bot 和管理员是否已正确入库

## 许可证

如需开源发布，建议在仓库根目录补充 `LICENSE` 文件后再公开。
