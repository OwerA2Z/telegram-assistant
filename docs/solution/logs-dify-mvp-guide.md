# 发送日志（`/logs`）接入 Dify Workflow AI 失败诊断 MVP — 配置与联调指南

> 本文档面向本地验证与线上低成本试运行：指导你通过**外挂旁路**方式将 `telegram-assistant` 的发送日志（`/logs`）模块接入 Dify Workflow，实现只读结构化排障分析（零数据库变更、不侵入发信与调度主链路、出网前强制全链路脱敏）。

---

## 1. 本地 Docker 最小启动步骤

### 1.1 启动本地 Dify（官方 Docker Compose）

建议将 Dify 独立部署在与 `telegram-assistant` 分离的目录中（避免共享数据库或污染主仓配置）：

```bash
# 1. 拉取 Dify 官方仓库（建议固定正式版本 Tag，例如 1.x）
git clone https://github.com/langgenius/dify.git
cd dify/docker

# 2. 复制默认环境变量
cp .env.example .env

# 3. 若宿主机 80/443 端口已被占用，可在 .env 中调整 Dify Nginx 映射端口，例如：
#    EXPOSE_NGINX_PORT=18088
#    EXPOSE_NGINX_SSL_PORT=18443

# 4. 启动 Dify（首次启动会拉取镜像并初始化 DB/Redis/API/Web）
docker compose up -d

# 5. 确认容器健康运行
docker compose ps
```

打开浏览器访问 `http://localhost`（若修改了 `EXPOSE_NGINX_PORT=18088`，则访问 `http://localhost:18088`），初始化管理员账号，并在 **设置 -> 模型供应商** 中配置可用的大语言模型（推荐支持 JSON 遵循能力较好的模型，如 DeepSeek / Qwen / GPT-4o-mini / Claude / Gemini）。

### 1.2 在 `telegram-assistant` 中启用旁路配置

#### 方式一（推荐 / 首选）：后台「系统设置 → AI 诊断接入」可视化配置（零重启即时生效）

直接登录后台，前往 **系统设置（`/system-settings?tab=ai-diagnosis`）→「AI 诊断接入」**（或从 `/logs` AI 诊断抽屉点击「前往系统设置配置」直达）：

1. 填写 **Dify API Base URL**（自动去尾斜杠并补齐 `/v1`，内置防 SSRF 护栏，放行 Dify Cloud 与本机/Docker 地址）：
   - Dify Cloud：`https://api.dify.ai/v1`
   - 容器访问宿主机 Dify：`http://host.docker.internal:18088/v1`
   - 本机非容器运行 uvicorn：`http://127.0.0.1:18088/v1`
   - 同 Docker Bridge 网络服务名：`http://dify-nginx:80/v1`
2. 填写 **Dify Workflow App API Key**（服务端使用 Fernet 加密存入 `system_settings` 表，页面仅回显脱敏掩码，留空保存可保留原密钥，支持显式清空或从 `.env` 恢复）。
3. 按需调整单次超时（5~120 秒，默认 45）、最大日志条数（1~100，默认 30）与脱敏字符预算（4000~60000，默认 24000）。
4. 点击 **「测试连通性」** 验证网络与 API Key 鉴权（只读探测 `GET /parameters`，零 LLM Token 消耗），点击 **「保存 AI 诊断设置」** 并拨动顶部 **「启用 AI 日志诊断」** 总开关即可**零重启即时生效**。

**一键关闭 / 回滚**：在「系统设置 → AI 诊断接入」拨动顶部开关关闭即可秒级停用，原有发送日志与核心调度 100% 不受影响。

#### 方式二（备选 / 初始默认兜底）：通过 `.env` 环境变量配置

在未在后台「系统设置 → AI 诊断接入」保存过配置前，系统会自动读取项目根目录 `.env` 中的 `DIFY_*` 作为默认兜底（一旦在后台保存，则以数据库运行时配置为准）：

```dotenv
# ── Dify Workflow 发送日志 AI 失败诊断（外挂旁路，后台未保存时的默认兜底） ──
DIFY_ENABLED=true

# 场景 A：telegram-assistant 运行在 Docker 容器中，Dify 暴露在宿主机 18088 端口
DIFY_BASE_URL=http://host.docker.internal:18088/v1

# 场景 B：本地非容器直接运行 uvicorn，Dify 在本机 18088 端口
# DIFY_BASE_URL=http://127.0.0.1:18088/v1

# 从 Dify Workflow 应用 ->「访问 API」页面生成的 App API Key（以 app- 开头）
DIFY_API_KEY=app-xxxxxxxxxxxxxxxxxxxxxxxx

# 单次诊断超时（秒，范围 5~120，默认 45；前端与 Nginx 已对齐 130s）
DIFY_TIMEOUT_SECONDS=45

# 单次纳入分析的最大日志条数（1~100，默认 30）与脱敏后最大字符预算（4000~60000，默认 24000）
DIFY_MAX_LOGS=30
DIFY_MAX_CHARS=24000
```

> **Linux 宿主机注意**：Linux Docker 引擎若需在容器内访问 `host.docker.internal`，可在 `docker-compose.override.yml` 的 `app` 服务下添加 `extra_hosts: ["host.docker.internal:host-gateway"]`，或直接让两个 Compose 接入同一个外置 Docker Bridge 网络并用容器服务名访问（例如 `http://dify-nginx:80/v1`）。

若仅通过 `.env` 方式配置，修改 `.env` 后需**重建** `app` 容器以刷新环境变量（`docker compose restart` 不会重载 `.env`）：

```bash
docker compose up -d --force-recreate app
```

---

## 2. Dify Workflow 应用搭建步骤

### 2.1 创建 Workflow 应用

1. 登录 Dify 控制台 -> **工作室** -> **创建空白应用** -> 选择 **Workflow（工作流）**，命名为 `TG发送日志失败诊断`。
2. 编排最小 3 节点拓扑：`开始（Start）` -> `LLM` -> `结束（End）`。

### 2.2 `开始（Start）` 节点输入变量定义

必须严格使用以下 3 个变量名（与后端 `app/services/dify_client.py` 契约一致）：

| 变量名 | 类型 | 是否必填 | 说明 |
| --- | --- | --- | --- |
| `logs_payload` | `Paragraph`（段落） | 是 | 后端已完成账号/群组代号化及敏感信息脱敏后的紧凑 JSON 字符串（含 `logs`、`tasks`、`playbook_runs`） |
| `scope_summary` | `String`（文本） | 否 | 诊断范围摘要（勾选模式/筛选模式、纳入条数、失败条数、是否裁剪） |
| `user_question` | `String`（文本） | 否 | 管理员在侧边抽屉填写的可选排障侧重点（≤300 字，已脱敏） |

### 2.3 `LLM` 节点 Prompt 模板

- **Temperature**：建议设为 `0.1 ~ 0.2`，降低结构化 JSON 漂移。
- **JSON Mode / Structured Output**：若所用模型供应商支持 JSON 输出模式，建议开启（后端同时也内置了围栏剥离与宽松字段归一容错）。

#### System Prompt

```text
你是 Telegram 自动化定时发送与协同剧本系统的只读运维排障专家。
你会收到经过敏感信息脱敏和账号/群组代号化处理的发送日志 JSON（logs_payload）、诊断范围摘要（scope_summary）以及管理员的可选问题（user_question）。

请严格遵守以下规则：
1. 只基于输入日志与任务/剧本摘要进行分析，严禁编造输入中不存在的日志 ID、账号状态、任务配置或报错信息。
2. 你仅输出只读排障建议，不得建议或假定系统会自动修改配置、删除日志或重试任务。
3. 必须且只能输出一个合法 JSON 对象（不要输出额外寒暄或解释文字），严格包含以下 5 个顶层字段：
{
  "summary": "1~3 句概括核心异常现象、影响范围与主因",
  "root_cause_categories": [
    {
      "category": "英文下划线分类码，例如 account_auth_or_risk / bot_reply_or_regex_mismatch / rate_limit_or_flood_wait / group_permission_denied / playbook_step_error / network_or_timeout / unknown",
      "label": "简明中文根因类别名称",
      "confidence": "high | medium | low",
      "evidence_log_ids": [101, 102],
      "explanation": "结合日志字段说明判定依据"
    }
  ],
  "suspected_triggers": [
    {
      "target": "疑似触发点对象（如任务名、协同剧本、账号#id 或群组#id）",
      "check_item": "需要管理员人工核对的具体配置项或运行状态",
      "evidence_log_ids": [101]
    }
  ],
  "actionable_suggestions": [
    {
      "priority": "P0 | P1 | P2",
      "action": "具体可执行的排查或修复动作",
      "expected_effect": "执行后的预期验证效果"
    }
  ],
  "uncertainties": [
    "当前日志缺少哪些外部上下文，或哪些判断仍需人工复核"
  ]
}
4. evidence_log_ids 必须严格引用 logs_payload.logs 中真实存在的整型 id。
5. 若信息不足以确定根因，请将 confidence 标为 low 并在 uncertainties 中明确说明。
```

#### User Prompt

```text
【诊断范围摘要】
{{#start.scope_summary#}}

【管理员补充关注问题】
{{#start.user_question#}}

【脱敏发送日志与任务/剧本上下文 JSON】
{{#start.logs_payload#}}

请严格输出符合约定 Schema 的纯 JSON 诊断结果。
```

### 2.4 `结束（End）` 节点输出配置与发布

1. 在 `结束（End）` 节点新增输出变量：
   - 变量名：`result`（后端同时兼容 `json_output` / `output` / `text` / `answer` 或原生 5 字段直出）
   - 变量值：选择 `LLM` 节点的 `text` 输出
2. 点击右上角 **发布**（Publish）生效；
3. 进入左侧 **访问 API** 页面，点击 **API 密钥** -> **创建密钥**，复制 `app-...` 填入后台 **系统设置 → AI 诊断接入** 中的 Dify API Key（或在 `.env` 中配置 `DIFY_API_KEY` 作为初始默认兜底）。

---

## 3. 可直接粘贴测试的 3 组典型发送日志样例

在 Dify Workflow 编排界面点击 **运行（Run）**，即可直接粘贴以下脱敏样例测试 Prompt 效果与 JSON 输出稳定性。

### 样例 1：账号断连 / 风控暂停导致发送失败

- `scope_summary`: `模式：当前筛选条件（默认收敛失败日志）；过滤：task_id=12；纳入 2 条（其中失败 2 条），字符数 680/24000`
- `user_question`: `为什么连续两次定时发送都直接失败？`
- `logs_payload`:

```json
{"logs":[{"id":201,"status":"failed","executed_at":"2026-12-30T01:10:02+08:00","execution_time_ms":128.4,"task_id":12,"playbook_run_id":null,"account":{"alias":"账号#3","status":"logged_out","is_active":true,"risk_paused":true,"risk_paused_reason":"触发人工自证关键词暂停"},"group":{"alias":"群组#5","can_send":true,"is_active":true},"message_content":".闭关修炼","bot_reply_text":null,"extracted_vars":null,"error_message":"Account is risk_paused or Telegram session unauthorized (AuthKeyUnregisteredError)"},{"id":202,"status":"failed","executed_at":"2026-12-30T01:40:02+08:00","execution_time_ms":95.1,"task_id":12,"playbook_run_id":null,"account":{"alias":"账号#3","status":"logged_out","is_active":true,"risk_paused":true,"risk_paused_reason":"触发人工自证关键词暂停"},"group":{"alias":"群组#5","can_send":true,"is_active":true},"message_content":".闭关修炼","bot_reply_text":null,"extracted_vars":null,"error_message":"Account session invalid: please re-login in Accounts page"}],"tasks":[{"id":12,"name":"每日闭关","task_set_name":"修仙日常","trigger_type":"interval","send_strategy":"fixed","capture_reply":true,"bot_identifier":"hantianzun*_bot","pause_keywords":"自证,验证码","status":"active","max_retries":3,"retry_count":2}],"playbook_runs":[]}
```

### 样例 2：协同剧本 Bot 回复正则提取失败

- `scope_summary`: `模式：当前筛选条件（默认收敛失败日志）；过滤：playbook_run_id=88；纳入 2 条（其中失败 2 条），字符数 840/24000`
- `user_question`: `消息其实发过去了，为什么剧本还是失败？`
- `logs_payload`:

```json
{"logs":[{"id":301,"status":"failed","executed_at":"2026-12-30T02:05:11+08:00","execution_time_ms":6420.0,"task_id":null,"playbook_run_id":88,"account":{"alias":"账号#1","status":"active","is_active":true,"risk_paused":false,"risk_paused_reason":null},"group":{"alias":"群组#2","can_send":true,"is_active":true},"message_content":".查看灵石","bot_reply_text":"道友当前【灵石余额】：12,580 枚（境界：元婴初期）","extracted_vars":{},"error_message":"Regex extract failed: required variable 'spirit_stones' not matched in bot reply"},{"id":302,"status":"failed","executed_at":"2026-12-30T02:06:15+08:00","execution_time_ms":5910.2,"task_id":null,"playbook_run_id":88,"account":{"alias":"账号#1","status":"active","is_active":true,"risk_paused":false,"risk_paused_reason":null},"group":{"alias":"群组#2","can_send":true,"is_active":true},"message_content":".查看灵石","bot_reply_text":"道友当前【灵石余额】：12,580 枚（境界：元婴初期）","extracted_vars":{},"error_message":"Regex extract failed: required variable 'spirit_stones' not matched in bot reply"}],"tasks":[],"playbook_runs":[{"id":88,"playbook_id":7,"playbook_code":"cangkun-dongfu","playbook_name":"苍坤洞府协同","bot_identifier":"hantianzun*_bot","status":"failed","current_step_index":2,"trigger_source":"scheduled","error_message":"Step 2 regex extract returned empty for spirit_stones"}]}
```

### 样例 3：群限流顺延达上限与 Telegram `FloodWait` 报错

- `scope_summary`: `模式：用户勾选精确日志；过滤：无额外维度过滤；纳入 2 条（其中失败 2 条），字符数 760/24000`
- `user_question`: `频繁触发限流，应该怎么调整参数？`
- `logs_payload`:

```json
{"logs":[{"id":401,"status":"failed","executed_at":"2026-12-30T03:00:05+08:00","execution_time_ms":1820.5,"task_id":19,"playbook_run_id":null,"account":{"alias":"账号#4","status":"active","is_active":true,"risk_paused":false,"risk_paused_reason":null},"group":{"alias":"群组#9","can_send":true,"is_active":true},"message_content":".宗门签到","bot_reply_text":null,"extracted_vars":null,"error_message":"FloodWaitError: A wait of 145 seconds is required (exceeds FLOOD_WAIT_MAX_SLEEP_SECONDS=60)"},{"id":402,"status":"failed","executed_at":"2026-12-30T03:01:08+08:00","execution_time_ms":42.0,"task_id":20,"playbook_run_id":null,"account":{"alias":"账号#4","status":"active","is_active":true,"risk_paused":false,"risk_paused_reason":null},"group":{"alias":"群组#9","can_send":true,"is_active":true},"message_content":".领取俸禄","bot_reply_text":null,"extracted_vars":null,"error_message":"Rate limit deferral exceeded RATE_LIMIT_MAX_DEFERRALS=6 for group scope"}],"tasks":[{"id":19,"name":"宗门签到","task_set_name":"修仙日常","trigger_type":"cron","send_strategy":"all","capture_reply":false,"bot_identifier":null,"pause_keywords":null,"status":"active","max_retries":3,"retry_count":3},{"id":20,"name":"领取俸禄","task_set_name":"修仙日常","trigger_type":"cron","send_strategy":"all","capture_reply":false,"bot_identifier":null,"pause_keywords":null,"status":"active","max_retries":3,"retry_count":1}],"playbook_runs":[]}
```

---

## 4. 端到端联调与验证清单（上线前检查）

完成 Dify 启动与后台「系统设置 → AI 诊断接入」（或 `.env` 默认兜底）配置后，在 `telegram-assistant` 后台进入 **发送日志（`/logs`）** 逐项验证：

| 检查项 | 操作步骤 | 验收预期 | 结果 |
| --- | --- | --- | --- |
| **1. 未启用态降级与直达引导** | 保持未启用态，打开 `/logs` 点击「AI 失败诊断」 | Drawer 展示「AI 辅助诊断，仅供参考」横幅与「前往系统设置配置」直达按钮，发起按钮禁用，原有日志列表/筛选/删除完全正常 | [ ] |
| **2. 后台配置、连通性测试与一键启停** | 在 `/system-settings?tab=ai-diagnosis` 填入 Base URL 与 API Key，点击「测试连通性」、保存并拨动顶部开关 | 连通性测试返回通过与耗时；保存后 API Key 仅展示脱敏掩码；拨动顶部开关零重启即时生效 | [ ] |
| **3. 诊断准确度（3 类场景）** | 启用 AI 诊断，分别针对发送失败、正则提取失败、限流失败日志触发诊断 | 5 段结构化卡片准确归纳根因、`evidence_log_ids` 真实存在、给出可操作排查步骤与不确定项提示 | [ ] |
| **4. JSON 输出稳定性** | 对同组失败日志连续触发 5 次诊断 | 5/5 次均返回 `status=ok` 且正常渲染 5 段结构化卡片（或极少数非标输出自动被后端围栏/大括号容错修复） | [ ] |
| **5. 单次响应耗时** | 记录 5 次诊断在 Drawer 中展示的 `耗时` 标签与后端日志 `elapsed_ms` | 常规模型下响应耗时满足预期（建议 `< 30s`，不超过 `DIFY_TIMEOUT_SECONDS` 且远低于前端/Nginx `130s`） | [ ] |
| **6. 脱敏核查** | 查看 Dify 控制台 ->「日志与标注」中该 Workflow 实际收到的 `logs_payload` | 账号显示为 `账号#<id>`、群组显示为 `群组#<id>`，无手机号、无真人 `@username`、无 `chat_id`/邀请链接/Token/密钥、`snapshot_json` | [ ] |
| **7. 错误 Key / 断网 / 超时降级** | 分别配置错误 API Key、停止 Dify 容器、或临时调小超时为 5 秒 | 页面不报 500 崩溃，Drawer 清晰展示对应降级原因标签（`Dify 接口异常`/`网络不可达`/`请求超时`），原有发送日志与调度 100% 正常运行 | [ ] |
| **8. 轮询暂停与恢复** | 打开 Drawer 后打开浏览器 DevTools Network 观察 >6 秒，关闭 Drawer 后再观察 >6 秒 | Drawer 打开期间零 `/api/logs` 自动刷新请求；关闭后恢复每 5 秒刷新 | [ ] |
