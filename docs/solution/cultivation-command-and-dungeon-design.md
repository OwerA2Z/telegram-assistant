# 多账号动态命令集与协同剧本基础引擎方案（V2）

> 适用项目：`telegram-assistant`（FastAPI + SQLAlchemy 2.x + Telethon + APScheduler + Redis + React）  
> 协作定位：**平台提供与具体游戏解耦的多账号调度、互斥锁、回复解析与动态步骤流基础引擎；用户侧通过动态配置或 JSON 命令集自由定义日常挂机、双人互动与组队副本，零代码扩展玩法。**

---

## 1. 设计目标与分工边界

### 1.1 为什么采用「多账号 + 动态配置」
聊天修仙类游戏（如凡人修仙 `xiuxian_game_commands.md`）命令体系庞大、玩法持续演进：
- **高频日常**：`.闭关修炼`、`.宗门点卯`、`.宗门传功`、`.每日问安`、`.掌天瓶 凝液`、`.显灵`、`.收割香火` 等，往往需要批量覆盖多个小号并错峰发送；
- **多账号协同**：既有常规四段式副本（`.开启XXX` → 提取动态 `room_id` → 小号 `.加入XXX {{room_id}}` → `.进入XXX` → 结算解锁），也有带额外步骤的副本（如端午投粽、多幕 `.XXX抉择`）、双人互动（`.闭关双修` → `.我愿意`）等；
- **状态互斥**：副本/特殊活动期间，参与账号不能穿插执行 `.闭关修炼`、`.深度闭关`、`.静思悟道` 等互斥任务。

因此平台侧**不写死任何具体副本字段或游戏业务规则**，而是提供 5 项通用基础能力 + 1 套标准的 **Command Set JSON 导入/导出协议**：

| 责任方 | 职责范围 |
| --- | --- |
| **平台基础支持（本项目改造）** | 多账号标签池与自定义变量、多账号错峰任务分发、账号级互斥占用锁、Bot 回复捕获与正则变量提取、线性动态步骤流引擎（Playbook）、群限流顺延、命令集 JSON 校验与导入导出 |
| **用户命令集（动态配置/JSON）** | 维护具体游戏的日常命令清单、副本/互动步骤流、提取正则、成功/失败关键词、账号标签分配 |

### 1.2 核心工程红线（与现有仓库架构一致）
1. **向后兼容**：保留现有单账号 `Task`、`TaskQueueItem` 与 API 响应格式 `{success, data, message}`。
2. **短事务 + 租约自愈**：延续 [task_executor.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/workers/task_executor.py) 规范，严禁跨 `asyncio.sleep` 和 Telethon 网络 I/O 持有数据库 Session；所有账号锁与剧本运行实例必须带心跳与超时 TTL，崩溃重启自动恢复，绝不永久锁死账号。
3. **短连接增量轮询**：复用单批次 `TelethonSendSession` 做 `min_id` 短周期轮询捕获 Bot 回复，不引入高内存/易冲突的多账号常驻长连接。
4. **反挂机合规红线**：严禁自动识别、计算或提交 `.自证` 等任何反挂机验证码；命中验证关键词时仅暂停对应账号任务/中止剧本并高亮告警，交由人工处理。

---

## 2. 总体架构

```mermaid
flowchart TD
    CS["用户命令集 JSON / 前端动态配置"] --> IMP["校验与导入服务（Tasks + Playbooks）"]
    IMP --> DB["PostgreSQL 事实源"]

    SCH["APScheduler 定时触发 / 手动触发"] --> T["日常任务 Task（单账号 / 多账号标签池）"]
    SCH --> P["协同剧本 Playbook（多角色动态步骤流）"]

    T --> SEL1["AccountSelector 解析账号 + 错峰偏移"]
    SEL1 --> CHK{"互斥锁检查 & 重复入队去重"}
    CHK -- "被锁 / 已在队列" --> SKIP["跳过入队"]
    CHK -- "可入队" --> Q["TaskQueueItem 持久化队列"]

    P --> SEL2["AccountSelector 按角色解析账号池"]
    SEL2 --> RUN["创建 PlaybookRun 快照实例"]
    RUN --> PE["PlaybookExecutor 步骤流执行器"]
    PE --> LOCK["AccountExclusiveLock 全员原子加锁"]

    LOCK -. "入队拦截 + 出队拦截" .-> Q
    LOCK -. "入队拦截" .-> CHK

    Q --> TE["TaskExecutor 单账号消费器"]
    TE --> RL["RateLimiter 三级限流（群限流自动顺延）"]
    PE --> RL
    RL --> ME["MessageEngine（发送 + 回复捕获 + 正则提取 + 变量渲染）"]
    ME --> TG["Telegram 群组 / 论坛 Topic"]
```

---

## 3. 五大基础能力详细设计

### 3.1 能力一：多账号标签池与自定义变量（`Account` 扩展）

#### 数据模型扩展（`accounts` 表新增列）
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `tags_json` | `Text NOT NULL DEFAULT '[]'` | 账号标签列表，如 `["大号", "元婴", "黄枫谷", "虚天殿队"]` |
| `custom_vars_json` | `Text NOT NULL DEFAULT '{}'` | 账号级自定义变量，如 `{"dao_name": "韩立", "pet": "噬金虫", "weapon": "青竹蜂云剑"}` |

> **价值**：同一条命令模板如 `.灵兽巡游 {{account.pet}}` 或 `.抚摸法宝 {{account.weapon}}`，绑定到多个小号时会自动按各自变量渲染，无需为每个小号单独写命令。

#### 统一账号选择器（`AccountSelector` 结构）
日常任务和协同剧本的角色槽位共用同一套选择器协议：
```json
{
  "mode": "by_tags",
  "account_ids": [],
  "required_tags": ["小号", "元婴"],
  "exclude_tags": ["休眠"],
  "only_active": true,
  "only_idle": true,
  "limit": 4
}
```
- `mode = "explicit"`：使用 `account_ids` 指定的具体账号（保持有序）；
- `mode = "by_tags"`：按 `required_tags`（全包含）与 `exclude_tags`（排除）动态筛选归属当前管理员的账号；
- `only_idle = true`：动态跳过当前被 `account_exclusive_locks` 占用的账号（适合候选小号池自动补位）；
- `limit`：`null` 表示全部命中账号，正整数表示最多选取前 N 个（可结合 `selection_order`: `id_asc` / `random`）。

---

### 3.2 能力二：多账号日常任务、错峰与限流顺延（`Task` / `TaskQueueItem` 升级）

#### `tasks` 表新增列（向后兼容旧单账号任务）
| 字段 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `account_selector_json` | `Text` | `NULL` | 可选多账号选择器；为空时沿用旧 `account_id` 单账号模式 |
| `stagger_min_seconds` | `Float` | `0.0` | 多账号批量入队时，相邻账号间的最小错峰偏移 |
| `stagger_max_seconds` | `Float` | `0.0` | 多账号批量入队时，相邻账号间的最大错峰偏移 |
| `conflict_policy` | `String(30)` | `'block_when_busy'` | `block_when_busy`（账号被互斥锁占用时跳过/暂停） / `ignore_busy` |
| `skip_duplicate_enqueue` | `Boolean` | `True` | 若同 `(task_id, account_id)` 在队列中已有未完成记录则跳过入队 |
| `daily_window_start` | `String(5)` | `NULL` | 可选每日允许开始时间（如 `"07:30"`，按配置时区判断） |
| `daily_window_end` | `String(5)` | `NULL` | 可选每日允许结束时间（如 `"23:30"`） |
| `capture_reply` | `Boolean` | `False` | 日常任务是否也捕获 Bot 回复并写入发送日志 |
| `bot_identifier` | `String(120)` | `NULL` | 开启 `capture_reply` 时的目标游戏 Bot `@username` 或数字 ID |
| `pause_keywords` | `Text` | `NULL` | 捕获回复命中异常/验证关键词时自动暂停任务并告警 |

#### 关键执行行为升级
1. **多账号错峰入队**：`scheduler.py` 触发 `Task` 时，通过 `AccountSelector` 解析出目标账号列表 `[a1, a2, a3...]`；逐个检查去重和互斥锁，第 `i` 个账号的 `TaskQueueItem.available_at` 累加 `random(stagger_min, stagger_max)`（`status = DELAYED`），彻底避免多小号同一秒扎堆发消息。
2. **`send_strategy` 真正落地**：支持 `all`（兼容现有顺序全发）、`random`（从 `TaskMessage` 列表随机抽 1 条发送）、`round_robin`（按账号轮换发送）。
3. **群级/全局限流自动顺延**：`task_queue_items` 增加 `conflict_policy` 与 `rate_limit_deferrals` 字段；当 [rate_limiter.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/workers/rate_limiter.py) 返回群级或全局限流时，不再直接标为 `FAILED`，而是重排为 `DELAYED`（延后 5–15 秒，上限 6 次），避免 5 个小号同群活动时因限流被误判为任务连续失败。

---

### 3.3 能力三：账号级互斥占用锁（`account_exclusive_locks`）

#### 数据表：`account_exclusive_locks`
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `Integer PK` | 主键 |
| `account_id` | `Integer UNIQUE FK(accounts.id, CASCADE)` | 全局唯一，天然防两个剧本同时抢占同一账号 |
| `owner_user_id` | `Integer FK(admin_users.id)` | 归属管理员 |
| `lock_mode` | `String(30)` | 占用模式（如 `playbook` / `dungeon`） |
| `holder_type` | `String(30)` | `playbook_run` |
| `holder_id` | `Integer` | 对应的 `playbook_runs.id` |
| `lock_token` | `String(100)` | 释放/续租校验令牌，防误删 |
| `acquired_at` | `DateTime(tz)` | 加锁时间 |
| `expires_at` | `DateTime(tz) INDEX` | 兜底过期时间，过期即自动失效 |

#### 加锁、拦截与释放规则
1. **原子加锁**：单事务内先清理 `expires_at <= now()` 的过期锁，再按 `account_id` 升序插入锁记录（防死锁）；任意账号被有效锁占用则整批回滚。
2. **排空在途发信**：加锁后短轮询等待参与账号正在执行的 `TaskQueueItem(RUNNING)` 完成（上限 15 秒），避免刚发完 `.闭关修炼` 1 秒就紧接着发副本指令。
3. **双层互斥拦截**：
   - **入队层**：`scheduler._execute_task` 发现账号存在未过期锁且 `conflict_policy == 'block_when_busy'` 时直接跳过入队；
   - **出队层**：`TaskQueueService.find_candidates` 和 `claim` 过滤掉 `conflict_policy == 'block_when_busy'` 且存在有效锁的记录。
4. **必释放与自愈**：`PlaybookExecutor` 在 `finally` 块按 `lock_token` 释放全部锁；服务重启时自动回收心跳超时的运行实例并释放其关联锁；后台另提供“强制解锁”接口应急。

---

### 3.4 能力四：通用交互式发送与回复提取（`MessageEngine` 升级）

保留 `MessageEngine.send()` 不变，新增 `send_and_wait_reply()` 与 `wait_for_bot_message()`：

1. **模板变量渲染**：统一支持三类只读命名空间：
   - `{{ctx.<key>}}`：前序步骤从 Bot 回复提取出的动态上下文变量（如 `{{ctx.room_id}}`）；
   - `{{account.<key>}}`：当前执行账号的内置属性（`name`）及 `custom_vars_json` 自定义字段；
   - `{{vars.<key>}}`：剧本级静态配置参数（如 `{{vars.dungeon_name}}`、`{{vars.road}}`）。
   - 命令规范化：可选自动将误敲的中文句号前缀 `。` 转为英文 `.`。
2. **Bot 回复精准捕获（防群聊刷屏误抓）**：
   - 复用当前 `TelethonSendSession`，在 `timeout_seconds` 内以 `poll_interval`（默认 1.0s）拉取 `client.get_messages(entity, min_id=sent_msg_id, limit=20)`；
   - **三重过滤**：跳过自身消息 → 匹配 `bot_identifier`（缓存其 `user_id`）→ 若为论坛群则强匹配同一 `topic_id`；
   - **两级优先级**：优先匹配 `reply_to.reply_to_msg_id == sent_msg_id` 的直接回复；若 Bot 不采用 Reply，则按时间顺序匹配命中 `human_verify_keywords` / `failure_keywords` / `extract_vars` / `success_keywords` 的消息。
3. **正则提取与判定顺序**：
   - 第一优先检查 **`human_verify_keywords`**（默认内置 `自证,验证码,举报机器人`）：一旦命中，立即标记 `matched_status = "human_verify_required"`，中止执行并暂停该账号日常任务，触发高优告警（**绝不自动提交任何验证内容**）；
   - 第二优先检查 **`failure_keywords`**（如 `冷却中,次数不足,已在副本,正在闭关`）：命中即判定失败；
   - 第三执行 **`extract_vars`**（如 `{"room_id": "(?:房间号|ID)[：:\\s]+([A-Za-z0-9_-]+)"}`）：支持命名组或第 1 捕获组，若配置了必填提取字段但未抽到则判定失败；
   - 第四检查 **`success_keywords`**（若配置）：命中即成功，未配置且无失败关键词则收到 Bot 回复即视为成功。
4. **日志留痕（`message_logs` 新增可选列）**：`playbook_run_id`、`telegram_message_id`、`bot_reply_text`（截断 2000 字）、`bot_reply_msg_id`、`extracted_vars_json`。

---

### 3.5 能力五：通用动态步骤流引擎（`Playbook`）

#### 新增 3 张表（彻底与具体游戏解耦）
1. **`playbooks`**（协同剧本配置）：
   - 基础信息：`id`、`owner_user_id`、`code`（唯一标识，便于 JSON 导入覆盖/更新）、`name`、`description`、`group_id`、`bot_identifier`
   - 调度配置：`trigger_type`（`manual`/`interval`/`cron`/`date`）、`trigger_config`、`daily_window_start`、`daily_window_end`、`is_active`
   - 互斥配置：`exclusive_lock`（默认 `True`）、`max_lock_ttl_seconds`（默认 `600`）、`cancel_queued_conflict_tasks`（默认 `False`）
   - 动态定义：
     - `vars_json`：剧本级静态参数字典（如 `{"road": "冰"}`）
     - `roles_json`：角色槽位定义（每个角色含 `AccountSelector`、`min_count`、`required`）
     - `steps_json`：线性动态步骤数组
     - `on_failure_steps_json`：可选异常清理步骤数组（如凑人失败自动发解散命令）
2. **`playbook_runs`**（运行实例）：
   - `id`、`playbook_id`、`owner_user_id`、`snapshot_json`（固化触发时剧本快照）、`resolved_roles_json`（本轮选定的各角色实际 `account_id`）、`context_vars_json`（动态提取出的上下文变量，如 `{"room_id": "8392"}`）、`current_step_index`、`status`（`pending`/`locking`/`running`/`waiting`/`cleaning`/`completed`/`failed`/`cancelled`/`human_paused`）、`execution_token`、`heartbeat_at`、`started_at`、`completed_at`、`error_message`
3. **`playbook_run_steps`**（步骤执行明细）：
   - 记录每个步骤、每个参与账号实际渲染出的命令、`telegram_message_id`、Bot 原文回复、提取变量、状态与耗时。

#### 仅需 2 种通用步骤原语（覆盖几乎全部修仙玩法）

##### 原语 1：`send_command`
| 参数 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `string` | 步骤标识（便于日志定位） |
| `type` | `"send_command"` | 固定值 |
| `target_role` | `string` | 目标角色名（来自 `roles`，如 `"leader"` / `"members"` / `"all"`） |
| `execution_mode` | `"single"` \| `"sequential"` | 角色内多个账号时按序错峰执行 |
| `command` | `string` | 命令模板，如 `".加入小极宫 {{ctx.room_id}}"` |
| `delay_between_members` | `[min, max]` | 成员间随机间隔（秒），如 `[2, 5]` |
| `wait_reply` | `object \| null` | 为 `null` 则仅发送不等待回复；否则配置 `timeout_seconds`、`extract_vars`、`success_keywords`、`failure_keywords`、`required_vars` |
| `min_success` | `number \| null` | 该步骤最少需成功几个账号（如 4 个队员至少 3 个进队即继续） |
| `on_error` | `"abort"` \| `"continue"` | 失败时中止（并执行 `on_failure_steps`）还是继续下一步 |

##### 原语 2：`wait`
| 参数 | 类型 | 说明 |
| --- | --- | --- |
| `id` | `string` | 步骤标识 |
| `type` | `"wait"` | 固定值 |
| `mode` | `"fixed"` \| `"bot_keyword_or_timeout"` | 固定时长等待，或监听 Bot 关键词提前结束 + 超时兜底 |
| `duration_seconds` | `number` | 等待时长（或最大兜底时长） |
| `observer_role` | `string \| null` | `bot_keyword_or_timeout` 模式下由哪个角色轮询检查群消息（通常 `"leader"`） |
| `poll_interval_seconds` | `number` | 结算检查轮询间隔（默认 `15` 秒，低频不触发限流） |
| `keywords` | `string[]` | 命中任一关键词（如 `["副本通关", "副本结算", "挑战失败"]`）即提前结束等待 |

---

## 4. 命令集 JSON 导入/导出契约（Command Set Bundle v1）

> **这是你生成命令集时直接对接的协议格式**。平台将提供 `POST /api/command-sets/import`（支持 `dry_run=true` 校验预览）和 `GET /api/command-sets/export`，你可以把整套凡人修仙日常任务 + 组队副本剧本维护成一份 JSON 文件一键导入或增量更新。

```json
{
  "schema_version": "1.0",
  "pack_name": "凡人修仙-多小号命令集",
  "defaults": {
    "group_name": "修仙主群",
    "bot_identifier": "@your_xiuxian_bot",
    "normalize_dot_prefix": true,
    "human_verify_keywords": ["自证", "验证码", "举报机器人"]
  },
  "tasks": [
    {
      "code": "daily_cultivation",
      "name": "常规闭关修炼",
      "account_selector": {
        "mode": "by_tags",
        "required_tags": ["挂机号"],
        "exclude_tags": ["休眠"],
        "only_active": true
      },
      "trigger_type": "interval",
      "trigger_config": { "seconds": 1800 },
      "daily_window_start": "07:30",
      "daily_window_end": "23:45",
      "stagger_min_seconds": 12,
      "stagger_max_seconds": 35,
      "conflict_policy": "block_when_busy",
      "skip_duplicate_enqueue": true,
      "send_strategy": "all",
      "messages": [
        { "content": ".闭关修炼", "delay_after_min": 0, "delay_after_max": 0 }
      ]
    },
    {
      "code": "daily_sect_checkin",
      "name": "宗门与洞府日常收菜",
      "account_selector": {
        "mode": "by_tags",
        "required_tags": ["挂机号"]
      },
      "trigger_type": "cron",
      "trigger_config": { "hour": 8, "minute": 10 },
      "stagger_min_seconds": 15,
      "stagger_max_seconds": 40,
      "conflict_policy": "block_when_busy",
      "messages": [
        { "content": ".宗门点卯", "delay_after_min": 3, "delay_after_max": 6 },
        { "content": ".宗门传功", "delay_after_min": 3, "delay_after_max": 6 },
        { "content": ".掌天瓶 凝液", "delay_after_min": 2, "delay_after_max": 5 }
      ]
    }
  ],
  "playbooks": [
    {
      "code": "dungeon_xiaojigong",
      "name": "北冥小极宫 5人队",
      "trigger_type": "manual",
      "exclusive_lock": true,
      "max_lock_ttl_seconds": 900,
      "vars": {},
      "roles": {
        "leader": {
          "selector": { "mode": "by_tags", "required_tags": ["大号"], "limit": 1, "only_idle": true },
          "min_count": 1
        },
        "members": {
          "selector": { "mode": "by_tags", "required_tags": ["元婴小号"], "limit": 4, "only_idle": true },
          "min_count": 3
        }
      },
      "steps": [
        {
          "id": "create_room",
          "type": "send_command",
          "target_role": "leader",
          "execution_mode": "single",
          "command": ".开启小极宫",
          "wait_reply": {
            "timeout_seconds": 15,
            "extract_vars": {
              "room_id": "(?:房间[号ID]*|编号)[：:\\s#]*([A-Za-z0-9_-]+)"
            },
            "required_vars": ["room_id"],
            "failure_keywords": ["冷却", "不足", "已在副本", "正在闭关"]
          },
          "on_error": "abort"
        },
        {
          "id": "members_join",
          "type": "send_command",
          "target_role": "members",
          "execution_mode": "sequential",
          "command": ".加入小极宫 {{ctx.room_id}}",
          "delay_between_members": [2.5, 5.0],
          "wait_reply": {
            "timeout_seconds": 12,
            "success_keywords": ["加入成功", "已加入"],
            "failure_keywords": ["已满", "不存在", "正在闭关", "境界不足"]
          },
          "min_success": 3,
          "on_error": "abort"
        },
        {
          "id": "enter_dungeon",
          "type": "send_command",
          "target_role": "leader",
          "execution_mode": "single",
          "command": ".进入小极宫",
          "wait_reply": {
            "timeout_seconds": 15,
            "failure_keywords": ["人数不足", "无法进入", "失败"]
          },
          "on_error": "abort"
        },
        {
          "id": "wait_settle",
          "type": "wait",
          "mode": "bot_keyword_or_timeout",
          "observer_role": "leader",
          "duration_seconds": 360,
          "poll_interval_seconds": 15,
          "keywords": ["副本通关", "副本结算", "挑战失败", "全军覆没"]
        }
      ],
      "on_failure_steps": [
        {
          "id": "cleanup_disband",
          "type": "send_command",
          "target_role": "leader",
          "execution_mode": "single",
          "command": ".解散小极宫",
          "wait_reply": null,
          "on_error": "continue"
        }
      ]
    },
    {
      "code": "pair_dual_cultivation",
      "name": "双人闭关双修示例",
      "trigger_type": "manual",
      "exclusive_lock": true,
      "max_lock_ttl_seconds": 120,
      "roles": {
        "initiator": {
          "selector": { "mode": "by_tags", "required_tags": ["大号"], "limit": 1, "only_idle": true },
          "min_count": 1
        },
        "partner": {
          "selector": { "mode": "by_tags", "required_tags": ["道侣号"], "limit": 1, "only_idle": true },
          "min_count": 1
        }
      },
      "steps": [
        {
          "id": "invite",
          "type": "send_command",
          "target_role": "initiator",
          "execution_mode": "single",
          "command": ".闭关双修",
          "wait_reply": { "timeout_seconds": 10, "failure_keywords": ["冷却", "失败"] },
          "on_error": "abort"
        },
        {
          "id": "accept",
          "type": "send_command",
          "target_role": "partner",
          "execution_mode": "single",
          "command": ".我愿意",
          "wait_reply": { "timeout_seconds": 10, "failure_keywords": ["失败", "过期"] },
          "on_error": "abort"
        }
      ],
      "on_failure_steps": []
    }
  ]
}
```

---

## 5. API 与前端管理后台设计

### 5.1 后端 API 扩展
| 模块 | 新增接口 | 说明 |
| --- | --- | --- |
| 账号与锁 | `PUT /api/accounts/{id}`（扩展 `tags`、`custom_vars`）<br>`GET /api/accounts/locks`<br>`DELETE /api/accounts/{id}/lock` | 维护账号标签/变量；查看和强制解除互斥锁 |
| 日常任务 | 扩展 `POST/PUT /api/tasks` 字段 | 支持 `account_selector`、错峰、互斥、去重、作息窗口、`send_strategy` |
| 协同剧本 | `GET/POST /api/playbooks`<br>`GET/PUT/DELETE /api/playbooks/{id}`<br>`POST /api/playbooks/{id}/run-now`<br>`POST /api/playbooks/{id}/pause` / `resume`<br>`POST /api/playbooks/test-regex` | 剧本 CRUD、手动触发、定时启停、在线正则提取测试 |
| 运行实例 | `GET /api/playbooks/runs`<br>`GET /api/playbooks/runs/{id}`<br>`POST /api/playbooks/runs/{id}/cancel` | 查看执行进度、每步 Bot 回复原文、一键中止并解锁全员 |
| 命令集 | `POST /api/command-sets/import`<br>`GET /api/command-sets/export` | 校验并批量导入/更新 JSON 命令集（按 `code` 幂等 upsert）；导出当前配置备份 |

### 5.2 前端页面规划（`web/src/`）
1. **账号管理（[Accounts.tsx](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/pages/Accounts.tsx)）**：支持编辑账号标签与自定义变量，展示当前互斥锁定状态及“强制解锁”按钮。
2. **任务管理（[Tasks.tsx](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/pages/Tasks.tsx)）**：支持单账号或“多账号/标签池”选择，配置错峰秒数、每日活跃时段、副本互斥与去重开关。
3. **新增「协同剧本」页（`/playbooks`）**：
   - 剧本列表 + 卡片式动态步骤编辑器（增删/排序 `send_command` 与 `wait` 步骤，内置 Bot 回复正则实时测试框）；
   - 「导入/导出命令集 JSON」弹窗（支持先校验预览 diff 再确认导入）；
   - 运行记录与步骤时间线抽屉（展示提取出的 `ctx` 变量、每号执行状态、Bot 回复原文与一键中止）。
4. **发送日志（[Logs.tsx](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/pages/Logs.tsx)）**：新增「Bot 回复」摘要列与「关联剧本运行」筛选。

---

## 6. 风险点与分期实施计划

### 关键风险兜底
- **群级限流默认偏低**：[app/core/config.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/core/config.py) 默认 `GROUP_RATE_LIMIT = 5 / 60s`，多小号并发活动时需配合「限流延迟顺延」机制，并建议按队内小号数调高至 `15–20 / 60s`。
- **多人同时开房抓错房间号**：强优先匹配 `reply_to_msg_id == sent_msg_id` + `bot_identifier` + 同一 `topic_id`。
- **异常/重启不死锁**：所有锁必设 `expires_at`，启动自愈清理过期运行实例和孤儿锁。
- **反挂机 `.自证` 红线**：默认内置 `human_verify_keywords`，命中即停并告警，绝不自动解题。

### 分期落地建议
- **一期（基础引擎全闭环）**：
  1. DB 迁移与幂等自检（`accounts` 标签/变量、`tasks` 多账号选择器/互斥/去重/作息、`account_exclusive_locks`、`playbooks` / `playbook_runs` / `playbook_run_steps`、`message_logs` 回复字段）；
  2. `AccountLockService` + `AccountSelectorService` + `MessageEngine.send_and_wait_reply()`；
  3. `TaskQueueService` / `scheduler.py` / `TaskExecutor` 支持多账号错峰、互斥拦截、去重、群限流顺延与 `send_strategy`；
  4. `PlaybookExecutor` 动态步骤流引擎（接入 `app/main.py` lifespan，支持租约心跳、崩溃自愈与 `on_failure_steps` 清理）；
  5. `CommandSet` JSON 校验/导入/导出接口 + 后端 API + 前端「协同剧本」与账号标签/锁管理界面；
  6. 全链路单元测试与真实群组联调验证。
- **二期（运营体验增强）**：
  1. Dashboard 聚合面板（按账号查看状态、锁占用、最近 Bot 回复摘要与异常提醒）；
  2. 命令集版本历史与更多条件步骤扩展（如需要时再支持 Inline 按钮点击或条件分支）。
