# 「阴冥之地」双人小副本自动化接入技术方案

> 前置分析：[yinming-zhidi-dungeon-analysis.md](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/docs/analysis/yinming-zhidi-dungeon-analysis.md)  
> 适用项目：`telegram-assistant`（FastAPI + SQLAlchemy 2.x + Telethon + APScheduler + React）  
> 设计日期：2026-12-25

---

## 1. 背景与设计原则

基于实录分析，「阴冥之地」是一个 **2 人跨主魂、每周 2 次有奖、群内公开线索、6 步迷雾联合推理 + 3 招暴风山破招** 的轻量周常副本。对照本仓现有 Playbook 引擎（`send_command` / `wait` / `map_var` / `loop` / `assign_targets`），全流程仅存在两个通用能力缺口：

1. **动态身份路由**：入本广播会分配 `@userA（感魂）、@userB（辨路）`，暴风山阶段强限定由「感魂者」发送 `.应招`；若身份为随机分配，现有静态 `target_role` 无法按 Bot 公告里的 `@username` 动态选人。
2. **双线索联合推理**：迷雾 6 步需要在 `{左, 中, 右}` 与 `{死路, 阴魂, 活路}` 的全排列上联合求解辨路者 + 感魂者双线索（含相对位置如“死路在阴魂的右手边”与区域范围如“阴魂在两侧的某一条路上”），现有单变量查表原语 `map_var` 无法简洁可靠表达。

本方案延续本仓 `assign_targets`（commit `4e79fe0`）的演进范式，遵循 5 条架构红线：
- **平台与具体游戏解耦**：不在引擎或 Schema 中写死任何「阴冥之地 / 感魂 / 死路 / 阴魂」字段，而是抽象为 2 个通用数据驱动步骤原语（`bind_group` 与 `solve_permutation`），通过 `fanren-xiuxian-template.v1.json` 零代码装配玩法。
- **零数据库迁移 & 100% 向后兼容**：全部新增能力落在 `playbooks.steps_json` 中，不改表结构；旧剧本读取、序列化与执行零影响，序列化层剥离非本步骤专用字段防污染。
- **安全与确定性**：严禁 `eval` / 动态脚本执行；所有正则均经 `validate_regex_pattern` 校验并在子进程超时沙箱执行防 ReDoS；推理与路由均为纯函数确定性计算。
- **零额外 Telegram 建连开销**：动态身份路由直接复用 `PlaybookExecutor` 既有的 `_prewarm_account_identities` 与 `run_state["own_account_identities"]`。
- **短事务与前端无损编辑**：引擎计算全程内存完成，仅在步骤落账时短事务写入 `PlaybookRunStep`；前端沿用 `assign_targets` 先例，含新原语的剧本自动锁定高级 JSON 模式防表单丢字段。

---

## 2. 方案选型对比

| 维度 | 方案 A：零引擎改动（`map_var` 穷举 + `when` 双分支） | **方案 B：新增 2 个通用原语 `bind_group` + `solve_permutation`（推荐）** |
| --- | --- | --- |
| **迷雾 6 步推理** | 需手工维护 `辨路者句式 × 感魂者句式` 笛卡尔积（60~100+ 条正则规则），漏配或新增同义句式即退化为盲猜 | 仅声明 15~20 条原子谓词规则，6 排列约束求解自动覆盖全部组合，支持仅命中单条线索时的优雅降级 |
| **感魂者路由** | 需手工给每个账号维护 `custom_vars.tg_username`，且写两套重复步骤分别 `when` 分支判断 | `bind_group` 自动匹配已预热的 `own_account_identities`（`usernames` / `display_names`），写入 `target_group`，后续步骤零分支重复 |
| **平台复用价值** | 仅勉强凑合 2 人本，无法复用至其他点名/推理副本 | `bind_group` 可复用至任意“Bot 点名特定队友出招/当队长”副本；`solve_permutation` 可复用至任意 $N \le 6$ 逻辑推理/排位小游戏 |
| **工程复杂度** | 剧本 JSON 极度臃肿且脆弱 | 后端 ~450 行清晰纯函数 + 执行器接入，前端 ~80 行标签与 JSON 锁适配，单测可 100% 穷举验证 |

**结论**：采用 **方案 B**。

---

## 3. 核心架构与两大通用原语设计

### 3.1 总体数据流

```mermaid
flowchart LR
    A["send_command<br/>.阴冥之地 / .同入阴冥<br/>写入 account_groups['yinming_party']"] --> B["wait (cursor=continue)<br/>捕获入本广播<br/>提取 ctx.soul_handle"]
    B --> C["bind_group (新增)<br/>匹配 own_account_identities<br/>写入 account_groups['soul_keeper']"]
    C --> D["loop ×6 (迷雾探路)<br/>wait 题面 → solve_permutation (新增)<br/>→ send_command (target_group=soul_keeper)"]
    D --> E["loop ×3 (暴风山破招)<br/>wait 题面并抽 ctx.boss_clue → map_var<br/>→ send_command (target_group=soul_keeper)"]
    E --> F["wait (cursor=continue)<br/>捕获【走出阴冥】通关结算"]
```

---

### 3.2 原语一：`bind_group`（按身份文本动态绑定账号到 `target_group`）

#### 用途
从 `source_var` 文本中提取一个或多个身份标识（`@username` 或昵称），在候选账号池（四选一目标：`target_role` / `target_roles` / `target_scope` / `target_group`）内与 `run_state["own_account_identities"]` 做安全匹配，将命中的账号列表写入 `run_state["account_groups"][output_group]`，供后续 `send_command` 通过 `target_group` 直接路由。

#### Step Schema 字段（`type: "bind_group"`）
| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `target_role` / `target_roles` / `target_scope` / `target_group` | 同现有四选一互斥 | 是 | — | 候选账号池（例如 `target_group: "yinming_party"`） |
| `source_var` | `string` | 是 | — | 来源变量（支持 `ctx.*` / `vars.*`，如 `"ctx.soul_handle"` 或整段 `"ctx.intro_text"`） |
| `extract_regex` | `string \| null` | 否 | `null` | 可选正则；为空时把 `source_var` 整体作为单个 handle；非空时用子进程 `finditer` 提取命名组 `(?P<handle>...)` 或第 1 捕获组 |
| `match_mode` | `"username_or_name" \| "username_only"` | 否 | `"username_or_name"` | 匹配策略：优先匹配归一化 `usernames` 与 `extra_handles`（去前导 `@` + 小写），其次才匹配 `display_names` / `name` |
| `output_group` | `string` | 是 | — | 写入的目标动态名单名（正则 `[A-Za-z_][A-Za-z0-9_]{0,59}`），静态校验注册进 `declared_groups` |
| `min_matched` | `int` (`>= 1`) | 否 | `1` | 最少需命中的账号数 |
| `max_matched` | `int \| null` (`>= 1`) | 否 | `null` | 可选最多保留命中账号数（如 `1`，按候选池顺序或提取顺序截断） |
| `fallback_policy` | `"fail" \| "keep_first"` | 否 | `"fail"` | 命中数不足 `min_matched` 时的策略：`fail` 报错；`keep_first` 兜底取候选池前 `min_matched` 个账号并记录告警 |

#### 匹配与防误路由规则
1. **归一化**：对提取出的 handle 执行 `strip().lstrip("@").lower()`。
2. **两级优先级（防同名碰撞）**：
   - 第一级（精确用户名）：在候选账号池中检索 `handle_norm in ident["usernames"] or handle_norm in ident["extra_handles"]`；若唯一命中 1 个账号即锁定。
   - 第二级（仅 `match_mode == "username_or_name"` 且第一级无命中时）：检索 `display_names` / `name` 精确忽略大小写匹配；**若出现多个账号同昵称冲突，视为歧义不绑定**（避免发错号），转交 `fallback_policy` 决策。
3. **审计留痕**：写入 `PlaybookRunStep`（`step_type="bind_group"`），在 `extracted_vars_json` 中记录 `{"output_group": ..., "extracted_handles": [...], "matched_account_ids": [...], "fallback_used": bool}`。
4. **静态校验与限流预算**：
   - 禁止配置在 `on_failure_steps` 中；
   - 校验阶段将 `output_group` 注册进 `declared_groups`，使后续 `target_group: "<output_group>"` 通过校验；
   - 限流预算估算器按 `min(候选池上限, max_matched or 候选池上限)` 记录该分组的人数上界。

---

### 3.3 原语二：`solve_permutation`（有限域全排列约束求解器）

#### 用途
针对「$N$ 个有序槽位（`slots`）与 $N$ 个互斥实体（`entities`）构成全排列（$2 \le N \le 6$）」的推理问题，按声明式 `constraint_rules` 从文本 `source_var` 中提取命中的所有约束条件，过滤 $N!$ 个排列，输出目标实体 `query_entity` 对应的最优槽位名并写入 `context_vars[target_var]`。

#### Step Schema 字段（`type: "solve_permutation"`）
| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `source_var` | `string` | 是 | — | 待解析文本变量（如 `"ctx.mist_prompt"`） |
| `target_var` | `string` | 是 | — | 结果写入的变量名（如 `"chosen_direction"`，写入 `ctx.chosen_direction`） |
| `slots` | `list[str]` | 是 | — | 有序槽位列表，长度 `2..6`，去重非空（如 `["左", "中", "右"]`，索引 `0, 1, 2`） |
| `entities` | `list[str]` | 是 | — | 实体列表，长度须等于 `len(slots)`，去重非空（如 `["dead", "ghost", "safe"]`） |
| `query_entity` | `string` | 是 | — | 目标求解实体，须在 `entities` 内（如 `"safe"`） |
| `constraint_rules` | `list[PermutationConstraintRuleSchema]` | 是 | — | 至少 1 条，最多 100 条规则，每条规则定义“文本匹配模式 → 原子约束谓词” |
| `tie_breaker` | `"highest_frequency" \| "first_slot"` | 否 | `"highest_frequency"` | 多解时的择优策略：按目标实体在所有合法排列中的槽位出现频次最高者优先，平票按 `slots` 顺序 |
| `default_value` | `string \| null` | 否 | `null` | 无解（约束冲突）或零命中时的兜底值，支持常量或 `{{vars.*}}`（沿用 `_validate_map_var_template` 校验） |
| `on_unsatisfiable` | `"use_default" \| "fail"` | 否 | `"use_default"` | 当约束冲突导致合法解集为空时的策略 |

#### `PermutationConstraintRuleSchema` 结构与 8 种原子谓词白名单
```python
class PermutationConstraintRuleSchema(BaseModel):
    match_type: Literal["contains", "regex"] = "regex"
    pattern: str = Field(min_length=1, max_length=200)
    op: Literal[
        "at",              # pos[entity] == slot_idx (len(slots) == 1)
        "not_at",          # pos[entity] != slot_idx (len(slots) == 1)
        "in_slots",        # pos[entity] in slot_idxs (len(slots) >= 1)
        "not_in_slots",    # pos[entity] not in slot_idxs (len(slots) >= 1)
        "relative_offset", # pos[entity] - pos[ref_entity] == offset (offset != 0)
        "before",          # pos[entity] < pos[ref_entity]
        "after",           # pos[entity] > pos[ref_entity]
        "adjacent",        # abs(pos[entity] - pos[ref_entity]) == 1
        "not_adjacent",    # abs(pos[entity] - pos[ref_entity]) != 1
    ]
    entity: str
    slots: Optional[list[str]] = None       # at / not_at / in_slots / not_in_slots 必填
    ref_entity: Optional[str] = None        # relative_offset / before / after / adjacent / not_adjacent 必填（且 != entity）
    offset: Optional[StrictInt] = None      # relative_offset 必填（范围 -(N-1)..(N-1) 且 != 0）
```

> 注：同时保留 `relative_offset`（严格紧邻 `offset=±1`）与 `before`/`after`（广义左右），即使后续实测发现“死路在阴魂的右手边”语义为广义偏右而非紧邻，也**只需改 JSON 里的 1 个 `op` 字段，零代码改动即可热调整**。

#### 求解算法与审计输出（`app/services/constraint_solver.py`）
1. **安全匹配**：`contains` 规则直接子串匹配；`regex` 规则批量在**单次子进程调用**内完成安全匹配（避免逐条 fork 子进程开销，复用 `regex_matcher` 的超时沙箱机制）。
2. **排列枚举与过滤**：
   - 生成全部 `perm in itertools.permutations(range(N))`，映射 `pos = {entities[i]: perm[i] for i in range(N)}`；
   - 保留满足所有命中约束的排列集合 `valid_perms`。
3. **求解与降级**：
   - **`len(valid_perms) >= 1`**：统计每个 `slot_idx` 作为 `pos[query_entity]` 的频次 `counts`；计算 `best_slot` 与置信度 `confidence = counts[best_idx] / len(valid_perms)`：
     - 唯一确定解：`confidence == 1.0`；
     - 多解择优：`confidence < 1.0`（如只解析出 1 条线索时为 `0.5`，仍远优于随机盲猜）。
   - **`len(valid_perms) == 0`（约束冲突）**：
     - 若 `on_unsatisfiable == "fail"` → 返回步骤失败；
     - 若 `on_unsatisfiable == "use_default"` → 渲染 `default_value`（若未配则取 `slots[0]`），标记 `fallback_used = True` 并记录冲突的规则列表，确保对局不因单句新文案中断。
4. **结构化留痕**：写入 `PlaybookRunStep.extracted_vars_json`：
   ```json
   {
     "chosen_direction": "左",
     "matched_rules": ["死路在阴魂的右手边", "阴魂(?:守)?在(?:正)?中"],
     "valid_permutations_count": 1,
     "slot_frequencies": {"左": 1, "中": 0, "右": 0},
     "confidence": 1.0,
     "fallback_used": false
   }
   ```

---

## 4. 「阴冥之地」完整剧本编排与关键防坑设计

### 4.1 4 大防坑设计（直接针对实录细节）

1. **防坑 1：暴风山题面自带破招口诀，严禁对整段文案裸匹配招式词**
   - 题面原文：`【暴风山 第1/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。辨路者看温天仁的起手，不是「沉肩」就是「扫腿」。`
   - **风险**：整段文本必然同时包含 `沉肩`、`扫腿`、`虚晃` 三个词！若直接对 `boss_prompt` 做 `contains: "沉肩"`，每招都会误判！
   - **解法**：在 `wait_boss_prompt` 中先用正则 `起手[，,：:\s]*([^。\n]+)` 单独抽取 **`ctx.boss_clue`**（仅保留 `是「扫腿」` 或 `不是「沉肩」就是「扫腿」`），再将 `map_var` 的 `source_var` 严格指向 `ctx.boss_clue`，按 **精确单招（负向后行 `(?<!不)是`）→ 二选一 → 单一排除 → 默认兜底** 四级优先级匹配。

2. **防坑 2：`.同入阴冥` 后 Bot 连续推送 3 条消息，游标防吞包**
   - 时序：Reply `你一步踏进鬼雾` → 广播 1 `【阴冥之地】一阵鬼雾卷过，@A（感魂）、@B（辨路）...` → 广播 2 `【阴冥 第1/6步】...`
   - **解法**：
     - `partner_join` 设置 `keep_reply_for_wait: true`、`reply_match_mode: "direct_or_mention"`、`allow_broadcast_keywords: ["一阵鬼雾卷过", "【阴冥 第1/6步】"]`；
     - `wait_intro` 与后续所有 `wait_*` 统一使用 `cursor_mode: "continue"` + `ignore_replies_to_others: true`，严格按 `msg_id` 单调递增逐条消费：先消费入本广播提取 `soul_handle`，再消费第 1/6 步题面，绝不互相吞消息。

3. **防坑 3：迷雾/暴风山题面不含 `@username`，防同群多队串场**
   - **解法**：
     - 每次 `.往` / `.应招` 的 `wait_reply` 强制 `reply_match_mode: "direct_or_mention"`，先锚定自己的 Reply（`你迈步走了过去` / `你接下了这一招` / `温天仁倒下了`）与带自己 `@username` 的判定结果；
     - 下一轮 `wait` 叠加 `match_contains: "第{{ctx.mist_step}}/6步"` / `"第{{ctx.boss_round}}/3招"` 精准锁定当前步数；
     - 运维说明中建议同群多组小号错峰执行，避免同群同时开两局阴冥之地。

4. **防坑 4：暴风山第 3 招 Reply 变体与周常配额冷却联动**
   - 暴风山第 1~2 招 Reply 为 `你接下了这一招。`，第 3 招变为 `温天仁倒下了。`，`send_boss_action` 的 `success_keywords` 必须两者均覆盖。
   - 配额控制：剧本级配置 `quota_period: "weekly", quota_max_runs: 2, quota_week_start_day: 1`；同时在 `open_yinming` / `partner_join` 配置 `quota_exhausted_scope: "account"` 与 `quota_exhausted_keywords: ["打满不可再入", "本周次数已满", "已打满", "本周 2/2"]`（命中后触发账号级冷却至次日零点，与本地周配额双重兜底）。

---

### 4.2 完整剧本模板结构（`dungeon_yinming_zhidi`）

以下为核心步骤编排骨架（将作为模板合入 [fanren-xiuxian-template.v1.json](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/docs/command-sets/fanren-xiuxian-template.v1.json)）：

```json
{
  "code": "dungeon_yinming_zhidi",
  "name": "阴冥之地（2人迷雾推理+暴风山破招）",
  "description": "2人跨主魂周常副本（每主魂每周2次，元婴以上）：队长 .阴冥之地 -> 另一主魂同行者 .同入阴冥 -> 自动解析【感魂】身份动态路由 -> 6步迷雾全排列约束求解 .往 左/中/右 -> 3招暴风山温天仁破招 .应招 下压/不动/侧闪 -> 等待【走出阴冥】结算。全场仅11条玩家消息，建议同群错峰单开避免多队串场。",
  "trigger_type": "manual",
  "quota_period": "weekly",
  "quota_max_runs": 2,
  "quota_reset_time": "00:00",
  "quota_week_start_day": 1,
  "is_active": true,
  "exclusive_lock": true,
  "max_lock_ttl_seconds": 900,
  "vars": {
    "default_direction": "中",
    "default_boss_action": ".应招 下压"
  },
  "roles": {
    "leader": {
      "selector": {
        "mode": "by_tags",
        "required_tags": ["大号"],
        "only_active": true,
        "only_idle": true,
        "limit": 1
      },
      "min_count": 1
    },
    "partner": {
      "selector": {
        "mode": "by_tags",
        "required_tags": ["阴冥同行号"],
        "exclude_tags": ["休眠"],
        "only_active": true,
        "only_idle": true,
        "limit": 1
      },
      "min_count": 1
    }
  },
  "steps": [
    {
      "id": "open_yinming",
      "type": "send_command",
      "target_role": "leader",
      "execution_mode": "single",
      "command": ".阴冥之地",
      "save_success_accounts_to": "yinming_party",
      "wait_reply": {
        "timeout_seconds": 15,
        "poll_interval_seconds": 1.0,
        "reply_match_mode": "direct_or_mention",
        "quota_exhausted_scope": "account",
        "quota_exhausted_keywords": ["已打满", "本周次数已满", "本周已达上限", "不可再入", "本周 2/2"],
        "success_keywords": ["立在鬼雾边上", "同入阴冥", "等一位同行者"],
        "failure_keywords": ["冷却", "境界不足", "元婴", "正在闭关", "已有", "已在", "无法", "失败"]
      },
      "on_error": "abort"
    },
    {
      "id": "partner_join",
      "type": "send_command",
      "target_role": "partner",
      "execution_mode": "single",
      "command": ".同入阴冥",
      "append_success_accounts_to": "yinming_party",
      "wait_reply": {
        "timeout_seconds": 15,
        "poll_interval_seconds": 1.0,
        "reply_match_mode": "direct_or_mention",
        "keep_reply_for_wait": true,
        "allow_broadcast_keywords": ["一阵鬼雾卷过", "【阴冥 第1/6步】"],
        "quota_exhausted_scope": "account",
        "quota_exhausted_keywords": ["已打满", "本周次数已满", "本周已达上限", "不可再入", "本周 2/2"],
        "success_keywords": ["踏进鬼雾", "一阵鬼雾卷过", "感魂", "辨路"],
        "failure_keywords": ["同一主魂", "另一主魂", "境界不足", "无人", "没有", "已满", "正在闭关", "冷却", "失败"]
      },
      "on_error": "abort"
    },
    {
      "id": "wait_intro_roles",
      "type": "wait",
      "mode": "bot_keyword_or_timeout",
      "observer_role": "leader",
      "duration_seconds": 30,
      "poll_interval_seconds": 0.5,
      "cursor_mode": "continue",
      "ignore_replies_to_others": true,
      "keywords": ["一阵鬼雾卷过", "感魂", "辨路"],
      "extract_vars": {
        "soul_handle": "(@?[A-Za-z0-9_\\u4e00-\\u9fa5.-]+)\\s*[（(]感魂[）)]",
        "path_handle": "(@?[A-Za-z0-9_\\u4e00-\\u9fa5.-]+)\\s*[（(]辨路[）)]"
      },
      "required_vars": ["soul_handle"],
      "on_timeout": "fail",
      "on_error": "abort"
    },
    {
      "id": "bind_soul_keeper",
      "type": "bind_group",
      "target_group": "yinming_party",
      "source_var": "ctx.soul_handle",
      "match_mode": "username_or_name",
      "output_group": "soul_keeper",
      "min_matched": 1,
      "max_matched": 1,
      "fallback_policy": "keep_first",
      "on_error": "abort"
    },
    {
      "id": "mist_loop",
      "type": "loop",
      "max_iterations": 6,
      "index_var": "mist_step",
      "start_index": 1,
      "reset_vars": ["mist_prompt", "chosen_direction"],
      "reset_windows": ["mist_window"],
      "break_when": {
        "var": "ctx.ended_early",
        "op": "exists"
      },
      "steps": [
        {
          "id": "wait_mist_prompt",
          "type": "wait",
          "mode": "bot_keyword_or_timeout",
          "observer_role": "leader",
          "duration_seconds": 45,
          "poll_interval_seconds": 0.5,
          "cursor_mode": "continue",
          "ignore_replies_to_others": true,
          "match_contains": "第{{ctx.mist_step}}/6步",
          "keywords": ["【阴冥", "辨路者", "感魂者"],
          "extract_vars": {
            "mist_prompt": "([\\s\\S]+)"
          },
          "required_vars": ["mist_prompt"],
          "early_exit_keywords": ["【走出阴冥】", "阳气耗尽", "阳气归零", "迷失", "全军覆没", "挑战失败"],
          "early_exit_var": "ended_early",
          "start_window_name": "mist_window",
          "start_window_seconds": 120,
          "on_timeout": "fail",
          "on_error": "abort"
        },
        {
          "id": "solve_mist_path",
          "type": "solve_permutation",
          "when": { "var": "ctx.ended_early", "op": "not_exists" },
          "source_var": "ctx.mist_prompt",
          "target_var": "chosen_direction",
          "slots": ["左", "中", "右"],
          "entities": ["dead", "ghost", "safe"],
          "query_entity": "safe",
          "constraint_rules": [
            { "pattern": "死路不在左", "op": "not_at", "entity": "dead", "slots": ["左"] },
            { "pattern": "死路不在(?:正)?中", "op": "not_at", "entity": "dead", "slots": ["中"] },
            { "pattern": "死路不在右", "op": "not_at", "entity": "dead", "slots": ["右"] },
            { "pattern": "死路(?:守)?在左", "op": "at", "entity": "dead", "slots": ["左"] },
            { "pattern": "死路(?:守)?在(?:正)?中", "op": "at", "entity": "dead", "slots": ["中"] },
            { "pattern": "死路(?:守)?在右", "op": "at", "entity": "dead", "slots": ["右"] },
            { "pattern": "死路在两侧", "op": "in_slots", "entity": "dead", "slots": ["左", "右"] },
            { "pattern": "死路在阴魂的右手边", "op": "relative_offset", "entity": "dead", "ref_entity": "ghost", "offset": 1 },
            { "pattern": "死路在阴魂的左手边", "op": "relative_offset", "entity": "dead", "ref_entity": "ghost", "offset": -1 },
            { "pattern": "死路(?:在|与|和)阴魂相邻", "op": "adjacent", "entity": "dead", "ref_entity": "ghost" },
            { "pattern": "死路(?:与|和)阴魂不相邻", "op": "not_adjacent", "entity": "dead", "ref_entity": "ghost" },
            { "pattern": "阴魂不在左", "op": "not_at", "entity": "ghost", "slots": ["左"] },
            { "pattern": "阴魂不在(?:正)?中", "op": "not_at", "entity": "ghost", "slots": ["中"] },
            { "pattern": "阴魂不在右", "op": "not_at", "entity": "ghost", "slots": ["右"] },
            { "pattern": "阴魂(?:守)?在左", "op": "at", "entity": "ghost", "slots": ["左"] },
            { "pattern": "阴魂(?:守)?在(?:正)?中", "op": "at", "entity": "ghost", "slots": ["中"] },
            { "pattern": "阴魂(?:守)?在右", "op": "at", "entity": "ghost", "slots": ["右"] },
            { "pattern": "阴魂在两侧", "op": "in_slots", "entity": "ghost", "slots": ["左", "右"] },
            { "pattern": "阴魂在死路的右手边", "op": "relative_offset", "entity": "ghost", "ref_entity": "dead", "offset": 1 },
            { "pattern": "阴魂在死路的左手边", "op": "relative_offset", "entity": "ghost", "ref_entity": "dead", "offset": -1 }
          ],
          "tie_breaker": "highest_frequency",
          "default_value": "{{vars.default_direction}}",
          "on_unsatisfiable": "use_default",
          "on_error": "abort"
        },
        {
          "id": "send_mist_move",
          "type": "send_command",
          "when": { "var": "ctx.ended_early", "op": "not_exists" },
          "target_group": "soul_keeper",
          "execution_mode": "single",
          "command": ".往 {{ctx.chosen_direction}}",
          "deadline_window": "mist_window",
          "batch_timeout_seconds": 120,
          "on_deadline_exceeded": "fail",
          "wait_reply": {
            "timeout_seconds": 15,
            "poll_interval_seconds": 0.5,
            "reply_match_mode": "direct_or_mention",
            "keep_reply_for_wait": true,
            "allow_broadcast_keywords": ["雾气渐淡", "路是通的", "【阴冥 第", "【暴风山"],
            "success_keywords": ["你迈步走了过去", "雾气渐淡", "路是通的", "阳气"],
            "failure_keywords": ["不在", "已结束", "无效", "超时"]
          },
          "on_error": "abort"
        }
      ],
      "on_error": "abort"
    },
    {
      "id": "boss_loop",
      "type": "loop",
      "max_iterations": 3,
      "index_var": "boss_round",
      "start_index": 1,
      "when": { "var": "ctx.ended_early", "op": "not_exists" },
      "reset_vars": ["boss_clue", "boss_action"],
      "reset_windows": ["boss_window"],
      "break_when": {
        "var": "ctx.ended_early",
        "op": "exists"
      },
      "steps": [
        {
          "id": "wait_boss_prompt",
          "type": "wait",
          "mode": "bot_keyword_or_timeout",
          "observer_role": "leader",
          "duration_seconds": 45,
          "poll_interval_seconds": 0.5,
          "cursor_mode": "continue",
          "ignore_replies_to_others": true,
          "match_contains": "第{{ctx.boss_round}}/3招",
          "keywords": ["【暴风山", "温天仁出手了", "破招口诀"],
          "extract_vars": {
            "boss_clue": "起手[，,：:\\s]*([^。\\n]+)"
          },
          "required_vars": ["boss_clue"],
          "early_exit_keywords": ["【走出阴冥】", "阳气耗尽", "阳气归零", "全军覆没", "挑战失败"],
          "early_exit_var": "ended_early",
          "start_window_name": "boss_window",
          "start_window_seconds": 120,
          "on_timeout": "fail",
          "on_error": "abort"
        },
        {
          "id": "map_boss_action",
          "type": "map_var",
          "when": { "var": "ctx.ended_early", "op": "not_exists" },
          "source_var": "ctx.boss_clue",
          "target_var": "boss_action",
          "rules": [
            { "match_type": "regex", "patterns": ["(?<!不)是\\s*[「『\"']?\\s*沉肩"], "value": ".应招 下压" },
            { "match_type": "regex", "patterns": ["(?<!不)是\\s*[「『\"']?\\s*扫腿"], "value": ".应招 不动" },
            { "match_type": "regex", "patterns": ["(?<!不)是\\s*[「『\"']?\\s*虚晃"], "value": ".应招 侧闪" },
            { "match_type": "contains", "patterns": ["不是「沉肩」就是「扫腿」", "不是「扫腿」就是「沉肩」"], "value": ".应招 下压" },
            { "match_type": "contains", "patterns": ["不是「沉肩」就是「虚晃」", "不是「虚晃」就是「沉肩」"], "value": ".应招 下压" },
            { "match_type": "contains", "patterns": ["不是「扫腿」就是「虚晃」", "不是「虚晃」就是「扫腿」"], "value": ".应招 不动" },
            { "match_type": "contains", "patterns": ["不是「沉肩」"], "value": ".应招 不动" },
            { "match_type": "contains", "patterns": ["不是「扫腿」"], "value": ".应招 下压" },
            { "match_type": "contains", "patterns": ["不是「虚晃」"], "value": ".应招 下压" }
          ],
          "default_value": "{{vars.default_boss_action}}",
          "on_unmatched": "use_default",
          "on_error": "abort"
        },
        {
          "id": "send_boss_action",
          "type": "send_command",
          "when": { "var": "ctx.ended_early", "op": "not_exists" },
          "target_group": "soul_keeper",
          "execution_mode": "single",
          "command": "{{ctx.boss_action}}",
          "deadline_window": "boss_window",
          "batch_timeout_seconds": 120,
          "on_deadline_exceeded": "fail",
          "wait_reply": {
            "timeout_seconds": 15,
            "poll_interval_seconds": 0.5,
            "reply_match_mode": "direct_or_mention",
            "keep_reply_for_wait": true,
            "allow_broadcast_keywords": ["一招落空", "结结实实挨了一下", "【暴风山", "【走出阴冥】"],
            "success_keywords": ["你接下了这一招", "温天仁倒下了", "一招落空", "结结实实挨了一下", "【走出阴冥】"],
            "failure_keywords": ["不在", "已结束", "无效", "不是感魂者", "超时"]
          },
          "on_error": "abort"
        }
      ],
      "on_error": "abort"
    },
    {
      "id": "wait_final_settle",
      "type": "wait",
      "when": { "var": "ctx.ended_early", "op": "not_exists" },
      "mode": "bot_keyword_or_timeout",
      "observer_role": "leader",
      "duration_seconds": 60,
      "poll_interval_seconds": 1.0,
      "cursor_mode": "continue",
      "ignore_replies_to_others": true,
      "keywords": ["【走出阴冥】"],
      "extract_vars": {
        "settle_text": "([\\s\\S]+)"
      },
      "on_timeout": "fail",
      "on_error": "abort"
    }
  ],
  "on_failure_steps": []
}
```

---

## 5. 代码改动范围清单（精准到文件）

| 模块 | 文件路径 | 改动内容 |
| --- | --- | --- |
| **约束求解纯函数服务** | `app/services/constraint_solver.py`（新增） | 实现 `solve_permutation_constraints()`：6 排列枚举、8 种原子谓词校验与求值、频次统计、置信度与冲突诊断；提供子进程批量正则匹配入口 |
| **正则安全匹配** | [regex_matcher.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/services/regex_matcher.py) | 新增批量模式匹配子进程入口 `batch_search_patterns_in_subprocess()`（单次子进程完成多条 `constraint_rules` 正则匹配，避免循环 fork） |
| **步骤 Schema** | [playbook.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/schemas/playbook.py) | `PlaybookStepSchema.type` 扩展 `"bind_group" \| "solve_permutation"`；新增 `PermutationConstraintRuleSchema` 与专用字段校验；`_serialize_step` 对非对应步骤剥离专用字段防污染 |
| **剧本静态校验与预算** | [playbook_service.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/services/playbook_service.py) | 扩展 `validate_steps`：① `bind_group` 校验四选一目标、`output_group` 注册至 `declared_groups`、禁入 `on_failure_steps`；② `solve_permutation` 校验 `2 <= len(slots) == len(entities) <= 6`、`query_entity` 合法、每条规则谓词与 `entity/ref_entity/slots/offset` 合法、`pattern` 经 `validate_regex_pattern`、`default_value` 经 `_validate_map_var_template`；③ 更新 `estimate_message_budget` 分组人数估算 |
| **执行引擎** | [playbook_executor.py](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/app/workers/playbook_executor.py) | `_run_step_list` 新增 `bind_group`（`_execute_bind_group_step`）与 `solve_permutation`（`_execute_solve_permutation_step`）分支；前者复用 `run_state["own_account_identities"]` 写 `account_groups[output_group]`，后者调用 `constraint_solver` 写 `context_vars[target_var]` 并落账 `PlaybookRunStep` |
| **命令集模板** | [fanren-xiuxian-template.v1.json](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/docs/command-sets/fanren-xiuxian-template.v1.json) | 新增 `dungeon_yinming_zhidi` 模板（导入/校验自动生效） |
| **前端类型与编辑器** | [playbooks.ts](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/api/playbooks.ts)、[displayLabels.ts](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/utils/displayLabels.ts)、[playbookCreateHelpers.ts](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/utils/playbookCreateHelpers.ts)、[PlaybookStepEditor.tsx](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/components/PlaybookStepEditor.tsx)、[Playbooks.tsx](file:///Users/wanghao/Documents/mywork/telegram/telegram-assistant/web/src/pages/Playbooks.tsx) | 沿用 `assign_targets` 先例：补齐 TypeScript 类型、中文徽标标签（`动态路由` / `排列推理`）、运行详情步骤展示、导入/编辑时自动锁定高级 JSON 模式以保证无损保存 |
| **自动化测试** | `tests/test_playbook_yinming_zhidi.py`（新增） | 覆盖 Schema 正反例校验、约束求解器单测、动态路由同昵称/大小写/回退单测、**基于实录截图全文 1:1 回放的 E2E 集成测试**（含角色互换场景：验证 `partner` 被分配为「感魂」时正确路由至 `partner` 出招） |

---

## 6. 风险评估与分阶段落地建议

### 6.1 风险等级判断
本改动涉及 **Playbook 核心步骤 Schema、静态校验器、执行引擎（`playbook_executor.py`）与前后端类型契约**，属于**跨前后端共享核心模块改动**；后续进入正式研发实施时，建议按 **标准/高风险工作流** 推进（先做独立方案评审与回归边界核对，再编码与前后端联调验证）。

### 6.2 推荐落地节奏
1. **Step 1（实测补采，低成本先做）**：手动再打 1~2 局「阴冥之地」，快速确认 4 个关键点即可锁死文案：
   - `感魂` / `辨路` 是否随机分配；
   - 是否出现新的迷雾线索句式（如 `死路在阴魂的右手边` 在 `阴魂=左` 时的语义）；
   - 踩错路 / 阳气归零 / 超时的报错广播文案；
   - 集结阶段有无主动解散指令（如 `.散阴冥`）以决定是否补充 `on_failure_steps`。
2. **Step 2（引擎双原语实现与单测）**：实现 `constraint_solver.py`、`bind_group`、`solve_permutation` 及完整单元测试 + 实录 1:1 E2E 回放测试。
3. **Step 3（前端适配与模板合入）**：补齐前端 JSON 锁与步骤标签展示，合入 `dungeon_yinming_zhidi` 模板并在本地浏览器完成页面冒烟验证。
4. **Step 4（实机灰度验证）**：在修仙群用两个跨主魂元婴号跑通 1~2 局，检查 `PlaybookRunStep` 中的 `matched_rules`、`confidence` 与 `matched_account_ids` 审计日志，按实机新语料微调 JSON 规则即可。
