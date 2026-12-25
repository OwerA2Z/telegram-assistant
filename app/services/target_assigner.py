from collections import deque
import re
from typing import Any, Literal, Optional


_ATTR_SPLIT_RE = re.compile(r"[,，、/\s;；|]+")
_COST_COUNTER = -10000
_COST_NEUTRAL = -100


def parse_account_attrs(
    raw_value: Any,
    *,
    allow_multi_attr: bool = True,
) -> list[str]:
    """将账号 custom_vars 中的属性配置解析为去重有序列表。"""
    if raw_value is None:
        return []

    raw_items: list[str] = []
    if isinstance(raw_value, list):
        for item in raw_value:
            if item is not None:
                cleaned = str(item).strip()
                if cleaned:
                    raw_items.append(cleaned)
    elif isinstance(raw_value, str):
        for part in _ATTR_SPLIT_RE.split(raw_value.strip()):
            cleaned = part.strip()
            if cleaned:
                raw_items.append(cleaned)
    else:
        cleaned = str(raw_value).strip()
        if cleaned:
            raw_items.append(cleaned)

    deduped = list(dict.fromkeys(raw_items))
    if not allow_multi_attr and len(deduped) > 1:
        return deduped[:1]
    return deduped


def assign_targets_optimal(
    *,
    account_ids: list[int],
    account_attrs: dict[int, list[str]],
    targets: list[tuple[str, str]],
    counter_map: dict[str, list[str]],
    overflow_policy: Literal["weakest_first", "round_robin", "fixed_first"] = "weakest_first",
    unconfigured_policy: Literal["fallback_neutral", "fail"] = "fallback_neutral",
    account_labels: Optional[dict[int, str]] = None,
) -> dict[str, Any]:
    """
    通用无状态确定性二分图最优目标分配器：
    - 阶段 1（前 min(m, k) 席）：构造纯两档整权（克制=-10000，无克制=-100）最小费用流网络，
      按固定账号/目标遍历序建边并以严格 '<' 松弛执行 min(m, k) 次 SPFA 增广，
      确保不漏目标且在所有最大覆盖方案中严格最大化克制覆盖数（多灵根自动增广全局最优）；
    - 阶段 2（仅当 m > k 时溢出补位）：
      - weakest_first：存在无克制目标时优先增援无克制薄弱目标（能克制优先，再按人数与目标序）；
        若全部目标已有克制覆盖，严格按 (total_count[j], j) 优先补首位目标；
      - fixed_first：全部分配给首位目标；
      - round_robin：按溢出顺位轮询分配。
    """
    ordered_accounts: list[int] = []
    seen_acc: set[int] = set()
    for aid in account_ids:
        aid_int = int(aid)
        if aid_int not in seen_acc:
            seen_acc.add(aid_int)
            ordered_accounts.append(aid_int)
    if not ordered_accounts:
        raise ValueError("待分配账号列表不能为空")

    ordered_targets: list[tuple[str, str]] = []
    seen_targets: set[str] = set()
    for t_name, t_attr in targets:
        name_clean = str(t_name or "").strip()
        attr_clean = str(t_attr or "").strip()
        if not name_clean or not attr_clean:
            continue
        if name_clean not in seen_targets:
            seen_targets.add(name_clean)
            ordered_targets.append((name_clean, attr_clean))
    if not ordered_targets:
        raise ValueError("待分配目标列表不能为空")

    counter_lookup: dict[str, set[str]] = {}
    for k, vals in (counter_map or {}).items():
        k_clean = str(k or "").strip()
        if not k_clean:
            continue
        counter_lookup[k_clean] = {
            str(v).strip() for v in (vals or []) if str(v).strip()
        }

    normalized_attrs: dict[int, list[str]] = {}
    for aid in ordered_accounts:
        raw_list = account_attrs.get(aid) or []
        cleaned_list = [str(x).strip() for x in raw_list if str(x).strip()]
        normalized_attrs[aid] = list(dict.fromkeys(cleaned_list))
        if unconfigured_policy == "fail" and not normalized_attrs[aid]:
            raise ValueError(
                f"账号 ID={aid} 未配置匹配属性且 unconfigured_policy='fail'"
            )

    def _find_matched_attr(aid: int, target_attr: str) -> Optional[str]:
        for attr in normalized_attrs.get(aid, ()):
            if target_attr in counter_lookup.get(attr, set()):
                return attr
        return None

    m = len(ordered_accounts)
    k = len(ordered_targets)
    flow_target = min(m, k)

    # 阶段 1：固定顺序建图 + SPFA 最小费用流精确求解前 min(m, k) 席
    num_nodes = m + k + 2
    source = 0
    sink = m + k + 1
    adj: list[list[list[int]]] = [[] for _ in range(num_nodes)]

    def _add_edge(u: int, v: int, cap: int, cost: int) -> None:
        fwd_idx = len(adj[u])
        rev_idx = len(adj[v])
        adj[u].append([v, cap, cost, rev_idx])
        adj[v].append([u, 0, -cost, fwd_idx])

    for i in range(m):
        _add_edge(source, 1 + i, 1, 0)

    acc_edge_start: list[int] = [0] * m
    for i, aid in enumerate(ordered_accounts):
        u = 1 + i
        acc_edge_start[i] = len(adj[u])
        for j, (_t_name, t_attr) in enumerate(ordered_targets):
            matched_attr = _find_matched_attr(aid, t_attr)
            edge_cost = _COST_COUNTER if matched_attr is not None else _COST_NEUTRAL
            _add_edge(u, 1 + m + j, 1, edge_cost)

    for j in range(k):
        _add_edge(1 + m + j, sink, 1, 0)

    inf = 10**18
    for _ in range(flow_target):
        dist = [inf] * num_nodes
        in_queue = [False] * num_nodes
        parent_node = [-1] * num_nodes
        parent_edge = [-1] * num_nodes

        dist[source] = 0
        q: deque[int] = deque([source])
        in_queue[source] = True

        while q:
            u = q.popleft()
            in_queue[u] = False
            du = dist[u]
            for e_idx, edge in enumerate(adj[u]):
                v, cap, cost, _rev = edge
                if cap > 0 and du + cost < dist[v]:
                    dist[v] = du + cost
                    parent_node[v] = u
                    parent_edge[v] = e_idx
                    if not in_queue[v]:
                        q.append(v)
                        in_queue[v] = True

        if parent_node[sink] == -1:
            break

        curr = sink
        while curr != source:
            pu = parent_node[curr]
            pe = parent_edge[curr]
            rev_idx = adj[pu][pe][3]
            adj[pu][pe][1] -= 1
            adj[curr][rev_idx][1] += 1
            curr = pu

    assigned_target_idx: dict[int, int] = {}
    counter_count = [0] * k
    total_count = [0] * k

    for i, aid in enumerate(ordered_accounts):
        u = 1 + i
        start_idx = acc_edge_start[i]
        for j in range(k):
            edge = adj[u][start_idx + j]
            if edge[1] == 0:
                assigned_target_idx[i] = j
                total_count[j] += 1
                if _find_matched_attr(aid, ordered_targets[j][1]) is not None:
                    counter_count[j] += 1
                break

    # 阶段 2：当 m > k 时按既定策略分配剩余溢出账号
    unassigned_indices = [i for i in range(m) if i not in assigned_target_idx]
    for overflow_pos, i in enumerate(unassigned_indices):
        aid = ordered_accounts[i]
        if overflow_policy == "fixed_first":
            chosen_j = 0
        elif overflow_policy == "round_robin":
            chosen_j = overflow_pos % k
        else:
            weak_targets = [j for j in range(k) if counter_count[j] == 0]
            if weak_targets:
                chosen_j = min(
                    weak_targets,
                    key=lambda j: (
                        0 if _find_matched_attr(aid, ordered_targets[j][1]) is not None else 1,
                        total_count[j],
                        j,
                    ),
                )
            else:
                # 全部目标均已有克制覆盖时严格按人数与首位顺位补位
                chosen_j = min(range(k), key=lambda j: (total_count[j], j))

        assigned_target_idx[i] = chosen_j
        total_count[chosen_j] += 1
        if _find_matched_attr(aid, ordered_targets[chosen_j][1]) is not None:
            counter_count[chosen_j] += 1

    assignments: dict[int, dict[str, Any]] = {}
    summary_parts: list[str] = []
    for i, aid in enumerate(ordered_accounts):
        j = assigned_target_idx[i]
        t_name, t_attr = ordered_targets[j]
        matched_attr = _find_matched_attr(aid, t_attr)
        is_counter = matched_attr is not None
        assignments[aid] = {
            "target": t_name,
            "attr": t_attr,
            "matched_attr": matched_attr,
            "is_counter": is_counter,
        }
        label = (account_labels or {}).get(aid) or f"#{aid}"
        tag = f"克制:{matched_attr}" if is_counter else "兜底"
        summary_parts.append(f"{label}->{t_name}({t_attr},{tag})")

    return {
        "assignments": assignments,
        "targets": [{"target": t, "attr": a} for t, a in ordered_targets],
        "countered_targets": sum(1 for c in counter_count if c > 0),
        "total_targets": k,
        "summary": "; ".join(summary_parts),
    }
