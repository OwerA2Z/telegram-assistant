"""
有限域全排列约束求解器（纯函数、确定性、零业务硬编码）。

用于 Playbook `solve_permutation` 步骤原语：
- 给定 N 个有序槽位（2 <= N <= 6）与 N 个互斥实体，枚举全部 N! 个排列；
- 使用 9 种声明式原子谓词过滤满足所有命中约束的合法排列集合；
- 支持可选的通用实体代价表（entity_costs）按最小期望代价择优，以及可选的已排除槽位（excluded_slots）避免重复命中已试错槽位；
- 不变量：任意正常返回的 chosen_slot 必然属于 slots 白名单，绝不向外泄漏非法或未受控字符串。
"""

from __future__ import annotations

import itertools
import math
from typing import Any, Literal, Optional

MIN_PERMUTATION_SLOTS = 2
MAX_PERMUTATION_SLOTS = 6
MAX_CONSTRAINT_RULES = 100

VALID_PERMUTATION_OPS = frozenset(
    {
        "at",
        "not_at",
        "in_slots",
        "not_in_slots",
        "relative_offset",
        "before",
        "after",
        "adjacent",
        "not_adjacent",
    }
)
SINGLE_SLOT_OPS = frozenset({"at", "not_at"})
MULTI_SLOT_OPS = frozenset({"in_slots", "not_in_slots"})
SLOT_OPS = SINGLE_SLOT_OPS | MULTI_SLOT_OPS
RELATION_OPS = frozenset(
    {"relative_offset", "before", "after", "adjacent", "not_adjacent"}
)


def _resolve_safe_fallback_slot(
    default_value: Optional[str],
    slots: list[str],
    slot_to_idx: dict[str, int],
    excluded_set: Optional[set[str]] = None,
) -> tuple[str, bool]:
    """将默认值收口到 slots 白名单，非法默认值强制拒绝并回退至 slots[0]（优先避开 excluded_set）。"""
    ex = excluded_set or set()
    remaining = [s for s in slots if s not in ex]
    fallback_first = remaining[0] if remaining else slots[0]
    if default_value is None:
        return fallback_first, False
    if type(default_value) is not str:
        return fallback_first, True
    cleaned = default_value.strip()
    if cleaned in slot_to_idx:
        if cleaned in ex and remaining:
            return remaining[0], False
        return cleaned, False
    return fallback_first, True


def _normalize_entity_costs(
    entity_costs: Optional[dict[str, float]],
    clean_entities: list[str],
    seen_entities: set[str],
) -> Optional[list[float]]:
    """校验并规范化实体代价向量（按 clean_entities 顺序）；未传入时返回 None。"""
    if entity_costs is None:
        return None
    if not isinstance(entity_costs, dict) or not entity_costs:
        raise ValueError("entity_costs 必须为非空字典")
    parsed: dict[str, float] = {}
    for raw_k, raw_v in entity_costs.items():
        if type(raw_k) is not str or not raw_k.strip():
            raise ValueError("entity_costs 的键必须为非空字符串")
        ck = raw_k.strip()
        if ck not in seen_entities:
            raise ValueError(f"entity_costs 中的实体 '{ck}' 不在 entities 中")
        if ck in parsed:
            raise ValueError(f"entity_costs 包含重复实体键 '{ck}'")
        if type(raw_v) not in (int, float):
            raise ValueError(f"entity_costs['{ck}'] 必须为有限非负数字（严禁布尔值或字符串）")
        fv = float(raw_v)
        if not math.isfinite(fv) or fv < 0.0:
            raise ValueError(f"entity_costs['{ck}'] 必须为有限非负数字")
        parsed[ck] = fv
    return [parsed.get(ent, 0.0) for ent in clean_entities]


def _normalize_excluded_slots(
    excluded_slots: Optional[list[str]],
    slot_to_idx: dict[str, int],
) -> list[str]:
    """将待排除槽位收口到 slots 白名单并去重保序，忽略非法或越界项。"""
    if not excluded_slots or not isinstance(excluded_slots, list):
        return []
    result: list[str] = []
    seen: set[str] = set()
    for raw in excluded_slots:
        if type(raw) is not str:
            continue
        cs = raw.strip()
        if cs in slot_to_idx and cs not in seen:
            seen.add(cs)
            result.append(cs)
    return result


def _eval_constraint(
    pos: dict[str, int],
    constraint: dict[str, Any],
    slot_to_idx: dict[str, int],
) -> bool:
    op = constraint["op"]
    entity = constraint["entity"]
    ent_pos = pos[entity]

    if op == "at":
        return ent_pos == slot_to_idx[constraint["slots"][0]]
    if op == "not_at":
        return ent_pos != slot_to_idx[constraint["slots"][0]]
    if op == "in_slots":
        return ent_pos in {slot_to_idx[s] for s in constraint["slots"]}
    if op == "not_in_slots":
        return ent_pos not in {slot_to_idx[s] for s in constraint["slots"]}

    ref_pos = pos[constraint["ref_entity"]]
    if op == "relative_offset":
        return ent_pos - ref_pos == int(constraint["offset"])
    if op == "before":
        return ent_pos < ref_pos
    if op == "after":
        return ent_pos > ref_pos
    if op == "adjacent":
        return abs(ent_pos - ref_pos) == 1
    if op == "not_adjacent":
        return abs(ent_pos - ref_pos) != 1

    raise ValueError(f"不支持的约束谓词: {op}")


def solve_permutation_constraints(
    *,
    slots: list[str],
    entities: list[str],
    query_entity: str,
    active_constraints: list[dict[str, Any]],
    tie_breaker: Literal["highest_frequency", "first_slot"] = "highest_frequency",
    default_value: Optional[str] = None,
    on_unsatisfiable: Literal["use_default", "fail"] = "use_default",
    entity_costs: Optional[dict[str, float]] = None,
    excluded_slots: Optional[list[str]] = None,
) -> dict[str, Any]:
    """
    在有限域全排列上求解满足全部 active_constraints 的最优槽位。

    返回字典包含：
    - chosen_slot: str (必在 slots 内)
    - matched_rules: list[str]
    - valid_permutations_count: int
    - slot_frequencies: dict[str, int]
    - slot_expected_costs: Optional[dict[str, float]]
    - excluded_slots: list[str]
    - confidence: float
    - fallback_used: bool
    - fallback_reason: Optional[str] ("no_rules_matched" | "unsatisfiable" | None)
    - default_value_rejected: bool
    """
    if (
        not isinstance(slots, list)
        or not (MIN_PERMUTATION_SLOTS <= len(slots) <= MAX_PERMUTATION_SLOTS)
    ):
        raise ValueError(
            f"slots 长度必须在 {MIN_PERMUTATION_SLOTS}..{MAX_PERMUTATION_SLOTS} 之间"
        )
    if not isinstance(entities, list) or len(entities) != len(slots):
        raise ValueError("entities 长度必须与 slots 相同")

    clean_slots: list[str] = []
    seen_slots: set[str] = set()
    for s in slots:
        if type(s) is not str or not s.strip():
            raise ValueError("slots 中的每一项必须为非空字符串")
        cs = s.strip()
        if cs in seen_slots:
            raise ValueError(f"slots 不允许重复项 '{cs}'")
        seen_slots.add(cs)
        clean_slots.append(cs)

    clean_entities: list[str] = []
    seen_entities: set[str] = set()
    for e in entities:
        if type(e) is not str or not e.strip():
            raise ValueError("entities 中的每一项必须为非空字符串")
        ce = e.strip()
        if ce in seen_entities:
            raise ValueError(f"entities 不允许重复项 '{ce}'")
        seen_entities.add(ce)
        clean_entities.append(ce)

    if type(query_entity) is not str or query_entity.strip() not in seen_entities:
        raise ValueError(f"query_entity '{query_entity}' 必须在 entities 中")
    q_entity = query_entity.strip()

    if tie_breaker not in ("highest_frequency", "first_slot"):
        raise ValueError(f"不支持的 tie_breaker '{tie_breaker}'")
    if on_unsatisfiable not in ("use_default", "fail"):
        raise ValueError(f"不支持的 on_unsatisfiable '{on_unsatisfiable}'")

    n = len(clean_slots)
    slot_to_idx = {s: i for i, s in enumerate(clean_slots)}

    cost_vec = _normalize_entity_costs(entity_costs, clean_entities, seen_entities)
    clean_excluded = _normalize_excluded_slots(excluded_slots, slot_to_idx)
    excluded_set = set(clean_excluded)
    excluded_indices = {slot_to_idx[s] for s in clean_excluded}

    normalized_constraints: list[dict[str, Any]] = []
    matched_rules: list[str] = []
    for c in active_constraints or []:
        if not isinstance(c, dict):
            raise ValueError("约束项必须为字典")
        op = c.get("op")
        if op not in VALID_PERMUTATION_OPS:
            raise ValueError(f"不支持的约束谓词 '{op}'")
        ent = str(c.get("entity") or "").strip()
        if ent not in seen_entities:
            raise ValueError(f"约束实体 '{ent}' 不在 entities 中")

        norm_c: dict[str, Any] = {"op": op, "entity": ent}
        if op in SLOT_OPS:
            raw_c_slots = c.get("slots")
            if not isinstance(raw_c_slots, list) or not raw_c_slots:
                raise ValueError(f"谓词 '{op}' 必须指定非空 slots")
            c_slots = [str(x).strip() for x in raw_c_slots]
            if op in SINGLE_SLOT_OPS and len(c_slots) != 1:
                raise ValueError(f"谓词 '{op}' 的 slots 长度必须为 1")
            for cs in c_slots:
                if cs not in slot_to_idx:
                    raise ValueError(f"约束槽位 '{cs}' 不在 slots 中")
            norm_c["slots"] = c_slots
        else:
            ref_ent = str(c.get("ref_entity") or "").strip()
            if ref_ent not in seen_entities or ref_ent == ent:
                raise ValueError(
                    f"谓词 '{op}' 必须指定与 entity 不同的有效 ref_entity"
                )
            norm_c["ref_entity"] = ref_ent
            if op == "relative_offset":
                raw_off = c.get("offset")
                if type(raw_off) is not int or raw_off == 0 or abs(raw_off) >= n:
                    raise ValueError(
                        f"relative_offset 的 offset 必须为非零整数且在 {-(n - 1)}..{n - 1} 之间"
                    )
                norm_c["offset"] = raw_off

        normalized_constraints.append(norm_c)
        pat_label = c.get("pattern")
        if isinstance(pat_label, str) and pat_label:
            matched_rules.append(pat_label)
        else:
            matched_rules.append(f"{op}:{ent}")

    # 零规则命中分支（若有已排除槽位，回退时优先避开已试错槽位）
    if not normalized_constraints:
        if on_unsatisfiable == "fail":
            raise ValueError("未命中任何约束规则且 on_unsatisfiable='fail'")
        chosen, dv_rejected = _resolve_safe_fallback_slot(
            default_value, clean_slots, slot_to_idx, excluded_set=excluded_set
        )
        return {
            "chosen_slot": chosen,
            "matched_rules": [],
            "valid_permutations_count": math.factorial(n),
            "slot_frequencies": {s: 0 for s in clean_slots},
            "slot_expected_costs": None,
            "excluded_slots": clean_excluded,
            "confidence": 0.0,
            "fallback_used": True,
            "fallback_reason": "no_rules_matched",
            "default_value_rejected": dv_rejected,
        }

    # 枚举全部 N! 排列并过滤（附加已排除槽位约束：目标实体不能落入已试错槽位）
    q_idx = clean_entities.index(q_entity)
    valid_perms: list[tuple[int, ...]] = []
    for perm in itertools.permutations(range(n)):
        if excluded_indices and perm[q_idx] in excluded_indices:
            continue
        pos = {clean_entities[i]: perm[i] for i in range(n)}
        if all(_eval_constraint(pos, c, slot_to_idx) for c in normalized_constraints):
            valid_perms.append(perm)

    # 约束冲突（无解）分支
    if not valid_perms:
        if on_unsatisfiable == "fail":
            raise ValueError("约束条件相互冲突，无满足全部约束的排列解")
        chosen, dv_rejected = _resolve_safe_fallback_slot(
            default_value, clean_slots, slot_to_idx, excluded_set=excluded_set
        )
        return {
            "chosen_slot": chosen,
            "matched_rules": matched_rules,
            "valid_permutations_count": 0,
            "slot_frequencies": {s: 0 for s in clean_slots},
            "slot_expected_costs": None,
            "excluded_slots": clean_excluded,
            "confidence": 0.0,
            "fallback_used": True,
            "fallback_reason": "unsatisfiable",
            "default_value_rejected": dv_rejected,
        }

    # 统计目标实体在各槽位的出现频次与可选期望代价，并在未排除候选槽位中择优
    counts = [0] * n
    cost_sums: Optional[list[float]] = [0.0] * n if cost_vec is not None else None
    for perm in valid_perms:
        counts[perm[q_idx]] += 1
        if cost_vec is not None and cost_sums is not None:
            for ent_i, slot_i in enumerate(perm):
                cost_sums[slot_i] += cost_vec[ent_i]

    slot_expected_costs: Optional[dict[str, float]] = None
    if cost_sums is not None:
        total_perms = len(valid_perms)
        slot_expected_costs = {
            clean_slots[i]: round(cost_sums[i] / total_perms, 4) for i in range(n)
        }

    preferred_default_idx: Optional[int] = None
    if type(default_value) is str:
        cleaned_default = default_value.strip()
        if cleaned_default in slot_to_idx:
            preferred_default_idx = slot_to_idx[cleaned_default]

    candidate_indices = [i for i in range(n) if i not in excluded_indices]
    if tie_breaker == "first_slot":
        best_idx = next(i for i in candidate_indices if counts[i] > 0)
    elif cost_sums is not None:
        # 传入 entity_costs 时按 (期望代价升序, 目标实体频次降序, 是否为合法默认槽位, 槽位序号升序) 确定性择优
        best_idx = min(
            candidate_indices,
            key=lambda i: (
                cost_sums[i],
                -counts[i],
                0 if (preferred_default_idx is not None and i == preferred_default_idx) else 1,
                i,
            ),
        )
    else:
        best_idx = min(
            candidate_indices,
            key=lambda i: (
                -counts[i],
                0 if (preferred_default_idx is not None and i == preferred_default_idx) else 1,
                i,
            ),
        )

    chosen = clean_slots[best_idx]
    confidence = round(counts[best_idx] / len(valid_perms), 4)
    return {
        "chosen_slot": chosen,
        "matched_rules": matched_rules,
        "valid_permutations_count": len(valid_perms),
        "slot_frequencies": {clean_slots[i]: counts[i] for i in range(n)},
        "slot_expected_costs": slot_expected_costs,
        "excluded_slots": clean_excluded,
        "confidence": confidence,
        "fallback_used": False,
        "fallback_reason": None,
        "default_value_rejected": False,
    }
