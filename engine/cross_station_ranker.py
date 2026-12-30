"""跨站统一评分与 Magpie `group/<model>` 运营商优先级规划（Layer 2：仅依赖标准库 + Layer 1–2）。

设计原则（分层双闭环）：
1. **站内细选**：各中转站独立使用 `channel_ranker.rank_candidates` + `select_pool` 选出站内最优池，
   在双站互备场景下可将站内目标池收窄至 1–2 条极致低价高缓渠道，最大化 Prompt Cache 命中；
2. **站间粗排**：将各站选池综合分乘以实时人民币充值汇率（`FX_CNY/USD`）归一为同口径 `pool_score_cny`，
   仅对 `group/<model>.members` 中的付费中转层做优先级重排；
3. **三道护栏**：
   - 分层绝对不可倒挂：`free → subscription → paid_relay`；
   - 遥测信任门：缺少 24h 缓存实测且无本地实测命中的站（`has_verified_telemetry=False`）禁止取代已验证主站，
     杜绝「挂牌腰斩但实测 0% 缓存导致实付倒挂」陷阱；
   - 宽滞回带 + 连续确认：备站须比现任主站便宜至少 `hysteresis_pct`（默认 15%）且满足连续胜出轮次
     `min_consecutive_wins` 才翻转主备顺序，避免频繁切站击穿上下文缓存。
"""
from __future__ import annotations

import copy
import math
import statistics
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Any

from . import channel_ranker, latency_gate

DEFAULT_FX_CNY_PER_USD = 6.72
DEFAULT_HYSTERESIS_PCT = 0.15
DEFAULT_NARROW_POOL_CAPACITY = 2
DEFAULT_MIN_TELEMETRY_COVERAGE = 0.50
DEFAULT_MIN_BALANCE_USD = 0.05

FREE_PROVIDER_SUFFIXES = ("free",)
SUBSCRIPTION_PROVIDER_PREFIXES = (
    "workbuddy",
    "trae",
    "zcode",
    "opencode",
    "openrouter",
    "codex",
    "gemini-app",
    "mify",
)
PAID_RELAY_STATIONS = frozenset({
    "a6api",
    "9key",
    "humanwill",
    "bytecat",
    "chuanapi",
    "chuanan",
    "jiji",
    "hyperapi",
    "yan+",
    "yanplus",
})


def classify_member_tier(member_ref: str) -> str:
    """将 Magpie group 成员引用分为 `free` | `subscription` | `paid_relay`。"""
    ref = str(member_ref or "").strip()
    prov, _, model = ref.partition("/")
    pl = prov.lower()
    ml = model.lower()
    if any(pl.endswith(suf) for suf in FREE_PROVIDER_SUFFIXES):
        return "free"
    if ml.endswith(":free") or ml.endswith("-free") or ml.endswith("-trial"):
        return "free"
    if pl in PAID_RELAY_STATIONS:
        return "paid_relay"
    if any(pl == pref or pl.startswith(pref + "-") for pref in SUBSCRIPTION_PROVIDER_PREFIXES):
        return "subscription"
    return "paid_relay"


def member_station_id(member_ref: str) -> str:
    prov, _, _ = str(member_ref or "").strip().partition("/")
    return prov.lower()


@dataclass(frozen=True)
class StationModelScore:
    """单站单模型的跨站可比评分摘要。"""

    station_id: str
    model: str
    fx_cny_per_usd: float
    rows_count: int
    eligible_count: int
    pool_size: int
    pool_eff_cost_usd: float | None
    best_eff_cost_usd: float | None
    pool_score_usd: float | None
    pool_score_cny: float | None
    avg_hit_pct: float | None
    telemetry_coverage: float
    has_verified_telemetry: bool
    med_ttft_ms: float | None
    avg_tps: float | None
    balance_usd: float | None = None
    top_channel_ids: tuple[int, ...] = ()
    narrow_pool_target: tuple[int, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def evaluate_station_rows(
    station_id: str,
    rows: Sequence[Mapping[str, Any]],
    model: str,
    *,
    fx_cny_per_usd: float = DEFAULT_FX_CNY_PER_USD,
    now_ts: float | None = None,
    clear_a6_id_lists: bool = False,
    measured_hit: float | None = None,
    balance_usd: float | None = None,
    narrow_capacity: int = DEFAULT_NARROW_POOL_CAPACITY,
    min_telemetry_coverage: float = DEFAULT_MIN_TELEMETRY_COVERAGE,
) -> StationModelScore:
    """用同一套 `channel_ranker` 核对单站原始市场行打分并输出跨站可比标量。"""
    ts = time.time() if now_ts is None else float(now_ts)
    fx = float(fx_cny_per_usd) if (fx_cny_per_usd and fx_cny_per_usd > 0) else DEFAULT_FX_CNY_PER_USD
    if not rows:
        return StationModelScore(
            station_id=station_id,
            model=model,
            fx_cny_per_usd=fx,
            rows_count=0,
            eligible_count=0,
            pool_size=0,
            pool_eff_cost_usd=None,
            best_eff_cost_usd=None,
            pool_score_usd=None,
            pool_score_cny=None,
            avg_hit_pct=None,
            telemetry_coverage=0.0,
            has_verified_telemetry=False,
            med_ttft_ms=None,
            avg_tps=None,
            balance_usd=balance_usd,
        )

    baseline = latency_gate.model_baseline(rows, model)
    if clear_a6_id_lists:
        orig_sc = channel_ranker.SHORT_CONTEXT_CHANNELS
        orig_pi = channel_ranker.PROMPT_INJECTED_CHANNELS
        try:
            channel_ranker.SHORT_CONTEXT_CHANNELS = {}
            channel_ranker.PROMPT_INJECTED_CHANNELS = {}
            ranked = channel_ranker.rank_candidates(rows, baseline=baseline, now=ts)
        finally:
            channel_ranker.SHORT_CONTEXT_CHANNELS = orig_sc
            channel_ranker.PROMPT_INJECTED_CHANNELS = orig_pi
    else:
        ranked = channel_ranker.rank_candidates(rows, baseline=baseline, now=ts)

    eligible = [c for c in ranked if c.eligible]
    sel = channel_ranker.select_pool(ranked)
    cap = max(1, int(narrow_capacity))
    narrow = channel_ranker.select_pool(ranked, target_min=1, target_max=cap, capacity=cap)
    by_id = {c.channel_id: c for c in eligible}
    row_by_id = {
        int(r["channel_id"]): r
        for r in rows
        if isinstance(r, Mapping) and r.get("channel_id") is not None
    }
    pool_cands = [by_id[cid] for cid in sel.target if cid in by_id]
    if not pool_cands:
        return StationModelScore(
            station_id=station_id,
            model=model,
            fx_cny_per_usd=fx,
            rows_count=len(rows),
            eligible_count=len(eligible),
            pool_size=0,
            pool_eff_cost_usd=None,
            best_eff_cost_usd=None,
            pool_score_usd=None,
            pool_score_cny=None,
            avg_hit_pct=None,
            telemetry_coverage=0.0,
            has_verified_telemetry=False,
            med_ttft_ms=None,
            avg_tps=None,
            balance_usd=balance_usd,
        )

    pool_rows = [row_by_id[c.channel_id] for c in pool_cands if c.channel_id in row_by_id]
    effs = [c.eff_cost for c in pool_cands if c.eff_cost is not None and math.isfinite(c.eff_cost)]
    scores = [c.score for c in pool_cands if math.isfinite(c.score)]
    hits = [
        float(r["cache_hit_rate_24h"]) / 100.0
        for r in pool_rows
        if r.get("cache_hit_rate_24h") is not None and not isinstance(r.get("cache_hit_rate_24h"), bool)
    ]
    ttfts = [
        float(r["p50_ttft_ms"])
        for r in pool_rows
        if r.get("p50_ttft_ms") is not None and not isinstance(r.get("p50_ttft_ms"), bool) and float(r["p50_ttft_ms"]) > 0
    ]
    tpss = [
        float(r["throughput_tps"])
        for r in pool_rows
        if r.get("throughput_tps") is not None and not isinstance(r.get("throughput_tps"), bool) and float(r["throughput_tps"]) > 0
    ]

    pool_eff_mean = statistics.mean(effs) if effs else None
    pool_score_mean = statistics.mean(scores) if scores else None
    pool_score_cny = (pool_score_mean * fx) if pool_score_mean is not None else None
    coverage = len(hits) / len(pool_rows) if pool_rows else 0.0
    has_measured = measured_hit is not None and not isinstance(measured_hit, bool) and 0.0 <= float(measured_hit) <= 1.0
    verified = has_measured or (coverage >= min_telemetry_coverage and len(ttfts) >= max(1, len(pool_rows) // 2))

    avg_hit = (float(measured_hit) * 100.0) if has_measured else (statistics.mean(hits) if hits else None)
    return StationModelScore(
        station_id=station_id,
        model=model,
        fx_cny_per_usd=fx,
        rows_count=len(rows),
        eligible_count=len(eligible),
        pool_size=len(pool_cands),
        pool_eff_cost_usd=round(pool_eff_mean, 7) if pool_eff_mean is not None else None,
        best_eff_cost_usd=round(pool_cands[0].eff_cost, 7) if pool_cands[0].eff_cost is not None else None,
        pool_score_usd=round(pool_score_mean, 7) if pool_score_mean is not None else None,
        pool_score_cny=round(pool_score_cny, 7) if pool_score_cny is not None else None,
        avg_hit_pct=round(avg_hit, 1) if avg_hit is not None else None,
        telemetry_coverage=round(coverage, 3),
        has_verified_telemetry=verified,
        med_ttft_ms=round(statistics.median(ttfts), 1) if ttfts else None,
        avg_tps=round(statistics.mean(tpss), 1) if tpss else None,
        balance_usd=balance_usd,
        top_channel_ids=tuple(c.channel_id for c in pool_cands[:5]),
        narrow_pool_target=tuple(narrow.target),
    )


@dataclass(frozen=True)
class GroupOrderPlan:
    """单个 Magpie `group/<id>` 的跨站优先级规划结果。"""

    group_id: str
    current_members: tuple[str, ...]
    planned_members: tuple[str, ...]
    changed: bool
    reason: str
    incumbent_station: str | None
    recommended_station: str | None
    savings_pct: float | None
    telemetry_blocked: bool = False
    streak_count: int = 0
    station_scores: Mapping[str, StationModelScore] = None  # type: ignore[assignment]

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "current_members": list(self.current_members),
            "planned_members": list(self.planned_members),
            "changed": self.changed,
            "reason": self.reason,
            "incumbent_station": self.incumbent_station,
            "recommended_station": self.recommended_station,
            "savings_pct": self.savings_pct,
            "telemetry_blocked": self.telemetry_blocked,
            "streak_count": self.streak_count,
            "station_scores": {k: v.to_dict() for k, v in (self.station_scores or {}).items()},
        }


def plan_group_order(
    group_id: str,
    current_members: Sequence[str],
    station_scores: Mapping[str, StationModelScore],
    *,
    hysteresis_pct: float = DEFAULT_HYSTERESIS_PCT,
    min_consecutive_wins: int = 1,
    prev_streak: Mapping[str, Any] | None = None,
    require_telemetry: bool = True,
    min_balance_usd: float = DEFAULT_MIN_BALANCE_USD,
) -> GroupOrderPlan:
    """按分层护栏 + 汇率折合综合分 + 滞回带规划单个 group 的成员顺序。

    保证：
    - `free` 永远在 `subscription` 之前，`subscription` 永远在 `paid_relay` 之前；
    - 仅重排 `paid_relay` 段内可比较的付费站点；
    - 若竞争站缺少实测遥测且现任主站已有遥测，禁止盲切（`telemetry_blocked=True`）；
    - 竞争站必须比现任主站便宜 `>= hysteresis_pct` 且连续胜出 `>= min_consecutive_wins` 才触发换主。
    """
    cur = tuple(str(m).strip() for m in current_members if str(m).strip())
    free_tier = [m for m in cur if classify_member_tier(m) == "free"]
    sub_tier = [m for m in cur if classify_member_tier(m) == "subscription"]
    paid_tier = [m for m in cur if classify_member_tier(m) == "paid_relay"]

    # 按站聚合付费成员（保序：同站多模型变体如 a6api/ds-1214, a6api/ds-1017 整块移动）
    paid_by_station: dict[str, list[str]] = {}
    paid_station_order: list[str] = []
    for ref in paid_tier:
        sid = member_station_id(ref)
        if sid not in paid_by_station:
            paid_by_station[sid] = []
            paid_station_order.append(sid)
        paid_by_station[sid].append(ref)

    scored_paid = [
        sid for sid in paid_station_order
        if sid in station_scores and station_scores[sid].pool_score_cny is not None
    ]
    if len(scored_paid) < 2:
        # 即使 group 内目前只配了 1 个付费站，仍算出全候选站中的推荐站供观测报告展示
        all_scored = [
            sc for sc in station_scores.values()
            if sc.pool_score_cny is not None
        ]
        all_scored.sort(key=lambda s: (s.pool_score_cny or math.inf, s.station_id))
        incumbent = paid_station_order[0] if paid_station_order else None
        best_any = all_scored[0].station_id if all_scored else incumbent
        savings = None
        if incumbent and best_any and incumbent != best_any:
            inc_sc = station_scores.get(incumbent)
            best_sc = station_scores.get(best_any)
            if inc_sc and best_sc and inc_sc.pool_score_cny and best_sc.pool_score_cny:
                savings = round((1.0 - best_sc.pool_score_cny / inc_sc.pool_score_cny) * 100.0, 1)
        return GroupOrderPlan(
            group_id=group_id,
            current_members=cur,
            planned_members=cur,
            changed=False,
            reason="single_paid_station_in_group",
            incumbent_station=incumbent,
            recommended_station=best_any,
            savings_pct=savings,
            telemetry_blocked=bool(
                best_any and best_any in station_scores
                and require_telemetry
                and not station_scores[best_any].has_verified_telemetry
            ),
            streak_count=0,
            station_scores=dict(station_scores),
        )

    incumbent = scored_paid[0]
    inc_score = station_scores[incumbent]
    assert inc_score.pool_score_cny is not None

    # 在所有可评付费站中按 pool_score_cny 升序找最优竞争者
    ranked_stations = sorted(
        scored_paid,
        key=lambda sid: (station_scores[sid].pool_score_cny or math.inf, sid),
    )
    challenger = ranked_stations[0]
    chal_score = station_scores[challenger]
    assert chal_score.pool_score_cny is not None

    if challenger == incumbent:
        # 现任主站已是最优；但仍按便宜到贵排好其余备站，不改动现任主站
        other_paid = [sid for sid in ranked_stations if sid != incumbent]
        unscored = [sid for sid in paid_station_order if sid not in scored_paid]
        new_paid_order = [incumbent, *other_paid, *unscored]
        planned = tuple(
            free_tier
            + sub_tier
            + [ref for sid in new_paid_order for ref in paid_by_station[sid]]
        )
        return GroupOrderPlan(
            group_id=group_id,
            current_members=cur,
            planned_members=planned,
            changed=(planned != cur),
            reason="incumbent_already_best",
            incumbent_station=incumbent,
            recommended_station=incumbent,
            savings_pct=0.0,
            telemetry_blocked=False,
            streak_count=0,
            station_scores=dict(station_scores),
        )

    savings_ratio = 1.0 - (chal_score.pool_score_cny / inc_score.pool_score_cny)
    savings_pct = round(savings_ratio * 100.0, 1)

    if chal_score.balance_usd is not None and chal_score.balance_usd < float(min_balance_usd):
        return GroupOrderPlan(
            group_id=group_id,
            current_members=cur,
            planned_members=cur,
            changed=False,
            reason=f"hold:low_balance({challenger}=${chal_score.balance_usd:.2f},savings={savings_pct:+.1f}%)",
            incumbent_station=incumbent,
            recommended_station=challenger,
            savings_pct=savings_pct,
            telemetry_blocked=False,
            streak_count=0,
            station_scores=dict(station_scores),
        )

    if require_telemetry and inc_score.has_verified_telemetry and not chal_score.has_verified_telemetry:
        return GroupOrderPlan(
            group_id=group_id,
            current_members=cur,
            planned_members=cur,
            changed=False,
            reason=f"hold:telemetry_unverified({challenger},savings={savings_pct:+.1f}%)",
            incumbent_station=incumbent,
            recommended_station=challenger,
            savings_pct=savings_pct,
            telemetry_blocked=True,
            streak_count=0,
            station_scores=dict(station_scores),
        )

    if savings_ratio < float(hysteresis_pct):
        return GroupOrderPlan(
            group_id=group_id,
            current_members=cur,
            planned_members=cur,
            changed=False,
            reason=f"hold:within_hysteresis({savings_pct:.1f}%<{hysteresis_pct * 100:.0f}%)",
            incumbent_station=incumbent,
            recommended_station=incumbent,
            savings_pct=savings_pct,
            telemetry_blocked=False,
            streak_count=0,
            station_scores=dict(station_scores),
        )

    prev_winner = str((prev_streak or {}).get("winner") or "")
    prev_count = int((prev_streak or {}).get("count") or 0)
    streak = (prev_count + 1) if prev_winner == challenger else 1
    if streak < max(1, int(min_consecutive_wins)):
        return GroupOrderPlan(
            group_id=group_id,
            current_members=cur,
            planned_members=cur,
            changed=False,
            reason=f"hold:confirm_streak({challenger} {streak}/{min_consecutive_wins},savings={savings_pct:.1f}%)",
            incumbent_station=incumbent,
            recommended_station=challenger,
            savings_pct=savings_pct,
            telemetry_blocked=False,
            streak_count=streak,
            station_scores=dict(station_scores),
        )

    unscored = [sid for sid in paid_station_order if sid not in scored_paid]
    new_paid_order = [*ranked_stations, *unscored]
    planned = tuple(
        free_tier
        + sub_tier
        + [ref for sid in new_paid_order for ref in paid_by_station[sid]]
    )
    return GroupOrderPlan(
        group_id=group_id,
        current_members=cur,
        planned_members=planned,
        changed=(planned != cur),
        reason=f"promote:{challenger}_over_{incumbent}(savings={savings_pct:.1f}%)",
        incumbent_station=incumbent,
        recommended_station=challenger,
        savings_pct=savings_pct,
        telemetry_blocked=False,
        streak_count=streak,
        station_scores=dict(station_scores),
    )


def apply_group_plans_to_providers_doc(
    providers_doc: Mapping[str, Any],
    plans: Sequence[GroupOrderPlan],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """将变更的 `GroupOrderPlan` 写回 `providers.json` 文档副本，返回 `(new_doc, changes)`。"""
    doc = copy.deepcopy(dict(providers_doc))
    plan_by_id = {p.group_id: p for p in plans if p.changed}
    changes: list[dict[str, Any]] = []
    for group in doc.get("groups") or []:
        if not isinstance(group, dict):
            continue
        gid = str(group.get("id") or "").strip()
        plan = plan_by_id.get(gid)
        if plan is None:
            continue
        before = list(group.get("members") or [])
        after = list(plan.planned_members)
        if before != after:
            group["members"] = after
            changes.append({
                "group_id": gid,
                "before": before,
                "after": after,
                "reason": plan.reason,
            })
    return doc, changes


__all__ = [
    "DEFAULT_FX_CNY_PER_USD",
    "DEFAULT_HYSTERESIS_PCT",
    "DEFAULT_MIN_TELEMETRY_COVERAGE",
    "DEFAULT_NARROW_POOL_CAPACITY",
    "GroupOrderPlan",
    "PAID_RELAY_STATIONS",
    "StationModelScore",
    "apply_group_plans_to_providers_doc",
    "classify_member_tier",
    "evaluate_station_rows",
    "member_station_id",
    "plan_group_order",
]
