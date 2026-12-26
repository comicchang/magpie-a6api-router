"""A6API 渠道证据、候选评分、目标成员选池与动态门槛派生引擎（Layer 1 纯算法层）。

从 `a6api_route_pin.py` 正交拆出，供 CLI（`a6api_route_pin`）、自动守卫
（`billing_autopilot`）与路由目录（`route_catalog`）共享单一真源：
- 零网络 I/O、零平台写操作、零 Layer 3 CLI 反向导入；
- 统一承担：名单门（`load_denylist` / `_gate_pass`）、报价证据新鲜度、
  峰谷画像只读解析、倍率证据与 `derive_pool_gates`、只读建议排序
  `rank_pin_candidates` 以及统一综合分目标成员 `member_target` / `member_targets`。
"""
from __future__ import annotations

import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import json
import math
from pathlib import Path
import statistics
import time
from typing import Any, Callable, Mapping

from . import a6api_measured_hits as _measured_mod
from . import a6api_pool_ops as _pool_ops
from . import channel_ranker as _cr
from . import latency_gate
from . import routing_policy

from .a6api_pool_gates_evidence import (
    DEFAULT_PEAK_PROFILE,
    DEFAULT_WORKLOAD,
    DENY_STATES,
    GUARD_VERDICTS_PATH,
    MAX_RATIO_CEILING,
    MAX_RATIO_FLOOR,
    POOL_BAD_FAILURE_CODES,
    POOL_MIN_RECENT_SUCCESS_RATE_BPS,
    POOL_MIN_SUCCESS_RATE_BPS,
    POOL_RECENT_SR_MIN_SAMPLES,
    ROUTE_FLOOR_QUANTUM_BPS,
    ROUTE_WRITE_WARN_STALE_S,
    SINK_STATES,
    SNAPSHOT_STALE_HOURS,
    TZ_SHANGHAI,
    _candidate_ratio,
    _cooling_state,
    _default_policy_bounds,
    _default_policy_overrides,
    _derive_recovery_gates,
    _fmt_denylist,
    _gate_pass,
    _num_or_none,
    _peak_ctx,
    _peak_worst_factor,
    _rate_bps,
    _ratio_ceiling,
    _row_pool_healthy,
    _row_ratio_evidence,
    _ttft_key,
    _workload,
    beijing_hour,
    derive_max_ratio,
    evidence_age_s,
    gates_evidence_stale,
    load_denylist,
    load_peak_profile,
    model_evidence_notes,
    peak_multiplier,
    ratio_ceiling_overflow,
    ratio_evidence,
    snapshot_age_hours,
)


Workload = _cr.Workload
cache_rate = _cr.cache_rate
effective_cost = _cr.effective_cost
number = _cr.number
prices = _cr.prices
quantile = _cr.quantile
rank_candidates = _cr.rank_candidates
rank_channels = _cr.rank_channels
select_pool = _cr.select_pool
short_context_excluded = _cr.short_context_excluded

_measured_hit = _measured_mod._measured_hit
_overlay_measured_cache_rates = _measured_mod.overlay_cache_rates
_epoch_of = _pool_ops._epoch_of
_num = _pool_ops._num


PRICE_ANCHOR_QUANTILE = 0.25

# 池宽只有一处真源（channel_ranker 的动态软池宽）：这里只做别名，不再独立定义数字。
POOL_TARGET_MIN = _cr.DEFAULT_TARGET_MIN
POOL_TARGET_MAX = _cr.DEFAULT_TARGET_MAX
POOL_OUTLIER_RATIO = 0.2
POOL_PROLONGED_COOLING_S = 600
POOL_FUSE_MAX = 1
POOL_FUSE_MIN_RECENT_SR_BPS = 9800
POOL_FUSE_MIN_SR24_BPS = 9900
# A6API 存在会话/前缀缓存亲和粘滞：一旦低价主渠抖动切到高价保险丝，后续数百请求会持续锁死在
# 高价渠道烧账单（2026-12-10 glm-5.4 事故）。因此保险丝层必须与主池紧对齐，绝不放进 2×–4× 高价渠。
POOL_FUSE_MAX_SPREAD = 1.65
POOL_FUSE_MAX_RAW_SPREAD = 1.35
POOL_COST_TIE_TOL = 0.01
MIN_SUCCESS_RATE = 9000
SUGGEST_TOPK = 4
GATE_DERIVED_FIELDS = ("max_ratio", "min_cache_hit_rate_bps")






def derive_pool_gates(
    rows: list[dict],
    model: str,
    *,
    target_min: int = POOL_TARGET_MIN,
    target_max: int = POOL_TARGET_MAX,
    measured_hit: Any = None,
    peak_ctx: dict | None = None,
    force_recovery: bool = False,
    overrides_fn: Callable[[str], dict] | None = None,
    bounds_fn: Callable[[str], tuple[float, float]] | None = None,
    deny_fn: Callable[[str], set[int]] | None = None,
) -> dict | None:
    """快照行 → 该模型的池门槛（价格收带 + 缓存地板），纯诊断/参考派生。"""
    lo = max(1, int(target_min))
    hi = max(lo, int(target_max))
    profile, _hour = _peak_ctx(peak_ctx)
    workload = _workload(None)
    override = (_default_policy_overrides if overrides_fn is None else overrides_fn)(model)
    pin_ratio = "max_ratio" in override
    pin_floor = "min_cache_hit_rate_bps" in override
    base_max_ratio, base_floor_bps = (_default_policy_bounds if bounds_fn is None else bounds_fn)(model)
    if pin_ratio and pin_floor and not force_recovery:
        return None
    derive_ratio_cap = base_max_ratio if pin_ratio else None
    derive_floor_cap = int(base_floor_bps) if pin_floor else None
    from . import peak_pricing

    entries: list[dict] = []
    healthy_skipped = 0
    deny_channels = set() if deny_fn is None else deny_fn(model)
    model_rows = [row for row in (rows or ()) if isinstance(row, dict) and row.get("model_name") == model]
    native_peak = peak_pricing.has_native_peak_metadata(model_rows)
    for row in model_rows:
        if not _row_pool_healthy(row, deny_channels):
            healthy_skipped += 1
            continue
        ratio = _candidate_ratio({"ratio": _row_ratio_evidence(row, at_ts=(peak_ctx.get("now") if isinstance(peak_ctx, Mapping) else None))})
        if ratio is None or ratio <= 0:
            continue
        try:
            px, _flags = prices(row, at_ts=(peak_ctx.get("now") if isinstance(peak_ctx, Mapping) else None))
            hit = _measured_hit(measured_hit, model, row.get("channel_id"), cache_rate(row, []))
            cost = effective_cost(px, hit, workload)
        except (TypeError, ValueError):
            continue
        try:
            ttft = number(row.get("p50_ttft_ms") or 0, "p50_ttft_ms")
        except (TypeError, ValueError):
            ttft = 0.0
        peak = 1.0 if (native_peak or row.get("peak_follow")) else _peak_worst_factor(profile, model, row.get("channel_id"))
        hit_known = (
            _measured_hit(measured_hit, model, row.get("channel_id"), None) is not None
            or row.get("cache_hit_rate_24h") is not None
        )
        entries.append({
            "channel_id": row.get("channel_id"),
            "ratio": ratio,
            "peak": peak,
            "eff_ratio": ratio * peak,
            "cost": cost * peak,
            "hit_bps": int(round(hit * 10000)),
            "hit_known": hit_known,
            "ttft": ttft if ttft > 0 else None,
        })
    if len(entries) < lo and healthy_skipped:
        entries = []
        for row in model_rows:
            if deny_channels and int(row.get("channel_id") or 0) in deny_channels:
                continue
            ratio = _candidate_ratio({"ratio": _row_ratio_evidence(row, at_ts=(peak_ctx.get("now") if isinstance(peak_ctx, Mapping) else None))})
            if ratio is None or ratio <= 0:
                continue
            try:
                px, _flags = prices(row, at_ts=(peak_ctx.get("now") if isinstance(peak_ctx, Mapping) else None))
                hit = _measured_hit(measured_hit, model, row.get("channel_id"), cache_rate(row, []))
                cost = effective_cost(px, hit, workload)
            except (TypeError, ValueError):
                continue
            try:
                ttft = number(row.get("p50_ttft_ms") or 0, "p50_ttft_ms")
            except (TypeError, ValueError):
                ttft = 0.0
            peak = 1.0 if (native_peak or row.get("peak_follow")) else _peak_worst_factor(profile, model, row.get("channel_id"))
            entries.append({
                "channel_id": row.get("channel_id"),
                "ratio": ratio,
                "peak": peak,
                "eff_ratio": ratio * peak,
                "cost": cost * peak,
                "hit_bps": int(round(hit * 10000)),
                "hit_known": (
                    _measured_hit(measured_hit, model, row.get("channel_id"), None) is not None
                    or row.get("cache_hit_rate_24h") is not None
                ),
                "ttft": ttft if ttft > 0 else None,
            })
    if len(entries) < lo:
        return None
    by_price = sorted(e["ratio"] for e in entries)
    median_ratio = by_price[len(by_price) // 2]
    cutoff = median_ratio * POOL_OUTLIER_RATIO
    entries = [e for e in entries if e["ratio"] >= cutoff] or entries
    pool_entries = list(entries)
    entries = [
        e for e in entries
        if e["eff_ratio"] <= base_max_ratio + 1e-9
        and (e["hit_bps"] >= base_floor_bps or not e["hit_known"])
    ]
    if len(entries) < lo:
        return _derive_recovery_gates(
            pool_entries, lo, hi, base_max_ratio, base_floor_bps,
            pin_ratio=pin_ratio, pin_floor=pin_floor, floor_cap=derive_floor_cap,
        )
    base_max_dec = Decimal(str(base_max_ratio))
    axes: list[tuple[Decimal, float]] = []
    if pin_ratio:
        axes.append((Decimal(str(base_max_ratio)), base_max_ratio))
    else:
        for value in sorted({_ratio_ceiling(e["eff_ratio"]) for e in entries}):
            axes.append((value, float(value)))
    feasible: list[tuple[float, float, int, Decimal, list[dict]]] = []
    for written, ceil in axes:
        if written > base_max_dec:
            continue
        if derive_ratio_cap is not None and written > Decimal(str(derive_ratio_cap)):
            continue
        inside = [e for e in entries if e["eff_ratio"] <= ceil + 1e-9]
        if len(inside) < lo:
            continue
        if pin_floor:
            floors = [int(base_floor_bps)]
        else:
            floors = sorted(
                {
                    (
                        max((e["hit_bps"] // ROUTE_FLOOR_QUANTUM_BPS) * ROUTE_FLOOR_QUANTUM_BPS, int(base_floor_bps))
                        if derive_floor_cap is None
                        else min(
                            max((e["hit_bps"] // ROUTE_FLOOR_QUANTUM_BPS) * ROUTE_FLOOR_QUANTUM_BPS, int(base_floor_bps)),
                            int(derive_floor_cap),
                        )
                    )
                    for e in inside
                },
                reverse=True,
            )
        for floor in floors:
            picked = (
                inside if pin_floor
                else [e for e in inside if e["hit_bps"] >= floor or not e["hit_known"]]
            )
            if len(picked) < lo:
                continue
            if len(picked) > hi:
                bumped = None
                for step in (1, 2):
                    cand = floor + step * ROUTE_FLOOR_QUANTUM_BPS
                    picked2 = [e for e in inside if e["hit_bps"] >= cand or not e["hit_known"]]
                    if lo <= len(picked2) <= hi:
                        bumped = (cand, picked2)
                        break
                if bumped is None:
                    break
                floor, picked = bumped
            mean_cost = sum(e["cost"] for e in picked) / len(picked)
            known = [e["ttft"] for e in picked if e["ttft"] is not None]
            mean_ttft = statistics.fmean(known) if known else math.inf
            feasible.append((mean_cost, mean_ttft, int(floor), written, picked))
    if not feasible:
        return _derive_recovery_gates(
            pool_entries, lo, hi, base_max_ratio, base_floor_bps,
            pin_ratio=pin_ratio, pin_floor=pin_floor, floor_cap=derive_floor_cap,
        )
    cheapest = min(p[0] for p in feasible)
    tied = [p for p in feasible if p[0] <= cheapest * (1.0 + POOL_COST_TIE_TOL) + 1e-12]
    mean_cost, mean_ttft, floor, written, picked = min(
        tied, key=lambda p: (p[1], -p[2], p[3], p[0])
    )
    picked.sort(key=lambda e: (e["cost"], -e["hit_bps"], _ttft_key(e)))
    gate = {
        "max_ratio": format(written, "f"),
        "min_cache_hit_rate_bps": int(floor),
        "count": len(picked),
        "ratio_ceiling": float(written),
        "hit_floor_bps": int(floor),
        "candidates": len(entries),
        "mean_effective_cost_ratio": round(mean_cost, 6),
        "channels": [e["channel_id"] for e in picked],
        "peak_priced": any(e["peak"] > 1.0 for e in entries),
        "recovery": False,
    }
    if mean_ttft != math.inf:
        gate["mean_ttft_ms"] = round(float(mean_ttft), 3)
    return gate


def _market_effective_cost(row: dict, workload: Workload, measured_hit: Any = None) -> float | None:
    try:
        p, flags = prices(row)
    except (TypeError, ValueError):
        return None
    try:
        hit = cache_rate(row, flags)
    except (TypeError, ValueError):
        hit = 0.0
    hit = _measured_hit(measured_hit, row.get("model_name"), row.get("channel_id"), hit)
    return effective_cost(p, hit, workload)


def price_anchor(
    rows: list[dict],
    model: str,
    workload: "Workload | None" = None,
    measured_hit: Any = None,
) -> dict:
    w = _workload(workload)
    costs = [
        c for c in (_market_effective_cost(r, w, measured_hit) for r in rows if r.get("model_name") == model)
        if c is not None
    ]
    if not costs:
        raise LookupError(f"模型 {model!r} 无可用有效成本行（n=0）")
    return {
        "p25": quantile(costs, PRICE_ANCHOR_QUANTILE),
        "median": statistics.median(costs),
        "best": min(costs),
        "n": len(costs),
    }


def _page_bound(
    rows: list[dict],
    model: str,
    ratio: float,
    workload: Workload,
    measured_hit: Any = None,
) -> float | None:
    if not ratio or ratio <= 0:
        return None
    try:
        anchor = price_anchor(rows, model, workload, measured_hit=measured_hit)
    except LookupError:
        return None
    return anchor["p25"] * ratio


def _low_success_exclusion(row: dict) -> str | None:
    seen = False
    for key in ("recent_success_rate", "success_rate_24h", "success_rate_7d"):
        value = _num(row.get(key))
        if value is None:
            continue
        seen = True
        if value >= MIN_SUCCESS_RATE:
            return None
    return "low_success_rate" if seen else None


def rank_pin_candidates(
    rows: list[dict],
    model: str,
    *,
    workload: "Workload | None" = None,
    measured_hit: Any = None,
    denylist: dict | None = None,
    topk: int | None = None,
    peak_ctx: dict | None = None,
) -> dict:
    """A6API 只读建议的唯一候选/排序源（plan 建议面、billing_autopilot 与 route_catalog 共用）。"""
    topk = SUGGEST_TOPK if topk is None else topk
    base = {"pins": [], "excluded": [], "candidates": [], "no_candidate": True}
    w = _workload(workload)
    banned = short_context_excluded(model)
    sink_ids = (
        {c for (m, c) in (denylist.get("sink") or set()) if m == model}
        if denylist else set()
    )
    excluded: list[dict] = []
    eligible: list[dict] = []
    for row in rows:
        if row.get("model_name") != model:
            continue
        cid = row.get("channel_id")
        why_low = _low_success_exclusion(row)
        if why_low:
            excluded.append({"channel_id": cid, "why": why_low})
            continue
        if cid in banned:
            excluded.append({"channel_id": cid, "why": "short_context"})
            continue
        if _cr.prompt_inject_description(row.get("description")):
            excluded.append({"channel_id": cid, "why": "prompt_injected_description"})
            continue
        if _cr.bait_description(row.get("description")):
            excluded.append({"channel_id": cid, "why": "bait_or_cross_model_description"})
            continue
        if denylist and not _gate_pass(model, cid, denylist):
            excluded.append({"channel_id": cid, "why": "denylist"})
            continue
        eligible.append(row)
    if not eligible:
        return {**base, "excluded": excluded}
    try:
        result = rank_channels(eligible, model, w, None)
    except ValueError:
        excluded.extend({"channel_id": r.get("channel_id"), "why": "ranker_ineligible"} for r in eligible)
        return {**base, "excluded": excluded}
    for e in result.get("excluded") or []:
        excluded.append({"channel_id": e.get("channel_id"), "why": str(e.get("reason") or "ranker_ineligible")})
    peak_profile, peak_hour = _peak_ctx(peak_ctx)
    baseline = latency_gate.model_baseline(rows, model)
    median_ttft = baseline.get("median_ms")
    median_tps = baseline.get("tps_median")
    candidates: list[dict] = []
    for rank in result["ranking"]:
        cid = rank.get("channel_id")
        hit = _measured_hit(measured_hit, model, cid, rank["claimed_hit_rate"])
        cost = effective_cost(rank["prices_usd_per_million"], hit, w)
        factor = peak_multiplier(peak_profile, model, cid, peak_hour)
        raw_ttft = rank.get("p50_ttft_ms")
        ttft = None if isinstance(raw_ttft, bool) else _num_or_none(raw_ttft)
        ttft_int = int(ttft) if ttft is not None and ttft > 0 else None
        tps_value = latency_gate.tps(rank)
        penalty = latency_gate.suggestion_factor(ttft_int, median_ttft, tps_value, median_tps)
        entry = {
            "channel_id": cid,
            "effective_cost": cost * factor if factor > 1.0 else cost,
            "score": rank["score"],
            "hit": hit,
            "claimed_hit_rate": rank["claimed_hit_rate"],
            "cost_usd": rank["cost_usd"],
            "success_adjusted_cost": rank["full_retry_cost_upper_scenario_usd"],
            "sink": cid in sink_ids,
            "flags": list(rank["flags"]),
            "supplier": rank.get("supplier"),
        }
        if factor > 1.0:
            entry["peak_multiplier"] = factor
        if penalty > 1.0:
            entry["latency_factor"] = round(penalty, 4)
        entry["sort_cost"] = entry["effective_cost"] * penalty
        candidates.append(entry)
    candidates.sort(key=lambda c: (c["sink"], c["sort_cost"], -c["score"], str(c["channel_id"])))
    pins = [c["channel_id"] for c in candidates[:max(1, int(topk))]]
    return {**base, "pins": pins, "excluded": excluded, "candidates": candidates, "no_candidate": not pins}


def _member_candidate_rows(
    rows: list[dict],
    model: str,
    *,
    denylist: dict | None = None,
    measured_hit: Any = None,
    deny_fn: Callable[[str], set[int]] | None = None,
    soft_deny: set[int] | None = None,
) -> list[dict]:
    banned = short_context_excluded(model)
    deny_channels = set() if deny_fn is None else deny_fn(model)
    out: list[dict] = []
    for row in rows:
        if not isinstance(row, dict) or row.get("model_name") != model:
            continue
        cid = row.get("channel_id")
        if _low_success_exclusion(row):
            continue
        if cid in banned:
            continue
        if denylist and not _gate_pass(model, cid, denylist):
            continue
        if not _row_pool_healthy(row, deny_channels):
            continue
        item = dict(row)
        raw_hit = _measured_hit(measured_hit, model, cid, None)  # type: ignore[arg-type]
        if isinstance(raw_hit, (int, float)) and not isinstance(raw_hit, bool):
            item["cache_hit_state"] = "rate" if raw_hit > 0 else "zero"
            item["cache_hit_rate_24h"] = int(round(float(raw_hit) * 10000))
        out.append(item)
    # 缓存结构性坍缩（样本充足、命中率 < floor）的线路不进候选：便宜但无缓存的渠道会让
    # 长上下文请求反复全量计费/高延迟，且会被 price_asc 持续当选（2026-11-28 池空回落
    # 5565/7440 事故）。全坍缩时保留原集合，宁可留最不坏的一条也不把池打成 0 条。
    kept = [row for row in out
            if not soft_deny or int(row.get("channel_id") or 0) not in soft_deny] or out
    healthy = [row for row in kept if not _is_cache_collapsed(row)] or kept
    # 单边低流量准入门槛（「人少的地方一定不好」）：同模型有足够 24h 调用量分布时，
    # 过滤极低并发小渠道（< max(50, min(300, 5% * p50))），但绝不把候选打空。
    pos_calls = [
        float(r["calls_24h"]) for r in rows
        if isinstance(r, dict) and r.get("model_name") == model
        and isinstance(r.get("calls_24h"), (int, float)) and not isinstance(r.get("calls_24h"), bool)
        and r["calls_24h"] > 0
    ]
    if len(pos_calls) >= 5:
        p50_calls = float(statistics.median(pos_calls))
        if p50_calls >= 200.0:
            min_calls_floor = max(50.0, min(300.0, p50_calls * 0.05))
            active_vol = [
                row for row in healthy
                if not (
                    isinstance(row.get("calls_24h"), (int, float))
                    and not isinstance(row.get("calls_24h"), bool)
                    and float(row["calls_24h"]) < min_calls_floor
                )
            ]
            if len(active_vol) >= FALLBACK_TARGET_MIN:
                return active_vol
    return healthy


FALLBACK_TARGET_MIN = _cr.POOL_MIN_KEEP
POOL_EVICT_SUCCESS_RATE_BPS = 8000
POOL_EVICT_RECENT_SUCCESS_RATE_BPS = 7500
# 缓存坍缩硬剔除：样本≥20 且命中<3000bps → 不可继续付费（5565 事故）。
_is_cache_collapsed = _pool_ops._is_cache_collapsed
PRICE_ASC_HIJACK_ADMIT_TOL = _pool_ops.PRICE_ASC_HIJACK_ADMIT_TOL
PRICE_ASC_HIJACK_EVICT_TOL = _pool_ops.PRICE_ASC_HIJACK_EVICT_TOL
PRICE_ASC_HIJACK_TOL = PRICE_ASC_HIJACK_ADMIT_TOL
# 驱逐与准入价差线（双轴显式迟滞防多机乒乓，并严格封顶拒绝 2×+ 高价渠道）：
# - 综合分轴：准入 select_pool 1.35× → 驱逐 POOL_EVICT_SPREAD 1.50×（+0.15 迟滞）
# - 裸价轴：准入裁剪 1.35×(且分>1.20×) / 硬顶 1.60× → 驱逐 1.45×(且分>1.25×) / 硬顶 1.70×
# - 市场低价地板硬顶：相对同模型在售低价高缓供给（含短时冷却渠道）不得超过 2.0× 有效成本
POOL_EVICT_SPREAD = 1.50
POOL_ADMIT_RAW_SPREAD = 1.35
POOL_ADMIT_RAW_HARD_SPREAD = 1.50
POOL_ADMIT_RAW_CEILING = 1.60
POOL_ADMIT_EFF_SPREAD = 1.35
POOL_ADMIT_RAW_SCORE_FLOOR = 1.20
POOL_EVICT_RAW_SPREAD = 1.45
POOL_EVICT_RAW_HARD_SPREAD = 1.60
POOL_EVICT_RAW_CEILING = 1.70
POOL_EVICT_EFF_SPREAD = 1.45
POOL_EVICT_RAW_SCORE_FLOOR = 1.25
MARKET_FLOOR_MAX_EFF_MULT = 2.0
MARKET_FLOOR_MIN_ROWS = 3
MARKET_FLOOR_MIN_SR24_BPS = 8500
MARKET_FLOOR_MIN_CALLS = 50
# 价格优先慢首字豁免：仅因相对模型中位被判 pathological_ttft，但绝对首字 <45s 且近窗 <60s、
# 且有效成本比最便宜非慢渠再低 ≥1.35× 的健康渠道，保留候选资格（仍带 1.35× 有界延迟系数）。
PRICE_FIRST_TTFT_RESCUE_MAX_MS = 45_000
PRICE_FIRST_RECENT_RESCUE_MAX_MS = 60_000
PRICE_FIRST_RESCUE_MIN_SAVING = 1.35
CACHE_SHRINK_MIN_SAMPLES = 30
CACHE_SHRINK_PRIOR_N = 12.0


def _market_cheap_floor(
    shrunk_rows: list[dict],
    model: str,
    *,
    has_cached_market: bool,
    at_ts: float | None = None,
) -> tuple[float | None, list[tuple[float, int, dict]]]:
    """计算同模型「在售高缓/健康低价供给」的市场地板有效成本（含短时冷却渠道，防集体冷却时跳进 2.4×–5× 贵渠）。

    返回 `(floor_eff, sorted_floor_entries)`；样本不足 3 条时返回 `(None, [])`（不干预小型/孤立市场）。
    取第 2 便宜的候选作基准，天然免疫单条极端促销/钓鱼低价，同时锚定真实低价供给档。
    """
    banned = short_context_excluded(model)
    injected = _cr.prompt_injected_excluded(model)
    workload = _workload(None)
    has_calls_col = sum(
        1 for r in shrunk_rows
        if isinstance(r, dict) and isinstance(r.get("calls_24h"), (int, float))
        and not isinstance(r.get("calls_24h"), bool) and float(r["calls_24h"]) > 0
    ) >= MARKET_FLOOR_MIN_ROWS
    entries: list[tuple[float, int, dict]] = []
    for row in shrunk_rows:
        if not isinstance(row, dict) or row.get("model_name") != model:
            continue
        try:
            cid = int(row.get("channel_id"))
        except (TypeError, ValueError):
            continue
        if cid in banned or cid in injected:
            continue
        if row.get("listing_availability", 1) not in (1, True):
            continue
        if row.get("supplier_channel_disabled") or row.get("user_channel_disabled"):
            continue
        if _cr.bait_description(row.get("description")) or _cr.prompt_inject_description(row.get("description")):
            continue
        sr24 = _rate_bps(row.get("success_rate_24h"))
        if sr24 is not None and sr24 < MARKET_FLOOR_MIN_SR24_BPS:
            continue
        sr_rec = _rate_bps(row.get("recent_success_rate"))
        samples = _num(row.get("sample_count"))
        enough_samples = samples is None or samples >= POOL_RECENT_SR_MIN_SAMPLES
        if sr_rec is not None and enough_samples and sr_rec < POOL_EVICT_RECENT_SUCCESS_RATE_BPS:
            continue
        _is_cool, cool_rem = _cooling_state(row)
        if _is_cool and cool_rem >= POOL_PROLONGED_COOLING_S:
            continue
        if _cr.is_tail_outage(row):
            continue
        if has_calls_col:
            c24 = _num(row.get("calls_24h"))
            if c24 is None or c24 < MARKET_FLOOR_MIN_CALLS:
                continue
        if has_cached_market:
            ch = _rate_bps(row.get("cache_hit_rate_24h"))
            if ch is None or ch < 5000:
                continue
        try:
            px, _flags = prices(row, at_ts=at_ts)
            if px["input"] < _cr.MIN_LISTED_INPUT_USD:
                continue
            hit = cache_rate(row, [])
            eff = effective_cost(px, hit, workload)
        except (TypeError, ValueError):
            continue
        if eff > 0 and math.isfinite(eff):
            entries.append((eff, cid, row))
    entries.sort(key=lambda item: (item[0], item[1]))
    if len(entries) < MARKET_FLOOR_MIN_ROWS:
        return None, entries
    return entries[1][0], entries


def _raw_listing_ratio(row: dict | None, *, at_ts: float | None = None) -> float:
    """提取平台 `price_asc` 实际排序用的实时挂牌单价/倍率（遵循 `peak_follow` 实时峰谷价）。"""
    if not isinstance(row, dict):
        return math.inf
    from . import peak_pricing

    val = peak_pricing.realtime_listing_ratio(row, at_ts=at_ts)
    return float(val) if (val is not None and math.isfinite(val) and val > 0) else math.inf


def _shrink_thin_cache_hits(rows: list[dict], *, measured_cids: set[int] = frozenset()) -> list[dict]:
    """经验贝叶斯缓存命中率收缩：样本 <30 的渠道向保守先验收缩，防止 n=0/1 虚高误导排序。"""
    solid_hits = [
        float(r["cache_hit_rate_24h"]) for r in rows
        if isinstance(r, dict)
        and isinstance(r.get("sample_count"), (int, float)) and not isinstance(r.get("sample_count"), bool) and r["sample_count"] >= 20
        and isinstance(r.get("cache_hit_rate_24h"), (int, float)) and not isinstance(r.get("cache_hit_rate_24h"), bool)
    ]
    prior = min(statistics.median(solid_hits), 5000.0) if solid_hits else 5000.0
    out: list[dict] = []
    for r in rows:
        item = dict(r)
        try:
            cid = int(item.get("channel_id") or 0)
        except (TypeError, ValueError):
            cid = 0
        n, h = item.get("sample_count"), item.get("cache_hit_rate_24h")
        if (cid not in measured_cids and item.get("cache_hit_state") != "zero"
                and isinstance(n, (int, float)) and not isinstance(n, bool) and 0 <= n < CACHE_SHRINK_MIN_SAMPLES
                and isinstance(h, (int, float)) and not isinstance(h, bool)):
            eff_n = max(0.0, float(n))
            item["cache_hit_rate_24h"] = int(round((eff_n * float(h) + CACHE_SHRINK_PRIOR_N * prior) / (eff_n + CACHE_SHRINK_PRIOR_N)))
        out.append(item)
    return out


def member_target(
    model: str,
    rows: list[dict],
    *,
    denylist: dict | None = None,
    measured_hit: Any = None,
    baseline: dict | None = None,
    peak_ctx: dict | None = None,
    deny_fn: Callable[[str], set[int]] | None = None,
    target_min: int = FALLBACK_TARGET_MIN,
    hijack_tol: float | None = None,
    evict_hijack_tol: float | None = None,
    recent_multipliers: Mapping[int, float] | None = None,
    soft_deny: set[int] | None = None,
    cost_bleed: set[int] | None = None,
    in_pool_sched: set[int] | None = None,
) -> dict:
    """单模型市场行 → 本轮目标成员集合（统一评分唯一真源：rank_candidates + select_pool）。

    无中心多机稳态防线：
    1. 长期兜底底线 `target_min=2`；
    2. 薄样本（`sample_count < 30`）经验贝叶斯缓存命中收缩；
    3. `price_asc` 防劫持双阈值迟滞（准入 `1.18×` / 驱逐 `1.26×`），消除多机边界乒乓；
    4. 准入（`sr24 ≥ 90%`）与硬不健康驱逐（`sr24 < 80%` 或硬失效）分离，所有可比价行保留真实分；
    5. 裸价锚与综合分锚同源（常态锚点，跳过促销前缀），准入/驱逐双轴迟滞 + 动态成本渗血驱逐。
    """
    admit_tol = PRICE_ASC_HIJACK_ADMIT_TOL if hijack_tol is None else float(hijack_tol)
    evict_tol = PRICE_ASC_HIJACK_EVICT_TOL if evict_hijack_tol is None else max(admit_tol, float(evict_hijack_tol))
    model_rows = [r for r in rows if isinstance(r, dict) and r.get("model_name") == model]
    evidence_rows, measured_cids = _overlay_measured_cache_rates(model_rows, model, measured_hit)
    shrunk_rows = _shrink_thin_cache_hits(evidence_rows, measured_cids=measured_cids)
    candidates = _member_candidate_rows(
        shrunk_rows, model, denylist=denylist,
        deny_fn=deny_fn, soft_deny=soft_deny,
    )
    stats = baseline if baseline is not None else latency_gate.model_baseline(evidence_rows, model)
    peak_profile, _peak_hour = _peak_ctx(peak_ctx)
    score_now = None
    if isinstance(peak_ctx, Mapping):
        raw_now = peak_ctx.get("now")
        if isinstance(raw_now, (int, float)) and not isinstance(raw_now, bool):
            score_now = float(raw_now)
        elif peak_profile is not None:
            score_now = time.time()
    ranked = rank_candidates(candidates, baseline=stats,
                              now=score_now,
                              recent_multipliers=recent_multipliers,
                              shrink_cache=False,
                              peak_profile=peak_profile)
    row_by_cid: dict[int, dict] = {}
    for row in shrunk_rows:
        try:
            cid = int(row.get("channel_id"))
        except (TypeError, ValueError):
            continue
        row_by_cid[cid] = row
    best_non_slow_eff = min(
        (c.eff_cost for c in ranked if c.eligible and c.eff_cost is not None and c.eff_cost > 0),
        default=None,
    )
    rescued_any = False
    rescued_ranked: list[Any] = []
    for c in ranked:
        if (
            not c.eligible
            and c.reasons == ("pathological_ttft",)
            and c.eff_cost is not None
            and c.eff_cost > 0
            and math.isfinite(c.score)
            and (
                best_non_slow_eff is None
                or best_non_slow_eff >= c.eff_cost * PRICE_FIRST_RESCUE_MIN_SAVING
            )
        ):
            r_raw = row_by_cid.get(c.channel_id) or {}
            raw_ttft = _num(r_raw.get("p50_ttft_ms"))
            raw_rec = _num(r_raw.get("recent_p50_ms"))
            ttft_ok = raw_ttft is None or raw_ttft < PRICE_FIRST_TTFT_RESCUE_MAX_MS
            rec_ok = raw_rec is None or raw_rec < PRICE_FIRST_RECENT_RESCUE_MAX_MS
            if ttft_ok and rec_ok:
                rescued_ranked.append(_cr.RankedCandidate(
                    channel_id=c.channel_id,
                    score=c.score,
                    eff_cost=c.eff_cost,
                    success=c.success,
                    ttft_factor=c.ttft_factor,
                    tps_factor=c.tps_factor,
                    eligible=True,
                    unknown=tuple(dict.fromkeys((*c.unknown, "slow_but_cheap_kept"))),
                    reasons=(),
                    supplier=c.supplier,
                    peak_factor=c.peak_factor,
                ))
                rescued_any = True
                continue
        rescued_ranked.append(c)
    if rescued_any:
        rescued_ranked.sort(key=lambda c: (
            not c.eligible,
            c.score,
            math.inf if c.eff_cost is None else c.eff_cost,
            c.channel_id,
        ))
        ranked = rescued_ranked
    has_cached_market = any(
        isinstance(r.get("cache_hit_rate_24h"), (int, float)) and not isinstance(r.get("cache_hit_rate_24h"), bool)
        and r["cache_hit_rate_24h"] >= 5000
        for r in shrunk_rows if isinstance(r, dict)
    )
    market_floor_eff, market_floor_entries = _market_cheap_floor(
        shrunk_rows, model, has_cached_market=has_cached_market, at_ts=score_now
    )
    market_floor_cap_eff = (
        market_floor_eff * MARKET_FLOOR_MAX_EFF_MULT
        if (market_floor_eff is not None and market_floor_eff > 0)
        else None
    )
    overpriced_floor_ids: set[int] = set()
    if market_floor_cap_eff is not None:
        for c in ranked:
            if c.eff_cost is not None and c.eff_cost > market_floor_cap_eff * (1.0 + 1e-12):
                overpriced_floor_ids.add(c.channel_id)
    eligible_ranked = [
        c for c in ranked
        if c.eligible and c.channel_id not in overpriced_floor_ids
    ]
    admit_hijackers: set[int] = set()
    pool_ranked = [
        c for c in ranked
        if c.channel_id not in overpriced_floor_ids
    ]
    if eligible_ranked:
        best = eligible_ranked[0]
        best_raw = _raw_listing_ratio(row_by_cid.get(best.channel_id))
        if math.isfinite(best_raw) and math.isfinite(best.score) and best.score > 0:
            safe_elig: list[Any] = []
            for cand in eligible_ranked:
                cand_raw = _raw_listing_ratio(row_by_cid.get(cand.channel_id))
                # 价格优先护栏：真实缓存折合有效成本更便宜的健康渠道绝不是 price_asc 劫持者，
                # 严禁高价渠道靠速度优势借 admit_hijackers 反杀便宜渠道。
                genuinely_cheaper = (
                    cand.eff_cost is not None
                    and best.eff_cost is not None
                    and cand.eff_cost <= best.eff_cost * 0.95
                )
                if (
                    cand.channel_id != best.channel_id
                    and not genuinely_cheaper
                    and cand_raw < best_raw - 1e-12
                    and cand.score > best.score * admit_tol
                ):
                    admit_hijackers.add(cand.channel_id)
                else:
                    safe_elig.append(cand)
            if len(safe_elig) >= int(target_min):
                pool_ranked = safe_elig + [c for c in pool_ranked if not c.eligible]
            else:
                admit_hijackers.clear()
    bleed_set = {int(c) for c in (cost_bleed or ())}
    active_bleed: set[int] = set()
    if bleed_set:
        pool_elig_now = [c for c in pool_ranked if c.eligible]
        # 统一真源二次复核（根治坏同行/低缓存劫持渠/促销离群借刀误杀健康主渠）：
        # 仅当「已经过 measured_hit/deny/last_failure/pathological_ttft/admit_hijackers 全部门槛」的
        # 同池合格常态同行中，确实存在同时满足裸价更低(>1.12×)、综合分更优且有效成本更低的替代者时，
        # 才确认该渠道为 active_bleed。
        elig_by_cid = {c.channel_id: c for c in pool_elig_now}
        promo_gap = float(getattr(_cr, "DEFAULT_PROMO_GAP", 3.0))
        pre_anchor_score = None
        pre_anchor_raw = math.inf
        if pool_elig_now:
            _pa_idx = _cr._normal_anchor_index(pool_elig_now)
            if _num(pool_elig_now[_pa_idx].score) is not None:
                pre_anchor_score = float(pool_elig_now[_pa_idx].score)
            pre_anchor_raw = _raw_listing_ratio(row_by_cid.get(pool_elig_now[_pa_idx].channel_id))
        sched_filter = {int(c) for c in in_pool_sched} if in_pool_sched is not None else None
        raw_spread_gate = float(_pool_ops.COST_BLEED_RAW_SPREAD)
        verified_bleed: set[int] = set()
        for cid in bleed_set:
            cand_obj = elig_by_cid.get(cid)
            if cand_obj is None:
                continue
            cand_raw = _raw_listing_ratio(row_by_cid.get(cid))
            if not (math.isfinite(cand_raw) and cand_raw > 0 and _num(cand_obj.score) is not None):
                continue
            cand_score = float(cand_obj.score)
            cand_eff = cand_obj.eff_cost
            has_better_healthy_peer = False
            for peer in pool_elig_now:
                if peer.channel_id == cid:
                    continue
                if sched_filter is not None and peer.channel_id not in sched_filter:
                    continue
                peer_row = row_by_cid.get(peer.channel_id)
                if peer_row is not None:
                    p_fail = str(peer_row.get("last_failure_code") or "")
                    if p_fail in POOL_BAD_FAILURE_CODES:
                        p_fat = _num(peer_row.get("last_failure_at"))
                        p_oat = _num(peer_row.get("last_success_at"))
                        if p_fat is None or p_oat is None or p_fat <= 0 or p_oat <= 0 or p_fat >= p_oat:
                            continue
                peer_raw = _raw_listing_ratio(peer_row)
                if not (math.isfinite(peer_raw) and peer_raw > 0 and _num(peer.score) is not None):
                    continue
                peer_score = float(peer.score)
                if math.isfinite(pre_anchor_raw) and pre_anchor_raw > 0 and peer_raw < pre_anchor_raw / promo_gap - 1e-12:
                    continue
                if pre_anchor_score is not None and pre_anchor_score > 0 and peer_score < pre_anchor_score / promo_gap - 1e-12:
                    continue
                if (
                    cand_raw > peer_raw * raw_spread_gate
                    and cand_score > peer_score
                    and (cand_eff is None or peer.eff_cost is None or cand_eff > peer.eff_cost)
                ):
                    has_better_healthy_peer = True
                    break
            if has_better_healthy_peer:
                verified_bleed.add(cid)
        if verified_bleed:
            # 质量带宽兜底（防逐出 1.16× 备援后强拉 5×–9.9× 垃圾填池底）+ 逐条贪心驱逐（多条渗血共存时优先逐最贵，保留最便宜凑底）：
            def _is_in_admit_band(c: Any) -> bool:
                sc_ok = (
                    pre_anchor_score is None
                    or pre_anchor_score <= 0
                    or (_num(c.score) is not None and float(c.score) <= pre_anchor_score * _cr.DEFAULT_MAX_SPREAD)
                )
                c_raw = _raw_listing_ratio(row_by_cid.get(c.channel_id))
                raw_ok = (
                    not math.isfinite(pre_anchor_raw)
                    or pre_anchor_raw <= 0
                    or (math.isfinite(c_raw) and c_raw <= pre_anchor_raw * POOL_ADMIT_RAW_SPREAD)
                )
                return sc_ok and raw_ok

            in_band_ids = {c.channel_id for c in pool_elig_now if _is_in_admit_band(c)}
            worst_first = sorted(
                verified_bleed,
                key=lambda cid: (
                    float(elig_by_cid[cid].score) if _num(elig_by_cid[cid].score) is not None else -1.0,
                    _raw_listing_ratio(row_by_cid.get(cid)),
                    cid,
                ),
                reverse=True,
            )
            evict_selected: set[int] = set()
            for cid in worst_first:
                remaining_in_band = in_band_ids - evict_selected - {cid}
                if len(remaining_in_band) >= int(target_min):
                    evict_selected.add(cid)
            if evict_selected:
                active_bleed = evict_selected
                non_bleed_elig = [c for c in pool_elig_now if c.channel_id not in active_bleed]
                pool_ranked = non_bleed_elig + [c for c in pool_ranked if not c.eligible]
    selection = select_pool(pool_ranked, target_min=int(target_min),
                            target_max=_cr.POOL_SOFT_MAX, capacity=_cr.POOL_SOFT_MAX)
    # 紧收保险丝层：高可靠企业兜底渠道仅在可控价差内（≤1.65×分 ∧ ≤1.35×裸价）保留 1 个位置。
    target_members: list[int] = list(selection.target)
    # 若入选目标成员当前全处于瞬态冷却，补充 1 条在售非冷却且有效成本 ≤1.60× 的低价合格备援，
    # 避免冷却窗口内完全无活渠，同时严守 1.60× 成本硬顶不拉贵渠。
    if target_members and all(_cooling_state(row_by_cid.get(cid) or {})[0] for cid in target_members):
        pool_elig_by_cid = {c.channel_id: c for c in pool_ranked if c.eligible}
        head_cand = pool_elig_by_cid.get(target_members[0])
        head_eff = head_cand.eff_cost if head_cand is not None else None
        if head_eff is not None and head_eff > 0:
            active_cheap = [
                c for c in pool_ranked
                if c.eligible
                and c.channel_id not in set(target_members)
                and c.channel_id not in admit_hijackers
                and c.channel_id not in active_bleed
                and not _cooling_state(row_by_cid.get(c.channel_id) or {})[0]
                and c.eff_cost is not None
                and c.eff_cost <= head_eff * POOL_ADMIT_RAW_CEILING * (1.0 + 1e-12)
            ]
            if active_cheap:
                target_members.append(active_cheap[0].channel_id)
    standby_price_cap = False
    # 市场地板硬顶兜底：若当前所有非冷却合格渠道都超过市场低价地板 2.0×（例如低价高缓群集体临时冷却），
    # 绝不妥协放进 2.4×–5× 高价渠道；改为选入 1–2 条最健康的低价冷却待命渠道，立刻驱逐高价旧成员，
    # 待平台冷却结束即刻以低价自动恢复。
    if not target_members and market_floor_cap_eff is not None and market_floor_entries:
        deny_now = set() if deny_fn is None else deny_fn(model)
        standby_pool: list[tuple[int, int, float, int]] = []
        for eff, cid, row in market_floor_entries:
            if eff > market_floor_cap_eff * (1.0 + 1e-12):
                continue
            if cid in deny_now or (denylist is not None and not _gate_pass(model, cid, denylist)):
                continue
            if _cr.is_tail_outage(row):
                continue
            sr_rec = _rate_bps(row.get("recent_success_rate")) or 0
            sr24 = _rate_bps(row.get("success_rate_24h")) or 0
            standby_pool.append((0 if sr_rec >= 8500 else 1, -sr_rec, eff, cid))
        if not standby_pool:
            for eff, cid, row in market_floor_entries:
                if eff > market_floor_cap_eff * (1.0 + 1e-12):
                    continue
                if cid in deny_now or (denylist is not None and not _gate_pass(model, cid, denylist)):
                    continue
                sr24 = _rate_bps(row.get("success_rate_24h")) or 0
                standby_pool.append((1, -sr24, eff, cid))
        standby_pool.sort()
        if standby_pool:
            target_members = [item[3] for item in standby_pool[:2]]
            standby_price_cap = True
    # 裸价价差准入裁剪（与常态锚点同源，跳过极端促销前缀，避免促销渠污染裸价基准）：
    # 超过 target_min 时按序裁剪偏贵渠道；超硬顶（POOL_ADMIT_RAW_CEILING）的渠道绝不为凑满 target_min 放回。
    if len(target_members) > int(target_min):
        _p_elig = [c for c in pool_ranked if c.eligible]
        _p_score_map = {c.channel_id: float(c.score) for c in _p_elig if _num(c.score) is not None}
        _p_eff_map = {c.channel_id: float(c.eff_cost) for c in _p_elig if _num(c.eff_cost) is not None}
        _p_a_idx = _cr._normal_anchor_index(_p_elig) if _p_elig else 0
        _p_anchor_score = (
            float(_p_elig[_p_a_idx].score)
            if _p_elig and _num(_p_elig[_p_a_idx].score) is not None else None
        )
        _p_anchor_eff = (
            float(_p_elig[_p_a_idx].eff_cost)
            if _p_elig and _num(_p_elig[_p_a_idx].eff_cost) is not None else None
        )
        _p_anchor_raw = (
            _raw_listing_ratio(row_by_cid.get(_p_elig[_p_a_idx].channel_id))
            if _p_elig else math.inf
        )
        if (
            _p_anchor_score is not None and _p_anchor_score > 0
            and math.isfinite(_p_anchor_raw) and _p_anchor_raw > 0
        ):
            trimmed: list[int] = []
            overflow_soft: list[int] = []
            for cid in target_members:
                c_raw = _raw_listing_ratio(row_by_cid.get(cid))
                c_sc = _p_score_map.get(cid)
                c_eff = _p_eff_map.get(cid)
                is_hard_raw_over = math.isfinite(c_raw) and (
                    c_raw > _p_anchor_raw * POOL_ADMIT_RAW_CEILING
                    and (
                        c_eff is None
                        or _p_anchor_eff is None
                        or _p_anchor_eff <= 0
                        or c_eff > _p_anchor_eff * 1.25
                    )
                )
                eff_not_competitive = (
                    c_raw > _p_anchor_raw * POOL_ADMIT_RAW_HARD_SPREAD
                    or c_eff is None
                    or _p_anchor_eff is None
                    or _p_anchor_eff <= 0
                    or c_eff > _p_anchor_eff * POOL_ADMIT_EFF_SPREAD
                )
                is_soft_raw_over = math.isfinite(c_raw) and (
                    c_raw > _p_anchor_raw * POOL_ADMIT_RAW_SPREAD
                    and c_sc is not None
                    and c_sc > _p_anchor_score * POOL_ADMIT_RAW_SCORE_FLOOR
                    and eff_not_competitive
                )
                if is_hard_raw_over:
                    continue
                if is_soft_raw_over:
                    overflow_soft.append(cid)
                else:
                    trimmed.append(cid)
            if len(trimmed) < int(target_min):
                trimmed.extend(overflow_soft[: int(target_min) - len(trimmed)])
            if trimmed:
                target_members = trimmed
    pos_calls_all = sorted(
        float(r["calls_24h"]) for r in shrunk_rows
        if isinstance(r, dict)
        and isinstance(r.get("calls_24h"), (int, float)) and not isinstance(r.get("calls_24h"), bool)
        and r["calls_24h"] > 0
    )
    p75_calls = pos_calls_all[int(len(pos_calls_all) * 0.75)] if len(pos_calls_all) >= 5 else None

    def _is_fuse_grade(row: dict) -> bool:
        if _cooling_state(row)[0]:
            return False
        sr_r = _rate_bps(row.get("recent_success_rate"))
        sr_24 = _rate_bps(row.get("success_rate_24h"))
        if sr_r is None or sr_r < POOL_FUSE_MIN_RECENT_SR_BPS:
            return False
        if sr_24 is None or sr_24 < POOL_FUSE_MIN_SR24_BPS:
            return False
        if _cr.is_tail_outage(row):
            return False
        fuse_tps = latency_gate.tps(row)
        if fuse_tps is not None and fuse_tps < 25.0:
            return False
        if has_cached_market:
            ch = _rate_bps(row.get("cache_hit_rate_24h"))
            if ch is None or ch < 5000:
                return False
        if p75_calls is not None:
            c24 = row.get("calls_24h")
            if not (isinstance(c24, (int, float)) and not isinstance(c24, bool) and float(c24) >= p75_calls):
                return False
        else:
            sc = _num(row.get("sample_count"))
            if sc is None or sc < 100:
                return False
        return True

    safe_eligible_ranked = [c for c in pool_ranked if c.eligible]
    primary_best_raw = (
        _raw_listing_ratio(row_by_cid.get(safe_eligible_ranked[0].channel_id))
        if safe_eligible_ranked else math.inf
    )
    primary_anchor_score = None
    primary_anchor_raw = math.inf
    if safe_eligible_ranked:
        _a_idx = _cr._normal_anchor_index(safe_eligible_ranked)
        if _num(safe_eligible_ranked[_a_idx].score) is not None:
            primary_anchor_score = float(safe_eligible_ranked[_a_idx].score)
        primary_anchor_raw = _raw_listing_ratio(row_by_cid.get(safe_eligible_ranked[_a_idx].channel_id))
    fuse_members: set[int] = set()
    primary_has_fuse = any(_is_fuse_grade(row_by_cid.get(cid) or {}) for cid in target_members)
    if (
        not primary_has_fuse
        and primary_anchor_score is not None and primary_anchor_score > 0
        and len(target_members) >= 1
    ):
        target_set_now = set(target_members)
        primary_suppliers = {
            c.supplier for c in safe_eligible_ranked
            if c.channel_id in target_set_now and c.supplier
        }
        fuse_pool = [
            c for c in safe_eligible_ranked
            if c.channel_id not in target_set_now
            and c.channel_id not in admit_hijackers
            and c.channel_id not in active_bleed
            and _num(c.score) is not None
            and float(c.score) <= primary_anchor_score * POOL_FUSE_MAX_SPREAD
            and (
                not math.isfinite(primary_best_raw)
                or _raw_listing_ratio(row_by_cid.get(c.channel_id)) >= primary_best_raw - 1e-12
            )
            and (
                not math.isfinite(primary_anchor_raw)
                or _raw_listing_ratio(row_by_cid.get(c.channel_id)) <= primary_anchor_raw * POOL_FUSE_MAX_RAW_SPREAD
            )
            and _is_fuse_grade(row_by_cid.get(c.channel_id) or {})
        ]
        # 优先不同供应商，再按相对锚点分粗分桶（10% 粒度防多机微差抖动）+ channel_id 确定性决胜
        fuse_pool.sort(key=lambda c: (
            0 if (c.supplier and c.supplier not in primary_suppliers) else 1,
            int(round((float(c.score) / primary_anchor_score) * 10)),
            c.channel_id,
        ))
        for fc in fuse_pool[:POOL_FUSE_MAX]:
            if len(target_members) >= _cr.POOL_SOFT_MAX and len(target_members) >= 2:
                target_members = target_members[:-1]
            target_members.append(fc.channel_id)
            fuse_members.add(fc.channel_id)

    ineligible = [
        {"channel_id": c.channel_id, "reasons": list(c.reasons)}
        for c in ranked if not c.eligible
    ]
    scores = {c.channel_id: float(c.score) for c in ranked if _num(c.score) is not None}
    all_ranked = rank_candidates(shrunk_rows, baseline=stats,
                                  now=score_now,
                                  recent_multipliers=recent_multipliers,
                                  shrink_cache=False,
                                  peak_profile=peak_profile)
    banned = short_context_excluded(model)
    deny_channels = set() if deny_fn is None else deny_fn(model)
    hard_unhealthy: set[int] = set()
    evict_hijackers: set[int] = set()
    evict_bad: set[int] = set()
    evict_ref = safe_eligible_ranked if safe_eligible_ranked else eligible_ranked
    best_cand = evict_ref[0] if evict_ref else None
    best_raw_val = _raw_listing_ratio(row_by_cid.get(best_cand.channel_id)) if best_cand else math.inf
    anchor_score = None
    anchor_eff = None
    anchor_raw = math.inf
    if evict_ref:
        a_idx = _cr._normal_anchor_index(evict_ref)
        anchor_score = float(evict_ref[a_idx].score) if _num(evict_ref[a_idx].score) is not None else None
        anchor_eff = float(evict_ref[a_idx].eff_cost) if _num(evict_ref[a_idx].eff_cost) is not None else None
        anchor_raw = _raw_listing_ratio(row_by_cid.get(evict_ref[a_idx].channel_id))
    raw_ratios: dict[int, float] = {}
    for cand in all_ranked:
        cid = cand.channel_id
        if _num(cand.score) is not None and cid not in scores:
            scores[cid] = float(cand.score)
        row = row_by_cid.get(cid) or {}
        cand_raw = _raw_listing_ratio(row)
        if math.isfinite(cand_raw):
            raw_ratios[cid] = cand_raw
        sr24 = _rate_bps(row.get("success_rate_24h"))
        sr_rec = _rate_bps(row.get("recent_success_rate"))
        samples = _num(row.get("sample_count"))
        is_chronic_low_sr = sr24 is not None and sr24 < POOL_EVICT_SUCCESS_RATE_BPS
        is_recent_collapse = (
            sr_rec is not None
            and (samples is None or samples >= POOL_RECENT_SR_MIN_SAMPLES)
            and sr_rec < POOL_EVICT_RECENT_SUCCESS_RATE_BPS
        )
        _is_cool, cool_rem = _cooling_state(row)
        is_prolonged_cooling = _is_cool and cool_rem >= POOL_PROLONGED_COOLING_S
        is_outage = _cr.is_tail_outage(row)
        only_circuit_cooling = (
            not cand.eligible
            and bool(cand.reasons)
            and set(cand.reasons) == {"circuit_blocked"}
            and not is_prolonged_cooling
            and not is_recent_collapse
            and not is_outage
        )
        is_hard_bad = (
            (not cand.eligible and not only_circuit_cooling)
            or cid in banned
            or cid in deny_channels
            or (denylist is not None and not _gate_pass(model, cid, denylist))
            or is_chronic_low_sr
            or is_recent_collapse
            or is_prolonged_cooling
            or is_outage
            or _is_cache_collapsed(row)
        )
        if is_hard_bad:
            hard_unhealthy.add(cid)
        is_evict_hijacker = (
            best_cand is not None
            and cid not in target_members
            and math.isfinite(best_raw_val)
            and math.isfinite(best_cand.score) and best_cand.score > 0
            and cand_raw < best_raw_val - 1e-12
            and (is_hard_bad or cand.score > best_cand.score * evict_tol)
        )
        if is_evict_hijacker:
            evict_hijackers.add(cid)
        is_score_overpriced = (
            anchor_score is not None and anchor_score > 0
            and _num(cand.score) is not None
            and float(cand.score) > anchor_score * POOL_EVICT_SPREAD
        )
        is_raw_overpriced = (
            anchor_score is not None and anchor_score > 0
            and math.isfinite(anchor_raw) and anchor_raw > 0
            and math.isfinite(cand_raw)
            and (
                cand_raw > anchor_raw * POOL_EVICT_RAW_CEILING
                or (
                    cand_raw > anchor_raw * POOL_EVICT_RAW_SPREAD
                    and _num(cand.score) is not None
                    and float(cand.score) > anchor_score * POOL_EVICT_RAW_SCORE_FLOOR
                    and (
                        cand_raw > anchor_raw * POOL_EVICT_RAW_HARD_SPREAD
                        or cand.eff_cost is None
                        or anchor_eff is None
                        or anchor_eff <= 0
                        or float(cand.eff_cost) > anchor_eff * POOL_EVICT_EFF_SPREAD
                    )
                )
            )
        )
        is_market_floor_overpriced = (
            market_floor_cap_eff is not None
            and cand.eff_cost is not None
            and float(cand.eff_cost) > market_floor_cap_eff * (1.0 + 1e-12)
        )
        is_eff_overpriced = (
            anchor_eff is not None and anchor_eff > 0
            and cand.eff_cost is not None
            and float(cand.eff_cost) > anchor_eff * POOL_EVICT_RAW_CEILING
        )
        if (
            cid not in target_members
            and (
                is_score_overpriced
                or is_raw_overpriced
                or is_eff_overpriced
                or is_market_floor_overpriced
                or cid in active_bleed
            )
        ):
            evict_bad.add(cid)
    return {
        "members": target_members,
        "fuse_members": sorted(fuse_members),
        "scores": scores,
        "raw_ratios": raw_ratios,
        "anchor_score": anchor_score,
        "best_score": float(best_cand.score) if best_cand and _num(best_cand.score) is not None else None,
        "hijackers": sorted(evict_hijackers),
        "hard_unhealthy": sorted(hard_unhealthy),
        "soft_unhealthy": sorted(c for c in (soft_deny or ()) if c in row_by_cid),
        "evict_bad": sorted(evict_bad),
        "width": len(target_members),
        "degraded": (
            False
            if (
                standby_price_cap
                or (
                    len(target_members) == 1
                    and (bool(overpriced_floor_ids) or len(eligible_ranked) >= 2)
                )
            )
            else bool(selection.degradations)
        ),
        "degradations": (
            []
            if (
                standby_price_cap
                or (
                    len(target_members) == 1
                    and (bool(overpriced_floor_ids) or len(eligible_ranked) >= 2)
                )
            )
            else list(selection.degradations)
        ),
        "cliff_at": selection.truncated_at,
        "near_group": list(selection.near_group),
        "ineligible": ineligible,
        "source": "rank_candidates+select_pool",
    }


def member_targets(
    rows: list[dict],
    models: list[str],
    *,
    denylist: dict | None = None,
    measured_hit: Any = None,
    peak_ctx: dict | None = None,
    deny_fn: Callable[[str], set[int]] | None = None,
    recent_multipliers_by_model: Mapping[str, Mapping[int, float]] | None = None,
    soft_denied_by_model: Mapping[str, set[int]] | None = None,
    cost_bleed_by_model: Mapping[str, set[int]] | None = None,
    in_pool_sched_by_model: Mapping[str, set[int]] | None = None,
) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for model in models:
        try:
            out[model] = member_target(
                model, rows, denylist=denylist, measured_hit=measured_hit,
                peak_ctx=peak_ctx, deny_fn=deny_fn,
                recent_multipliers=(recent_multipliers_by_model or {}).get(model),
                soft_deny=(soft_denied_by_model or {}).get(model),
                cost_bleed=(cost_bleed_by_model or {}).get(model),
                in_pool_sched=(in_pool_sched_by_model or {}).get(model),
            )
        except (ValueError, TypeError, LookupError) as exc:
            out[model] = {
                "members": [], "scores": {}, "width": 0, "degraded": True,
                "degradations": [f"target_error:{type(exc).__name__}"],
                "cliff_at": None, "near_group": [], "ineligible": [],
                "source": "error",
            }
    return out

def _select_pins(
    rows: list[dict],
    models: list[str],
    *,
    topk: int | None = None,
    denylist: dict | None = None,
    measured_hit: Any = None,
    peak_ctx: dict | None = None,
) -> tuple[dict[str, list[int]], dict[str, list[dict]]]:
    pins: dict[str, list[int]] = {}
    candidates_by_model: dict[str, list[dict]] = {}
    for model in models:
        selection = rank_pin_candidates(
            rows, model, topk=topk, denylist=denylist,
            measured_hit=measured_hit, peak_ctx=peak_ctx,
        )
        pins[model] = list(selection["pins"])
        candidates_by_model[model] = selection["candidates"]
    return pins, candidates_by_model


def _ideal_pins(
    rows: list[dict],
    models: list[str],
    *,
    topk: int | None = None,
    denylist: dict | None = None,
    measured_hit: Any = None,
    peak_ctx: dict | None = None,
) -> dict[str, list[int]]:
    pins, _candidates = _select_pins(
        rows, models, topk=topk, denylist=denylist,
        measured_hit=measured_hit, peak_ctx=peak_ctx,
    )
    return pins


__all__ = [
    "DEFAULT_PEAK_PROFILE",
    "DEFAULT_WORKLOAD",
    "DENY_STATES",
    "GATE_DERIVED_FIELDS",
    "GUARD_VERDICTS_PATH",
    "MAX_RATIO_CEILING",
    "MAX_RATIO_FLOOR",
    "MIN_SUCCESS_RATE",
    "POOL_BAD_FAILURE_CODES",
    "POOL_COST_TIE_TOL",
    "POOL_MIN_SUCCESS_RATE_BPS",
    "POOL_OUTLIER_RATIO",
    "POOL_TARGET_MAX",
    "POOL_TARGET_MIN",
    "PRICE_ANCHOR_QUANTILE",
    "ROUTE_FLOOR_QUANTUM_BPS",
    "SINK_STATES",
    "SNAPSHOT_STALE_HOURS",
    "SUGGEST_TOPK",
    "_candidate_ratio",
    "_derive_recovery_gates",
    "_fmt_denylist",
    "_gate_pass",
    "_ideal_pins",
    "_low_success_exclusion",
    "_market_effective_cost",
    "_member_candidate_rows",
    "_num_or_none",
    "_page_bound",
    "_peak_ctx",
    "_peak_worst_factor",
    "_ratio_ceiling",
    "_row_pool_healthy",
    "_row_ratio_evidence",
    "_select_pins",
    "_ttft_key",
    "_workload",
    "beijing_hour",
    "derive_max_ratio",
    "derive_pool_gates",
    "evidence_age_s",
    "gates_evidence_stale",
    "load_denylist",
    "load_peak_profile",
    "member_target",
    "member_targets",
    "model_evidence_notes",
    "peak_multiplier",
    "price_anchor",
    "rank_pin_candidates",
    "ratio_ceiling_overflow",
    "ratio_evidence",
    "snapshot_age_hours",
]
