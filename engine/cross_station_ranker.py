"""跨站无状态只读评估与缓存加权成本对比（Layer 2：纯 stdlib + Layer 1–2）。

设计原则（极简无状态）：
1. **站内选池单一口径**：直接调用 `channel_ranker.rank_candidates` + `select_pool`
   （沿用仓库既定动态软池宽 `POOL_MIN_KEEP..POOL_SOFT_MAX` / `POOL_HARD_MAX`，零自造硬截断），
   跨站评估与 9key 站内池同步共享完全一致的 `pool_target` 与 `target_listings`；
2. **跨站绝对有效成本**：按选定池成员的 `mean(eff_cost / max(0.01, success)) * FX_CNY/USD`
   计算同口径人民币有效成本（不含站内相对 TTFT/TPS 因子，不重复叠加 `cache_bonus`）；
3. **只读建议、零持久状态**：输出可解释的只读比价建议（受汇率、遥测、余额、滞回带护栏约束），
   不维护 `streaks` 持久态、不覆写 `sample_count`/`cache_hit_state`、不修改 `providers.json`。
"""
from __future__ import annotations

import math
import statistics
import time
from dataclasses import asdict, dataclass
from typing import Any, Mapping, Sequence

from . import channel_ranker, latency_gate
from ._compat import env_get

DEFAULT_FX_CNY_PER_USD = 6.72
DEFAULT_HYSTERESIS_PCT = 0.15
DEFAULT_MIN_TELEMETRY_COVERAGE = 0.50
DEFAULT_MIN_BALANCE_USD = 0.05
DEFAULT_LOW_BALANCE_ALERT_USD = 0.50

_BASE_PAID_RELAY_STATIONS = frozenset({"a6api", "9key"})


def load_paid_relay_stations(env: Mapping[str, str] | None = None) -> frozenset[str]:
    """返回参与跨站比价的付费中转站集合（默认 a6api/9key，可通过 MAGPIE_PAID_RELAY_STATIONS 扩展）。"""
    out = set(_BASE_PAID_RELAY_STATIONS)
    raw = env_get("MAGPIE_PAID_RELAY_STATIONS", "DOTAI_PAID_RELAY_STATIONS", env=env)
    for part in raw.split(","):
        s = part.strip().lower()
        if s:
            out.add(s)
    return frozenset(out)


PAID_RELAY_STATIONS = load_paid_relay_stations()


def _safe_int(raw: object) -> int | None:
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        return int(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class StationModelSummary:
    """单站单模型的无状态跨站评估摘要。"""

    station_id: str
    model: str
    fx_cny_per_usd: float
    fx_verified: bool
    rows_count: int
    eligible_count: int
    pool_target: tuple[int, ...] = ()
    target_listings: tuple[tuple[int, int], ...] = ()
    pool_eff_cost_usd: float | None = None
    pool_cost_usd: float | None = None
    pool_cost_cny: float | None = None
    avg_hit_pct: float | None = None
    med_ttft_ms: float | None = None
    avg_tps: float | None = None
    telemetry_coverage: float = 0.0
    has_verified_telemetry: bool = False
    balance_usd: float | None = None
    balance_known: bool = False
    market_truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _select_winning_rows(
    clean_rows: Sequence[Mapping[str, Any]],
    eligible_by_cid: Mapping[int, channel_ranker.RankedCandidate],
    *,
    baseline: Mapping[str, Any],
    now_ts: float,
    clear_a6_id_lists: bool,
) -> dict[int, Mapping[str, Any]]:
    """为每个入选 `channel_id` 精确匹配胜出挂牌行（单挂牌 O(1)；多挂牌同全量 cohort 复跑 `rank_candidates` 消歧）。"""
    grouped: dict[int, list[Mapping[str, Any]]] = {}
    for r in clean_rows:
        cid = _safe_int(r.get("channel_id"))
        if cid is not None and cid in eligible_by_cid:
            grouped.setdefault(cid, []).append(r)

    sc_override = {} if clear_a6_id_lists else None
    pi_override = {} if clear_a6_id_lists else None
    row_by_id: dict[int, Mapping[str, Any]] = {}
    for cid, cand_rows in grouped.items():
        if len(cand_rows) == 1:
            row_by_id[cid] = cand_rows[0]
            continue
        others = [r for r in clean_rows if _safe_int(r.get("channel_id")) != cid]
        best_row: Mapping[str, Any] | None = None
        best_key = (1, math.inf, math.inf)
        for cr in cand_rows:
            sub = channel_ranker.rank_candidates(
                [cr, *others],
                baseline=baseline,
                now=now_ts,
                short_context_channels=sc_override,
                prompt_injected_channels=pi_override,
            )
            matched = next((c for c in sub if c.channel_id == cid), None)
            if matched is not None and matched.eligible and math.isfinite(matched.score):
                key = (0, matched.score, math.inf if matched.eff_cost is None else matched.eff_cost)
                if key < best_key:
                    best_key = key
                    best_row = cr
        if best_row is not None:
            row_by_id[cid] = best_row
    return row_by_id


def evaluate_station_rows(
    station_id: str,
    rows: Sequence[Mapping[str, Any]],
    model: str,
    *,
    fx_cny_per_usd: float = DEFAULT_FX_CNY_PER_USD,
    fx_verified: bool = True,
    now_ts: float | None = None,
    clear_a6_id_lists: bool = False,
    balance_usd: float | None = None,
    balance_known: bool = False,
    market_truncated: bool = False,
    min_telemetry_coverage: float = DEFAULT_MIN_TELEMETRY_COVERAGE,
) -> StationModelSummary:
    """对单站单模型原始市场行执行统一选池并输出跨站可比绝对有效成本（零全局写、零字段伪造）。"""
    ts = time.time() if now_ts is None else float(now_ts)
    fx_valid = (
        not isinstance(fx_cny_per_usd, bool)
        and isinstance(fx_cny_per_usd, (int, float))
        and math.isfinite(float(fx_cny_per_usd))
        and float(fx_cny_per_usd) > 0
    )
    fx = float(fx_cny_per_usd) if fx_valid else DEFAULT_FX_CNY_PER_USD
    fx_ok = bool(fx_verified) and fx_valid
    bal_ok = bool(balance_known) and balance_usd is not None and not isinstance(balance_usd, bool) and math.isfinite(float(balance_usd))
    bal_val = float(balance_usd) if bal_ok else None

    clean_rows = [r for r in rows if isinstance(r, Mapping) and _safe_int(r.get("channel_id")) is not None]
    if not clean_rows:
        return StationModelSummary(
            station_id=station_id,
            model=model,
            fx_cny_per_usd=fx,
            fx_verified=fx_ok,
            rows_count=len(rows),
            eligible_count=0,
            balance_usd=bal_val,
            balance_known=bal_ok,
            market_truncated=bool(market_truncated),
        )

    baseline = latency_gate.model_baseline(clean_rows, model)
    ranked = channel_ranker.rank_candidates(
        clean_rows,
        baseline=baseline,
        now=ts,
        short_context_channels={} if clear_a6_id_lists else None,
        prompt_injected_channels={} if clear_a6_id_lists else None,
    )
    eligible = [c for c in ranked if c.eligible]
    sel = channel_ranker.select_pool(
        ranked,
        target_min=channel_ranker.POOL_MIN_KEEP,
        target_max=channel_ranker.POOL_SOFT_MAX,
        capacity=None,
    )
    pool_target = tuple(sel.target)

    eligible_by_cid: dict[int, channel_ranker.RankedCandidate] = {}
    for c in eligible:
        eligible_by_cid.setdefault(c.channel_id, c)
    pool_cands = [eligible_by_cid[cid] for cid in pool_target if cid in eligible_by_cid]
    if not pool_cands:
        return StationModelSummary(
            station_id=station_id,
            model=model,
            fx_cny_per_usd=fx,
            fx_verified=fx_ok,
            rows_count=len(rows),
            eligible_count=len(eligible),
            balance_usd=bal_val,
            balance_known=bal_ok,
            market_truncated=bool(market_truncated),
        )

    row_by_id = _select_winning_rows(
        clean_rows,
        {c.channel_id: c for c in pool_cands},
        baseline=baseline,
        now_ts=ts,
        clear_a6_id_lists=clear_a6_id_lists,
    )
    pool_rows = [row_by_id[c.channel_id] for c in pool_cands if c.channel_id in row_by_id]

    effs = [c.eff_cost for c in pool_cands if c.eff_cost is not None and math.isfinite(c.eff_cost)]
    adj_costs = [
        c.eff_cost / max(0.01, c.success)
        for c in pool_cands
        if c.eff_cost is not None and math.isfinite(c.eff_cost) and c.success is not None and c.success >= 0
    ]

    hits: list[float] = []
    ttfts: list[float] = []
    both_verified_rows = 0
    for r in pool_rows:
        row_hit: float | None = None
        st = str(r.get("cache_hit_state") or "").strip().lower()
        if st == "zero":
            row_hit = 0.0
        elif st not in ("no_calls", "no_data"):
            raw_h = r.get("cache_hit_rate_24h")
            if raw_h is not None and not isinstance(raw_h, bool):
                try:
                    hv = float(raw_h)
                    if math.isfinite(hv) and 0.0 <= hv <= 10_000.0:
                        row_hit = hv / 100.0
                except (TypeError, ValueError):
                    pass
        if row_hit is not None:
            hits.append(row_hit)

        eff_ttft, _ = latency_gate.effective_ttft_ms(r)
        row_ttft_ok = eff_ttft is not None and math.isfinite(eff_ttft) and eff_ttft > 0
        if row_ttft_ok:
            ttfts.append(float(eff_ttft))  # type: ignore[arg-type]
        if row_hit is not None and row_ttft_ok:
            both_verified_rows += 1

    tpss: list[float] = []
    for r in pool_rows:
        raw_s = r.get("throughput_tps")
        if raw_s is not None and not isinstance(raw_s, bool):
            try:
                sv = float(raw_s)
                if math.isfinite(sv) and sv > 0:
                    tpss.append(sv)
            except (TypeError, ValueError):
                pass

    pool_eff_usd = statistics.mean(effs) if effs else None
    pool_cost_usd = statistics.mean(adj_costs) if adj_costs else None
    pool_cost_cny = (pool_cost_usd * fx) if pool_cost_usd is not None else None

    coverage = both_verified_rows / len(pool_rows) if pool_rows else 0.0
    min_both_n = max(1, math.ceil(len(pool_rows) * float(min_telemetry_coverage))) if pool_rows else 1
    verified = (
        both_verified_rows >= min_both_n
        and not market_truncated
    )

    listings: list[tuple[int, int]] = []
    for cid in pool_target:
        r = row_by_id.get(cid)
        if r is not None:
            lid = r.get("listing_id")
            if isinstance(lid, int) and not isinstance(lid, bool):
                listings.append((cid, int(lid)))

    return StationModelSummary(
        station_id=station_id,
        model=model,
        fx_cny_per_usd=fx,
        fx_verified=fx_ok,
        rows_count=len(rows),
        eligible_count=len(eligible),
        pool_target=pool_target,
        target_listings=tuple(listings),
        pool_eff_cost_usd=pool_eff_usd,
        pool_cost_usd=pool_cost_usd,
        pool_cost_cny=pool_cost_cny,
        avg_hit_pct=round(statistics.mean(hits), 1) if hits else None,
        med_ttft_ms=round(statistics.median(ttfts), 1) if ttfts else None,
        avg_tps=round(statistics.mean(tpss), 1) if tpss else None,
        telemetry_coverage=round(coverage, 3),
        has_verified_telemetry=verified,
        balance_usd=bal_val,
        balance_known=bal_ok,
        market_truncated=bool(market_truncated),
    )


@dataclass(frozen=True)
class GroupComparison:
    """单个 Magpie `group/<id>` 的只读跨站成本对比结论（不写 providers.json）。"""

    group_id: str
    members: tuple[str, ...]
    incumbent_station: str | None
    cheapest_station: str | None
    savings_pct: float | None
    recommendation: str
    summaries: Mapping[str, StationModelSummary]

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "members": list(self.members),
            "incumbent_station": self.incumbent_station,
            "cheapest_station": self.cheapest_station,
            "savings_pct": self.savings_pct,
            "recommendation": self.recommendation,
            "summaries": {k: v.to_dict() for k, v in self.summaries.items()},
        }


def compare_group_stations(
    group_id: str,
    members: Sequence[str],
    summaries: Mapping[str, StationModelSummary],
    *,
    hysteresis_pct: float = DEFAULT_HYSTERESIS_PCT,
    min_balance_usd: float = DEFAULT_MIN_BALANCE_USD,
    paid_stations: frozenset[str] | None = None,
) -> GroupComparison:
    """纯只读比价建议：比较 group 内已配置的付费中转站，输出可解释建议字符串。"""
    cur = tuple(str(m).strip() for m in members if str(m).strip())
    relays = PAID_RELAY_STATIONS if paid_stations is None else paid_stations

    paid_order: list[str] = []
    for ref in cur:
        prov, _, _ = ref.partition("/")
        pl = prov.lower()
        if pl in relays and pl not in paid_order:
            paid_order.append(pl)

    incumbent = paid_order[0] if paid_order else None
    scored = [
        sid for sid in paid_order
        if sid in summaries and summaries[sid].pool_cost_cny is not None
    ]
    cheapest_in_group = (
        min(scored, key=lambda sid: (float(summaries[sid].pool_cost_cny), sid))  # type: ignore[arg-type]
        if scored
        else incumbent
    )

    if incumbent and incumbent in summaries:
        inc_s = summaries[incumbent]
        if inc_s.balance_known and inc_s.balance_usd is not None and inc_s.balance_usd < float(min_balance_usd):
            funded = [
                sid for sid in paid_order[1:]
                if sid in summaries
                and summaries[sid].balance_known
                and summaries[sid].balance_usd is not None
                and summaries[sid].balance_usd >= float(min_balance_usd)
                and summaries[sid].eligible_count > 0
                and not summaries[sid].market_truncated
            ]
            if funded:
                funded.sort(key=lambda sid: (
                    0 if (summaries[sid].fx_verified and summaries[sid].has_verified_telemetry and summaries[sid].pool_cost_cny is not None) else (1 if summaries[sid].pool_cost_cny is not None else 2),
                    math.inf if summaries[sid].pool_cost_cny is None else float(summaries[sid].pool_cost_cny),
                    sid,
                ))
                return GroupComparison(
                    group_id=group_id,
                    members=cur,
                    incumbent_station=incumbent,
                    cheapest_station=cheapest_in_group,
                    savings_pct=None,
                    recommendation=f"alert:low_balance_incumbent({incumbent}=${inc_s.balance_usd:.2f}->{funded[0]})",
                    summaries=dict(summaries),
                )

    if len(scored) < 2:
        return GroupComparison(
            group_id=group_id,
            members=cur,
            incumbent_station=incumbent,
            cheapest_station=cheapest_in_group,
            savings_pct=None,
            recommendation="single_paid_station",
            summaries=dict(summaries),
        )

    assert incumbent is not None
    inc_s = summaries[incumbent]
    ranked = sorted(scored, key=lambda sid: (float(summaries[sid].pool_cost_cny), sid))  # type: ignore[arg-type]
    cheapest = ranked[0]
    chal_s = summaries[cheapest]

    if cheapest == incumbent:
        if not inc_s.fx_verified:
            rec_inc = f"hold:fx_unverified({incumbent})"
        elif inc_s.market_truncated:
            rec_inc = f"hold:incumbent_truncated({incumbent})"
        elif not inc_s.has_verified_telemetry:
            rec_inc = f"hold:incumbent_telemetry_unverified({incumbent})"
        else:
            rec_inc = "incumbent_ok"
        return GroupComparison(
            group_id=group_id,
            members=cur,
            incumbent_station=incumbent,
            cheapest_station=incumbent,
            savings_pct=0.0,
            recommendation=rec_inc,
            summaries=dict(summaries),
        )

    if inc_s.pool_cost_cny is None or inc_s.pool_cost_cny <= 0 or chal_s.pool_cost_cny is None:
        return GroupComparison(
            group_id=group_id,
            members=cur,
            incumbent_station=incumbent,
            cheapest_station=cheapest,
            savings_pct=None,
            recommendation="hold:invalid_cost",
            summaries=dict(summaries),
        )

    savings_ratio = 1.0 - (chal_s.pool_cost_cny / inc_s.pool_cost_cny)
    savings_pct = round(savings_ratio * 100.0, 1)

    if not inc_s.fx_verified or not chal_s.fx_verified:
        rec = f"hold:fx_unverified({cheapest})"
    elif inc_s.market_truncated:
        rec = f"hold:incumbent_truncated({incumbent})"
    elif not inc_s.has_verified_telemetry:
        rec = f"hold:incumbent_telemetry_unverified({incumbent})"
    elif not chal_s.balance_known:
        rec = f"hold:balance_unknown({cheapest})"
    elif chal_s.balance_usd is not None and chal_s.balance_usd < float(min_balance_usd):
        rec = f"hold:low_balance({cheapest}=${chal_s.balance_usd:.2f})"
    elif not chal_s.has_verified_telemetry:
        rec = f"hold:telemetry_unverified({cheapest})"
    elif savings_ratio < float(hysteresis_pct):
        rec = f"hold:within_hysteresis({savings_pct:.1f}%<{hysteresis_pct * 100:.0f}%)"
    else:
        rec = f"recommend:{cheapest}_over_{incumbent}(savings={savings_pct:.1f}%)"

    return GroupComparison(
        group_id=group_id,
        members=cur,
        incumbent_station=incumbent,
        cheapest_station=cheapest,
        savings_pct=savings_pct,
        recommendation=rec,
        summaries=dict(summaries),
    )


__all__ = [
    "DEFAULT_FX_CNY_PER_USD",
    "DEFAULT_HYSTERESIS_PCT",
    "DEFAULT_LOW_BALANCE_ALERT_USD",
    "DEFAULT_MIN_BALANCE_USD",
    "DEFAULT_MIN_TELEMETRY_COVERAGE",
    "GroupComparison",
    "PAID_RELAY_STATIONS",
    "StationModelSummary",
    "compare_group_stations",
    "evaluate_station_rows",
    "load_paid_relay_stations",
]
