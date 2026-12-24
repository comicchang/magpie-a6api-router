"""A6API 渠道证据与倍率门槛派生（Layer 1 纯算法层，自 `a6api_pool_gates` 正交拆出）。

职责：峰谷画像只读解析、名单门（`load_denylist` / `_gate_pass`）、证据新鲜度、
倍率证据与恢复门派生辅助（`derive_max_ratio` / `_derive_recovery_gates`）。
零网络 I/O、零平台写操作、零 Layer 3 CLI 反向导入；`a6api_pool_gates` 经导入回绑
继续对外再导出全部符号，调用方无需改动。
"""
from __future__ import annotations

import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import json
import math
from pathlib import Path
import statistics
import time
from typing import Any

from . import a6api_pool_ops as _pool_ops
from . import channel_ranker as _cr
from . import routing_policy

Workload = _cr.Workload

_epoch_of = _pool_ops._epoch_of
_num = _pool_ops._num

TZ_SHANGHAI = datetime.timezone(datetime.timedelta(hours=8))

DEFAULT_WORKLOAD = Workload()
SNAPSHOT_STALE_HOURS = _pool_ops.SNAPSHOT_STALE_HOURS
ROUTE_WRITE_WARN_STALE_S = 6 * 3600
MAX_RATIO_FLOOR = 0.0001
MAX_RATIO_CEILING = 0.5
ROUTE_FLOOR_QUANTUM_BPS = 100
POOL_MIN_SUCCESS_RATE_BPS = 9000
POOL_MIN_RECENT_SUCCESS_RATE_BPS = 8500
POOL_RECENT_SR_MIN_SAMPLES = 20
POOL_BAD_FAILURE_CODES = frozenset({
    "all_upstreams_failed",
    "upstream_unavailable_retry",
    "upstream_unavailable",
    "upstream_error",
    "upstream_invalid_response",
    "do_request_failed",
    "empty_response",
    "empty_stream_response",
})

from ._compat import resolve_cache_path

DEFAULT_PEAK_PROFILE = resolve_cache_path("a6api-peak", "peak-profiles.json")
GUARD_VERDICTS_PATH = resolve_cache_path("billing-guard", "verdicts.json")
DENY_STATES = ("blacklist", "hold")
SINK_STATES = ("downgrade",)

def beijing_hour(now_ts: float | None = None) -> int:
    """Asia/Shanghai 当前小时（0–23，无夏令时）。"""
    ts = time.time() if now_ts is None else float(now_ts)
    return datetime.datetime.fromtimestamp(ts, TZ_SHANGHAI).hour


def load_peak_profile(path: "str | Path | None" = None) -> dict | None:
    """只读加载峰谷画像 JSON；缺失/损坏/形态不符 → None（纯标准库，零 CLI 导入）。"""
    target = DEFAULT_PEAK_PROFILE if path is None else Path(path)
    try:
        doc = json.loads(target.expanduser().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) and isinstance(doc.get("models"), dict) else None


def peak_multiplier(profile: dict | None, model: str, channel: Any, hour: int) -> float:
    """渠道当前小时峰谷倍率；无画像/无数据/低于 1.0 → 1.0。"""
    if not profile:
        return 1.0
    try:
        channels = (profile or {}).get("models", {}).get(str(model), {}).get("channels", {})
        hours = channels.get(str(channel), {}).get("hours", {})
        raw = hours.get(f"{int(hour) % 24:02d}", {}).get("multiplier")
    except (AttributeError, TypeError, ValueError):
        return 1.0
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return 1.0
    value = float(raw)
    if not math.isfinite(value) or value < 1.0:
        return 1.0
    return value


def _peak_ctx(peak_ctx: dict | None) -> tuple[dict | None, int]:
    if not isinstance(peak_ctx, dict):
        return None, 0
    profile = peak_ctx.get("profile")
    profile = profile if isinstance(profile, dict) else None
    hour = peak_ctx.get("hour")
    if isinstance(hour, bool) or not isinstance(hour, int):
        hour = beijing_hour()
    return profile, hour % 24


def _peak_worst_factor(profile: dict | None, model: str, channel: Any) -> float:
    if not profile:
        return 1.0
    return max(peak_multiplier(profile, model, channel, hour) for hour in range(24))


def _rate_bps(value: object) -> int | None:
    """成功率/命中率统一归一化到 bps（0..10000）：兼容 int/float/数值串及 0..1 浮点口径。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v) or v < 0.0 or v > 10000.0:
        return None
    if v == 0.0:
        return 0
    if v <= 1.0 and (isinstance(value, float) or (isinstance(value, str) and "." in value)):
        return int(round(v * 10000.0))
    return int(round(v))


def _cooling_state(row: dict) -> tuple[bool, int]:
    """返回 (是否处于冷却/熔断态, 最大剩余冷却秒数)，同时兼容 circuit_status 与 cooldown_status。"""
    cooling = row.get("circuit_blocked") is True
    max_rem = 0
    for key in ("circuit_status", "cooldown_status"):
        st = row.get(key)
        if not isinstance(st, dict):
            continue
        state = str(st.get("state") or "").strip().lower()
        if state in ("cooling", "open", "half_open"):
            cooling = True
            rem = _num(st.get("remaining_seconds"))
            if rem is not None and rem > max_rem:
                max_rem = int(rem)
    return cooling, max_rem


def _row_pool_healthy(row: dict, deny: set[int] | frozenset[int] = frozenset()) -> bool:
    """渠道行是否可进池：未停用 + 未长冷却 + 24h 与近窗成功率达标 + 无持续坏失败 + 未拉黑。

    短时瞬态冷却（`< 600s` 且 `sr24 ≥ 90%`、`recent_sr ≥ 85%`、非尾端断流）与高成功率渠道的
    偶发单次 `last_failure_code` 不再将整组高量低价渠道逐出订阅池（平台本身会自动绕开冷却中渠道），
    避免池成员剧烈震荡回退到 5×–10× 贵池。
    """
    try:
        cid = int(row.get("channel_id") or 0)
    except (TypeError, ValueError):
        cid = 0
    if cid and cid in deny:
        return False
    if row.get("user_channel_disabled") or row.get("supplier_channel_disabled"):
        return False
    is_cooling, _rem = _cooling_state(row)
    transient_cool = is_cooling and _cr.is_transient_cooling(row)
    if is_cooling and not transient_cool:
        return False
    sr = _rate_bps(row.get("success_rate_24h"))
    if sr is not None and sr < POOL_MIN_SUCCESS_RATE_BPS:
        return False
    sr_rec = _rate_bps(row.get("recent_success_rate"))
    samples = _num(row.get("sample_count"))
    enough_samples = samples is None or samples >= POOL_RECENT_SR_MIN_SAMPLES
    if (
        sr_rec is not None
        and enough_samples
        and sr_rec < POOL_MIN_RECENT_SUCCESS_RATE_BPS
    ):
        return False
    if _cr.is_tail_outage(row):
        return False
    failure = str(row.get("last_failure_code") or "")
    if failure in POOL_BAD_FAILURE_CODES:
        fail_at = _num(row.get("last_failure_at"))
        ok_at = _num(row.get("last_success_at"))
        if (
            fail_at is None or ok_at is None
            or fail_at <= 0 or ok_at <= 0
            or fail_at >= ok_at
        ):
            isolated_blip = (
                sr is not None and sr >= 9500
                and sr_rec is not None and enough_samples and sr_rec >= 9000
                and (not is_cooling or transient_cool)
            )
            if not isolated_blip:
                return False
    return True


def load_denylist(path: "str | Path | None" = None) -> dict:
    """billing_guard verdicts.json（to_json 形态）→ 名单门集合（可选增强，缺失返回空集）。"""
    p = GUARD_VERDICTS_PATH if path is None else Path(path)
    deny: set[tuple[str, int]] = set()
    sink: set[tuple[str, int]] = set()
    deny_channel: set[int] = set()
    whitelist: set[int] = set()
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("verdicts.json 顶层非对象")
        entries = data.get("channels") or {}
        if not isinstance(entries, dict):
            raise ValueError("channels 非对象")
        for e in entries.values():
            if not isinstance(e, dict):
                continue
            state = e.get("state")
            model = e.get("model")
            try:
                cid = int(e["channel"])
            except (KeyError, TypeError, ValueError):
                continue
            if state == "blacklist":
                deny_channel.add(cid)
            if model is not None:
                if state in DENY_STATES:
                    deny.add((str(model), cid))
                elif state in SINK_STATES:
                    sink.add((str(model), cid))
        wl = data.get("whitelist") or {}
        for c in (wl.get("channels") or []) if isinstance(wl, dict) else []:
            try:
                whitelist.add(int(c))
            except (TypeError, ValueError):
                continue
    except (OSError, ValueError):
        return {"deny": set(), "sink": set(), "deny_channel": set(), "whitelist": set()}
    return {"deny": deny, "sink": sink, "deny_channel": deny_channel, "whitelist": whitelist}


def _gate_pass(model: str, cid: Any, denylist: dict) -> bool:
    try:
        cid = int(cid)
    except (TypeError, ValueError):
        return True
    if cid in (denylist.get("whitelist") or set()):
        return True
    if cid in (denylist.get("deny_channel") or set()):
        return False
    return (model, cid) not in (denylist.get("deny") or set())


def _fmt_denylist(denylist: dict) -> str:
    n = len(denylist.get("deny") or set())
    s = len(denylist.get("sink") or set())
    c = len(denylist.get("deny_channel") or set())
    w = len(denylist.get("whitelist") or set())
    if not (n or s or c or w):
        return "名单门：未生效（无 verdicts.json 名单）"
    return f"名单门：deny {n} 个组合/降权沉底 {s} 个组合/{c} 渠道，whitelist {w} 渠道"


def evidence_age_s(rows: list[dict], *, now: float | None = None) -> tuple[float | None, int]:
    """快照行的价目证据龄期：返回 (最老行龄秒, 缺/坏 observed_at 的行数)。"""
    now = time.time() if now is None else float(now)
    oldest = 0.0
    missing = 0
    for row in rows:
        stamp = _epoch_of(row.get("observed_at")) if isinstance(row, dict) else None
        if stamp is None:
            missing += 1
            continue
        oldest = max(oldest, max(0.0, now - stamp))
    if not rows:
        return None, 0
    return oldest, missing


def gates_evidence_stale(
    rows: list[dict],
    *,
    now: float | None = None,
    ttl_hours: float = SNAPSHOT_STALE_HOURS,
) -> tuple[bool, str]:
    oldest, missing = evidence_age_s(rows, now=now)
    ttl_s = float(ttl_hours) * 3600.0
    if oldest is None:
        return True, "snapshot_empty"
    if missing:
        return True, f"observed_at_missing:{missing}"
    if oldest > ttl_s:
        return True, f"observed_at_stale:{oldest / 3600.0:.1f}h>{ttl_hours:g}h"
    if oldest > ROUTE_WRITE_WARN_STALE_S:
        return False, f"warn_stale:{oldest / 3600.0:.1f}h>{ROUTE_WRITE_WARN_STALE_S / 3600:.0f}h"
    return False, f"fresh:{oldest / 3600.0:.2f}h"


def model_evidence_notes(
    rows: list[dict],
    models: list[str],
    *,
    now: float | None = None,
    ttl_hours: float = SNAPSHOT_STALE_HOURS,
) -> dict[str, str]:
    stale: dict[str, str] = {}
    for model in models:
        subset = [row for row in rows if isinstance(row, dict) and row.get("model_name") == model]
        if not subset:
            stale[model] = "model_rows_missing"
            continue
        is_stale, note = gates_evidence_stale(subset, now=now, ttl_hours=ttl_hours)
        if is_stale:
            stale[model] = note
    return stale


def snapshot_age_hours(path: "str | Path") -> float | None:
    try:
        st = Path(path).stat()
    except OSError:
        return None
    return max(0.0, (time.time() - st.st_mtime) / 3600.0)


def _workload(value: "Workload | None" = None) -> Workload:
    return DEFAULT_WORKLOAD if value is None else value


def _candidate_ratio(candidate: Any) -> float | None:
    if not isinstance(candidate, dict):
        return None
    raw = candidate.get("ratio")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return value


def _row_ratio_evidence(row: dict, *, at_ts: float | None = None) -> Any:
    if not isinstance(row, dict):
        return None
    from . import peak_pricing

    if row.get("peak_follow"):
        if row.get("realtime_ratio_unavailable") and _candidate_ratio({"ratio": row.get("ratio")}) is None:
            return None
        rt = peak_pricing.realtime_listing_ratio(row, at_ts=at_ts)
        return rt if _candidate_ratio({"ratio": rt}) is not None else None
    raw = row.get("ratio")
    if _candidate_ratio({"ratio": raw}) is not None:
        return raw
    if row.get("realtime_ratio_unavailable"):
        return None
    raw = row.get("realtime_ratio_usd")
    return raw if _candidate_ratio({"ratio": raw}) is not None else None


def ratio_evidence(rows: list[dict], model: str, channel_ids: Any) -> tuple[list[dict], list]:
    by_cid: dict = {}
    for row in rows or ():
        if not isinstance(row, dict) or row.get("model_name") != model:
            continue
        cid = row.get("channel_id")
        if isinstance(cid, int) and not isinstance(cid, bool) and cid not in by_cid:
            by_cid[cid] = row
    evidence: list[dict] = []
    missing: list = []
    for raw in channel_ids or ():
        try:
            cid = int(raw)
        except (TypeError, ValueError):
            missing.append(raw)
            continue
        ratio = _row_ratio_evidence(by_cid.get(cid) or {})
        if ratio is None:
            missing.append(cid)
            continue
        evidence.append({"channel_id": cid, "ratio": ratio})
    return evidence, missing


def ratio_ceiling_overflow(evidence: Any, ceiling: float | None = None) -> dict | None:
    hi = MAX_RATIO_CEILING if ceiling is None else ceiling
    worst: dict | None = None
    for cand in evidence or ():
        ratio = _candidate_ratio(cand)
        if ratio is None or ratio <= hi:
            continue
        if worst is None or ratio > worst["ratio"]:
            worst = {"channel_id": (cand or {}).get("channel_id"), "ratio": ratio}
    return worst


def derive_max_ratio(
    evidence: Any,
    *,
    ceiling: float | None = None,
    floor: float | None = None,
) -> str:
    cands = list(evidence or ())
    ratios = [v for v in (_candidate_ratio(c) for c in cands) if v is not None]
    if not ratios:
        raise LookupError(
            f"候选集无可用 ratio（{len(cands)} 个候选均缺倍率/非正值），无法派生 max_ratio"
        )
    hi_ratio = MAX_RATIO_CEILING if ceiling is None else ceiling
    lo_ratio = MAX_RATIO_FLOOR if floor is None else floor
    quantum = Decimal("0.0001")
    top = Decimal(str(max(ratios))).quantize(quantum, rounding=ROUND_CEILING)
    lo = Decimal(str(lo_ratio)).quantize(quantum, rounding=ROUND_CEILING)
    hi = Decimal(str(hi_ratio)).quantize(quantum, rounding=ROUND_FLOOR)
    if lo > hi:
        raise LookupError(f"max_ratio 政策边界非法：floor {lo_ratio} > ceiling {hi_ratio}")
    return format(min(max(top, lo), hi), "f")


def _ratio_ceiling(value: float) -> Decimal:
    return Decimal(str(round(value, 9))).quantize(Decimal("0.0001"), rounding=ROUND_CEILING)


def _num_or_none(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _ttft_key(entry: dict) -> float:
    value = entry.get("ttft")
    return math.inf if value is None else float(value)


def _default_policy_overrides(model: str) -> dict:
    return dict(routing_policy.load_model_config_overrides().get(model) or {})


def _default_policy_bounds(model: str) -> tuple[float, float]:
    ov = _default_policy_overrides(model)
    floors = routing_policy.load_cache_floors()
    row = floors.get(model) or floors.get("*") or {}
    canonical = int(row.get("canonical_floor_bps") or 3000)
    override_bps = row.get("override_bps")
    floor_bps = int(ov["min_cache_hit_rate_bps"]) if "min_cache_hit_rate_bps" in ov else int(
        canonical if override_bps is None else override_bps
    )
    ratio = float(ov.get("max_ratio", 0.1))
    return ratio, floor_bps


def _derive_recovery_gates(
    entries: list[dict],
    lo: int,
    hi: int,
    base_max_ratio: float,
    base_floor_bps: float,
    *,
    pin_ratio: bool,
    pin_floor: bool,
    floor_cap: "int | None" = None,
) -> dict | None:
    if len(entries) < lo:
        return None
    ratios = sorted({
        _ratio_ceiling(e["eff_ratio"]) for e in entries
        if e["eff_ratio"] <= MAX_RATIO_CEILING + 1e-9
    })
    if not ratios:
        return None
    floors = sorted(
        {(e["hit_bps"] // ROUTE_FLOOR_QUANTUM_BPS) * ROUTE_FLOOR_QUANTUM_BPS for e in entries} | {0},
        reverse=True,
    )
    if floor_cap is not None:
        floors = [f for f in floors if f <= int(floor_cap)]

    def _scan(ratio_cap: float, ratio_floor: float) -> list[tuple[float, float, int, float, list[dict]]]:
        out: list[tuple[float, float, int, float, list[dict]]] = []
        for written in ratios:
            if written > ratio_cap + 1e-9 or written < ratio_floor - 1e-9:
                continue
            inside = [e for e in entries if e["eff_ratio"] <= float(written) + 1e-9]
            if len(inside) < lo:
                continue
            for floor in floors:
                picked = [e for e in inside if e["hit_bps"] >= floor or not e["hit_known"]]
                if lo <= len(picked) <= hi:
                    mean_cost = sum(e["cost"] for e in picked) / len(picked)
                    known = [e["ttft"] for e in picked if e["ttft"] is not None]
                    mean_ttft = statistics.fmean(known) if known else math.inf
                    out.append((mean_cost, mean_ttft, int(floor), float(written), picked))
                    break
        return out

    feasible = _scan(base_max_ratio, 0.0)
    widened = False
    if not feasible:
        feasible = _scan(MAX_RATIO_CEILING, base_max_ratio + 1e-9)
        widened = True
    if not feasible:
        return None
    mean_cost, mean_ttft, floor, written, picked = min(
        feasible, key=lambda p: (-p[2], p[3], p[0], p[1])
    )
    picked.sort(key=lambda e: (e["cost"], -e["hit_bps"], _ttft_key(e)))
    gate = {
        "max_ratio": format(Decimal(str(written)), "f"),
        "min_cache_hit_rate_bps": int(floor),
        "count": len(picked),
        "ratio_ceiling": float(written),
        "hit_floor_bps": int(floor),
        "candidates": len(entries),
        "mean_effective_cost_ratio": round(mean_cost, 6),
        "channels": [e["channel_id"] for e in picked],
        "peak_priced": any(e["peak"] > 1.0 for e in entries),
        "recovery": True,
        "recovery_widened_ratio": widened,
        "recovery_from": {
            "max_ratio": base_max_ratio,
            "min_cache_hit_rate_bps": int(base_floor_bps),
            "pinned": {"max_ratio": pin_ratio, "min_cache_hit_rate_bps": pin_floor},
        },
    }
    if mean_ttft != math.inf:
        gate["mean_ttft_ms"] = round(float(mean_ttft), 3)
    return gate

__all__ = [
    "DEFAULT_PEAK_PROFILE",
    "DEFAULT_WORKLOAD",
    "DENY_STATES",
    "GUARD_VERDICTS_PATH",
    "MAX_RATIO_CEILING",
    "MAX_RATIO_FLOOR",
    "POOL_BAD_FAILURE_CODES",
    "POOL_MIN_RECENT_SUCCESS_RATE_BPS",
    "POOL_MIN_SUCCESS_RATE_BPS",
    "POOL_RECENT_SR_MIN_SAMPLES",
    "ROUTE_FLOOR_QUANTUM_BPS",
    "ROUTE_WRITE_WARN_STALE_S",
    "SINK_STATES",
    "SNAPSHOT_STALE_HOURS",
    "TZ_SHANGHAI",
    "_candidate_ratio",
    "_cooling_state",
    "_default_policy_bounds",
    "_default_policy_overrides",
    "_derive_recovery_gates",
    "_fmt_denylist",
    "_gate_pass",
    "_num_or_none",
    "_peak_ctx",
    "_peak_worst_factor",
    "_rate_bps",
    "_ratio_ceiling",
    "_row_pool_healthy",
    "_row_ratio_evidence",
    "_ttft_key",
    "_workload",
    "beijing_hour",
    "derive_max_ratio",
    "evidence_age_s",
    "gates_evidence_stale",
    "load_denylist",
    "load_peak_profile",
    "model_evidence_notes",
    "peak_multiplier",
    "ratio_ceiling_overflow",
    "ratio_evidence",
    "snapshot_age_hours",
]
