"""本地近窗性能微调（平台评分之上的一层有界惩罚；纯函数 + 只读加载器）。

2026-12-01 用户方向：平台评分为主、本地近窗只做有界微调。下列窗口/半衰期/样本门/
上限是实现该方向的**工程参数（非用户条款）**：

1. **平台评分是主分**：渠道快照里的成功率 / 首字 / 吞吐仍由 `channel_ranker` 原样计分，
   本模块不修改平台证据，也不替代平台分。
2. **本地只做微调**：平台说「又快又稳」、但我们自己最近的请求实测慢的渠道，给它的分数
   乘一个有界惩罚系数（`1.0 .. MAX_PENALTY`），让它「稍微掉后一点」，从而可能掉出池子；
   实测不慢（或证据不足）的渠道系数恒为 1.0 —— 本层**只降不升**。
3. **窗口 2h、半衰期 1h**：样本按 `0.5 ** (age/HALF_LIFE_S)` 指数加权；超过窗口的样本
   直接丢弃。渠道停用一会儿后本地证据自然衰减为空 → 系数回到 1.0 → 下次纯按平台分
   重新入池。负分不会永久钉死渠道。
4. **证据来源**：只消费我们自己请求在 `charge_snapshot.json` 里的测量
   （`other.frt`，缺失时回退 `other.upstream_header_ms`）；零探针、零网络、零写盘。
5. **多机并发**：本层是纯函数，同一窗口输入给同一输出；多台机器各自微调可能带来
   池子抖动（工程取舍，未实测），不引入跨机状态或协调器。

口径细节：
- 只认 `type == 2`（扣费行）、整数渠道 id、非负时间戳、正延迟。
- 每 (模型, 渠道) 至少 `MIN_SAMPLES` 条加权样本才出系数（样本不足 = 未知，不是慢）。
- 基线 = 同模型窗口内**全部渠道样本**的加权中位延迟；渠道系数 =
  `clamp((渠道中位 / 基线) ** SLOW_EXPONENT, 1.0, MAX_PENALTY)`。
- 失败率不在此层建模：失败属资金/欠费/质量闭集，由既有 verdicts 与 quality_signals 承载。

加载器 `load_recent_perf()` 只读本地账本快照：
`<billing state dir>/charge_snapshot.json#a6api.rows`。
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from typing import Any, Iterable, Mapping

WINDOW_S = 2 * 3600.0
HALF_LIFE_S = 3600.0
MIN_SAMPLES = 5
#: 极端慢首字（≥90s）仅需 2 条样本即生效，避免正常长上下文预填充被误判反弹。
EXTREME_SLOW_ABS_MS = 90_000.0
MIN_EXTREME_SAMPLES = 2
MAX_PENALTY = 1.35
SLOW_EXPONENT = 0.35
TPS_SLOW_EXPONENT = 0.30
TPS_ABS_FLOOR = 10.0
TPS_MIN_COMPLETION_TOKENS = 30
#: 绝对慢门（中位首字 ≥45s 或实测端到端吞吐 <6 tps 且样本足够）：放宽慢速容忍，优先保低价渠道。
SLOW_ABS_MS = 45_000.0
SLOW_ABS_TPS = 6.0
#: 近 2h 实测大 prompt（≥20k）缓存骤降惩罚与软剔除门（避免突发掉缓存渠道被 24h 均值掩盖）。
CACHE_MIN_PROMPT_TOKENS = 20_000
CACHE_DROP_PENALTY_THRESHOLD = 0.40
CACHE_DROP_EVICT_THRESHOLD = 0.30
CACHE_HEALTHY_PEER_THRESHOLD = 0.50
CACHE_DROP_MAX_MULT = 1.80
STATION = "a6api"
SNAPSHOT_NAME = "charge_snapshot.json"


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return num if math.isfinite(num) else None


def _other(row: Mapping[str, Any]) -> dict:
    raw = row.get("other")
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return raw if isinstance(raw, dict) else {}


def _latency_ms(row: Mapping[str, Any]) -> float | None:
    """单请求首字测量：`frt` 优先，缺失回退 `upstream_header_ms`。"""
    other = _other(row)
    for key in ("frt", "upstream_header_ms"):
        value = _number(other.get(key))
        if value is not None and value > 0:
            return value
    return None


def _created_at(row: Mapping[str, Any]) -> float | None:
    value = _number(row.get("created_at"))
    if value is None:
        return None
    if value > 1e12:  # 毫秒口径
        value /= 1000.0
    return value


def _channel_id(row: Mapping[str, Any]) -> int | None:
    for key in ("channel", "channel_id"):
        value = row.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
    other = _other(row)
    for key in ("actual_channel_id", "channel_id"):
        value = other.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
    raw_attempts = other.get("smart_route_attempts")
    if isinstance(raw_attempts, list):
        attempt_cids: list[int] = []
        for item in raw_attempts:
            if not isinstance(item, Mapping):
                continue
            acid = item.get("channel_id")
            if isinstance(acid, int) and not isinstance(acid, bool) and acid > 0 and acid not in attempt_cids:
                attempt_cids.append(acid)
        if len(attempt_cids) == 1:
            return attempt_cids[0]
    return None


def _eff_tps(row: Mapping[str, Any]) -> float | None:
    """单请求实测端到端输出吞吐（completion_tokens / use_time_s）；样本过短或缺失返回 None。"""
    comp = _number(row.get("completion_tokens"))
    use_s = _number(row.get("use_time"))
    if comp is None or use_s is None or comp < TPS_MIN_COMPLETION_TOKENS or use_s <= 0:
        return None
    return comp / use_s


def _cache_pair(row: Mapping[str, Any]) -> tuple[float, float] | None:
    """提取大 prompt（≥20k）单行 `(cache_tokens, prompt_tokens)`；不足门槛返回 None。"""
    ptok = _number(row.get("prompt_tokens"))
    if ptok is None or ptok < CACHE_MIN_PROMPT_TOKENS:
        return None
    other = _other(row)
    raw_cache = other.get("cache_tokens")
    if raw_cache is None:
        raw_cache = other.get("cached_tokens")
    if raw_cache is None:
        raw_cache = row.get("cache_tokens")
    ctok = _number(raw_cache)
    if ctok is None or ctok < 0:
        ctok = 0.0
    return min(ctok, ptok), ptok


def weighted_median(pairs: Iterable[tuple[float, float]]) -> float | None:
    """(value, weight) → 加权中位；空集/权重非正 → None。"""
    items = sorted((float(v), float(w)) for v, w in pairs if w > 0)
    total = sum(w for _, w in items)
    if not items or total <= 0:
        return None
    half = total / 2.0
    acc = 0.0
    for value, weight in items:
        acc += weight
        if acc >= half:
            return value
    return items[-1][0]


def recent_perf_from_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
    model: str | None = None,
    window_s: float = WINDOW_S,
    half_life_s: float = HALF_LIFE_S,
    min_samples: int = MIN_SAMPLES,
    max_penalty: float = MAX_PENALTY,
) -> dict:
    """账单行 → 每 (模型, 渠道) 的本地近窗延迟与惩罚系数（纯函数，零 IO）。

    返回::

        {"models": {model: {channel_id: {"multiplier": 1.0..max,
                                          "samples": n, "frt_ms": 中位}}},
         "window_s": ..., "half_life_s": ..., "min_samples": ..., "max_penalty": ...,
         "samples": 计入窗口的样本数, "skipped": {...}}

    `multiplier == 1.0` 的条目也会出现（样本足够但实测不慢），便于审计；
    调用方按 id 查 map 时未命中等价于 1.0。
    """
    now_f = float(now)
    window = float(window_s)
    half_life = float(half_life_s) if float(half_life_s) > 0 else 1.0
    min_n = max(1, int(min_samples))
    cap = max(1.0, float(max_penalty))
    groups: dict[str, dict[int, list[tuple[float, float]]]] = defaultdict(
        lambda: defaultdict(list))
    tps_groups: dict[str, dict[int, list[tuple[float, float]]]] = defaultdict(
        lambda: defaultdict(list))
    cache_groups: dict[str, dict[int, list[tuple[float, float, float]]]] = defaultdict(
        lambda: defaultdict(list))
    skipped = {"non_charge": 0, "no_model": 0, "no_channel": 0,
               "no_time": 0, "out_of_window": 0, "no_latency": 0}
    used = 0
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if row.get("type") != 2:
            skipped["non_charge"] += 1
            continue
        name = row.get("model_name")
        if not isinstance(name, str) or not name.strip():
            skipped["no_model"] += 1
            continue
        if model is not None and name != model:
            continue
        cid = _channel_id(row)
        if cid is None:
            skipped["no_channel"] += 1
            continue
        created = _created_at(row)
        if created is None:
            skipped["no_time"] += 1
            continue
        age = now_f - created
        if age < 0 or age > window:
            skipped["out_of_window"] += 1
            continue
        latency = _latency_ms(row)
        if latency is None:
            skipped["no_latency"] += 1
            continue
        weight = 0.5 ** (age / half_life)
        groups[name][cid].append((latency, weight))
        row_tps = _eff_tps(row)
        if row_tps is not None:
            tps_groups[name][cid].append((row_tps, weight))
        cpair = _cache_pair(row)
        if cpair is not None:
            cache_groups[name][cid].append((cpair[0], cpair[1], weight))
        used += 1
    out_models: dict[str, dict[int, dict]] = {}
    for name, per_channel in groups.items():
        pooled = [pair for pairs in per_channel.values() for pair in pairs]
        pooled_baseline = weighted_median(pooled)
        if pooled_baseline is None or pooled_baseline <= 0:
            continue
        # 防高流量慢渠自证合理：若单一慢渠占了大部分流量，按样本池化中位数会被它自己拉高；
        # 取「池化中位数」与「达标渠道各自中位数的中位数」的较小值作为基线。
        ch_medians = [
            m for m in (
                weighted_median(pairs) for pairs in per_channel.values() if len(pairs) >= min_n
            )
            if m is not None and m > 0
        ]
        if len(ch_medians) >= 2:
            ch_medians.sort()
            ch_med = ch_medians[len(ch_medians) // 2]
            baseline = min(pooled_baseline, ch_med)
        else:
            baseline = pooled_baseline
        per_ch_tps = tps_groups.get(name) or {}
        pooled_tps = [pair for pairs in per_ch_tps.values() for pair in pairs]
        tps_baseline = weighted_median(pooled_tps) if pooled_tps else None
        per_ch_cache = cache_groups.get(name) or {}
        ch_cache_hit: dict[int, tuple[float, int]] = {}
        for c_cid, triples in per_ch_cache.items():
            w_p = sum(p * w for _, p, w in triples)
            if w_p > 0:
                w_c = sum(c * w for c, _, w in triples)
                ch_cache_hit[c_cid] = (w_c / w_p, len(triples))
        has_healthy_cache_peer = any(
            cnt >= min_n and hit >= CACHE_HEALTHY_PEER_THRESHOLD
            for hit, cnt in ch_cache_hit.values()
        )
        scoped: dict[int, dict] = {}
        for cid, pairs in per_channel.items():
            median = weighted_median(pairs)
            if median is None:
                continue
            samples = len(pairs)
            lat_mult = 1.0
            if samples >= min_n:
                if median > baseline:
                    lat_mult = max(lat_mult, (median / baseline) ** SLOW_EXPONENT)
                # 绝对慢首字兜底（防单渠道独享流量时 baseline == median 导致 100s 慢渠自证为 1.0）
                if median >= SLOW_ABS_MS:
                    lat_mult = max(lat_mult, (median / SLOW_ABS_MS) ** SLOW_EXPONENT)
            elif samples >= MIN_EXTREME_SAMPLES and median >= EXTREME_SLOW_ABS_MS:
                lat_mult = max(lat_mult, (median / SLOW_ABS_MS) ** SLOW_EXPONENT)
            tps_pairs = per_ch_tps.get(cid) or []
            tps_samples = len(tps_pairs)
            ch_tps = weighted_median(tps_pairs) if tps_pairs else None
            tps_mult = 1.0
            if tps_samples >= min_n and ch_tps is not None and ch_tps > 0:
                if tps_baseline is not None and tps_baseline > 0 and ch_tps < tps_baseline:
                    tps_mult = max(tps_mult, (tps_baseline / ch_tps) ** TPS_SLOW_EXPONENT)
                if ch_tps < TPS_ABS_FLOOR:
                    tps_mult = max(tps_mult, TPS_ABS_FLOOR / max(1.0, ch_tps))
            cache_mult = 1.0
            cache_info = ch_cache_hit.get(cid)
            if cache_info is not None and has_healthy_cache_peer:
                c_hit, c_samples = cache_info
                if c_samples >= min_n and c_hit < CACHE_DROP_PENALTY_THRESHOLD:
                    cache_mult = min(
                        CACHE_DROP_MAX_MULT,
                        CACHE_DROP_PENALTY_THRESHOLD / max(0.10, c_hit),
                    )
            speed_mult = min(cap, lat_mult * tps_mult)
            total_cap = max(cap, CACHE_DROP_MAX_MULT) if cache_mult > 1.0 else cap
            multiplier = min(total_cap, speed_mult * cache_mult)
            entry: dict[str, Any] = {
                "multiplier": round(multiplier, 4),
                "samples": samples,
                "frt_ms": round(median, 1),
            }
            if ch_tps is not None:
                entry["eff_tps"] = round(ch_tps, 2)
                entry["tps_samples"] = tps_samples
            if cache_info is not None:
                entry["cache_hit"] = round(cache_info[0], 4)
                entry["cache_samples"] = cache_info[1]
                entry["has_healthy_cache_peer"] = has_healthy_cache_peer
            scoped[cid] = entry
        if scoped:
            out_models[name] = scoped
    return {"models": out_models, "window_s": window, "half_life_s": half_life,
            "min_samples": min_n, "max_penalty": cap, "samples": used,
            "skipped": skipped, "station": STATION}


def multipliers_for(evidence: Any, model: str) -> dict[int, float]:
    """证据包 → 指定模型的 `{channel_id: multiplier}`；无条目返回空 dict。"""
    if not isinstance(evidence, Mapping):
        return {}
    models = evidence.get("models") if "models" in evidence else evidence
    if not isinstance(models, Mapping):
        return {}
    scoped = models.get(model)
    if not isinstance(scoped, Mapping):
        return {}
    out: dict[int, float] = {}
    for key, value in scoped.items():
        try:
            cid = int(key)
        except (TypeError, ValueError):
            continue
        raw = value.get("multiplier") if isinstance(value, Mapping) else value
        num = _number(raw)
        if num is not None and num > 0:
            is_cache_drop = (
                isinstance(value, Mapping)
                and value.get("has_healthy_cache_peer") is True
                and (_number(value.get("cache_samples")) or 0) >= MIN_SAMPLES
                and (_number(value.get("cache_hit")) is not None)
                and float(_number(value.get("cache_hit")) or 0.0) < CACHE_DROP_PENALTY_THRESHOLD
            )
            eff_cap = max(MAX_PENALTY, CACHE_DROP_MAX_MULT) if is_cache_drop else MAX_PENALTY
            out[cid] = min(eff_cap, max(1.0, float(num)))
    return out


def slow_channels_for(evidence: Any, model: str) -> set[int]:
    """近窗绝对慢渠道集合（中位 frt ≥ SLOW_ABS_MS 且样本 ≥ MIN_SAMPLES）。

    返回全部绝对慢渠道；「全渠道都慢」的零池守卫在 `member_targets` 层按
    当前候选集合判定（本层拿不到候选全集，不能自行清空）。
    """
    if not isinstance(evidence, Mapping):
        return set()
    models = evidence.get("models") if "models" in evidence else evidence
    if not isinstance(models, Mapping):
        return set()
    scoped = models.get(model)
    if not isinstance(scoped, Mapping):
        return set()
    slow: set[int] = set()
    for key, value in scoped.items():
        try:
            cid = int(key)
        except (TypeError, ValueError):
            continue
        if not isinstance(value, Mapping):
            continue
        samples = _number(value.get("samples"))
        frt = _number(value.get("frt_ms"))
        eff_tps = _number(value.get("eff_tps"))
        tps_samples = _number(value.get("tps_samples"))
        if samples is not None and frt is not None and (
            (samples >= MIN_SAMPLES and frt >= SLOW_ABS_MS)
            or (samples >= MIN_EXTREME_SAMPLES and frt >= EXTREME_SLOW_ABS_MS)
        ):
            slow.add(cid)
            continue
        if (
            tps_samples is not None and tps_samples >= MIN_SAMPLES
            and eff_tps is not None and eff_tps < SLOW_ABS_TPS
        ):
            slow.add(cid)
            continue
        cache_samples = _number(value.get("cache_samples"))
        cache_hit = _number(value.get("cache_hit"))
        if (
            value.get("has_healthy_cache_peer") is True
            and cache_samples is not None and cache_samples >= MIN_SAMPLES
            and cache_hit is not None and cache_hit < CACHE_DROP_EVICT_THRESHOLD
        ):
            slow.add(cid)
    return slow


def load_recent_perf(
    *,
    now: float | None = None,
    state_dir: Any = None,
    model: str | None = None,
) -> dict:
    """本地账本快照 → 近窗性能证据（只读：零网络、零写盘、零探针）。

    账本不可读/快照缺失 → 返回空证据并带 `notes`（缺证据 ≠ 慢，调用方按中性处理）。
    """
    import time

    report: dict = {"models": {}, "notes": [], "samples": 0,
                    "station": STATION}
    try:
        from ._compat import resolve_billing_state_dir
    except (ImportError, ValueError) as exc:  # pragma: no cover - 环境损坏路径
        report["notes"].append(f"账单状态路径不可用（{type(exc).__name__}: {exc}）；近窗性能微调跳过")
        return report
    try:
        base = state_dir if state_dir is not None else resolve_billing_state_dir()
        path = __import__("pathlib").Path(base) / SNAPSHOT_NAME
        snapshot = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        report["notes"].append(f"账单快照不可读（{type(exc).__name__}: {exc}）；近窗性能微调跳过")
        return report
    stations = snapshot.get("stations") if isinstance(snapshot, dict) else None
    entry = stations.get(STATION) if isinstance(stations, dict) else None
    rows = entry.get("rows") if isinstance(entry, dict) else None
    if not isinstance(rows, list):
        report["notes"].append("账单快照缺 a6api.rows；近窗性能微调跳过")
        return report
    now_ts = time.time() if now is None else float(now)
    evidence = recent_perf_from_rows(rows, now=now_ts, model=model)
    report.update(evidence)
    return report


__all__ = [
    "HALF_LIFE_S",
    "MAX_PENALTY",
    "MIN_SAMPLES",
    "SLOW_ABS_MS",
    "WINDOW_S",
    "load_recent_perf",
    "multipliers_for",
    "recent_perf_from_rows",
    "slow_channels_for",
    "weighted_median",
]
