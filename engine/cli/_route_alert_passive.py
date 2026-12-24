"""Local zero-cost 4D passive anomaly scanner for ``a6api_route_alert``."""
from __future__ import annotations

import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

from .. import peak_pricing, route_alerts
from ._route_alert_ops import (
    CACHE_DROP_MAX_HIT,
    CACHE_DROP_MIN_PROMPT,
    CACHE_DROP_MIN_SAMPLES,
    PASSIVE_SCAN_WINDOW_S,
    PRICE_SPIKE_EFFECTIVE_FLOOR_USD_MP,
    PRICE_SPIKE_EFFECTIVE_MIN_ROWS,
    PRICE_SPIKE_EFFECTIVE_RATIO,
    PRICE_SPIKE_LISTED_BLACKLIST_RATIO,
    PRICE_SPIKE_LISTED_MIN_ROWS,
    PRICE_SPIKE_LISTED_RATIO,
    PRICE_SPIKE_WINDOW_S,
    QUOTA_PER_USD_CHARGE,
    SLOW_CHARGE_MIN_SAMPLES,
    SLOW_MIN_OUT_TOKENS,
    SLOW_MIN_SAMPLES,
    SLOW_STAGED_TTFT_RATIO,
    SLOW_TPS_MAX_PROMPT_TOKENS,
    SLOW_TPS_THRESHOLD,
    SLOW_TTFT_THRESHOLD_MS,
    USAGE_TAIL_MAX_BYTES,
    _facade_attr,
    _load_channels_snapshot,
    _num,
    _status_of,
    _text,
    _valid_channel_id,
)


def _tail_jsonl(path: Path, *, max_bytes: int = USAGE_TAIL_MAX_BYTES) -> list[dict[str, Any]]:
    """有界读取 JSONL 尾部（默认 4 MiB，丢弃首条截断残行，坏行静默跳过）。"""
    try:
        size = path.stat().st_size
    except OSError:
        return []
    if size <= 0:
        return []
    try:
        with path.open("rb") as handle:
            truncated = size > max_bytes
            if truncated:
                handle.seek(size - max_bytes)
            raw = handle.read()
    except OSError:
        return []
    if truncated:
        nl = raw.find(b"\n")
        if nl < 0:
            return []
        raw = raw[nl + 1:]
    out: list[dict[str, Any]] = []
    for line in raw.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except ValueError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _other_dict(row: dict[str, Any]) -> dict[str, Any]:
    raw = row.get("other")
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return raw if isinstance(raw, dict) else {}


def _snapshot_model_baselines(
    channels_rows: list[dict[str, Any]],
    *,
    at_ts: float | None = None,
) -> tuple[dict[tuple[str, int], dict[str, Any]], dict[str, float], set[str]]:
    """从 `a6api.channels.json` 提取：
    - `snap_rows[(model, cid)]`: 渠道完整快照行（含原生 `peak_*` 元数据，供按账单时间戳算实时期望价）
    - `anchor_p25[model]`: 模型在 `at_ts` 实时峰谷有效成本的 p25 锚（USD/Mp）
    - `cached_models`: 快照中存在缓存能力的模型集合
    """
    snap_rows: dict[tuple[str, int], dict[str, Any]] = {}
    eff_costs_by_model: dict[str, list[float]] = defaultdict(list)
    cached_models: set[str] = set()
    for row in channels_rows:
        model = _text(row.get("model_name"))
        if not model:
            continue
        cid = _valid_channel_id(row.get("channel_id") or row.get("id"))
        base_inp = _num(row.get("input_price_micros"))
        inp = peak_pricing.realtime_price_micros(row, "input", at_ts=at_ts)
        if cid is not None and (base_inp or 0) > 0:
            prev = snap_rows.get((model, cid))
            prev_base = _num(prev.get("input_price_micros")) if isinstance(prev, dict) else None
            if prev is None or (prev_base is not None and base_inp < prev_base):
                snap_rows[(model, cid)] = row
        hit = _num(row.get("cache_hit_rate"))
        if hit is not None and hit > 1.0:
            hit = hit / 100.0
        cache_read = peak_pricing.realtime_price_micros(row, "cache_read", at_ts=at_ts)
        if (hit is not None and hit >= 0.25) or (cache_read or 0) > 0:
            cached_models.add(model)
        if inp is not None and inp > 0:
            eff_hit = min(max(hit or 0.0, 0.0), 0.95)
            if cache_read is not None and cache_read >= 0 and eff_hit > 0:
                eff_micros = inp * (1.0 - eff_hit) + cache_read * eff_hit
            else:
                eff_micros = inp * (1.0 - eff_hit * 0.7)
            eff_costs_by_model[model].append(eff_micros / 1_000_000.0)
    anchor_p25: dict[str, float] = {}
    for model, vals in eff_costs_by_model.items():
        if not vals:
            continue
        vals.sort()
        idx = min(len(vals) - 1, max(0, int(len(vals) * 0.25)))
        anchor_p25[model] = vals[idx]
    return snap_rows, anchor_p25, cached_models


def scan_passive_anomalies(
    *,
    root: Path,
    now: float,
    usage_jsonl: Path | None = None,
    charge_snapshot: Path | None = None,
    channels_path: Path | None = None,
    verdicts_path: Path | None = None,
) -> list[dict[str, Any]]:
    """纯本地旁路 4 维异常扫描（零网络、零付费探针）：
    1. 掉缓存（`cache-alerts.jsonl` + `usage.jsonl` 近 10min 大 prompt 命中率 <30%）；
    2. 速度慢（`usage.jsonl` 近 10min 中位 TTFT ≥20s 或中位有效吞吐 <12 tps）；
    3. 涨价（`charge_snapshot.json` 渠道实结标价 ≥1.45× 快照价 / 模型实结 $/Mp ≥2.2× p25 锚 / `verdicts.json` 新近超收裁决）。
    """
    anomalies: list[dict[str, Any]] = []
    load_snap = _facade_attr("_load_channels_snapshot", _load_channels_snapshot)
    channels_rows = load_snap(channels_path)
    snap_rows, anchor_p25, cached_models = _snapshot_model_baselines(channels_rows, at_ts=now)

    # 1. cache_breaker 告警账本（cache-alerts.jsonl）
    for row in route_alerts.read_jsonl(route_alerts.cache_alerts_path(root)):
        provider = (_text(row.get("provider")) or "").lower()
        if provider != "a6api":
            continue
        kind = _text(row.get("kind")) or ""
        if kind not in ("incident_opened", "incident_reclosed"):
            continue
        ts = route_alerts.alert_ts(row)
        if ts is None or now - ts > PASSIVE_SCAN_WINDOW_S or ts - now > 60:
            continue
        model = _text(row.get("model"))
        if model:
            anomalies.append({
                "kind": "cache_drop",
                "source": "cache_breaker",
                "model": model,
                "detail": f"{kind}:{row.get('reason') or ''}",
            })

    # 2. 本地 usage.jsonl 尾部扫描（速度慢 + 掉缓存）
    if usage_jsonl is None:
        try:
            from .. import a6api_scope
            usage_path = a6api_scope.default_magpie_usage_jsonl()
        except Exception:  # noqa: BLE001
            usage_path = Path.home() / ".config" / "magpie" / "usage.jsonl"
    else:
        usage_path = Path(usage_jsonl)

    try:
        from .. import a6api_scope as _scope
        parse_ts = _scope._parse_usage_ts
        extract_model = _scope._extract_a6api_model
    except Exception:  # noqa: BLE001
        parse_ts = None
        extract_model = None

    if parse_ts is not None and extract_model is not None and usage_path.is_file():
        ttft_by_model: dict[str, list[float]] = defaultdict(list)
        tps_by_model: dict[str, list[float]] = defaultdict(list)
        cache_stats: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])  # [cache_read, prompt_total, count, any_cache_field]
        for row in _tail_jsonl(usage_path):
            ts = parse_ts(row)
            if ts is None or now - ts > PASSIVE_SCAN_WINDOW_S or ts - now > 60:
                continue
            model = extract_model(row)
            if not model:
                continue
            status = _status_of(row)
            if status is not None and (status < 200 or status >= 300):
                continue
            in_tok = _num(row.get("in")) or 0.0
            cr_raw = _num(row.get("cache_read"))
            cw_tok = _num(row.get("cache_write")) or 0.0
            cr_tok = cr_raw if (cr_raw is not None and cr_raw >= 0) else 0.0
            prompt_total = in_tok + cr_tok + cw_tok
            ms = _num(row.get("ms"))
            ttft = _num(row.get("ttft_ms"))
            first_reasoning = _num(row.get("first_reasoning_ms"))
            # 真实首字时间优先取 min(ttft_ms, first_reasoning_ms)；
            # 若 ttft_ms 几乎等于整请求耗时 ms（≥85% 且 >15s），属 relay a6apiStageSse 暂存工具调用/思考帧直至收尾，不是上游首字慢。
            eff_ttft: float | None = None
            if first_reasoning is not None and first_reasoning > 0:
                eff_ttft = min(ttft, first_reasoning) if (ttft is not None and ttft > 0) else first_reasoning
            elif ttft is not None and ttft > 0:
                eff_ttft = ttft
            staged_buffered = (
                ttft is not None
                and ms is not None
                and ms > 15_000
                and ttft >= ms * SLOW_STAGED_TTFT_RATIO
            )
            if eff_ttft is not None and not staged_buffered:
                ttft_by_model[model].append(eff_ttft)
            out_tok = _num(row.get("out"))
            # 超大上下文（>120k）或暂存缓冲轮的端到端 ms 含长预填充/思考时间，不误判为低 TPS；
            # 常规上下文用扣除首字后的生成耗时（或整耗时）评估真实流式吞吐。
            if (
                not staged_buffered
                and prompt_total <= SLOW_TPS_MAX_PROMPT_TOKENS
                and out_tok is not None
                and out_tok >= SLOW_MIN_OUT_TOKENS
                and ms is not None
                and ms > 0
            ):
                gen_ms = (ms - eff_ttft) if (eff_ttft is not None and ms - eff_ttft >= 1000) else ms
                tps_by_model[model].append(out_tok / (gen_ms / 1000.0))
            if prompt_total >= CACHE_DROP_MIN_PROMPT:
                st = cache_stats[model]
                st[0] += cr_tok
                st[1] += prompt_total
                st[2] += 1.0
                if cr_raw is not None:
                    st[3] = 1.0

        for model in sorted(set(ttft_by_model) | set(tps_by_model)):
            ttfts = ttft_by_model.get(model) or []
            tpss = tps_by_model.get(model) or []
            med_ttft = statistics.median(ttfts) if len(ttfts) >= SLOW_MIN_SAMPLES else None
            med_tps = statistics.median(tpss) if len(tpss) >= SLOW_MIN_SAMPLES else None
            if (med_ttft is not None and med_ttft >= SLOW_TTFT_THRESHOLD_MS) or (
                med_tps is not None and med_tps < SLOW_TPS_THRESHOLD
            ):
                anomalies.append({
                    "kind": "slow_speed",
                    "source": "usage_jsonl",
                    "model": model,
                    "median_ttft_ms": round(med_ttft, 1) if med_ttft is not None else None,
                    "median_tps": round(med_tps, 2) if med_tps is not None else None,
                    "samples": max(len(ttfts), len(tpss)),
                })

        for model, st in sorted(cache_stats.items()):
            cr_sum, prompt_sum, cnt, any_field = st
            if cnt < CACHE_DROP_MIN_SAMPLES or prompt_sum <= 0:
                continue
            if not any_field and model not in cached_models:
                continue
            hit_rate = cr_sum / prompt_sum
            if hit_rate < CACHE_DROP_MAX_HIT:
                anomalies.append({
                    "kind": "cache_drop",
                    "source": "usage_jsonl",
                    "model": model,
                    "hit_rate": round(hit_rate, 4),
                    "samples": int(cnt),
                })

    # 3. 账单实结涨价检测（charge_snapshot.json）
    cs_path = Path(charge_snapshot) if charge_snapshot is not None else (root / "charge_snapshot.json")
    if cs_path.is_file():
        try:
            snap = json.loads(cs_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            snap = None
        stations = snap.get("stations") if isinstance(snap, dict) else None
        a6 = stations.get("a6api") if isinstance(stations, dict) else None
        rows = a6.get("rows") if isinstance(a6, dict) else None
        if isinstance(rows, list):
            billed_by_ch: dict[tuple[str, int], list[tuple[float, float]]] = defaultdict(list)
            billed_latest_ts: dict[tuple[str, int], float] = {}
            # [quota_sum, prompt_sum, count, weighted_expected_usd_sum]
            eff_by_model: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])
            cs_frt_by_model: dict[str, list[float]] = defaultdict(list)
            cs_tps_by_model: dict[str, list[float]] = defaultdict(list)
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if row.get("type") not in (2, "2", None):
                    continue
                ts = _num(row.get("created_at"))
                if ts is None:
                    continue
                if ts > 1e12:
                    ts /= 1000.0
                if now - ts > PRICE_SPIKE_WINDOW_S or ts - now > 60:
                    continue
                model = _text(row.get("model_name") or row.get("model"))
                if not model:
                    continue
                other = _other_dict(row)
                cid = _valid_channel_id(
                    row.get("channel") or row.get("channel_id")
                    or other.get("actual_channel_id") or other.get("channel_id")
                )
                billed_inp = _num(other.get("marketplace_price_input_micros"))
                if cid is not None and billed_inp is not None and billed_inp > 0:
                    billed_by_ch[(model, cid)].append((ts, billed_inp))
                    if ts > billed_latest_ts.get((model, cid), 0.0):
                        billed_latest_ts[(model, cid)] = ts
                quota = _num(row.get("quota"))
                ptok = _num(row.get("prompt_tokens"))
                if quota is not None and quota > 0 and ptok is not None and ptok >= 10_000:
                    agg = eff_by_model[model]
                    agg[0] += quota
                    agg[1] += ptok
                    agg[2] += 1.0
                    # 按每条账单时刻的真实峰谷权重计算期望基准，窗口横跨峰谷时不失真。
                    row_anchor = anchor_p25.get(model) or 0.0
                    if cid is not None and (model, cid) in snap_rows:
                        snap_r = snap_rows[(model, cid)]
                        now_mult = peak_pricing.realtime_multiplier(snap_r, at_ts=now)
                        row_mult = peak_pricing.realtime_multiplier(snap_r, at_ts=ts)
                        if now_mult > 0:
                            row_anchor = row_anchor * (row_mult / now_mult)
                    agg[3] += (ptok / 1_000_000.0) * row_anchor
                # 权威上游首字与吞吐（不受 relay SSE 暂存缓冲影响）
                frt_val = _num(other.get("frt")) or _num(other.get("upstream_header_ms"))
                if frt_val is not None and frt_val > 0:
                    cs_frt_by_model[model].append(frt_val)
                comp_tok = _num(row.get("completion_tokens"))
                use_s = _num(row.get("use_time"))
                if comp_tok is not None and comp_tok >= SLOW_MIN_OUT_TOKENS and use_s is not None and use_s > 0:
                    cs_tps_by_model[model].append(comp_tok / use_s)

            for model in sorted(set(cs_frt_by_model) | set(cs_tps_by_model)):
                frts = cs_frt_by_model.get(model) or []
                tpss = cs_tps_by_model.get(model) or []
                med_frt = statistics.median(frts) if len(frts) >= SLOW_CHARGE_MIN_SAMPLES else None
                med_tps = statistics.median(tpss) if len(tpss) >= SLOW_CHARGE_MIN_SAMPLES else None
                if (med_frt is not None and med_frt >= SLOW_TTFT_THRESHOLD_MS) or (
                    med_tps is not None and med_tps < SLOW_TPS_THRESHOLD
                ):
                    anomalies.append({
                        "kind": "slow_speed",
                        "source": "charge_snapshot",
                        "model": model,
                        "median_ttft_ms": round(med_frt, 1) if med_frt is not None else None,
                        "median_tps": round(med_tps, 2) if med_tps is not None else None,
                        "samples": max(len(frts), len(tpss)),
                    })

            for (model, cid), price_rows in sorted(billed_by_ch.items()):
                if len(price_rows) < PRICE_SPIKE_LISTED_MIN_ROWS:
                    continue
                snap_row = snap_rows.get((model, cid))
                if not snap_row:
                    continue
                ratios: list[float] = []
                expected_vals: list[float] = []
                billed_vals: list[float] = []
                for r_ts, billed_inp in price_rows:
                    expected = peak_pricing.realtime_price_micros(snap_row, "input", at_ts=r_ts)
                    if expected is None or expected <= 0:
                        continue
                    ratios.append(billed_inp / expected)
                    expected_vals.append(expected)
                    billed_vals.append(billed_inp)
                if len(ratios) < PRICE_SPIKE_LISTED_MIN_ROWS:
                    continue
                med_ratio = statistics.median(ratios)
                med_billed = statistics.median(billed_vals)
                med_expected = statistics.median(expected_vals)
                if med_ratio >= PRICE_SPIKE_LISTED_RATIO:
                    anomalies.append({
                        "kind": "price_spike",
                        "source": "charge_snapshot_listed",
                        "model": model,
                        "channel_id": cid,
                        "ratio": round(med_ratio, 2),
                        "billed_micros": round(med_billed, 1),
                        "snapshot_micros": round(med_expected, 1),
                        "samples": len(ratios),
                        "latest_ts": round(billed_latest_ts.get((model, cid), 0.0), 3),
                        "blacklist": med_ratio >= PRICE_SPIKE_LISTED_BLACKLIST_RATIO,
                    })

            for model, agg in sorted(eff_by_model.items()):
                q_sum, p_sum, cnt, expected_usd_sum = agg
                if cnt < PRICE_SPIKE_EFFECTIVE_MIN_ROWS or p_sum <= 0:
                    continue
                anchor = (expected_usd_sum / (p_sum / 1_000_000.0)) if expected_usd_sum > 0 else anchor_p25.get(model)
                if not anchor or anchor <= 0:
                    continue
                real_usd_per_mp = (q_sum / QUOTA_PER_USD_CHARGE) / (p_sum / 1_000_000.0)
                ratio = real_usd_per_mp / anchor
                if ratio >= PRICE_SPIKE_EFFECTIVE_RATIO and real_usd_per_mp >= PRICE_SPIKE_EFFECTIVE_FLOOR_USD_MP:
                    anomalies.append({
                        "kind": "price_spike",
                        "source": "charge_snapshot_effective",
                        "model": model,
                        "real_usd_per_mp": round(real_usd_per_mp, 5),
                        "anchor_p25": round(anchor, 5),
                        "ratio": round(ratio, 2),
                        "samples": int(cnt),
                    })

    # 4. billing-guard 新近超收/钓鱼裁决（verdicts.json）
    v_path = Path(verdicts_path) if verdicts_path is not None else (root / "verdicts.json")
    if v_path.is_file():
        try:
            vdoc = json.loads(v_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            vdoc = None
        ch_map = vdoc.get("channels") if isinstance(vdoc, dict) else None
        if isinstance(ch_map, dict):
            for key, entry in ch_map.items():
                if not isinstance(entry, dict):
                    continue
                ts = route_alerts._ts(entry.get("updated_at") or entry.get("ts") or entry.get("first_seen_at"))
                if ts is None or now - ts > PRICE_SPIKE_WINDOW_S or ts - now > 60:
                    continue
                reason_blob = " ".join(
                    str(entry.get(k) or "") for k in ("reason", "verdict", "kind", "status")
                ).lower()
                if not any(tok in reason_blob for tok in ("overcharge", "price_spike", "bait", "price_ratio", "markup")):
                    continue
                model = _text(entry.get("model") or entry.get("model_name"))
                cid = _valid_channel_id(entry.get("channel_id"))
                if not model and isinstance(key, str) and ":" in key:
                    parts = key.split(":")
                    if len(parts) >= 2 and parts[0].lower() == "a6api":
                        model = _text(parts[1])
                if model:
                    anomalies.append({
                        "kind": "price_spike",
                        "source": "billing_verdict",
                        "model": model,
                        "channel_id": cid,
                        "detail": reason_blob[:120],
                    })

    return anomalies
