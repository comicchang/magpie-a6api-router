"""A6API 本地账本实测缓存命中率证据聚合（正交观测层，只读零网络）。

从本地 `billing_events.EventLedger` 的 `charge_event` 聚合 `(model, channel_id)` 实测
缓存命中率，用于覆盖面板声明 `zero/no_data` 的渠道（绝不从 route_event 反推渠道）。
"""
from __future__ import annotations

import time
from typing import Any, overload

from . import cache_hit_rate
from .channel_ranker import number

MEASURED_HIT_STATION = "a6api"
MEASURED_HIT_PROTOCOL = "openai"
MEASURED_HIT_MIN_EVENTS = 20
MEASURED_HIT_WINDOW_S = 86400.0


@overload
def _measured_hit(measured, model, cid, claimed: float) -> float: ...


@overload
def _measured_hit(measured, model, cid, claimed: None = None) -> float | None: ...


def _measured_hit(measured, model, cid, claimed: float | None = None) -> float | None:
    """实测命中注入：float 全场 / {channel_id: hit} / {model: {channel_id: hit}}。

    渠道缺失/未知的请求按 model 级键 `0` 上账（见 `measured_hit_evidence`）：cid 有
    渠道级读数时用渠道级；否则回退到该模型的 model 级读数；两者都无 → claimed。
    """
    if measured is None:
        return claimed
    if isinstance(measured, dict):
        # 防御性解包 load_measured_hits()/measured_hit_evidence() 包装壳，避免调用方漏取 ["hits"] 导致实测命中静默失效。
        if (
            isinstance(measured.get("hits"), dict)
            and any(k in measured for k in ("groups", "skipped", "min_events"))
        ):
            measured = measured["hits"]
        scoped = measured.get(model)
        if isinstance(scoped, dict):
            raw = scoped.get(cid)
            if raw is None:
                raw = scoped.get(0)
            return claimed if raw is None else number(raw, "measured_hit", maximum=1)
        raw = measured.get(cid)
        if raw is None:
            raw = measured.get(0)
        return claimed if raw is None else number(raw, "measured_hit", maximum=1)
    return number(measured, "measured_hit", maximum=1)


def overlay_cache_rates(rows: list[dict[str, Any]], model: str, measured) -> tuple[list[dict[str, Any]], set[int]]:
    """把 0..1 实测命中比例覆盖为统一算法使用的 bps 字段。

    返回 (覆盖后的行, 有实测证据的渠道集合)。没有实测证据的渠道原样保留
    （`None` 是「无证据」，不是「命中 0%」）。
    """
    if measured is None:
        return rows, set()
    out: list[dict[str, Any]] = []
    measured_cids: set[int] = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("model_name") != model:
            out.append(row)
            continue
        raw = _measured_hit(measured, model, row.get("channel_id"), None)  # type: ignore[arg-type]
        if not isinstance(raw, (int, float)) or isinstance(raw, bool):
            out.append(row)
            continue
        hit = float(raw)
        item = dict(row)
        item["cache_hit_state"] = "rate" if hit > 0 else "zero"
        item["cache_hit_rate_24h"] = int(round(hit * 10000))
        count = item.get("sample_count")
        item["sample_count"] = (
            MEASURED_HIT_MIN_EVENTS
            if not isinstance(count, (int, float)) or isinstance(count, bool)
            else max(int(count), MEASURED_HIT_MIN_EVENTS)
        )
        cid = row.get("channel_id")
        if isinstance(cid, int) and not isinstance(cid, bool):
            measured_cids.add(cid)
        out.append(item)
    return out, measured_cids


def _event_text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def _event_tokens(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _event_ts(value: object) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return cache_hit_rate.parse_timestamp(value).timestamp()
    except ValueError:
        return None


def measured_hit_evidence(events, *, models=None, station: str = MEASURED_HIT_STATION,
                          protocol: str = MEASURED_HIT_PROTOCOL,
                          min_events: int = MEASURED_HIT_MIN_EVENTS,
                          now: float | None = None,
                          window_s: float = MEASURED_HIT_WINDOW_S) -> dict:
    """事件包 → 实测命中证据 {model: {channel_id: hit}} + 逐组审计（纯函数，零 IO）。

    渠道缺失/未知（`channel_id` 缺失、非 int、≤0）的请求不再丢弃：按 model 级键 `0`
    入账（`model_scope="no_channel"`），命中/未命中与 token 计数照记，`skipped["no_channel"]`
    仍计数以保留「有多少条走了 model 级」的观测面。渠道级分组语义不变。
    """
    now_ts: float | None = None
    window: float | None = None
    since_ts: float | None = None
    if now is not None:
        now_ts = number(now, "now")
        window = number(window_s, "window_s")
        if window <= 0:
            raise ValueError(f"window_s: must be positive, got {window_s!r}")
        since_ts = now_ts - window
    scope: set[str] | None = None
    if models is not None:
        scope = {cache_hit_rate.normalize_model(str(m), "") for m in models if str(m).strip()}
    station_key = station.strip().lower()
    skipped = {"not_event": 0, "no_timestamp": 0, "future_timestamp": 0,
               "stale_timestamp": 0, "no_station": 0, "station_mismatch": 0,
               "no_channel": 0, "no_model": 0, "protocol_mismatch": 0,
               "invalid_usage": 0, "model_scope": 0, "duplicate": 0}
    agg: dict[tuple[str, int], dict] = {}
    seen_ids: set[str] = set()
    for packet in events or ():
        if not isinstance(packet, dict):
            skipped["not_event"] += 1
            continue
        if now_ts is not None:
            when = _event_ts(packet.get("occurred_at"))
            if when is None:
                skipped["no_timestamp"] += 1
                continue
            if when > now_ts:
                skipped["future_timestamp"] += 1
                continue
            if when < since_ts:
                skipped["stale_timestamp"] += 1
                continue
        raw_station = _event_text(packet.get("station_id"))
        if raw_station is None:
            skipped["no_station"] += 1
            continue
        if raw_station.lower() != station_key:
            skipped["station_mismatch"] += 1
            continue
        raw_cid = packet.get("channel_id")
        # 渠道缺失/未知（route_event 形态、显式 0、非 int）不再丢弃：转 model 级记账，
        # 分组键 (model, 0)，命中/未命中与 token 计数照记——低命中画面的统计盲区由此
        # 可见。渠道级的排序/准入口径不变（模型级读数只作 0 键证据外显与回退）。
        cid = 0
        channel_known = False
        if isinstance(raw_cid, int) and not isinstance(raw_cid, bool) and raw_cid > 0:
            cid = raw_cid
            channel_known = True
        raw_model = _event_text(packet.get("model"))
        if raw_model is None:
            skipped["no_model"] += 1
            continue
        model = cache_hit_rate.normalize_model(raw_model, "")
        if scope is not None and model not in scope:
            skipped["model_scope"] += 1
            continue
        ref = packet.get("evidence_ref")
        proto = _event_text(ref.get("usage_protocol")) if isinstance(ref, dict) else None
        if proto != protocol:
            skipped["protocol_mismatch"] += 1
            continue
        usage = packet.get("usage")
        if not isinstance(usage, dict):
            skipped["invalid_usage"] += 1
            continue
        prompt = _event_tokens(usage.get("prompt"))
        cache_read = _event_tokens(usage.get("cache_read"))
        if prompt is None or prompt <= 0 or cache_read is None or cache_read > prompt:
            skipped["invalid_usage"] += 1
            continue
        charge = packet.get("charge")
        identity = (_event_text(charge.get("identity")) if isinstance(charge, dict)
                    else None) or _event_text(packet.get("event_id"))
        if identity is not None:
            if identity in seen_ids:
                skipped["duplicate"] += 1
                continue
            seen_ids.add(identity)
        if not channel_known:
            skipped["no_channel"] += 1  # 已转 model 级记账，不再丢弃
        group = agg.setdefault((model, cid),
                               {"model": model, "channel_id": cid,
                                "model_scope": "channel" if cid else "no_channel",
                                "events": 0, "prompt_tokens": 0,
                                "cache_read_tokens": 0})
        group["events"] += 1
        group["prompt_tokens"] += prompt
        group["cache_read_tokens"] += cache_read
    groups: list[dict] = []
    hits: dict[str, dict[int, float]] = {}
    for key in sorted(agg):
        group = agg[key]
        prompt = group["prompt_tokens"]
        hit: float | None = None
        why: str | None = None
        if group["events"] < min_events:
            why = "below_min_events"
        elif prompt <= 0:
            why = "no_prompt_tokens"
        else:
            hit = group["cache_read_tokens"] / prompt
        groups.append({**group, "hit": hit, "why": why})
        if hit is not None:
            hits.setdefault(group["model"], {})[group["channel_id"]] = hit
    return {"hits": hits, "groups": groups, "skipped": skipped,
            "min_events": int(min_events), "protocol": protocol, "station": station,
            "window_s": window, "since_ts": since_ts, "now_ts": now_ts}


def load_measured_hits(models=None, *, state_dir=None, routing_dir=None,
                       now: float | None = None,
                       window_s: float = MEASURED_HIT_WINDOW_S,
                       min_events: int = MEASURED_HIT_MIN_EVENTS) -> dict:
    """本地事件账本 → 实测命中证据（只读：零网络、零写盘、零探针）。"""
    now_ts = time.time() if now is None else float(now)
    since = now_ts - float(window_s)
    report: dict = {"hits": {}, "groups": [], "skipped": {}, "notes": [],
                    "window_s": float(window_s), "since_ts": since,
                    "min_events": int(min_events),
                    "protocol": MEASURED_HIT_PROTOCOL,
                    "station": MEASURED_HIT_STATION, "events": 0}
    try:
        from .billing_events import EventLedger  # 惰性
    except (ImportError, ValueError) as exc:
        report["notes"].append(f"事件账本不可用（{type(exc).__name__}: {exc}）；"
                               "实测命中回填跳过")
        return report
    try:
        ledger = EventLedger(root=state_dir, routing_dir=routing_dir, lock=False)
        events = ledger.recent(since)
    except (OSError, ValueError, RuntimeError) as exc:
        report["notes"].append(f"事件账本不可读（{type(exc).__name__}: {exc}）；"
                               "实测命中回填跳过")
        return report
    report["events"] = len(events)
    evidence = measured_hit_evidence(events, models=models, min_events=min_events,
                                     now=now_ts, window_s=window_s)
    report.update(evidence)
    return report


__all__ = [
    "MEASURED_HIT_MIN_EVENTS",
    "MEASURED_HIT_PROTOCOL",
    "MEASURED_HIT_STATION",
    "MEASURED_HIT_WINDOW_S",
    "_event_text",
    "_event_tokens",
    "_event_ts",
    "_measured_hit",
    "load_measured_hits",
    "measured_hit_evidence",
    "overlay_cache_rates",
]
