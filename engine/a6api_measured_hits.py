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
# 指数时间衰减半衰期（3 小时）：让近期缓存掉档/恢复迅速主导评分，避免 10 小时前的白天高命中长期掩盖晚间劣化。
MEASURED_HIT_HALF_LIFE_S = 3 * 3600.0


@overload
def _measured_hit(measured, model, cid, claimed: float) -> float: ...


@overload
def _measured_hit(measured, model, cid, claimed: None = None) -> float | None: ...


def _measured_hit(measured, model, cid, claimed: float | None = None,
                  *, fallback_zero: bool = True) -> float | None:
    """实测命中注入：float 全场 / {channel_id: hit} / {model: {channel_id: hit}}。

    渠道缺失/未知的请求按 model 级键 `0` 上账（见 `measured_hit_evidence`）：cid 有
    渠道级读数时用渠道级；否则回退到该模型的 model 级读数；两者都无 → claimed。
    `fallback_zero=False`（成员行评分面）：无渠道组的 0 键读数不是任何成员渠道的
    证据，绝不回退——只让精确 cid 证据覆盖/盖章成员行（Round3 红队 P2）。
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
            if raw is None and fallback_zero:
                raw = scoped.get(0)
            return claimed if raw is None else number(raw, "measured_hit", maximum=1)
        raw = measured.get(cid)
        if raw is None and fallback_zero:
            raw = measured.get(0)
        return claimed if raw is None else number(raw, "measured_hit", maximum=1)
    return number(measured, "measured_hit", maximum=1)

def _stamp_missing_rate(row: dict, model: str, missing_map: Any) -> dict | None:
    """渠道级（精确 cid，绝不回退 model 级键 0）缺失率 → 成员行盖章副本；无证据 → None。"""
    if not isinstance(missing_map, dict):
        return None
    scoped = missing_map.get(model)
    if not isinstance(scoped, dict):
        return None
    cid = row.get("channel_id")
    raw = scoped.get(cid) if isinstance(cid, int) and not isinstance(cid, bool) else None
    if not isinstance(raw, (int, float)) or isinstance(raw, bool):
        return None
    rate = float(raw)
    if not (0.0 < rate <= 1.0):
        return None
    item = dict(row)
    item["measured_cache_missing_rate"] = rate
    return item


def overlay_cache_rates(rows: list[dict[str, Any]], model: str, measured) -> tuple[list[dict[str, Any]], set[int]]:
    """把 0..1 实测命中比例覆盖为统一算法使用的 bps 字段。

    返回 (覆盖后的行, 有实测证据的渠道集合)。没有实测证据的渠道原样保留
    （`None` 是「无证据」，不是「命中 0%」）。

    `measured` 可为 hits dict、{model:{cid:hit}}，也可为 load_measured_hits /
    measured_hit_evidence 的完整报告（自动解包 hits+missing）。完整报告下，
    每行独立按渠道级 `missing[model][cid]` 盖 `measured_cache_missing_rate`
    章——与该行是否已有实测命中覆盖解耦：缺 `cache_read` 字段的事件在
    hit 里按 0 命中上账只是其一，缺字段占比本身是独立证据面（ranker
    有效成本惩罚与 channel_health 坍缩判定各消费一次，见
    `channel_ranker.CACHE_MISSING_RATE_PENALTY` 与 `_is_cache_collapsed`
    的 missing_rate 分支）。此前「有 hit 永不盖章」使同时有命中与高缺失
    的渠道完全逃逸这两道惩罚。model 级键 `0` 的缺失率（平台聚合面，如
    2026-12-15 served=plain 且 channel_id=None 的流量）绝不盖到成员行
    ——那不是任何成员渠道的证据。
    """
    if measured is None:
        return rows, set()
    missing_map: Any = None
    if isinstance(measured, dict) and isinstance(measured.get("hits"), dict) \
            and any(k in measured for k in ("groups", "skipped", "min_events")):
        missing_map = measured.get("missing") if isinstance(measured.get("missing"), dict) else None
        measured = measured["hits"]
    out: list[dict[str, Any]] = []
    measured_cids: set[int] = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("model_name") != model:
            out.append(row)
            continue
        raw = _measured_hit(measured, model, row.get("channel_id"), None, fallback_zero=False)  # type: ignore[arg-type]
        if not isinstance(raw, (int, float)) or isinstance(raw, bool):
            stamped = _stamp_missing_rate(row, model, missing_map)
            out.append(stamped if stamped is not None else row)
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
        stamped_item = _stamp_missing_rate(item, model, missing_map)
        if stamped_item is not None:
            item = stamped_item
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
                          window_s: float = MEASURED_HIT_WINDOW_S,
                          half_life_s: float | None = MEASURED_HIT_HALF_LIFE_S) -> dict:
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
    half_life: float | None = None
    if half_life_s is not None:
        hl = number(half_life_s, "half_life_s")
        if hl > 0:
            half_life = hl
    for packet in events or ():
        if not isinstance(packet, dict):
            skipped["not_event"] += 1
            continue
        when: float | None = None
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
        # cache_read 字段缺失与字段存在但非法必须区分：缺失 = 无缓存证据按 0 命中
        # 上账（事故口径）；存在但非法（负数/布尔/非整数）仍是脏数据整条跳过
        # （Round3 红队 P2：非法值不得伪装成缺字段冲刷成员渠道评分）。
        cache_read_missing = (
            "cache_read" not in usage
            or usage.get("cache_read") is None
        )
        if cache_read_missing:
            cache_read = 0
        else:
            cache_read = _event_tokens(usage.get("cache_read"))
        # 2026-12-15 事故口径：prompt 合法但 cache_read 字段缺失的事件不得整条丢弃。
        # 此前走 invalid_usage 跳过（当日 load_measured_hits skipped.invalid_usage=89），
        # 命中率只对「愿意报 cache_read 字段」的事件子集计算 → 系统性高估；且缺字段
        # 本身无缓存证据，应按 0 命中上账（对应全价 input 计费，与 ranker cost_line
        # 的 miss=全价口径一致）。cache_read>prompt 仍是真脏数据，照旧整条跳过。
        if prompt is None or prompt <= 0 or (not cache_read_missing and (cache_read is None or cache_read > prompt)):
            skipped["invalid_usage"] += 1
            continue
        missing_cache_read = cache_read_missing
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
                                "cache_read_tokens": 0, "missing_cache_read": 0,
                                "_w_prompt": 0.0, "_w_cache_read": 0.0, "_latest_ts": 0.0})
        weight = (
            0.5 ** (max(0.0, now_ts - when) / half_life)
            if (now_ts is not None and when is not None and half_life is not None)
            else 1.0
        )
        group["events"] += 1
        group["prompt_tokens"] += prompt
        group["cache_read_tokens"] += cache_read
        group["_w_prompt"] += prompt * weight
        group["_w_cache_read"] += cache_read * weight
        if when is not None and when > group["_latest_ts"]:
            group["_latest_ts"] = float(when)
        if missing_cache_read:
            group["missing_cache_read"] += 1
    groups: list[dict] = []
    hits: dict[str, dict[int, float]] = {}
    missing: dict[str, dict[int, float]] = {}
    latest_ts: dict[str, float] = {}
    for key in sorted(agg):
        group = agg[key]
        prompt = group["prompt_tokens"]
        w_prompt = group.pop("_w_prompt", 0.0)
        w_cache_read = group.pop("_w_cache_read", 0.0)
        g_latest = group.pop("_latest_ts", 0.0)
        hit: float | None = None
        why: str | None = None
        if group["events"] < min_events:
            why = "below_min_events"
        elif prompt <= 0 or w_prompt <= 0:
            why = "no_prompt_tokens"
        else:
            hit = w_cache_read / w_prompt
        group = {**group, "hit": hit, "why": why,
                 "missing_rate": (group["missing_cache_read"] / group["events"]
                                  if group["events"] else 0.0)}
        groups.append(group)
        if hit is not None:
            hits.setdefault(group["model"], {})[group["channel_id"]] = hit
            if group["channel_id"] > 0 and g_latest > 0 and g_latest > latest_ts.get(group["model"], 0.0):
                latest_ts[group["model"]] = g_latest
        if group["events"] >= min_events:
            missing.setdefault(group["model"], {})[group["channel_id"]] = group["missing_rate"]
    return {"hits": hits, "missing": missing, "latest_ts": latest_ts, "groups": groups, "skipped": skipped,
            "min_events": int(min_events), "protocol": protocol, "station": station,
            "window_s": window, "since_ts": since_ts, "now_ts": now_ts}


def load_measured_hits(models=None, *, state_dir=None, routing_dir=None,
                       now: float | None = None,
                       window_s: float = MEASURED_HIT_WINDOW_S,
                       min_events: int = MEASURED_HIT_MIN_EVENTS) -> dict:
    """本地事件账本 → 实测命中证据（只读：零网络、零写盘、零探针）。"""
    now_ts = time.time() if now is None else float(now)
    since = now_ts - float(window_s)
    report: dict = {"hits": {}, "missing": {}, "groups": [], "skipped": {}, "notes": [],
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
