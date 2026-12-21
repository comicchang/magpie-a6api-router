"""统一被动事件归一化与价格三栏证据引擎。

三个事件族只消费已发生的证据，绝不为检测发探针：
`route_event`（routing 日志）／`charge_event`（站方账单，settled_usd 唯一来源）／
`price_observation`（relay 旁路价格，不增计数）。`price_evidence` 只认分区齐全的可比证据。
"""
from __future__ import annotations

import datetime
import math
import json
import time

from . import cache_hit_rate

QUOTA_PER_USD_CHARGE = 500_000
QUOTA_PER_USD_BALANCE = 500_000
DEBT_MARKER = "欠"
PRICE_GUARD_SIGNATURES = ("固定路线因价格变化而暂停",)

def parse_other(row: dict) -> dict:
    """解析 A6API 账面行 other 字段（dict 或 JSON 字符串）。"""
    other = row.get("other")
    if isinstance(other, dict):
        return other
    if isinstance(other, str) and other.strip():
        try:
            parsed = json.loads(other)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}

def usd_charge(quota: int | float) -> float:
    return (quota or 0) / QUOTA_PER_USD_CHARGE

def usd_balance(quota: int | float) -> float:
    return (quota or 0) / QUOTA_PER_USD_BALANCE

EVENT_SCHEMA_VERSION = 2
EVENT_SOURCES = ("route_event", "charge_event", "price_observation")

PRICE_FIELDS = (
    "input_price_micros",
    "output_price_micros",
    "cache_read_price_micros",
    "cache_write_price_micros",
    "cache_write_1h_price_micros",
)

BILL_PRICE_KEYS = {
    "input_price_micros": "marketplace_price_input_micros",
    "output_price_micros": "marketplace_price_output_micros",
    "cache_read_price_micros": "marketplace_price_cache_read_micros",
    "cache_write_price_micros": "marketplace_price_cache_write_micros",
    "cache_write_1h_price_micros": "marketplace_price_cache_write_1h_micros",
}

PRICE_EVIDENCE_TTL_S = 86400
PRICE_SOURCES = ("request", "response", "bill", "configured")

PROTOCOLS = ("anthropic", "openai", "gemini")
_DEFAULT_PROTOCOL = "openai"

_INVALID = object()
_PARTITION_KEYS = ("prompt", "completion", "cache_read", "cache_write", "cache_write_1h")

class EventInvalid(ValueError):
    """事件非法（缺必需身份/非法数值）。reason 为英文短标识，供 invalid_event finding 记账。"""

    def __init__(self, reason: str, *, field: str | None = None,
                 source_ref: str | None = None) -> None:
        detail = ""
        if field is not None or source_ref is not None:
            parts = []
            if field is not None:
                parts.append(f"field={field}")
            if source_ref is not None:
                parts.append(f"row={source_ref}")
            detail = f"（{' '.join(parts)}）"
        super().__init__(f"{reason}{detail}")
        self.reason = reason
        self.field = field
        self.source_ref = source_ref

def _row_ref(raw: dict) -> str:
    """源行标识（只用于异常消息定位）：账单 row id / routing 原生 id|seq，全缺标 unlabeled。"""
    for key in ("id", "seq"):
        value = raw.get(key)
        if value is not None and str(value).strip():
            return f"{key}={value}"
    return "unlabeled"

CURRENCIES = ("USD",)

def _opt_str(value: object) -> str | None:
    """去空白字符串；空串/None → None（未知不写成 ""）。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None

def _check_currency(raw: dict, other: dict | None = None) -> None:
    """行内声明的币种必须 ∈ CURRENCIES；缺省视为 USD。"""
    for holder in (raw, other):
        if not isinstance(holder, dict) or "currency" not in holder:
            continue
        token = _opt_str(holder.get("currency"))
        if token is None or token.upper() not in CURRENCIES:
            raise EventInvalid("invalid_currency", field="currency", source_ref=_row_ref(raw))

def _opt_int_field(value: object) -> int | None:
    """整数字段（bool 不算数；整值 float/数字字符串接受）。非法 → None。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) and value.is_integer() else None
    if isinstance(value, str):
        text = value.strip()
        if text.lstrip("+-").isdigit():
            return int(text)
    return None

def _token_value(value: object) -> int | None | object:
    """token 计数：非负整数 → int；缺值 → None；负数/小数/非数字 → _INVALID。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return _INVALID
    if isinstance(value, int):
        return value if value >= 0 else _INVALID
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return _INVALID
        return int(value) if value >= 0 else _INVALID
    return _INVALID

def _price_value(value: object) -> float | None | object:
    """单价/金额：非负有限数（int/float 保留原类型）→ 原值；缺值 → None；非法 → _INVALID。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return _INVALID
    if not isinstance(value, (int, float)):
        return _INVALID
    if isinstance(value, float) and not math.isfinite(value):
        return _INVALID
    return value if value >= 0 else _INVALID

def _is_route_line(raw: object) -> bool:
    return isinstance(raw, dict) and ("conv" in raw or "usage" in raw or "tries" in raw)

def _is_charge_line(raw: object) -> bool:
    return (
        isinstance(raw, dict)
        and "created_at" in raw
        and ("type" in raw or "quota" in raw)
    )

def _is_price_line(raw: object) -> bool:
    return isinstance(raw, dict) and isinstance(raw.get("prices"), dict)

def event_source_of(raw: object) -> str | None:
    """判定原始行属于哪个事件族；账本分派用，与三个 normalizer 的判定同源。"""
    if _is_route_line(raw):
        return "route_event"
    if _is_charge_line(raw):
        return "charge_event"
    if _is_price_line(raw):
        return "price_observation"
    return None

def _usage_entry(usage: object, provider: str, model: str) -> dict | None:
    """取与 cache_hit_rate.extract_cache_read 同一选取规则的 usage 条目。"""
    if not isinstance(usage, list):
        return None
    target = cache_hit_rate.normalize_model(model, provider)
    matched: dict | None = None
    for item in usage:
        if not isinstance(item, dict):
            continue
        item_provider = item.get("provider")
        item_model = item.get("model")
        if item_provider and item_provider != provider:
            continue
        if item_model and cache_hit_rate.normalize_model(item_model, provider) != target:
            continue
        matched = item
    if matched is None and len(usage) == 1 and isinstance(usage[0], dict):
        matched = usage[0]
    return matched

MAX_ATTEMPTS = 20
ERROR_TEXT_LIMIT = 120

STREAM_ERROR_MARKERS = (
    "stream error",
    "econnreset",
    "protocol_error",
    "unexpected eof",
    "terminated",
    "http2",
    "connection reset",
    "broken pipe",
)

CANCEL_MARKERS = ("canceled", "cancelled")
CLIENT_ERROR_STATUSES = frozenset({400, 404, 405, 409, 413, 422})

def _mentions(text: str | None, markers: tuple[str, ...]) -> bool:
    if not text:
        return False
    lowered = text.lower()
    return any(marker in lowered for marker in markers)

def _flag(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    return None

def _route_attempt(attempt: object) -> dict | None:
    if not isinstance(attempt, dict):
        return None
    error_text = _opt_str(attempt.get("error"))
    done = attempt.get("done")
    return {
        "status": _opt_int_field(attempt.get("status")),
        "ms": _opt_int_field(attempt.get("ms")),
        "again": _opt_int_field(attempt.get("again")),
        "fail": _opt_str(attempt.get("fail")),
        "error": error_text[:ERROR_TEXT_LIMIT] if error_text is not None else None,
        "served": _opt_str(attempt.get("served")),
        "done": done if isinstance(done, bool) else None,
    }

def _attempt_clean(attempt: dict) -> bool:
    status = attempt["status"]
    return (
        isinstance(status, int)
        and 200 <= status <= 299
        and not attempt["fail"]
        and not attempt["error"]
    )

def _route_availability(tries: object) -> dict:
    if not isinstance(tries, list):
        return {"attempts": None, "availability_attempts": None, "failed_attempts": 0,
                "stream_error": False, "client_cancel": False, "last_status": None}
    attempts: list[dict] = []
    observed = 0
    failed = 0
    stream_error = False
    client_cancel = False
    last_status: int | None = None
    for raw_attempt in tries:
        view = _route_attempt(raw_attempt)
        if view is None:
            continue
        observed += 1
        if view["status"] is not None:
            last_status = view["status"]
        if not _attempt_clean(view):
            failed += 1
        if not stream_error and _mentions(view["error"], STREAM_ERROR_MARKERS):
            stream_error = True
        if not client_cancel and (
            _mentions(view["error"], CANCEL_MARKERS) or _mentions(view["fail"], CANCEL_MARKERS)
        ):
            client_cancel = True
        if len(attempts) < MAX_ATTEMPTS:
            attempts.append(view)
    return {"attempts": attempts, "availability_attempts": observed,
            "failed_attempts": failed, "stream_error": stream_error,
            "client_cancel": client_cancel, "last_status": last_status}

def _outcome_class(
    final_status: int | None, *, partial_failure: bool, final_ok: bool | None,
    client_cancel: bool,
) -> str:
    if final_status == 499 or client_cancel:
        return "client_cancel"
    if partial_failure:
        return "partial_failure"
    if final_ok:
        return "ok"
    if final_status in (401, 403):
        return "auth_error"
    if final_status == 429:
        return "rate_limited"
    if final_status in CLIENT_ERROR_STATUSES:
        return "client_error"
    if final_status is not None:
        return "failed"
    return "unknown"

def normalize_route_event(raw: dict, *, event_id: str) -> dict | None:
    """routing 行 → route_event 包；非 routing 行返回 None。"""
    if not _is_route_line(raw):
        return None
    raw_time = raw.get("time")
    if _opt_str(raw_time) is None:
        raise EventInvalid("missing_time")
    try:
        time_dt = cache_hit_rate.parse_timestamp(raw_time)
    except ValueError as exc:
        raise EventInvalid("invalid_timestamp") from exc

    ev = None
    if _opt_str(raw.get("conv")) is not None:
        try:
            ev = cache_hit_rate.normalize_event(raw)
        except ValueError as exc:
            raise EventInvalid("invalid_timestamp") from exc
    if ev is not None:
        provider, model, conv_hash = ev.provider, ev.model, ev.conv_hash
    else:
        provider = str(raw.get("provider") or "").strip()
        model = cache_hit_rate.normalize_model(_opt_str(raw.get("model")), provider) or ""
        conv_hash = None
    provider_id = _opt_str(provider)
    if provider_id is None:
        raise EventInvalid("missing_provider", field="provider", source_ref=_row_ref(raw))
    model_id = _opt_str(model)
    if model_id is None:
        raise EventInvalid("missing_model", field="model", source_ref=_row_ref(raw))
    _check_currency(raw)

    entry = _usage_entry(raw.get("usage"), provider, model) or {}
    prompt = _token_value(entry.get("in"))
    completion = _token_value(entry.get("out"))
    cache_read = _token_value(entry.get("cache_read"))
    cache_write = _token_value(entry.get("cache_write"))
    cache_write_1h = _token_value(entry.get("cache_write_1h"))
    credits = _price_value(entry.get("credits"))
    for value in (prompt, completion, cache_read, cache_write, cache_write_1h, credits):
        if value is _INVALID:
            raise EventInvalid("invalid_usage", field="usage", source_ref=_row_ref(raw))
    if cache_read is None:
        cache_read = ev.cache_read if ev is not None else cache_hit_rate.extract_cache_read(
            raw.get("usage"), provider, model
        )[0]

    tries = raw.get("tries")
    served = _opt_str(raw.get("served"))
    if served is None and isinstance(tries, list):
        for attempt in reversed(tries):
            if isinstance(attempt, dict) and _opt_str(attempt.get("served")):
                served = _opt_str(attempt.get("served"))
                break

    requested = cache_hit_rate.normalize_model(_opt_str(raw.get("model")), provider) or None
    availability = _route_availability(tries)
    error_text = _opt_str(raw.get("error"))
    status = _opt_int_field(raw.get("status"))
    final_status = status if status is not None else availability["last_status"]
    final_ok = None if final_status is None else 200 <= final_status <= 299
    stream_error = (
        availability["stream_error"]
        or _mentions(error_text, STREAM_ERROR_MARKERS)
        or _flag(raw.get("stream_error")) is True
    )
    client_cancel = (
        status == 499
        or _flag(raw.get("canceled")) is True
        or availability["client_cancel"]
        or _mentions(error_text, CANCEL_MARKERS)
    )
    partial_stream_failure = final_ok is True and (
        availability["failed_attempts"] > 0 or stream_error
    )
    outcome_class = _outcome_class(
        final_status,
        partial_failure=partial_stream_failure,
        final_ok=final_ok,
        client_cancel=client_cancel,
    )
    evidence: dict = {"agent": _opt_str(raw.get("agent")), "usage_protocol": "anthropic"}
    if error_text is not None:
        evidence["error"] = error_text[:ERROR_TEXT_LIMIT]
    return {
        "schema_version": EVENT_SCHEMA_VERSION,
        "source": "route_event",
        "event_id": event_id,
        "occurred_at": time_dt.isoformat(),
        "station_id": None,
        "provider_id": provider_id,
        "model": model_id,
        "channel_id": None,
        "supplier_id": None,
        "usage": {
            "prompt": prompt,
            "completion": completion,
            "cache_read": cache_read,
            "cache_write": cache_write,
            "cache_write_1h": cache_write_1h,
        },
        "reported_prices": None,
        "settled_usd": None,
        "route": {
            "status": status,
            "tries": len(tries) if isinstance(tries, list) else None,
            "requested": requested,
            "served": served,
            "owner_host": _opt_str(raw.get("owner_host")),
            "retried": _opt_int_field(raw.get("retried")),
            "credits": credits,
            "conversation_hash": conv_hash,
            "attempts": availability["attempts"],
            "availability_attempts": availability["availability_attempts"],
            "failed_attempts": availability["failed_attempts"],
            "availability_failed_attempts": availability["failed_attempts"],
            "final_status": final_status,
            "final_ok": final_ok,
            "partial_stream_failure": partial_stream_failure,
            "stream_error": stream_error,
            "canceled": client_cancel,
            "outcome_class": outcome_class,
        },
        "evidence_ref": evidence,
    }

def normalize_charge_event(raw: dict, *, station_id: str, event_id: str) -> dict | None:
    """账单行 → charge_event 包；非账单行返回 None。"""
    if not _is_charge_line(raw):
        return None
    row_ref = _row_ref(raw)
    row_id = raw.get("id")
    if row_id is None or isinstance(row_id, bool) or not str(row_id).strip():
        raise EventInvalid("missing_row_id", field="id")
    row_type = _opt_int_field(raw.get("type"))
    if row_type is None:
        raise EventInvalid("missing_row_type", field="type", source_ref=row_ref)
    if row_type == 1:
        return None
    if row_type not in (2, 5):
        raise EventInvalid("unknown_row_type", field="type", source_ref=row_ref)

    station = _opt_str(station_id)
    if station is None:
        raise EventInvalid("missing_station", field="station_id", source_ref=row_ref)
    model_name = _opt_str(raw.get("model_name"))
    if model_name is None:
        raise EventInvalid("missing_model", field="model_name", source_ref=row_ref)
    provider_raw = raw.get("provider")
    if provider_raw is None:
        provider_raw = raw.get("provider_id")
    provider_id: str | None = None
    if provider_raw is not None:
        provider_id = _opt_str(provider_raw)
        if provider_id is None:
            raise EventInvalid("missing_provider", field="provider", source_ref=row_ref)

    quota = _price_value(raw.get("quota"))
    if quota is _INVALID:
        raise EventInvalid("invalid_quota", field="quota", source_ref=row_ref)
    settled: float | None = None
    if row_type == 2:
        if quota is None:
            raise EventInvalid("invalid_quota", field="quota", source_ref=row_ref)
        settled = usd_charge(quota)

    other = parse_other(raw)
    _check_currency(raw, other)
    reported: dict[str, float | None] = {field: None for field in PRICE_FIELDS}
    for field, bill_key in BILL_PRICE_KEYS.items():
        value = _price_value(other.get(bill_key))
        if value is _INVALID:
            raise EventInvalid("invalid_price", field=bill_key, source_ref=row_ref)
        reported[field] = value
    has_prices = any(value is not None for value in reported.values())

    prompt = _token_value(raw.get("prompt_tokens"))
    completion = _token_value(raw.get("completion_tokens"))
    cache_read = _token_value(other.get("cache_tokens"))
    cache_write = _token_value(other.get("cache_write_tokens"))
    cache_write_1h = _token_value(other.get("cache_write_1h_tokens"))
    for field, value in (("prompt_tokens", prompt), ("completion_tokens", completion),
                         ("cache_tokens", cache_read),
                         ("cache_write_tokens", cache_write),
                         ("cache_write_1h_tokens", cache_write_1h)):
        if value is _INVALID:
            raise EventInvalid("invalid_usage", field=field, source_ref=row_ref)

    created_at = _opt_int_field(raw.get("created_at"))
    occurred_at = (
        datetime.datetime.fromtimestamp(created_at, datetime.timezone.utc).isoformat()
        if created_at is not None
        else None
    )
    attempt_cids: list[int] = []
    raw_attempts = other.get("smart_route_attempts")
    if isinstance(raw_attempts, list):
        for item in raw_attempts:
            if not isinstance(item, dict):
                continue
            acid = _opt_int_field(item.get("channel_id"))
            if acid and acid > 0 and acid not in attempt_cids:
                attempt_cids.append(acid)
    channel_id = _opt_int_field(raw.get("channel"))
    if not channel_id or channel_id <= 0:
        for alt_key in ("actual_channel_id", "channel_id"):
            alt_cid = _opt_int_field(other.get(alt_key))
            if alt_cid and alt_cid > 0:
                channel_id = alt_cid
                break
    if (not channel_id or channel_id <= 0) and len(attempt_cids) == 1:
        channel_id = attempt_cids[0]
    market_supplier = _opt_str(other.get("marketplace_supplier_id"))
    top_supplier = _opt_str(raw.get("supplier_id"))
    supplier = market_supplier or top_supplier
    if market_supplier:
        supplier_source = "other"
    elif top_supplier:
        supplier_source = "top_level"
    else:
        supplier_source = None
    evidence_ref: dict = {"row_type": row_type, "station": station,
                          "usage_protocol": "openai", "supplier_source": supplier_source}
    content = str(raw.get("content") or "")
    if DEBT_MARKER in content:
        evidence_ref["debt"] = True
    if any(sig in content for sig in PRICE_GUARD_SIGNATURES):
        evidence_ref["price_guard"] = True
    if row_type == 5:
        evidence_ref["failure"] = True
    if attempt_cids:
        evidence_ref["attempted_channel_ids"] = attempt_cids
    if market_supplier and top_supplier and market_supplier != top_supplier:
        evidence_ref["supplier_conflict"] = top_supplier
    return {
        "schema_version": EVENT_SCHEMA_VERSION,
        "source": "charge_event",
        "event_id": event_id,
        "occurred_at": occurred_at,
        "station_id": station,
        "provider_id": provider_id,
        "model": model_name,
        "channel_id": channel_id if channel_id else None,
        "supplier_id": supplier,
        "usage": {
            "prompt": prompt,
            "completion": completion,
            "cache_read": cache_read,
            "cache_write": cache_write,
            "cache_write_1h": cache_write_1h,
        },
        "reported_prices": reported if has_prices else None,
        "settled_usd": settled,
        "charge": {"row_id": str(row_id), "quota": quota},
        "evidence_ref": evidence_ref,
    }

def normalize_price_observation(raw: dict, *, event_id: str) -> dict | None:
    """relay 价格旁路行 → price_observation 包；非价格行返回 None。"""
    if not _is_price_line(raw):
        return None
    source = _opt_str(raw.get("source"))
    if source not in PRICE_SOURCES:
        raise EventInvalid("invalid_price_source", field="source")
    _check_currency(raw)
    raw_prices = raw.get("prices") or {}
    reported: dict[str, float | None] = {field: None for field in PRICE_FIELDS}
    for field in PRICE_FIELDS:
        value = _price_value(raw_prices.get(field))
        if value is _INVALID:
            raise EventInvalid("invalid_price", field=field)
        reported[field] = value
    if not any(value is not None for value in reported.values()):
        raise EventInvalid("missing_prices")

    occurred_at = None
    raw_time = raw.get("t")
    if raw_time is not None:
        try:
            occurred_at = cache_hit_rate.parse_timestamp(raw_time).isoformat()
        except ValueError as exc:
            raise EventInvalid("invalid_timestamp") from exc

    provider = _opt_str(raw.get("provider"))
    return {
        "schema_version": EVENT_SCHEMA_VERSION,
        "source": "price_observation",
        "event_id": event_id,
        "occurred_at": occurred_at,
        "station_id": _opt_str(raw.get("station")),
        "provider_id": provider,
        "model": cache_hit_rate.normalize_model(_opt_str(raw.get("model")), provider or "") or None,
        "channel_id": None,
        "supplier_id": None,
        "usage": {key: None for key in _PARTITION_KEYS},
        "reported_prices": reported,
        "settled_usd": None,
        "price_source": source,
        "unit": "USD_per_1M",
        "request_id": _opt_str(raw.get("request_id")),
        "upstream_id": _opt_str(raw.get("upstream_id")),
        "evidence_ref": {"carrier": _opt_str(raw.get("carrier"))},
    }

def _partition_tokens(usage: object, protocol: str) -> tuple[int, int, int, int, int] | None:
    if protocol not in PROTOCOLS:
        raise ValueError(f"未知协议: {protocol!r}（允许 {PROTOCOLS}）")
    if not isinstance(usage, dict):
        return None
    counts: dict[str, int] = {}
    for key in _PARTITION_KEYS:
        value = _token_value(usage.get(key))
        if value is _INVALID:
            return None
        counts[key] = 0 if value is None else value
    if protocol == "anthropic":
        uncached = counts["prompt"]
    else:
        uncached = counts["prompt"] - counts["cache_read"] - counts["cache_write"] - counts["cache_write_1h"]
    if uncached < 0:
        return None
    return (uncached, counts["cache_read"], counts["cache_write"],
            counts["cache_write_1h"], counts["completion"])

def _required_price_missing(parts: tuple[int, int, int, int, int], prices: dict) -> bool:
    uncached, read, write, write_1h, output = parts
    used = (
        (uncached, "input_price_micros"),
        (read, "cache_read_price_micros"),
        (write, "cache_write_price_micros"),
        (write_1h, "cache_write_1h_price_micros"),
        (output, "output_price_micros"),
    )
    return any(prices.get(field) is None for tokens, field in used if tokens)

def partition_cost_usd(usage: dict, prices: dict, *, protocol: str = _DEFAULT_PROTOCOL) -> float | None:
    parts = _partition_tokens(usage, protocol)
    if parts is None:
        return None
    if not isinstance(prices, dict):
        return None
    if _required_price_missing(parts, prices):
        return None
    uncached, read, write, write_1h, output = parts
    total = 0.0
    for tokens, field in (
        (uncached, "input_price_micros"),
        (read, "cache_read_price_micros"),
        (write, "cache_write_price_micros"),
        (write_1h, "cache_write_1h_price_micros"),
        (output, "output_price_micros"),
    ):
        if not tokens:
            continue
        price = _price_value(prices.get(field))
        if price is None or price is _INVALID:
            return None
        total += tokens * float(price)
    return total / 1e12

def comparable_cost(
    usage: dict,
    prices: dict,
    settled_usd: float | None = None,
    *,
    protocol: str = _DEFAULT_PROTOCOL,
) -> dict:
    expected = partition_cost_usd(usage, prices, protocol=protocol)
    reason = None
    parts = _partition_tokens(usage, protocol)
    if parts is None:
        reason = "invalid_value"
    elif not isinstance(prices, dict) or _required_price_missing(parts, prices):
        reason = "missing_expected"
    elif expected is None:
        reason = "missing_expected"
    elif expected <= 0:
        reason = "invalid_value"
    settled_value = None
    if reason is None:
        if settled_usd is None:
            reason = "missing_settled"
        else:
            got = _price_value(settled_usd)
            if got is None or got is _INVALID:
                reason = "invalid_value"
            else:
                settled_value = float(got)
    ratio = None
    if reason is None and expected:
        ratio = settled_value / expected
        if not math.isfinite(ratio):
            reason = "invalid_value"
            ratio = None
    return {
        "expected_usd": expected,
        "settled_usd": settled_value,
        "ratio": ratio,
        "comparable": reason is None,
        "reason": reason,
        "protocol": protocol,
    }

def _protocol_of(event: dict, contract: dict | None) -> str:
    if isinstance(contract, dict):
        protocol = contract.get("protocol")
        if isinstance(protocol, str) and protocol in PROTOCOLS:
            return protocol
    ref = event.get("evidence_ref") if isinstance(event, dict) else None
    if isinstance(ref, dict):
        protocol = ref.get("usage_protocol")
        if isinstance(protocol, str) and protocol in PROTOCOLS:
            return protocol
    return _DEFAULT_PROTOCOL

def _observed_at_dt(value: object) -> datetime.datetime | None:
    if isinstance(value, datetime.datetime):
        try:
            return cache_hit_rate.parse_timestamp(value)
        except ValueError:
            return None
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        if not math.isfinite(float(value)):
            return None
        try:
            return datetime.datetime.fromtimestamp(float(value), datetime.timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        text = value.strip()
        if text.lstrip("+-").isdigit():
            try:
                return datetime.datetime.fromtimestamp(int(text), datetime.timezone.utc)
            except (OverflowError, OSError, ValueError):
                return None
        try:
            return cache_hit_rate.parse_timestamp(text)
        except ValueError:
            return None
    return None

def _contract_age(contract: dict, now_ts: float) -> tuple[float | None, datetime.datetime | None, float]:
    ttl: float = PRICE_EVIDENCE_TTL_S
    ttl_raw = contract.get("price_evidence_ttl_s")
    if isinstance(ttl_raw, (int, float)) and not isinstance(ttl_raw, bool) \
            and math.isfinite(float(ttl_raw)) and ttl_raw > 0:
        ttl = float(ttl_raw)
    observed = _observed_at_dt(contract.get("observed_at"))
    if observed is None:
        return None, None, ttl
    return max(now_ts - observed.timestamp(), 0.0), observed, ttl

def price_evidence(event: dict, contract: dict | None, *, now: float | None = None) -> dict:
    """价格三栏证据（契约 §3）：reported / expected / settled 分栏，绝不合并覆盖。"""
    if not isinstance(event, dict):
        raise TypeError(f"event 必须是 dict，得到 {type(event).__name__}")
    usage = event.get("usage") if isinstance(event.get("usage"), dict) else {}
    protocol = _protocol_of(event, contract)
    ref = event.get("evidence_ref") if isinstance(event.get("evidence_ref"), dict) else {}
    now_ts = time.time() if now is None else float(now)

    reported_values: dict[str, float | None] = {field: None for field in PRICE_FIELDS}
    reported_invalid = False
    raw_reported = event.get("reported_prices")
    if isinstance(raw_reported, dict):
        for field in PRICE_FIELDS:
            value = _price_value(raw_reported.get(field))
            if value is _INVALID:
                reported_invalid = True
                value = None
            reported_values[field] = value
    has_reported = any(value is not None for value in reported_values.values())
    source = _opt_str(event.get("price_source")) or (
        "bill" if event.get("source") == "charge_event" and has_reported else None
    )
    reported = {
        "prices": reported_values,
        "source": source,
        "currency": "USD",
        "unit": "USD_per_1M",
        "tier": _opt_str(ref.get("tier")),
    }

    expected_prices: dict[str, float | None] = {field: None for field in PRICE_FIELDS}
    currency = "USD"
    expected_invalid = False
    tier = None
    multiplier = None
    age_s: float | None = None
    observed_at: datetime.datetime | None = None
    ttl_s: float = PRICE_EVIDENCE_TTL_S
    stale = False
    if isinstance(contract, dict):
        for field in PRICE_FIELDS:
            value = _price_value(contract.get(field))
            if value is _INVALID:
                expected_invalid = True
                value = None
            expected_prices[field] = value
        currency = _opt_str(contract.get("pricing_currency")) or "USD"
        tier = _opt_str(contract.get("tier"))
        mult = _price_value(contract.get("multiplier"))
        if mult is _INVALID:
            expected_invalid = True
        else:
            multiplier = mult
        age_s, observed_at, ttl_s = _contract_age(contract, now_ts)
        stale = age_s is not None and age_s > ttl_s
    effective_prices = expected_prices
    if multiplier is not None and multiplier != 1:
        effective_prices = {
            field: (None if value is None else value * float(multiplier))
            for field, value in expected_prices.items()
        }
    expected = {
        "prices": effective_prices,
        "listed_prices": expected_prices,
        "source": "contract",
        "currency": currency,
        "unit": "USD_per_1M",
        "tier": tier,
        "multiplier": multiplier,
        "observed_at": observed_at.isoformat() if observed_at is not None else None,
        "age_s": age_s,
        "ttl_s": ttl_s,
        "stale": stale,
    }

    settled_value: float | None = None
    settled = None
    settled_invalid = False
    raw_settled = event.get("settled_usd")
    if raw_settled is not None:
        value = _price_value(raw_settled)
        if value is None or value is _INVALID:
            settled_invalid = True
        else:
            settled_value = float(value)
            settled = {
                "settled_usd": settled_value,
                "billed_micros": settled_value * 1e6,
                "currency": "USD",
                "source": "bill",
            }

    reason = None
    if isinstance(contract, dict):
        charge_type = _opt_str(contract.get("charge_type"))
        if charge_type is not None and charge_type != "per_token":
            reason = "non_token_billing"
        if reason is None:
            pricing_unit = _opt_str(contract.get("pricing_unit"))
            if pricing_unit is not None and pricing_unit != "per_1m_tokens":
                reason = "non_token_billing"
        if reason is None and currency.upper() != "USD":
            reason = "unit_unknown"
    if reason is None and tier is not None:
        event_tier = _opt_str(ref.get("tier")) or _opt_str(event.get("tier"))
        if event_tier is None or event_tier != tier:
            reason = "tier_mismatch"
    if reason is None and (expected_invalid or reported_invalid or settled_invalid):
        reason = "invalid_value"
    if reason is None and stale:
        reason = "expected_stale"

    expected_usd = None
    if reason is None:
        parts = _partition_tokens(usage, protocol)
        if parts is None:
            reason = "invalid_value"
        elif not isinstance(contract, dict):
            reason = "missing_expected"
        elif _required_price_missing(parts, effective_prices):
            reason = "missing_expected"
        else:
            expected_usd = partition_cost_usd(usage, effective_prices, protocol=protocol)
            if expected_usd is None:
                reason = "missing_expected"
    if reason is None and raw_settled is None:
        reason = "missing_settled"
    if reason is None and (expected_usd is None or expected_usd <= 0):
        reason = "invalid_value"
    ratio = None
    if reason is None:
        ratio = settled_value / expected_usd
        if not math.isfinite(ratio):
            reason = "invalid_value"
            ratio = None
    if reason == "expected_stale":
        note = "expected_stale"
    elif isinstance(contract, dict) and observed_at is None:
        note = "expected_age_unknown"
    else:
        note = None
    return {
        "reported": reported,
        "expected": expected,
        "settled": settled,
        "currency": "USD",
        "unit": "USD_per_1M",
        "comparable": reason is None,
        "reason": reason,
        "reason_note": note,
        "protocol": protocol,
        "expected_request_usd": expected_usd,
        "settled_request_usd": settled_value,
        "ratio": ratio,
    }

__all__ = [
    "BILL_PRICE_KEYS",
    "CANCEL_MARKERS",
    "CLIENT_ERROR_STATUSES",
    "CURRENCIES",
    "ERROR_TEXT_LIMIT",
    "EVENT_SCHEMA_VERSION",
    "EVENT_SOURCES",
    "EventInvalid",
    "MAX_ATTEMPTS",
    "PRICE_EVIDENCE_TTL_S",
    "PRICE_FIELDS",
    "PRICE_SOURCES",
    "PROTOCOLS",
    "STREAM_ERROR_MARKERS",
    "_DEFAULT_PROTOCOL",
    "_INVALID",
    "_PARTITION_KEYS",
    "_attempt_clean",
    "_check_currency",
    "_contract_age",
    "_flag",
    "_is_charge_line",
    "_is_price_line",
    "_is_route_line",
    "_mentions",
    "_observed_at_dt",
    "_opt_int_field",
    "_opt_str",
    "_outcome_class",
    "_partition_tokens",
    "_price_value",
    "_protocol_of",
    "_required_price_missing",
    "_route_attempt",
    "_route_availability",
    "_row_ref",
    "_token_value",
    "_usage_entry",
    "comparable_cost",
    "event_source_of",
    "normalize_charge_event",
    "normalize_price_observation",
    "normalize_route_event",
    "partition_cost_usd",
    "price_evidence",
]
