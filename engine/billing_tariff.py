#!/usr/bin/env python3
"""确定性报价解析 + 请求费用估算（纯函数：零 IO、零网络、零时钟、零配置读取）。

单位固定 **USD / 1M tokens**，doc 必须显式声明 ``currency="USD"`` 与
``unit="per_1m_tokens"``。与 ``billing_adapter`` 的 micros/1M 口径是 1e6 倍关系
（``micros = usd_per_1m * 1e6``，两边除以 1e12 vs 1e6 得同一个 USD）——跨模块对账
必须用 `to_micros_per_1m` 显式换算，禁止把两套单位的数混进同一个和。

价格基准必须显式声明，缺省不猜：
  ``raw``       站方挂牌分区价 → 允许叠加 doc **显式声明**的时段倍率（weekday + 本地小时窗）；
  ``effective`` 全包实测价（已含时段/折扣）→ 禁止 schedule，倍率恒 1，绝不二次相乘。

时段窗口语义（只来自 doc.schedule，**没有**任何全局 DeepSeek 峰谷常量）：
本地小时半开区间 ``[start_hour, end_hour)``；``start_hour > end_hour`` 表示跨午夜，
其后半天归**声明日起点日**的 weekday 集（周五 22–02 的周六 01 点算周五）；
首个命中的区间胜出，**绝不复合相乘**。

行/模型级峰谷差异只体现为 doc 里的逐分区 multipliers（input/output/cache_* 各一份），
不做「某模型处处更贵」的整体断言。

错误面只有一条：非法输入 → `TariffError(reason)`（稳定英文键，供 ineligible 记账）；
`request_cost` / `switch_scenario` 把 reason 落成 `ineligible`、金额保持 None，**绝不抛**。
"""
from __future__ import annotations

import datetime
import math
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

PARTITIONS = ("input", "output", "cache_read", "cache_write", "cache_write_1h")
CACHE_PARTITIONS = ("cache_read", "cache_write", "cache_write_1h")
BASES = ("raw", "effective")
PROTOCOLS = ("openai", "anthropic", "gemini")
MICROS_PER_USD = 1_000_000
_TOKENS_PER_UNIT = 1_000_000


class TariffError(ValueError):
    """报价/请求非法；`reason` 是稳定分类键（英文短标识），供 ineligible 记账。"""

    def __init__(self, reason: str, *, field: str | None = None) -> None:
        super().__init__(f"{reason}（field={field}）" if field else reason)
        self.reason = reason
        self.field = field


def to_micros_per_1m(usd_per_1m: float | None) -> float | None:
    """USD/1M → micros/1M（×1e6）；None 原样返回。显式换算点，别在别处乘。"""
    return None if usd_per_1m is None else float(usd_per_1m) * MICROS_PER_USD


def to_usd_per_1m(micros_per_1m: float | None) -> float | None:
    """micros/1M → USD/1M（÷1e6）；None 原样返回。"""
    return None if micros_per_1m is None else float(micros_per_1m) / MICROS_PER_USD


def resolve_tariff(doc: dict, *, at=None) -> dict:
    """报价 doc → 归一价目 + 时刻生效倍率。**非法一律抛 TariffError，绝不猜值。**

    doc = {"basis": "raw"|"effective", "currency": "USD", "unit": "per_1m_tokens",
           "observed_at": ISO8601(带偏移)/epoch 秒,
           "prices": {分区: USD/1M | None}（五分区键，cache_* 可按量缺省）,
           "schedule": None | {"timezone": tz, "intervals": [区间, ...]}}
    区间 = {"label": str, "weekdays": [0..6]（0=周一）, "start_hour": 0..23,
            "end_hour": 1..24, "multipliers": {分区: >0 的倍率}}
    """
    if not isinstance(doc, dict):
        raise TariffError("tariff_invalid")
    currency = doc.get("currency")
    if currency is None:
        raise TariffError("currency_missing", field="currency")
    if not isinstance(currency, str) or currency.strip().upper() != "USD":
        raise TariffError("currency_invalid", field="currency")
    unit = doc.get("unit")
    if unit is None:
        raise TariffError("unit_missing", field="unit")
    if not isinstance(unit, str) or unit.strip() != "per_1m_tokens":
        raise TariffError("unit_invalid", field="unit")
    basis = doc.get("basis")
    if basis is None:
        raise TariffError("basis_missing", field="basis")
    if basis not in BASES:
        raise TariffError("basis_invalid", field="basis")
    prices = _prices(doc.get("prices"))
    observed_at = _instant(doc.get("observed_at"), missing="observed_at_missing")
    schedule = _schedule(doc.get("schedule"), basis)
    evaluated_at = _instant(at, missing="evaluation_instant_required") if at is not None else None
    if schedule is not None and evaluated_at is None:
        raise TariffError("evaluation_instant_required", field="at")
    window = _window(schedule, evaluated_at) if schedule is not None else None
    multipliers = {name: (window["multipliers"].get(name, 1.0) if window else 1.0)
                   for name in PARTITIONS}
    rates = {name: (None if prices[name] is None else prices[name] * multipliers[name])
             for name in PARTITIONS}
    return {
        "basis": basis,
        "already_effective": basis == "effective",
        "currency": "USD",
        "unit": "per_1m_tokens",
        "observed_at": observed_at.isoformat(),
        "evaluated_at": None if evaluated_at is None else evaluated_at.isoformat(),
        "prices_usd_per_1m": prices,
        "rates_usd_per_1m": rates,
        "multipliers": multipliers,
        "multipliers_applied": window is not None,
        "schedule": schedule,
        "peak_window": window,
    }


def request_cost(doc: dict, request: dict, *, at=None, protocol: str = "openai") -> dict:
    """一次真实请求的费用（五分区全覆盖）。数据问题 → ineligible 原因，不抛。

    request = {"prompt_tokens": int, "output_tokens": int,
               "cache_read_tokens"/"cache_write_tokens"/"cache_write_1h_tokens": int?}
    openai/gemini 的 prompt 已含 cache 分区 → uncached = prompt − Σcache；
    anthropic 的 prompt 不含 cache → uncached = prompt。计数不守恒 → tokens_not_conserved。

    绝不抛：数据/瞬时问题一律落 `ineligible`——时间戳不可表示 → `timestamp_invalid`；
    token 量级大到浮点装不下（如 10**400）→ `cost_out_of_range`。
    """
    try:
        tariff = resolve_tariff(doc, at=at)
        return _cost(tariff, request, protocol)
    except TariffError as exc:
        return _failure(exc.reason, protocol)
    except OverflowError:
        # token 计数超出 float 表示范围（int*float 溢出）；不是 0 假账，是「不可算」
        return _failure("cost_out_of_range", protocol)


def switch_scenario(doc: dict, *, prompt_tokens, output_tokens, hit_rate, continuations,
                    at=None) -> dict:
    """换路/续写场景：冷启动（命中 0）一次 + 稳态（实测命中 h）N 次，含换路冷罚。

    cold    = 同一 prompt/output 但 cache_read=0（未命中，付全输入价）；
    steady  = cache_read = round(prompt × hit_rate)（显式派生，不隐含未来分布假设）；
    total   = cold + continuations × steady；cold_penalty = cold − steady。
    continuations 必须显式给出（不设默认），未来次数不臆造。
    """
    try:
        tariff = resolve_tariff(doc, at=at)
        prompt = _tokens(prompt_tokens, "prompt_tokens", required=True)
        output = _tokens(output_tokens, "output_tokens", required=True)
        hit = _hit_rate(hit_rate)
        count = _count(continuations)
        cached = int(round(prompt * hit))
        cold = _cost(tariff, {"prompt_tokens": prompt, "output_tokens": output}, "openai")
        steady = _cost(tariff, {"prompt_tokens": prompt, "output_tokens": output,
                                "cache_read_tokens": cached}, "openai")
        cold_usd, steady_usd = cold["total_usd"], steady["total_usd"]
        return {
            "ok": True,
            "ineligible": None,
            "hit_rate": hit,
            "continuations": count,
            "prompt_tokens": prompt,
            "output_tokens": output,
            "cache_read_tokens": cached,
            "cold_usd": cold_usd,
            "steady_usd": steady_usd,
            "cold_penalty_usd": cold_usd - steady_usd,
            "continuation_usd": count * steady_usd,
            "total_usd": cold_usd + count * steady_usd,
            "base_usd": cold["base_usd"] + count * steady["base_usd"],
            "cold": cold,
            "steady": steady,
            "peak_window": tariff["peak_window"],
            "evidence": _evidence(tariff, "openai"),
        }
    except TariffError as exc:
        return _scenario_failure(exc.reason)
    except OverflowError:
        return _scenario_failure("cost_out_of_range")


# ------------------------------------------------------------------ 内部实现

def _prices(raw) -> dict:
    if not isinstance(raw, dict):
        raise TariffError("prices_invalid", field="prices")
    out: dict[str, float | None] = {}
    for name in PARTITIONS:
        value = raw.get(name)
        if value is None:
            out[name] = None
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TariffError(f"price_invalid:{name}", field=name)
        number = float(value)
        if not math.isfinite(number) or number < 0:
            raise TariffError(f"price_invalid:{name}", field=name)
        out[name] = number
    return out


def _schedule(raw, basis: str) -> dict | None:
    if raw is None:
        return None
    if basis == "effective":
        # 全包价再乘时段倍率 = 二次计价（用户裁定禁止）
        raise TariffError("effective_basis_schedule_not_allowed", field="schedule")
    if not isinstance(raw, dict):
        raise TariffError("schedule_invalid", field="schedule")
    zone_name = raw.get("timezone")
    if zone_name is None or (isinstance(zone_name, str) and not zone_name.strip()):
        raise TariffError("schedule_timezone_missing", field="timezone")
    if not isinstance(zone_name, str):
        raise TariffError("schedule_timezone_invalid", field="timezone")
    try:
        ZoneInfo(zone_name.strip())
    except (ZoneInfoNotFoundError, ValueError):
        raise TariffError("schedule_timezone_invalid", field="timezone") from None
    intervals = raw.get("intervals")
    if not isinstance(intervals, list) or not intervals:
        raise TariffError("schedule_intervals_invalid", field="intervals")
    return {"timezone": zone_name.strip(),
            "intervals": [_interval(item) for item in intervals]}


def _interval(item) -> dict:
    if not isinstance(item, dict):
        raise TariffError("interval_invalid", field="intervals")
    label = item.get("label")
    if not isinstance(label, str) or not label.strip():
        raise TariffError("label_invalid", field="label")
    weekdays = item.get("weekdays")
    if (not isinstance(weekdays, (list, tuple)) or not weekdays
            or any(isinstance(day, bool) or not isinstance(day, int) or not 0 <= day <= 6
                   for day in weekdays)):
        raise TariffError("interval_weekdays_invalid", field="weekdays")
    start, end = item.get("start_hour"), item.get("end_hour")
    for hour in (start, end):
        if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 24:
            raise TariffError("interval_hours_invalid", field="hours")
    # 半开区间：start∈[0,23]、end∈[1,24]、非空（start<end 普通 / start>end 跨午夜）
    if start > 23 or end < 1 or start == end:
        raise TariffError("interval_hours_invalid", field="hours")
    raw_mult = item.get("multipliers")
    if not isinstance(raw_mult, dict) or not raw_mult:
        raise TariffError("interval_multipliers_invalid", field="multipliers")
    multipliers: dict[str, float] = {}
    for name, value in raw_mult.items():
        if name not in PARTITIONS or isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TariffError("interval_multiplier_invalid", field=str(name))
        number = float(value)
        if not math.isfinite(number) or number <= 0:
            raise TariffError("interval_multiplier_invalid", field=str(name))
        multipliers[name] = number
    return {"label": label.strip(), "weekdays": tuple(dict.fromkeys(weekdays)),
            "start_hour": start, "end_hour": end, "multipliers": multipliers}


def _window(schedule: dict, moment: datetime.datetime) -> dict | None:
    """首个命中区间（含跨午夜归属声明日起点日）；都没命中 → None。"""
    try:
        local = moment.astimezone(ZoneInfo(schedule["timezone"]))
    except (OverflowError, OSError, ValueError):
        # datetime.min/max 附近再换时区会越界（如 9999-12-31T23:00-14:00 → 北京已跨年）。
        # 这是「该瞬时无法表示」，不是窗口未命中：绝不静默当成窗外。
        raise TariffError("timestamp_invalid") from None
    hour = local.hour
    for index, interval in enumerate(schedule["intervals"]):
        start, end = interval["start_hour"], interval["end_hour"]
        if start < end:
            if not start <= hour < end:
                continue
            day = local.weekday()
        elif hour >= start:
            day = local.weekday()
        elif hour < end:
            day = (local.weekday() - 1) % 7
        else:
            continue
        if day not in interval["weekdays"]:
            continue
        return {"matched": True, "label": interval["label"], "index": index,
                "timezone": schedule["timezone"], "local_time": local.isoformat(),
                "weekday": day, "local_hour": hour,
                "multipliers": dict(interval["multipliers"])}
    return None


def _cost(tariff: dict, request: dict, protocol: str) -> dict:
    parts = _partition_tokens(request, protocol)
    rows: dict[str, dict] = {}
    base_total = total = 0.0
    for name in PARTITIONS:
        tokens = parts[name]
        base_rate = tariff["prices_usd_per_1m"][name]
        if tokens and base_rate is None:
            raise TariffError(f"price_missing:{name}", field=name)
        if tokens:
            rate = tariff["rates_usd_per_1m"][name]
            multiplier = tariff["multipliers"][name]
            base = tokens * base_rate / _TOKENS_PER_UNIT
            usd = tokens * rate / _TOKENS_PER_UNIT
            base_total += base
            total += usd
        else:
            rate, multiplier, base, usd = None, None, 0.0, 0.0
        rows[name] = {"tokens": tokens, "base_rate_usd_per_1m": base_rate,
                      "rate_usd_per_1m": rate, "multiplier": multiplier,
                      "base_usd": base, "usd": usd}
    return {
        "ok": True,
        "ineligible": None,
        "total_usd": total,
        "base_usd": base_total,
        "partitions": rows,
        "base_rates_usd_per_1m": dict(tariff["prices_usd_per_1m"]),
        "timed_rates_usd_per_1m": dict(tariff["rates_usd_per_1m"]),
        "peak_window": tariff["peak_window"],
        "evidence": _evidence(tariff, protocol),
    }


def _partition_tokens(request, protocol: str) -> dict[str, int]:
    if not isinstance(request, dict):
        raise TariffError("request_invalid", field="request")
    if protocol not in PROTOCOLS:
        raise TariffError("request_invalid", field="protocol")
    prompt = _tokens(request.get("prompt_tokens"), "prompt_tokens", required=True)
    output = _tokens(request.get("output_tokens"), "output_tokens", required=True)
    cache = {name: _tokens(request.get(f"{name}_tokens"), f"{name}_tokens", required=False)
             for name in CACHE_PARTITIONS}
    if protocol == "anthropic":
        uncached = prompt  # anthropic 的 input_tokens 不含 cache 分区
    else:
        uncached = prompt - sum(cache.values())
        if uncached < 0:
            raise TariffError("tokens_not_conserved", field="prompt_tokens")
    return {"input": uncached, "output": output, **cache}


def _tokens(value, field: str, *, required: bool) -> int:
    if value is None:
        if required:
            raise TariffError(f"{field}_missing", field=field)
        return 0
    if isinstance(value, bool):
        raise TariffError(f"{field}_invalid", field=field)
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer() and value >= 0:
            return int(value)
        raise TariffError(f"{field}_invalid", field=field)
    if not isinstance(value, int) or value < 0:
        raise TariffError(f"{field}_invalid", field=field)
    return value


def _hit_rate(value) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TariffError("hit_rate_invalid", field="hit_rate")
    number = float(value)
    if not math.isfinite(number) or not 0.0 <= number <= 1.0:
        raise TariffError("hit_rate_invalid", field="hit_rate")
    return number


def _count(value) -> int:
    if value is None:
        raise TariffError("continuations_missing", field="continuations")
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise TariffError("continuations_invalid", field="continuations")
    return value


def _instant(value, *, missing: str) -> datetime.datetime:
    """ISO8601（必须带偏移）/ epoch 秒 / aware datetime → aware datetime。"""
    if value is None:
        raise TariffError(missing)
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
            raise TariffError("timestamp_naive")
        return value
    if isinstance(value, bool):
        raise TariffError("timestamp_invalid")
    if isinstance(value, (int, float)):
        # nan/inf 与超出平台 time_t 的 epoch（1e30 / 6.7e16）都是**非法瞬时**：
        # 内部会抛 ValueError/OverflowError/OSError，统一折成 timestamp_invalid，
        # 绝不让 OverflowError 穿透 request_cost 的「不抛」契约。
        try:
            return datetime.datetime.fromtimestamp(float(value), datetime.timezone.utc)
        except (OverflowError, OSError, ValueError):
            raise TariffError("timestamp_invalid") from None
    if not isinstance(value, str):
        raise TariffError("timestamp_invalid")
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        moment = datetime.datetime.fromisoformat(text)
    except ValueError:
        raise TariffError("timestamp_invalid") from None
    if moment.tzinfo is None or moment.tzinfo.utcoffset(moment) is None:
        raise TariffError("timestamp_naive")
    return moment


def _evidence(tariff: dict, protocol: str) -> dict:
    return {"basis": tariff["basis"],
            "already_effective": tariff["already_effective"],
            "observed_at": tariff["observed_at"],
            "evaluated_at": tariff["evaluated_at"],
            "protocol": protocol,
            "timezone": (tariff["schedule"] or {}).get("timezone"),
            "multipliers_applied": tariff["multipliers_applied"]}


def _failure(reason: str, protocol: str) -> dict:
    """不可算：所有金额为 None，绝不回落到 0 或猜值。"""
    return {"ok": False, "ineligible": reason, "total_usd": None, "base_usd": None,
            "partitions": {}, "base_rates_usd_per_1m": {}, "timed_rates_usd_per_1m": {},
            "peak_window": None, "evidence": _evidence(
                {"basis": None, "already_effective": None, "observed_at": None,
                 "evaluated_at": None, "schedule": None, "multipliers_applied": False},
                protocol)}


def _scenario_failure(reason: str) -> dict:
    """换路场景不可算：金额全 None、子结果全 {}，绝不用 0 顶替。"""
    return {"ok": False, "ineligible": reason, "hit_rate": None, "continuations": None,
            "prompt_tokens": None, "output_tokens": None, "cache_read_tokens": None,
            "cold_usd": None, "steady_usd": None, "cold_penalty_usd": None,
            "continuation_usd": None, "total_usd": None, "base_usd": None,
            "cold": {}, "steady": {}, "peak_window": None,
            "evidence": _evidence(
                {"basis": None, "already_effective": None, "observed_at": None,
                 "evaluated_at": None, "schedule": None, "multipliers_applied": False},
                "openai")}
