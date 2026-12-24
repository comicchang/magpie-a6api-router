"""A6API 实时峰谷价单一真源（纯标准库，零网络）。

平台快照原生提供的峰谷字段：
- `peak_follow`: bool | None（仅跟随峰谷调价的渠道为 True；平价渠道为 False/None）
- `peak_active`: bool | None（采集时刻 `observed_at` 是否处于峰时）
- `peak_multiplier_bps`: int | None（如 20000 = 2.0×）
- `peak_effective_{input,output,cache_read,cache_write}_price_micros`: 峰时生效单价
- `peak_next_switch_at`: 下一次峰谷切换 Unix 时间戳

所有选池打分（`channel_ranker`）、池门槛（`a6api_pool_gates`）、涨价检测
（`_route_alert_passive`）、价锚对比（`a6api_spend_watch`）、状态展示（`a6api_status`）
与缓存指纹（`a6api_score_cache`）统一调用本模块计算实时价，杜绝硬编码豁免与双重乘倍。
"""
from __future__ import annotations

import datetime
import math
import time
from typing import Any, Iterable, Mapping

#: DeepSeek 官方峰时（UTC 01:00–04:00, 06:00–10:00；对应 09:00–12:00, 14:00–18:00 CST）。
DEEPSEEK_OFFICIAL_PEAK_HOURS_UTC = frozenset({1, 2, 3, 6, 7, 8, 9})
DEFAULT_PEAK_MULTIPLIER = 2.0

_FIELD_KEYS: dict[str, tuple[str, str]] = {
    "input": ("input_price_micros", "peak_effective_input_price_micros"),
    "output": ("output_price_micros", "peak_effective_output_price_micros"),
    "cache_read": ("cache_read_price_micros", "peak_effective_cache_read_price_micros"),
    "cache_write": ("cache_write_price_micros", "peak_effective_cache_write_price_micros"),
}


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            try:
                value = float(text)
            except ValueError:
                return None
        else:
            return None
    f = float(value)
    return f if math.isfinite(f) else None


def _epoch_s(value: object) -> float | None:
    f = _finite_float(value)
    if f is None or f <= 0:
        return None
    return f / 1000.0 if f > 1e12 else f


def is_deepseek_peak_model(model: str) -> bool:
    """已知存在官方 2× 峰谷定价的 DeepSeek 模型族。"""
    return "deepseek" in (model or "").strip().lower()


def is_deepseek_official_peak_hour(ts: float) -> bool:
    """判断给定 Unix 时间戳是否落在 DeepSeek 官方峰时窗口（UTC）。"""
    hour = datetime.datetime.fromtimestamp(float(ts), tz=datetime.timezone.utc).hour
    return hour in DEEPSEEK_OFFICIAL_PEAK_HOURS_UTC


def peak_multiplier_of(row: Mapping[str, Any]) -> float:
    """读取渠道峰时倍率（`peak_multiplier_bps / 10000`；缺失/非法退回 `2.0`）。"""
    bps = _finite_float(row.get("peak_multiplier_bps"))
    if bps is not None and bps > 10000.0:
        return bps / 10000.0
    return DEFAULT_PEAK_MULTIPLIER


def is_peak_active_at(row: Mapping[str, Any], *, at_ts: float | None = None) -> bool:
    """判断 `peak_follow=True` 的渠道在 `at_ts` 是否处于峰时。

    1. 非 `peak_follow` 渠道（含 `False`/`None`）恒返回 `False`（绝不给平价渠道乘倍）。
    2. `at_ts is None` 且无切换时间戳时，直接采信 `bool(row.get("peak_active"))`。
    3. 当 `observed_at` 与 `peak_next_switch_at` 均存在且 `observed_at <= at_ts < peak_next_switch_at`，
       直接采信快照的 `bool(row.get("peak_active"))`（快照在当前窗口内权威）。
    4. 跨切换窗（或缺少 `observed_at`/`peak_next_switch_at`）时，用
       `is_deepseek_official_peak_hour(at_ts)` 判定。
    """
    if not row.get("peak_follow"):
        return False
    obs_ts = _epoch_s(row.get("observed_at"))
    next_sw = _epoch_s(row.get("peak_next_switch_at"))
    if at_ts is None:
        if next_sw is None:
            return bool(row.get("peak_active"))
        eff_ts = time.time()
    else:
        eff_ts = _epoch_s(at_ts)
        if eff_ts is None:
            return bool(row.get("peak_active"))
    if obs_ts is not None and next_sw is not None and obs_ts <= eff_ts < next_sw:
        return bool(row.get("peak_active"))
    return is_deepseek_official_peak_hour(eff_ts)


def realtime_multiplier(row: Mapping[str, Any], *, at_ts: float | None = None) -> float:
    """渠道在 `at_ts` 相对基础价的实时峰谷倍率（平价渠道恒 1.0）。"""
    if not is_peak_active_at(row, at_ts=at_ts):
        return 1.0
    return peak_multiplier_of(row)


def has_native_peak_metadata(rows: Iterable[Mapping[str, Any]]) -> bool:
    """判断同一批快照行是否携带 A6API 原生峰谷元数据。

    A6API 平台仅在跟随峰谷调价的渠道上输出 `peak_follow: true`，平价渠道会省略全部
    `peak_*` 键（而非输出 `null`）。只要同模型快照中任一行带 `peak_follow`，
    其余缺失该键的行即确定为平价渠道，不得再走旧启发式乘倍。
    """
    return any(isinstance(row, Mapping) and "peak_follow" in row for row in rows)


def realtime_price_micros(
    row: Mapping[str, Any],
    field: str = "input",
    *,
    at_ts: float | None = None,
) -> float | None:
    """计算渠道在 `at_ts` 的实时峰谷价（micros/1M）。

    - `field` 支持 `"input"` / `"output"` / `"cache_read"` / `"cache_write"`；
    - 平价渠道（`peak_follow` 为假/`None`）直接返回基础价 `base_micros`；
    - 谷时直接返回 `base_micros`；
    - 峰时仅当快照本身采于峰时（`peak_active=True`）才直接采信 `peak_effective_{field}_price_micros`；
      若快照采于谷时（`peak_active` 为假/缺失，此时 `peak_effective_*` 存的是谷时生效价），
      跨入峰时必须按 `base_micros * peak_multiplier_of(row)` 换算，绝不把谷时价误当峰时价。
    """
    keys = _FIELD_KEYS.get(field)
    if keys is None:
        raise ValueError(f"unsupported price field: {field!r}")
    base_key, eff_key = keys
    base = _finite_float(row.get(base_key))
    if not row.get("peak_follow"):
        return base
    if not is_peak_active_at(row, at_ts=at_ts):
        return base
    if row.get("peak_active"):
        eff = _finite_float(row.get(eff_key))
        if eff is not None and eff > 0:
            return eff
    if base is None:
        return None
    if base == 0.0:
        return 0.0
    return base * peak_multiplier_of(row)


def realtime_listing_ratio(
    row: Mapping[str, Any],
    *,
    at_ts: float | None = None,
) -> float | None:
    """将快照 `realtime_ratio_usd`/`ratio` 换算到 `at_ts` 的实时倍率（平价渠道恒原值）。"""
    snap_ratio = None
    for key in ("realtime_ratio_usd", "ratio"):
        val = _finite_float(row.get(key))
        if val is not None and val > 0:
            snap_ratio = val
            break
    if snap_ratio is None:
        inp = realtime_price_micros(row, "input", at_ts=at_ts)
        return (inp / 1_000_000.0) if (inp is not None and inp > 0) else None
    if not row.get("peak_follow"):
        return snap_ratio
    mult = peak_multiplier_of(row)
    snap_mult = mult if row.get("peak_active") else 1.0
    now_mult = mult if is_peak_active_at(row, at_ts=at_ts) else 1.0
    if snap_mult <= 0:
        return snap_ratio
    return snap_ratio * (now_mult / snap_mult)


__all__ = [
    "DEEPSEEK_OFFICIAL_PEAK_HOURS_UTC",
    "DEFAULT_PEAK_MULTIPLIER",
    "has_native_peak_metadata",
    "is_deepseek_official_peak_hour",
    "is_deepseek_peak_model",
    "is_peak_active_at",
    "peak_multiplier_of",
    "realtime_listing_ratio",
    "realtime_multiplier",
    "realtime_price_micros",
]
