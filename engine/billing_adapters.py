"""站适配器：A6API 特有内部逻辑与普通中转站通用逻辑的唯一分叉点。

适配器只回答三个问题，不承载检测或写入：
1. 这个站支持哪些维度（渠道池 / 供货商 / 控制台凭据 / 渠道健康门）；
2. 这条市场快照行是否健康（能否作为 L1 自动 pin 候选）；
3. 站级身份如何归一到 registry uid（A6API 的 channel 属于 a6api 站）。

普通中转站只有 station/provider/model 三级，永远走 L2/L3 换路与 L4 精确电路，不会被
要求提供渠道池或控制台凭据——这是把 A6API 特殊逻辑隔离出去的意义。
"""
from __future__ import annotations

from dataclasses import dataclass
import math

from . import channel_ranker as _cr

A6API_STATION = "a6api"
MARKET_MIN_SUCCESS_RATE = 9000  # 万分比；与 a6api_route_pin.MIN_SUCCESS_RATE 同口径


@dataclass(frozen=True)
class StationCaps:
    """站能力声明（只读；决策层据此选择可用层）。"""

    station_id: str
    channel_pool: bool = False    # 支持渠道级过滤/池重建（A6API 内部渠道）
    supplier_dim: bool = False    # 支持供货商维度（A6API 市场）
    console_control: bool = False  # L1 控制写入需要站方控制台凭据
    channel_health: bool = False  # 市场快照行健康门适用


class StationAdapter:
    """适配器基类：通用中转站行为（无渠道池、无控制台、无供货商维度）。"""

    caps = StationCaps(station_id="generic")

    def __init__(self, station_id: str):
        self.caps = StationCaps(station_id=station_id)

    def market_unhealthy(self, row: dict) -> str | None:
        """市场行健康门：通用站没有渠道健康字段 → 不拦（None=可用）。"""
        return None

    def channel_of(self, entry: dict) -> int | None:
        """条目渠道身份：通用站没有渠道概念。"""
        return None


class A6APIAdapter(StationAdapter):
    """A6API：渠道/供货商/控制台/pin 池都属于站内实现细节，不外泄给通用层。"""

    caps = StationCaps(station_id=A6API_STATION, channel_pool=True, supplier_dim=True,
                       console_control=True, channel_health=True)

    def __init__(self):
        super().__init__(A6API_STATION)
        # 基类 __init__ 会把 caps 覆写成通用能力，这里恢复站级声明（唯一 A6API 真源）。
        self.caps = self.__class__.caps

    def market_unhealthy(self, row: dict) -> str | None:
        avail = row.get("listing_availability")
        if avail is not None and avail not in (1, True):
            return "listing_unavailable"
        if _cr._is_row_cooling(row):
            return "circuit_cooling"
        if _cr.is_tail_outage(row):
            return "tail_outage"
        succ = row.get("recent_success_rate")
        if succ is not None:
            if isinstance(succ, bool):
                return "invalid_success_rate"
            try:
                v = float(succ)
            except (TypeError, ValueError):
                return "invalid_success_rate"
            if not math.isfinite(v) or v < 0.0 or v > 10000.0:
                return "invalid_success_rate"
            bps = (
                int(round(v * 10000.0))
                if (0.0 < v <= 1.0 and (isinstance(succ, float) or (isinstance(succ, str) and "." in succ)))
                else int(round(v))
            )
            if bps < MARKET_MIN_SUCCESS_RATE:
                return "low_success_rate"
        return None

    def channel_of(self, entry: dict) -> int | None:
        raw = entry.get("channel", entry.get("channel_id"))
        if isinstance(raw, bool):
            return None
        if isinstance(raw, int):
            return raw
        try:
            return int(str(raw))
        except (TypeError, ValueError):
            return None


_A6API = A6APIAdapter()
_CACHE: dict[str, StationAdapter] = {A6API_STATION: _A6API}


def adapter_for(station_id: str | None, fallback: dict | None = None) -> StationAdapter:
    """站 id → 适配器（进程内缓存）；fallback 只用于声明未知站的能力。

    未声明的一律按通用中转站处理，绝不把 A6API 的渠道语义套到别人身上。
    """
    sid = str(station_id or "").strip().lower()
    if not sid:
        return StationAdapter("generic")
    hit = _CACHE.get(sid)
    if hit is not None:
        return hit
    decl = {}
    stations = (fallback or {}).get("stations") if isinstance(fallback, dict) else None
    if isinstance(stations, dict) and isinstance(stations.get(sid), dict):
        decl = stations[sid]
    if decl.get("channel_pool") is True:
        adapter = StationAdapter(sid)
        adapter.caps = StationCaps(
            station_id=sid, channel_pool=True,
            supplier_dim=bool(decl.get("supplier_dim")),
            console_control=bool(decl.get("console_control")),
            channel_health=bool(decl.get("channel_health")))
    else:
        adapter = StationAdapter(sid)
    _CACHE[sid] = adapter
    return adapter


def supports_channels(station_id: str | None, fallback: dict | None = None) -> bool:
    return adapter_for(station_id, fallback).caps.channel_pool


def requires_console(station_id: str | None, fallback: dict | None = None) -> bool:
    return adapter_for(station_id, fallback).caps.console_control
