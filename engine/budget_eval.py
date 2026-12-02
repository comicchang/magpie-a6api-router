#!/usr/bin/env python3
"""budget_eval — 北京日路由预算的纯计算/解码/对账内核（Layer 1，零文件 IO / 零锁）。

从 ``billing_budget.py`` 拆离的纯函数模块，负责：
- 账本 schema 常量、北京日界与 micro-USD 金额/时间戳归一；
- JSONL 行严格解码（``_decode`` / ``_normalize``）；
- 结算更正折叠与同站身份分组（``_fold_settlements`` / ``_settlement_groups``）；
- 站级日视图与请求级准入总额计算（``_state_from_rows`` / ``_admission_from_rows``）；
- 拒绝范围映射与统一视图构造（``request_scope`` / ``_request_view`` / ``_reservation_view`` / ``_reject``）。
"""

from __future__ import annotations

import datetime
import hashlib
import json
import math
import re
from typing import Any
import zoneinfo

SCHEMA_VERSION = 1
KIND_RESERVATION = "route_reservation"
KIND_SETTLEMENT = "route_settlement"
KIND_RESOLUTION = "route_settlement_resolution"  # 只追加的旧结算行身份更正（离线迁移写）
KIND_CANARY = "canary_result"
KIND_REQUEST_RESERVATION = "request_reservation"
KIND_REQUEST_CANCEL = "request_cancel"
KIND_REQUEST_INCIDENT = "request_incident"
KIND_REQUEST_USAGE = "request_usage"
KIND_REQUEST_KINDS = (
    KIND_REQUEST_RESERVATION,
    KIND_REQUEST_CANCEL,
    KIND_REQUEST_INCIDENT,
    KIND_REQUEST_USAGE,
)
KINDS = (KIND_RESERVATION, KIND_SETTLEMENT, KIND_RESOLUTION, KIND_CANARY) + KIND_REQUEST_KINDS

REQUEST_FOOTPRINT_FIELDS = {
    KIND_REQUEST_RESERVATION: "request_uuid",
    KIND_REQUEST_CANCEL: "request_uuid",
    KIND_REQUEST_INCIDENT: "request_uuid",
    KIND_SETTLEMENT: "request_id",
}
ACTION_FOOTPRINT_FIELDS = {KIND_RESERVATION: "action_id"}


def request_footprint_fields() -> dict:
    """请求身份足迹的 kind→字段表（副本；调用方不得改写模块态）。"""
    return dict(REQUEST_FOOTPRINT_FIELDS)


LEDGER_NAME = "route_budget.jsonl"
LOCK_NAME = "route_budget.lock"

DEFAULT_LIMIT_USD = 10.0  # 自动付费路由的北京日硬上限（全站合计）
DEFAULT_WARN_USD = 7.5  # 告警线：达线即停价格寻优，只留故障恢复
DEFAULT_CANARY_COOLDOWN_S = 21600  # 试探失败后的冷却（6h）
DEFAULT_CANARY_MAX_PER_DAY = 1  # 未知目标每个北京日只许一次真实试探

_MICRO = 6  # micro-USD：金额比较/回落口径
_BEIJING = zoneinfo.ZoneInfo("Asia/Shanghai")
_UTC = datetime.timezone.utc


# ---------------------------------------------------------------- 时间与金额


def _as_datetime(now: Any = None) -> datetime.datetime:
    """归一成带时区的 datetime（None=此刻；时间戳按 UTC；naive datetime 按 UTC）。"""
    if now is None:
        return datetime.datetime.now(_UTC)
    if isinstance(now, datetime.datetime):
        return now if now.tzinfo is not None else now.replace(tzinfo=_UTC)
    if isinstance(now, bool) or not isinstance(now, (int, float)):
        raise TypeError(f"now 必须是 None/时间戳/datetime，得到 {type(now).__name__}")
    return datetime.datetime.fromtimestamp(float(now), _UTC)


def beijing_day(now: Any = None) -> str:
    """`now` 所属的北京日（Asia/Shanghai，无夏令时）→ `YYYY-MM-DD`。"""
    return _as_datetime(now).astimezone(_BEIJING).date().isoformat()


def _iso(moment: datetime.datetime) -> str:
    """datetime → UTC ISO8601（秒级；跨时区稳定，可被 `_parse_ts` 反解）。"""
    return moment.astimezone(_UTC).isoformat(timespec="seconds")


def _parse_ts(text: str) -> datetime.datetime:
    """ISO8601 → 带时区 datetime（naive 按 UTC）。非法即 ValueError。"""
    moment = datetime.datetime.fromisoformat(str(text).strip())
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=_UTC)


def _normalize_day(day: Any) -> str:
    """`YYYY-MM-DD` 归一（非法即 ValueError，绝不静默替换成今天）。"""
    try:
        return datetime.date.fromisoformat(str(day).strip()).isoformat()
    except ValueError:
        raise ValueError(f"day 必须是 YYYY-MM-DD：{day!r}") from None


def _text(value: Any) -> str | None:
    """去空白字符串；空串/None → None。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _require_text(value: Any, field: str) -> str:
    text = _text(value)
    if text is None:
        raise ValueError(f"{field} 不能为空")
    return text


def _usd(value: Any, field: str) -> float:
    """USD 金额校验并折到 micro-USD（bool/NaN/inf/负数/非数字一律 ValueError）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} 必须是数字（USD），得到 {type(value).__name__}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{field} 必须是有限数字：{value!r}")
    if number < 0:
        raise ValueError(f"{field} 不能为负：{value!r}")
    return round(number, _MICRO)


def _valid_usd(value: Any) -> float | None:
    """解码期的宽松取数：合法即金额，非法即 None（由调用方记 line_error）。"""
    try:
        return _usd(value, "usd")
    except ValueError:
        return None


def _digest(*parts: Any) -> str:
    """稳定记录 ID（sha1 即可：只求确定性/跨进程一致，不做安全承诺）。"""
    canonical = json.dumps(list(parts), ensure_ascii=False, sort_keys=True)
    return hashlib.sha1(canonical.encode("utf-8")).hexdigest()


def _record_day(record: dict) -> str:
    """记录的归属北京日：显式 `day` 优先（非法则回退），否则由 `ts` 派生。"""
    day = record.get("day")
    if isinstance(day, str):
        try:
            return _normalize_day(day)
        except ValueError:
            pass
    return beijing_day(_parse_ts(record["ts"]))


_ORDINAL_CHARGE_ID = re.compile(r"\A[^:\s]+:charge:\d+\z")


def ordinal_charge_id(value: Any) -> bool:
    """`station:charge:<序号>` = 控制台分页序号派生的账单 id：位置会漂、会撞车。"""
    text = _text(value)
    return text is not None and _ORDINAL_CHARGE_ID.match(text) is not None


def _stable_settlement_identity(record: dict) -> str | None:
    """结算记录的**稳定**身份（优先级：内容身份 > reservation_id > request_id）。"""
    identity = _text(record.get("charge_identity"))
    if identity is not None:
        return identity
    reservation = _text(record.get("reservation_id"))
    if reservation is not None:
        return reservation
    request = _text(record.get("request_id"))
    if request is not None and not ordinal_charge_id(request):
        return request
    return None


# ---------------------------------------------------------------- 行解码


def _normalize(record: dict) -> dict:
    """身份字段去空白、金额折到 micro-USD（同一条目只有一种内部形态）。"""
    for key in (
        "action_id",
        "station_id",
        "provider_id",
        "model",
        "reservation_id",
        "request_id",
        "target_record_id",
        "evidence_ref",
        "charge_identity",
        "request_uuid",
        "route_id",
        "target_reservation_id",
        "charge_ref",
    ):
        if key in record:
            record[key] = _text(record[key])
    for key in (
        "estimated_usd",
        "settled_usd",
        "reserved_usd",
        "released_usd",
        "bound_usd",
        "observed_usd",
    ):
        if key in record:
            record[key] = _valid_usd(record[key])
    return record


def _decode(raw: str) -> tuple[dict | None, str | None]:
    """一行 → (记录, None) 或 (None, 稳定 reason)；坏行由调用方计数外显。"""
    try:
        obj = json.loads(raw)
    except ValueError:
        return None, "invalid_json"
    if not isinstance(obj, dict):
        return None, "non_object_line"
    if obj.get("schema_version") != SCHEMA_VERSION:
        return None, "schema_version"
    kind = obj.get("kind")
    if kind not in KINDS:
        return None, "unknown_kind"
    record_id = obj.get("record_id")
    if not isinstance(record_id, str) or not record_id.strip():
        return None, "missing_record_id"
    ts = obj.get("ts")
    if not isinstance(ts, str) or not ts.strip():
        return None, "missing_ts"
    try:
        _parse_ts(ts)
    except ValueError:
        return None, "invalid_ts"
    if _text(obj.get("station_id")) is None:
        return None, "missing_station_id"
    if kind == KIND_CANARY:
        if _text(obj.get("provider_id")) is None:
            return None, "missing_provider_id"
        if _text(obj.get("model")) is None:
            return None, "missing_model"
        if not isinstance(obj.get("ok"), bool):
            return None, "invalid_ok"
        return _normalize(obj), None
    if kind == KIND_RESERVATION:
        if _text(obj.get("action_id")) is None:
            return None, "missing_action_id"
        if _text(obj.get("provider_id")) is None:
            return None, "missing_provider_id"
        if _text(obj.get("model")) is None:
            return None, "missing_model"
        if _valid_usd(obj.get("estimated_usd")) is None:
            return None, "invalid_estimated_usd"
        return _normalize(obj), None
    if kind == KIND_REQUEST_RESERVATION:
        if _text(obj.get("request_uuid")) is None:
            return None, "missing_request_uuid"
        if _text(obj.get("provider_id")) is None:
            return None, "missing_provider_id"
        if _text(obj.get("model")) is None:
            return None, "missing_model"
        if _valid_usd(obj.get("reserved_usd")) is None:
            return None, "invalid_reserved_usd"
        return _normalize(obj), None
    if kind == KIND_REQUEST_CANCEL:
        if _text(obj.get("target_reservation_id")) is None:
            return None, "missing_target_reservation_id"
        if _text(obj.get("request_uuid")) is None:
            return None, "missing_request_uuid"
        if _valid_usd(obj.get("released_usd")) is None:
            return None, "invalid_released_usd"
        return _normalize(obj), None
    if kind == KIND_REQUEST_INCIDENT:
        if _text(obj.get("route_id")) is None:
            return None, "missing_route_id"
        if _text(obj.get("reservation_id")) is None:
            return None, "missing_reservation_id"
        if _text(obj.get("request_uuid")) is None:
            return None, "missing_request_uuid"
        if _valid_usd(obj.get("bound_usd")) is None:
            return None, "invalid_bound_usd"
        if _valid_usd(obj.get("observed_usd")) is None:
            return None, "invalid_observed_usd"
        return _normalize(obj), None
    if kind == KIND_REQUEST_USAGE:
        if _text(obj.get("reservation_id")) is None:
            return None, "missing_reservation_id"
        if _text(obj.get("request_uuid")) is None:
            return None, "missing_request_uuid"
        if _valid_usd(obj.get("observed_usd")) is None:
            return None, "invalid_observed_usd"
        return _normalize(obj), None
    if kind == KIND_RESOLUTION:
        target = _text(obj.get("target_record_id"))
        if target is None:
            return None, "missing_target_record_id"
        obj["target_record_id"] = target
        if _valid_usd(obj.get("settled_usd")) is None:
            return None, "invalid_settled_usd"
        for key in ("reservation_id", "request_id", "evidence_ref", "reason", "charge_identity"):
            value = obj.get(key)
            if value is not None and not isinstance(value, str):
                return None, f"invalid_{key}"
        if _text(obj.get("evidence_ref")) is None:
            return None, "missing_evidence_ref"
        if _stable_settlement_identity(obj) is None:
            return None, "resolution_without_identity"
        return _normalize(obj), None
    # route_settlement
    if _valid_usd(obj.get("settled_usd")) is None:
        return None, "invalid_settled_usd"
    for key in ("reservation_id", "request_id", "charge_identity"):
        value = obj.get(key)
        if value is not None and not isinstance(value, str):
            return None, f"invalid_{key}"
    return _normalize(obj), None


# ---------------------------------------------------------------- 预算视图


def _fold_settlements(rows: list[dict]) -> dict:
    """结算行的**有效视图**：旧行的身份更正折叠到「末尾胜出」的标记行上。"""
    settlement_ids = {record["record_id"] for record in rows if record["kind"] == KIND_SETTLEMENT}
    resolutions: dict[str, dict] = {}
    for record in rows:
        if record["kind"] == KIND_RESOLUTION:
            resolutions[record["target_record_id"]] = record
    orphan_resolutions = sum(1 for key in resolutions if key not in settlement_ids)
    superseded_usd = 0.0
    effective: list[dict] = []
    for record in rows:
        if record["kind"] != KIND_SETTLEMENT:
            continue
        if record["record_id"] in resolutions:
            continue
        effective.append(record)
    for key, marker in resolutions.items():
        if key not in settlement_ids:
            continue
        superseded_usd += float(marker["settled_usd"])
        effective.append(
            {
                "record_id": marker["record_id"],
                "kind": KIND_SETTLEMENT,
                "station_id": marker["station_id"],
                "settled_usd": marker["settled_usd"],
                "day": marker["day"],
                "ts": marker["ts"],
                "charge_identity": marker.get("charge_identity"),
                "reservation_id": marker.get("reservation_id"),
                "request_id": marker.get("request_id"),
            }
        )
    unsafe_identities = sum(
        1
        for record in effective
        if ordinal_charge_id(record.get("request_id"))
        and _text(record.get("charge_identity")) is None
    )
    return {
        "rows": effective,
        "resolutions": resolutions,
        "orphan": orphan_resolutions,
        "superseded_usd": superseded_usd,
        "unsafe_identities": unsafe_identities,
    }


def _settlement_groups(
    effective: list[dict], target: str
) -> tuple[dict[tuple[str, str, str], float], set[tuple[str, str]], set[tuple[str, str]]]:
    """按「同站同稳定身份」折叠**当日**结算金额（取最大），并返回跨日的已结算身份集合。"""
    group_amount: dict[tuple[str, str, str], float] = {}
    settled_reservation_ids: set[tuple[str, str]] = set()
    settled_request_ids: set[tuple[str, str]] = set()
    for record in effective:
        if record["kind"] != KIND_SETTLEMENT:
            continue
        station = record["station_id"]
        identity = _text(record.get("charge_identity"))
        reservation = _text(record.get("reservation_id"))
        request = _text(record.get("request_id"))
        stable_request = request if not ordinal_charge_id(request) else None
        if reservation is not None:
            settled_reservation_ids.add((station, reservation))
        if stable_request is not None:
            settled_request_ids.add((station, stable_request))
        if _record_day(record) != target:
            continue
        amount = float(record["settled_usd"])
        if identity is not None:
            key = ("charge", station, identity)
        elif reservation is not None:
            key = ("reservation", station, reservation)
        elif stable_request is not None:
            key = ("request", station, stable_request)
        else:
            key = ("record", station, record["record_id"])
        group_amount[key] = max(group_amount.get(key, 0.0), amount)
    return group_amount, settled_reservation_ids, settled_request_ids


def _state_from_rows(
    rows: list[dict],
    errors: list[dict],
    exists: bool,
    *,
    target: str,
    limit_usd: float,
    warn_usd: float,
) -> dict:
    """预算视图的**唯一口径**（`BudgetLedger.state` 与 `reserve_if_affordable` 共用）。"""
    folded = _fold_settlements(rows)
    effective = folded["rows"]
    resolutions = folded["resolutions"]
    orphan_resolutions = folded["orphan"]
    superseded_usd = folded["superseded_usd"]
    unsafe_identities = folded["unsafe_identities"]

    group_amount, settled_reservation_ids, settled_request_ids = _settlement_groups(
        effective, target
    )

    settled_by_station: dict[str, float] = {}
    for key, amount in group_amount.items():
        station = key[1]
        settled_by_station[station] = settled_by_station.get(station, 0.0) + amount

    reserved_total = 0.0
    unbilled_by_station: dict[str, float] = {}
    for record in rows:
        if record["kind"] != KIND_RESERVATION:
            continue
        if _record_day(record) != target:
            continue
        amount = float(record["estimated_usd"])
        reserved_total += amount
        station = record["station_id"]
        if (
            (station, record["record_id"]) in settled_reservation_ids
            or (station, record["action_id"]) in settled_request_ids
        ):
            continue
        unbilled_by_station[station] = unbilled_by_station.get(station, 0.0) + amount

    stations: dict[str, dict] = {}
    for station in sorted(set(settled_by_station) | set(unbilled_by_station)):
        settled = round(settled_by_station.get(station, 0.0), _MICRO)
        unbilled = round(unbilled_by_station.get(station, 0.0), _MICRO)
        stations[station] = {
            "settled_usd": settled,
            "estimated_unbilled_usd": unbilled,
            "total_usd": round(max(settled, unbilled), _MICRO),
        }

    total = round(sum(item["total_usd"] for item in stations.values()), _MICRO)
    return {
        "day": target,
        "source": "ledger" if exists else "missing",
        "total_usd": total,
        "warn": total >= warn_usd,
        "exhausted": total >= limit_usd,
        "reserved_usd": round(reserved_total, _MICRO),
        "settled_usd": round(sum(group_amount.values()), _MICRO),
        "unbilled_usd": round(sum(unbilled_by_station.values()), _MICRO),
        "stations": stations,
        "limit_usd": limit_usd,
        "warn_usd": warn_usd,
        "line_errors": len(errors),
        "line_error_details": errors[:5],
        "reconciliation": {
            "resolutions": len(resolutions),
            "orphan": orphan_resolutions,
            "unsafe_identities": unsafe_identities,
            "superseded_usd": round(superseded_usd, _MICRO),
            "estimated_complete": unsafe_identities == 0,
        },
    }


def _cancel_evidence(rows: list[dict]) -> tuple[set[str], int]:
    """取消记录 → (被**完整身份**证实未派发的预留 id 集, 身份对不上的行数)。"""
    reservations = {
        record["record_id"]: record
        for record in rows
        if record["kind"] == KIND_REQUEST_RESERVATION
    }
    released: set[str] = set()
    invalid = 0
    for record in rows:
        if record["kind"] != KIND_REQUEST_CANCEL:
            continue
        target = _text(record.get("target_reservation_id"))
        reservation = reservations.get(target) if target is not None else None
        if (
            reservation is not None
            and record["station_id"] == reservation["station_id"]
            and _text(record.get("request_uuid")) == _text(reservation.get("request_uuid"))
        ):
            released.add(str(target))
        else:
            invalid += 1
    return released, invalid


def _exposure_released(rows: list[dict], rid: str, station: str, uuid: str) -> bool:
    """该预留的敞口是否已被**同站**结算命中（与 `_admission_from_rows` 同一判据）。"""
    for row in rows:
        if row["kind"] != KIND_SETTLEMENT or row["station_id"] != station:
            continue
        if _text(row.get("reservation_id")) == rid:
            return True
        request = _text(row.get("request_id"))
        if request == uuid and not ordinal_charge_id(request):
            return True
    return False


def _admission_from_rows(
    rows: list[dict],
    errors: list[dict],
    exists: bool,
    *,
    target: str,
    limit_usd: float,
    warn_usd: float,
    station_cap_usd: float | None = None,
) -> dict:
    """**请求级准入总额**的唯一口径（`admission_state` 与既有请求级行的生命周期面共用）。"""
    folded = _fold_settlements(rows)
    group_amount, settled_reservation_ids, settled_request_ids = _settlement_groups(
        folded["rows"], target
    )

    settled_by_station: dict[str, float] = {}
    for key, amount in group_amount.items():
        station = key[1]
        settled_by_station[station] = settled_by_station.get(station, 0.0) + amount

    cancelled, invalid_cancels = _cancel_evidence(rows)
    incidents: list[dict] = []
    unresolved_by_station: dict[str, float] = {}
    pending_by_day: dict[str, int] = {}
    in_flight = 0
    for record in rows:
        kind = record["kind"]
        if kind not in (KIND_REQUEST_RESERVATION, KIND_RESERVATION):
            continue
        station = record["station_id"]
        if kind == KIND_REQUEST_RESERVATION:
            identity = record["record_id"]
            uuid = _text(record.get("request_uuid"))
            if identity in cancelled:
                continue
            if (station, identity) in settled_reservation_ids or (
                uuid is not None and (station, uuid) in settled_request_ids
            ):
                continue
            amount = float(record["reserved_usd"])
            day = _record_day(record)
            pending_by_day[day] = pending_by_day.get(day, 0) + 1
            in_flight += 1
        else:
            if _record_day(record) != target:
                continue
            if (
                (station, record["record_id"]) in settled_reservation_ids
                or (station, record["action_id"]) in settled_request_ids
            ):
                continue
            amount = float(record["estimated_usd"])
        unresolved_by_station[station] = unresolved_by_station.get(station, 0.0) + amount
    for record in rows:
        if record["kind"] == KIND_REQUEST_INCIDENT:
            incidents.append(record)

    stations: dict[str, dict] = {}
    for station in sorted(set(settled_by_station) | set(unresolved_by_station)):
        settled = round(settled_by_station.get(station, 0.0), _MICRO)
        unresolved = round(unresolved_by_station.get(station, 0.0), _MICRO)
        stations[station] = {
            "settled_usd": settled,
            "unresolved_usd": unresolved,
            "total_usd": round(settled + unresolved, _MICRO),
        }
        if station_cap_usd is not None:
            stations[station]["cap_usd"] = station_cap_usd

    settled_total = round(sum(settled_by_station.values()), _MICRO)
    unresolved_total = round(sum(unresolved_by_station.values()), _MICRO)
    total = round(sum(item["total_usd"] for item in stations.values()), _MICRO)
    return {
        "day": target,
        "source": "ledger" if exists else "missing",
        "total_usd": total,
        "settled_usd": settled_total,
        "unresolved_usd": unresolved_total,
        "stations": stations,
        "station_limit_usd": station_cap_usd,
        "limit_usd": limit_usd,
        "warn_usd": warn_usd,
        "warn": total >= warn_usd,
        "exhausted": total >= limit_usd,
        "remaining_usd": round(max(limit_usd - total, 0.0), _MICRO),
        "in_flight": in_flight,
        "pending_by_day": pending_by_day,
        "incidents": incidents,
        "line_errors": len(errors),
        "line_error_details": errors[:5],
        "complete": folded["unsafe_identities"] == 0,
        "invalid_cancels": invalid_cancels,
        "reconciliation": {
            "resolutions": len(folded["resolutions"]),
            "orphan": folded["orphan"],
            "unsafe_identities": folded["unsafe_identities"],
            "superseded_usd": round(folded["superseded_usd"], _MICRO),
        },
    }


_REQUEST_SCOPE = {
    "duplicate": "request",
    "reservation_unknown": "request",
    "route_blocked": "route",
    "budget_exhausted": "global",
    "budget_exceeded": "global",
    "estimate_unknown": "route",
    "estimate_invalid": "route",
    "limit_unknown": "global",
    "limit_invalid": "global",
    "warn_unknown": "global",
    "warn_invalid": "global",
    "ledger_incomplete": "global",
    "ledger_unreadable": "global",
    "settlement_unresolved": "global",
    "config_invalid": "global",
}


def request_scope(reason: Any) -> str | None:
    """拒绝原因 → 范围（`global`/`station`/`route`/`request`）；未知 → None（零猜测）。"""
    return _REQUEST_SCOPE.get(str(reason))


def _request_view(
    ok: bool,
    why: str,
    record: dict | None,
    view: dict | None,
    *,
    duplicate: bool = False,
    detail: str | None = None,
) -> dict:
    """`cancel_request` / `settle_request` 的统一返回（同键集）。"""
    scope = None if ok else _REQUEST_SCOPE.get(why)
    if view is None:
        return {
            "ok": bool(ok),
            "why": why,
            "duplicate": bool(duplicate),
            "scope": scope,
            "record": record,
            "record_id": record["record_id"] if record else None,
            "day": None,
            "total_usd": None,
            "limit_usd": None,
            "warn_usd": None,
            "warn": False,
            "remaining_usd": None,
            "reserved_usd": None,
            "settled_usd": None,
            "unresolved_usd": None,
            "stations": {},
            "line_errors": 0,
            "detail": detail,
        }
    return {
        "ok": bool(ok),
        "why": why,
        "duplicate": bool(duplicate),
        "scope": scope,
        "record": record,
        "record_id": record["record_id"] if record else None,
        "day": view["day"],
        "total_usd": view["total_usd"],
        "limit_usd": float(view["limit_usd"]),
        "warn_usd": float(view["warn_usd"]),
        "warn": bool(view["warn"]),
        "remaining_usd": view["remaining_usd"],
        "reserved_usd": view["reserved_usd"] if "reserved_usd" in view else None,
        "settled_usd": view["settled_usd"],
        "unresolved_usd": view["unresolved_usd"],
        "stations": view["stations"],
        "line_errors": view["line_errors"],
        "detail": detail,
    }


def _reservation_view(
    ok: bool,
    why: str,
    record: dict | None,
    view: dict,
    *,
    duplicate: bool = False,
) -> dict:
    """`reserve_if_affordable` 的统一返回（金额面与 `state()` 同源，不另算一套）。"""
    limit = float(view["limit_usd"])
    total = float(view["total_usd"])
    return {
        "ok": bool(ok),
        "why": why,
        "duplicate": bool(duplicate),
        "record": record,
        "record_id": record["record_id"] if record else None,
        "day": view["day"],
        "total_usd": total,
        "limit_usd": limit,
        "warn_usd": float(view["warn_usd"]),
        "warn": bool(view["warn"]),
        "remaining_usd": round(max(limit - total, 0.0), _MICRO),
        "reserved_usd": view["reserved_usd"],
        "settled_usd": view["settled_usd"],
        "unbilled_usd": view["unbilled_usd"],
        "errors": [],
    }


def _reject(
    why: str,
    detail: str | None = None,
    *,
    day: str | None = None,
    limit_usd: float | None = None,
    warn_usd: float | None = None,
    record: dict | None = None,
    duplicate: bool = False,
) -> dict:
    """结构化**拒绝**放行（与 `_reservation_view` 同键集，金额面一律 None）。"""
    return {
        "ok": False,
        "why": why,
        "duplicate": bool(duplicate),
        "record": record,
        "record_id": record["record_id"] if record else None,
        "day": day,
        "total_usd": None,
        "limit_usd": limit_usd,
        "warn_usd": warn_usd,
        "warn": False,
        "remaining_usd": None,
        "reserved_usd": None,
        "settled_usd": None,
        "unbilled_usd": None,
        "detail": detail,
        "errors": [],
    }
