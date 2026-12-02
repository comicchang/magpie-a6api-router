"""relay 派发证据（`route-balancer-decisions.jsonl`）的归一读取。

**为什么需要独立证据面**：宿主 routing 日志（billing_events 的 route_event）没有真实
派发站（`station_id` 恒 None），而 relay 决策行知道实际落到哪个站。质量/债务/恢复观察
若只吃宿主日志，只能得到 carrier 推断（已明确不可采信），于是 (站, 模型) 质量永远
unknown、目标站电路永远拿不到恢复证据。

本模块只做纯读取/归一，不写任何状态；消费方各自决定窗口并显式声明来源：
- `billing_autopilot.target_quality`：质量画像（成功/部分失败/请求数）；
- `a6api_billing_guard.consume_circuit_observations`：F11 恢复结果行。
负载体量/花费不使用决策行（决策行不是 usage 视图），绝不与原 route_event 相加。
"""
from __future__ import annotations

import datetime as _dt
import json
from pathlib import Path
from typing import Any, Iterable, Mapping

DECISIONS_NAME = "route-balancer-decisions.jsonl"
DEFAULT_WINDOW_S = 2 * 3600


def state_dir_of(state_dir: str | Path | None = None) -> Path | None:
    if state_dir is not None:
        return Path(state_dir).expanduser()
    try:
        from scripts.libs import billing_events

        root = billing_events.state_dir()
    except Exception:  # noqa: BLE001 — 状态目录解析失败 = 没有证据（不猜）
        return None
    return Path(root) if root is not None else None


def _ts(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = _dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_dt.timezone.utc)
    return parsed.timestamp()


def _text(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def outcome_of(row: Mapping[str, Any]) -> str:
    """决策行 → 质量口径（ok / partial_failure / client_cancel / failed / unknown）。"""
    status = row.get("status")
    if isinstance(status, bool) or not isinstance(status, (int, float)):
        return "unknown"
    code = int(status)
    if code == 499:
        return "client_cancel"
    if 200 <= code < 300:
        failure = _text(row.get("stream_failure"))
        return "partial_failure" if failure is not None else "ok"
    return "failed"


def load_dispatch_rows(state_dir: str | Path | None = None, *, now: float,
                       window_s: float = DEFAULT_WINDOW_S) -> list[dict]:
    """近 `window_s` 的 `route_decision` 行（真实派发站已知的行），按时间升序。"""
    root = state_dir_of(state_dir)
    if root is None:
        return []
    path = root / DECISIONS_NAME
    try:
        lines: Iterable[str] = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    floor = float(now) - float(window_s)
    out: list[dict] = []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if not isinstance(row, dict) or row.get("kind") != "route_decision":
            continue
        ts = _ts(row.get("ts"))
        station = _text(row.get("station"))
        model = _text(row.get("model"))
        if ts is None or ts < floor or ts > float(now) or station is None or model is None:
            continue
        out.append({
            "ts": ts,
            "occurred_at": _dt.datetime.fromtimestamp(ts, _dt.timezone.utc).isoformat(),
            "station_id": station,
            "provider_id": _text(row.get("carrier")),
            "model": model,
            "wire": _text(row.get("wire")),
            "route_id": _text(row.get("route_id")),
            "status": row.get("status"),
            "stream_failure": _text(row.get("stream_failure")),
            "request_uuid": _text(row.get("request_uuid")),
            "outcome_class": outcome_of(row),
        })
    out.sort(key=lambda item: item["ts"])
    return out


def as_route_events(rows: Iterable[Mapping[str, Any]]) -> list[dict]:
    """决策行 → route_event 形状（恢复观察/债务消费方复用同一判据，绝不另立口径）。"""
    events: list[dict] = []
    for row in rows or []:
        if not isinstance(row, Mapping):
            continue
        outcome = row.get("outcome_class") or outcome_of(row)
        status = row.get("status")
        events.append({
            "source": "route_event",
            "event_id": row.get("request_uuid") or row.get("route_id"),
            "occurred_at": row.get("occurred_at"),
            "station_id": row.get("station_id"),
            "provider_id": row.get("provider_id"),
            "model": row.get("model"),
            "route": {"status": status, "outcome_class": outcome,
                      "stream_failure": row.get("stream_failure")},
        })
    return events


def debt_events(rows: Iterable[Mapping[str, Any]]) -> list[dict]:
    """决策行 → 债务证据事件（只 402/403；显式站，`dispatch_only` 标记不参与负载）。

    L3 站级债务此前只认宿主 routing 行，而那种行在生产里恒无 `station_id`
    （`station_inferred` 被债务闸拒收）⇒ 除 A6API 账单行外没有任何站级债务证据。
    决策行带真实派发站，正好补上这条证据面。
    """
    out: list[dict] = []
    for row in rows or []:
        if not isinstance(row, Mapping):
            continue
        status = row.get("status")
        if isinstance(status, bool) or not isinstance(status, (int, float)):
            continue
        if int(status) not in (402, 403):
            continue
        station = row.get("station_id")
        if not isinstance(station, str) or not station.strip():
            continue
        out.append({
            "schema_version": 2,
            "source": "route_event",
            "event_id": "dispatch:" + str(row.get("request_uuid") or row.get("route_id") or ""),
            "occurred_at": row.get("occurred_at"),
            "station_id": station.strip(),
            "provider_id": row.get("provider_id"),
            "model": row.get("model"),
            "channel_id": None,
            "supplier_id": None,
            "usage": None,
            "reported_prices": None,
            "settled_usd": None,
            "evidence_ref": {"file": DECISIONS_NAME, "kind": "dispatch_debt"},
            "route": {"status": int(status), "requested": row.get("wire"),
                      "served": row.get("wire")},
            "dispatch_only": True,
        })
    return out
