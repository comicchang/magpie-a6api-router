#!/usr/bin/env python3
"""billing_budget — 自动换路的北京日预算账本（契约 §1.4），只追加、永不改写。

状态目录解析与 `billing_events.state_dir` 同源（显式 override > `MAGPIE_BILLING_STATE_DIR`
> `BILLING_GUARD_STATE_DIR` > `~/.local/share/dotai/billing-guard`）。

- 追加写持 `<state_dir>/route_budget.lock` 排他 flock（`cache_hit_rate.file_lock`）；flock 不可嵌套。
- 站级口径 `max(settled_usd, estimated_unbilled_usd)`，绝不与预留相加。
- 归日按事件 `occurred_at` 的北京日，不看写入时刻；重放/更正沿用首次落账的日。
- 去重身份不含金额标签与控制台序号；序号账单无内容身份 → reconciliation 不完整、拒绝付费。
- 未知 `estimated_usd`/`limit_usd` → 拒绝（绝不当 0 或无限额）；坏行计入 `line_errors`，不炸调用方。
- `reserve_if_affordable` 是执行层唯一放行入口（同一 flock 内读+判+写）。
"""

from __future__ import annotations

import datetime
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import re
import time
from typing import Any
import zoneinfo

from .billing_events import state_dir as _resolve_state_dir
from .cache_hit_rate import file_lock

# 纯解码/对账/视图计算内核已抽离至 Layer 1 模块 budget_eval.py，本模块保留完整 re-export。
from .budget_eval import (
    ACTION_FOOTPRINT_FIELDS,
    DEFAULT_CANARY_COOLDOWN_S,
    DEFAULT_CANARY_MAX_PER_DAY,
    DEFAULT_LIMIT_USD,
    DEFAULT_WARN_USD,
    KIND_CANARY,
    KIND_REQUEST_CANCEL,
    KIND_REQUEST_INCIDENT,
    KIND_REQUEST_KINDS,
    KIND_REQUEST_RESERVATION,
    KIND_REQUEST_USAGE,
    KIND_RESERVATION,
    KIND_RESOLUTION,
    KIND_SETTLEMENT,
    KINDS,
    LEDGER_NAME,
    LOCK_NAME,
    REQUEST_FOOTPRINT_FIELDS,
    SCHEMA_VERSION,
    _BEIJING,
    _MICRO,
    _ORDINAL_CHARGE_ID,
    _REQUEST_SCOPE,
    _UTC,
    _admission_from_rows,
    _as_datetime,
    _cancel_evidence,
    _decode,
    _digest,
    _exposure_released,
    _fold_settlements,
    _iso,
    _normalize,
    _normalize_day,
    _parse_ts,
    _record_day,
    _reject,
    _request_view,
    _require_text,
    _reservation_view,
    _settlement_groups,
    _stable_settlement_identity,
    _state_from_rows,
    _text,
    _usd,
    _valid_usd,
    beijing_day,
    ordinal_charge_id,
    request_footprint_fields,
    request_scope,
)

from .sqlite_ledger import BudgetSqliteIndex

def _write_all(fd: int, data: bytes) -> None:
    """os.write 不保证一次写完：循环到全部落盘，短写视作失败（禁静默丢记录）。"""
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(f"预算账本写入未推进（已写 {len(data) - len(view)}/{len(data)} 字节）")
        view = view[written:]

class BudgetLedger:
    """北京日路由预算账本（append-only JSONL；口径见模块 docstring）。"""

    def __init__(self, state_dir: str | Path | None = None, now: Any = None) -> None:
        self.root = _resolve_state_dir(state_dir)
        self.path = self.root / LEDGER_NAME
        self._lock_path = self.root / LOCK_NAME
        self._index = BudgetSqliteIndex(self.root / "route_budget.sqlite3", self.path, _decode)
        self._now = now
        self._seq = itertools.count(1)
        self.tail_repairs = 0  # 累计裁掉的半行尾数（短写自愈，供运维外显）

    def _dt(self, now: Any = None) -> datetime.datetime:
        return _as_datetime(self._now if now is None else now)

    def _day(self, now: Any = None) -> str:
        return beijing_day(self._dt(now))

    def _ts(self, now: Any = None) -> str:
        return _iso(self._dt(now))

    def records(self) -> list[dict]:
        """账本全部合法记录（文件顺序）；坏行跳过，计数见 `state()["line_errors"]`。"""
        rows, _errors, _exists = self._load()
        return rows

    def _load(self) -> tuple[list[dict], list[dict], bool]:
        """经 SQLite WAL 增量索引读账本 → (记录, 坏行明细, 文件是否存在)。"""
        return self._index.load_all()

    def _append(self, record: dict) -> dict:
        """无条件追加一条（锁内自愈半行尾 + 0600 追加写）。"""
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            self._append_locked(record)
        return record

    def _append_unique(self, record: dict) -> dict:
        """同 kind+record_id 已存在 → O(log N) 索引命中并返回既有记录（零追加）；否则追加。"""
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            existing = self._index.find_unique(str(record["kind"]), str(record["record_id"]))
            if existing is not None:
                return existing
            self._append_locked(record)
        return record

    def _append_locked(self, record: dict) -> None:
        """调用方必须已持 `<state_dir>/route_budget.lock`（flock 不可嵌套：会自锁）。"""
        if self._repair_tail():
            self.tail_repairs += 1
        payload = (json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.fchmod(fd, 0o600)  # umask 可能放宽，显式收紧到 0600
            _write_all(fd, payload)
        finally:
            os.close(fd)

    def _append_many_locked(self, records: list[dict]) -> None:
        """一次 flock 内追加多条（尾部自愈一次、只 open/close 一次）。"""
        if not records:
            return
        if self._repair_tail():
            self.tail_repairs += 1
        payload = b"".join(
            (json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
            for record in records)
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.fchmod(fd, 0o600)
            _write_all(fd, payload)
        finally:
            os.close(fd)

    def _repair_tail(self) -> bool:
        """裁掉上一轮短写留下的半行（无换行结尾）。返回是否修复。"""
        try:
            size = self.path.stat().st_size
        except OSError:
            return False
        if size <= 0:
            return False
        with open(self.path, "rb+") as handle:
            handle.seek(-1, os.SEEK_END)
            if handle.read(1) == b"\n":
                return False
            chunk = 65536
            pos = size
            cut = 0  # 整档无换行 → 全裁（文件里只有半行）
            while pos > 0:
                start = max(0, pos - chunk)
                handle.seek(start)
                data = handle.read(pos - start)
                index = data.rfind(b"\n")
                if index >= 0:
                    cut = start + index + 1
                    break
                pos = start
            handle.truncate(cut)
        return True

    def reserve(
        self,
        action_id: Any,
        station_id: Any,
        provider_id: Any,
        model: Any,
        estimated_usd: Any,
        *,
        canary: bool = False,
    ) -> dict:
        """登记一笔计划花费；返回写入（或已存在）的记录本身。"""
        return self._append_unique(self._reservation_record(
            action_id, station_id, provider_id, model, estimated_usd, canary=canary))

    def _reservation_record(self, action_id, station_id, provider_id, model,
                            estimated_usd, *, canary=False, ts=None, day=None) -> dict:
        """预留记录的**唯一**构造面（`reserve` 与 `reserve_if_affordable` 同口径）。"""
        action = _require_text(action_id, "action_id")
        station = _require_text(station_id, "station_id")
        provider = _require_text(provider_id, "provider_id")
        model_text = _require_text(model, "model")
        amount = _usd(estimated_usd, "estimated_usd")
        # 归日真源：显式 day > 显式 ts 的北京日 > 注入时钟（批处理按每条事件自己的时刻）
        day = (_normalize_day(day) if day is not None
               else beijing_day(ts) if ts is not None else self._day())
        return {
            "schema_version": SCHEMA_VERSION,
            "kind": KIND_RESERVATION,
            "record_id": _digest(KIND_RESERVATION, action, station, model_text, day),
            "action_id": action,
            "station_id": station,
            "provider_id": provider,
            "model": model_text,
            "estimated_usd": amount,
            "day": day,
            "ts": _iso(_as_datetime(ts)) if ts is not None else self._ts(),
            "canary": bool(canary),
        }

    def reserve_if_affordable(
        self,
        action_id: Any,
        station_id: Any,
        provider_id: Any,
        model: Any,
        estimated_usd: Any,
        *,
        limit_usd: Any = DEFAULT_LIMIT_USD,
        warn_usd: Any = DEFAULT_WARN_USD,
        canary: bool = False,
    ) -> dict:
        """原子「读预算 → 判定 → 追加预留」（同一个 flock 临界区内完成）。"""
        try:
            amount = _usd(estimated_usd, "estimated_usd")
        except ValueError as exc:
            reason = "estimate_unknown" if estimated_usd is None else "estimate_invalid"
            return _reject(reason, str(exc))
        if limit_usd is None:
            return _reject("limit_unknown", "limit_usd 未知（不把未知上限当无限额）")
        try:
            limit = _usd(limit_usd, "limit_usd")
        except ValueError as exc:
            return _reject("limit_invalid", str(exc))
        if warn_usd is None:
            return _reject("warn_unknown", "warn_usd 未知（告警线坏了就没有可信的闸）",
                           limit_usd=limit)
        try:
            warn_at = _usd(warn_usd, "warn_usd")
        except ValueError as exc:
            return _reject("warn_invalid", str(exc), limit_usd=limit)
        record = self._reservation_record(action_id, station_id, provider_id, model,
                                          amount, canary=canary)
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            with file_lock(self._lock_path):
                return self._reserve_locked(record, limit, warn_at)
        except OSError as exc:
            # 读不到/写不进账本 = 预算未知：拒绝付费（绝不当 0 放行），把原因外显给调用方。
            return _reject("ledger_unreadable",
                           "{0}: {1}".format(type(exc).__name__, exc),
                           day=record["day"], limit_usd=limit, warn_usd=warn_at)

    def _reserve_locked(self, record: dict, limit: float, warn_at: float) -> dict:
        """持锁后的读+判+写（flock 不可嵌套，故与 `reserve_if_affordable` 分开）。"""
        rows, errors, exists = self._load()
        view = _state_from_rows(rows, errors, exists, target=record["day"],
                                limit_usd=limit, warn_usd=warn_at)
        existing = next((row for row in rows
                         if row["kind"] == KIND_RESERVATION
                         and row["record_id"] == record["record_id"]), None)
        if errors:
            # 坏行 = 有花费读不出来：总额只是下界，不能据此放行付费（也不改写坏行）。
            # 重放同样拒绝：已存在的预留不能当作「闸门关掉之后仍然有效」的通行证。
            out = _reservation_view(False, "ledger_incomplete", existing, view,
                                    duplicate=existing is not None)
            out["line_errors"] = len(errors)
            out["line_error_details"] = errors[:5]
            return out
        total = float(view["total_usd"])
        if total >= limit:
            return _reservation_view(False, "budget_exhausted", existing, view,
                                     duplicate=existing is not None)
        if not view["reconciliation"]["estimated_complete"]:
            # 旧账里还有无法证明日期/身份的行：总额可能是错的（漏记/错日），
            # 先把付费自动路由停掉，等离线更正标记落地。免费/订阅目标不经过这里。
            return _reservation_view(False, "settlement_unresolved", existing, view,
                                     duplicate=existing is not None)
        if existing is not None:
            # 同 action_id 重放：零追加、返回既有记录（金额不被新估算覆盖）。
            return _reservation_view(True, "duplicate", existing, view, duplicate=True)
        if round(total + float(record["estimated_usd"]), _MICRO) > limit:
            return _reservation_view(False, "budget_exceeded", None, view)
        self._append_locked(record)
        # 返回**追加后**的预算视图：调用方拿它做后续决策（remaining_usd 必须已经扣掉这笔），
        # 用追加前的视图会高估剩余额度。
        after = _state_from_rows(rows + [record], errors, exists,
                                 target=record["day"], limit_usd=limit,
                                 warn_usd=warn_at)
        return _reservation_view(True, "ok", record, after)

    def reserve_many(self, items, *, limit_usd: Any = DEFAULT_LIMIT_USD,
                     warn_usd: Any = DEFAULT_WARN_USD) -> dict:
        """**批量**登记计划花费：一次 flock + 一次 `_load` + 一次写（ingest 专用）。"""
        limit = _usd(limit_usd, "limit_usd")
        warn_at = _usd(warn_usd, "warn_usd")
        out = {"appended": 0, "duplicate": 0, "invalid": 0, "invalid_items": [],
               "records": 0, "state": None, "written": False}
        prepared: list[dict] = []
        for index, item in enumerate(items or []):
            if not isinstance(item, dict):
                out["invalid"] += 1
                out["invalid_items"].append({"index": index, "reason": "non_object_item"})
                continue
            try:
                prepared.append(self._reservation_record(
                    item.get("action_id"), item.get("station_id"),
                    item.get("provider_id"), item.get("model"),
                    item.get("estimated_usd"), canary=bool(item.get("canary")),
                    ts=item.get("ts"), day=item.get("day")))
            except ValueError as exc:
                out["invalid"] += 1
                if len(out["invalid_items"]) < 20:
                    out["invalid_items"].append({"index": index, "reason": str(exc)})
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            with file_lock(self._lock_path):
                rows, errors, exists = self._load()
                known = {(row["kind"], row["record_id"]) for row in rows
                         if row["kind"] == KIND_RESERVATION}
                fresh: list[dict] = []
                for record in prepared:
                    key = (record["kind"], record["record_id"])
                    if key in known:
                        out["duplicate"] += 1
                        continue
                    known.add(key)
                    fresh.append(record)
                if fresh:
                    self._append_many_locked(fresh)
                    out["written"] = True
                out["appended"] = len(fresh)
                out["records"] = len(fresh) + out["duplicate"]
                out["state"] = _state_from_rows(
                    rows + fresh, errors, exists or bool(fresh),
                    target=self._day(), limit_usd=limit, warn_usd=warn_at)
        except OSError as exc:
            out["state"] = {"source": "error", "error": "{0}: {1}".format(
                type(exc).__name__, exc)}
            raise
        return out

    def _moment(self, value: Any) -> datetime.datetime:
        """事件时刻归一：datetime/时间戳/ISO8601 → 带时区 datetime（非法即 ValueError）。"""
        if isinstance(value, str):
            return _parse_ts(value)
        try:
            return _as_datetime(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"occurred_at 无法解析：{value!r}") from exc

    def settle(
        self,
        *,
        station_id: Any,
        settled_usd: Any,
        request_id: Any = None,
        reservation_id: Any = None,
        occurred_at: Any = None,
        charge_identity: Any = None,
    ) -> dict:
        """落一笔实测结算（站方账单/用量行）。"""
        station = _require_text(station_id, "station_id")
        amount = _usd(settled_usd, "settled_usd")
        request = _text(request_id)
        reservation = _text(reservation_id)
        identity = _text(charge_identity)
        moment = None if occurred_at is None else self._moment(occurred_at)
        day = self._day() if moment is None else beijing_day(moment)
        ts = self._ts() if moment is None else _iso(moment)
        if identity is not None:
            # 内容身份就是身份本身：台账键不再混入 request_id/金额标签（它们会随导入形态
            # 变化 —— 序号→req 形态升级、金额更正 —— 混进来同一笔账就会落成多行）。
            record_id = _digest(KIND_SETTLEMENT, station, amount, day, "charge", identity)
        elif request is not None or reservation is not None:
            record_id = _digest(KIND_SETTLEMENT, station, amount, day,
                                reservation or "", request or "")
        else:
            # 无身份：per-process 序列号不够（两个进程都从 1 开始 → record_id 相撞，
            # 聚合面按 ("record", 站, id) 取 max 会把两笔真账并成一笔）→ 带 pid/纳秒。
            record_id = _digest(KIND_SETTLEMENT, station, amount, day, "solo",
                                os.getpid(), time.time_ns(), next(self._seq))
        record = {
            "schema_version": SCHEMA_VERSION,
            "kind": KIND_SETTLEMENT,
            "record_id": record_id,
            "charge_identity": identity,
            "reservation_id": reservation,
            "request_id": request,
            "station_id": station,
            "settled_usd": amount,
            "day": day,
            "ts": ts,
        }
        if request is None and reservation is None and identity is None:
            return self._append(record)
        if identity is None:
            return self._append_unique(record)
        return self._settle_identity_locked(record, station, identity)

    def _settle_identity_locked(self, record: dict, station: str, identity: str) -> dict:
        """内容身份结算的**归日 + 幂等**（同一个 flock 内读同身份既有行）。"""
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            rows, _errors, _exists = self._load()
            prior = [row for row in rows
                     if row["kind"] == KIND_SETTLEMENT
                     and row["station_id"] == station
                     and _text(row.get("charge_identity")) == identity]
            if prior:
                record["day"] = _record_day(prior[0])
                record["ts"] = prior[0]["ts"]
                record["record_id"] = _digest(KIND_SETTLEMENT, station,
                                              record["settled_usd"], record["day"],
                                              "charge", identity)
            for existing in rows:
                if (existing["kind"] == KIND_SETTLEMENT
                        and existing["record_id"] == record["record_id"]):
                    return existing
            self._append_locked(record)
        return record

    def _request_reservation_record(self, request_uuid, route_id, station_id,
                                    provider_id, model, reserved_usd, *,
                                    ts=None, day=None, attempt: int = 1) -> dict:
        """请求预留行的**唯一**构造面（形状 + `record_id` 摘要真源）。"""
        uuid = _require_text(request_uuid, "request_uuid")
        route = _require_text(route_id, "route_id")
        station = _require_text(station_id, "station_id")
        provider = _require_text(provider_id, "provider_id")
        model_text = _require_text(model, "model")
        amount = _usd(reserved_usd, "reserved_usd")
        if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
            raise ValueError(f"attempt 必须是正整数：{attempt!r}")
        day = (_normalize_day(day) if day is not None
               else beijing_day(ts) if ts is not None else self._day())
        parts: list[Any] = [KIND_REQUEST_RESERVATION, uuid, station, model_text, day]
        if attempt > 1:
            parts.extend(["attempt", attempt])
        return {
            "schema_version": SCHEMA_VERSION,
            "kind": KIND_REQUEST_RESERVATION,
            "record_id": _digest(*parts),
            "request_uuid": uuid,
            "route_id": route,
            "station_id": station,
            "provider_id": provider,
            "model": model_text,
            "reserved_usd": amount,
            "attempt": attempt,
            "day": day,
            "ts": _iso(_as_datetime(ts)) if ts is not None else self._ts(),
        }

    @staticmethod
    def _existing_request_ids_from_rows(rows: list[dict], wanted: set[str], *,
                                        include_action_reservations: bool = False) -> set[str]:
        """给定 request_uuid 里哪些已有入口足迹（口径见 `existing_request_ids`）。"""
        found: set[str] = set()
        if not wanted:
            return found
        fields = request_footprint_fields()
        if include_action_reservations:
            fields.update(ACTION_FOOTPRINT_FIELDS)
        for record in rows:
            field = fields.get(record["kind"])
            if field is None:
                continue
            value = _text(record.get(field))
            if value is not None and value in wanted:
                found.add(value)
        return found

    def existing_request_ids(self, request_uuids, *,
                             include_action_reservations: bool = False) -> set[str]:
        """只读：这些 `request_uuid` 里哪些**已有请求身份足迹**（供 ingest 对账去重）。"""
        wanted = {str(item).strip() for item in (request_uuids or []) if str(item).strip()}
        if not wanted:
            return set()
        rows, _errors, _exists = self._load()
        return self._existing_request_ids_from_rows(
            rows, wanted, include_action_reservations=include_action_reservations)

    def cancel_request(self, reservation_id: Any, request_uuid: Any, *,
                       ts: Any = None) -> dict:
        """证实**未派发**后释放请求预留的敞口（只追加 `request_cancel`，绝不改写预留）。"""
        try:
            rid = _require_text(reservation_id, "reservation_id")
            uuid = _require_text(request_uuid, "request_uuid")
        except ValueError as exc:
            return _request_view(False, "reservation_unknown", None, None, detail=str(exc))
        day = beijing_day(ts) if ts is not None else self._day()
        ts_text = _iso(_as_datetime(ts)) if ts is not None else self._ts()
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            with file_lock(self._lock_path):
                rows, errors, exists = self._load()
                view = _admission_from_rows(rows, errors, exists, target=day,
                                            limit_usd=DEFAULT_LIMIT_USD,
                                            warn_usd=DEFAULT_WARN_USD)
                if errors:
                    out = _request_view(False, "ledger_incomplete", None, view,
                                        detail="账本有 {0} 条坏行".format(len(errors)))
                    out["line_errors"] = len(errors)
                    out["line_error_details"] = errors[:5]
                    return out
                if view.get("invalid_cancels"):
                    return _request_view(
                        False, "ledger_incomplete", None, view,
                        detail="cancel_identity_mismatch:{0}".format(view["invalid_cancels"]))
                if not view["complete"]:
                    return _request_view(False, "settlement_unresolved", None, view)
                reservation = next((row for row in rows
                                    if row["kind"] == KIND_REQUEST_RESERVATION
                                    and row["record_id"] == rid), None)
                if reservation is None or _text(reservation.get("request_uuid")) != uuid:
                    return _request_view(False, "reservation_unknown", None, view)
                released, _invalid = _cancel_evidence(rows)
                if rid in released:
                    # 同一预留的取消只生效一次：重复取消不是新释放（也绝不二次写行）。
                    return _request_view(False, "duplicate", None, view, duplicate=True)
                station = reservation["station_id"]
                settled = any(
                    row["kind"] == KIND_SETTLEMENT
                    and (_text(row.get("reservation_id")) == rid
                         or (row["station_id"] == station
                             and _text(row.get("request_id")) == uuid))
                    for row in rows)
                if settled:
                    return _request_view(False, "settlement_unresolved", None, view,
                                         detail="reservation_settled")
                record = {
                    "schema_version": SCHEMA_VERSION,
                    "kind": KIND_REQUEST_CANCEL,
                    "record_id": _digest(KIND_REQUEST_CANCEL, rid, uuid, day),
                    "target_reservation_id": rid,
                    "request_uuid": uuid,
                    "station_id": station,
                    "provider_id": reservation.get("provider_id"),
                    "model": reservation.get("model"),
                    "released_usd": float(reservation["reserved_usd"]),
                    "day": day,
                    "ts": ts_text,
                }
                self._append_locked(record)
                after = _admission_from_rows(rows + [record], errors, exists,
                                             target=day, limit_usd=DEFAULT_LIMIT_USD,
                                             warn_usd=DEFAULT_WARN_USD)
                out = _request_view(True, "ok", record, after)
                out["released_usd"] = float(record["released_usd"])
                return out
        except OSError as exc:
            return _request_view(False, "ledger_unreadable", None, None,
                                 detail="{0}: {1}".format(type(exc).__name__, exc))

    def settle_request(self, reservation_id: Any, request_uuid: Any, *,
                       usage_usd: Any = None, charge_ref: Any = None,
                       occurred_at: Any = None) -> dict:
        """按**精确请求身份**结算一笔计费（敞口只由「最终关联扣款」或「取消」释放）。"""
        try:
            rid = _require_text(reservation_id, "reservation_id")
            uuid = _require_text(request_uuid, "request_uuid")
        except ValueError as exc:
            return _request_view(False, "reservation_unknown", None, None, detail=str(exc))
        if usage_usd is not None:
            try:
                amount = _usd(usage_usd, "usage_usd")
            except ValueError as exc:
                return _request_view(False, "estimate_invalid", None, None, detail=str(exc))
        else:
            amount = None
        try:
            moment = None if occurred_at is None else self._moment(occurred_at)
        except ValueError as exc:
            return _request_view(False, "estimate_invalid", None, None, detail=str(exc))
        ref = _text(charge_ref)
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            with file_lock(self._lock_path):
                rows, errors, exists = self._load()
                reservation = next((row for row in rows
                                    if row["kind"] == KIND_REQUEST_RESERVATION
                                    and row["record_id"] == rid), None)
                if reservation is None or _text(reservation.get("request_uuid")) != uuid:
                    return _request_view(False, "reservation_unknown", None, None)
                station = reservation["station_id"]
                # 同一笔扣款的既有行：按内容身份（与慢层导入共用）或本预留关联取。
                charges = [
                    row for row in rows
                    if row["kind"] == KIND_SETTLEMENT
                    and row["station_id"] == station
                    and ((ref is not None and _text(row.get("charge_identity")) == ref)
                         or _text(row.get("reservation_id")) == rid)
                ]
                if charges:
                    # 同一笔扣款已在账上（重放/更正）：**沿用首次落账的事件日与时刻**。
                    # 事件日一变，同一笔钱就会在旧日与新日各占一次额度（跨日双计）——
                    # 所以这里连显式 `occurred_at` 也不采信；真要改日，走离线更正记录。
                    day, ts_text = _record_day(charges[0]), charges[0]["ts"]
                elif moment is not None:
                    # 首次落账：归日取关联扣款自身的发生时刻（可透传）。
                    day, ts_text = beijing_day(moment), _iso(moment)
                else:
                    day, ts_text = self._day(), self._ts()
                view = _admission_from_rows(rows, errors, exists, target=day,
                                            limit_usd=DEFAULT_LIMIT_USD,
                                            warn_usd=DEFAULT_WARN_USD)
                if errors:
                    out = _request_view(False, "ledger_incomplete", None, view,
                                        detail="账本有 {0} 条坏行".format(len(errors)))
                    out["line_errors"] = len(errors)
                    out["line_error_details"] = errors[:5]
                    return out
                if view.get("invalid_cancels"):
                    return _request_view(
                        False, "ledger_incomplete", None, view,
                        detail="cancel_identity_mismatch:{0}".format(view["invalid_cancels"]))
                bound = float(reservation["reserved_usd"])
                if amount is None:
                    same = [row for row in charges
                            if ref is not None
                            and _text(row.get("charge_identity")) == ref]
                    if same:
                        # 最终扣款已在账上（慢层先到）：解析归并，绝不重复写第二条。
                        resolved = max(float(row["settled_usd"]) for row in same)
                        released = _exposure_released(rows, rid, station, uuid)
                        out = _request_view(True, "ok", same[0], view)
                        out.update({"settled_usd": resolved,
                                    "held": not released,
                                    "annotated": False, "resolved": True,
                                    "wrote": False,
                                    "held_usd": 0.0 if released else bound,
                                    "charge_identity": ref})
                        return out
                    out = _request_view(True, "ok", None, view,
                                        detail="usage_unknown_exposure_held")
                    out.update({"settled_usd": 0.0, "held": True, "annotated": False,
                                "resolved": False, "wrote": False, "held_usd": bound})
                    return out
                if ref is None:
                    # 只有 token 估价 ⇒ 注记（绝不降敞口）。
                    note = {
                        "schema_version": SCHEMA_VERSION,
                        "kind": KIND_REQUEST_USAGE,
                        "record_id": _digest(KIND_REQUEST_USAGE, rid, station, uuid,
                                             amount, day),
                        "route_id": reservation.get("route_id"),
                        "reservation_id": rid,
                        "request_uuid": uuid,
                        "station_id": station,
                        "provider_id": reservation.get("provider_id"),
                        "model": reservation.get("model"),
                        "observed_usd": amount,
                        "day": day,
                        "ts": ts_text,
                    }
                    wrote = not any(row["kind"] == KIND_REQUEST_USAGE
                                    and row["record_id"] == note["record_id"]
                                    for row in rows)
                    if wrote:
                        self._append_locked(note)
                    after = _admission_from_rows(rows + [note], errors, exists,
                                                 target=day, limit_usd=DEFAULT_LIMIT_USD,
                                                 warn_usd=DEFAULT_WARN_USD)
                    out = _request_view(True, "ok", note, after)
                    out.update({"settled_usd": 0.0, "observed_usd": amount,
                                "held": True, "annotated": True, "resolved": False,
                                "wrote": wrote, "held_usd": bound})
                    return out
                settlement = {
                    "schema_version": SCHEMA_VERSION,
                    "kind": KIND_SETTLEMENT,
                    "record_id": _digest(KIND_SETTLEMENT, station, amount, day,
                                         "charge", ref),
                    "charge_identity": ref,
                    "charge_ref": ref,
                    "reservation_id": rid,
                    "request_id": uuid,
                    "station_id": station,
                    "settled_usd": amount,
                    "day": day,
                    "ts": ts_text,
                }
                wrote = not any(row["kind"] == KIND_SETTLEMENT
                                and row["record_id"] == settlement["record_id"]
                                for row in rows)
                incident = None
                if round(amount, _MICRO) > bound:
                    candidate = {
                        "schema_version": SCHEMA_VERSION,
                        "kind": KIND_REQUEST_INCIDENT,
                        "record_id": _digest(KIND_REQUEST_INCIDENT, rid, station,
                                             reservation.get("route_id"), amount, day),
                        "route_id": reservation["route_id"],
                        "reservation_id": rid,
                        "request_uuid": uuid,
                        "station_id": station,
                        "provider_id": reservation.get("provider_id"),
                        "model": reservation.get("model"),
                        "bound_usd": bound,
                        "observed_usd": amount,
                        "day": day,
                        "ts": ts_text,
                    }
                    if not any(row["kind"] == KIND_REQUEST_INCIDENT
                               and row["record_id"] == candidate["record_id"]
                               for row in rows):
                        incident = candidate
                pending = ([settlement] if wrote else []) + ([incident] if incident else [])
                if pending:
                    self._append_many_locked(pending)
                after = _admission_from_rows(rows + pending, errors, exists,
                                             target=day, limit_usd=DEFAULT_LIMIT_USD,
                                             warn_usd=DEFAULT_WARN_USD)
                released = _exposure_released(rows + pending, rid, station, uuid)
                out = _request_view(True, "ok", settlement, after)
                out.update({"settled_usd": amount, "held": not released,
                            "annotated": False, "resolved": False, "wrote": wrote,
                            "incident": incident is not None,
                            "held_usd": 0.0 if released else bound,
                            "charge_identity": ref})
                return out
        except OSError as exc:
            return _request_view(False, "ledger_unreadable", None, None,
                                 detail="{0}: {1}".format(type(exc).__name__, exc))

    def admission_state(self, limit_usd: Any = DEFAULT_LIMIT_USD,
                        warn_usd: Any = DEFAULT_WARN_USD,
                        station_cap_usd: Any = None,
                        day: str | None = None) -> dict:
        """某个北京日的**准入总额**视图（只读；口径见 `_admission_from_rows`）。"""
        cap: float | None = None
        if station_cap_usd is not None:
            cap = _usd(station_cap_usd, "station_cap_usd")
            if cap <= 0:
                raise ValueError(f"station_cap_usd 必须为正：{station_cap_usd!r}")
        return _admission_from_rows(
            *self._load(),
            target=self._day() if day is None else _normalize_day(day),
            limit_usd=_usd(limit_usd, "limit_usd"),
            warn_usd=_usd(warn_usd, "warn_usd"),
            station_cap_usd=cap,
        )

    def record_canary(
        self,
        station_id: Any,
        provider_id: Any,
        model: Any,
        ok: Any,
        *,
        now: Any = None,
    ) -> dict:
        """落一次未知目标试探结果（每次调用都是一次真实尝试，无条件追加）。"""
        station = _require_text(station_id, "station_id")
        provider = _require_text(provider_id, "provider_id")
        model_text = _require_text(model, "model")
        if not isinstance(ok, bool):
            raise ValueError(f"ok 必须是 bool，得到 {type(ok).__name__}")
        ts = self._ts(now)
        record = {
            "schema_version": SCHEMA_VERSION,
            "kind": KIND_CANARY,
            "record_id": _digest(KIND_CANARY, station, provider, model_text, ts,
                                 next(self._seq)),
            "station_id": station,
            "provider_id": provider,
            "model": model_text,
            "ok": ok,
            "ts": ts,
        }
        return self._append(record)

    def append_settlement_resolution(
        self,
        target_record_id: Any,
        *,
        station_id: Any,
        settled_usd: Any,
        request_id: Any = None,
        reservation_id: Any = None,
        charge_identity: Any = None,
        occurred_at: Any = None,
        day: Any = None,
        evidence_ref: Any = None,
        reason: Any = None,
    ) -> dict:
        """把一条旧结算行绑到**唯一原始账单事件**的稳定身份上（只追加，绝不改写/删除）。"""
        target = _require_text(target_record_id, "target_record_id")
        station = _require_text(station_id, "station_id")
        amount = _usd(settled_usd, "settled_usd")
        request = _text(request_id)
        reservation = _text(reservation_id)
        identity = _text(charge_identity)
        evidence = _require_text(evidence_ref, "evidence_ref")
        if identity is None and reservation is None and request is None:
            raise ValueError("更正记录必须带稳定身份（charge_identity/request_id/reservation_id）")
        if identity is None and ordinal_charge_id(request):
            raise ValueError(f"request_id 是控制台序号，不能当身份：{request!r}")
        moment = None if occurred_at is None else self._moment(occurred_at)
        if day is not None:
            day_text = _normalize_day(day)
        elif moment is not None:
            day_text = beijing_day(moment)
        else:
            day_text = self._day()
        record = {
            "schema_version": SCHEMA_VERSION,
            "kind": KIND_RESOLUTION,
            "record_id": _digest(KIND_RESOLUTION, target, identity or "", reservation or "",
                                 request or "", amount, day_text),
            "target_record_id": target,
            "station_id": station,
            "charge_identity": identity,
            "request_id": request,
            "reservation_id": reservation,
            "settled_usd": amount,
            "day": day_text,
            "ts": _iso(moment) if moment is not None else self._ts(),
            "evidence_ref": evidence,
            "reason": _text(reason),
        }
        return self._append_unique(record)

    def unresolved_settlement_rows(self) -> list[dict]:
        """只读：仍挂着**序号账单 id** 的结算行（离线更正/迁移的输入，不写不猜）。"""
        rows = self.records()
        resolved = {record["target_record_id"] for record in rows
                    if record["kind"] == KIND_RESOLUTION}
        out: list[dict] = []
        for record in rows:
            if record["kind"] != KIND_SETTLEMENT or record["record_id"] in resolved:
                continue
            request = _text(record.get("request_id"))
            if not ordinal_charge_id(request) or _text(record.get("charge_identity")):
                continue
            out.append({
                "record_id": record["record_id"],
                "station_id": record["station_id"],
                "request_id": request,
                "settled_usd": float(record["settled_usd"]),
                "day": _record_day(record),
                "ts": record["ts"],
            })
        return out

    def state(
        self,
        limit_usd: Any = DEFAULT_LIMIT_USD,
        warn_usd: Any = DEFAULT_WARN_USD,
        day: str | None = None,
    ) -> dict:
        """某个北京日的预算视图（缺省=注入时钟的当天）。"""
        return _state_from_rows(
            *self._load(),
            target=self._day() if day is None else _normalize_day(day),
            limit_usd=_usd(limit_usd, "limit_usd"),
            warn_usd=_usd(warn_usd, "warn_usd"),
        )

    def _canary_rows(self, station: str, provider: str, model: str) -> list[dict]:
        """同一 (station, provider, model) 的全部试探记录（追加顺序）。"""
        return [
            record for record in self.records()
            if record["kind"] == KIND_CANARY
            and record["station_id"] == station
            and record["provider_id"] == provider
            and record["model"] == model
        ]

    def _canary_today(self, station: str, provider: str, model: str,
                      now: datetime.datetime) -> list[dict]:
        """同一北京日内该三元组的试探记录（日期由各自 ts 派生）。"""
        day = beijing_day(now)
        return [record for record in self._canary_rows(station, provider, model)
                if beijing_day(_parse_ts(record["ts"])) == day]

    def canary_available(
        self,
        station_id: Any,
        provider_id: Any,
        model: Any,
        *,
        cooldown_s: float = DEFAULT_CANARY_COOLDOWN_S,
        max_per_day: int = DEFAULT_CANARY_MAX_PER_DAY,
        now: Any = None,
    ) -> dict:
        """未知目标此刻还能不能做一次真实试探（同北京日、同 station/provider/model）。"""
        station = _require_text(station_id, "station_id")
        provider = _require_text(provider_id, "provider_id")
        model_text = _require_text(model, "model")
        if cooldown_s < 0:
            raise ValueError(f"cooldown_s 不能为负：{cooldown_s!r}")
        if isinstance(max_per_day, bool) or not isinstance(max_per_day, int) or max_per_day < 0:
            raise ValueError(f"max_per_day 必须是非负整数：{max_per_day!r}")
        moment = self._dt(now)
        today = self._canary_today(station, provider, model_text, moment)
        view = {
            "ok": False,
            "why": "ok",
            "used_today": len(today),
            "max_per_day": max_per_day,
            "cooldown_s": float(cooldown_s),
            "cooldown_remaining_s": 0.0,
        }
        if len(today) >= max_per_day:
            view["why"] = "daily_cap"
            return view
        latest = max(today, key=lambda item: _parse_ts(item["ts"]), default=None)
        if latest is not None and not latest["ok"]:
            age = (moment - _parse_ts(latest["ts"])).total_seconds()
            if age < cooldown_s:
                view["why"] = "cooldown"
                view["cooldown_remaining_s"] = round(float(cooldown_s) - max(age, 0.0), 3)
                return view
        view["ok"] = True
        return view

    def compact_old_days(
        self,
        *,
        keep_days: int = 7,
        min_bytes: int = 4 << 20,
        max_bytes: int | None = None,
        now: Any = None,
    ) -> dict:
        """在排他 flock 内裁掉超过 `keep_days` 个北京日（或超出 `max_bytes` 上限）的旧账本行，防 route_budget.jsonl 无界膨胀。"""
        if keep_days < 1:
            raise ValueError(f"keep_days 必须 >= 1：{keep_days!r}")
        if not self.path.exists():
            return {"compacted": False, "kept": 0, "dropped": 0, "reason": "missing"}
        try:
            size_before = self.path.stat().st_size
        except OSError:
            return {"compacted": False, "kept": 0, "dropped": 0, "reason": "stat_failed"}
        if min_bytes > 0 and size_before < min_bytes and (max_bytes is None or size_before <= max_bytes):
            return {"compacted": False, "kept": 0, "dropped": 0, "size_before": size_before,
                    "reason": "below_threshold"}
        today_str = self._day(now)
        today = datetime.date.fromisoformat(today_str)
        cutoff_day = (today - datetime.timedelta(days=keep_days)).isoformat()
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            try:
                size_before = self.path.stat().st_size
            except OSError:
                return {"compacted": False, "kept": 0, "dropped": 0, "reason": "missing"}
            if min_bytes > 0 and size_before < min_bytes and (max_bytes is None or size_before <= max_bytes):
                return {"compacted": False, "kept": 0, "dropped": 0, "size_before": size_before,
                        "reason": "below_threshold"}
            if self._repair_tail():
                self.tail_repairs += 1
            raw_lines = self.path.read_text(encoding="utf-8", errors="replace").splitlines()
            parsed: list[tuple[str, dict | None]] = []
            for raw in raw_lines:
                stripped = raw.strip()
                if not stripped:
                    continue
                rec, _err = _decode(stripped)
                parsed.append((stripped, rec))

            def _filter_by_cutoff(day_floor: str) -> tuple[list[tuple[str, dict | None]], int]:
                refs: set[str] = set()
                for _raw, rec in parsed:
                    if rec is not None and rec["kind"] == KIND_RESOLUTION and _record_day(rec) >= day_floor:
                        tgt = rec.get("target_record_id")
                        if isinstance(tgt, str) and tgt:
                            refs.add(tgt)
                kept: list[tuple[str, dict | None]] = []
                drop_n = 0
                for raw, rec in parsed:
                    if rec is None:
                        kept.append((raw, rec))
                        continue
                    if (
                        _record_day(rec) >= day_floor
                        or rec["kind"] in KIND_REQUEST_KINDS
                        or rec["record_id"] in refs
                    ):
                        kept.append((raw, rec))
                    else:
                        drop_n += 1
                return kept, drop_n

            kept_pairs, dropped = _filter_by_cutoff(cutoff_day)
            kept_lines = [raw for raw, _ in kept_pairs]
            payload = ("\n".join(kept_lines) + ("\n" if kept_lines else "")).encode("utf-8")

            # 若按 keep_days 裁完仍超 max_bytes（高吞吐天），逐日收紧到 today 为止；
            # 若仅 today 仍超限，保留全部 KIND_REQUEST_KINDS 与尾部最新行至 max_bytes // 2。
            if max_bytes is not None and max_bytes > 0 and len(payload) > max_bytes:
                distinct_days = sorted({_record_day(r) for _, r in kept_pairs if r is not None})
                for next_day in distinct_days[1:]:
                    if next_day > today_str:
                        break
                    cutoff_day = next_day
                    kept_pairs, dropped = _filter_by_cutoff(cutoff_day)
                    kept_lines = [raw for raw, _ in kept_pairs]
                    payload = ("\n".join(kept_lines) + ("\n" if kept_lines else "")).encode("utf-8")
                    if len(payload) <= max_bytes:
                        break
                if len(payload) > max_bytes:
                    target_bytes = max(64 * 1024, max_bytes // 2)
                    acc_bytes = 0
                    trimmed_rev: list[str] = []
                    for raw, rec in reversed(kept_pairs):
                        line_b = len(raw.encode("utf-8")) + 1
                        must_keep = rec is not None and rec["kind"] in KIND_REQUEST_KINDS
                        if must_keep or acc_bytes + line_b <= target_bytes:
                            trimmed_rev.append(raw)
                            acc_bytes += line_b
                        else:
                            dropped += 1
                    kept_lines = list(reversed(trimmed_rev))
                    payload = ("\n".join(kept_lines) + ("\n" if kept_lines else "")).encode("utf-8")

            if dropped == 0:
                return {"compacted": False, "kept": len(kept_lines), "dropped": 0,
                        "cutoff_day": cutoff_day, "size_before": size_before, "reason": "nothing_old"}
            tmp = self.root / f".{LEDGER_NAME}.compact.{os.getpid()}.tmp"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.fchmod(fd, 0o600)
                _write_all(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, self.path)
            size_after = len(payload)
            return {
                "compacted": True,
                "kept": len(kept_lines),
                "dropped": dropped,
                "cutoff_day": cutoff_day,
                "size_before": size_before,
                "size_after": size_after,
            }

    def canary_failed(
        self,
        station_id: Any,
        provider_id: Any,
        model: Any,
        *,
        cooldown_s: float = DEFAULT_CANARY_COOLDOWN_S,
        now: Any = None,
    ) -> bool:
        """同北京日最近一次试探失败且仍在冷却窗内（`canary_available` 的布尔助手）。"""
        station = _require_text(station_id, "station_id")
        provider = _require_text(provider_id, "provider_id")
        model_text = _require_text(model, "model")
        moment = self._dt(now)
        today = self._canary_today(station, provider, model_text, moment)
        latest = max(today, key=lambda item: _parse_ts(item["ts"]), default=None)
        if latest is None or latest["ok"]:
            return False
        age = (moment - _parse_ts(latest["ts"])).total_seconds()
        return age < cooldown_s
