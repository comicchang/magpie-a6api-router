#!/usr/bin/env python3
"""billing_budget — 自动换路的北京日预算账本（统一被动账单防护契约 §1.4）。

职责：给「自动付费路由」一个单一、可审计、可重放的日预算口径。账本只追加、永不改写：
- `route_reservation`：决策面在动作**落地前**登记预计花费（按 action_id 幂等）；
- `route_settlement`：站方账单/实测落账（可带 request_id / reservation_id 与预留对账）；
- `canary_result`：未知目标的有限试探结果（冷却与每日次数由本模块判定）。

硬约束（缺一条都是事故面）：
- 目录解析必须与写者/拒绝者同源（`billing_events.state_dir`：显式 override >
  `MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR` > `~/.local/share/dotai/
  billing-guard`）。预算写一处、选择器读另一处，10 USD 日上限就形同虚设。
- 站级口径是 `max(settled_usd, estimated_unbilled_usd)`，**不是相加**：同一笔花费常常先
  有预留（路由估算）、后有账单（settled），无共享身份时相加必然虚高并提前杀死换路。
  预留被 `reservation_id`（= 预留 record_id）或 `request_id`（= 预留 action_id）命中即
  不再计入未结算；同一 `request_id`/`reservation_id` 的多次结算只取最大值（账单更正
  上调、重复导入都不重复累计）。**身份一律带站**：两个站各自报出同一个 `request_id`
  （或一条账单带着 B 站预留的 id）不是同一笔钱，跨站对账会静默吞掉真账/错误销账。
- 结算归日看**事件时刻**（`settle(occurred_at=…)`），不看写入时刻：同一笔账换个写入日
  重放必须落在同一条记录上，绝不把昨天的费用记进今天的上限。更正/重复导入按**内容身份**
  折叠（`settle(charge_identity=…)` = `billing_events` 的 `charge.identity`，不含金额、
  不含控制台序号）取最大值；`event_id` 带金额标签，只能当台账键，绝不能当身份。无稳定
  身份的结算天然无法去重，`record_id` 带 pid + 单调纳秒，跨进程也不会撞车（撞了会被聚合
  面按同一笔取 max，等于漏记费用）。
- 控制台序号账单 id（`station:charge:<序号>`）**不是身份**：翻页/换窗口就漂移、还会撞车。
  账本里只要还有这种行且没有内容身份，预算视图就 `reconciliation.estimated_complete=False`
  且 `reserve_if_affordable` 拒绝付费（`settlement_unresolved`），直到离线更正
  （`append_settlement_resolution`，只追加、绑唯一归档 charge_event）把它绑到稳定身份上。
- 追加写必须持 `<state_dir>/route_budget.lock` 排他 flock（复用
  `cache_hit_rate.file_lock`，与 `billing_events` 的 ledger.lock 同一文件协议）；读取
  不加锁，但必须容忍正在写的半行尾。坏行**不静默**：计入 `state()["line_errors"]` 并
  保留样本，账本永不因坏行把调用方炸掉。
- 不读网络、不发探测、不碰控制台：预算是本地判定，不是站方余额读数。余额/价格新鲜度
  是选择器的另一道门（不在本模块）。
- 金额一律折算到 micro-USD（6 位小数）再比较，避免浮点尾数把 7.4999999 当成告警线。
- **执行层放行只有一个入口**：`BudgetLedger.reserve_if_affordable` 在同一个 flock 临界区
  内重读账本 → 按 `state()` 同一口径判 `total + 本次 <= limit` → 追加预留。调用方不得
  「先 state() 再 reserve()」两步判定（两步之间别的进程可以插进一笔预留，两笔各自
  「刚好没超」合起来破上限）。`estimated_usd` 未知/非法 → 拒绝（绝不当 0）；
  `limit_usd` 未知 → 拒绝（绝不把未知上限当无限额）。同一 `action_id`（动作 id 或
  route_event id）重放返回既有预留、零追加。
- 日界由账本注入的时钟决定（`BudgetLedger(now=<event.occurred_at>)`）：runner 处理昨日
  迟到事件时必须用**事件时间**构造账本，否则昨天的费用会记到今天、今天的上限被提前
  吃掉。

记录形态（JSONL，每行一个对象，`sort_keys=True` 落盘）：
    {"schema_version":1,"kind":"route_reservation","record_id":"<sha1>","action_id":…,
     "station_id":…,"provider_id":…,"model":…,"estimated_usd":0.12,"day":"2026-11-15",
     "ts":"<ISO8601 UTC>","canary":false}
    {"schema_version":1,"kind":"route_settlement","record_id":"<sha1>","reservation_id":…,
     "request_id":…,"station_id":…,"settled_usd":0.2,"day":"2026-11-15","ts":…}
    # day/ts 来自事件自身 occurred_at（迟到账单仍记事件当日），不是写入时刻
    {"schema_version":1,"kind":"route_settlement_resolution","record_id":"<sha1>",
     "target_record_id":<旧结算行>,"station_id":…,"request_id":…,"reservation_id":…,
     "settled_usd":0.2,"day":"2026-11-15","ts":…,"evidence_ref":"…","reason":…}
    # 只追加：把序号 id 的旧行绑到唯一归档 charge_event 的稳定身份；旧行原样保留
    {"schema_version":1,"kind":"canary_result","record_id":"<sha1>","station_id":…,
     "provider_id":…,"model":…,"ok":true,"ts":…}   # 日期由 ts 的北京日派生

请求级准入（统一账单控制计划 §4/契约二）另有四族 kind，与上面的**动作**预留互不替代：

    {"schema_version":1,"kind":"request_reservation","record_id":"<sha1>","request_uuid":…,
     "route_id":…,"station_id":…,"provider_id":…,"model":…,"reserved_usd":0.12,
     "day":"2026-11-19","ts":…,"attempt":1}   # 幂等键 = (request_uuid, 站, 模型, 日, 尝试号)
    {"schema_version":1,"kind":"request_cancel","record_id":"<sha1>",
     "target_reservation_id":<预留 record_id>,"request_uuid":…,"station_id":…,
     "released_usd":0.12,"day":…,"ts":…}  # 只追加；仅「可证实未派发」才写
    {"schema_version":1,"kind":"request_incident","record_id":"<sha1>","route_id":…,
     "reservation_id":<预留 record_id>,"request_uuid":…,"bound_usd":…,"observed_usd":…,
     "day":…,"ts":…}                     # 关联扣款超预留上限 ⇒ 事故 + 阻断该路由新准入
    {"schema_version":1,"kind":"request_usage","record_id":"<sha1>","route_id":…,
     "reservation_id":<预留 record_id>,"request_uuid":…,"station_id":…,
     "observed_usd":0.05,"day":…,"ts":…}  # 用量**注记**：记下来，绝不降敞口

**敞口释放只有两条路**：可证实未派发（`request_cancel`）或**最终关联计费**
（`route_settlement` 带 `charge_identity`，与慢层账单导入共用同一身份）。`kind=request_usage`
只是注记（token 估价/无关联扣款的用量），它 **绝不**下调敞口——估价可能漏掉峰时倍率、
实际通道价与其它计费差异，提前降额等于把还没证实的钱当成可用额度。只有关联扣款的
`occurred_at` 能决定归日，重放/更正沿用第一次落账的日（绝不跨日重归）。

**尝试身份与请求身份分家**：`request_uuid` 是逻辑请求身份（一次真实入站请求），
`attempt` 是候选尝试号。已 `cancel_unsent` 落盘的预留（可证实未派发）把该次尝试关闭，
同一 `request_uuid` 的后续 `reserve` 是**新尝试**（新 `record_id`、审计可追）；只要还有
**活跃**预留（未取消、未结算），同 uuid 的 reserve 一律 `duplicate`，绝不二次授权派发。

为什么动作预留与请求预留分家：动作预留（`route_reservation`）是慢层按动作/事件给出的
**估算**，逐日归零、常无结算对应；请求预留（`request_reservation`）是请求 seam 在派发前
按冷上限给出的**敞口**，必须一直占到「被结算/被证实未派发」为止（含跨北京日的前日在途）。
两者混在一个 kind 里会让日界语义互相污染（前日在途被当日归零 = 无上限超支）。

准入总额口径（`admission_state`）：**去重已结算（当日）+ 全部未匹配在途/不确定预留**（request
预留跨日全算，action 预留只算当日）。它**不是** `state()["total"]`——后者是
`max(settled, unbilled)` 的站级视图，会把「已结算」与「互斥的待定预留」折成同一个数，
无法回答「还剩多少额度可以再花」。两者共用同一套结算折叠/去重实现（`_fold_settlements`
与 `_settlement_groups`），口径不会走偏。

请求身份足迹（`existing_request_ids` / `REQUEST_FOOTPRINT_FIELDS`）是**ingest 去重**的唯一
口径 = 请求级三族的 `request_uuid` + 结算关联的 `request_id`；**动作预留
`route_reservation.action_id` 不算**——它是慢层按 route_event id 幂等的估算账，普通
action-kind 重放必须原样流进 `reserve_many`、由 record_id 记 `existing`（预过滤成
`request_owned` 既掩盖幂等又让归因说谎）。

**请求级准入已撤除（2026-11-19 裁定：预算不再是派发闸）**：账本的请求预留原子放行
（含重复授权闸、路由封锁链）整体删除，不再有任何按预算拒付的入口。请求级四族 kind 只以
**历史行与观测**身份存在：`existing_request_ids` 仍按它们做 ingest 去重，`cancel_request`
/ `settle_request` / `admission_state` 保留为这些既有行的生命周期与只读视图（没有新的
预留写入方，因此也不再有任何路径按预算拒付）。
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

from scripts.libs.billing_events import state_dir as _resolve_state_dir
from scripts.libs.cache_hit_rate import file_lock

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


def _write_all(fd: int, data: bytes) -> None:
    """os.write 不保证一次写完：循环到全部落盘，短写视作失败（禁静默丢记录）。"""
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(f"预算账本写入未推进（已写 {len(data) - len(view)}/{len(data)} 字节）")
        view = view[written:]


# ---------------------------------------------------------------- 账本

class BudgetLedger:
    """北京日路由预算账本（append-only JSONL；口径见模块 docstring）。

    `state_dir` / `now` 均可注入：测试用临时目录 + 固定时钟，绝不触碰真实 HOME；
    注入的 `now` 决定本次调用的北京日（`beijing_day`）。
    """

    def __init__(self, state_dir: str | Path | None = None, now: Any = None) -> None:
        self.root = _resolve_state_dir(state_dir)
        self.path = self.root / LEDGER_NAME
        self._lock_path = self.root / LOCK_NAME
        self._now = now
        self._seq = itertools.count(1)
        self.tail_repairs = 0  # 累计裁掉的半行尾数（短写自愈，供运维外显）

    # ---- 时钟 ----

    def _dt(self, now: Any = None) -> datetime.datetime:
        return _as_datetime(self._now if now is None else now)

    def _day(self, now: Any = None) -> str:
        return beijing_day(self._dt(now))

    def _ts(self, now: Any = None) -> str:
        return _iso(self._dt(now))

    # ---- 读取 ----

    def records(self) -> list[dict]:
        """账本全部合法记录（文件顺序）；坏行跳过，计数见 `state()["line_errors"]`。"""
        rows, _errors, _exists = self._load()
        return rows

    def _load(self) -> tuple[list[dict], list[dict], bool]:
        """读整份账本 → (记录, 坏行明细, 文件是否存在)。

        只吞 FileNotFoundError（文件尚未创建 = 零花费，不是错误）；其它 OSError
        （权限/路径是目录）一律上抛——把读不到当成「预算为 0」会直接放开花费上限。
        """
        try:
            text = self.path.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return [], [], False
        rows: list[dict] = []
        errors: list[dict] = []
        lines = text.split("\n")
        # 尾块（无换行结尾）= 未完成写：正在写或短写。解析得出来也**不采纳**——
        # 下一次追加前 `_repair_tail` 会把它裁掉，采纳等于读一条随即消失的记录。
        lines.pop()
        for lineno, line in enumerate(lines, 1):
            stripped = line.strip()
            if not stripped:
                continue
            record, reason = _decode(stripped)
            if record is None:
                errors.append({"line": lineno, "reason": reason})
            else:
                rows.append(record)
        return rows, errors, True

    # ---- 写入 ----

    def _append(self, record: dict) -> dict:
        """无条件追加一条（锁内自愈半行尾 + 0600 追加写）。"""
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            self._append_locked(record)
        return record

    def _append_unique(self, record: dict) -> dict:
        """同 kind+record_id 已存在 → 返回既有记录（零追加）；否则追加。

        判定与写入必须在**同一个 flock 临界区**里，否则两个进程同时重放同一
        action_id 会各写一条（预算重复占用）。
        """
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            rows, _errors, _exists = self._load()
            for existing in rows:
                if (existing["kind"] == record["kind"]
                        and existing["record_id"] == record["record_id"]):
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
        """一次 flock 内追加多条（尾部自愈一次、只 open/close 一次）。

        与 `_append_locked` 同语义（0600、O_APPEND、短写即失败），只是把 N 次
        open/write/close 合并成 1 次——ingest 批量入账的墙钟成本从「每事件一次」降为
        「每批一次」。调用方必须已持锁。
        """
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
        """裁掉上一轮短写留下的半行（无换行结尾）。返回是否修复。

        O_APPEND 直接追加会把完整 JSON 拼到半条后面形成非法整行，那行既解析不了又
        挡住后续记录；半行是**未完成写**，截断丢弃是唯一正确语义（与
        `billing_events.EventLedger._repair_tail` 同）。反向分块回扫，不整档读入内存。
        """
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

    # ---- 记录 ----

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
        """登记一笔计划花费；返回写入（或已存在）的记录本身。

        幂等键 = `(kind, action_id, station_id, model, 北京日)` 派生的 `record_id`：
        重放（含跨进程重放）返回既有记录、零追加——绝不用新金额覆盖旧预留（预算
        只增不减，改额度必须换 action_id）。`record_id` 也是后续结算的对账键
        （`settle(reservation_id=<record_id>)`）。
        """
        return self._append_unique(self._reservation_record(
            action_id, station_id, provider_id, model, estimated_usd, canary=canary))

    def _reservation_record(self, action_id, station_id, provider_id, model,
                            estimated_usd, *, canary=False, ts=None, day=None) -> dict:
        """预留记录的**唯一**构造面（`reserve` 与 `reserve_if_affordable` 同口径）。

        `action_id` 是幂等键：动作 id（switch/overlay）或事件 id（runner 按 route_event
        估算真实流量）都由调用方给，账本不猜第二套身份。
        """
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
        """原子「读预算 → 判定 → 追加预留」（同一个 flock 临界区内完成）。

        这是执行层唯一的付费放行点：调用方不得先 `state()` 判一次再 `reserve()` ——
        两次调用之间别的进程可以插进一笔预留，两笔各自「刚好没超」合起来破上限。
        因此判定与写入必须同锁：先 `_load()` 重读整本账（**不是**调用方缓存的旧视图），
        再用与 `state()` 完全相同的 `_state_from_rows` 口径判 `total + 本次 > limit`。

        幂等：同一 `(action_id, station, model, 北京日)` 已存在预留 → 返回既有记录
        （`duplicate=True`、零追加），重放同一 tick 绝不二次占用预算。**但重放不是新授权**：
        账本有坏行（`ledger_incomplete`）或当日已达上限（`budget_exhausted`）时，即使这条
        预留早已在账上，也照样拒绝（`ok=False`，`duplicate=True` 仅表示记录已存在），
        否则重放就能在闸门关掉之后再次「放行」付费。

        **不把未知当 0**：`estimated_usd` 缺失/非法 → 拒绝 `estimate_unknown` /
        `estimate_invalid`；`limit_usd` 缺失/非法 → 拒绝 `limit_unknown` / `limit_invalid`；
        `warn_usd` 缺失/非法 → 拒绝 `warn_unknown` / `warn_invalid`。全都是「拒自动付费」，
        不是放行（上限/告警线坏了就没有可信的闸，不能拿默认值顶替）。旧结算行里还有**序号
        账单 id**（`station:charge:<序号>`）且没有内容身份，即
        `reconciliation.estimated_complete=False` → 同样拒绝 `settlement_unresolved`：总额
        的构成无法证明，宁可停付费也不按不可信的账放行。

        返回 `{ok, why, duplicate, record, record_id, day, total_usd, limit_usd,
        warn_usd, warn, remaining_usd, reserved_usd, settled_usd, unbilled_usd}`；
        `why ∈ {ok, duplicate, estimate_unknown, estimate_invalid, limit_unknown,
        limit_invalid, warn_unknown, warn_invalid, ledger_unreadable, ledger_incomplete,
        settlement_unresolved, budget_exhausted, budget_exceeded}`。
        """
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
        """**批量**登记计划花费：一次 flock + 一次 `_load` + 一次写（ingest 专用）。

        为什么需要：逐条 `reserve()` 每次都要持锁并**整档** `_load`（12k 行 ≈ 4MB JSON），
        一批 1.8 万条事件就是 1.8 万次全量解析 + 1.8 万次 flock/open/write —— O(n²) 墙钟，
        正是 runner 60s 超时的来源。这里把「读一遍、判一遍、写一遍」收进一个临界区。

        语义与 `reserve()` **逐条等价**（同 `record_id` 派生、同 0600/O_APPEND/短写失败、
        同 append-only），唯一的区别是**不做上限判定**：ingest 记的是**已经发生的真实负载**，
        上限是选择器的事；这里若因超限拒写，会让 `total` 停在限额下方、`exhausted` 假阴性
        （详见 reserve_if_affordable 的对照注释）。未知/非法估算 → 计入 `invalid`
        （带下标与原因），绝不写 0、绝不静默丢。

        `items`：可迭代 dict，键 `action_id / station_id / provider_id / model /
        estimated_usd`，可选 `ts`（事件时刻，决定归属北京日）或 `day`、`canary`。
        批内重复与账本已有记录都按 `record_id` 去重（`duplicate` 计数），零追加。

        返回 `{appended, duplicate, invalid, invalid_items, records, state, written}`：
        `state` 是**追加后**、注入时钟当天的预算视图（与 `state()` 同一口径，只算一次）。
        读失败照常上抛 OSError（调用方按预算面故障处理）；坏行不阻止入账，计数在
        `state["line_errors"]` 与外显样本里。
        """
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
        """事件时刻归一：datetime/时间戳/ISO8601 → 带时区 datetime（非法即 ValueError）。

        结算/预留的北京日归属只认**事件自身**的时刻；解析不出来就显式失败，绝不静默
        回落到写入时刻（那正是「昨天的账记进今天」的来源）。
        """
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
        """落一笔实测结算（站方账单/用量行）。

        `occurred_at`：账单/事件**自身**的时刻（时间戳 / datetime / ISO8601）。给了就按
        它归北京日并写进 `ts`——迟到的昨日账单仍记昨日，同一笔账换个写入日重放落在同一
        条记录上（`record_id` 里的 `day` 由此变成**事件日**，与写入进程的时钟无关）。
        缺省回退账本注入的时钟（仅兼容旧调用方；runner 必须显式传事件时刻）。非法值 →
        ValueError（绝不拿写入日顶替）。

        `charge_identity`：账单**内容身份**（`billing_events` 的 `charge.identity`，不含
        金额、不含控制台序号）。给了就按它折合：同一笔账的每个金额版本各落一行（台账只能
        追加），聚合面按身份取**最大**值 —— 这正是「账单更正」的正确语义。不要拿
        `event_id`（带金额标签的台账键）当身份：那会把一次更正算成两笔钱。
        **归日由同身份的第一次落账决定**：账上已有同站同内容身份的行 ⇒ 沿用它的
        `day`/`ts`（金额更正仍是新行，但不换日）。请求 seam 的
        `settle_request(charge_ref=…)` 走同一条规则，所以两条写入路径跨北京零点重放不会
        让同一笔扣款在两个日账各占一次额度。

        带稳定身份（`charge_identity` / `request_id` / `reservation_id`）时按
        `(身份, 站, 金额, 北京日)` 幂等：重复导入同一笔账单零追加。三者都不给 → 每次调用
        都是一笔独立结算事件（无身份可去重，调用方负责让每笔账单只落一次）；此时
        `record_id` 带 pid + 单调纳秒 + 进程内序号，跨进程也不会撞车（撞了会被聚合面当成
        同一笔取 max = 漏记费用）。

        `request_id` 若是控制台序号形态（`station:charge:<序号>`）则**不作身份**：序号会
        随查询漂移。这种行仍如实计入，但会让 `state()["reconciliation"]` 报
        `unsafe_identities > 0`、`estimated_complete=False`，付费闸随之中止（除非它另外
        带着 `charge_identity`）。
        """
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
        """内容身份结算的**归日 + 幂等**（同一个 flock 内读同身份既有行）。

        为什么不能直接 `_append_unique`：同一笔扣款有两条写入路径——请求 seam 的
        `settle_request(charge_ref=…)` 与慢层 `charge_event` 导入（`settle(charge_identity=…)`），
        两边的时钟各自独立。各自按写入时刻归日时，同一笔账跨北京零点会被落进两个日账、
        各占一次额度（跨日双计）。这里统一「先到者定时日」：已有**同站同内容身份**的行 ⇒
        沿用它的 `day`/`ts`；金额更正仍是一条新记录（聚合按身份取 max，见
        `_settlement_groups`），只是不换日。要改日只能走离线更正
        （`append_settlement_resolution`），绝不靠重放悄悄重归。
        """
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

    # ---- 请求级行（写入点已撤除；既有行的生命周期与只读视图保留） ----

    def _request_reservation_record(self, request_uuid, route_id, station_id,
                                    provider_id, model, reserved_usd, *,
                                    ts=None, day=None, attempt: int = 1) -> dict:
        """请求预留行的**唯一**构造面（形状 + `record_id` 摘要真源）。

        身份 = (`request_uuid`, 站, 模型, 北京日, **尝试号**)。`request_uuid` 是**逻辑请求**
        身份（一次入站请求），尝试号记录它是该请求的第几次候选尝试——既有行必须能按同一
        摘要重算身份（`existing_request_ids` / `_cancel_evidence` / 结算按 `reservation_id`
        对回都读它），所以构造规则只此一处。

        请求级准入的写入点已按 2026-11-19 裁定删除：账本自己不再造新请求预留行；这里只给
        离线工具/测试构造**历史行**（`attempt == 1` 的摘要保持旧式，不掺尝试号，否则线上
        既有行会算不出同一身份）。
        """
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
        """只读：这些 `request_uuid` 里哪些**已有请求身份足迹**（供 ingest 对账去重）。

        默认口径 = **请求身份足迹**：请求预留/取消/事故三族的 `request_uuid`，以及结算行
        的 `request_id`（请求级结算与 route_event 结算都用它当请求身份写）。慢层 runner
        入账前必须调用它——请求 seam 已经按冷上限占过额度的流量，绝不能再按估算重复预留
        （同一笔钱两本账 = 预算虚高、闸门提前关闭）。

        **动作预留 `route_reservation.action_id` 默认不算**：那是慢层按 route_event/动作
        id 幂等的估算账，同一事件重放必须原样流进 `reserve_many`、由其 `record_id` 幂等
        记 `existing`；把它当请求足迹会让普通 action-kind 重放被预过滤误标成
        `request_owned`（归因错误，冻结契约见 tests/test_billing_guard_runner.py）。

        请求级准入写入点（原子放行 + 重复授权闸）已按 2026-11-19 裁定删除，因此这里
        只剩**去重**这一个问题；「能不能再授权派发」已不再是账本的职责。

        未知/空输入 → 空集（零猜测）。
        """
        wanted = {str(item).strip() for item in (request_uuids or []) if str(item).strip()}
        if not wanted:
            return set()
        rows, _errors, _exists = self._load()
        return self._existing_request_ids_from_rows(
            rows, wanted, include_action_reservations=include_action_reservations)

    def cancel_request(self, reservation_id: Any, request_uuid: Any, *,
                       ts: Any = None) -> dict:
        """证实**未派发**后释放请求预留的敞口（只追加 `request_cancel`，绝不改写预留）。

        「可证实未派发」= 预留存在、身份匹配、没有挂在它身上的结算、也还没被取消过。
        只要有任何一条结算（同 `reservation_id` 或同站同 `request_uuid`）能对上它，敞口就
        **不能**释放——那笔钱可能已经花了，账要留住。未知预留/身份不符 →
        `reservation_unknown`（不是「当成没发生」）。
        """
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
        """按**精确请求身份**结算一笔计费（敞口只由「最终关联扣款」或「取消」释放）。

        三条路，语义严格分开（计划 §4「Usage may annotate a reservation. Only a final
        correlated charge or provider-backed proof of zero charge may lower exposure」）：

        - **关联扣款**（`usage_usd` + `charge_ref`）= 站方最终计费：写一条
          `route_settlement`，`charge_identity = charge_ref`——与慢层账单导入
          (`settle(charge_identity=…)` / `a6api_billing_guard.charge_settlement_identity`)
          **同一稳定身份**，两条写入路径各写一次也折叠成一条（同身份同金额同日 ⇒ 同
          `record_id`，零追加；金额更正落新版本，聚合取最大）。金额越过预留下限 ⇒
          **同一批**追写 `request_incident`（纯审计行：扣款越界这条事实必须落账，崩溃
          不会留下「结算在、事故丢」的半个结论）。
        - **只有 usage、没有 charge_ref**（生产 seam 的 token 估价就是这种）⇒ 写一条
          `request_usage` **注记**：记下来、可审计，但**敞口一分不降**（返回
          `annotated=True` + `held_usd`）。估价可能漏掉峰时倍率/实际通道价/计费差异，
          提前降额等于让后续请求花掉尚未证实的额度。
        - **usage 缺失** ⇒ 不写任何记录、`held=True`（全额敞口保留）；若同时给了
          `charge_ref` 且账本里**已有**同一身份的最终扣款，则解析归并到那条金额
          （`resolved=True`，不重复写）。

        归日只看**关联扣款自身**的 `occurred_at`（可透传）；重放/更正**沿用第一次落账的
        日**，绝不因为写入时钟跨零点就把同一笔账算进两个日账。
        """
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
                # 结算与事故**同一批写**：崩溃/尾裁最多丢掉未完成的半行，绝不出现
                # 「结算已落账、事故还欠一条」的可放行窗口（准入侧另有结算重建兜底）。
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
        """某个北京日的**准入总额**视图（只读；口径见 `_admission_from_rows`）。

        与 `state()` 的区别是刻意的：这里是「还能再花多少」的加法口径（去重已结算 +
        未匹配在途敞口），`state()` 是「今天花了多少」的取大口径。判闸只能用前者。
        """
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

    # ---- 旧账更正（只追加；离线迁移专用） ----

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
        """把一条旧结算行绑到**唯一原始账单事件**的稳定身份上（只追加，绝不改写/删除）。

        唯一合法用途：旧行的 `request_id` 是控制台序号（`station:charge:<序号>`），迁移方
        在归档 `events-*.jsonl` 里找到了**唯一**对应 charge_event，于是把它的稳定身份
        （`request_id`，如 `station:charge:req:<id>:<amount>`）与**真实事件时刻**追加成一条
        更正记录。读者随后用这条记录代表那笔钱（旧行不再单独计入），序号 id 也就从
        「不安全身份」里消失。

        硬约束（缺一条都是猜测，调用方必须先证明唯一性再调）：
        - 必须给 `target_record_id`（要更正的旧行）+ `request_id` 或 `reservation_id`；
        - 必须给 `evidence_ref`（归档事件的文件/行或 event_id，可回溯）；
        - 身份**不许**是序号 id（拿序号去更正序号等于没更正，直接 ValueError）；
        - 金额/站点必须与旧行一致（调用方从旧行取，本方法不校验旧行是否存在）。
        幂等：同一 `(target, 身份, 金额, 北京日)` 重复追加零写入（迁移可反复跑）；同一
        target 的**不同**更正按文件顺序后者胜出（再更正一次 = 末尾再追加一条）。
        归日：显式 `day` > `occurred_at` 的北京日 > 账本注入时钟。
        """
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
        """只读：仍挂着**序号账单 id** 的结算行（离线更正/迁移的输入，不写不猜）。

        只报一种事实——`request_id` 形如 `station:charge:<序号>` 且**没有内容身份**
        （`charge_identity`）：控制台分页序号是位置值，换一次查询就变、还会撞车，因此这些
        行既不能可靠去重，也不能证明归属。已被 `append_settlement_resolution` 更正过的行
        不再出现（迁移可反复跑）。

        匿名结算（无任何身份）**不在此列**：它们每笔都如实计入，不存在错误销账/错误合并，
        只是无法去重——把它当「不安全」会平白停掉付费闸。
        """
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

    # ---- 预算视图 ----

    def state(
        self,
        limit_usd: Any = DEFAULT_LIMIT_USD,
        warn_usd: Any = DEFAULT_WARN_USD,
        day: str | None = None,
    ) -> dict:
        """某个北京日的预算视图（缺省=注入时钟的当天）。

        站级：`total_usd = max(settled_usd, estimated_unbilled_usd)`；总账单
        `total_usd` = Σ 站级 total。`warn`/`exhausted` 是 `>= 7.5`/`>= 10.0` 的
        达线判定（预算是**闸**，不是欺诈结论）。

        口径实现在模块级 `_state_from_rows`：`reserve_if_affordable` 要在**已持锁**的
        临界区里用同一份口径判预算，绝不能在这里再 flock 一次（flock 不可嵌套 → 自锁）。
        """
        return _state_from_rows(
            *self._load(),
            target=self._day() if day is None else _normalize_day(day),
            limit_usd=_usd(limit_usd, "limit_usd"),
            warn_usd=_usd(warn_usd, "warn_usd"),
        )

    # ---- 试探（未知目标的有限放行） ----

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
        """未知目标此刻还能不能做一次真实试探（同北京日、同 station/provider/model）。

        先判当日次数上限（硬停），再判失败冷却（最近一次失败起算）。绝不产生任何
        请求：只读本账本的 `canary_result`。
        """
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
        now: Any = None,
    ) -> dict:
        """在排他 flock 内裁掉超过 `keep_days` 个北京日的旧账本行，防 route_budget.jsonl 无界膨胀。

        安全不变量：
        - 保留最近 `keep_days` 个北京日（含当日，即 `day >= today - keep_days`）的全部行；
        - 保留全部请求级历史足迹（`KIND_REQUEST_KINDS`）以及仍被保留 `route_settlement_resolution`
          引用的目标 `route_settlement` 行；
        - 文件小于 `min_bytes` 或无可裁剪旧行时不重写磁盘；
        - 原子 `tmp(0600) + os.replace`，绝不破坏并发读或半行修复不变量。
        """
        if keep_days < 1:
            raise ValueError(f"keep_days 必须 >= 1：{keep_days!r}")
        if not self.path.exists():
            return {"compacted": False, "kept": 0, "dropped": 0, "reason": "missing"}
        try:
            size_before = self.path.stat().st_size
        except OSError:
            return {"compacted": False, "kept": 0, "dropped": 0, "reason": "stat_failed"}
        if min_bytes > 0 and size_before < min_bytes:
            return {"compacted": False, "kept": 0, "dropped": 0, "size_before": size_before,
                    "reason": "below_threshold"}
        today = datetime.date.fromisoformat(self._day(now))
        cutoff_day = (today - datetime.timedelta(days=keep_days)).isoformat()
        self.root.mkdir(parents=True, exist_ok=True)
        with file_lock(self._lock_path):
            try:
                size_before = self.path.stat().st_size
            except OSError:
                return {"compacted": False, "kept": 0, "dropped": 0, "reason": "missing"}
            if min_bytes > 0 and size_before < min_bytes:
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
            referenced_targets: set[str] = set()
            for _raw, rec in parsed:
                if rec is not None and rec["kind"] == KIND_RESOLUTION and _record_day(rec) >= cutoff_day:
                    tgt = rec.get("target_record_id")
                    if isinstance(tgt, str) and tgt:
                        referenced_targets.add(tgt)
            kept_lines: list[str] = []
            dropped = 0
            for raw, rec in parsed:
                if rec is None:
                    kept_lines.append(raw)
                    continue
                if (
                    _record_day(rec) >= cutoff_day
                    or rec["kind"] in KIND_REQUEST_KINDS
                    or rec["record_id"] in referenced_targets
                ):
                    kept_lines.append(raw)
                else:
                    dropped += 1
            if dropped == 0:
                return {"compacted": False, "kept": len(kept_lines), "dropped": 0,
                        "cutoff_day": cutoff_day, "size_before": size_before, "reason": "nothing_old"}
            payload = ("\n".join(kept_lines) + ("\n" if kept_lines else "")).encode("utf-8")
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
