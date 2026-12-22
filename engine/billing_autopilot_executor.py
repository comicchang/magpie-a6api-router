"""Billing autopilot L1/switch/overlay executor (split from billing_autopilot.py)."""
from __future__ import annotations

import datetime
import hashlib
import inspect
import json
import math
import os
import subprocess
import time
from pathlib import Path

from . import billing_adapters as adapters
from .a6api_measured_hits import MEASURED_HIT_MIN_EVENTS

from ._compat import resolve_cache_path
from .billing_autopilot_core import *  # noqa: F401,F403
from .billing_autopilot_core import (
    _channel_id,
    _eff_key,
    _proposed_pins,
    _dedupe_rebuild,
    _executable_kinds,
    _state_kind,
    _ranker,
    _num,
    _policy_number,
    _ts,
    _text,
    _station,
    _pick,
    _as_str_set,
    _unit_prices,
    _row_station,
    _event_usage,
    _event_total_input,
    _event_outcome,
    _conditional_hit,
    _station_alias_wires,
    _cache_pair,
    _cache_degradation_evidence,
    _cache_evidence_is_low,
    _cache_carrier,
    _cache_adjusted_hit,
    _profile,
    _cost_hit,
    _alias_index,
    _alias_wires,
    _quality_outcome,
    _percentile,
    _carrier_of,
    _provider_owner,
    _quality_identity,
    _market_rows,
    _market_row,
    _row_price_state,
    _market_price,
    _price_usable,
    _balance_state,
    _norm_denylist,
    _denylist,
    _market_unhealthy,
    _ranker_rows,
    _approved_pins,
    _channel_cache_slot,
    _channel_cache_hits,
    _channel_cache_missing,
    _channel_cache_measured,
    _norm_fallback,
    _layer_policy_keys,
    _raw_policy_block,
    _fallback_data,
    _primary_station,
    _verdict_station,
    _route_station,
    _model_block,
    _provider_models,
    _block_match,
    _block_serves,
    _station_decl,
    _provider_ids,
    _provider_of,
    _breaker_provider,
    _swap_provider,
    _models_on_station,
    _production_shape,
    _binding_gap,
    _binding_faces,
    _select_faces,
    _source_bound_faces,
    _provider_station,
    _registered_station,
    _source_bindings,
    _gate_context,
    _capabilities_declared,
    _capability,
    _capability_conflict,
    _relay_coverage,
    _target_state_blocked,
    _stability,
    _current_pins,
    _quality_rejection,
    _overlay_finding,
    _target_candidate,
    _rank_key,
    _guardrail,
    _beijing_day,
    _seconds_to_beijing_midnight,
    _station_free,
    _subscription_stations,
    _budget_view,
    _budget_gate,
    _intent,
    _urgent,
    _route_key,
    _target_of,
    _escalation_target,
    _diagnose,
    _has_active_allow_channel,
    _python_incident_routes,
    _ledger_switch,
    _ledger_overlay_managed,
    _circuit_entries,
    _circuit_expired,
    _global_applies,
    _circuit_matches,
    _refusal,
    _circuit_block,
    _evidence_digest,
    _guard,
    _cross_model_block,
    _proposal_only,
    _validate,
    _make_action,
    _current_cost,
    _channel_price,
    _pool_cost,
    _l1_pool_gate,
    _price_signal_uncomparable,
    _auto_ready,
)
from .billing_autopilot_planner import *  # noqa: F401,F403
from .billing_autopilot_planner import (
    _ranked_candidates,
    _choose_candidate,
    _choose_with_budget,
    _overlay_wire,
    _normalize_fallback_targets,
    _overlay_entry,
    _free_to_paid,
    _backup_authorized,
    _fallback_targets_for,
    _source_backup_row,
    _ranking_rows,
    _plan_optimization,
    _standby_candidate,
    _traffic_evidence,
    _overlay_slot_state,
    _overlay_self_target,
    _urgent_has_target,
    _overlay_publish_failure,
    _plan_model,
    _plan_global,
    _request_footprint_fields,
    _existing_request_ids,
    _selector_owned,
    _apply_selector_skip,
    _now_iso,
    _day_start_ts,
)



def _row_ts(rec) -> float | None:
    try:
        return float((rec or {}).get("ts"))
    except (TypeError, ValueError):
        return None


def _filter_since(rows, since_ts) -> list[dict]:
    """只留 ts >= since_ts 的行；无 ts 的旧格式行保留（不因缺字段静默丢账）。"""
    if since_ts is None:
        return rows
    cutoff = float(since_ts)
    out = []
    for rec in rows:
        ts = _row_ts(rec)
        if ts is None or ts >= cutoff:
            out.append(rec)
    return out


def read_journal(journal, *, since_ts=None,
                 tail_bytes: int = JOURNAL_TAIL_BYTES) -> list[dict]:
    """读 journal（list 直用 / Path 读 jsonl；缺失→[]；坏行跳过不报错）。

    Path 形态只读尾部 tail_bytes：截断首行丢弃，since_ts 再按时间窗过滤（无 ts 保留）。
    """
    if journal is None:
        return []
    if isinstance(journal, (list, tuple)):
        return _filter_since([r for r in journal if isinstance(r, dict)], since_ts)
    p = Path(journal)
    if not p.exists():
        return []
    limit = int(tail_bytes or 0)
    try:
        size = p.stat().st_size
        with p.open("rb") as fh:
            truncated = limit > 0 and size > limit
            if truncated:
                fh.seek(size - limit)
            data = fh.read()
    except OSError:
        return []
    text = data.decode("utf-8", errors="replace")
    if truncated:
        # 首行可能从字符/记录中间开始：丢弃（不完整物理尾 ≠ 坏行）
        text = text.split("\n", 1)[1] if "\n" in text else ""
    rows: list[dict] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict):
            rows.append(rec)
    return _filter_since(rows, since_ts)


def _trash_path(path: Path) -> bool:
    """把旧档移入系统废纸篓（删除红线：绝不 rm）；无可用命令 → False（档案留在原处）。"""
    import shutil
    for candidate in TRASH_COMMANDS:
        exe = candidate if os.path.isabs(candidate) else shutil.which(candidate)
        if not exe:
            continue
        try:
            proc = subprocess.run([exe, str(path)], capture_output=True, timeout=30,
                                  check=False)
        except (OSError, subprocess.SubprocessError):
            continue
        if proc.returncode == 0 and not path.exists():
            return True
    return False


def _rotate_journal(path: Path, *, now_ts: float | None = None) -> Path | None:
    """超过 JOURNAL_ROTATE_BYTES 的审计台账 → 改名日档（北京日）并送废纸篓。

    返回日档路径/None。轮转只动旧档，当前档继续追加；废纸篓不可用则留同目录，绝不硬删。
    """
    try:
        size = path.stat().st_size
    except OSError:
        return None
    if size <= JOURNAL_ROTATE_BYTES:
        return None
    stamp = float(now_ts if now_ts is not None else time.time())
    label = datetime.datetime.fromtimestamp(stamp, BEIJING_TZ).strftime("%Y-%m-%d")
    suffix = path.suffix or ".jsonl"
    archive = path.with_name("{0}-{1}{2}".format(path.stem, label, suffix))
    counter = 1
    while archive.exists():  # 同日二次轮转：加序号，不覆盖既有日档
        archive = path.with_name("{0}-{1}-{2}{3}".format(
            path.stem, label, counter, suffix))
        counter += 1
    try:
        os.replace(path, archive)
    except OSError:
        return None
    _trash_path(archive)
    return archive


def append_journal(journal, records) -> None:
    """append-only 写入（Path 追加一行一条；list 直接 extend，供测试/回放）。

    文件 0600（含模型/站/动作身份）；达阈值先轮转再追加（旧档送废纸篓，绝不 rm）。
    """
    if journal is None or not records:
        return
    if isinstance(journal, list):
        journal.extend(records)
        return
    p = Path(journal)
    p.parent.mkdir(parents=True, exist_ok=True)
    _rotate_journal(p)
    with p.open("a", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    try:
        os.chmod(p, 0o600)  # 已存在文件也要收紧（旧档可能是 0644）
    except OSError:
        pass


def _noise_path(journal):
    """噪声 ring 路径（actions.jsonl → actions-noise.jsonl）；list 形态 → None（只计数）。"""
    if journal is None or isinstance(journal, (list, tuple)):
        return None
    p = Path(journal)
    return p.with_name("{0}-noise{1}".format(p.stem, p.suffix or ".jsonl"))


def append_noise(journal, records) -> int:
    """非状态变更行（NOISE_ACTIONS）的轻量 ring：只留最近 NOISE_RING_MAX 行。

    绝不进 actions 审计台账（dry_run/skip 什么都没改）；返回写入/计数的行数。
    """
    rows = [r for r in records or [] if isinstance(r, dict)]
    if not rows:
        return 0
    path = _noise_path(journal)
    if path is None:
        return len(rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    try:
        if path.exists():
            lines = [ln for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    except OSError:
        lines = []
    lines.extend(json.dumps(r, ensure_ascii=False) for r in rows)
    lines = lines[-NOISE_RING_MAX:]
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)  # 噪声 ring 与审计台账同权限口径（actions*.jsonl = 0600）
    except OSError:
        pass
    os.replace(tmp, path)
    return len(rows)


def _deferred_identity(rec) -> tuple:
    """待人工行的去重身份：(kind, model, reason, evidence_cursor, status)。

    只取结论字段：时间/帧/前态/note 随轮次变化，不能进身份（否则台账被同值行刷成噪声）。
    """
    reason = _text(rec.get("reason"))
    if reason is None:
        reasons = rec.get("reasons") or []
        reason = ";".join(str(r) for r in reasons) or None
    cursor = _text(rec.get("evidence_cursor"))
    if cursor is None:
        refs = rec.get("evidence_refs") or []
        cursor = ";".join(str(r) for r in refs) or _text(rec.get("evidence_ref"))
    status = _text(rec.get("status")) or _text(rec.get("action")) or "deferred"
    return (rec.get("kind"), rec.get("model"), reason, cursor, status)


def _commit_journal(journal, rows) -> None:
    """执行结果落盘：状态变更行走审计台账，dry_run/skip 只进噪声 ring。"""
    state_rows: list[dict] = []
    noise_rows: list[dict] = []
    for rec in rows or []:
        if not isinstance(rec, dict):
            continue
        noisy = rec.get("action") in NOISE_ACTIONS and not rec.get("journal_state")
        (noise_rows if noisy else state_rows).append(rec)
    append_journal(journal, state_rows)
    append_noise(journal, noise_rows)


def _call_applier(applier, model, pins, prune):
    """调 applier 并归一返回（异常→ok=False + error，绝不向上炸）。

    透传 readback_ok（缺省 None=applier 用 ok 担保）：ok 但读回未通过不算 applied。
    """
    try:
        res = applier(model, list(pins), prune)
    except Exception as exc:  # noqa: BLE001 — 执行面兜底：任何异常落 journal 不中断
        return {"ok": False, "steps": [], "error": f"{type(exc).__name__}: {exc}"}
    if not isinstance(res, dict):
        return {"ok": False, "steps": [], "error": f"applier 返回非 dict: {res!r}"}
    readback = res.get("readback_ok")
    return {
        "ok": bool(res.get("ok")),
        "readback_ok": None if readback is None else bool(readback),
        "steps": list(res.get("steps") or []),
        "error": res.get("error"),
        # 写入计数：0 = 已在容许范围内（零写请求）→ 收敛而非执行，见 execute_l1。
        "writes": res.get("writes"),
        # lazy hold（冷却/证据过期/门槛不可派生）与判读说明必须透传：否则 held 会被
        # 误判成「已收敛」，读回失败也会因为没有 writes 键而被当成零写入。
        "held": bool(res.get("held")),
        "note": res.get("note"),
    }


def _read_current(current_pins, model):
    if current_pins is None:
        return None
    try:
        pins = current_pins(model)
    except Exception:  # noqa: BLE001 — 读当前态失败=未知，不阻断（幂等判定跳过）
        return None
    if pins is None:
        return None
    out = []
    for c in pins:
        cid = _channel_id(c)
        if cid is not None:
            out.append(cid)
    return sorted(out)


def execute_l1(actions, applier, journal, dry_run=False,
               current_pins=None, now=None, prune=True, verdicts=None):
    """执行 L1 计划；返回逐条结果行（同时 append 进 journal）。

    actions 可为 plan_l1 输出、l1 列表或 gate 输出（只认 L1_KINDS，其余降级 deferred）。
    只有状态变更行进审计台账；dry_run 与 skip 只落 actions-noise.jsonl。
    budget 已删除：L1 不设每日动作额度，历史 journal 只用于幂等/去重判定。
    verdicts 在场时成功动作交 billing_guard.record_switch_applied（单写者）。
    结果行 action ∈ {apply, dry_run, skip, deferred, revert}。
    """
    seq = _plan_sequence(actions)
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    at = _now_iso(now)

    hist = read_journal(journal, since_ts=now_ts - JOURNAL_LOOKBACK_S)
    # 待人工行去重域（§5）：journal 历史（尾部窗口）+ 本轮已产出的行。同一条 defer 结论
    # 只落一次；之后的重算只进噪声 ring（skip 不进审计台账），台账不再被同值行刷大。
    seen_deferred = {_deferred_identity(row) for row in hist
                     if isinstance(row, dict) and row.get("action") == "deferred"}

    out: list[dict] = []

    def _defer(rec) -> None:
        """落一条 deferred 行（同身份只落一次；重复 → skip + 说明，进噪声 ring）。"""
        ident = _deferred_identity(rec)
        if ident in seen_deferred:
            rec["action"] = "skip"
            rec["note"] = ("duplicate_deferred：同 (kind,model,reason,cursor) 的待人工行"
                           "已入账（同值只落一次）")
            out.append(rec)
            return
        seen_deferred.add(ident)
        out.append(rec)

    for act in seq:
        if not isinstance(act, dict):
            continue
        kind = act.get("kind")
        model = act.get("model")
        base = {
            "at": at,
            "ts": now_ts,
            "frame": act.get("frame"),
            "kind": kind,
            "model": model,
            "channel": act.get("channel"),
            "reason": act.get("reason"),
            "evidence_cursor": act.get("evidence_cursor"),
            # 执行身份（§3.4/§4.4）：成功行要能被台账 join 回源路由（观察面按
            # station/provider/model 归 route_key），也与 policy_revision 一起决定
            # action_id 的复算一致性。旧 plan_l1 行这些字段缺省为 None（身份不可证）。
            "action_id": act.get("action_id"),
            "station_id": _station(act.get("station_id")),
            "provider_id": _text(act.get("provider_id")),
            "supplier_id": act.get("supplier_id"),
            "channel_ids": list(act.get("channel_ids") or act.get("pins") or []),
            "policy_revision": act.get("policy_revision"),
            "target": act.get("target"),
            "pins_before": None,
            "pins_after": None,
            "ok": True,
            "steps": [],
            "error": None,
            "requires_human_confirm": bool(act.get("requires_human_confirm")),
        }
        rec = dict(base)
        rec["note"] = act.get("note")
        if kind not in L1_KINDS or model is None:
            rec["action"] = "deferred"
            rec["requires_human_confirm"] = True
            rec["kind"] = kind or rec["kind"]
            _defer(rec)
            continue

        if kind == "disable_channel":
            # 站方 disable API 未接线：只产 journal 待人工行，绝不调用 applier。
            rec["action"] = "deferred"
            rec["requires_human_confirm"] = True
            rec["note"] = act.get("note") or (
                "站方 disable API 未接线：待人工在控制台禁用渠道 {0}".format(
                    act.get("channel")))
            rec["reason"] = act.get("reason")
            rec["evidence_ref"] = act.get("evidence_ref")
            _defer(rec)
            continue

        # ---- rebuild_pool ----
        model = str(model)
        pins_after = [c for c in (_channel_id(x) for x in (act.get("pins") or []))
                      if c is not None]
        rec["pins_after"] = pins_after
        rec["reasons"] = list(act.get("reasons") or ([act["reason"]] if act.get("reason") else []))
        rec["evidence_refs"] = list(act.get("evidence_refs")
                                    or ([act["evidence_ref"]] if act.get("evidence_ref") else []))
        if not pins_after:
            rec["action"] = "deferred"
            rec["ok"] = False
            rec["requires_human_confirm"] = True
            rec["note"] = act.get("note") or "NO_CANDIDATE：空 pin 提案，禁自动重建空池"
            _defer(rec)
            continue

        current = _read_current(current_pins, model)
        rec["pins_before"] = current

        # 幂等：目标集==当前集 → skip（不消耗预算、不调 applier）
        if current is not None and sorted(pins_after) == current:
            rec["action"] = "skip"
            rec["note"] = "idempotent：目标 pin 集与当前集一致"
            out.append(rec)
            continue

        if dry_run:
            rec["action"] = "dry_run"
            rec["note"] = "dry_run：未调用 applier（预算已按当日用量核验通过）"
            out.append(rec)
            continue

        # 控制写入前先落 durable attempt：进程在 PUT 生效后被超时/崩溃杀掉时，这次
        # 真实尝试与前态仍留账（否则下一轮预算为 0，部分修改也无法从台账恢复）。
        attempt = dict(rec)
        attempt["action"] = "l1_attempt"
        attempt["phase"] = "start"
        append_journal(journal, [attempt])
        res = _call_applier(applier, model, pins_after, prune)
        # 零写入 = 已收敛（applier 只执行 reconcile 出来的动作，没动作就一个写请求都不发）：
        # 不占当日预算、不进 applied 台账。否则「每天一次空写」会把真正需要的收紧挡到
        # 北京日零点（per-model daily cap），24h 证据窗也被空动作占用。
        writes = res.get("writes")
        # 只有「成功且零写」才是收敛；held（lazy hold）与失败都必须保留分类——
        # 把 ok=False 的读回失败记成 converged_noop 会让真故障静默消失。
        if res.get("held"):
            rec["action"] = "skip"
            rec["ok"] = True
            rec["applied"] = False
            rec["writes"] = 0
            rec["held"] = True
            rec["note"] = res.get("note") or "lazy hold：本轮按容许范围不写平台"
            rec["journal_state"] = True
            out.append(rec)
            continue
        if res.get("ok") is True and not res.get("held") and writes == 0:
            rec["action"] = "skip"
            rec["ok"] = True
            rec["applied"] = False
            rec["writes"] = 0
            rec["note"] = "converged_noop：池策略已在容许范围内，零写请求（不占预算、不入台账）"
            # 必须落审计台账：它要结算先行的 l1_attempt 行，否则那条孤儿 attempt
            # 会被预算面当成一次真实执行（吃掉 per-model 日额度）。
            rec["journal_state"] = True
            out.append(rec)
            continue
        rec["action"] = "apply"
        rec["ok"] = bool(res["ok"])
        rec["readback_ok"] = res.get("readback_ok")
        rec["applied"] = bool(res["ok"]) and rec["readback_ok"] is not False
        rec["steps"] = res["steps"]
        rec["error"] = res["error"]
        if not res["ok"]:
            rec["requires_human_confirm"] = True
            if current:
                rec["revert"] = {"model": model, "pins": sorted(current),
                                 "how": "billing_autopilot.revert(entry, applier)"}
                rec["note"] = ("执行失败：前态 pin 集 {0} 已记入 pins_before，"
                               "可用 revert() 回滚（同样走 applier + 读回）").format(sorted(current))
            else:
                rec["note"] = ("执行失败且前态 pin 集未知（current_pins 未注入）："
                               "须人工核对，无法自动回滚")
        elif rec["applied"]:
            # 成功（apply 且读回通过）→ 执行台账（单写者）。失败/skip/dry_run/deferred
            # 一律不入账：台账只收真实生效的动作，否则观察面会对着没发生的切换等证据。
            missing = _record_l1_applied(verdicts, act, rec, now_ts)
            if missing:
                rec["switches_not_recorded"] = missing
        else:
            rec["note"] = "apply 返回 ok 但读回未通过（readback_ok=False）：不算 applied"
            rec["requires_human_confirm"] = True
        out.append(rec)

    _commit_journal(journal, out)
    return out


def revert(entry, applier, journal=None, prune=True, now=None):
    """按 journal 记录的前态 pin 集回滚（走同一 applier，读回由 applier 断言）。

    pins_before 为空/缺失 → 拒绝（ok=False 行，绝不猜一个集合写下去）；不占自动预算。
    """
    entry = entry or {}
    model = entry.get("model")
    pins = entry.get("pins_before")
    if pins is None:
        pins = (entry.get("revert") or {}).get("pins")
    pins_int = [c for c in (_channel_id(x) for x in (pins or [])) if c is not None]
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    rec = {
        "at": _now_iso(now),
        "ts": now_ts,
        "frame": entry.get("frame"),
        "action": "revert",
        "kind": entry.get("kind"),
        "model": model,
        "channel": entry.get("channel"),
        "pins_before": None,
        "pins_after": pins_int,
        "ok": True,
        "steps": [],
        "error": None,
        "requires_human_confirm": False,
        "note": None,
    }
    if model is None or not pins_int:
        rec["ok"] = False
        rec["requires_human_confirm"] = True
        rec["error"] = "pins_before 缺失/为空：无前态可回滚（须人工核对）"
        append_journal(journal, [rec])
        return rec
    res = _call_applier(applier, str(model), pins_int, prune)
    rec["ok"] = bool(res["ok"])
    rec["steps"] = res["steps"]
    rec["error"] = res["error"]
    if not res["ok"]:
        rec["requires_human_confirm"] = True
        rec["note"] = "回滚失败：人工核对 live pin 集（前态 {0}）".format(pins_int)
    append_journal(journal, [rec])
    return rec


# L2/L4（station_swap/breaker）执行面：与 L1 同构的预算闸/幂等/
# 回滚/审计，只是执行器换成 switch_fn（生产 = billing_switch.make_switch_fn，
# 零网络：电路/热 overlay）。决策面仍是 gate（本模块不产判据）。

# switch 下放面（自动执行）；其余 kind 一律原样进 journal 待人工
SWITCH_KINDS = ("station_swap", "breaker")

# 热 overlay 面（契约 §3.3）：`surface="hot_route"` 的动作改的是 hot-route.json（relay 请求
# seam），不是模板/电路。journal 用**独立的动作名**记录真实尝试与生效（审计能分辨
# 「改模板」与「改热路由」），但预算/去重/成功冷却与模板面**共用同一本账**——读取侧
# 必须同时认旧名与新名，否则升级瞬间所有在途冷却/预算事实都会失明。
OVERLAY_SURFACE_NAME = "hot_route"  # 与 billing_switch.OVERLAY_SURFACE 同值（不 import 防循环）
SWITCH_ATTEMPT_ACTIONS = ("switch_attempt", "route_overlay_attempt")
SWITCH_APPLIED_ACTIONS = ("apply_switch", "route_overlay_applied")
# 续租阈值（占 TTL 比例）：现存条目剩余寿命 ≤ ttl×ratio 才重新发布。否则只 skip——
# 每个 tick 都重发只会让 revision 空转；契约 §3.2 的有效期本意是「窗口可续」，不是
# 「一次买断 24h」，而成功冷却说的是「同一条源路由今日已成功切换过」（§3.5）。
OVERLAY_RENEW_RATIO = 0.5
# 续租身份字段 = **逻辑目标**（源 carrier/model/role + 目标站/provider/模型）。
# `target_wire` 刻意不进身份：发布面会把 wire 解析改写（seg/模型名 → manifest `def.id`），
# 拿它比身份会把「同一条续租」误判成「目标被换掉」，于是白丢一次续租、TTL 一过就裸奔。
OVERLAY_IDENTITY_FIELDS = ("carrier", "source_model", "role", "target_station",
                           "target_provider", "target_model")


def _overlay_identity(entry) -> tuple | None:
    """overlay 条目 → 续租身份元组；任一字段缺失/非对象 → None（不可识别，不猜）。

    备份目标进身份：只换备份时身份不变会被判 active → skip，变化永远发不出去。
    """
    if not isinstance(entry, dict):
        return None
    values = []
    for name in OVERLAY_IDENTITY_FIELDS:
        text = _text(entry.get(name))
        if text is None:
            return None
        values.append(text)
    ident = tuple(values)
    backups = entry.get("fallback_targets")
    if isinstance(backups, (list, tuple)) and backups:
        parts = []
        for row in backups:
            if not isinstance(row, dict):
                continue
            parts.append("/".join(_text(row.get(name)) or "" for name in
                                  FALLBACK_TARGET_FIELDS))
        if parts:
            ident = ident + ("\x1f".join(parts),)
    return ident


def _overlay_identities_of(entries) -> tuple:
    """条目列表 → 身份元组（顺序保留、跳过不可识别的条目）。"""
    out = []
    for entry in entries or []:
        ident = _overlay_identity(entry)
        if ident is not None:
            out.append(ident)
    return tuple(out)


def _row_overlay_entries(rec) -> list[dict]:
    """journal/动作行 → 热 overlay 条目列表（非 hot_route 面 / 缺 spec → 空列表）。

    只从 spec 与行自身的 overlay_entries 读，绝不从 model/target 反推。
    """
    if not isinstance(rec, dict):
        return []
    spec = rec.get("spec") if isinstance(rec.get("spec"), dict) else {}
    raw = spec.get("overlay_entries")
    if not isinstance(raw, list):
        raw = rec.get("overlay_entries")
    if not isinstance(raw, list):
        return []
    return [dict(entry) for entry in raw if isinstance(entry, dict)]


def _inert_overlay_liveness() -> dict:
    """零 IO 的存活性空快照（resolved=False = 存活性未知，按普通闸处理）。

    普通 tick 绝不探真实状态目录，也不因为「没读」就宣称「没有 overlay」。
    """
    return {"resolved": False, "present": False, "readable": False, "error": None,
            "path": None, "entries": [], "identities": {}}

def _overlay_liveness(state_dir, *, now) -> dict:
    """state_dir 下 hot-route.json 的存活快照（续租/冷却豁免的唯一真源，只读）。

    → {resolved, present, readable, error, path, entries, identities}。
    resolved=False 未知按普通闸；present 但不可读 → 显式 deferred；present=False = 已知空集。
    """
    out = {"resolved": False, "present": False, "readable": False, "error": None,
           "path": None, "entries": [], "identities": {}}
    if state_dir is None:
        return out
    from . import hot_route

    loaded = hot_route.load(state_dir)
    out["resolved"] = True
    out["path"] = loaded.get("path")
    out["present"] = bool(out["path"]) and Path(str(out["path"])).exists()
    out["readable"] = bool(loaded.get("ok"))
    out["error"] = None if out["readable"] else loaded.get("error")
    if not out["readable"]:
        return out
    entries = hot_route.active_entries(loaded.get("doc"), now=now)
    identities = {}
    for entry in entries:
        ident = _overlay_identity(entry)
        if ident is not None:
            identities[ident] = entry
    out["entries"] = entries
    out["identities"] = identities
    return out


def _overlay_publish_history(rows) -> dict:
    """journal → 每个 overlay 身份的发布台账 {identity: info}。

    action_id/ts 记最近一次证实发布（续租幂等键）；last_* 记最近一次真实事件结论——续租
    豁免只认它，昨天的成功不能给今天的失败永久免账。同刻完成行胜出，同形态取保守。
    """
    out: dict = {}
    for rec in rows or []:
        if not isinstance(rec, dict):
            continue
        action = rec.get("action")
        if action not in SWITCH_ATTEMPT_ACTIONS and action not in SWITCH_APPLIED_ACTIONS:
            continue
        entries = _row_overlay_entries(rec)
        if not entries:
            continue
        ts = _row_ts(rec)
        if ts is None:
            continue
        completed = action in SWITCH_APPLIED_ACTIONS
        applied = rec.get("applied")
        if applied is None:
            applied = (not completed) and bool(rec.get("ok"))
        # 证实成功＝完成行 ∧ ok ∧ applied（readback 已由执行器并入 applied）
        proven = bool(completed and rec.get("ok") and applied)
        rank = (ts, 1 if completed else 0)
        for ident in _overlay_identities_of(entries):
            info = out.get(ident)
            if info is None:
                info = out[ident] = {
                    "action_id": None, "ts": None, "kind": rec.get("kind"),
                    "key": _switch_key(rec.get("kind"), rec.get("model"),
                                       rec.get("station_id"), rec.get("supplier"),
                                       rec.get("scope")),
                    "last_ts": None, "last_completed": False,
                    "last_applied": False, "last_action": None}
            if proven and (info["ts"] is None or ts >= float(info["ts"])):
                info["action_id"] = _text(rec.get("action_id"))
                info["ts"] = ts
            last_rank = ((float(info["last_ts"]), 1 if info["last_completed"] else 0)
                         if info["last_ts"] is not None else None)
            if last_rank is None or rank > last_rank or (
                    rank == last_rank and info["last_applied"] and not proven):
                info.update({"last_ts": ts, "last_completed": completed,
                             "last_applied": proven, "last_action": action})
    return out


def _overlay_window(entry) -> float | None:
    """条目自身窗口时长（秒）：`expires_at - opened_at`；缺失/非法 → None。"""
    try:
        from . import hot_route

        opened = hot_route.parse_iso(entry.get("opened_at"))
        expires = hot_route.parse_iso(entry.get("expires_at"))
    except Exception:  # noqa: BLE001 — 坏条目不能炸执行面（调用方会按 unknown 处理）
        return None
    if opened is None or expires is None:
        return None
    return (expires - opened).total_seconds()


def _overlay_action_state(act, live, *, now_ts, history=None) -> dict:
    """热 overlay 动作执行前的存活性判定（只读；零请求、零写入、零状态变更）。

    TTL(1800s) 与成功冷却(86400s) 之间的桥：把「已成功」当「还在生效」会把服务钉死。
    state ∈ active/renewal/republish/changed_target/unreadable/unknown；carried_action_id
    是上次证实发布的 action_id（续租幂等键，找不到就照常走 cap 检查）。
    """
    report = {"path": live.get("path"), "resolved": bool(live.get("resolved")),
              "present": bool(live.get("present")),
              "readable": bool(live.get("readable")), "error": live.get("error"),
              "active_entries": len(live.get("entries") or [])}
    planned = []
    for entry in _row_overlay_entries(act):
        ident = _overlay_identity(entry)
        if ident is None:
            return {"state": "unknown", "carried_action_id": None, "report": report,
                    "identities": (),
                    "note": "overlay_entry_unidentifiable：条目字段不全，按普通闸处理"}
        planned.append((ident, entry))
    if not planned:
        return {"state": "unknown", "carried_action_id": None, "report": report,
                "identities": (),
                "note": "overlay_entries_missing：动作声明了 hot_route 面却没有条目"}
    idents = tuple(ident for ident, _entry in planned)
    if not live.get("resolved"):
        return {"state": "unknown", "carried_action_id": None, "report": report,
                "identities": idents,
                "note": "overlay_state_unresolved：状态目录解析不出，按普通闸处理"}
    if live.get("present") and not live.get("readable"):
        return {"state": "unreadable", "carried_action_id": None, "report": report,
                "identities": idents,
                "note": ("overlay_state_unreadable：{0} 不可读（{1}）→ 显式 deferred，"
                         "不猜存活性、不写任何路由状态").format(
                             live.get("path"), live.get("error"))}
    current = live.get("identities") or {}
    by_key = {}
    for ident in current:
        by_key[ident[:3]] = ident
    changed = [ident for ident in idents
               if ident[:3] in by_key and by_key[ident[:3]] != ident]
    if changed:
        return {"state": "changed_target", "carried_action_id": None, "report": report,
                "identities": idents,
                "note": ("overlay_target_changed：{0} 上现存条目指向别的目标（{1}），"
                         "本次发布走普通闸").format(
                             "/".join(changed[0][:3]), "/".join(by_key[changed[0][:3]][3:]))}
    live_entries = [current[ident] for ident in idents if ident in current]
    window = None
    for ident, entry in planned:
        window = _overlay_window(entry)
        break
    slack = max(60.0, (window or 0.0) * OVERLAY_RENEW_RATIO)
    if len(live_entries) == len(idents):
        try:
            from . import hot_route

            remaining = []
            planned_expiry = []
            for ident in idents:
                expires = hot_route.parse_iso(current[ident].get("expires_at"))
                if expires is None:
                    return {"state": "unknown", "carried_action_id": None,
                            "report": report, "identities": idents,
                            "note": "overlay_state_invalid：现存条目 expires_at 非法"}
                remaining.append(expires.timestamp() - float(now_ts))
            for _ident, entry in planned:
                expires = hot_route.parse_iso(entry.get("expires_at"))
                if expires is None:
                    return {"state": "unknown", "carried_action_id": None,
                            "report": report, "identities": idents,
                            "note": "overlay_plan_invalid：计划条目 expires_at 非法"}
                planned_expiry.append(expires.timestamp())
        except Exception as exc:  # noqa: BLE001 — 时间字段异常不能炸执行面
            return {"state": "unknown", "carried_action_id": None, "report": report,
                    "identities": idents,
                    "note": "overlay_state_invalid：{0}: {1}".format(
                        type(exc).__name__, exc)}
        left = min(remaining)
        live_until = min(float(hot_route.parse_iso(current[ident].get("expires_at"))
                               .timestamp()) for ident in idents)
        report["remaining_s"] = int(left)
        if left > slack:
            return {"state": "active", "carried_action_id": None, "report": report,
                    "identities": idents,
                    "note": "overlay_active：现存条目仍有效（剩余 {0}s）".format(int(left))}
        if min(planned_expiry) <= live_until:
            # 计划窗口不比现存更长（时钟回拨/旧计划重放）：发布只会缩短保护，不做。
            return {"state": "active", "carried_action_id": None, "report": report,
                    "identities": idents,
                    "note": ("overlay_renewal_not_extending：计划窗口不比现存更长"
                             "（剩余 {0}s），不发布").format(int(left))}
        carried = _carried_overlay_action_id(idents, history)
        return {"state": "renewal", "carried_action_id": carried, "report": report,
                "identities": idents,
                "note": "overlay_renewal：同一目标换新窗口（剩余 {0}s ≤ {1:.0f}s）".format(
                    int(left), slack)}
    carried = _carried_overlay_action_id(idents, history)
    return {"state": "republish", "carried_action_id": carried, "report": report,
            "identities": idents,
            "note": ("overlay_republish：该身份当前没有生效条目（{0}）→ 立即重发").format(
                "被删除/从未发布" if not live.get("present") else "已过期或未在档")}


def _carried_overlay_action_id(idents, history) -> str | None:
    """同一批身份上次证实发布用的 action_id（全部一致才复用；否则 None=照常过 cap）。"""
    table = history if isinstance(history, dict) else {}
    found = set()
    for ident in idents or ():
        info = table.get(ident)
        if not isinstance(info, dict):
            return None
        action_id = _text(info.get("action_id"))
        if action_id is None:
            return None
        found.add(action_id)
    if len(found) == 1:
        return next(iter(found))
    return None


def _overlay_renewal_proven(idents, history) -> bool:
    """续租豁免前提：每个条目身份的最近一次真实事件都是证实成功的完成行。

    只用 journal 既有事实；失败/未收尾后的重发必须回普通冷却/预算闸。
    """
    table = history if isinstance(history, dict) else {}
    if not idents:
        return False
    for ident in idents:
        info = table.get(ident)
        if not isinstance(info, dict):
            return False
        if not (info.get("last_completed") and info.get("last_applied")):
            return False
    return True


def _switch_key(kind, model, station, supplier, scope) -> str:
    """预算计账键：站点类动作按源路由（站+模型）计，模型类按模型计。

    station 优先；supplier 仅作旧 journal 行兼容回退（否则不同站同模型会坍缩）。
    """
    owner = _station(station) or _station(supplier)
    if kind == "station_swap":
        # 预算/冷却按**源路由**（站+模型）计：同站多模型各自 1 次/日，绝不坍缩成
        # `station_swap:global` 让两条路由共享一个额度（复核 P1）。
        if model and owner:
            return "route:{0}:{1}".format(owner, model)
        if owner:
            return "station:{0}".format(owner)
        return "{0}:global".format(kind)
    if kind == "breaker" and str(scope or "") == "station":
        return "station:{0}".format(owner) if owner else "{0}:global".format(kind)
    if model:
        return "model:{0}".format(model)
    return "{0}:{1}".format(kind, scope or "global")


def _switch_attempts(journal, now_ts: float) -> dict:
    """journal → 当日 attempt 台账（去重到「一次真实控制尝试」）。

    attempt 行与结果行按 identity 归并成一个槽；结论只以完成结果行为准（乱序不覆盖）。
    no_change（changed=false ∧ ok）从台账剔除；dry_run/skip/deferred/revert_switch 不计。
    """
    day_start = _day_start_ts(now_ts)
    out: dict = {}
    for rec in journal or []:
        if not isinstance(rec, dict):
            continue
        action = rec.get("action")
        if action not in SWITCH_ATTEMPT_ACTIONS and action not in SWITCH_APPLIED_ACTIONS:
            continue
        attempt_row = action in SWITCH_ATTEMPT_ACTIONS
        ts = _row_ts(rec)
        if ts is None or ts < day_start:
            continue
        key = _switch_key(rec.get("kind"), rec.get("model"),
                          rec.get("station_id"), rec.get("supplier"), rec.get("scope"))
        ident = _text(rec.get("action_id"))
        # 去重到「一次真实控制尝试」：同一 action 的 attempt 先行行与结果行 ts 相同，
        # 同路由不同时刻的重试各记一行（仅供审计，不再有任何额度判定）。
        dedupe = (("id", ident) if ident else ("kind", rec.get("kind"))) + (key, ts)
        applied = rec.get("applied")
        if applied is None:
            applied = (not attempt_row) and bool(rec.get("ok"))
        slot = {"key": key, "kind": rec.get("kind"), "ts": ts,
                # 站身份用于把审计行收窄到同一条路由；`model` 保留供观察面 join。
                "model": _text(rec.get("model")),
                "station_id": _station(rec.get("station_id")),
                "provider_id": _text(rec.get("provider_id")),
                "changed": rec.get("changed"), "ok": rec.get("ok"),
                # 热 overlay 面：条目是存活判定的身份来源；`renewal_of` 存在表示这是
                # 同一目标的有效期延长（付费账本复用 action_id，不新增额度概念）。
                "overlay_entries": _row_overlay_entries(rec),
                "completed": not attempt_row,
                "renewal_of": _text(rec.get("renewal_of")),
                "renewal": bool(_text(rec.get("renewal_of"))),
                "applied": bool(applied), "identity": dedupe}
        if dedupe not in out:
            out[dedupe] = slot
        elif attempt_row and out[dedupe].get("completed"):
            # 完成行已先到（乱序/tail 窗口）：attempt 行只是「开始」，绝不覆盖结果事实
            # （`ok`/`applied`/`changed` 以完成行为准）；只补它带来的身份字段。
            if slot["overlay_entries"] and not out[dedupe]["overlay_entries"]:
                out[dedupe]["overlay_entries"] = slot["overlay_entries"]
            if slot["renewal_of"]:
                out[dedupe]["renewal_of"] = slot["renewal_of"]
                out[dedupe]["renewal"] = True
        elif attempt_row:
            out[dedupe] = slot
        else:
            out[dedupe]["applied"] = out[dedupe]["applied"] or bool(applied)
            # 结果行是判定依据：no_change/读回结论以它为准（attempt 行只有身份）
            for field in ("changed", "ok"):
                if slot.get(field) is not None:
                    out[dedupe][field] = slot[field]
            if slot["overlay_entries"]:
                out[dedupe]["overlay_entries"] = slot["overlay_entries"]
            if slot["renewal_of"]:
                out[dedupe]["renewal_of"] = slot["renewal_of"]
                out[dedupe]["renewal"] = True
            out[dedupe]["completed"] = True
    # 结果行明确 changed=false 且成功 → no_change：不是一次变更尝试，不占普通预算、
    # 不进成功冷却（崩溃只剩 attempt 行时 changed 未知 → 保守计数）。
    return {ident: slot for ident, slot in out.items()
            if not (slot.get("changed") is False and slot.get("ok") is True)}


def _breaker_identity(rec) -> str:
    """电路发布闸的稳定身份：scope|station|provider|model|reason。

    evidence_cursor 只进证据不进身份：否则新证据会把失败计数清零，退避永远停在第一级。
    """
    return "|".join((
        _text(rec.get("scope")) or "global",
        _text(rec.get("station_id")) or "*",
        _text(rec.get("provider_id")) or "*",
        _text(rec.get("model")) or "*",
        _text(rec.get("reason")) or "*",
    ))


def _breaker_revision(rec) -> str:
    """发布闸的 revision 键：有 action_id 用它；缺（原生/旧行）退回稳定身份。

    revision 决定「同一份证据只发布一次」，稳定身份决定失败退避跨 cursor 累加。
    """
    return _text(rec.get("action_id")) or "ident:{0}".format(_breaker_identity(rec))


def _breaker_history(journal, now_ts: float = 0) -> dict:
    """电路发布台账（结果行权威），两套互不干扰的键。

    published：revision → 最近发布时间（同一 revision 只发布一次）；failures：稳定身份 →
    {failures, last_failure}（退避 1h→4h→24h 跨 cursor 累加，成功即清零）。now_ts 仅保签名。
    """
    hist: dict = {"published": {}, "failures": {}}
    for rec in journal or []:
        if not isinstance(rec, dict) or rec.get("action") != "apply_switch":
            continue
        if rec.get("kind") != "breaker":
            continue
        ident = _breaker_identity(rec)
        applied = rec.get("applied")
        if applied is None:
            applied = bool(rec.get("ok"))
        if applied:
            revision = _breaker_revision(rec)
            hist["published"][revision] = max(
                hist["published"].get(revision, 0.0), _row_ts(rec) or 0.0)
            hist["failures"].pop(ident, None)
        else:
            slot = hist["failures"].setdefault(
                ident, {"failures": 0, "last_failure": None})
            slot["failures"] = int(slot.get("failures") or 0) + 1
            slot["last_failure"] = _row_ts(rec)
    return hist


def _circuit_gate(hist, revision, ident, now_ts: float) -> str | None:
    """breaker 发布闸：同一 revision 只发布一次；失败退避 1h→4h→24h（按稳定身份）。"""
    hist = hist if isinstance(hist, dict) else {}
    key = revision or "ident:{0}".format(ident)
    if key in (hist.get("published") or {}):
        return "circuit_already_published"
    slot = (hist.get("failures") or {}).get(ident)
    if not isinstance(slot, dict):
        return None
    failures = int(slot.get("failures") or 0)
    last = slot.get("last_failure")
    if failures and last is not None:
        delay = CIRCUIT_BACKOFF_S[min(failures, len(CIRCUIT_BACKOFF_S)) - 1]
        if now_ts - last < delay:
            return "circuit_backoff"
    return None


def _record_switch_applied(verdicts, rec, now_ts: float) -> str | None:
    """把「已 apply 且读回通过」的 switch 交给 billing_guard（台账单写者）。

    返回 None=无需/已记账，否则返回未记账原因。绝不本地复制台账。
    verdicts is None = runner 自己记账（正常形态），不写 switches_not_recorded。
    """
    if verdicts is None:
        return None
    bg = _guard()
    fn = getattr(bg, "record_switch_applied", None)
    if fn is None:
        return "record_switch_applied_not_available"
    try:
        params = inspect.signature(fn).parameters
        kwargs = {}
        if "applied_at" in params:
            kwargs["applied_at"] = int(now_ts)
        if "evidence_cursor" in params:
            kwargs["evidence_cursor"] = _text(rec.get("evidence_cursor")) or ""
        fn(verdicts, rec, **kwargs)
    except Exception as exc:  # noqa: BLE001 — 记账失败不撤销已生效的切换，但必须外显
        return "{0}: {1}".format(type(exc).__name__, exc)
    return None


def _record_l1_applied(verdicts, action, rec, now_ts: float) -> str | None:
    """L1 成功（apply 且读回通过）→ guard 执行台账（switches 单写者）。

    转交规划动作本身（action_id 与 journal 同源）。rebuild_pool 不改站/块，故记账后补
    source 与 pins、target 保持 None（绝不伪造切换目的地）。旧行身份不可证 → 不记账。
    """
    if verdicts is None:
        return None
    if not (action.get("action_id") and action.get("station_id")
            and action.get("evidence_cursor")):
        return "l1_identity_unproven"
    bg = _guard()
    fn = getattr(bg, "record_switch_applied", None)
    if fn is None:
        return "record_switch_applied_not_available"
    try:
        params = inspect.signature(fn).parameters
        kwargs = {}
        if "applied_at" in params:
            kwargs["applied_at"] = int(now_ts)
        if "evidence_cursor" in params:
            kwargs["evidence_cursor"] = _text(rec.get("evidence_cursor")) or ""
        stored = fn(verdicts, action, **kwargs)
    except Exception as exc:  # noqa: BLE001 — 记账失败不撤销已生效的 pin，但必须外显
        return "{0}: {1}".format(type(exc).__name__, exc)
    if isinstance(stored, dict):
        stored["source"] = {"station_id": action.get("station_id"),
                            "provider_id": action.get("provider_id"),
                            "model": action.get("model")}
        stored["pins"] = list(rec.get("pins_after") or action.get("channel_ids") or [])
    return None


def _switch_spec(act) -> dict:
    """gate/plan_layers 动作 → switch_fn spec（模板面/电路面共用一套身份字段）。"""
    spec = {
        "kind": act.get("kind"),
        "model": act.get("model"),
        "supplier": act.get("supplier") or act.get("supplier_id"),
        "scope": act.get("scope"),
        "reason": act.get("reason"),
        "role": act.get("role"),
    }
    for key in ("station_id", "provider_id", "supplier_id", "target", "role_locator",
                "channel_ids", "allowlist", "wire_model", "evidence_ref", "evidence_refs", "action_id",
                "evidence_cursor", "policy_revision", "ttl_s", "expires_at", "cost_before_usd",
                "cost_after_usd", "cost_basis", "layer", "circuit",
                # 预算预留（估计/目标站/上限/日界）：执行层据此在**调用真实执行器之前**
                # 走 BudgetLedger.reserve_if_affordable，并把放行结果透传给执行器审计。
                "budget_reservation",
                # 热 overlay 面（billing_switch 的 hot_route executor 需要）：动作生成本身
                # 不产热路由条目，只负责把执行面已声明的 surface/overlay_entries 原样转发。
                "surface", "overlay_entries",
                # 规划面的预算诊断（`route_budget_warning`/`route_budget_incomplete`/…）：
                # 执行行与 attempt 行要带着它进审计，否则规划结论在这一层被静默丢弃。
                "budget_note"):
        val = act.get(key)
        if val is not None:
            spec[key] = val
    return spec


def _switch_applied(res) -> bool:
    """switch 结果 → 是否真实生效（成功冷却与执行台账的唯一依据）。

    applied 必须是有据可证的正向事实：显式 applied 优先；否则 ok ∧ changed≠False ∧
    readback_ok==True。changed=False（no_change）一律不算 applied。字段缺失 = 未生效。
    """
    if not bool(res.get("ok")):
        return False
    if res.get("changed") is False:
        return False
    explicit = res.get("applied")
    if explicit is not None:
        return bool(explicit)
    return res.get("readback_ok") is True


def _call_switch(switch_fn, spec):
    """调 switch_fn 并归一返回（异常→ok=False + error，绝不向上炸）。"""
    try:
        res = switch_fn(dict(spec))
    except Exception as exc:  # noqa: BLE001 — 执行面兜底：任何异常落 journal 不中断
        return {"ok": False, "steps": [],
                "error": f"{type(exc).__name__}: {exc}", "before": None, "after": None}
    if not isinstance(res, dict):
        return {"ok": False, "steps": [],
                "error": f"switch_fn 返回非 dict: {res!r}", "before": None, "after": None}
    return {
        "ok": bool(res.get("ok")),
        "steps": list(res.get("steps") or []),
        "error": res.get("error"),
        "before": res.get("before"),
        "after": res.get("after"),
        # 生效判据三件套原样透传（严格判定见 `_switch_applied`）
        "applied": res.get("applied"),
        "changed": res.get("changed"),
        "readback_ok": res.get("readback_ok"),
    }


def _plan_sequence(actions) -> list[dict]:
    """执行面输入归一：dict 计划（l1/actions/deferred）或裸动作列表。

    proposed/refusals 永不进执行序列（提案要人工确认、拒绝只是决策）。
    """
    if isinstance(actions, dict):
        seq = []
        for key in ("l1", "actions", "deferred"):
            seq.extend(actions.get(key) or [])
        return seq
    return list(actions or [])


def execution_state_dir(journal=None, state_dir=None):
    """执行面预算/状态目录的唯一解析：显式 state_dir > journal 所属目录 > None。

    调用方不得另推 HOME 默认目录（测试临时目录会被绕过，写进真实 HOME）。
    都解析不出 → None：执行层据此拒自动付费（预算未知不是「免费」）。
    """
    if state_dir is not None:
        text = str(state_dir).strip()
        if text:
            return Path(text).expanduser()
    if isinstance(journal, (str, os.PathLike)):
        return Path(journal).expanduser().parent
    return None


def _budget_ledger(ledger, journal, state_dir, now_ts):
    """本次执行的预算账本：显式注入优先，否则按状态目录构造；解析不出 → None。"""
    if ledger is not None:
        return ledger
    root = execution_state_dir(journal, state_dir)
    if root is None:
        return None
    from .billing_budget import BudgetLedger

    return BudgetLedger(root, now=now_ts)


def _reservation_target(act, reservation) -> dict:
    """预留身份：目标站优先（budget_reservation > target > candidate），绝不用源站顶替。

    源站只用于预算键，花钱的是目标站；判不出目标站 → None（调用方拒自动付费）。
    """
    resv = reservation if isinstance(reservation, dict) else {}
    target = act.get("target") if isinstance(act.get("target"), dict) else {}
    cand = act.get("candidate") if isinstance(act.get("candidate"), dict) else {}
    for key in ("station_id", "target_station"):
        for source in (resv, target, cand):
            value = _text(source.get(key))
            if value:
                return value
    return None


def _mark_reservation(rec, outcome: str) -> None:
    """把放行结果标上执行结局（不改金额、不删记录：账本只追加）。

    失败/no_change 的预留仍是可能已花的钱，绝不静默释放额度再重试。
    """
    resv = rec.get("budget_reservation")
    if isinstance(resv, dict):
        resv["outcome"] = outcome


def _reserve_paid_route(ledger, act, rec, now_ts, policy=None, *,
                        reservation_action_id=None):
    """真实执行前的预算记账（BudgetLedger.reserve_if_affordable，同锁读+判+写）。

    breaker/免费目标不预留；估算或账本未知 → 照常执行但不预留（reserved=False，原因进
    budget_note），绝不假装预留成功。reservation_action_id 覆盖幂等键（续租复用上次
    action_id，同 id duplicate 零追加；找不到则普通 id，绝不绕过 10 USD 闸）。
    """
    resv = act.get("budget_reservation")
    resv = resv if isinstance(resv, dict) else {}
    base = {"ok": True, "why": "no_reservation", "free": False,
            "reservation": resv or None, "note": None, "reserved": True,
            "budget_note": None}
    if str(rec.get("kind")) == "breaker":
        return {**base, "why": "breaker"}
    if act.get("revert"):
        # 回滚 = 恢复前态（按 journal 的 before 快照原样改回），不新增付费目标，
        # 也不产生新的路由选择 → 不需要预算预留；缺了它反而会让回滚被预算闸挡住。
        return {**base, "why": "revert"}
    if resv.get("free") is True:
        return {**base, "free": True, "why": "free_target",
                "note": "route_budget_free_target"}
    estimate = _num(resv.get("estimated_usd"))
    station = _reservation_target(act, resv)
    provider = _text(resv.get("provider_id")) or _text(rec.get("provider_id"))
    model = _text(resv.get("model")) or _text(rec.get("model"))
    action_id = _text(reservation_action_id) or _text(rec.get("action_id"))
    if estimate is None or station is None or not action_id or ledger is None:
        why = ("estimate_unknown" if estimate is None else
               "target_station_unknown" if station is None else
               "action_id_missing" if not action_id else "budget_unavailable")
        # 预算证据缺失**不**阻断执行（2026-11-19 裁定：预算不参与派发决策）。这里如实
        # 记「未预留」并把原因做成诊断，绝不在账本里伪造一笔预留（`reserved=False`）。
        return {**base, "why": why, "reserved": False,
                "budget_note": "route_budget_unreserved:{0}".format(why),
                "note": ("预算证据缺失（{0}）：照常执行，本次未记付费预留"
                         ).format(why)}
    pol = policy if isinstance(policy, dict) else {}
    limit = _num(resv.get("limit_usd"))
    if limit is None:
        limit = _num(pol.get("route_budget_limit_usd"))
    if limit is None:
        limit = float(DEFAULT_LAYER_POLICY["route_budget_limit_usd"])
    warn_usd = _num(resv.get("warn_usd"))
    if warn_usd is None:
        warn_usd = _num(pol.get("route_warning_usd"))
    if warn_usd is None:
        warn_usd = float(DEFAULT_LAYER_POLICY["route_warning_usd"])
    verdict = ledger.reserve_if_affordable(
        action_id, station, provider or "unknown", model or "unknown", estimate,
        limit_usd=limit, warn_usd=warn_usd)
    record = verdict.get("record") if isinstance(verdict.get("record"), dict) else {}
    detail = {
        "record_id": verdict.get("record_id") or record.get("record_id"),
        "action_id": action_id, "station_id": station, "provider_id": provider,
        "model": model, "estimated_usd": estimate,
        "total_usd": verdict.get("total_usd"), "limit_usd": verdict.get("limit_usd"),
        "day": verdict.get("day"), "duplicate": bool(verdict.get("duplicate")),
        "why": verdict.get("why"),
    }
    if not verdict.get("ok"):
        # 预算**不拒付**（用户裁定 2026-11-19）：任务必须跑完，花销最优即可。这里只在
        # 观测面外显「若按旧预算语义会被拒」的原因，并照常登记这笔计划花费（`reserve`
        # 无条件写，幂等键同 action_id），执行继续。
        would = str(verdict.get("why") or "budget_refused")
        try:
            ledger.reserve(action_id, station, provider or "unknown",
                           model or "unknown", estimate)
        except Exception:  # noqa: BLE001 — 记账失败不得阻断执行（观测面降级）
            pass
        return {**base, "ok": True, "why": "would_refuse:{0}".format(would),
                "reservation": detail, "would_refuse": would,
                "budget_note": "route_budget_{0}_observed".format(would),
                "note": "旧预算语义会拒绝（{0}）；按现行裁定不拦，仅观测".format(would)}
    return {**base, "ok": True, "why": "duplicate" if verdict.get("duplicate") else "ok",
            "reservation": detail,
            "note": "预算已预留 ${0:.6f} → {1}（{2}）".format(
                estimate, station, detail["record_id"])}


def execute_switches(actions, switch_fn, journal, dry_run=False, now=None,
                     verdicts=None, policy=None, ledger=None, state_dir=None):
    """执行 L2/L3/L4 switch 动作；返回逐条结果行（同时 append 进 journal）。

    只执行 kind∈SWITCH_KINDS，其余原样 action="deferred" 记账待人工。一次真实尝试写两行
    （先 attempt 后结果，崩溃不白吃预算）；dry_run 零调用零预留，skip 只落噪声 ring。
    budget 数真实控制尝试（失败也数），成功另记 24h 冷却；breaker 豁免普通预算。
    ledger/state_dir 未知 → 自动付费动作被拒；已产生预留永不删除，只记不下调。
    verdicts 在场时成功动作交 guard 单写者记账。
    热 overlay：active → skip；renewal/republish → 照过付费账本闸；
    changed_target → 普通路径；档坏 → deferred。
    结果行 action ∈ {switch_attempt, apply_switch, route_overlay_attempt,
    route_overlay_applied, dry_run, skip, deferred}。
    """
    seq = _plan_sequence(actions)
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    at = _now_iso(now)
    pol = policy if isinstance(policy, dict) else {}

    hist = read_journal(journal, since_ts=now_ts - JOURNAL_LOOKBACK_S)
    # 热 overlay 的存活性只有一个真源：state_dir 下的 hot-route.json（与 relay 同源）。
    # 本批没有 overlay 动作时**不读档**（普通 L1/冷切换 tick 零额外 IO）。解析不出状态
    # 目录/档坏 → readable=False：绝不因为「读不到」就宣称「没有 overlay」。
    wants_overlay = any(
        isinstance(act, dict)
        and str(act.get("surface") or "").strip() == OVERLAY_SURFACE_NAME
        for act in seq)
    if wants_overlay:
        overlay_live = _overlay_liveness(execution_state_dir(journal, state_dir),
                                        now=now_ts)
        overlay_hist = _overlay_publish_history(hist)
    else:
        # 零 IO：本批没有 overlay 动作 → 绝不探真实状态目录（生产 HOME 的 hot-route.json
        # 与普通 L1/冷切换 tick 无关）。
        overlay_live = _inert_overlay_liveness()
        overlay_hist = {}
    breaker_hist = _breaker_history(hist, now_ts)
    # 「撤回旧 overlay」（目标=源站自身的自指条目）的当日台账：它撤掉的正是一条**仍在
    # 生效**的旧改派，所以不能吃那条改派留下的 24h 成功冷却与当日尝试额度（否则刚发布的
    # 换路会在同一天把撤回路径钉死，旧 overlay 只能等 TTL 自愈——正是本轮要消灭的行为）。
    # 付费账本闸照常（真钱不放行 = 不放行）；豁免只给「同路由当日首次撤回」：
    # 失败/崩溃后不再每 tick 重试，由人工按 journal 的 attempt 行核对。
    withdraw_keys: set = set()
    for slot in _switch_attempts(hist, now_ts).values():
        if _overlay_self_target(slot.get("overlay_entries"),
                                station=slot.get("station_id"),
                                provider=slot.get("provider_id")):
            withdraw_keys.add(slot["key"])
    # 付费放行的账本：显式注入 > state_dir > journal 所属目录。解析不出 = 预算未知
    # （拒绝自动付费），绝不在执行层另造一套「内存账本」把 10 USD 闸绕过去。
    active_ledger = _budget_ledger(ledger, journal, state_dir, now_ts)

    out: list[dict] = []
    seen = set()
    for act in seq:
        if not isinstance(act, dict):
            continue
        kind = act.get("kind")
        rec = {
            "at": at,
            "ts": now_ts,
            "frame": act.get("frame"),
            "kind": kind,
            "model": act.get("model"),
            "supplier": act.get("supplier") or act.get("supplier_id"),
            "scope": act.get("scope"),
            # 台账复算 action_id 需要完整源身份（station/provider/channels）
            "station_id": act.get("station_id"),
            "provider_id": act.get("provider_id"),
            "supplier_id": act.get("supplier_id"),
            "channel_ids": list(act.get("channel_ids") or []),
            "reason": act.get("reason"),
            "action_id": act.get("action_id"),
            # 规划面的预算诊断（`route_budget_warning`/`route_budget_incomplete`/…）：
            # 执行行与 attempt 行都要带着它（`validate_action` 已保留，此前在这里被丢）。
            # 执行侧 `_reserve_paid_route` 自有结论时**覆盖**它（那条才是本次预留事实），
            # 执行侧无结论时它原样留下——规划 note 只在执行侧沉默时生效。
            "budget_note": act.get("budget_note"),
            "evidence_cursor": act.get("evidence_cursor"),
            # 台账复算 action_id 需要同一 policy_revision（缺了会算出另一个 id）
            "policy_revision": act.get("policy_revision"),
            "layer": act.get("layer") or KIND_LAYER.get(kind),
            "target": act.get("target"),
            "role_locator": act.get("role_locator"),
            "spec": _switch_spec(act),
            "before": None,
            "after": None,
            "ok": True,
            "applied": False,
            "readback_ok": None,
            "steps": [],
            "error": None,
            "requires_human_confirm": False,
        }
        # 热 overlay 面：`spec` 里也有一份（执行器读它），但结果行必须**自描述**——
        # 执行台账（`billing_guard.record_switch_applied`）只拿到这一行，它要靠
        # `surface`/`overlay_entries` 把「分钟级有效期窗口」与「24h 切换冷却」分开；
        # 否则 planner 侧会把已过期的 overlay 当成仍在生效的成功切换而停发续租。
        if str(act.get("surface") or "").strip() == OVERLAY_SURFACE_NAME:
            rec["surface"] = OVERLAY_SURFACE_NAME
            rec["overlay_entries"] = _row_overlay_entries(act)
        if kind not in SWITCH_KINDS:
            rec["action"] = "deferred"
            rec["requires_human_confirm"] = True
            rec["note"] = "非 switch 类动作：原样进 journal 待人工（本模块不执行）"
            rec["evidence_ref"] = act.get("evidence_ref")
            out.append(rec)
            continue

        key = _switch_key(kind, rec["model"], rec.get("station_id"),
                          rec.get("supplier"), rec.get("scope"))
        ident = _text(rec.get("action_id"))
        dedupe = ("id", ident) if ident else (kind, key, str(rec["reason"] or ""))
        if dedupe in seen:
            rec["action"] = "skip"
            rec["note"] = "duplicate_in_batch：同批同目标同理由的动作已去重"
            out.append(rec)
            continue
        seen.add(dedupe)

        overlay_surface = str(act.get("surface") or "").strip() == OVERLAY_SURFACE_NAME
        overlay_state = None
        if overlay_surface and kind != "breaker":
            overlay_state = _overlay_action_state(act, overlay_live, now_ts=now_ts,
                                                  history=overlay_hist)
            rec["overlay_state"] = dict(overlay_state["report"],
                                        state=overlay_state["state"])
            if overlay_state["state"] == "unreadable":
                # 档在但读不出 = 存活性未知：显式 deferred（零写入、零预留、零调用）。
                rec["action"] = "deferred"
                rec["requires_human_confirm"] = True
                rec["note"] = overlay_state["note"]
                out.append(rec)
                continue
            if overlay_state["state"] == "active":
                # 现存条目仍在保质期内：不重发（不刷 revision、不占预算），也不吃冷却。
                rec["action"] = "skip"
                rec["note"] = overlay_state["note"]
                out.append(rec)
                continue
        # 续租/重发：同一目标只换有效期窗口。付费账本闸照常执行（复用上次证实发布的
        # action_id → 同 id 去重；否则按当日常规判上限）。
        # **必须**有已证实的前次发布（journal 里 `route_overlay_applied ∧ ok` 的同身份行）。
        carried = (_text((overlay_state or {}).get("carried_action_id"))
                   if overlay_state else None)
        # 续租的**跨日**前提：该身份最近一次真实事件是证实成功的发布。昨天的成功不能为
        # 今天失败（或只开始未收尾的孤儿 attempt）做背书（判定只用 journal 既有事实，
        # 不新增定时器/探测）。
        proven = bool(overlay_state
                      and _overlay_renewal_proven(overlay_state["identities"],
                                                  overlay_hist))
        continuation = bool(overlay_state
                            and overlay_state["state"] in ("renewal", "republish")
                            and carried and proven)
        if continuation:
            rec["renewal"] = True
            # 存活判定的说明单独一栏：`note` 会被执行/预算结论覆盖（审计要两者都能读）
            rec["overlay_note"] = overlay_state["note"]
            rec["renewal_of"] = carried

        # 「撤回」（撤回旧改派：目标=源站自身的自指条目）的身份判据与成功冷却/当日尝试
        # 额度的豁免：撤回撤掉的正是一条**仍在生效**的旧改派，而那条改派留下的成功冷却与
        # 当日额度会把它挡回去（刚发过换路就撤不回，只能等 TTL 自愈）。豁免只给同一路由
        # 当日**首次**撤回（`withdraw_keys` 由 journal 事实算出）：失败后不每 tick 重试，
        # 由人工按 attempt 行核对。付费账本闸（真钱）照常判——豁免的是节流计数，不是钱。
        withdraw = bool(overlay_surface and kind != "breaker"
                        and _overlay_self_target(
                            rec.get("overlay_entries"),
                            station=rec.get("station_id"),
                            provider=rec.get("provider_id"),
                            model=_text((rec.get("target") or {}).get("model"))
                            if isinstance(rec.get("target"), dict) else None))
        if withdraw:
            rec["overlay_withdraw"] = True
            if key in withdraw_keys:
                rec["action"] = "skip"
                rec["requires_human_confirm"] = True
                rec["note"] = ("withdraw_already_attempted：该路由今日已尝试撤回旧 overlay"
                               "（不每 tick 重发同一动作；失败即待人工按 attempt 行核对）")
                out.append(rec)
                continue

        if kind == "breaker":
            # 电路发布/持续拒绝豁免普通预算，但仍受「同一 revision 只发布一次」+
            # 失败退避 1h→4h→24h 约束（§3.4）；退避键是稳定身份，cursor 不进身份。
            block = _circuit_gate(breaker_hist, ident, _breaker_identity(rec), now_ts)
            if block is not None:
                rec["action"] = "skip"
                rec["note"] = block
                rec["requires_human_confirm"] = block == "circuit_backoff"
                out.append(rec)
                continue

        if dry_run:
            rec["action"] = "dry_run"
            rec["note"] = "dry_run：未调用 switch_fn（零预算预留）"
            out.append(rec)
            continue

        # 真实执行前**先**记预算（同 flock 读+判+写）。预算不是闸（2026-11-19 裁定）：
        # 估算/账本/目标站缺一 → 照常执行，只把「未预留」做成诊断字段（`budget_note`）；
        # 能记就记，并把预留结果透传进 spec（执行器/审计据此对齐 action_id 与金额）。
        budget_check = _reserve_paid_route(
            active_ledger, act, rec, now_ts, pol,
            reservation_action_id=(rec.get("renewal_of") if continuation else None))
        if budget_check.get("note"):
            rec["note"] = budget_check["note"]
        if budget_check.get("budget_note"):
            # 执行侧结论覆盖规划 note（本次预留事实更精确），并同步进执行器 spec——
            # 否则同一动作的 journal 行与 spec 会各带一个不同的预算脚注。
            rec["budget_note"] = budget_check["budget_note"]
            if isinstance(rec.get("spec"), dict):
                rec["spec"]["budget_note"] = budget_check["budget_note"]
        if budget_check.get("reservation") is not None:
            rec["budget_reservation"] = budget_check["reservation"]
        if isinstance(rec.get("spec"), dict) and budget_check.get("reservation"):
            rec["spec"]["budget_reservation"] = budget_check["reservation"]

        # attempt 先写（崩溃/中断不会白吃预算），结果行随后追加
        attempt = dict(rec)
        attempt["action"] = ("route_overlay_attempt" if overlay_surface
                             else "switch_attempt")
        attempt["phase"] = "start"
        attempt.pop("spec", None)
        append_journal(journal, [attempt])

        res = _call_switch(switch_fn, rec["spec"])
        rec["action"] = ("route_overlay_applied" if overlay_surface else "apply_switch")
        rec["ok"] = bool(res["ok"])
        readback = res.get("readback_ok")
        rec["readback_ok"] = None if readback is None else bool(readback)
        rec["changed"] = res.get("changed")
        rec["applied"] = _switch_applied(res)
        rec["steps"] = res["steps"]
        rec["error"] = res["error"]
        rec["before"] = res["before"]
        rec["after"] = res["after"]
        if not res["ok"]:
            rec["requires_human_confirm"] = True
            # 失败也可能已产生费用（半切换/上游已回包）：预留保持未结算占用。
            _mark_reservation(rec, "failed_kept_unbilled")
            edits = (res.get("before") or {}).get("edits")
            if edits:
                rec["revert"] = {
                    "kind": kind,
                    "model": rec["model"],
                    "supplier": rec["supplier"],
                    "scope": rec["scope"],
                    "edits": list(edits),
                    "how": "billing_autopilot.revert_switch(entry, switch_fn)",
                }
                rec["note"] = ("执行失败：before 快照已记为 {0} 处编辑，"
                               "可 revert_switch() 回滚（失败不吃成功冷却）").format(len(edits))
            else:
                rec["note"] = "执行失败且无 before 快照（switch_fn 未产出前态）：须人工核对"
        elif rec["applied"]:
            missing = _record_switch_applied(verdicts, rec, now_ts)
            if missing:
                rec["switches_not_recorded"] = missing
            _mark_reservation(rec, "applied")
        elif rec["changed"] is False:
            # no_change：模板已是目标态 = 没发生切换 → 不进成功冷却/台账，也不耗普通预算
            rec["note"] = "changed=false（no_change）：目标态已生效，本次不计执行"
            rec["requires_human_confirm"] = False
            # 预留**不删**（账本是 append-only，费用风险不能被静默消掉）：只标成
            # 「未变更、仍按未结算占用」，等账单/次日边界或人工处置。
            _mark_reservation(rec, "no_change_kept_unbilled")
        else:
            rec["note"] = ("生效证据不足（readback_ok!==true）：不算 applied，"
                           "不进台账")
            rec["requires_human_confirm"] = True
        if kind == "breaker":
            # 电路台账：成功 → 该 revision 记为已发布 + 稳定身份失败阶梯清零；
            # 失败 → 按稳定身份累加（新 cursor 不重置阶梯，B5）。
            bident = _breaker_identity(rec)
            if rec["applied"]:
                breaker_hist["published"][_breaker_revision(rec)] = now_ts
                breaker_hist["failures"].pop(bident, None)
            else:
                slot = breaker_hist["failures"].setdefault(
                    bident, {"failures": 0, "last_failure": None})
                slot["failures"] = int(slot.get("failures") or 0) + 1
                slot["last_failure"] = now_ts
        out.append(rec)

    _commit_journal(journal, out)
    return out


def revert_switch(entry, switch_fn, journal=None, now=None):
    """按 journal 记录的前态快照回滚 switch（同一 switch_fn，读回由 switch_fn 断言）。

    取 before.edits（revert 建议面亦认 revert.edits）；快照缺失/为空 → 拒绝（ok=False）。
    action="revert_switch"，不占自动动作预算。
    """
    entry = entry or {}
    edits = (entry.get("before") or {}).get("edits")
    if edits is None:
        edits = (entry.get("revert") or {}).get("edits")
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    rec = {
        "at": _now_iso(now),
        "ts": now_ts,
        "frame": entry.get("frame"),
        "action": "revert_switch",
        "kind": entry.get("kind"),
        "model": entry.get("model"),
        "supplier": entry.get("supplier"),
        "scope": entry.get("scope"),
        "reason": "revert",
        "before": None,
        "after": None,
        "ok": True,
        "steps": [],
        "error": None,
        "requires_human_confirm": False,
        "note": None,
    }
    if not isinstance(edits, list) or not edits:
        rec["ok"] = False
        rec["requires_human_confirm"] = True
        rec["error"] = "before 快照缺失/为空：无前态可回滚（须人工核对）"
        append_journal(journal, [rec])
        return rec
    spec = {
        "kind": entry.get("kind"),
        "model": entry.get("model"),
        "supplier": entry.get("supplier"),
        "scope": entry.get("scope"),
        "reason": "revert",
        "revert": [dict(e) for e in edits if isinstance(e, dict)],
    }
    res = _call_switch(switch_fn, spec)
    rec["ok"] = bool(res["ok"])
    rec["steps"] = res["steps"]
    rec["error"] = res["error"]
    rec["before"] = res["before"]
    rec["after"] = res["after"]
    if not res["ok"]:
        rec["requires_human_confirm"] = True
        rec["note"] = "回滚失败：人工核对模板与运行时路由（前态快照 {0} 处编辑）".format(
            len(edits))
    append_journal(journal, [rec])
    return rec
