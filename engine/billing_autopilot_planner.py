"""Billing autopilot route & layer planner (split from billing_autopilot.py)."""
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



def _ranked_candidates(cands):
    """候选 → (可排序候选, 被硬拒候选)：排序的唯一口径是 _rank_key。

    选择器与周期选优必须看同一份有序列表，否则「最便宜」会有第二个定义。
    """
    rows = [c for c in (cands or ()) if isinstance(c, dict)]
    ranked = sorted([c for c in rows if c.get("rejected") is None], key=_rank_key)
    rejected = [c for c in rows if c.get("rejected") is not None]
    return ranked, rejected


def _choose_candidate(st, cands, *, intent, cost_before) -> tuple[dict | None, dict | None, list]:
    """候选 → 选一个（_rank_key：缓存折合有效费用最低）→ (动作性, 提案性, 拒绝理由)。

    唯一确定性选择器（L2/L3 与紧急预检共用）；可自动需成本可比∧护栏∧余额新鲜∧质量门。
    必须遍历全部候选：排第一不可自动时继续看后面（一次过期快照不整体卡成提案）。
    """
    ranked, rejected = _ranked_candidates(cands)
    canary = sorted([c for c in rejected if c.get("canary_allowed")], key=_rank_key)
    notes = ["{0}:{1}".format(c.get("rejected"), c.get("evidence_ref")) for c in rejected]
    if not ranked:
        if canary and intent != "price":
            notes.extend(["canary_eligible:{0}".format(canary[0]["evidence_ref"]),
                          "proposal_only"])
            return None, canary[0], notes
        return None, None, notes
    best_proposal = None
    for cand in ranked:
        verdict = _guardrail(intent, cost_before, cand.get("cost_usd"))
        if verdict is False:
            notes.append("guardrail_reject:{0}".format(cand["evidence_ref"]))
            continue
        if _auto_ready(cand, verdict):
            return cand, None, notes
        if best_proposal is None:
            # ranked 已升序：第一个不可自动者就是「最优提案」（不追高别的候选）
            best_proposal = cand
            if cand.get("auto_blocked") is not None:
                notes.append("auto_blocked:{0}:{1}".format(
                    cand["auto_blocked"], cand.get("evidence_ref")))
    if best_proposal is not None:
        return None, best_proposal, notes + ["proposal_only"]
    if canary and intent != "price":
        # 有证据的目标全被护栏挡下时，未知质量的目标仍可作人工提案（价格意图不适用：
        # 价格意图的提案只能是更便宜的候选，未知质量目标证明不了便宜）。
        notes.extend(["canary_eligible:{0}".format(canary[0]["evidence_ref"]),
                      "proposal_only"])
        return None, canary[0], notes
    return None, None, notes


def _choose_with_budget(st, cands, *, intent, cost_before) -> tuple:
    """_choose_candidate + 预算观测：→ (auto, proposal, notes, refusals, gate)。

    预算不参与派发决策，只判一次、只记诊断；排序仍由 _choose_candidate/_rank_key 单点决
    定。refusals 恒为空（保留返回形状），预算口径只走 notes 的 route_budget_*。
    """
    chosen, proposal, notes = _choose_candidate(
        st, cands, intent=intent, cost_before=cost_before)
    pick = chosen or proposal
    gate = _budget_gate(st, pick) if pick is not None else None
    if gate is not None and gate["budget_note"]:
        notes = list(notes) + [gate["budget_note"]]
    return chosen, proposal, notes, [], gate


def _overlay_wire(st, cand) -> str | None:
    """候选的精确 upstream wire 名；证不出 → None（绝不发明 wire）。

    来源：最新报价行的 wire_model/wire → models.yml 库存（_block_match 同口径）。
    证不出必须退化成冷 station_swap（relay 只会 target_model_missing 并退回源路由）。
    """
    station = _text((cand or {}).get("station_id"))
    model = _text((cand or {}).get("model"))
    if station is None or model is None:
        return None
    row = _market_row(st["context"], station, model) or {}
    for key in ("wire_model", "wire"):
        wire = _text(row.get(key))
        if wire is not None:
            return wire
    inventory = _provider_models(st["context"])
    if inventory is None:
        return None
    block = _text((cand or {}).get("provider_id")) or _provider_of(
        station, st["fallback"], model, st["context"])
    if block is None:
        return None
    block_models = inventory.get(block)
    if block_models is None:
        return None
    aliases = ((_station_decl(st["fallback"], station) or {}).get("aliases")
               or {}).get(model)
    return _block_match(block_models, model, aliases or ())


def _normalize_fallback_targets(rows) -> list[dict]:
    """备份目标列表归一：最多 FALLBACK_TARGETS_MAX 条，字段恰好是契约四键。

    缺一项/空白一律丢弃（残条目让 relay 拿半截身份定位 manifest）；顺序即优先级。
    """
    out: list[dict] = []
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        values = {name: _text(row.get(name)) for name in FALLBACK_TARGET_FIELDS}
        if any(val is None for val in values.values()):
            continue
        out.append(values)
        if len(out) >= FALLBACK_TARGETS_MAX:
            break
    return out


def _overlay_entry(st, cand, *, source_station, source_model, reason,
                   evidence_refs=(), fallback_targets=None) -> tuple[dict | None, str | None]:
    """同模型异站候选 → 热 overlay 条目 (entry, None) 或 (None, 不可证原因)。

    role="*" 只能表达同模型换站：canonical_model 必须逐字等于源/目标模型（双端硬校验）。
    target_model 取 canonical，精确上游名走 target_wire；跨模型 role_swap 永不调用它。
    """
    canonical = _text(canonical_model(st["fallback"], source_model))
    target_canonical = _text((cand or {}).get("canonical_model"))
    if canonical is None or target_canonical is None or canonical != target_canonical:
        return None, "canonical_mismatch"
    wire = _overlay_wire(st, cand)
    if wire is None:
        return None, "wire_unproven"
    ttl = int(st["policy"].get("overlay_ttl_s")
              or DEFAULT_LAYER_POLICY["overlay_ttl_s"])
    now = float(st["now"])
    entry = {
        "carrier": _text(source_station),
        "source_model": canonical,
        "role": OVERLAY_WILDCARD_ROLE,
        "target_station": _text(cand.get("station_id")),
        "target_provider": _text(cand.get("provider_id")),
        "target_model": target_canonical,
        "target_wire": wire,
        "canonical_model": target_canonical,
        "reason": reason,
        "evidence_refs": [str(ref) for ref in (evidence_refs or [])],
        "opened_at": _now_iso(now),
        "expires_at": _now_iso(now + ttl),
    }
    backups = _normalize_fallback_targets(fallback_targets)
    if backups:
        # 嵌套备份目标（最多 1 条）：它**进续租身份**（见 `_overlay_identity`）——只换
        # 备份不改主目标也必须触发重发，否则「已 active」会把这个变化静默吃掉。
        entry["fallback_targets"] = backups
    return entry, None


def _free_to_paid(fallback, source_station, target_station) -> bool:
    """免费/订阅源站 → 付费目标 = True（价格优化不得自动做这次迁移）。

    付费站是另一个计费域，自动迁移等于替用户开新付费面；故障救火不受限。
    """
    if _station_free(fallback, target_station):
        return False
    return _station_free(fallback, source_station)


def _backup_authorized(st, target_station) -> bool:
    """overlay 备份目标是否已授权（stations.<sid>.free is True）。

    契约只有一个 budget_reservation 槽，付费备份的花费对日账本完全不可见，故禁止。
    """
    return _station_free((st or {}).get("fallback"), _station(target_station))


def _fallback_targets_for(st, *, primary, ranked, source_station, source_provider,
                          source_model, canonical, intent) -> tuple[list[dict], list[str]]:
    """主目标之后一个备份目标（fallback_targets）+ 跳过原因（可审计）。

    备份必须与主目标过同一套硬门（_auto_ready 真 True、cost_usd 可算、wire/canonical 逐字
    可证、身份不同）；契约只有一个 budget_reservation 槽，故备份只接受免费/订阅站或源站，
    付费备用一律排除并记 backup_paid_unreserved。费用用首呼冷缓存 cost_usd，不用暖价。
    """
    out: list[dict] = []
    notes: list[str] = []
    primary_ident = (_text((primary or {}).get("station_id")),
                     _text((primary or {}).get("provider_id")),
                     _text((primary or {}).get("canonical_model"))
                     or _text((primary or {}).get("model")))
    for cand in ranked or ():
        ident = (_text(cand.get("station_id")), _text(cand.get("provider_id")),
                 _text(cand.get("canonical_model")) or _text(cand.get("model")))
        if ident == primary_ident:
            continue
        if not _auto_ready(cand, True) or _num(cand.get("cost_usd")) is None:
            # 未过自动档（余额过期/承载未知/成功率未知/费用不可算）：备份也不能用它
            notes.append("backup_ineligible:{0}".format(cand.get("evidence_ref")))
            continue
        # 预算不做备份门（2026-11-19 裁定）：付费备份仍被排除是**记账**约束（单条
        # budget_reservation 覆盖不了它），不是预算证据约束。
        if not _backup_authorized(st, _station(cand.get("station_id"))):
            # 付费备份无法各自进预算账本（单条 budget_reservation）→ relay 会绕过 10 USD 闸
            notes.append("backup_paid_unreserved:{0}".format(cand.get("evidence_ref")))
            continue
        wire = _overlay_wire(st, cand)
        if wire is None:
            notes.append("backup_wire_unproven:{0}".format(cand.get("evidence_ref")))
            continue
        if (_text(cand.get("canonical_model")) or canonical) != canonical:
            notes.append("backup_canonical:{0}".format(cand.get("evidence_ref")))
            continue
        if intent == "price" and _free_to_paid(st["fallback"], source_station,
                                               _station(cand.get("station_id"))):
            notes.append("backup_free_source_paid:{0}".format(cand.get("evidence_ref")))
            continue
        row = {"target_station": _text(cand.get("station_id")),
               "target_provider": _text(cand.get("provider_id")),
               "target_model": _text(cand.get("canonical_model")) or canonical,
               "target_wire": wire}
        return [row], notes
    source_row, source_why = _source_backup_row(
        st, station=source_station, provider=source_provider,
        model=source_model, canonical=canonical)
    if source_row is not None:
        # 源站是**已在跑的原路由**（overlay 失效就退回它），不是新增付费面 → 允许当备份，
        # 不走「免费/付费」闸。它必须与主目标身份不同（同模型异站构造下必然成立，仍判一次）
        if (source_row["target_station"], source_row["target_provider"],
                source_row["target_model"]) != primary_ident:
            return [source_row], notes
        notes.append("backup_source_is_primary")
    else:
        notes.append("backup_source_unavailable:{0}".format(source_why))
    return out, notes


def _source_backup_row(st, *, station, provider, model, canonical
                       ) -> tuple[dict | None, str | None]:
    """源站作为备份目标 → (row, None) / (None, why)：与候选同一套硬门。

    任一未知/失格即不进备份列表（why 是稳定短因，卡片直接读）。
    """
    ctx = st["context"]
    pol = st["policy"]
    now = st["now"]
    if station is None or provider is None:
        return None, "source_identity_unproven"
    price = _market_price(ctx, station, model, now=now,
                          ttl=pol["price_evidence_ttl_s"])
    if not _price_usable(price):
        return None, "price_{0}".format(price["state"])
    balance = _balance_state(ctx, station, now=now, ttl=pol["balance_ttl_s"])
    if balance["state"] != "fresh":
        return None, "balance_{0}".format(balance["state"])
    blocked = _target_state_blocked(st, station, provider, model, canonical)
    if blocked is not None:
        return None, blocked
    quality = target_quality(ctx, station, provider, canonical, now=now,
                             window_s=pol["usage_window_s"])
    rejected, _canary = _quality_rejection(quality, pol)
    if rejected is not None:
        return None, rejected
    coverage, coverage_why = _relay_coverage(ctx, st["fallback"], station, model,
                                             canonical)
    if coverage is not True:
        return None, coverage_why or "relay_coverage_missing"
    profile = _profile(st, station, provider, model)
    if profile["success_known"] is not True or float(profile["success_rate"] or 0.0) <= 0:
        return None, "success_unknown"
    wire = _overlay_wire(st, {"station_id": station, "provider_id": provider,
                              "model": model, "canonical_model": canonical})
    if wire is None:
        return None, "wire_unproven"
    return {"target_station": station, "target_provider": provider,
            "target_model": canonical, "target_wire": wire}, None


def _ranking_rows(st, ranked, rejected, *, primary, current, station, provider, model,
                  canonical) -> list[dict]:
    """路由摘要的 Top-N 排名（incumbent 一起排序）：主目标/次优/被拒原因一次看全。

    排序与选择器同源（_rank_key）；status 闭集 incumbent/primary/eligible/proposal/blocked；
    cost_basis 逐行外显（候选 cold_first_call，incumbent measured），两者不可混读。
    """
    primary_ident = (_text((primary or {}).get("station_id")),
                     _text((primary or {}).get("provider_id")),
                     _text((primary or {}).get("canonical_model"))
                     or _text((primary or {}).get("model")))
    rows: list[tuple] = []
    incumbent_cost = _num((current or {}).get("cost_usd"))
    rows.append((incumbent_cost if incumbent_cost is not None else float("inf"), 0,
                 {"source": True, "station_id": station, "provider_id": provider,
                  "model": model, "canonical_model": canonical,
                  "wire": None, "cost_usd": incumbent_cost,
                  "cost_basis": (current or {}).get("basis") or "unknown",
                  "status": "incumbent", "why": (current or {}).get("why"),
                  "evidence_ref": "{0}/{1}/{2}".format(station, provider, model)}))
    for cand in ranked or ():
        ident = (_text(cand.get("station_id")), _text(cand.get("provider_id")),
                 _text(cand.get("canonical_model")) or _text(cand.get("model")))
        if ident == primary_ident:
            status, why = "primary", None
        elif _auto_ready(cand, True) and _num(cand.get("cost_usd")) is not None:
            status, why = "eligible", None
        else:
            status = "proposal"
            why = _text(cand.get("auto_blocked")) or "not_auto_ready"
            if _num(cand.get("cost_usd")) is None:
                why = "cost_incomparable"
        cost = _num(cand.get("cost_usd"))
        rows.append((cost if cost is not None else float("inf"), 1,
                     {"source": False, "station_id": _text(cand.get("station_id")),
                      "provider_id": _text(cand.get("provider_id")),
                      "model": _text(cand.get("model")),
                      "canonical_model": _text(cand.get("canonical_model")),
                      "wire": _overlay_wire(st, cand), "cost_usd": cost,
                      "cost_basis": "cold_first_call", "status": status, "why": why,
                      "evidence_ref": _text(cand.get("evidence_ref"))}))
    for cand in rejected or ():
        rows.append((float("inf"), 2,
                     {"source": False, "station_id": _text(cand.get("station_id")),
                      "provider_id": _text(cand.get("provider_id")),
                      "model": _text(cand.get("model")),
                      "canonical_model": _text(cand.get("canonical_model")),
                      "wire": None, "cost_usd": None, "cost_basis": "unknown",
                      "status": "blocked", "why": _text(cand.get("rejected")),
                      "evidence_ref": _text(cand.get("evidence_ref"))}))
    rows.sort(key=lambda item: (item[0], item[1],
                                str(item[2].get("provider_id") or ""),
                                str(item[2].get("model") or "")))
    return [row for _cost, _order, row in rows[:RANKING_ROWS_MAX]]


def optimization_routes(st) -> tuple[dict, dict]:
    """周期选优的健康路由槽：只枚举真实绑定源路由（权威投影），绝不猜源站。

    硬性要求：provider 在本站 provider_ids、块真实提供该模型、所有绑定面都属于源站
    （overlay 是整站改派）、同一 canonical 只产一个槽。诊断槽在场时按 anomaly precedence 跳过。
    """
    ctx = st["context"]
    pol = st["policy"]
    fallback = st["fallback"]
    enabled = pol.get("optimization_scan_enabled")
    report = {"state": "ok",
              "enabled": bool(DEFAULT_LAYER_POLICY["optimization_scan_enabled"]
                              if enabled is None else enabled),
              "considered": 0, "slots": 0, "skipped": {}, "anomaly_precedence": []}
    if not report["enabled"]:
        # 显式关闭必须外显（默认是开；静默关掉等于「只剩异常才换路」）
        report["state"] = "disabled"
        report["reason"] = "policy.optimization_scan_enabled=false"
        return {}, report
    # 边车模式（用户裁定）：**只有真正消费到新证据的 tick 才重算路由**。调度空转不是证据：
    # 零新事件时既不重排候选、也不续租 overlay（续租属于请求面的保护窗口，由执行器按
    # 存活性判定，planner 不该用空转 tick 给它续命）。
    traffic_ok, traffic_why = _traffic_evidence(ctx)
    report["traffic_evidence"] = traffic_why
    if not traffic_ok:
        report["state"] = "no_traffic"
        report["reason"] = traffic_why
        return {}, report
    # 只重算**本轮真有 route 流量**的模型：别的模型有流量不代表这个模型该改路由。
    # runner 可注入 `new_route_models`（本轮 route_event 命中的模型名/canonical 集合）；
    # 缺席 = 未知 → 不额外收窄（保持旧调用方行为），但流量计数为零仍然一刀切拦住。
    traffic_models = _pick(ctx, "new_route_models", default=None)
    allowed_models = None
    if isinstance(traffic_models, (list, tuple, set)):
        allowed_models = {str(name) for name in traffic_models if isinstance(name, str)}
    table = _pick(ctx, "binding_roles", default=None)
    if not isinstance(table, dict) or not table:
        report["state"] = "unavailable"
        report["reason"] = ("binding_roles_missing" if _binding_gap(ctx) is not None
                            else "binding_roles_empty")
        return {}, report
    inventory = _provider_models(ctx)
    if not inventory:
        report["state"] = "unavailable"
        report["reason"] = "inventory_missing"
        return {}, report
    models = fallback.get("models") if isinstance(fallback.get("models"), dict) else {}
    stations = fallback.get("stations") or {}
    slots: dict = {}
    seen_canonical: set = set()

    def _skip(reason, model_name):
        report["skipped"].setdefault(reason, []).append(str(model_name))

    for model in sorted(str(name) for name in table):
        canonical = _text(canonical_model(fallback, model)) or model
        if canonical in seen_canonical:
            continue
        if allowed_models is not None and not ({model, canonical} & allowed_models):
            # 本轮该模型没有 route 流量：不因为别的模型有流量就重排它的路由
            _skip("no_traffic_for_model", canonical)
            continue
        if not isinstance(models.get(canonical), dict):
            _skip("model_unregistered", canonical)
            continue
        row = _guard().select_binding(table, model,
                                     prefer_roles=pol["cross_model_roles"])
        provider = _text((row or {}).get("provider"))
        if provider is None:
            _skip("binding_unavailable", canonical)
            continue
        station = _provider_station(provider, stations)
        if station is None:
            _skip("station_unproven", canonical)
            continue
        ids = set(_provider_ids(_station_decl(fallback, station)))
        if ids and provider not in ids:
            _skip("binding_source_unproven", canonical)
            continue
        aliases = ((_station_decl(fallback, station) or {}).get("aliases") or {}).get(
            canonical) or ()
        if _block_match(inventory.get(provider), model, aliases) is None:
            _skip("inventory_missing_model", canonical)
            continue
        faces = _binding_faces(ctx, model, prefer_roles=pol["cross_model_roles"]) or []
        kept, unproven = _source_bound_faces(fallback, station, faces)
        if not faces or unproven or not kept:
            _skip("binding_source_unproven", canonical)
            continue
        seen_canonical.add(canonical)
        report["considered"] += 1
        key = _route_key(station, provider, model)
        slots[key] = {
            "route_key": key, "station_id": station, "provider_id": provider,
            "model": model, "canonical_model": canonical,
            "reasons": [OPTIMIZATION_REASON], "repair_reasons": [], "kind_reasons": {},
            "evidence_refs": [], "kinds": [], "repair": False, "urgent": False,
            "intent": "price", OPTIMIZATION_ONLY_KEY: True,
        }
    return slots, report


def _plan_optimization(st, diag) -> dict:
    """健康路由的周期选优（optimization_only）：价格意图、只走 L2 同模型等价异站。

    绑定面不可证 → deferred，不猜源站、不跨模型、不开电路；无合格候选 → no_eligible_target，
    already_best 只在当前成本可算且无更便宜者时成立。目标不可自动/免费→付费只提案。
    ranked 是同一份 _rank_key 有序表；备份取主目标后第一个过完同一套硬门的目标。
    """
    ctx = st["context"]
    pol = st["policy"]
    now = st["now"]
    fallback = st["fallback"]
    model = _text(diag.get("model")) or ""
    station = _station(diag.get("station_id"))
    provider = _text(diag.get("provider_id"))
    route_key = _text(diag.get("route_key")) or _route_key(station, provider, model)
    canonical = _text(canonical_model(fallback, model)) or model
    profile = _profile(st, station, provider, model)
    workload = profile["workload"] or _profile(st, None, None, model)["workload"]
    st["workload"] = workload
    current = _current_cost(st, station, provider, model, workload)
    opt = {
        "intent": "price", "status": "blocked",
        "incumbent": {"station_id": station, "provider_id": provider, "model": model,
                      "canonical_model": canonical,
                      "cost_usd": current["cost_usd"],
                      "cost_basis": current["basis"], "why": current["why"]},
        "ranked": [], "primary": None, "fallback_targets": [],
        "budget": None, "benchmark": None, "notes": [],
        # 当前热 overlay 现状（expired/cooled/active/absent/unavailable）：健康扫描必须能
        # 回答「现在实际在跑谁、这条 overlay 还活着吗」，否则「已最优」会把一条坏 overlay
        # 读成健康。
        "overlay": _overlay_slot_state(st, carrier=station, source_model=canonical),
    }
    cursor = "optimize|{0}".format(_evidence_digest(
        [OPTIMIZATION_REASON, str(station), str(provider), str(model)],
        [route_key]))
    decision = {
        "route_key": route_key, "station_id": station, "provider_id": provider,
        "model": model, "reasons": list(diag.get("reasons") or [OPTIMIZATION_REASON]),
        "intent": "price", "layer": "L0_observe", "action": None, "proposal": None,
        "deferred": None, "notes": ["optimization_scan"],
        "cost_before_usd": current["cost_usd"], "cost_basis": current["basis"],
        "evidence_cursor": cursor, "workload": workload,
        "incomparable_price": None, "refusals": [], "price_benchmark": None,
        "optimization": opt,
    }

    def _stop(status, *, blocked_by=None, note=None, extra=None):
        """无动作终止：状态/原因外显（**绝不**发 breaker、绝不跨模型）。"""
        opt["status"] = status
        if note:
            decision["notes"].append(note)
        deferred = {
            "route_key": route_key, "layer": "L0_observe", "station_id": station,
            "provider_id": provider, "model": model, "reasons": decision["reasons"],
            "status": status, "blocked_by": blocked_by,
            "cost_before_usd": current["cost_usd"], "cost_basis": current["basis"],
            "note": note, "evidence_cursor": cursor,
        }
        if extra:
            deferred.update(extra)
        decision["deferred"] = deferred
        return decision

    # 场景固定站与订阅面不做价格寻优：在比价/取候选之前收手。
    if (station in NO_PRICE_OPTIMIZATION_STATIONS
            or _station_free(fallback, station)
            or station in _subscription_stations(ctx)):
        return _stop("scenario_fixed_no_price_optimization",
                     note="场景固定站（内网/订阅）：不做周期价格寻优（不比价、不换路）")

    if _binding_gap(ctx) is not None:
        return _stop("optimization_unavailable", blocked_by="binding_unavailable",
                     note=("周期选优：生产 context 未注入 binding_roles，源路由不可证 → "
                           "不猜源站、不跨模型、不开电路"))
    faces = _binding_faces(ctx, model, prefer_roles=pol["cross_model_roles"])
    if not faces:
        return _stop("optimization_unavailable", blocked_by="no_binding_for_model",
                     note="周期选优：该模型没有可写绑定面 → 换路无法落地（只报告）")
    bound_faces, unproven = _source_bound_faces(fallback, station, faces)
    if unproven or not bound_faces:
        dropped = sorted({_text(face.get("provider")) or "<unknown>"
                          for face in unproven} or {"<none>"})
        decision["binding_unproven"] = dropped
        return _stop("optimization_source_unproven",
                     blocked_by="binding_source_unproven",
                     note=("周期选优：该模型的绑定面不属于源站 {0} 的 provider（{1}）→ "
                           "不做 role=* 整站改派（按归属收窄）").format(
                               station, ",".join(dropped)))
    faces = bound_faces
    # A6API 健康流量也要复核当前渠道池：排序仍由 layer1_pool →
    # a6api_route_pin.rank_pin_candidates 单一实现负责；这里只负责把变化接入旁路
    # 执行面。安全门与异常面**同一实现**（`_l1_pool_gate`）：批准集未知、冻结模型、
    # 承载/费用/价格证据不足、价格寻优预算不是 ok 都只提案，绝不凭市场快照自动引入
    # 新渠道或写空池。周期复核本身由 `policy.a6api_auto_pool` 控制（显式 false = 关；
    # 例外：异常面的修池不受这个开关限制）。
    if station == adapters.A6API_STATION:
        traffic_ok, traffic_why = _traffic_evidence(ctx)
        current_pins = _current_pins(ctx, model)
        review = bool(pol.get("a6api_auto_pool", True))
        opt["pool"] = {
            "review": review,
            "current_pins": list(current_pins) if current_pins is not None else None,
            "desired_pins": [], "ranked": [], "excluded": [], "approved": [],
            "approved_source": None, "approved_unknown": False,
            "new_candidates": [], "changed": False,
        }
        if not review:
            decision["notes"].append("a6api_pool_disabled")
        else:
            pool = layer1_pool(st["verdicts"], model, ctx,
                               topk=min(5, max(1, PIN_TOPK)),
                               now=now, workload=workload)
            opt["pool"].update({
                "desired_pins": list(pool.get("pins") or []),
                "ranked": list(pool.get("ranked") or []),
                "excluded": list(pool.get("excluded") or []),
                "approved": list(pool.get("approved") or []),
                "approved_source": pool.get("approved_source"),
                "approved_unknown": bool(pool.get("approved_unknown")),
                "new_candidates": list(pool.get("new_candidates") or []),
            })
            if not traffic_ok:
                decision["notes"].append("a6api_pool_no_traffic:{0}".format(traffic_why))
            elif current_pins is None:
                decision["notes"].append("a6api_pool_current_pins_unknown")
            elif pool.get("pins") and set(pool["pins"]) != set(current_pins):
                desired = list(pool["pins"])
                gate = _l1_pool_gate(
                    st, pool, station=station, provider=provider, model=model,
                    current=current, workload=workload, intent="price",
                    traffic_ok=traffic_ok, traffic_why=traffic_why,
                    incomparable_price=_price_signal_uncomparable(diag, current),
                    cache_proposal_only=bool(diag.get("cache_proposal_only")))
                pool_cost, confirm, note = (gate["pool_cost"], gate["confirm"],
                                            gate["note"])
                action = _make_action(
                    "rebuild_pool", "channel", station_id=station,
                    provider_id=provider, model=model, channel_ids=desired,
                    reason=OPTIMIZATION_REASON,
                    evidence_refs=[cursor, "pins:{0}".format(desired)],
                    evidence_cursor=cursor, policy_revision=st["revision"],
                    cost_before=current["cost_usd"],
                    cost_after=(pool_cost or {}).get("cost_usd"),
                    cost_basis=("estimated" if (pool_cost or {}).get("cost_usd")
                                is not None else current["basis"]),
                    requires_human_confirm=confirm,
                    extra={"optimization": True, "pins": desired,
                           "excluded": pool.get("excluded") or [],
                           "pool_cost": pool_cost, "note": note})
                opt["pool"]["changed"] = True
                if gate.get("budget") is not None:
                    opt["pool"]["budget"] = {
                        key: gate["budget"].get(key) for key in
                        ("state", "total_usd", "limit_usd", "warn", "source", "day")}
                decision["layer"] = "L1_pool"
                if confirm:
                    decision["proposal"] = action
                    decision["notes"].append(note or "a6api_pool_proposal")
                else:
                    decision["action"] = action
                return decision
            elif not pool.get("pins"):
                decision["notes"].append("a6api_pool_no_eligible_channel")
            else:
                decision["notes"].append("a6api_pool_unchanged")

    decl = (fallback.get("models") or {}).get(canonical) or {}
    cands = []
    for alt in decl.get("alternates") or []:
        if isinstance(alt, dict):
            cands.append(_target_candidate(st, alt, source_station=station,
                                           source_model=canonical, cross_model=False))
    ranked, rejected = _ranked_candidates(cands)
    if not ranked:
        opt["ranked"] = _ranking_rows(st, ranked, rejected, primary=None,
                                      current=current, station=station,
                                      provider=provider, model=model,
                                      canonical=canonical)
        why = ("no_alternates" if not cands else
               ",".join(sorted({_text(c.get("rejected")) or "rejected"
                                for c in rejected})))
        return _stop("no_eligible_target", blocked_by=why,
                     note="周期选优：没有可用同模型等价目标（{0}）".format(why),
                     extra={"blocked": [{"evidence_ref": _text(c.get("evidence_ref")),
                                         "why": _text(c.get("rejected"))}
                                        for c in rejected][:RANKING_ROWS_MAX]})
    chosen, proposal, notes, refusals, gate = _choose_with_budget(
        st, cands, intent="price", cost_before=current["cost_usd"])
    decision["notes"].extend(notes)
    decision["refusals"].extend(refusals)
    if gate is not None:
        view = gate["view"]
        decision["budget"] = view
        opt["budget"] = {"state": view["state"], "total_usd": view["total_usd"],
                         "limit_usd": view["limit_usd"], "warn": view["warn"],
                         "source": view["source"], "day": view["day"]}
    primary = chosen or proposal
    opt["ranked"] = _ranking_rows(st, ranked, rejected, primary=primary,
                                  current=current, station=station, provider=provider,
                                  model=model, canonical=canonical)
    if primary is None:
        # 无「更便宜」目标：源站已是在可用集合里的最低有效费用（或成本不可算/全被拒）。
        # 备用面仍要可见：standby = 同一排序里第一条过完同一套硬门的目标（只报告，
        # 不切——比源站贵的目标不能当主路由，只能当故障时的候选）。
        standby = _standby_candidate(st, ranked, primary=None,
                                    source_station=station, source_provider=provider,
                                    canonical=canonical)
        opt["standby"] = standby
        overlay_state = opt.get("overlay") or {}
        current_cost = _num(current.get("cost_usd"))
        cheaper = [c for c in ranked
                   if _num(c.get("cost_usd")) is not None and current_cost is not None
                   and float(c["cost_usd"]) < current_cost]
        if cheaper:
            return _stop("no_eligible_target", blocked_by="budget_or_guardrail",
                         note=("周期选优：更便宜的目标全部被预算/护栏拒绝（见 refusals/"
                               "notes）"))
        if current_cost is None:
            return _stop("no_eligible_target", blocked_by="source_cost_unknown",
                         note="周期选优：当前成本不可算（{0}）→ 无法证明更便宜".format(
                             current["why"] or "unknown"))
        # 已是最优：**不切换**（平局/更贵都不构成换路理由），也不续租一条比源站更贵的
        # overlay（续租等于继续为更贵的路付费）。但「源站已回到最低有效费用」时旧条目仍在
        # 把流量改派到更贵/已冷却的目标——不能只等 TTL 自愈（最长 overlay_ttl_s=30min 的
        # 持续超付）。撤回的落地形状只有一个：发一条**目标=源站自身**的同身份键条目把它
        # 替换掉（`hot_route.publish`/`_plan_overlay` 是身份键合并、没有删除语义；
        # `surface="hot_route"` 不写任何模板，relay 按源站自己的 manifest/凭据原样发送）。
        # 该形状的合法性由 `billing_guard._self_hot_overlay_target` 的不变量单点判（条目
        # 逐字指向源站身份 + 同模型三串自洽）；冷模板面的「切回自己」照旧拒绝。
        overlay_state = opt.get("overlay") or {}
        stale_state = overlay_state.get("state") in ("active", "expired", "cooled")
        retired = overlay_state.get("target") or {}
        redirects = bool(stale_state and (
            _station(retired.get("target_station")) != station
            or _text(retired.get("target_provider")) != provider
            or (_text(retired.get("target_model")) or "") != canonical))
        if not redirects:
            if stale_state:
                # 已是自指条目（撤回已生效/窗口还在）：不重复发布、不续租
                decision["notes"].append("overlay_self_target:{0}".format(
                    overlay_state.get("state")))
            return _stop("already_best", blocked_by="no_cheaper_target",
                         note=("周期选优：当前路由在可用同模型目标里已是最低有效费用 → 不动"
                               "（不新增切换，也不为更贵的 overlay 续租；现存条目的"
                               " expiry={0}）").format(overlay_state.get("expires_at")),
                         extra=({"overlay": overlay_state} if stale_state else None))
        # —— 撤回旧改派：目标=源站自身的自指 overlay（源站必须过完全同一套硬门）——
        decision["notes"].append("overlay_stale:retire")
        traffic_ok, traffic_why = _traffic_evidence(ctx)
        if not traffic_ok:
            # 边车模式：零新 route 流量的 tick **不改任何路由状态**（含撤回/续租）
            decision["notes"].append(
                "overlay_retarget_paused_no_traffic:{0}".format(traffic_why))
            return _stop("already_best", blocked_by="overlay_stale_pending_expiry",
                         note=("周期选优：本轮没有新 route 流量证据 → 不撤回旧 overlay"
                               "（现存条目的 expiry={0}）").format(
                                   overlay_state.get("expires_at")),
                         extra={"overlay": overlay_state})
        source_row, source_why = _source_backup_row(
            st, station=station, provider=provider, model=model, canonical=canonical)
        if source_row is None:
            # 源站自己不满足自指条目的全套硬门（价格/余额/质量/承载/成功率/wire）：绝不
            # 发一条「证明不了能用」的撤回条目（那会把流量钉在一条未证实的源站上）。
            decision["notes"].append("overlay_retarget_blocked:{0}".format(source_why))
            return _stop("already_best", blocked_by="overlay_stale_pending_expiry",
                         note=("周期选优：源站不满足撤回所需的硬门（{0}）→ 只能等旧条目"
                               " expiry={1}").format(source_why,
                                                     overlay_state.get("expires_at")),
                         extra={"overlay": overlay_state})
        source_cand = {"station_id": station, "provider_id": provider,
                       "model": model, "canonical_model": canonical,
                       "cost_usd": current_cost,
                       "evidence_ref": "{0}/{1}/{2}".format(station, provider, model)}
        gate = _budget_gate(st, source_cand)
        view = gate["view"]
        opt["budget"] = {"state": view["state"], "total_usd": view["total_usd"],
                         "limit_usd": view["limit_usd"], "warn": view["warn"],
                         "source": view["source"], "day": view["day"]}
        if gate["budget_note"]:
            # 撤回不是提价：预算口径照同一口径外显为诊断，不阻断（2026-11-19 裁定）。
            decision["notes"].append(gate["budget_note"])
        # 付费站不能当备份是**记账**约束（单条 budget_reservation 覆盖不了它，relay 会
        # 绕过 10 USD 日账本），不是预算证据约束；只有已授权免费/订阅站能进自指条目的
        # failover 面。
        backups = [row for row in _normalize_fallback_targets(
                       [standby] if standby else [])
                   if _backup_authorized(st, _station(row.get("target_station")))]
        if standby is not None and not backups:
            decision["notes"].append("backup_paid_unreserved:{0}".format(
                standby.get("evidence_ref")))
        entry, entry_why = _overlay_entry(
            st, source_cand, source_station=station, source_model=model,
            reason=OPTIMIZATION_REASON,
            evidence_refs=["{0}:self_target".format(route_key)],
            fallback_targets=backups)
        if entry is None:
            decision["notes"].append("overlay_retarget_blocked:{0}".format(entry_why))
            return _stop("already_best", blocked_by="overlay_stale_pending_expiry",
                         note=("周期选优：撤回条目不可证（{0}）→ 只能等旧条目 expiry={1}"
                               ).format(entry_why, overlay_state.get("expires_at")),
                         extra={"overlay": overlay_state})
        # 撤回的自动面只看绑定面可执行性：预算不再降级动作（2026-11-19 裁定）
        withdraw_auto = True
        target = {"provider_id": provider, "model": canonical}
        selected, also = _select_faces(st, faces)
        provider_models = _provider_models(ctx)
        actions, proposals = [], []
        for face in selected:
            face_auto = withdraw_auto and not _proposal_only(
                face["role"], provider=face.get("provider"),
                provider_models=provider_models)
            extra = {"optimization": True, "fallback_targets": list(backups),
                     "budget_note": gate.get("budget_note"),
                     "also_locators": ([f["locator"] for f in also]
                                       if face is selected[0] else [])}
            # surface/overlay_entries/budget_reservation 必须**进契约校验**：自指撤回的
            # 豁免（`_self_hot_overlay_target`）与规划元数据白名单都读原始动作。
            raw_extra = {"surface": "hot_route",
                         "overlay_entries": [dict(entry)],
                         "budget_reservation": gate.get("reservation")}
            action = _make_action(
                "station_swap", "model", station_id=station, provider_id=provider,
                model=model, role_locator=face["locator"], target=target,
                reason=OPTIMIZATION_REASON,
                evidence_refs=["{0}:self_target".format(route_key)],
                cost_before=current_cost, cost_after=current_cost,
                cost_basis=current["basis"] or "estimated", evidence_cursor=cursor,
                policy_revision=st["revision"], requires_human_confirm=not face_auto,
                extra=extra, raw_extra=raw_extra)
            (actions if face_auto else proposals).append(action)
        opt["primary"] = None
        opt["fallback_targets"] = list(backups)
        opt["withdraw"] = {"target": dict(target), "standby": standby,
                           "retired": dict(retired), "fallback_targets": list(backups),
                           "source_cost_usd": current_cost, "auto": bool(actions)}
        if actions:
            decision["layer"] = "L2_station_swap"
            decision["action"] = actions[0]
            decision["extra_actions"] = actions[1:]
            opt["status"] = "action"
            return decision
        if proposals:
            decision["layer"] = "L2_station_swap"
            decision["proposal"] = proposals[0]
            decision["extra_proposals"] = proposals[1:]
            decision["notes"].append("withdraw_proposal_only")
            opt["status"] = "proposal"
            return decision
        return _stop("already_best", blocked_by="binding_not_executable",
                     note="周期选优：撤回没有可自动执行的绑定面（受保护角色/私有面只提案）")
    primary_wire = _overlay_wire(st, primary)
    # 自动面 = 护栏通过（`chosen` 非空） ∧ 未跨越免费/付费边界。预算**不是**门：
    # 证据缺失/告警只以动作上的 `budget_note` 外显（2026-11-19 裁定），不降级为提案。
    free_block = bool(chosen is not None and _free_to_paid(
        fallback, station, _station(chosen.get("station_id"))))
    if free_block:
        # 免费/订阅源站 → 付费目标：不自动迁移（提案由人工确认后执行）
        decision["notes"].append("free_source_paid_target")
    auto = bool(chosen is not None and not free_block)
    backups: list[dict] = []
    if auto and primary_wire is not None:
        backups, backup_notes = _fallback_targets_for(
            st, primary=chosen, ranked=ranked, source_station=station,
            source_provider=provider, source_model=model, canonical=canonical,
            intent="price")
        decision["notes"].extend(backup_notes)
        opt["fallback_targets"] = list(backups)
    overlay, overlay_why = _overlay_entry(
        st, primary, source_station=station, source_model=model,
        reason=OPTIMIZATION_REASON,
        evidence_refs=[_text(primary.get("evidence_ref")) or canonical],
        fallback_targets=backups)
    if overlay is None:
        decision["notes"].append(
            "overlay_wire_unproven" if overlay_why == "wire_unproven"
            else "overlay_{0}".format(overlay_why))
    target = {"provider_id": primary["provider_id"], "model": primary["model"]}
    selected, also = _select_faces(st, faces)
    provider_models = _provider_models(ctx)
    refs = [_text(primary.get("evidence_ref")) or canonical]
    actions, proposals = [], []
    for face in selected:
        face_auto = auto and overlay is not None and not _proposal_only(
            face["role"], provider=face.get("provider"), provider_models=provider_models)
        extra = {"candidate": primary, "semantics": primary["semantics"],
                 "budget_reservation": (gate or {}).get("reservation"),
                 # 预算结论随动作携带（诊断面）：预算不拦路，但「当时账本说什么」必须可查
                 "budget_note": (gate or {}).get("budget_note"),
                 "also_locators": [f["locator"] for f in also] if face is selected[0] else [],
                 "optimization": True,
                 "fallback_targets": list(backups)}
        if face_auto and overlay is not None:
            extra["surface"] = "hot_route"
            extra["overlay_entries"] = [dict(overlay)]
        action = _make_action(
            "station_swap", "model", station_id=station, provider_id=provider,
            model=model, role_locator=face["locator"], target=target,
            reason=OPTIMIZATION_REASON, evidence_refs=refs,
            cost_before=current["cost_usd"], cost_after=_num(primary.get("cost_usd")),
            cost_basis="estimated", evidence_cursor=cursor,
            policy_revision=st["revision"], requires_human_confirm=not face_auto,
            extra=extra)
        (actions if face_auto else proposals).append(action)
    opt["primary"] = {"station_id": _text(primary.get("station_id")),
                      "provider_id": _text(primary.get("provider_id")),
                      "model": _text(primary.get("model")),
                      "canonical_model": _text(primary.get("canonical_model")),
                      "wire": primary_wire,
                      "cost_usd": _num(primary.get("cost_usd")),
                      "cost_basis": "cold_first_call", "auto": bool(auto)}
    if actions:
        decision["layer"] = "L2_station_swap"
        decision["action"] = actions[0]
        decision["extra_actions"] = actions[1:]
        opt["status"] = "action"
        return decision
    if proposals:
        decision["layer"] = "L2_station_swap"
        decision["proposal"] = proposals[0]
        decision["extra_proposals"] = proposals[1:]
        decision["notes"].append("proposal_only")
        opt["status"] = "proposal"
        return decision
    return _stop("no_eligible_target", blocked_by="binding_not_executable",
                 note="周期选优：没有可自动执行的绑定面（受保护角色/私有面只提案）")


def _standby_candidate(st, ranked, *, primary, source_station, source_provider,
                       canonical) -> dict | None:
    """同一排序里第一条过完全部硬门的备用目标（只报告，不切换）。

    与 fallback_targets 不同：standby 只是「下一个合格候选」，可以比源站贵，可在
    already_best 结论里出现而不触发换路。门同候选面：_auto_ready + 费用可算 + wire 可证。
    """
    primary_ident = (_text((primary or {}).get("station_id")),
                     _text((primary or {}).get("provider_id")),
                     _text((primary or {}).get("canonical_model"))
                     or _text((primary or {}).get("model")))
    for cand in ranked or ():
        ident = (_text(cand.get("station_id")), _text(cand.get("provider_id")),
                 _text(cand.get("canonical_model")) or _text(cand.get("model")))
        if ident == primary_ident:
            continue
        if ident[0] == _station(source_station) and ident[1] == _text(source_provider):
            continue
        if not _auto_ready(cand, True) or _num(cand.get("cost_usd")) is None:
            continue
        if (_text(cand.get("canonical_model")) or canonical) != canonical:
            continue
        wire = _overlay_wire(st, cand)
        if wire is None:
            continue
        return {"target_station": _text(cand.get("station_id")),
                "target_provider": _text(cand.get("provider_id")),
                "target_model": _text(cand.get("canonical_model")) or canonical,
                "target_wire": wire,
                "cost_usd": _num(cand.get("cost_usd")),
                "cost_basis": "cold_first_call",
                "evidence_ref": _text(cand.get("evidence_ref"))}
    return None


def _traffic_evidence(context) -> tuple[bool, str]:
    """本轮是否有真实流量证据（边车模式裁定）→ (ok, why)。

    真源 context["new_route_events"]，旧面 new_events 只当回退。键缺席 = 未知（按允许处
    理）；显式 0 = 本轮没流量 → 不重算/不续租/不新发动作。
    """
    for key in ("new_route_events", "new_events"):
        count = _num(_pick(context, key, default=None))
        if count is not None:
            if int(count) <= 0:
                return False, "{0}_zero".format(key)
            return True, key
    return True, "unknown"


def _overlay_slot_state(st, *, carrier, source_model) -> dict:
    """该 (carrier, source_model) 在 hot-route.json 里的现状（健康扫描的输入）。

    只读 context["hot_route_doc"]（缺键 = 未注入，不猜）。present=False 无生效条目；
    expired 需重发；cooled（该目标有 overlay_target_unavailable finding）必须换目标。
    """
    ctx = st.get("context") if isinstance(st.get("context"), dict) else {}
    out = {"present": False, "expired": False, "cooled": False, "target": None,
           "expires_at": None, "role": None}
    if "hot_route_doc" not in ctx:
        # 键整体缺席 = 未注入（旧调用方/诊断）：存活性未知，不当作「没有 overlay」
        out["state"] = "unavailable"
        return out
    doc = ctx.get("hot_route_doc")
    if doc is None:
        # runner 显式注入 None = 档缺失/不可读（**没有可用 doc**，不是「没注入」）：
        # 当前没有保护窗口，健康扫描照常算（有更优目标就发布）。
        out["state"] = "absent"
        return out
    if not isinstance(doc, dict):
        out["state"] = "unavailable"
        return out
    entries = doc.get("entries")
    if not isinstance(entries, list):
        out["state"] = "invalid"
        return out
    now = float(st.get("now") or 0)
    best = None
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        if _text(entry.get("carrier")) != _text(carrier):
            continue
        if _text(entry.get("source_model")) != _text(source_model):
            continue
        role = _text(entry.get("role"))
        if role not in (OVERLAY_WILDCARD_ROLE, None):
            # 具体 role 的条目结构性不发布（hot_route 已拒绝）；出现即视为不可用证据
            continue
        opened = _ts(entry.get("opened_at"))
        expires = _ts(entry.get("expires_at"))
        if expires is None:
            continue
        if best is None or expires >= best[0]:
            best = (expires, entry, opened)
    if best is None:
        out["state"] = "absent"
        return out
    expires, entry, _opened = best
    target = {"target_station": _text(entry.get("target_station")),
              "target_provider": _text(entry.get("target_provider")),
              "target_model": _text(entry.get("target_model"))}
    out.update({"present": True, "expired": expires <= now,
                "expires_at": _text(entry.get("expires_at")),
                "role": _text(entry.get("role")), "target": target,
                "fallback_targets": _normalize_fallback_targets(
                    entry.get("fallback_targets")),
                "state": "expired" if expires <= now else "active"})
    finding = _overlay_finding(st["context"], target["target_station"],
                               target["target_provider"], target["target_model"],
                               target["target_model"])
    if finding is not None:
        out["cooled"] = True
        out["state"] = "cooled"
        out["finding"] = {"reason": _text(finding.get("reason")),
                          "at": finding.get("at")}
    return out


def _overlay_self_target(entries, *, station, provider, model=None) -> bool:
    """条目列表是否全部指向源站自身（撤回/改回源站）→ True。

    与 billing_guard._self_hot_overlay_target 同形：条目非空、carrier/target_station/
    target_provider/target_model 逐字对齐源站/源块/源模型。canonical/wire 语义不在此判。
    """
    rows = [entry for entry in (entries or ()) if isinstance(entry, dict)]
    if not rows:
        return False
    want_station = _station(station)
    want_provider = _text(provider)
    want_model = _text(model)
    if want_station is None or want_provider is None:
        return False
    for entry in rows:
        target_model = _text(entry.get("target_model"))
        if _station(entry.get("carrier")) != want_station:
            return False
        if _station(entry.get("target_station")) != want_station:
            return False
        if _text(entry.get("target_provider")) != want_provider:
            return False
        if target_model is None \
                or _text(entry.get("source_model")) != target_model \
                or _text(entry.get("canonical_model")) != target_model:
            return False
        if want_model is not None and target_model != want_model:
            return False
    return True


def _urgent_has_target(st, slot, *, now) -> dict:
    """紧急足证下是否已有合格可自动的换路目标（先换路，最后才熔断）。

    与 L2/L3 同一套机器：绑定面 → 候选行 → 选择器 → 预算闸；L2 优先，无候选才 L3。
    返回 {ok, candidate, why, gate}；why 是稳定短因，note/卡片直接消费。只读，不改 st。
    """
    view = dict(st)
    view["now"] = float(now if now is not None else (st.get("now") or 0))
    ctx = view["context"]
    pol = view["policy"]
    fallback = view["fallback"]
    model = _text((slot or {}).get("model"))
    station = _station((slot or {}).get("station_id"))
    if model is None or station is None:
        return {"ok": False, "candidate": None, "why": "no_target", "gate": None}
    if _binding_gap(ctx) is not None:
        # 生产投影在场但绑定表缺席 = 绑定面不可证：绝不按角色名推断 locator
        return {"ok": False, "candidate": None, "why": "binding_unavailable", "gate": None}
    bound = _binding_faces(ctx, model, prefer_roles=pol["cross_model_roles"])
    faces = bound if bound is not None else []
    if bound is not None:
        faces, unproven = _source_bound_faces(fallback, station, faces)
        if not faces and unproven:
            return {"ok": False, "candidate": None,
                    "why": "binding_source_unproven", "gate": None}
    if not faces:
        return {"ok": False, "candidate": None, "why": "binding_unavailable", "gate": None}
    view["workload"] = st.get("workload") or _profile(st, None, None, model)["workload"]
    intent = _text((slot or {}).get("intent")) or "failure"
    current = _current_cost(view, station, _text((slot or {}).get("provider_id")),
                            model, view["workload"])
    same = []
    for alt in (((fallback.get("models") or {}).get(model) or {})
                .get("alternates") or []):
        if isinstance(alt, dict):
            same.append(_target_candidate(view, alt, source_station=station,
                                          source_model=model, cross_model=False))
    chosen, proposal, _notes = _choose_candidate(view, same, intent=intent,
                                                cost_before=current["cost_usd"])
    evaluated = list(same)
    if chosen is None:
        # 无同模型目标：跨模型 role_swap 已删除，不再产跨模型目标。
        pass
    if chosen is not None:
        # 预算只带诊断（`budget_note`），不改变「有没有合格目标」这个回答（2026-11-19 裁定）
        gate = _budget_gate(view, chosen)
        return {"ok": True, "candidate": chosen, "why": None, "gate": gate}
    rejected = [c for c in evaluated if c.get("rejected")]
    why = (rejected[0].get("rejected") if rejected
           else ("proposal_only" if proposal is not None else "no_target"))
    return {"ok": False, "candidate": proposal, "why": why, "gate": None}


OVERLAY_FAILURE_HOLD_STATUS = "overlay_publish_failed_circuit_held"
OVERLAY_FAILURE_CIRCUIT_MIN_FAILURES = 2


def _overlay_publish_failure(st, *, station, provider, model, cand, now) -> tuple:
    """本路由的 overlay 发布失败记录 → (record|None, 不触发原因|None)。

    形状由 guard 生产、planner 只读。全部满足才把决定权转成源电路：route_key 精确等于源
    路由、ts 在北京日内、连续失败完成行达到 `OVERLAY_FAILURE_CIRCUIT_MIN_FAILURES`（防单次
    瞬态抖动直接 429 杀路由）、target 与本 tick 目标逐字相同。
    """
    table = _pick(st.get("context"), "overlay_publish_failures", default=None)
    if not isinstance(table, dict):
        return None, "overlay_publish_failures_missing"
    key = _route_key(_station(station), _text(provider), _text(model))
    record = table.get(key)
    if not isinstance(record, dict):
        return None, "no_overlay_publish_failure"
    ts = _ts(record.get("ts"))
    if ts is None or ts < _day_start_ts(now) or ts > float(now):
        return None, "overlay_publish_failure_stale"
    consec = record.get("consecutive_failures")
    if isinstance(consec, bool) or not isinstance(consec, int) or consec < OVERLAY_FAILURE_CIRCUIT_MIN_FAILURES:
        return None, "overlay_publish_failure_transient"
    target = record.get("target") if isinstance(record.get("target"), dict) else {}
    planned = {"provider_id": _text((cand or {}).get("provider_id")),
               "model": _text((cand or {}).get("model"))}
    if _text(target.get("provider_id")) != planned["provider_id"] \
            or _text(target.get("model")) != planned["model"]:
        return None, "overlay_publish_target_changed"
    return record, None


def _plan_model(st, diag) -> dict:
    """单路由分层决策：L0 观察 → L1 池 → L2 异站 → L3 跨模型 → L4 电路。"""
    if diag.get(OPTIMIZATION_ONLY_KEY):
        # 健康路由的周期选优是**独立分支**：L1/L3/L4 结构性不可达（见 `_plan_optimization`）
        return _plan_optimization(st, diag)
    ctx = st["context"]
    pol = st["policy"]
    now = st["now"]
    fallback = st["fallback"]
    model = diag["model"]
    station = diag["station_id"]
    provider = diag["provider_id"]
    # 换路动作的源身份：绑定投影优先、单块站可判；多块站判不出 → None（不写错块名）
    swap_provider = _swap_provider(ctx, station, model, fallback)
    reasons = list(diag["reasons"])
    # 动作/电路的 reason 只取**驱动修复**的原因（finding/low_sample 不进 identity）：
    # 否则一条 quarantine 告警会把电路理由写成 finding 名，或把 low_sample 当足证。
    drivers = list(diag.get("repair_reasons") or reasons)
    reason0 = drivers[0] if drivers else (reasons[0] if reasons else None)
    kind_reasons = diag.get("kind_reasons") or {}

    def _layer_reason(*kinds):
        """该层级动作自己的判据理由（按 kinds 顺序找，找不到回退 reason0）——动作与理由同源。"""
        for kind in kinds:
            for reason in kind_reasons.get(kind) or []:
                return reason
        return reason0

    intent = diag["intent"]
    route_key = diag["route_key"]
    source_profile = _profile(st, station, provider, model)
    workload = source_profile["workload"] or _profile(st, None, None, model)["workload"]
    st["workload"] = workload
    current = _current_cost(st, station, provider, model, workload)
    # 价格判据只有不可比证据（input-only 比值 / 当前代价算不出）→ 本路由不得自动换路、
    # 不得开电路：只解释/提案（§2.1）。判据来自驱动理由与同一负载成本口径。
    incomparable_price = _price_signal_uncomparable(diag, current)
    # Python 慢层缓存诊断（source=cache_hit_rate）：没经过 v5 的 capable/TTL/probation
    # 门 → 只提案/观察，不自动换路/改 pin/开电路（实时拒绝只在 v5 单写者）。
    cache_proposal_only = bool(diag.get("cache_proposal_only"))
    cursor = "{0}|{1}".format(_evidence_digest(reasons, diag["evidence_refs"]),
                              source_profile.get("cursor") or "no-usage")
    decision = {
        "route_key": route_key, "station_id": station, "provider_id": provider,
        "model": model, "reasons": reasons, "intent": intent, "layer": "L0_observe",
        "action": None, "proposal": None, "deferred": None, "notes": [],
        "cost_before_usd": current["cost_usd"], "cost_basis": current["basis"],
        "evidence_cursor": cursor, "workload": workload,
        "incomparable_price": incomparable_price,
        # 预算拒绝（结构化）+ 价格基准（决策依据外显）：空/None = 本轮未触发
        "refusals": [], "price_benchmark": None,
    }
    if not diag.get("repair"):
        decision["notes"].append("observe_only")
        return decision
    # 边车模式（用户裁定，与周期选优同一条门）：**零新流量证据**的 tick 不改路由。
    # 具体只闸「改路由」的两类自动动作（L1 pin 重建、L2/L3 换站的自动档——热 overlay
    # 发布/续租就在这两面里）；**提案**照发（人工确认才动，不碰运行中的路由），精确电路
    # 照发（保护面，且 relay 侧读的是既有档）。空转 tick 续租只会把 TTL 语义变成
    # 「只要调度在跑 overlay 就永不过期」，那是本轮要消灭的假保护。
    traffic_ok, traffic_why = _traffic_evidence(ctx)
    if not traffic_ok:
        decision["notes"].append("no_traffic_evidence:{0}".format(traffic_why))
    # 生产形态缺绑定投影（model_providers/provider_models 在场、binding_roles 整个缺席）：
    # 绑定面不可证 → 绝不产 switch target（L2/L3 在下面被跳过），但必须外显成 finding，
    # 不得静默成「无合法替代」。
    binding_gap = _binding_gap(ctx)
    if binding_gap:
        decision["findings"] = [{
            "layer": "L0_observe", "kind": "binding", "scope": "model",
            "reason": "binding_unavailable", "station_id": station,
            "provider_id": provider, "model": model,
            "evidence_ref": "binding:{0}".format(binding_gap),
            "note": ("生产 context（model_providers/provider_models）未注入 binding_roles："
                     "该模型的绑定面不可证 → 不产 switch target（L2/L3 跳过；L1 池/"
                     "精确电路/观察照常）"),
        }]
    obs = observe_state(ctx, route_key=route_key, now=now,
                        predicate=reason0 or "repair",
                        # L1（rebuild_pool）没有 journal apply_switch 行：观察身份只在
                        # guard 执行台账里（执行面补的 source）——不接进来则每 tick 报
                        # no_switch 直接转 L2/L4，缺「动作后两桶观察」。
                        ledger=(st["verdicts"] if isinstance(st["verdicts"], dict)
                                else {}).get("switches"))
    decision["observe"] = obs

    def _circuit(reason, target=None, publish=True, overlay_failure=None):
        """发布 model 级精确电路：默认开在诊断源路由，target 非空时开在切换目标。

        升级证据来自新目标，开回源站只会继续放行坏目标；publish=False 只解析身份不发布。
        overlay_failure 记 provenance，但电路身份仍是源路由，绝不指向失败目标。
        """
        tgt_station = (target or {}).get("station_id") or station
        tgt_model = (target or {}).get("model") or model
        # 池内证据理由（cache 家族 / honest_expensive）只能走 L1 池沉底/出池，
        # 绝不能升级为整模型 429：relay seam 只认 model/station，一条 model 电路会
        # 直接杀死所有 Agent 会话，而平台选路根本看不到渠道身份。
        pool_only_channel_evidence = any(
            str(r).strip().lower() in _guard().CHANNEL_EVIDENCE_REASONS
            for r in (reasons or ()))
        if (tgt_station == station
                and adapters.supports_channels(tgt_station, st.get("fallback"))
                and diag.get("channel_only_repair")
                and pool_only_channel_evidence):
            decision["circuit_blocked"] = "channel_scoped_reason"
            decision["notes"].append("circuit_skip:channel_scoped_reason")
            return None
        if not tgt_station:
            # 站身份未知（无动作站/无唯一 verdict 站/无回退表声明）：绝不默认 a6api——
            # 在别站的路由上发布 a6api 电路会拒错站。只外显，不发布。
            decision["notes"].append("circuit_skip:no_station")
            decision["circuit_blocked"] = "unknown_station"
            return None
        # 电路身份必须是 models.yml 块名且**真实提供该模型**（relay 429 seam 只带
        # provider/model；错块名 = 电路永不命中）。判不出 → 不发 breaker，只 deferred。
        circuit_provider, circuit_wire, blocked_by = _breaker_provider(
            st, tgt_station, tgt_model)
        if blocked_by is not None:
            decision["circuit_blocked"] = blocked_by
            decision["notes"].append("circuit_blocked:{0}".format(blocked_by))
            return None
        if not publish:
            decision["notes"].append("circuit_skip:incomparable_price")
            return None
        block = _circuit_block(st, station_id=tgt_station, provider_id=circuit_provider,
                               model=tgt_model, reason=reason)
        if not block["publish"]:
            # 已开/退避中：把**实际闸门**外显给调用方（deferred.blocked_by 用它，
            # 不能退回泛化的 circuit_held——运维要能分清 already_open 与 backoff）。
            decision["circuit_blocked"] = block["why"]
            decision["notes"].append("circuit_{0}".format(block["why"]))
            return None
        scope = "model"
        circuit = {"scope": scope, "station_id": tgt_station,
                   "provider_id": circuit_provider, "model": tgt_model,
                   "wire_model": circuit_wire, "reason": reason}
        if overlay_failure is not None:
            circuit["overlay_failure"] = {
                "action_id": _text(overlay_failure.get("action_id")),
                "ts": overlay_failure.get("ts"),
                "error": _text(overlay_failure.get("error")),
                "target": dict(overlay_failure.get("target") or {}),
            }
        action = _make_action(
            "breaker", scope, station_id=tgt_station, provider_id=circuit_provider,
            model=tgt_model, reason=reason, evidence_refs=diag["evidence_refs"],
            evidence_cursor=cursor, policy_revision=st["revision"],
            cost_before=current["cost_usd"], cost_after=current["cost_usd"],
            cost_basis=current["basis"],
            requires_human_confirm=False, wire_model=circuit_wire,
            extra={"circuit": circuit})
        decision["layer"] = "L4_circuit_open"
        return action

    channel_pool_station = adapters.supports_channels(station, st.get("fallback"))
    channel_only_repair = (
        bool(diag.get("channel_only_repair")) and not diag.get("cache_only")
    )
    has_healthy_channel = (
        channel_pool_station
        and channel_only_repair
        and _has_active_allow_channel(st["verdicts"], model, ctx)
    )
    urgent_target = None
    pool_only_channel_repair = (
        channel_pool_station
        and channel_only_repair
        and any(str(r).strip().lower() in _guard().CHANNEL_EVIDENCE_REASONS
                for r in (reasons or ()))
    )
    if diag["urgent"]:
        if pool_only_channel_repair:
            # 池内证据（无论池内是否还有活跃 allow 渠道）都只走 L1 池沉底/出池；
            # 没有健康渠道时也绝不升级为整模型 429，只留 L0 告警。
            decision["notes"].append("channel_only_urgent_deferred_to_l1")
        elif has_healthy_channel:
            decision["notes"].append("channel_only_urgent_deferred_to_l1")
        else:
            # 足证紧急（§3.1 顺序）：**先**解析合格目标并把决定权交给下面的层序（L1 池 →
            # L2 异站 → L3 跨模型），**只有**在解析不出合格目标、或预算闸拒绝时才把精确
            # 电路当唯一可做的保护动作。旧实现「先开电路再修」会把电路变成第一响应。
            probe = _urgent_has_target(st, diag, now=now)
            if probe["gate"] is not None:
                decision["budget"] = probe["gate"]["view"]
            if probe["ok"]:
                urgent_target = probe["candidate"]
                decision["notes"].append("urgent_switch_first:{0}".format(
                    urgent_target.get("evidence_ref")))
            else:
                action = _circuit(reason0 or "urgent")
                if action is not None:
                    decision["action"] = action
                    if probe["why"] in BUDGET_BLOCK_WHYS:
                        # 「买不起」不是「没有目标」：note 必须能分开读
                        decision["notes"].append("urgent_circuit_budget")
                    else:
                        decision["notes"].append("urgent_circuit_no_target:{0}".format(
                            probe["why"] or "no_target"))
                    if probe["gate"] is not None and probe["gate"]["refusal"] is not None:
                        decision["refusals"].append(probe["gate"]["refusal"])
                    return decision
                # 电路已开/退避中（不重复发布）：不能停在「等电路」——继续按层序做异步修复
                decision["notes"].append("urgent_circuit_held:{0}".format(
                    probe["why"] or "no_target"))
    elif obs["state"] == "escalate":
        # 升级证据来自**切换之后新目标**的失败流量：电路必须开在那个目的地上。证不出
        # 目的地（台账无记录/目标不唯一/块名不可证）→ 不发任何电路（绝不回退源站：
        # 那会把「新目标仍失败」误记成「源站坏」，同时继续给坏目标付费）。
        esc_target, esc_why = _escalation_target(st, route_key, station, model)
        action = _circuit(reason0 or "post_switch_ineffective", target=esc_target) \
            if esc_target is not None else None
        if action is not None:
            decision["action"] = action
            decision["notes"].append("escalated_after_{0}_buckets".format(obs["buckets"]))
            decision["escalation_target"] = esc_target
        elif esc_target is None:
            decision["notes"].append("escalate_target_unproven:{0}".format(esc_why))
            decision["deferred"] = {
                "route_key": route_key, "layer": "L4_circuit_open",
                "station_id": station, "provider_id": provider, "model": model,
                "reasons": reasons, "status": "escalate_target_unproven",
                "blocked_by": "escalate_target_unproven",
                "note": ("切换后双桶仍失败（{0} 桶），但应用台账证不出切换目标（{1}）："
                         "不发布电路（绝不回退到源站电路）").format(
                             obs["buckets"], esc_why),
                "evidence_cursor": cursor,
            }
        else:
            blocked = decision.get("circuit_blocked")
            decision["escalation_target"] = esc_target
            decision["deferred"] = {
                "route_key": route_key, "layer": "L4_circuit_open",
                "station_id": esc_target.get("station_id"),
                "provider_id": esc_target.get("provider_id"),
                "model": esc_target.get("model"),
                "reasons": reasons, "status": "circuit_blocked",
                "blocked_by": blocked,
                "target": {"provider_id": esc_target.get("provider_id"),
                           "model": esc_target.get("model")},
                "note": ("升级目标电路身份不可证（{0}）：不发 breaker，须人工核对 "
                         "provider 块").format(blocked or "unknown"),
                "evidence_cursor": cursor,
            }
        return decision
    if obs["state"] in ("awaiting_evidence", "clean") and not diag["urgent"]:
        if obs.get("overlay_managed"):
            # 热 overlay 面：动作**不能**在这里停发。保护窗口是分钟级（`overlay_ttl_s`），
            # 续租/重发只能由执行器按 hot-route.json 实时存活判定；planner 停发 = TTL 一过
            # 就没有续租请求 = 流量回到出故障的源站。继续走层序：每 tick 重新过价格/余额/
            # 覆盖/能力/质量/findings/预算门，目标不变则执行器续租（复用 action_id、零追加
            # 预留），目标变了则由执行器按普通闸（冷却/日预算）处置——planner 不预判存活。
            decision["notes"].append("post_switch_overlay_managed:{0}".format(obs["state"]))
        else:
            decision["notes"].append("post_switch_{0}:{1}".format(obs["state"], obs["reason"]))
            decision["deferred"] = {
                "route_key": route_key, "layer": "L0_observe", "station_id": station,
                "provider_id": provider, "model": model, "reasons": reasons,
                "status": obs["state"], "note": obs["reason"],
                "evidence_cursor": cursor,
            }
            return decision

    # ---- L1：A6API 内部渠道/供应商池重建（唯一具备 channel 过滤能力的站）
    # 适配器分叉：只有声明 channel_pool 的站（A6API）才有渠道池重建；
    # 普通中转站直接落到 L2/L3/L4（station/provider/model 级）。
    # 预算：价格意图下预算态不是 ok（warn/missing/stale/incomplete/exhausted）→ 只提案；
    # 故障救火只在 exhausted 时降级（见 `_l1_pool_gate`）。L1 不改站/块，且 `_pool_cost`
    # 禁止新池比当前池更贵（同负载口径），真正花钱的动作仍由执行层 reserve 兜底。
    # 足证紧急且预检已证明有合格换路目标（L2/L3）时**跳过 L1**：§3.1 的顺序是「先换路，
    # 最后才熔断」，一个存在合格目标的服务中断不能被同站 pin 重建抢先消费掉本 tick 的
    # 决定权（否则 proved target 永远等不到执行）。非紧急诊断仍按 L1 优先修复池。
    if channel_pool_station and urgent_target is None:
        pool = layer1_pool(st["verdicts"], model, ctx, topk=PIN_TOPK, now=now,
                           workload=workload)
        if pool.get("new_candidates"):
            # 便宜但未批准的新渠道只作证据，绝不自动进池（§2.3：自动 L1 只许从批准集
            # 里剔除/重排）。列出来是给人工提案面看的。
            decision["notes"].append("l1_unapproved_cheaper:{0}".format(
                pool["new_candidates"][:5]))
        pins_now = _current_pins(ctx, model)
        changed = bool(pool["pins"]) and (pins_now is None
                                          or sorted(pool["pins"]) != sorted(pins_now))
        if changed:
            # 同一套安全门（与健康面 `_plan_optimization` 共用一个实现）：真实流量 /
            # 批准集可证 / relay 承载 / 价格证据可比 / 慢层缓存诊断 / 池代价
            # 不追高 / 价格寻优预算态。任一不成立 → `confirm=True`（生产 pin 只提案）。
            gate = _l1_pool_gate(
                st, pool, station=station, provider=provider, model=model,
                current=current, workload=workload, intent=intent,
                traffic_ok=traffic_ok, traffic_why=traffic_why,
                incomparable_price=incomparable_price,
                cache_proposal_only=cache_proposal_only)
            pool_cost, confirm = gate["pool_cost"], gate["confirm"]
            guard_note = gate["note"]
            if gate["reason"] == "relay_coverage":
                # 承载未知/False（subscription/私有面不经 relay、生成物未覆盖该路由）：
                # 显式 note 让卡片能区分「证据缺」与「池代价不划算」。
                decision["notes"].append("l1_{0}".format(
                    gate["coverage_why"] or "relay_coverage_missing"))
            action = _make_action(
                "rebuild_pool", "channel", station_id=station, provider_id=provider,
                model=model, channel_ids=pool["pins"],
                reason=_layer_reason("rebuild_pool"),
                evidence_refs=diag["evidence_refs"] + ["pins:{0}".format(pool["pins"])],
                evidence_cursor=cursor, policy_revision=st["revision"],
                cost_before=current["cost_usd"],
                cost_after=(pool_cost or {}).get("cost_usd"),
                cost_basis=("estimated" if (pool_cost or {}).get("cost_usd") is not None
                            else current["basis"]),
                requires_human_confirm=confirm,
                extra={"pins": pool["pins"], "excluded": pool["excluded"],
                       "pool_cost": pool_cost,
                       "note": guard_note})
            decision["layer"] = "L1_pool"
            if confirm:
                decision["proposal"] = action
                if gate["reason"] == "approved_set_unknown":
                    decision["notes"].append("l1_approved_set_unknown")
                if gate["reason"] == "incomparable_price":
                    decision["notes"].append("incomparable_price_proposal")
                elif gate["reason"] == "cache_python_diagnosis_only":
                    decision["notes"].append("cache_python_proposal")
                elif gate["reason"] == "relay_coverage":
                    pass            # `l1_<coverage_why>` 已记录（不误报 pool_cost）
                elif gate["reason"] and gate["reason"].startswith("budget"):
                    decision["notes"].append("l1_budget_proposal:{0}".format(
                        gate["reason"]))
                else:
                    decision["notes"].append("pool_cost_proposal")
            else:
                decision["action"] = action
            return decision
        decision["notes"].append("L1_no_change" if pool["pins"] else "L1_empty")

    # ---- L2：同模型 wire 等价异站（需 role locator）
    # 绑定真源：只用注入 binding_roles 时该模型的**真实绑定**（同模型站内换位接受任意
    # 绑定角色）；未注入 binding_roles（binding_gap 或非生产注入面）= 无绑定面：
    # faces 空 → L2/L3 都不产 target（只留 L1 池/观察/精确电路），绑定不可证已在
    # 外显 finding binding_unavailable。
    bound = None if binding_gap else _binding_faces(
        ctx, model, prefer_roles=pol["cross_model_roles"])
    strict_bindings = bound is not None
    faces = bound if strict_bindings else []
    # 源 provider 归属（§4.3）：同一模型多站各绑不同角色时，本路由的诊断只能改**源站
    # provider** 上的绑定面——避免跨 provider 误改绑定。
    # 归属不可证（face 无 provider / 源站未声明 provider_ids）→ 不出动作（deferred），
    # 绝不按「同模型」就近猜。
    unproven: list = []
    if strict_bindings:
        faces, unproven = _source_bound_faces(fallback, station, faces)
        if unproven:
            dropped = sorted({_text(f.get("provider")) or "<unknown>" for f in unproven})
            decision["binding_unproven"] = dropped
            decision["notes"].append("binding_source_unproven:{0}".format(",".join(dropped)))
    roles = sorted({face["role"] for face in faces})
    decision["roles"] = roles
    if strict_bindings and not faces and unproven:
        # 有绑定但归属不在源站：换任何绑定都可能改错面 → 只 deferred（不出动作）
        decision["deferred"] = {
            "route_key": route_key, "layer": "L2_station_swap", "station_id": station,
            "provider_id": provider, "model": model, "reasons": reasons,
            "status": "binding_source_unproven",
            "blocked_by": "binding_source_unproven",
            "note": ("该模型的绑定面不属于源站 {0} 的 provider（{1}）：不产 switch 动作"
                     "（多站同模型时按归属收窄，绝不改别站绑定）").format(
                         station, ",".join(decision["binding_unproven"])),
            "evidence_cursor": cursor,
        }
        return decision
    station_cands = []
    decl = (fallback.get("models") or {}).get(model) or {}
    for alt in decl.get("alternates") or []:
        if not isinstance(alt, dict):
            continue
        station_cands.append(_target_candidate(st, alt, source_station=station,
                                               source_model=model, cross_model=False))
    # 预算门在**选择阶段**就生效：第一名被预算拒绝时继续看下一个合格目标（极低价但
    # 买不起的候选不得让整条路由本 tick 停摆）；结构化 refusal 全部外显。
    chosen, proposal, notes, budget_refusals, budget_gate = _choose_with_budget(
        st, station_cands, intent=intent, cost_before=current["cost_usd"])
    decision["notes"].extend(notes)
    decision["refusals"].extend(budget_refusals)
    station_ranked, station_rejected = _ranked_candidates(station_cands)
    # Top-N 排名（incumbent 一起排序）：异常路由的摘要也要能回答「最优是谁、次优是谁、
    # 被谁挡下」，而不是只给一条动作/一句 deferred。
    decision["ranking"] = _ranking_rows(
        st, station_ranked, station_rejected, primary=chosen or proposal,
        current=current, station=station, provider=provider, model=model,
        canonical=canonical_model(fallback, model))
    if chosen is None and proposal is None and budget_refusals:
        # **所有**同模型候选都被预算闸拒绝：本轮没有可换的路由，但拒绝面必须留在
        # L5（旧行为：`deferred[0].status == budget_exhausted/budget_exceeded`）。
        # 绝不能掉到 L3 跨模型或 L4 电路——「买不起」不是「没有目标」。
        refusal = budget_refusals[0]
        decision["layer"] = "L5_refuse"
        decision["deferred"] = {
            "route_key": route_key, "layer": "L5_refuse", "station_id": station,
            "provider_id": provider, "model": model, "reasons": reasons,
            "status": refusal["reason"], "blocked_by": refusal["reason"],
            "target": {"provider_id": refusal.get("provider_id"),
                       "model": refusal.get("model")},
            "cost_before_usd": current["cost_usd"], "cost_after_usd": None,
            "budget": refusal["budget"], "retry_after": refusal["retry_after"],
            "note": ("{0}：自动付费路由的北京日预算不足，{1} 秒后（北京零点）重新开放；"
                     "同模型 {2} 个候选全部被拒").format(
                         refusal["reason"], refusal["retry_after"],
                         len(budget_refusals)),
            "evidence_cursor": cursor,
        }
        return decision
    cache_only = bool(diag.get("cache_only"))

    def _auto_blocked_by_evidence(chosen_cand):
        """自动换路降级为提案的唯一判据（L2/L3 共用）；False=允许自动。

        证据不足两类：价格证据不可比；Python 慢层缓存诊断未过 v5 门。
        """
        if chosen_cand is None:
            return False
        if incomparable_price is not None:
            decision["notes"].append("incomparable_price:{0}".format(incomparable_price))
            return True
        if cache_proposal_only:
            decision["notes"].append("cache_python_diagnosis_only")
            return True
        return False

    def _cache_deferred(cand, why):
        """缓存慢层无自动动作 → deferred（不静默丢弃，也不自动追高/开电路）。"""
        decision["deferred"] = {
            "route_key": route_key, "layer": "L2_station_swap",
            "station_id": station, "provider_id": provider, "model": model,
            "reasons": reasons, "status": CACHE_REASON,
            "target": ({"provider_id": cand["provider_id"], "model": cand["model"]}
                       if cand else None),
            "cost_before_usd": current["cost_usd"],
            "cost_after_usd": (cand or {}).get("cost_usd"),
            "note": "{0}:{1}".format(CACHE_REASON, why),
            "evidence_cursor": cursor,
        }
        return decision

    def _budget_defers(cand, gate=None):
        """预算观测面 → gate 字典：不产拒绝、不落 deferred，只登记口径。

        gate 可预计算（选择阶段判过同一候选），保证选择结论与落账结论一致。
        """
        gate = gate if gate is not None else _budget_gate(st, cand)
        if gate["budget_note"]:
            decision["notes"].append(gate["budget_note"])
        decision["budget"] = gate["view"]
        return gate

    def _price_benchmark_defers(cand):
        """价格优化的跨站基准门：只有严格更便宜的合格同模型目标才是否决理由。

        平局同属最低价档，选谁由 _rank_key 稳定次序决定，不算次优。
        """
        if intent != "price" or cand is None:
            return False
        bench = price_benchmark(ctx, fallback, source_station=station,
                                canonical_model=canonical_model(fallback, model),
                                workload=workload, now=now,
                                exclude_provider=cand.get("provider_id"),
                                verdicts=st["verdicts"])
        decision["price_benchmark"] = bench
        bench_cost = _num(bench.get("cost_usd"))
        cand_cost = _num(cand.get("cost_usd"))
        if bench_cost is None or (cand_cost is not None and cand_cost <= bench_cost):
            return False
        decision["notes"].append("price_benchmark_lower:{0}".format(
            bench.get("evidence_ref")))
        decision["layer"] = "L0_observe"
        decision["deferred"] = {
            "route_key": route_key, "layer": "L0_observe", "station_id": station,
            "provider_id": provider, "model": model, "reasons": reasons,
            "status": "price_benchmark_lower", "benchmark": bench,
            "target": {"provider_id": cand.get("provider_id"),
                       "model": cand.get("model")},
            "cost_before_usd": current["cost_usd"], "cost_after_usd": cand_cost,
            "note": ("跨站同模型基准更便宜（{0}）：价格优化不自动切到非最低价目标"
                     ).format(bench.get("evidence_ref")),
            "evidence_cursor": cursor,
        }
        return True

    if chosen is not None or proposal is not None:
        cand = chosen or proposal
        if chosen is not None and _price_benchmark_defers(chosen):
            return decision
        budget = _budget_defers(cand, gate=budget_gate)
        target = {"provider_id": cand["provider_id"], "model": cand["model"]}
        # 价格证据不可比（input-only 比值 / 当前代价算不出）→ 只提案：没有同分区可比
        # 证据就证明不了「更便宜」，自动换路会变成凭不可比信号追高（§2.1）。
        # 预算不参与这条判据（2026-11-19 裁定），只随动作带 `budget_note`。
        auto = (chosen is not None and not _auto_blocked_by_evidence(chosen)
                and traffic_ok)
        if not traffic_ok and chosen is not None:
            # 有合格目标但本轮没有 route 流量：只提案（不发布/续租热 overlay）
            decision["notes"].append("overlay_paused_no_traffic")
        if cache_only and not auto and not cache_proposal_only:
            # 合法候选但成本不可比/余额未知/成功率未知：缓存慢层只记 deferred（不自动追高）
            return _cache_deferred(cand, "cost_incomparable")
        actions, proposals = [], []
        selected, also = _select_faces(st, faces)
        provider_models = _provider_models(ctx)
        swap_reason = _layer_reason("station_swap", "rebuild_pool")
        # 备份目标（`fallback_targets`，最多 1 条）：与主目标**同一套**硬门（价格新鲜/
        # 余额/质量/承载/能力/wire 可证/身份不同；预算不是门）。只在主目标真会自动、且它的
        # wire 可证（热 overlay 面成立）时才挂——冷切换没有 relay 侧的 failover 语义。
        backups: list[dict] = []
        if auto and chosen is not None and _overlay_wire(st, chosen) is not None:
            backups, backup_notes = _fallback_targets_for(
                st, primary=chosen, ranked=station_ranked, source_station=station,
                source_provider=provider, source_model=model,
                canonical=canonical_model(fallback, model), intent=intent)
            decision["notes"].extend(backup_notes)
            decision["fallback_targets"] = list(backups)
        # 同模型异站是**唯一**可热改派的面（§3.2）：`role="*"` 要求 canonical 逐字相等，
        # wire 必须可证；证不出则保持冷 station_swap 并外显 `overlay_wire_unproven`
        # （绝不把一个证不出的模型名发布成热路由）。
        overlay, overlay_why = _overlay_entry(
            st, cand, source_station=station, source_model=model, reason=swap_reason,
            evidence_refs=diag["evidence_refs"] + [cand["evidence_ref"]],
            fallback_targets=backups)
        if overlay is None:
            decision["notes"].append(
                "overlay_wire_unproven" if overlay_why == "wire_unproven"
                else "overlay_{0}".format(overlay_why))
        # ---- §3.3 兜底面：本 tick 本来会**发布热 overlay**，但同一目标的上一次发布
        # 已把尝试预算耗尽（guard 的冻结失败记录）→ 换路先试的额度用完了，本 tick 只发
        # **精确源电路**（同一电路 = 保护），绝不又换又熔断。只对故障/紧急意图生效：
        # 价格优化不存在「服务中断」，缓存慢层证据也永不自开电路。
        # 前提之二（§3.4）：本 tick 必须真有**可执行绑定面**（`selected` 非空）。绑定面
        # 不可证时换路额度压根没被上去试过——那是缺证据，不是「换路无效」，拿失败记录
        # 把整条源路由 429 等于用缺证据停服务 → 只 deferred（下面分支判，不回落换路）。
        failure_record = None
        if auto and incomparable_price is None and overlay is not None and intent != "price" \
                and not cache_only and not cache_proposal_only:
            failure_record, _failure_why = _overlay_publish_failure(
                st, station=station, provider=provider, model=model,
                cand=cand, now=now)
        if failure_record is not None:
            action_id = _text(failure_record.get("action_id")) or "unknown"
            decision["notes"].append("overlay_publish_failed:{0}".format(action_id))
            action = None
            if not selected:
                # 可执行绑定面不可证（`binding_roles` 缺席 / 该模型没有绑定行）：既换不了
                # 路也证不出「换路先试已用尽」，连源电路一起闸住。
                blocked_by = "binding_unavailable"
                hold_note = ("热 overlay 发布失败已耗尽尝试预算（{0}）：本 tick 不换路"
                             "（同一失败会复发），且可执行绑定面不可证 → 不发布源电路"
                             ).format(action_id)
            else:
                block, _wire, blocked_by = _breaker_provider(st, station, model)
                if blocked_by is None and _text(block) != _text(
                        failure_record.get("provider_id")):
                    # 记录的源 provider 与路由可证的块名不符：拿它发电路只会挂错身份
                    blocked_by = "source_provider_mismatch"
                hold_note = ("热 overlay 发布失败已耗尽尝试预算（{0}）：本 tick 不换路"
                             "（同一失败会复发），源电路未重复发布（{1}）").format(
                                 action_id, blocked_by or "already_open")
                if blocked_by is None:
                    action = _circuit(reason0 or "overlay_publish_failed",
                                      overlay_failure=failure_record)
            if action is not None:
                decision["action"] = action
                return decision
            decision["layer"] = "L0_observe"
            decision["deferred"] = {
                "route_key": route_key, "layer": "L0_observe",
                "station_id": station, "provider_id": provider, "model": model,
                "reasons": reasons,
                "status": OVERLAY_FAILURE_HOLD_STATUS,
                "blocked_by": blocked_by or decision.get("circuit_blocked")
                or "circuit_held",
                "target": {"provider_id": cand.get("provider_id"),
                           "model": cand.get("model")},
                "overlay_failure": {
                    "action_id": action_id,
                    "ts": failure_record.get("ts"),
                    "error": _text(failure_record.get("error")),
                },
                "note": hold_note,
                "evidence_cursor": cursor,
            }
            return decision
        for face in selected:
            # 私有代码面 / 订阅面：同模型异站也只提案（契约 §4.2：私有不跨域、订阅不迁付费）。
            face_auto = auto and overlay is not None and not _proposal_only(
                face["role"], provider=face.get("provider"),
                provider_models=provider_models)
            extra = {"candidate": cand, "semantics": cand["semantics"],
                     "budget_reservation": budget["reservation"],
                     "budget_note": budget.get("budget_note"),
                     "also_locators": [f["locator"] for f in also]
                     if face is selected[0] else [],
                     "fallback_targets": list(backups)}
            if face_auto and overlay is not None:
                # 只有可自动执行的动作才带发布面：提案永不改运行中的路由
                extra["surface"] = "hot_route"
                extra["overlay_entries"] = [dict(overlay)]
            action = _make_action(
                "station_swap", "model", station_id=station, provider_id=swap_provider,
                model=model, role_locator=face["locator"], target=target,
                reason=swap_reason,
                evidence_refs=diag["evidence_refs"] + [cand["evidence_ref"]],
                cost_before=current["cost_usd"], cost_after=cand["cost_usd"],
                cost_basis="estimated", evidence_cursor=cursor,
                policy_revision=st["revision"],
                requires_human_confirm=not face_auto, extra=extra)
            if face_auto:
                actions.append(action)
            else:
                proposals.append(action)
        if actions:
            decision["layer"] = "L2_station_swap"
            decision["action"] = actions[0]
            decision["extra_actions"] = actions[1:]
            return decision
        if proposals:
            decision["layer"] = "L2_station_swap"
            decision["proposal"] = proposals[0]
            decision["extra_proposals"] = proposals[1:]
            decision["notes"].append("proposal_only")
            if incomparable_price is not None:
                # 只提案的理由必须外显（价格证据不可比 = 无法证明「更便宜」）
                decision["notes"].append(
                    "incomparable_price:{0}".format(incomparable_price))
            return decision
    if not faces:
        # 无真实绑定（注入面在场）→ 明确 blocked_by 语义；旧路径保持 no_role_binding
        decision["notes"].append("swap_unavailable:{0}".format(
            binding_gap or ("no_binding_for_model" if strict_bindings
                            else "no_role_binding")))
    if cache_only:
        # 缓存慢层到此为止：无合法同模型异站 → deferred（swap_unavailable 语义），
        # 绝不自动跨模型（L3）、也绝不因缓存判据开 L4 电路（v5 实时闸是唯一锁）
        return _cache_deferred(None, "swap_unavailable")

    # ---- L3：跨模型 role_swap 已删除（billing guard 不再改角色模型配置）

    # ---- 紧急且预检已解析出合格目标：本 tick 的决定权在下游层（L1/L2/L4）。
    # 正常路径不会停在这里（L2/L3 与预检同源，命中即产动作/提案并提前返回）；这是
    # **分叉保险**：一旦预检与层序的判据将来分叉，也绝不同 tick 又换路又熔断（一个路由
    # 每 tick 只有一个决定），更不把「已有合格目标」误读成「没有合格目标」去开电路。
    if urgent_target is not None and decision["action"] is None \
            and decision["proposal"] is None:
        decision["layer"] = "L0_observe"
        decision["deferred"] = {
            "route_key": route_key, "layer": "L0_observe", "station_id": station,
            "provider_id": provider, "model": model, "reasons": reasons,
            "status": "urgent_target_unresolved",
            "target": {"provider_id": urgent_target.get("provider_id"),
                       "model": urgent_target.get("model")},
            "cost_before_usd": current["cost_usd"],
            "cost_after_usd": urgent_target.get("cost_usd"),
            "note": ("紧急足证 + 合格目标 {0} 已解析，但本 tick 下游层没有产出可执行动作"
                     "（提案/证据降级）：不发布电路（换路优先），留待下一 tick").format(
                         urgent_target.get("evidence_ref")),
            "evidence_cursor": cursor,
        }
        return decision

    # ---- 价格优化：当前路由已是合格集合里的最低价（§2.2）→ 不动、不开电路
    if intent == "price" and incomparable_price is None:
        bench = price_benchmark(ctx, fallback, source_station=station,
                                canonical_model=canonical_model(fallback, model),
                                workload=workload, now=now,
                                verdicts=st["verdicts"])
        decision["price_benchmark"] = bench
        current_cost = _num(current.get("cost_usd"))
        bench_cost = _num(bench.get("cost_usd"))
        # 「已是最低价」必须有对照物：没有任何合格替代时不能宣称最低（那只是「无可比」），
        # 否则会静默吃掉 L4 的精确电路（例如无替代可言的降级路由）。
        if bench_cost is not None and current_cost is not None \
                and current_cost <= bench_cost:
            decision["notes"].append("already_cheapest")
            decision["deferred"] = {
                "route_key": route_key, "layer": "L0_observe",
                "station_id": station, "provider_id": provider, "model": model,
                "reasons": reasons, "status": "already_cheapest",
                "benchmark": bench, "cost_before_usd": current_cost,
                "note": ("当前路由在合格同模型目标里已是最低价（基准：{0}）：价格优化不动"
                         ).format(bench.get("evidence_ref") or "none"),
                "evidence_cursor": cursor,
            }
            return decision

    # ---- L4：没有可承受/兼容替代（或替代被护栏拒绝）→ 最小精确电路
    # 例外 1：只要池内还有活跃 allow 渠道，任何渠道级降级都不得升级为整模型 429；
    # 池内证据（cache 家族 / honest_expensive）即使池已耗尽也只走 L1/L0。
    # 其余“不可信渠道”证据（黑名单/无报价/身份异常）在池耗尽后才允许 last-resort 电路。
    if (has_healthy_channel or pool_only_channel_repair) and incomparable_price is None:
        decision["layer"] = "L0_observe"
        status = "l1_pool_healthy" if has_healthy_channel else "pool_exhausted_no_circuit"
        decision["notes"].append(status)
        decision["deferred"] = {
            "route_key": route_key, "layer": "L0_observe",
            "station_id": station, "provider_id": provider, "model": model,
            "reasons": reasons, "status": status,
            "blocked_by": None if has_healthy_channel else "channel_signal_cannot_open_model_circuit",
            "cost_before_usd": current["cost_usd"],
            "cost_basis": current["basis"],
            "note": ("渠道池仍有健康 allow 渠道：渠道级降级不升级整模型 L4 429"
                     if has_healthy_channel else
                     "池内证据只走 L1 池沉底/出池；池耗尽也不升级整模型 L4 429"),
            "evidence_cursor": cursor,
        }
        if not has_healthy_channel:
            decision.setdefault("findings", []).append({
                "layer": "L0_observe", "kind": "alert", "scope": "model",
                "station_id": station, "provider_id": provider, "model": model,
                "reason": "channel_pool_exhausted",
                "evidence_refs": list(diag.get("evidence_refs") or []),
                "note": ("渠道池已无活跃 allow 渠道：保留降级服务并告警，"
                         "不发布整模型 429；需补池或换路"),
            })
        return decision
    # 例外 2：价格证据不可比时不发布电路（§2.1 只解释/提案）——一条输出较多的诚实行
    # 也能被 input-only 比值算「贵」，自动 429 会误杀真实流量。身份解析照常做（blocked
    # 原因仍要外显成 circuit_blocked，而不是静默 pending）。
    action = _circuit(reason0 or "no_viable_alternative",
                      publish=incomparable_price is None)
    if action is not None:
        decision["action"] = action
        decision["notes"].append("no_viable_alternative")
    else:
        blocked = decision.get("circuit_blocked")
        status = "circuit_blocked" if blocked else "circuit_pending"
        notes_list = list(decision["notes"])
        if incomparable_price is not None:
            notes_list.append("incomparable_price:{0}".format(incomparable_price))
            if blocked is None:
                status = "incomparable_price"
            notes_list.append("价格证据不可比：不发布电路、不自动换路（只解释/提案），"
                              "需人工核对 token 分区/币种/倍率")
        decision["deferred"] = {
            "route_key": route_key, "layer": "L4_circuit_open", "station_id": station,
            "provider_id": provider, "model": model, "reasons": reasons,
            "status": status,
            "blocked_by": blocked,
            "note": ";".join(dict.fromkeys(notes_list)),
            "evidence_cursor": cursor,
        }
    return decision


def _plan_global(st, act) -> tuple[dict | None, list]:
    """global 电路（默认禁用）：需 allowlist + 目标站全部新鲜余额。"""
    ctx = st["context"]
    notes = []
    allow = [_station(s) for s in _as_str_set(_pick(ctx, "global_allow", default=[]))]
    allow = [s for s in allow if s]
    if not allow:
        notes.append("global_disabled:no_allowlist")
        return None, notes
    now = st["now"]
    stale = []
    for station in allow:
        bal = _balance_state(ctx, station, now=now,
                             ttl=st["policy"]["balance_ttl_s"])
        if bal["state"] != "fresh":
            stale.append("{0}:{1}".format(station, bal["state"]))
    if stale:
        notes.append("global_disabled:balance_{0}".format(",".join(sorted(stale))))
        return None, notes
    reason = _text(act.get("reason")) or "runway_low"
    action = _make_action(
        "breaker", "global", station_id=None, provider_id=None, model=None,
        reason=reason, evidence_refs=[_text(act.get("evidence_ref")) or "global"],
        evidence_cursor="global|{0}".format(reason), policy_revision=st["revision"],
        allowlist=["global"] + sorted(allow), requires_human_confirm=False,
        extra={"allow": allow, "global_allow": allow,
               "circuit": {"scope": "global", "reason": reason, "allow": allow}})
    return action, notes


# 已准入流量（请求 seam 的 `request_reservation`）绝不能被慢层 ingest 再预留一次：
# 同一笔真实请求若既有请求预留又有慢层估算预留，预算总额会双计 → 10 USD 闸提前误
# 触发（把还能跑的对话拒掉），站级视图也会答错「钱花在哪」。
#
# 这里只在**记账侧**去重，不改变慢层判据：`BudgetLedger.existing_request_ids` 是
# 账本车道的真值面，口径 = **请求身份足迹**（请求预留/取消/事故的 request_uuid +
# 结算关联的 request_id），助手缺席时才在本地按同一张表扫 `records()`——兜底绝不
# 外推到金额/站的推断。**动作预留（`route_reservation.action_id`）刻意不算**：那是
# 慢层按 route_event id 幂等的估算账，普通 action-kind 重放必须原样流进
# `reserve_many`、由其 record_id 记 `existing`；把它当请求足迹会把普通重放误标成
# `request_owned`（归因错误，冻结契约见 tests/test_billing_guard_runner.py）。
def _request_footprint_fields() -> dict:
    """请求身份足迹的 kind→字段表（真源 billing_budget；缺席用契约字面量）。"""
    from . import billing_budget as bb
    fn = getattr(bb, "request_footprint_fields", None)
    table = fn() if callable(fn) else None
    if isinstance(table, dict) and table:
        return {str(k): str(v) for k, v in table.items()}
    return {
        str(getattr(bb, "KIND_REQUEST_RESERVATION", "request_reservation")): "request_uuid",
        str(getattr(bb, "KIND_REQUEST_CANCEL", "request_cancel")): "request_uuid",
        str(getattr(bb, "KIND_REQUEST_INCIDENT", "request_incident")): "request_uuid",
        str(getattr(bb, "KIND_SETTLEMENT", "route_settlement")): "request_id",
    }

def _existing_request_ids(ledger, request_uuids) -> set[str]:
    """已有请求身份足迹的 request 身份集合（账本助手优先，records 兜底）。

    助手是唯一真值面；不存在时才按同一张 kind→字段表本地扫，两边口径必须一致。
    """
    wanted = {str(u).strip() for u in (request_uuids or ())
              if isinstance(u, str) and u.strip()}
    if ledger is None or not wanted:
        return set()
    fn = getattr(ledger, "existing_request_ids", None)
    if callable(fn):
        found = fn(sorted(wanted))
        return {str(u) for u in (found or ()) if str(u) in wanted} if found else set()
    fields = _request_footprint_fields()
    out: set[str] = set()
    try:
        rows = ledger.records()
    except (OSError, ValueError):
        return set()
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        field = fields.get(str(row.get("kind")))
        if field is None:
            continue
        value = _text(row.get(field))
        if value and value in wanted:
            out.add(value)
    return out

def dedupe_request_reservations(ledger, items) -> dict:
    """ingest 预留项 → 跳过已准入请求的条目（同一笔请求绝不二次预留）。

    只滤请求身份足迹（route_event 的 action_id 即 request_id）；身份不可证 → 保守保留。
    返回 {items, skipped, skipped_ids, checked, source}；source ∈ ledger_helper/
    records_scan/none。
    """
    rows = [item for item in (items or []) if isinstance(item, dict)]
    out = {"items": rows, "skipped": 0, "skipped_ids": [], "checked": 0,
           "source": "none"}
    if ledger is None or not rows:
        return out
    uuids = [item.get("action_id") for item in rows
             if isinstance(item.get("action_id"), str) and item.get("action_id").strip()]
    out["checked"] = len(uuids)
    out["source"] = ("ledger_helper" if callable(getattr(ledger,
                                                         "existing_request_ids", None))
                     else "records_scan")
    known = _existing_request_ids(ledger, uuids)
    if not known:
        return out
    kept: list[dict] = []
    skipped_ids: list[str] = []
    for item in rows:
        action_id = item.get("action_id")
        uuid = action_id.strip() if isinstance(action_id, str) else None
        if uuid and uuid in known:
            out["skipped"] += 1
            if len(skipped_ids) < 20:
                skipped_ids.append(uuid)
            continue
        kept.append(item)
    out["items"] = kept
    out["skipped_ids"] = skipped_ids
    return out

# `<state-dir>/route-balancer-runtime.json`（插件车道发布，慢层 runner 只读）：
# 请求选择器对 `models` 内的**受管路由**拥有目标选择权。慢层 runner 只在**确认
# enforce 读回**（mode="enforce" ∧ 文件新鲜）后跳过与该选择器重叠的自动
# switch/overlay 动作，并把跳过显式记成 reason `request_selector_owned`（绝不静默）。
# 慢层证据收集与电路动作**保持活跃**：本模块只摘 kind∈{station_swap}
# （含它们携带的热 overlay 面），breaker/rebuild_pool 与全部 finding 原样保留。
ROUTE_BALANCER_RUNTIME_NAME = "route-balancer-runtime.json"
ROUTE_BALANCER_TTL_S = 600  # 契约：`started_at` 超 10min 视为 stale（不得据此跳过）
ROUTE_BALANCER_MODES = ("off", "shadow", "enforce")
REQUEST_SELECTOR_OWNED_KINDS = ("station_swap",)
REQUEST_SELECTOR_OWNED_REASON = "request_selector_owned"

def selector_state_dir(context=None):
    """运行态文件的 state dir：context 显式注入 > 预算账本同源解析（env 感知）。

    必须与账本/电路同目录，否则发布写一处、runner 读另一处 → 永远读成缺失。
    """
    ctx = context if isinstance(context, dict) else {}
    for key in ("state_dir", "sdir"):
        text = _text(ctx.get(key))
        if text:
            return Path(text).expanduser()
    from . import billing_budget as bb  # 延迟导入：防 future 循环引用
    resolver = getattr(bb, "_resolve_state_dir", None)
    if resolver is not None:
        try:
            return Path(resolver(None)).expanduser()
        except (OSError, TypeError, ValueError):
            return None
    from .billing_events import state_dir as _events_state_dir
    return Path(_events_state_dir(None)).expanduser()

def interpret_route_balancer_runtime(doc, *, now=None) -> dict:
    """运行态文档 → 归一视图（同一套新鲜度/字段规则）。

    state ∈ {enforce, shadow, off, stale, missing, invalid}；只有 enforce 且新鲜才跳过
    switch/overlay，其余一律 fail-open 回慢层判据。
    """
    out = {"state": "missing", "mode": None, "models": [], "path": None,
           "started_at": None, "age_s": None, "why": None}
    if not isinstance(doc, dict):
        out["state"] = "invalid"
        out["why"] = "non_object"
        return out
    mode = _text(doc.get("mode"))
    mode = mode.lower() if mode else None
    models = doc.get("models")
    if doc.get("schema_version") != 1 or mode not in ROUTE_BALANCER_MODES \
            or not isinstance(models, list) or len(models) != len(
                [m for m in models if _text(m)]):
        out["state"] = "invalid"
        out["mode"] = mode
        out["why"] = "schema_or_fields_invalid"
        return out
    out["mode"] = mode
    out["models"] = [_text(m) for m in models if _text(m)]
    started = _ts(doc.get("started_at"))
    out["started_at"] = doc.get("started_at")
    heartbeat = _ts(doc.get("heartbeat_at"))
    out["heartbeat_at"] = doc.get("heartbeat_at")
    # 心跳优先：运行档每 5min 重写，而 started_at 是进程启动时刻（固定值）。
    # 只用 started_at 会给长期进程误报 stale（>ROUTE_BALANCER_TTL_S）。
    freshness = heartbeat if heartbeat is not None else started
    if freshness is None:
        out["state"] = "invalid"
        out["why"] = "started_at_unparsable"
        return out
    now_ts = _ts(now)
    if now_ts is None or now_ts <= 0:
        now_ts = time.time()
    age = now_ts - freshness
    out["age_s"] = age
    if age > ROUTE_BALANCER_TTL_S:
        # 陈旧运行态不得据此跳过：mode 原样外显，但 state=stale（不产生 owned 集合）
        out["state"] = "stale"
        out["why"] = "started_at_older_than_{0}s".format(ROUTE_BALANCER_TTL_S)
        return out
    out["state"] = mode
    return out

def read_route_balancer_runtime(state_dir=None, *, now=None) -> dict:
    """请求选择器运行态（<state-dir>/route-balancer-runtime.json）→ 归一视图。

    读不到 = missing、解析/字段非法 = invalid（都不跳过）；注入面共用同一实现。
    """
    root = Path(state_dir).expanduser() if state_dir is not None \
        else selector_state_dir(None)
    if root is None:
        return {"state": "missing", "mode": None, "models": [], "path": None,
                "started_at": None, "age_s": None, "why": "state_dir_unresolved"}
    path = Path(root) / ROUTE_BALANCER_RUNTIME_NAME
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {"state": "missing", "mode": None, "models": [], "path": str(path),
                "started_at": None, "age_s": None, "why": None}
    except OSError as exc:
        return {"state": "invalid", "mode": None, "models": [], "path": str(path),
                "started_at": None, "age_s": None,
                "why": "{0}: {1}".format(type(exc).__name__, exc)}
    try:
        doc = json.loads(raw)
    except ValueError as exc:
        return {"state": "invalid", "mode": None, "models": [], "path": str(path),
                "started_at": None, "age_s": None,
                "why": "json_invalid: {0}".format(exc)}
    out = interpret_route_balancer_runtime(doc, now=now)
    out["path"] = str(path)
    return out

def request_selector_owned_models(runtime) -> set[str]:
    """运行态 → 请求选择器拥有的 canonical 模型集（只有新鲜 enforce 才非空）。"""
    if not isinstance(runtime, dict) or runtime.get("state") != "enforce":
        return set()
    return {m for m in (runtime.get("models") or ()) if isinstance(m, str) and m}

def _selector_owned(action, owned, fallback=None) -> bool:
    """该动作是否落在请求选择器拥有的受管路由上（只认 switch/overlay 两类）。

    身份按 canonical 模型判（回退表可用时 wire 别名也算命中）；回滚/撤回不算目标选择。
    """
    if not owned or not isinstance(action, dict):
        return False
    if action.get("kind") not in REQUEST_SELECTOR_OWNED_KINDS:
        return False
    if action.get("revert") or action.get("withdraw"):
        return False
    names = {_text(action.get(key)) for key in ("model", "canonical_model")}
    names.discard(None)
    model = _text(action.get("model"))
    if fallback is not None and model:
        names.add(canonical_model(fallback, model))
    return bool(names & owned)

def _apply_selector_skip(plan, runtime, fallback=None) -> list[dict]:
    """摘除请求选择器拥有的 switch/overlay 动作 → 显式跳过行（reason 码外显）。

    三处可见：request_selector 汇总、deferred（request_selector_owned）与路由摘要；
    层计数同步扣减，绝不能算作已修。
    """
    owned = request_selector_owned_models(runtime)
    block = {"state": (runtime or {}).get("state") if isinstance(runtime, dict) else None,
             "mode": (runtime or {}).get("mode") if isinstance(runtime, dict) else None,
             "models": sorted(owned),
             "reason": REQUEST_SELECTOR_OWNED_REASON, "skipped": []}
    plan["request_selector"] = block
    if not owned:
        return []
    kept: list[dict] = []
    skipped: list[dict] = []
    for act in plan.get("actions") or []:
        if not _selector_owned(act, owned, fallback):
            kept.append(act)
            continue
        row = dict(act)
        row["status"] = REQUEST_SELECTOR_OWNED_REASON
        row["reason_owned"] = row.get("reason")
        row["reason"] = REQUEST_SELECTOR_OWNED_REASON
        # 完成包的 deferred 投影只收 reasons/status/note 等固定键：reason 码必须同时进
        # `reasons`（首项），否则包外只看到「被跳过」而看不到跳过依据。
        row["reasons"] = [REQUEST_SELECTOR_OWNED_REASON] + list(act.get("reasons") or [])
        row["route_key"] = _route_key(_station(act.get("station_id")),
                                      _text(act.get("provider_id")),
                                      _text(act.get("model")))
        row["requires_human_confirm"] = False
        row["note"] = ("request_selector_owned：该模型的受管路由由请求选择器拥有"
                       "（慢层只保留证据收集与电路动作）")
        skipped.append(row)
    if not skipped:
        return []
    plan["actions"] = kept
    for row in skipped:
        plan["deferred"].append(row)
        block["skipped"].append({"action_id": row.get("action_id"),
                                 "kind": row.get("kind"),
                                 "model": _text(row.get("model")),
                                 "layer": row.get("layer")})
        plan["notes"].append("{0}:{1}".format(REQUEST_SELECTOR_OWNED_REASON,
                                              _text(row.get("model")) or "?"))
        layer = row.get("layer")
        if layer in plan.get("layers", {}) and plan["layers"][layer] > 0:
            plan["layers"][layer] -= 1
        key = _route_key(_station(row.get("station_id")),
                         _text(row.get("provider_id")), _text(row.get("model")))
        summary = plan.get("routes", {}).get(key)
        if isinstance(summary, dict):
            summary["status"] = REQUEST_SELECTOR_OWNED_REASON
            summary["reason"] = REQUEST_SELECTOR_OWNED_REASON
            summary["action_id"] = row.get("action_id")
            if row.get("target"):
                summary["target"] = row.get("target")
            notes = summary.setdefault("notes", [])
            tag = "skipped:{0}".format(REQUEST_SELECTOR_OWNED_REASON)
            if tag not in notes:
                notes.append(tag)
    return skipped

def plan_layers(verdicts, policy=None, now=0, context=None, *,
                max_one_per_route: bool = True) -> dict:
    """分层修复编排：同一路由每 tick 只选一个最低可行层的修复动作。

    verdicts 是决策台账（本函数只在 gate 里推进惯性，不写 switches）；policy 原样喂
    gate；context 全部可选。max_one_per_route=False 允许同层多动作（诊断/回填）。
    返回 {layers, actions, proposed, deferred, findings, refusals, routes,
    request_selector, policy, policy_revision, notes}。
    """
    ctx = context if isinstance(context, dict) else {}
    now_ts = float(now or 0)
    fallback = _fallback_data(ctx)
    # 分层 policy 单一真源 = 回退表 JSON 的 policy 块（layer_policy 原始块，含
    # cross_model_roles）；缺键才回退 guard policy → 模块默认，且来源逐键外显。
    pol, pol_sources = layer_policy_with_sources(
        policy, fallback.get("layer_policy") or fallback.get("policy"))
    revision = str(_pick(ctx, "policy_revision", default=1))
    bg = _guard()
    frame_minutes = 60
    if isinstance(policy, dict):
        fm = _num(policy.get("frame_minutes"))
        if fm is not None and fm > 0:
            frame_minutes = int(fm)
    frame_override = _num(_pick(ctx, "frame"))
    frame = (int(frame_override) if frame_override is not None
             else int(now_ts // (60 * frame_minutes)))
    # gate 需要 context["targets"] 才能发 switch（契约禁止无 target 的 switch）：
    # targets 由回退表按「允许角色 + wire 等价 + 已登记站/模型」解析，缺项不编造。
    # gate 必须吃到**合并后的** policy：回退表 JSON 的 route_budget_* / 质量门等
    # 键若只留在 pol 里，判据永远拿不到合并值（2026-11-15 复核 P1）。
    gate_policy = dict(policy) if isinstance(policy, dict) else {}
    for key in LAYER_POLICY_KEYS:
        gate_policy[key] = pol[key]
    gate_ctx = _gate_context(ctx, fallback, pol)
    # 惯性/清洁计数只由**真实 route 流量**推进（计划 §2.4；调度空转不等于新证据）。
    # 权威口径 = `context["new_route_events"]`：charge/price 事件不推进「连续 N 帧」计数——
    # 否则一张迟到账单就能把 clean/pending 计数器推满（用户裁定：无流量不推进计数器）。
    traffic_ok, _traffic_why = _traffic_evidence(ctx)
    gate_ctx["advance_frames"] = bool(traffic_ok)
    actions = list(bg.gate(verdicts, gate_policy, frame, gate_ctx))
    st = {"verdicts": verdicts, "policy": pol, "now": now_ts, "context": ctx,
          "fallback": fallback, "revision": revision,
          "usage": [e for e in (ctx.get("usage") or []) if isinstance(e, dict)],
          "profiles": {}, "workload": None,
          "multi_binding": not max_one_per_route}
    routes, global_acts, station_acts, findings = _diagnose(
        verdicts, actions, fallback=fallback, context=ctx)
    plan = {"layers": {name: 0 for name in LAYERS}, "actions": [], "proposed": [],
            "deferred": [], "findings": list(findings), "refusals": [],
            "routes": {}, "policy": pol, "policy_sources": dict(pol_sources),
            "policy_revision": revision, "notes": [], "optimization": {}}
    if fallback.get("error"):
        plan["notes"].append("fallback_unavailable:{0}".format(fallback["error"]))
    # 走了模块默认的键必须外显（packet 的 plan_notes 直接收它们；不得静默）
    for key in LAYER_POLICY_KEYS:
        if pol_sources.get(key) == "default":
            plan["notes"].append("policy_default:{0}".format(key))

    # ---- 缓存慢层（§2.4/§4.6）：只消费 context["cache"] 的既有证据，不改 v5 闩锁 ----
    cache_slots, cache_summary = cache_diagnosis(ctx, fallback=fallback, now=now_ts)
    plan["cache"] = cache_summary
    for key, slot in cache_slots.items():
        existing = routes.get(key)
        if existing is None:
            routes[key] = slot
            continue
        # 同一路由（站/供应商/模型）：缓存证据只补 reason/ref，不另出一个动作（层序不变）
        for reason in slot["reasons"]:
            if reason not in existing["reasons"]:
                existing["reasons"].append(reason)
        drivers = existing.setdefault("repair_reasons", [])
        for reason in slot.get("repair_reasons") or []:
            if reason not in drivers:
                drivers.append(reason)
        buckets = existing.setdefault("kind_reasons", {})
        for kind, reasons in (slot.get("kind_reasons") or {}).items():
            bucket = buckets.setdefault(kind, [])
            for reason in reasons:
                if reason not in bucket:
                    bucket.append(reason)
        for ref in slot["evidence_refs"]:
            if ref not in existing["evidence_refs"]:
                existing["evidence_refs"].append(ref)
        if not existing.get("repair"):
            # gate 只给观察面（alert）：缓存异常成为唯一修复触发 → 仍只走到 L2（不开电路）
            existing["repair"] = True
            existing["cache_only"] = True
            existing["intent"] = "failure"
        if slot.get("cache_proposal_only"):
            # Python 慢层身份并进已有诊断槽：同样只提案/观察（不得借合并升级为自动）
            existing["cache_proposal_only"] = True
    if cache_summary["state"] in ("unknown", "stale"):
        plan["findings"].append({
            "layer": "L0_observe", "kind": "cache",
            "reason": ("cache_evidence_unavailable" if cache_summary["state"] == "unknown"
                       else "cache_evidence_stale"),
            "model": None,
            "note": "cache:python_{0};carriers={1};stale={2}".format(
                cache_summary["python"], cache_summary["carriers"],
                cache_summary["stale"])})

    # ---- 周期选优（健康路由）：**只**枚举权威绑定源路由，异常槽优先 ----
    # 已存在诊断槽 = 该路由正在修复：健康选优绝不覆盖它的决策权（anomaly precedence）。
    # 槽来自 `binding_roles` + models.yml 库存（缺一不产槽，原因进 plan["optimization"]）。
    opt_slots, opt_report = optimization_routes(st)
    plan["optimization"] = opt_report
    for key in sorted(opt_slots):
        if key in routes and routes[key].get("repair"):
            opt_report["anomaly_precedence"].append(key)
            continue
        routes[key] = opt_slots[key]
        opt_report["slots"] = int(opt_report.get("slots") or 0) + 1
    if opt_report["state"] == "unavailable":
        # 扫描开不起来必须外显（否则「没有健康选优」会被读成「所有路由都已最优」）
        plan["findings"].append({
            "layer": "L0_observe", "kind": "optimization",
            "reason": "optimization_scan_unavailable", "model": None,
            "note": "周期选优未运行：{0}".format(opt_report.get("reason"))})
    elif opt_report["state"] == "disabled":
        plan["notes"].append("optimization_scan_disabled")
    elif opt_report["state"] == "no_traffic":
        # 边车模式：零新证据的 tick 不重算路由（也不续租 overlay）——必须外显，
        # 否则「本轮没有选优结论」会被读成「已确认最优」。
        plan["notes"].append("optimization_scan_no_traffic:{0}".format(
            opt_report.get("reason")))

    for act in global_acts:
        try:
            action, notes = _plan_global(st, act)
        except Exception as exc:  # noqa: BLE001 — 契约拒绝/缺依赖：全局降级为观察面
            action, notes = None, ["invalid_action:{0}: {1}".format(
                type(exc).__name__, exc)]
        plan["notes"].extend(notes)
        if action is not None:
            plan["actions"].append(action)
            plan["layers"][action["layer"]] += 1
            plan["routes"][_route_key(None, None, "*global*")] = {
                "route_key": _route_key(None, None, "*global*"), "layer": action["layer"],
                "status": "action", "reason": action["reason"],
                "action_id": action["action_id"], "notes": notes}
        else:
            plan["findings"].append({
                "layer": "L0_observe", "kind": "breaker", "scope": "global",
                "reason": _text(act.get("reason")), "model": None,
                "note": ";".join(notes) or "global_disabled"})

    for act in station_acts:
        # gate 已用 validate_action 归一；站级电路原样进可执行面（station scope）。
        action = dict(act)
        action["layer"] = action.get("layer") or KIND_LAYER.get(action["kind"],
                                                              "L4_circuit_open")
        plan["actions"].append(action)
        plan["layers"][action["layer"]] += 1
        key = _route_key(action.get("station_id"), None, "*station*")
        plan["routes"][key] = {
            "route_key": key, "layer": action["layer"], "status": "action",
            "reason": action["reason"], "action_id": action["action_id"],
            "notes": ["station_scope_circuit"]}

    for key in sorted(routes):
        try:
            decision = _plan_model(st, routes[key])
        except Exception as exc:  # noqa: BLE001 — 契约拒绝（validate_action）/缺依赖：
            # 该路由降级为待人工并外显原因（fail-closed：绝不静默补字段或伪造 target）
            plan["deferred"].append({
                "route_key": key, "layer": "L0_observe",
                "station_id": routes[key]["station_id"],
                "provider_id": routes[key]["provider_id"],
                "model": routes[key]["model"],
                "reasons": list(routes[key]["reasons"]),
                "status": "invalid_action",
                "note": "{0}: {1}".format(type(exc).__name__, exc)})
            plan["routes"][key] = {
                "route_key": key, "layer": "L0_observe", "status": "invalid_action",
                "reason": (routes[key]["reasons"] or [None])[0],
                "notes": ["{0}: {1}".format(type(exc).__name__, exc)]}
            plan["layers"]["L0_observe"] += 1
            continue
        decision["notes"] = list(dict.fromkeys(decision["notes"]))
        # 决策面新增的 L0 告警（如 channel_pool_exhausted）必须进入 plan.findings；
        # 否则「保留降级服务」的告警只存在于单路由 decision 内，卡片/巡检看不到。
        plan["findings"].extend(decision.get("findings") or [])
        # 预算拒绝（§2.4）与电路拒绝同处 L5 拒绝面：卡片/调用方只看 plan["refusals"]
        plan["refusals"].extend(decision.get("refusals") or [])
        summary = {"route_key": key, "layer": decision["layer"],
                   "reason": (decision["reasons"] or [None])[0],
                   "cost_before_usd": decision["cost_before_usd"],
                   "cost_basis": decision["cost_basis"],
                   "notes": list(decision["notes"])}
        if decision.get("optimization") is not None:
            # 周期选优的 Top-N（incumbent 一起排序）+ 主目标/备份 + 阻断原因：卡片只需读
            # 这一块就能回答「当前是不是最优 / 次优是谁 / 为什么没换」。
            summary["optimization"] = decision["optimization"]
            if decision.get("fallback_targets"):
                summary["fallback_targets"] = list(decision["fallback_targets"])
        if decision.get("ranking"):
            # 异常路由的同一份排序也外显（换路决策可解释，且与周期选优同一口径）
            summary["ranking"] = decision["ranking"]
        if decision["action"] is not None:
            plan["actions"].append(decision["action"])
            summary["status"] = "action"
            summary["action_id"] = decision["action"]["action_id"]
            target = decision["action"].get("target")
            if target:
                summary["target"] = target
            if decision["action"].get("fallback_targets"):
                summary["fallback_targets"] = list(decision["action"]["fallback_targets"])
        for extra in decision.get("extra_actions") or []:
            if max_one_per_route:
                summary["notes"].append("also_bound:{0}".format(
                    extra["role_locator"]["kind"]))
            else:
                plan["actions"].append(extra)
        if decision["proposal"] is not None:
            plan["proposed"].append(decision["proposal"])
            summary["status"] = "proposal"
            summary["action_id"] = decision["proposal"]["action_id"]
            if decision["proposal"].get("target"):
                summary["target"] = decision["proposal"]["target"]
        for extra in decision.get("extra_proposals") or []:
            if max_one_per_route:
                summary["notes"].append("also_bound:{0}".format(
                    extra["role_locator"]["kind"]))
            else:
                plan["proposed"].append(extra)
        if decision["deferred"] is not None:
            plan["deferred"].append(decision["deferred"])
            summary.setdefault("status", decision["deferred"]["status"])
        if "status" not in summary:
            summary["status"] = "observe"
        plan["layers"][decision["layer"]] += 1
        plan["routes"][key] = summary

    # ---- L5：拒绝决策（open 电路 → 该路由被拒）；过期电路进 unverified_release
    seen_routes = set(plan["routes"])
    for entry in _circuit_entries(ctx):
        if str(entry.get("state") or "").lower() != "open":
            continue
        if _circuit_expired(entry, now_ts):
            plan["findings"].append({
                "layer": "L0_observe", "kind": "circuit", "scope": entry.get("scope"),
                "reason": _text(entry.get("reason")), "model": _text(entry.get("model")),
                "note": "circuit_expired_unverified_release"})
            continue
        candidates = [(r["station_id"], r["provider_id"], r["model"])
                      for r in routes.values()
                      if _circuit_matches(entry, station_id=r["station_id"],
                                          provider_id=r["provider_id"], model=r["model"],
                                          context=ctx, fallback=st["fallback"])]
        if not candidates:
            scope = str(entry.get("scope") or "").lower()
            if scope in ("global", "station"):
                # 站/全局电路生效但本轮没有任何诊断路由：绝不能静默 healthy——
                # 卡片刻必须能看到「电路开着」，否则会被误读成已恢复。
                plan["findings"].append({
                    "layer": "L0_observe", "kind": "circuit", "scope": scope,
                    "reason": _text(entry.get("reason")),
                    "station_id": _station(entry.get("station_id")), "model": None,
                    "note": "circuit_open_unrouted"})
                continue
            candidates = [(_station(entry.get("station_id")),
                           _text(entry.get("provider_id")), _text(entry.get("model")))]
        for station, provider, model in candidates:
            route_key = _route_key(station, provider, model)
            refusal = _refusal(entry, station_id=station, provider_id=provider,
                               model=model, now=now_ts)
            plan["refusals"].append(refusal)
            if route_key not in seen_routes:
                plan["routes"][route_key] = {
                    "route_key": route_key, "layer": "L5_refuse",
                    "status": "refusing", "reason": refusal["reason"],
                    "notes": ["circuit_open"]}
                seen_routes.add(route_key)
    plan["refusals"].sort(key=lambda r: (str(r.get("station_id")), str(r.get("model"))))
    # ---- 请求选择器所有权（§3 慢层/选择器分工）----
    # 只在**新鲜 enforce 读回**后摘除与该选择器重叠的 switch/overlay 动作（显式记
    # `request_selector_owned`）；证据收集、findings、L1 池与电路动作全部保留。
    runtime = ctx.get("route_balancer_runtime")
    if isinstance(runtime, dict):
        if "state" not in runtime:
            # 注入的是运行态**文档**（文件形状）→ 走同一套判据归一（不另立口径）
            runtime = interpret_route_balancer_runtime(runtime, now=now_ts)
    else:
        runtime = read_route_balancer_runtime(selector_state_dir(ctx), now=now_ts)
    _apply_selector_skip(plan, runtime, st.get("fallback"))
    # ---- 能力/边界证据缺失外显（计划 §3.3 L2/L3 前置筛）----
    # `_capability_conflict` 对未知字段返回 None（未知≠不兼容），所以「空表」绝不能
    # 静默当成「无冲突」：只要本轮真出了跨站/跨模型动作或提案，就必须有一条 finding。
    if not _capabilities_declared(ctx):
        screened = sorted({str(a.get("model")) for a in
                           plan["actions"] + plan["proposed"]
                           if a.get("kind") == "station_swap"})
        if screened:
            plan["findings"].append({
                "layer": "L0_observe", "kind": "capability", "scope": "model",
                "reason": "capabilities_unavailable", "model": None,
                "note": ("capabilities 未声明：{0} 的协议/工具/图片/上下文上限都无法"
                         "证明兼容（未声明不得当无冲突）").format(",".join(screened))})
    plan["actions"].sort(key=lambda a: (LAYER_RANK.get(a.get("layer"), 9),
                                        str(a.get("model")), a.get("action_id") or ""))
    plan["proposed"].sort(key=lambda a: (LAYER_RANK.get(a.get("layer"), 9),
                                         str(a.get("model")), a.get("action_id") or ""))
    return plan



def _now_iso(now=None) -> str:
    if now is None:
        return datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    return datetime.datetime.fromtimestamp(float(now)).astimezone().isoformat(timespec="seconds")


def _day_start_ts(now_ts: float) -> float:
    """北京日界（固定 +08:00，无夏令时）当日 00:00 的 epoch 秒。

    显式 +08:00 不依赖宿主时区；L1 pin 与 L2-L4 switch 共用这一份日界。
    """
    local = datetime.datetime.fromtimestamp(float(now_ts), BEIJING_TZ)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
