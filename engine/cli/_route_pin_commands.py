"""a6api_route_pin 报表格式化、CLI 子命令（plan/apply/doctor）与入口分发子模块。

零循环依赖：不导入 ``a6api_route_pin``，所有可 monkeypatch 常量与钩子均通过显式
``rp`` 门面参数读取。
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from .. import a6api_scope, pool_preview
from ..channel_ranker import DEFAULT_REPLACE_GAIN


def _fmt_config_override(entry: dict) -> str:
    """plan/apply 输出的 [override: field=value ...] 标注（无 override 返回空串）。"""
    cfg = entry.get("config_overrides") or {}
    if not cfg:
        return ""
    return " [override: " + ", ".join(f"{k}={v!r}" for k, v in cfg.items()) + "]"


def _fmt_action(a: dict) -> str:
    op = a["op"]
    if op == "create":
        chans = [c.get("channel_id") for c in a.get("channels") or []]
        suffix = f" channels={chans}" if chans else ""
        return f"create subscription（严格门槛{suffix}）"
    if op == "update_config":
        parts = [f"{d['field']}: {d['live']!r} → {d['desired']!r}" for d in a["drift"]]
        return f"update config sub={a['sub_id']} [{'; '.join(parts)}]"
    if op == "add_member":
        return f"add member {a['channel_id']} sub={a['sub_id']}"
    if op == "remove_member":
        return f"remove member {a['channel_id']} sub={a['sub_id']}"
    if op == "note":
        return f"note: {a['detail']}"
    return json.dumps(a, ensure_ascii=False)


def _print_snapshot_header(rp: Any, rows: list[dict], path: "str | Path") -> float | None:
    """plan/apply 共用快照行（F13 龄期门：>SNAPSHOT_STALE_HOURS 标 stale，不自动刷新）。"""
    age = rp.snapshot_age_hours(path)
    print(
        f"渠道快照 {len(rows)} 行（{path}），"
        f"snapshot_age_h={'unknown' if age is None else f'{age:.1f}'}"
    )
    if age is None:
        print("  ⚠ 快照龄期未知（文件不可 stat）：价格/可用性证据可能已过期")
    elif age > rp.SNAPSHOT_STALE_HOURS:
        print(
            f"  ⚠ snapshot stale：龄期 {age:.1f}h > {rp.SNAPSHOT_STALE_HOURS:g}h"
            "（只告警不自动刷新——需要时手动 refresh-channels 覆盖归档快照）"
        )
    return age


def _print_measured_hits(report: dict) -> None:
    """plan/apply/refresh-channels 共用：实测命中证据一览。"""
    groups = report.get("groups") or []
    hits = report.get("hits") or {}
    used = sum(len(scoped) for scoped in hits.values())
    window_h = (report.get("window_s") or 0) / 3600.0
    head = (
        f"实测命中证据（本地事件账本，窗口 {window_h:g}h，样本门 "
        f"{report.get('min_events')}，协议 {report.get('protocol')}，"
        f"账本事件 {report.get('events')}）"
    )
    if not groups:
        print(f"{head}：无可用分组（排序/停页沿用声明命中/未知=0）")
    else:
        print(f"{head}：可用组 {used}/{len(groups)}")
        for group in groups[:8]:
            hit = group.get("hit")
            shown = (
                f"{hit * 100:.1f}%"
                if hit is not None
                else f"未知（{group.get('why')}）"
            )
            print(
                f"  - {group.get('model')} #{group.get('channel_id')} "
                f"n={group.get('events')} hit={shown}"
            )
        if len(groups) > 8:
            print(f"  - …其余 {len(groups) - 8} 组（明细见事件账本）")
    skipped = report.get("skipped") or {}
    dropped = {key: value for key, value in skipped.items() if value}
    if dropped:
        print("  未上账证据: " + ", ".join(f"{k}={v}" for k, v in sorted(dropped.items())))
    for note in report.get("notes") or ():
        print(f"  ⚠ {note}")


def _measured_for_command(rp: Any, args: argparse.Namespace, models: list[str]) -> dict:
    """命令层取实测命中证据；`--no-measured-hits` 显式回到声明命中口径。"""
    if getattr(args, "no_measured_hits", False):
        empty = rp.measured_hit_evidence([])
        empty.update({
            "notes": ["--no-measured-hits：跳过本地账本实测命中回填"],
            "events": 0,
            "since_ts": None,
            "window_s": 0.0,
        })
        return empty
    return rp.load_measured_hits(models)


def scope_report(
    rp: Any,
    models: list[str],
    subs_by_model: dict[str, list[dict]],
    *,
    registry: list[str] | None = None,
) -> dict:
    """本轮巡检范围（plan 的 machine-readable 头行；只读，不写平台）。"""
    registry = rp.load_model_ids() if registry is None else list(registry)
    foreign: list[dict] = []
    unmanaged: set[int] = set()
    for model in sorted((m for m in subs_by_model if m), key=str):
        if a6api_scope.is_ours(model, registry):
            continue
        for sub in subs_by_model.get(model) or []:
            foreign.append({"subscription_id": sub.get("id"), "model": model})
            ids = rp._member_ids(sub)
            unmanaged.update(ids or [])
    return {
        "models": list(models),
        "foreign_subscriptions": foreign,
        "unmanaged_channels": len(unmanaged),
    }


def scope_findings(
    rp: Any,
    models: list[str],
    subs_by_model: dict[str, list[dict]],
) -> list[dict]:
    """我方订阅的成员/策略自检（findings 不是 error：不改退出码、不阻断 apply）。"""
    out: list[dict] = []
    for model in models:
        for sub in subs_by_model.get(model) or []:
            manual = (
                sub.get("auto_pool_enabled") is False
                or rp._pool_mode(sub) == rp.MANUAL_MODE
            )
            missing: list[str] = []
            for field in rp.SCOPE_POOL_FIELDS:
                if field not in sub:
                    missing.append(field)
                elif sub.get(field) is None and not (
                    field == "min_cache_hit_rate_bps" and manual
                ):
                    missing.append(field)
            if missing:
                out.append({
                    "code": rp.FINDING_POOL_FIELD,
                    "status": rp.FINDINGS_STATUS,
                    "model": model,
                    "subscription_id": sub.get("id"),
                    "fields": missing,
                    "detail": "池策略字段缺失: " + ", ".join(missing),
                })
            defects = rp._member_defects(sub)
            if defects:
                out.append({
                    "code": rp.FINDING_MEMBER_UNKNOWN,
                    "status": rp.FINDINGS_STATUS,
                    "model": model,
                    "subscription_id": sub.get("id"),
                    "defects": defects,
                    "detail": "成员身份不可判定（本轮禁写）: " + ", ".join(defects),
                })
    return out


def snapshot_ts_by_model(rp: Any, rows: list[dict]) -> dict[str, float]:
    """每模型快照的最旧观测时刻（plan/apply 同一因果新鲜度口径）。"""
    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        model = row.get("model_name")
        if not model:
            continue
        obs_ts = rp._pool_ops_mod._epoch_of(row.get("observed_at"))
        if obs_ts is not None and obs_ts > 0:
            prev = out.get(model)
            out[model] = obs_ts if prev is None else min(prev, obs_ts)
    return out


def plan_report(
    rp: Any,
    models: list[str],
    subs_by_model: dict[str, list[dict]],
    *,
    targets_by_model: dict[str, dict] | None = None,
    candidates_by_model: dict[str, list[dict]] | None = None,
    gates_by_model: dict[str, dict] | None = None,
    calibrations_by_model: dict[str, dict] | None = None,
    stale_gates: bool = False,
    stale_by_model: dict[str, str] | None = None,
    snapshot_ts_by_model: dict[str, float] | None = None,
    quick_fix: bool = False,
    lazy_pool: bool = False,
    replace_gain: float = DEFAULT_REPLACE_GAIN,
) -> dict:
    """plan 的完整结果（打印面与机器可读面同一份数据，绝不各算一套）。"""
    return {
        "scope": rp.scope_report(models, subs_by_model),
        "findings": rp.scope_findings(models, subs_by_model),
        "reconcile": rp.reconcile_plan(
            models,
            subs_by_model,
            targets_by_model=targets_by_model,
            candidates_by_model=candidates_by_model,
            gates_by_model=gates_by_model,
            calibrations_by_model=calibrations_by_model,
            stale_gates=bool(stale_gates),
            stale_by_model=stale_by_model,
            snapshot_ts_by_model=snapshot_ts_by_model,
            quick_fix=bool(quick_fix),
            lazy_pool=bool(lazy_pool),
            replace_gain=replace_gain,
        ),
    }


def evaluate_pool_inputs(
    rp: Any,
    rows: list[dict],
    models: list[str],
    *,
    denylist: dict | None = None,
    measured_hit=None,
    peak_ctx: dict | None = None,
    force_recovery: bool = False,
) -> tuple[dict, dict]:
    """plan/apply 唯一的判读入口：同一份快照/命中/峰谷 → (只读建议, 动态门槛)。"""
    suggested, _candidates = rp._select_pins(
        rows, models, denylist=denylist, measured_hit=measured_hit, peak_ctx=peak_ctx
    )
    gates: dict[str, dict] = {}
    for model in models:
        gate = rp.derive_pool_gates(
            rows,
            model,
            measured_hit=measured_hit,
            peak_ctx=peak_ctx,
            force_recovery=force_recovery,
        )
        if gate:
            gates[model] = gate
    return suggested, gates


def _fmt_gate(rp: Any, gate: dict) -> str:
    """动态池门槛的单行判读文本（plan/apply 逐字共用）。"""
    if "candidates" not in gate:
        return (
            f"平台池门槛：max_ratio={gate.get('max_ratio')} "
            f"min_cache_hit_rate_bps={gate.get('min_cache_hit_rate_bps')}"
        )
    text = (
        f"动态池门槛：max_ratio={gate['max_ratio']} "
        f"min_cache_hit_rate_bps={gate['min_cache_hit_rate_bps']} "
        f"（候选 {gate['candidates']} → 合格 {gate['count']} 条，目标 "
        f"{rp.POOL_TARGET_MIN}–{rp.POOL_TARGET_MAX}"
    )
    if "mean_ttft_ms" in gate:
        text += f"，均 p50_ttft={gate['mean_ttft_ms']:g}ms"
    if gate.get("peak_priced"):
        text += "；峰谷价按 24h 最坏倍率计入"
    if gate.get("recovery"):
        prev = gate.get("recovery_from") or {}
        widened = "（收带也放宽）" if gate.get("recovery_widened_ratio") else "（仅降缓存地板）"
        text += (
            f"；⚠ 零池兜底放宽{widened}：原 max_ratio={prev.get('max_ratio')} "
            f"min_cache_hit_rate_bps={prev.get('min_cache_hit_rate_bps')}"
        )
    return text + "）"


def _print_scope(report: dict) -> None:
    """plan 头部的范围/自检输出（外来订阅与 findings；只提示，不自动处置）。"""
    scope = report["scope"]
    findings = report["findings"]
    print(
        f"scope：候选模型 {len(scope['models'])} 个；"
        f"外来订阅 {len(scope['foreign_subscriptions'])} 个（models.yml 未登记）；"
        f"其成员渠道 {scope['unmanaged_channels']} 个（不接管）"
    )
    if scope["foreign_subscriptions"]:
        detail = ", ".join(
            f"{f['model']}（sub id={f['subscription_id']}）"
            for f in scope["foreign_subscriptions"]
        )
        print(
            f"⚠ 已摘牌：live 仍有 {len(scope['foreign_subscriptions'])} 个"
            f" models.yml 未登记的订阅 —— {detail}"
        )
        print(
            "  本工具不接管这些 subscription（plan 只提示，不自动删）。"
            "确认后人工清理：控制台删除，或后续显式清理命令（尚未实现，勿假定可用）。"
        )
    if findings:
        print(f"findings {len(findings)} 条（非 error，不阻断收敛判定）:")
        for f in findings:
            print(
                f"  - [{f['code']}] model={f['model']} sub={f['subscription_id']}"
                f" {f['detail']}"
            )
    else:
        print("findings 0 条（我方订阅池策略字段齐全，成员面可判定）")


def _current_peak_ctx(rp: Any, now_ts: float | None = None) -> dict:
    """加载本机峰谷画像并附带打分时刻 now/hour（画像缺失时优雅降级为 profile=None）。"""
    ts = time.time() if now_ts is None else float(now_ts)
    try:
        prof = rp.load_peak_profile()
    except Exception:  # noqa: BLE001
        prof = None
    return {"profile": prof, "hour": int(ts + 8 * 3600) % 86400 // 3600, "now": ts}


def cmd_plan(rp: Any, args: argparse.Namespace) -> int:
    auth = rp.resolve_account_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    token_name = rp.resolve_token_name(args, auth)
    with rp._account_context(auth):
        models = rp.resolve_models(args)
        if getattr(args, "active_only", False) and not models:
            print("A6API plan（--active-only）：窗口内无活跃 A6API 模型，跳过巡检（零请求）")
            return 0
        from .. import peer_sync as _peer_sync

        peer_frame = _peer_sync.load_peer_frame()
        rows = rp.load_channels(rp._read_channels_path(args.channels))
        rows, _adopted_snaps = _peer_sync.merge_fresher_peer_channels(rows, models=models)
        measured = rp.merge_peer_measured_hits(
            rp._measured_for_command(args, models), models, peer_frame=peer_frame
        )
        peak_ctx = rp._current_peak_ctx()
        rp.evaluate_pool_inputs(rows, models, denylist=None, measured_hit=measured, peak_ctx=peak_ctx)
        mtok = getattr(auth, "model_token", "") or ""
        token_id = (
            rp.find_token_id(args.base, sess, uid, token_name, model_token=mtok)
            if mtok
            else rp.find_token_id(args.base, sess, uid, token_name)
        )
        subs = rp.fetch_subscriptions(args.base, sess, uid, token_id)
        subs_by_model: dict[str, list[dict]] = {}
        for sub in subs:
            subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
        live_rows = rp._pool_ops_mod.overlay_live_member_stats(rows, subs_by_model)
        suggested, display_gates = rp.evaluate_pool_inputs(
            live_rows, models, denylist=None, measured_hit=measured, peak_ctx=peak_ctx
        )
        perf_evidence = rp.recent_perf_evidence()
        hard_denied_by_model, overcharge_denied, slow_denied, soft_denied_by_model = (
            rp.resolve_peer_guarded_exclusions(
                live_rows,
                models,
                perf_evidence=perf_evidence,
                measured_hit=measured,
                peer_frame=peer_frame,
            )
        )
        excluded_bleed_peers = {
            m: (
                hard_denied_by_model[m]
                | set(overcharge_denied.get(m) or ())
                | set(slow_denied.get(m) or ())
            )
            for m in models
        }
        in_pool_sched_by_model: dict[str, set[int]] = {}
        for m, m_subs in subs_by_model.items():
            if not m_subs:
                continue
            sub0 = pool_preview.canonical_subscription(m_subs) or m_subs[0]
            in_pool_sched_by_model[m] = (
                set(rp._pool_ops_mod._schedulable_member_ids(sub0) or ())
                - set(rp._pool_ops_mod._cooling_member_ids(sub0))
            )
        cost_bleed = rp._pool_ops_mod.detect_cost_bleed_channels(
            rp._pool_ops_mod.load_a6api_charge_rows(),
            live_rows,
            subs_by_model,
            excluded_peers_by_model=excluded_bleed_peers,
        )
        targets = rp.member_targets(
            live_rows,
            models,
            denylist=None,
            measured_hit=measured,
            peak_ctx=peak_ctx,
            recent_multipliers_by_model=rp.recent_multipliers_by_model(
                models, evidence=perf_evidence, peer_frame=peer_frame
            ),
            overcharge_denied_by_model=overcharge_denied,
            slow_denied_by_model=slow_denied,
            cost_bleed_by_model=cost_bleed,
            in_pool_sched_by_model=in_pool_sched_by_model,
            hard_denied_by_model=hard_denied_by_model,
            soft_denied_by_model=soft_denied_by_model,
            peer_frame=peer_frame,
        )
        allow_create = bool(getattr(args, "allow_create", False))
        quick_fix = bool(getattr(args, "force_recovery", False))
        demand_window = int(getattr(args, "demand_window", 0) or 0)
        is_lazy = not (quick_fix or demand_window <= 0)
        replace_gain = (
            rp.DEFAULT_REPLACE_GAIN
            if not is_lazy
            else rp._pool_ops_mod.STATELESS_REPLACE_GAIN
        )
        stale_by_model = rp.model_evidence_notes(rows, models)
        if stale_by_model:
            stale_summary = ", ".join(
                f"{m}:{note}" for m, note in sorted(stale_by_model.items())
            )
            print(
                f"  ⚠ 报价证据不足（{stale_summary}）：证据缺失/过期的模型暂停常规"
                "成员写；不伪造观测时间，也不把「未知」当成「不合格」去删成员",
                file=sys.stderr,
            )
        calibrations = {m: rp.calibrate_strict_gate(rows, m) for m in models}
        report = rp.plan_report(
            models,
            subs_by_model,
            targets_by_model=targets,
            calibrations_by_model=calibrations,
            stale_by_model=stale_by_model,
            snapshot_ts_by_model=None if not is_lazy else rp.snapshot_ts_by_model(rows),
            quick_fix=quick_fix,
            lazy_pool=is_lazy,
            replace_gain=replace_gain,
        )
        plan = report["reconcile"]
        for model in models:
            if model not in subs_by_model and not allow_create:
                entry = plan[model]
                entry["actions"] = [a for a in entry["actions"] if a.get("op") != "create"]
                entry["reconciled"] = not entry["actions"]

        print(f"token_id={token_id}（name={token_name}）模型 {len(models)} 个")
        rp._print_snapshot_header(rows, args.channels)
        rp._print_measured_hits(measured)
        rp._print_scope(report)
        gates = rp.STRICT_POOL_GATES
        print(
            f"写面：严格门槛 config（auto_pool_enabled={gates['auto_pool_enabled']} / "
            f"min_ratio={gates['min_ratio']} / max_ratio={gates['max_ratio']} / "
            f"bps={gates['min_cache_hit_rate_bps']}；STRICT_POOL_GATES 单一真源）"
            "+ 目标成员集合（先加后删，删后 ≥2 可调度）"
        )
        for model in models:
            entry = plan[model]
            print(
                f"\n[{model}]{rp._fmt_config_override(entry)} mode={entry['mode']} "
                f"live_subs={entry['subscription_count']}"
            )
            g = display_gates.get(model)
            if g:
                print(f"  {rp._fmt_gate(g)}（诊断：派生门槛不写平台）")
            if entry.get("evidence", {}).get("stale"):
                print(
                    f"  ⚠ 证据过期/缺失（{entry['evidence']['note']}）："
                    "本轮常规成员写暂停（不猜、不伪造观测时刻）"
                )
            target = entry.get("target") or {}
            print(
                f"  目标成员（{target.get('source')}，{target.get('width')} 条）："
                f"{target.get('members')}"
            )
            if target.get("degraded"):
                print(
                    f"  ⚠ 目标池降级：{'；'.join(target.get('degradations') or []) or '候选不足'}"
                    "（只补位不删）"
                )
            if entry.get("members", {}).get("current"):
                print(
                    f"  当前成员：{entry['members']['current']}"
                    f" 可调度：{entry['members']['schedulable']}"
                )
            if entry.get("members", {}).get("removed"):
                print(
                    f"  removed_at 历史（不算成员、绝不回传）：{entry['members']['removed']}"
                )
            if entry.get("member_holds"):
                print(f"  保留（反向保护/池底）：{entry['member_holds']}")
            want = suggested.get(model) or []
            if want:
                print(f"  建议渠道（只读，不写平台）：{want}")
            else:
                print("  建议渠道（只读）：无合格候选（快照无行/成功率不足/名单门拦截）")
            if model not in subs_by_model and not allow_create:
                print("  ! needs_provisioning：共享 token 下不自动创建，需显式 seed/--allow-create")
                continue
            if entry.get("blocked"):
                print(f"  ! blocked:{entry['blocked']}（只报告，零写）")
            elif entry["reconciled"] and not (
                entry.get("evidence", {}).get("stale") or target.get("degraded")
            ):
                suffix = " + config override" if entry["config_overrides"] else ""
                print(f"  ✓ 已收敛（严格门槛 config{suffix} + 目标成员集合）")
            elif entry["reconciled"]:
                print(
                    "  · 无本轮动作，但**未收敛**："
                    + (
                        "证据过期/缺失"
                        if entry.get("evidence", {}).get("stale")
                        else "目标池降级（候选不足）"
                    )
                    + "，留待有证据的周期"
                )
            for a in entry["actions"]:
                print(f"  - {rp._fmt_action(a)}")
        return 0


def _fail(command: str, message: str, code: int = 2) -> int:
    """统一失败出口：stderr 两行可诊断文本 + 返回 code（绝不打印凭据值）。"""
    print(f"error[{command}]: {message}", file=sys.stderr)
    if command == "apply":
        print(
            f"a6api_route_pin apply: exit {code}（顶部失败，逐模型未执行，未写平台）",
            file=sys.stderr,
        )
    else:
        print(
            f"a6api_route_pin {command}: exit {code}（未完成，未写平台）",
            file=sys.stderr,
        )
    return code


def cmd_apply(rp: Any, args: argparse.Namespace) -> int:
    """apply 入口：单写主节点裁决 + 本机互斥 + `--read-only`；收敛在 `_cmd_apply_locked`。"""
    if not getattr(args, "read_only", False):
        from .. import a6api_pool_writer

        writer = a6api_pool_writer.pool_writer_decision()
        if not writer["allowed"]:
            print(
                f"[apply] standby_skip: primary={writer['primary_host']} "
                f"age={writer['primary_age_s']}s<=ttl={int(writer['lease_ttl_s'])}s "
                f"({writer['reason']}; 本机跳过订阅池写回)",
                file=sys.stderr,
            )
            return 0
    lock = rp._ApplyLock(rp._apply_state_dir())
    try:
        lock.__enter__()
    except BlockingIOError as exc:
        print(
            f"[apply] apply_busy: route_apply.lock 被 pid={exc} 持有"
            "（本机另一个 apply 正在跑）",
            file=sys.stderr,
        )
        return 2
    try:
        if getattr(args, "read_only", False):
            return rp._cmd_apply_locked(args)
        with rp._WriteLock():
            return rp._cmd_apply_locked(args, write_lock_held=True)
    finally:
        lock.__exit__()


def cmd_doctor(rp: Any, args: argparse.Namespace) -> int:
    """池健康巡检：只读订阅的当前手动成员，不发 1-token 探针、不产生需求。"""
    from .._host_bridge import get_magpie_projection

    _mp_mod = get_magpie_projection()
    _disabled = getattr(_mp_mod, "DISABLED_MODEL_IDS", frozenset()) if _mp_mod is not None else frozenset()

    auth = rp.resolve_account_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    token_name = rp.resolve_token_name(args, auth)
    with rp._account_context(auth):
        models = [m for m in rp.resolve_models(args) if m not in _disabled]
        if getattr(args, "active_only", False) and not models:
            print("[doctor] --active-only：窗口内无活跃 A6API 模型，跳过巡检（零请求）")
            return 0
        mtok = getattr(auth, "model_token", "") or ""
        token_id = (
            rp.find_token_id(args.base, sess, uid, token_name, model_token=mtok)
            if mtok
            else rp.find_token_id(args.base, sess, uid, token_name)
        )
        subs_by_model: dict[str, list[dict]] = {}
        for sub in rp.fetch_subscriptions(args.base, sess, uid, token_id):
            subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
        anomalies: list[str] = []
        degraded: list[str] = []
        unknown: list[str] = []
        for model in models:
            sub = pool_preview.canonical_subscription(subs_by_model.get(model))
            if sub is None:
                print(f"[missing] {model} 无订阅")
                continue
            mode = pool_preview.pool_mode(sub)
            if mode == "unknown":
                unknown.append(model)
                print(f"[UNKNOWN] {model} 池模式不可判定（门槛签名残缺）")
                continue
            if mode == "auto":
                matched = pool_preview.observed_matched(sub)
                if matched is None:
                    unknown.append(model)
                    print(f"[UNKNOWN] {model} auto 池 preview 缺 matched_count")
                elif matched < 1:
                    anomalies.append(model)
                    print(f"[POOL-EMPTY] {model} auto 池 matched=0")
                else:
                    print(f"[ok] {model} auto 池 matched={matched}")
                continue
            members = pool_preview.platform_members(sub)
            preview_matched = pool_preview.observed_matched(sub)
            diag = "" if preview_matched is None else f" (auto preview={preview_matched})"
            if members is None:
                unknown.append(model)
                defects = ", ".join(pool_preview.manual_member_defects(sub)) or "来源不明"
                print(f"[UNKNOWN] {model} 手动成员面不可判定：{defects}")
                continue
            schedulable = [m.channel_id for m in pool_preview.manual_members(sub) if m.route_effective]
            cooling = set(rp._pool_ops_mod._cooling_member_ids(sub))
            healthy_sched = [cid for cid in schedulable if cid not in cooling]
            if not members or str(sub.get("health_status") or "").lower() == "all_down" or not healthy_sched:
                anomalies.append(model)
                cool_note = f"（冷却中 {sorted(cooling)}）" if cooling else ""
                print(f"[POOL-EMPTY] {model} 无健康可调度成员{cool_note}{diag}")
            elif len(healthy_sched) < pool_preview.MEMBER_MIN:
                degraded.append(model)
                cool_note = f"（冷却中 {sorted(cooling)}）" if cooling else ""
                print(
                    f"[DEGRADED] {model} 成员 {len(members)} 条 {members}，"
                    f"健康可调度 {len(healthy_sched)} 条 <{pool_preview.MEMBER_MIN}{cool_note}{diag}"
                )
            else:
                print(f"[ok] {model} 成员 {len(members)} 条，可调度 {len(schedulable)} 条{diag}")
        for c in rp._circuit_open_entries():
            print(
                f"[CIRCUIT-OPEN] {c['model']} {c['reason']} "
                f"epoch={c['observation_epoch']} "
                f"龄期={c['age_min']}min（{c['state_note']}）"
            )
        if unknown:
            print(f"[doctor] {len(unknown)} 个模型无法判定: {unknown}")
        if degraded:
            print(
                f"[doctor] {len(degraded)} 个模型降级（可调度成员 "
                f"<{pool_preview.MEMBER_MIN}）: {degraded}"
            )
        if not anomalies:
            return 1 if degraded else 0
        print(f"[doctor] {len(anomalies)} 个模型池空: {anomalies}")
        if getattr(args, "fix", False):
            cmd = [
                sys.executable,
                str(Path(rp.__file__).resolve()),
                "apply",
                "--models",
                ",".join(anomalies),
                "--force-recovery",
                "--base",
                args.base,
            ]
            if getattr(args, "account", None):
                cmd += ["--account", str(args.account)]
            print("[doctor] 恢复: " + " ".join(cmd[1:]))
            print(f"[doctor] 恢复命令退出码 {subprocess.call(cmd)}")
        return 1


def build_parser(rp: Any) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="a6api_route_pin",
        description=(
            "A6API 智能池 subscription reconcile（不固定渠道）"
            "（plan 只读 / apply 收敛 / refresh-channels 快照刷新）"
        ),
    )
    sub = ap.add_subparsers(dest="command")
    default_channels = rp.DEFAULT_CHANNELS
    default_token = rp.DEFAULT_TOKEN_NAME
    default_base = rp.DEFAULT_BASE
    for name in ("plan", "apply"):
        p = sub.add_parser(name)
        p.add_argument(
            "--channels",
            default=str(default_channels),
            help=f"渠道快照 JSON（默认 {default_channels.name}）",
        )
        p.add_argument(
            "--models",
            help=(
                "逗号分隔收窄；默认我们的模型"
                "（models.yml A6API，经 a6api_scope.our_models 去空/去重）"
            ),
        )
        p.add_argument(
            "--all-models",
            action="store_true",
            help=(
                "退回旧全量行为：models.yml A6API 原始 models[].id 全量"
                "（不去重、不过滤空 id 之外的任何口径），供对照/排障"
            ),
        )
        p.add_argument(
            "--active-only",
            action="store_true",
            help="仅覆盖近期有 Magpie usage.jsonl 流量的活跃 A6API 模型（零流量跳过）",
        )
        p.add_argument(
            "--account",
            default=None,
            help="指定 A6API 账号 id（默认自动解析当前活跃账号）",
        )
        p.add_argument(
            "--token-name",
            default=default_token,
            help=f"目标令牌名（默认 {default_token}）",
        )
        p.add_argument(
            "--no-measured-hits",
            action="store_true",
            help=(
                "不读本地事件账本的实测命中回填（只用快照声明命中；"
                "复现历史排序/排除账本证据干扰时用）"
            ),
        )
        p.add_argument("--base", default=default_base)
        p.add_argument(
            "--demand-window",
            type=int,
            default=rp.DEMAND_WINDOW_DEFAULT,
            help=(
                "请求驱动优化窗口（秒；0=所有模型都视为在用）：只有窗口内"
                "平台日志有真实请求的模型才做价格/门槛优化；空池兜底不受限"
            ),
        )
    for _cmd in ("plan", "apply"):
        sub.choices[_cmd].add_argument(
            "--allow-create",
            action="store_true",
            help="允许对无订阅模型创建（默认关闭；共享 token 下避免并发重复创建）",
        )
        sub.choices[_cmd].add_argument(
            "--force-recovery",
            action="store_true",
            help=(
                "强制走零池兜底派生（跳过「只收紧」）：平台池已空/报「未指定供应商」时"
                "用它把目标 5 条（硬上限 8）可选线路恢复回来；也是证据过期时唯一允许成员写档"
            ),
        )
    sub.choices["apply"].add_argument(
        "--read-only",
        action="store_true",
        help="只算不写：照常枚举/派生/打印建议，但绝不发任何平台写请求（PUT/DELETE/POST）",
    )
    sub.choices["apply"].add_argument(
        "--seed-empty",
        action="store_true",
        help="setup 非空兜底模式：已有 ≥1 条可调度成员的模型直接跳过零写入；仅对空池或无订阅模型补当前最优渠道",
    )
    sub.choices["apply"].add_argument(
        "--workers",
        type=rp._apply_workers,
        default=rp.DEFAULT_APPLY_WORKERS,
        help=(
            f"模型级并发数（1..{rp.MAX_APPLY_WORKERS}，默认 {rp.DEFAULT_APPLY_WORKERS}）："
            "各模型的 GET/写/读回并行；外层进程级写锁仍串行挡住其它 apply/守卫"
        ),
    )
    dr = sub.add_parser("doctor", help="池健康巡检（只读当前成员；空池则 --fix 兜底）")
    dr.add_argument("--models", default=None)
    dr.add_argument("--all-models", action="store_true")
    dr.add_argument("--active-only", action="store_true", help="仅巡检近期活跃的 A6API 模型")
    dr.add_argument("--account", default=None, help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    dr.add_argument("--base", default=default_base)
    dr.add_argument(
        "--channels",
        default=str(default_channels),
        help="兼容参数（doctor 不读快照，仅保持统一 CLI 形状）",
    )
    dr.add_argument("--fix", action="store_true", help="对池异常模型执行 apply --force-recovery（默认只报）")
    dr.add_argument("--token-name", default=default_token, help="目标令牌名（默认 auto）")
    dr.add_argument(
        "--probe-timeout",
        type=float,
        default=60.0,
        help="兼容参数（doctor 只读当前手动成员，不发探针）",
    )
    rp_ = sub.add_parser("refresh-channels", help="逐模型便宜端刷新渠道快照（原子覆盖/增量合并）")
    rp_.add_argument(
        "--channels",
        default=str(default_channels),
        help=f"快照 JSON 目标路径（默认 {default_channels.name}）",
    )
    rp_.add_argument(
        "--models",
        default=None,
        help="逗号分隔的模型列表（增量抓取并合并到本机共享快照，不触发全量 min-rows 阈值）",
    )
    rp_.add_argument(
        "--active-only",
        action="store_true",
        help="仅增量抓取最近 6 小时本机有流量的活跃 A6API 模型（无活跃模型时零请求跳过）",
    )
    rp_.add_argument(
        "--topup-stale",
        action="store_true",
        help="与 --models 同用时顺带补刷快照中缺失或 >20h 临期的受管模型（防冷模型永久缺证据/过期）",
    )
    rp_.add_argument(
        "--min-rows",
        type=int,
        default=rp.MIN_SNAPSHOT_ROWS,
        help=f"行数阈值（默认 {rp.MIN_SNAPSHOT_ROWS}；低于则拒绝覆盖）",
    )
    rp_.add_argument(
        "--pages-per-model",
        type=int,
        default=rp.PAGES_PER_MODEL,
        help=f"每模型最多抓取页数（默认 {rp.PAGES_PER_MODEL} = ≤200 行最便宜）",
    )
    rp_.add_argument(
        "--price-cap-ratio",
        type=float,
        default=rp.PRICE_CAP_RATIO,
        help=(
            "停页上界倍率：整页行的缓存折合有效成本都 > 该模型已见"
            f"有效成本锚（p25）×N 即停页（默认 {rp.PRICE_CAP_RATIO:g}；"
            "锚取 p25 不用 min，且绝不按裸 input 价截断）"
        ),
    )
    rp_.add_argument(
        "--no-measured-hits",
        action="store_true",
        help="不读本地事件账本的实测命中回填（停页界与锚只用快照声明命中）",
    )
    rp_.add_argument("--account", default=None, help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    rp_.add_argument("--base", default=default_base)
    ps_ = sub.add_parser("pins", help="审计 marketplace pin（只读）；--unpin 安全解除目标固定")
    ps_.add_argument("--models", default=None, help="逗号分隔收窄模型范围")
    ps_.add_argument("--all-models", action="store_true")
    ps_.add_argument("--all-pins", action="store_true", help="列出令牌下全部 pin（不按我们的模型列表过滤）")
    ps_.add_argument("--account", default=None, help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    ps_.add_argument("--token-name", default=default_token)
    ps_.add_argument("--base", default=default_base)
    ps_.add_argument("--channels", default=str(default_channels), help="兼容参数（pins 不读快照）")
    ps_.add_argument("--unpin", action="store_true", help="执行 POST /api/marketplace/unpin 解除范围内安全 pin（默认只读）")
    ps_.add_argument("--force", action="store_true", help="忽略清 pin 后可调度成员不足保护（危险：仅用于人工兜底）")
    ps_.add_argument("--json", action="store_true", help="机器可读 JSON 输出")
    mg_ = sub.add_parser("migrate", help="Phase -1 受版本保护的一次性切换（默认只读审计）")
    mg_.add_argument(
        "--channels",
        default=str(default_channels),
        help=f"渠道快照 JSON（默认 {default_channels.name}）",
    )
    mg_.add_argument("--models", default=None, help="逗号分隔收窄（建议先单模型受控验收）")
    mg_.add_argument("--all-models", action="store_true")
    mg_.add_argument("--account", default=None, help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    mg_.add_argument("--token-name", default=default_token)
    mg_.add_argument("--no-measured-hits", action="store_true")
    mg_.add_argument("--base", default=default_base)
    mg_.add_argument(
        "--stage",
        default="audit",
        choices=("audit", "seed-members", "unpin", "strict-gate", "manual-only", "close-fallback", "all"),
        help="执行阶段（默认 audit 只读；all 按 seed→unpin→config→close-fallback 顺序）",
    )
    mg_.add_argument("--apply", action="store_true", help="真正写入平台（默认只读审计；写入前先保存回滚快照）")
    mg_.add_argument("--manual-only", action="store_true", help="采用备选 2b 契约（auto_pool_enabled=false + 空串范围）")
    mg_.add_argument("--max-ratio", default=None, help="strict-gate 显式 max_ratio（缺省用 STRICT_POOL_GATES 或校准值）")
    mg_.add_argument("--use-calibrated-ratio", action="store_true", help="使用当前市场校准值（0.85×90%%命中最低倍率）作为 strict-gate max_ratio")
    mg_.add_argument("--min-bps", type=int, default=pool_preview.STRICT_GATE_MIN_BPS, help="strict-gate 缓存命中下限 bps（默认 8000 = 80%%）")
    mg_.add_argument("--close-fallback", action="store_true", help="在审计/执行中包含关闭 fallback_enabled（须读回 ≥2 条可调度成员）")
    mg_.add_argument("--seed-max", type=int, default=4, help="seed-members 阶段单模型最多补入的初始成员数（默认 4）")
    mg_.add_argument("--snapshot-out", default=None, help="自定义迁移前快照路径（默认写入状态目录 migration-snapshots/）")
    mg_.add_argument("--force", action="store_true", help="跳过 unpin 前可调度保护")
    mg_.add_argument("--json", action="store_true", help="机器可读 JSON 输出")
    return ap


def main(rp: Any, argv: list[str] | None = None) -> int:
    ap = build_parser(rp)
    args = ap.parse_args(argv)
    if not args.command:
        ap.error("the following arguments are required: command (plan/apply/doctor/pins/migrate/refresh-channels)")
    args.base = args.base.rstrip("/")
    try:
        args.channels = str(Path(args.channels).resolve())
        rp.validate_config_overrides()
        rp.validate_cache_floors()
        if args.command == "plan":
            return rp.cmd_plan(args)
        if args.command == "refresh-channels":
            return rp.cmd_refresh_channels(args)
        if args.command == "doctor":
            return rp.cmd_doctor(args)
        if args.command == "pins":
            return rp.cmd_pins(args)
        if args.command == "migrate":
            return rp.cmd_migrate(args)
        return rp.cmd_apply(args)
    except LookupError as exc:
        return rp._fail(args.command, str(exc))
    except (rp.ApiError, RuntimeError, ValueError, OSError, json.JSONDecodeError) as exc:
        return rp._fail(args.command, f"{type(exc).__name__}: {exc}")
