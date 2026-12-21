"""A6API Phase -1 迁移与 Marketplace Pin 治理模块（正交运维层）。

职责单一：
- 纯函数 `build_pin_audit_report` / `build_phase_minus_one_plan`；
- 写前版本快照留档 `_save_migration_snapshot`；
- `run_pins_command` / `run_migrate_command` 执行器（经 facade 回调支持测试 monkeypatch）。
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import a6api_pool_ops as _ops
from . import a6api_write_state as _ws
from . import pool_preview


def build_pin_audit_report(
    pins: list[dict],
    subs_by_model: dict[str, list[dict]],
    *,
    models: list[str] | None = None,
    token_id: int | None = None,
) -> dict:
    """只读审计 marketplace pin 与订阅可调度状态（纯函数，零网络）。"""
    scope_set = set(models) if models is not None else None
    items: list[dict] = []
    for pin in pins:
        if not isinstance(pin, dict):
            continue
        if token_id is not None and pin.get("token_id") not in (None, token_id):
            continue
        model = str(pin.get("model_name") or "")
        in_scope = scope_set is None or model in scope_set
        sub = pool_preview.canonical_subscription(subs_by_model.get(model))
        manual_ids = _ops._member_ids(sub) if sub is not None else []
        sched_ids = _ops._schedulable_member_ids(sub) if sub is not None else []
        auto_raw = sub.get("auto_channels") if isinstance(sub, dict) else None
        auto_active = ([c for c in auto_raw if isinstance(c, dict)
                        and c.get("removed_at") in (0, None, "0")]
                       if isinstance(auto_raw, list) else [])
        matched = pool_preview.observed_matched(sub) if sub is not None else None
        fallback_on = bool(sub.get("fallback_enabled")) if isinstance(sub, dict) else False
        auto_on = bool(sub.get("auto_pool_enabled")) if isinstance(sub, dict) else False
        mode = _ops._pool_mode(sub) if sub is not None else "missing"
        has_manual_floor = len(sched_ids or []) >= pool_preview.MEMBER_MIN
        has_auto_cover = auto_on and (len(auto_active) > 0 or (matched is not None and matched > 0))
        safe = has_manual_floor or fallback_on or has_auto_cover
        reason = ("manual_schedulable_ready" if has_manual_floor
                  else "fallback_or_auto_cover" if safe
                  else "unpin_would_leave_zero_schedulable")
        items.append({
            "token_id": pin.get("token_id"),
            "model_name": model,
            "channel_id": pin.get("channel_id"),
            "in_scope": in_scope,
            "pool_mode": mode,
            "manual_members": list(manual_ids or []),
            "schedulable_manual_members": list(sched_ids or []),
            "auto_channels_count": len(auto_active),
            "fallback_enabled": fallback_on,
            "auto_pool_enabled": auto_on,
            "safe_to_unpin": safe,
            "safety_reason": reason,
        })
    in_scope_items = [it for it in items if it["in_scope"]]
    return {
        "token_id": token_id,
        "total_pins": len(items),
        "in_scope_pins": len(in_scope_items),
        "unsafe_pins": [it for it in in_scope_items if not it["safe_to_unpin"]],
        "items": items,
    }


def build_phase_minus_one_plan(
    models: list[str],
    subs_by_model: dict[str, list[dict]],
    pins: list[dict],
    rows: list[dict],
    *,
    targets_by_model: dict[str, dict],
    mode_target: str = "strict-gate",
    strict_max_ratio: str | None = None,
    strict_min_bps: int = pool_preview.STRICT_GATE_MIN_BPS,
    use_calibrated_ratio: bool = False,
    close_fallback: bool = False,
) -> dict:
    """生成 Phase -1 迁移只读审计与步骤计划（纯函数，零网络）。"""
    pin_report = build_pin_audit_report(pins, subs_by_model, models=models)
    pins_by_model: dict[str, list[dict]] = {}
    for it in pin_report["items"]:
        if it["in_scope"]:
            pins_by_model.setdefault(it["model_name"], []).append(it)
    per_model: dict[str, dict] = {}
    for model in models:
        sub = pool_preview.canonical_subscription(subs_by_model.get(model))
        cal = _ops.calibrate_strict_gate(rows, model, min_cache_hit_bps=strict_min_bps)
        target_spec = targets_by_model.get(model) or {"members": [], "degraded": True}
        model_pins = pins_by_model.get(model) or []
        if sub is None:
            per_model[model] = {
                "status": "missing_subscription",
                "mode": "missing",
                "calibration": cal,
                "target": target_spec,
                "pins": model_pins,
                "planned_steps": [],
                "blocked": "missing_subscription",
            }
            continue
        mode = _ops._pool_mode(sub)
        manual_ids = _ops._member_ids(sub)
        sched_ids = _ops._schedulable_member_ids(sub)
        defects = _ops._member_defects(sub)
        auto_raw = sub.get("auto_channels")
        auto_ids = ([int(c["channel_id"]) for c in auto_raw
                     if isinstance(c, dict) and c.get("removed_at") in (0, None, "0")
                     and isinstance(c.get("channel_id"), int)]
                    if isinstance(auto_raw, list) else None)
        planned_steps: list[str] = []
        blockers: list[str] = []
        if defects or manual_ids is None:
            blockers.append("members_unknown:" + ",".join(defects))
        current_set = set(manual_ids or [])
        target_ids = list(target_spec.get("members") or [])
        seed_candidates = [cid for cid in target_ids if cid not in current_set]
        if len(sched_ids or []) < pool_preview.MEMBER_MIN and seed_candidates:
            planned_steps.append("seed_members")
        if model_pins:
            planned_steps.append("unpin")
        desired_switches: dict[str, object]
        if mode_target == "manual-only":
            desired_switches = {
                "auto_pool_enabled": False,
                "min_ratio": "",
                "max_ratio": "",
                "min_cache_hit_rate_bps": None,
                "sort_strategy": str(sub.get("sort_strategy") or "price_asc"),
                "fallback_enabled": bool(sub.get("fallback_enabled", True)),
            }
            if not (manual_ids or seed_candidates):
                blockers.append("rule04_manual_only_requires_non_empty_channels")
        else:
            chosen_ratio = strict_max_ratio
            if chosen_ratio is None and use_calibrated_ratio and cal.get("recommended_max_ratio") is not None:
                chosen_ratio = _ops._fmt_ratio(cal["recommended_max_ratio"])
            if chosen_ratio is None:
                chosen_ratio = str(_ops.STRICT_POOL_GATES["max_ratio"])
            desired_switches = {
                "auto_pool_enabled": True,
                "min_ratio": "0",
                "max_ratio": str(chosen_ratio),
                "min_cache_hit_rate_bps": int(strict_min_bps),
                "sort_strategy": str(sub.get("sort_strategy") or "price_asc"),
                "fallback_enabled": bool(sub.get("fallback_enabled", True)),
            }
        if any(sub.get(k) != v for k, v in desired_switches.items()
               if k != "fallback_enabled"):
            planned_steps.append(mode_target)
        if close_fallback and sub.get("fallback_enabled") is not False:
            planned_steps.append("close_fallback")
            if len(sched_ids or []) < pool_preview.MEMBER_MIN and not seed_candidates:
                blockers.append("need_min_2_schedulable_before_close_fallback")
        per_model[model] = {
            "status": "blocked" if blockers else ("pending" if planned_steps else "ready"),
            "sub_id": sub.get("id"),
            "config_version": sub.get("config_version"),
            "mode": mode,
            "fallback_enabled": sub.get("fallback_enabled"),
            "auto_pool_enabled": sub.get("auto_pool_enabled"),
            "max_ratio": sub.get("max_ratio"),
            "min_cache_hit_rate_bps": sub.get("min_cache_hit_rate_bps"),
            "manual_members": list(manual_ids or []),
            "schedulable_members": list(sched_ids or []),
            "auto_channels": auto_ids,
            "pins": model_pins,
            "seed_candidates": seed_candidates,
            "desired_switches": desired_switches,
            "calibration": cal,
            "target": {
                "members": target_ids,
                "degraded": bool(target_spec.get("degraded")),
                "degradations": list(target_spec.get("degradations") or []),
            },
            "planned_steps": planned_steps,
            "blocked": "; ".join(blockers) if blockers else None,
        }
    return {
        "mode_target": mode_target,
        "close_fallback": close_fallback,
        "pin_summary": {
            "total_pins": pin_report["total_pins"],
            "in_scope_pins": pin_report["in_scope_pins"],
            "unsafe_count": len(pin_report["unsafe_pins"]),
        },
        "models": per_model,
    }


def _save_migration_snapshot(token_id: int, pools: dict[str, dict],
                             out_path: str | Path | None = None) -> Path:
    """迁移写前留档订阅原始快照（供版本保护回滚使用）。"""
    if out_path:
        target = Path(out_path).expanduser()
    else:
        ts = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        target = _ws._apply_state_dir() / "migration-snapshots" / f"token-{token_id}-{ts}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "saved_at": datetime.now(tz=timezone.utc).isoformat(),
        "token_id": token_id,
        "pools": pools,
    }
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(serialized)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    try:
        target.chmod(0o600)
    except OSError:
        pass
    return target


def run_pins_command(args: Any, rp: Any) -> int:
    """`pins` 子命令执行器（通过 `rp` facade 保持测试 monkeypatch 透明）。"""
    sess, uid = rp.require_credentials()
    ba = rp._billing_adapter()
    mtok = getattr(rp, "_ACTIVE_MODEL_TOKEN", "") or ""
    token_id = (
        rp.find_token_id(args.base, sess, uid, args.token_name, model_token=mtok)
        if mtok
        else rp.find_token_id(args.base, sess, uid, args.token_name)
    )
    models = rp.resolve_models(args) if (args.models or not getattr(args, "all_pins", False)) else None
    writer = ba.ManualPoolWriter(base=args.base, sess=sess, uid=uid,
                                 token_name=args.token_name)
    pins = writer.audit_pins(token_id=token_id)
    subs_by_model: dict[str, list[dict]] = {}
    for sub in rp.fetch_subscriptions(args.base, sess, uid, token_id):
        subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
    report = build_pin_audit_report(pins, subs_by_model, models=models, token_id=token_id)
    if not getattr(args, "unpin", False):
        if getattr(args, "json", False):
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return 0
        print(f"token_id={token_id}（name={args.token_name}）"
              f"现存 pin 共 {report['total_pins']} 条（范围内 {report['in_scope_pins']} 条）")
        for it in report["items"]:
            tag = "IN-SCOPE" if it["in_scope"] else "OUT-OF-SCOPE"
            safe = "safe" if it["safe_to_unpin"] else f"UNSAFE({it['safety_reason']})"
            print(f"  [{tag}] {it['model_name']} -> channel #{it['channel_id']} "
                  f"mode={it['pool_mode']} manual_sched={len(it['schedulable_manual_members'])} "
                  f"auto={it['auto_channels_count']} fallback={it['fallback_enabled']} [{safe}]")
        return 0
    targets = [it for it in report["items"] if it["in_scope"]]
    if not targets:
        print(f"token_id={token_id} 目标范围内无遗留 pin（零写）")
        return 0
    force = bool(getattr(args, "force", False))
    results: list[dict] = []
    failures: list[str] = []
    with rp._WriteLock():
        for it in targets:
            if not it["safe_to_unpin"] and not force:
                msg = f"{it['model_name']} #{it['channel_id']}: 拒绝清 pin（{it['safety_reason']}；请先 seed-members 或传 --force）"
                failures.append(msg)
                results.append({"pin": it, "ok": False, "skipped": True, "error": msg})
                continue
            rb = writer.unpin({
                "token_id": it["token_id"] or token_id,
                "model_name": it["model_name"],
                "channel_id": it["channel_id"],
            })
            results.append({"pin": it, "ok": rb.ok, "steps": list(rb.steps), "error": rb.error})
            if not rb.ok:
                failures.append(f"{it['model_name']} #{it['channel_id']}: {rb.error}")
    if getattr(args, "json", False):
        print(json.dumps({"token_id": token_id, "results": results, "failures": failures},
                         ensure_ascii=False, indent=2))
    else:
        for r in results:
            it = r["pin"]
            mark = "OK" if r["ok"] else "FAILED"
            print(f"  unpin {it['model_name']} #{it['channel_id']}: {mark}"
                  + (f" ({r['error']})" if r.get("error") else ""))
    return 1 if failures else 0


def run_migrate_command(args: Any, rp: Any) -> int:
    """`migrate` 子命令执行器（默认只读审计；`--apply` 分阶段执行并留档回滚快照）。"""
    sess, uid = rp.require_credentials()
    ba = rp._billing_adapter()
    models = rp.resolve_models(args)
    rows = rp.load_channels(rp._read_channels_path(args.channels))
    measured = rp._measured_for_command(args, models)
    mtok = getattr(rp, "_ACTIVE_MODEL_TOKEN", "") or ""
    token_id = (
        rp.find_token_id(args.base, sess, uid, args.token_name, model_token=mtok)
        if mtok
        else rp.find_token_id(args.base, sess, uid, args.token_name)
    )
    writer = ba.ManualPoolWriter(base=args.base, sess=sess, uid=uid,
                                 token_name=args.token_name)
    subs = rp.fetch_subscriptions(args.base, sess, uid, token_id)
    writer.prime_sub_ids(subs)
    subs_by_model: dict[str, list[dict]] = {}
    for sub in subs:
        subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
    pins = writer.audit_pins(token_id=token_id)
    stage = getattr(args, "stage", "audit")
    mode_target = "manual-only" if stage == "manual-only" or getattr(args, "manual_only", False) else "strict-gate"
    close_fallback = stage in ("close-fallback", "all") or bool(getattr(args, "close_fallback", False))
    targets = rp.member_targets(rows, models, denylist=None, measured_hit=measured)
    plan = build_phase_minus_one_plan(
        models, subs_by_model, pins, rows,
        targets_by_model=targets,
        mode_target=mode_target,
        strict_max_ratio=getattr(args, "max_ratio", None),
        strict_min_bps=int(getattr(args, "min_bps", pool_preview.STRICT_GATE_MIN_BPS)),
        use_calibrated_ratio=bool(getattr(args, "use_calibrated_ratio", False)),
        close_fallback=close_fallback,
    )
    if not getattr(args, "apply", False) or stage == "audit":
        if getattr(args, "json", False):
            print(json.dumps(plan, ensure_ascii=False, indent=2))
            return 0
        ps = plan["pin_summary"]
        print(f"Phase -1 只读迁移审计（token_id={token_id}，模型 {len(models)} 个，"
              f"mode_target={mode_target}，close_fallback={close_fallback}）")
        print(f"  marketplace pins: 共 {ps['total_pins']} 条（范围内 {ps['in_scope_pins']}，"
              f"不安全 {ps['unsafe_count']}）")
        for model in models:
            info = plan["models"][model]
            cal = info.get("calibration") or {}
            print(f"\n[{model}] status={info['status']} mode={info['mode']} "
                  f"ver={info.get('config_version')} fallback={info.get('fallback_enabled')} "
                  f"auto={info.get('auto_pool_enabled')} max_ratio={info.get('max_ratio')} "
                  f"bps={info.get('min_cache_hit_rate_bps')}")
            print(f"  members: manual={info.get('manual_members')} "
                  f"sched={info.get('schedulable_members')} "
                  f"auto_channels={len(info['auto_channels']) if isinstance(info.get('auto_channels'), list) else 'unknown'}")
            if info.get("pins"):
                print(f"  pins: {[(p['channel_id'], p['safety_reason']) for p in info['pins']]}")
            print(f"  calibration: {cal.get('note')} "
                  f"(cand={cal.get('candidate_ratio')} hits={cal.get('candidate_hits')})")
            print(f"  target: {(info.get('target') or {}).get('members')} "
                  f"steps={info.get('planned_steps') or 'none'}")
            if info.get("blocked"):
                print(f"  ! blocked: {info['blocked']}")
        print("\n只读审计完成（未写平台；传 --apply --stage <stage> 执行受控写入）")
        return 0

    failures: list[tuple[str, str]] = []
    outcomes: dict[str, dict] = {}
    with rp._WriteLock():
        before_pools: dict[str, dict] = {}
        for model in models:
            if plan["models"][model].get("status") == "missing_subscription":
                continue
            try:
                before_pools[model] = writer.read_pool(model)
            except (ba.ManualPoolApiError, ba.ReadbackError, rp.ApiError, OSError, ValueError) as exc:
                failures.append((model, f"预读详情失败: {exc}"))
        if failures:
            for model, err in failures:
                print(f"  ! [{model}] {err}", file=sys.stderr)
            return 1
        snap_path = _save_migration_snapshot(token_id, before_pools,
                                             getattr(args, "snapshot_out", None))
        print(f"已保存迁移前版本快照（回滚依据）：{snap_path}")

        run_seed = stage in ("seed-members", "all")
        run_unpin = stage in ("unpin", "all")
        run_config = stage in ("strict-gate", "manual-only", "all")
        run_close_fb = stage in ("close-fallback", "all")

        for model in models:
            info = plan["models"][model]
            if info.get("status") == "missing_subscription":
                outcomes[model] = {"ok": True, "skipped": "missing_subscription", "steps": []}
                continue
            if info.get("blocked"):
                failures.append((model, f"blocked: {info['blocked']}"))
                outcomes[model] = {"ok": False, "error": info["blocked"], "steps": []}
                continue
            steps: list[str] = []
            ok = True
            err_msg: str | None = None
            try:
                if run_seed:
                    seed_max = int(getattr(args, "seed_max", pool_preview.MEMBER_MIN + 5) or 7)
                    for cid in (info.get("seed_candidates") or [])[:max(1, seed_max)]:
                        rb = writer.add_member(model, int(cid))
                        steps.extend(rb.steps)
                        if not rb.ok:
                            ok, err_msg = False, f"seed add_member {cid} 失败: {rb.error}"
                            break
                if ok and run_unpin and info.get("pins"):
                    fresh_pool = writer.read_pool(model)
                    fresh_sched = [m["channel_id"] for m in fresh_pool["members"]
                                   if m.get("route_effective")]
                    if (len(fresh_sched) < pool_preview.MEMBER_MIN
                            and not fresh_pool["switches"].get("fallback_enabled")
                            and not getattr(args, "force", False)):
                        ok, err_msg = False, (
                            f"拒绝清 pin：当前可调度成员 {len(fresh_sched)} < "
                            f"{pool_preview.MEMBER_MIN} 且兜底已关")
                    else:
                        for p_item in info["pins"]:
                            rb = writer.unpin({
                                "token_id": p_item["token_id"] or token_id,
                                "model_name": model,
                                "channel_id": p_item["channel_id"],
                            })
                            steps.extend(rb.steps)
                            if not rb.ok:
                                ok, err_msg = False, f"unpin #{p_item['channel_id']} 失败: {rb.error}"
                                break
                if ok and run_config:
                    fresh_pool = writer.read_pool(model)
                    switches = dict(info["desired_switches"])
                    switches["fallback_enabled"] = fresh_pool["switches"].get("fallback_enabled", True)
                    if mode_target == "manual-only" and not fresh_pool["members"]:
                        ok, err_msg = False, "规则 04 保护：manual-only 切换前必须已有非空手动成员"
                    else:
                        before_ids = sorted(m["channel_id"] for m in fresh_pool["members"])
                        rb = writer.write_config(
                            model, switches=switches,
                            expected_config_version=fresh_pool.get("config_version"),
                            allow_calibrated_strict=(mode_target == "strict-gate"))
                        steps.extend(rb.steps)
                        if not rb.ok:
                            ok, err_msg = False, f"write_config 失败: {rb.error}"
                        else:
                            after_ids = sorted((rb.observed or {}).get("members") or [])
                            if after_ids != before_ids:
                                ok, err_msg = False, (
                                    f"write_config 后成员发生漂移: before={before_ids} after={after_ids}")
                if ok and run_close_fb:
                    fresh_pool = writer.read_pool(model)
                    fresh_sched = [m["channel_id"] for m in fresh_pool["members"]
                                   if m.get("route_effective")]
                    if len(fresh_sched) < pool_preview.MEMBER_MIN:
                        ok, err_msg = False, (
                            f"拒绝关闭 fallback_enabled：可调度手动成员 {len(fresh_sched)} < "
                            f"{pool_preview.MEMBER_MIN}（{fresh_sched}）")
                    elif fresh_pool["switches"].get("fallback_enabled") is False:
                        steps.append("fallback_enabled 已为 false（零写）")
                    else:
                        rb = writer.write_config(
                            model, switches={"fallback_enabled": False},
                            expected_config_version=fresh_pool.get("config_version"))
                        steps.extend(rb.steps)
                        if not rb.ok:
                            ok, err_msg = False, f"关闭 fallback_enabled 失败: {rb.error}"
            except ba.ConfigVersionConflict as exc:
                ok, err_msg = False, f"409 config_version 冲突（已停手，请重读重算）: {exc}"
            except (ba.ManualPoolApiError, ba.ReadbackError, rp.ApiError, OSError, ValueError) as exc:
                ok, err_msg = False, f"{type(exc).__name__}: {exc}"
            outcomes[model] = {"ok": ok, "steps": steps, "error": err_msg}
            if not ok:
                failures.append((model, err_msg or "unknown"))
                print(f"  ! [{model}] FAILED: {err_msg}", file=sys.stderr)
            else:
                print(f"  ✓ [{model}] OK ({len(steps)} steps)")
    if getattr(args, "json", False):
        print(json.dumps({"snapshot": str(snap_path), "outcomes": outcomes,
                          "failures": failures}, ensure_ascii=False, indent=2))
    return 1 if failures else 0


__all__ = [
    "_save_migration_snapshot",
    "build_phase_minus_one_plan",
    "build_pin_audit_report",
    "run_migrate_command",
    "run_pins_command",
]
