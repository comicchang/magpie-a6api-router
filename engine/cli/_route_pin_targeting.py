"""a6api_route_pin 选池目标、排除预算、熔断巡检与 reconcile_plan 子模块。

零循环依赖：不导入 ``a6api_route_pin``，所有可 monkeypatch 常量与钩子均通过显式
``rp`` 门面参数读取。
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from .. import pool_preview
from .._compat import env_get
from ..channel_ranker import DEFAULT_REPLACE_GAIN, overcharge_channels


def _circuit_open_entries(
    rp: Any,
    state_dir: str | Path | None = None,
    *,
    now: float | None = None,
) -> list[dict]:
    """熔断电路 open 条目（只读）：超龄/已过期 open 返回告警行，新鲜 open 忽略。"""
    if state_dir is None:
        explicit = env_get("MAGPIE_BILLING_STATE_DIR", "DOTAI_BILLING_STATE_DIR", "BILLING_GUARD_STATE_DIR")
        path = (Path(explicit).expanduser() if explicit else rp.BILLING_GUARD_DIR) / "circuits.json"
    else:
        path = Path(state_dir) / "circuits.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    entries = data.get("entries") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        return []
    now_ts = time.time() if now is None else float(now)
    out: list[dict] = []
    for e in entries:
        if not isinstance(e, dict) or e.get("state") != "open":
            continue
        model = str(e.get("model") or "")
        if not model:
            continue
        exp = rp._pool_ops_mod._epoch_of(e.get("expires_at"))
        rearmed = rp._pool_ops_mod._epoch_of(e.get("rearmed_at"))
        ref = rearmed if rearmed is not None else (exp if exp is not None else now_ts)
        age_s = now_ts - ref
        if exp is not None and now_ts > exp:
            note = "已过期未释放"
        elif age_s >= rp.CIRCUIT_OPEN_ALERT_AFTER_S:
            note = "超龄未释放"
        else:
            continue
        out.append({
            "model": model,
            "reason": str(e.get("reason") or "open"),
            "observation_epoch": int(e.get("observation_epoch") or 0),
            "observation_attempts": int(e.get("observation_attempts") or 0),
            "age_min": round(age_s / 60.0, 1),
            "state_note": note,
            "expires_at": str(e.get("expires_at") or ""),
        })
    return out


def _strip_denied_channels(result: dict, deny_fn) -> dict:
    """返回前剔除请求路径标记的不可用线路（全剔除时保留综合 score 最大 1 条防零池）。"""
    if not isinstance(result, dict) or deny_fn is None:
        return result
    out = dict(result)
    for model, entry in result.items():
        if not isinstance(entry, dict):
            continue
        targets = entry.get("members") if isinstance(entry.get("members"), list) else None
        if targets is None and isinstance(entry.get("target"), list):
            targets = entry.get("target")
        if not targets:
            continue
        denied = deny_fn(model) or set()
        if not denied:
            continue

        def _is_denied(c) -> bool:
            return (isinstance(c, int) and c in denied) or (
                isinstance(c, str) and c.isdigit() and int(c) in denied
            )

        kept = [c for c in targets if not _is_denied(c)]
        if kept:
            entry = dict(entry)
            if "members" in entry:
                entry["members"] = kept
            else:
                entry["target"] = kept
            out[model] = entry
            continue
        scores = entry.get("scores") if isinstance(entry.get("scores"), dict) else {}
        s = {int(k): float(v) for k, v in scores.items() if isinstance(v, (int, float))}
        denied_members = [c for c in targets if _is_denied(c)]
        if denied_members:
            pick = max(denied_members, key=lambda c: s.get(int(c), -1.0))
            entry = dict(entry)
            if "members" in entry:
                entry["members"] = [pick]
            else:
                entry["target"] = [pick]
            out[model] = entry
    return out


def recent_perf_evidence(rp: Any) -> dict:
    """本机近窗性能证据快照（每命令只读一次，plan/apply 共用同一帧）。"""
    try:
        return rp._recent_perf_mod.load_recent_perf()
    except (OSError, ValueError, TypeError, KeyError):
        return {"models": {}}


def recent_multipliers_by_model(
    rp: Any,
    models: list[str],
    *,
    now: float | None = None,
    evidence: dict | None = None,
    peer_frame: Any = None,
) -> dict[str, dict[int, float]]:
    """本机与他机新鲜近窗实测 → 逐模型 `{channel_id: multiplier}`；缺证据返回空 dict（中性）。"""
    if not models:
        return {}
    try:
        snapshot = evidence if evidence is not None else rp._recent_perf_mod.load_recent_perf(now=now)
        out: dict[str, dict[int, float]] = {}
        for model in models:
            mults = dict(rp._recent_perf_mod.multipliers_for(snapshot, model))
            local_mults, _local_soft = rp._pool_ops_mod.channel_local_failure_signals(model, frame=peer_frame)
            for cid, lmult in local_mults.items():
                if lmult > mults.get(cid, 1.0):
                    mults[cid] = lmult
            if evidence is None or peer_frame is not None:
                try:
                    from .. import peer_sync as _peer_sync

                    _, _, p_mults = _peer_sync.peer_recent_perf(model, now=now, frame=peer_frame)
                    for cid, pmult in p_mults.items():
                        if pmult > mults.get(cid, 1.0):
                            mults[cid] = pmult
                except Exception:  # noqa: BLE001
                    pass
            if any(value > 1.0 for value in mults.values()):
                out[model] = mults
        return out
    except (OSError, ValueError, TypeError, KeyError):
        return {}


def _verdicts_snapshot(rp: Any) -> dict:
    """billing-guard verdicts（只读）；坏/缺文件 fail-open 为空证据，不阻断池写。"""
    base = rp.BILLING_GUARD_DIR
    try:
        from .. import billing_events as _be

        base = Path(_be.state_dir())
    except (ImportError, ValueError, OSError):
        pass
    path = base / "verdicts.json"
    try:
        if time.time() - path.stat().st_mtime > 1800:
            return {}
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def overcharge_denied_by_model(
    rp: Any,
    models: list[str],
    *,
    verdicts: dict | None = None,
    peer_frame: Any = None,
    eligible_ids_by_model: dict[str, set[int]] | None = None,
    excluded_by_model: dict[str, set[int]] | None = None,
) -> dict[str, set[int]]:
    """verdicts → 逐模型「对比挂牌超收」软排除集合（他机软排除受剩余池宽 ≥2 护栏约束）。"""
    snapshot = rp._verdicts_snapshot() if verdicts is None else verdicts
    out: dict[str, set[int]] = {}
    for model in models:
        denied = set(overcharge_channels(snapshot, model))
        if (verdicts is None or peer_frame is not None) and eligible_ids_by_model is not None:
            try:
                from .. import peer_sync as _peer_sync

                _, p_over, _ = _peer_sync.peer_recent_perf(model, frame=peer_frame)
                if p_over:
                    elig = eligible_ids_by_model.get(model)
                    base_excl = set(denied) | set((excluded_by_model or {}).get(model) or ())
                    denied.update(
                        _peer_sync.select_pool_safe_peer_denies(
                            {cid: {"expires_at": 0.0, "errors": 4} for cid in p_over},
                            eligible_ids=elig,
                            local_denied=base_excl,
                        )
                    )
            except Exception:  # noqa: BLE001
                pass
        out[model] = denied
    return out


def slow_denied_by_model(
    rp: Any,
    models: list[str],
    *,
    evidence: dict | None = None,
    peer_frame: Any = None,
    eligible_ids_by_model: dict[str, set[int]] | None = None,
    excluded_by_model: dict[str, set[int]] | None = None,
) -> dict[str, set[int]]:
    """近窗绝对慢渠道（中位 ≥30s、样本≥8）→ 逐模型软剔集合（他机软排除受剩余池宽 ≥2 护栏约束）。"""
    if not models:
        return {}
    snapshot = rp.recent_perf_evidence() if evidence is None else evidence
    out: dict[str, set[int]] = {}
    for model in models:
        slow = set(rp._recent_perf_mod.slow_channels_for(snapshot, model))
        if (evidence is None or peer_frame is not None) and eligible_ids_by_model is not None:
            try:
                from .. import peer_sync as _peer_sync

                p_slow, _, _ = _peer_sync.peer_recent_perf(model, frame=peer_frame)
                if p_slow:
                    elig = eligible_ids_by_model.get(model)
                    base_excl = set(slow) | set((excluded_by_model or {}).get(model) or ())
                    slow.update(
                        _peer_sync.select_pool_safe_peer_denies(
                            {cid: {"expires_at": 0.0, "errors": 3} for cid in p_slow},
                            eligible_ids=elig,
                            local_denied=base_excl,
                        )
                    )
            except Exception:  # noqa: BLE001
                pass
        out[model] = slow
    return out


def merge_peer_measured_hits(measured: Any, models: list[str], *, peer_frame: Any = None) -> Any:
    """将他机新鲜实测缓存命中率补齐到本机 `measured`（本机已有实测的渠道优先保留本机值）。"""
    try:
        from .. import peer_sync as _peer_sync

        p_hits = _peer_sync.peer_measured_hits(models, frame=peer_frame)
    except Exception:  # noqa: BLE001
        return measured
    if not p_hits:
        return measured
    if isinstance(measured, dict) and isinstance(measured.get("hits"), dict):
        merged = dict(measured)
        hits_copy = {m: dict(cmap) for m, cmap in measured["hits"].items() if isinstance(cmap, dict)}
        for m, cmap in p_hits.items():
            dst = hits_copy.setdefault(m, {})
            for cid, val in cmap.items():
                dst.setdefault(cid, val)
        merged["hits"] = hits_copy
        return merged
    if measured is None:
        return {"hits": p_hits, "missing": {}, "groups": 0, "skipped": 0, "min_events": 1}
    return measured


def resolve_peer_guarded_exclusions(
    rp: Any,
    rows: list[dict],
    models: list[str],
    *,
    perf_evidence: dict | None = None,
    verdicts: dict | None = None,
    measured_hit: Any = None,
    peer_frame: Any = None,
) -> tuple[dict[str, set[int]], dict[str, set[int]], dict[str, set[int]], dict[str, set[int]]]:
    """统一硬/软/超收/慢速排除预算（先齐算全部本机排除，再按优先级消费他机条目，严格保剩余池宽 ≥ 2）。"""
    from .. import peer_sync as _peer_sync

    frame = peer_frame if peer_frame is not None else _peer_sync.load_peer_frame()
    v_snap = rp._verdicts_snapshot() if verdicts is None else verdicts
    p_ev = rp.recent_perf_evidence() if perf_evidence is None else perf_evidence

    hard_out: dict[str, set[int]] = {}
    over_out: dict[str, set[int]] = {}
    slow_out: dict[str, set[int]] = {}
    soft_out: dict[str, set[int]] = {}

    for m in models:
        elig = _peer_sync.eligible_channel_ids_from_rows(rows, m, measured_hit=measured_hit)
        local_hard = set(rp._pool_ops_mod.channel_deny_channels(m, include_peer=False, frame=frame))
        local_over = set(overcharge_channels(v_snap, m))
        local_slow = set(rp._recent_perf_mod.slow_channels_for(p_ev, m))
        _, local_soft = rp._pool_ops_mod.channel_local_failure_signals(m, include_peer=False, frame=frame)
        local_soft = set(local_soft)

        budget_excluded = local_hard | local_over | local_slow | local_soft

        hard_m = set(
            rp._pool_ops_mod.channel_deny_channels(
                m,
                eligible_ids=elig,
                extra_excluded=budget_excluded,
                frame=frame,
            )
        )
        budget_excluded |= hard_m

        try:
            p_slow, p_over, _ = _peer_sync.peer_recent_perf(m, frame=frame)
        except Exception:  # noqa: BLE001 — 损坏 peer 分片永不阻断 plan/apply 主流程
            p_slow, p_over = set(), set()
        over_m = set(local_over)
        if p_over:
            acc_over = _peer_sync.select_pool_safe_peer_denies(
                {cid: {"expires_at": 0.0, "errors": 4} for cid in p_over},
                eligible_ids=elig,
                local_denied=budget_excluded,
            )
            over_m |= acc_over
            budget_excluded |= acc_over

        slow_m = set(local_slow)
        if p_slow:
            acc_slow = _peer_sync.select_pool_safe_peer_denies(
                {cid: {"expires_at": 0.0, "errors": 3} for cid in p_slow},
                eligible_ids=elig,
                local_denied=budget_excluded,
            )
            slow_m |= acc_slow
            budget_excluded |= acc_slow

        _, soft_m = rp._pool_ops_mod.channel_local_failure_signals(
            m,
            eligible_ids=elig,
            already_excluded=budget_excluded,
            frame=frame,
        )
        soft_m = set(soft_m)

        hard_out[m] = hard_m
        over_out[m] = over_m
        slow_out[m] = slow_m
        soft_out[m] = soft_m

    return hard_out, over_out, slow_out, soft_out


def member_targets(
    rp: Any,
    rows: list[dict],
    models: list[str],
    *,
    denylist: dict | None = None,
    measured_hit=None,
    peak_ctx: dict | None = None,
    use_score_cache: bool = True,
    cache_path: Path | None = None,
    recent_multipliers_by_model: dict[str, dict[int, float]] | None = None,
    overcharge_denied_by_model: dict[str, set[int]] | None = None,
    slow_denied_by_model: dict[str, set[int]] | None = None,
    cost_bleed_by_model: dict[str, set[int]] | None = None,
    in_pool_sched_by_model: dict[str, set[int]] | None = None,
    hard_denied_by_model: dict[str, set[int]] | None = None,
    soft_denied_by_model: dict[str, set[int]] | None = None,
    peer_frame: Any = None,
) -> dict[str, dict]:
    overcharge_map = overcharge_denied_by_model or {}
    slow_map = slow_denied_by_model or {}
    bleed_map = cost_bleed_by_model or {}
    from .. import peer_sync as _peer_sync

    frame = peer_frame if peer_frame is not None else _peer_sync.load_peer_frame()
    eligible_cache: dict[str, set[int]] = {}

    def _eligible_for(model: str) -> set[int]:
        if model not in eligible_cache:
            eligible_cache[model] = _peer_sync.eligible_channel_ids_from_rows(
                rows, model, measured_hit=measured_hit
            )
        return eligible_cache[model]

    def _slow_for(model: str) -> set[int]:
        return set(slow_map.get(model) or ())

    def deny_fn(model: str) -> set[int]:
        if hard_denied_by_model is not None and model in hard_denied_by_model:
            return set(hard_denied_by_model[model])
        _, l_soft = rp._pool_ops_mod.channel_local_failure_signals(model, include_peer=False, frame=frame)
        extra = set(overcharge_map.get(model) or ()) | _slow_for(model) | set(l_soft)
        return set(
            rp._pool_ops_mod.channel_deny_channels(
                model,
                eligible_ids=_eligible_for(model),
                extra_excluded=extra,
                frame=frame,
            )
        )

    def soft_for(model: str) -> set[int]:
        if soft_denied_by_model is not None and model in soft_denied_by_model:
            return set(overcharge_map.get(model) or ()) | _slow_for(model) | set(soft_denied_by_model[model])
        elig = _eligible_for(model)
        base_excl = deny_fn(model) | set(overcharge_map.get(model) or ()) | _slow_for(model)
        _lm, local_soft = rp._pool_ops_mod.channel_local_failure_signals(
            model,
            eligible_ids=elig,
            already_excluded=base_excl,
            frame=frame,
        )
        return set(overcharge_map.get(model) or ()) | _slow_for(model) | local_soft

    cache_enabled = (
        use_score_cache
        and denylist is None
        and bool(rows)
        and bool(models)
        and env_get("MAGPIE_A6_SCORE_CACHE_DISABLE", "DOTAI_A6_SCORE_CACHE_DISABLE") != "1"
        and not recent_multipliers_by_model
        and not any(bleed_map.get(m) for m in models)
        and not any(deny_fn(m) for m in models)
        and not any(soft_for(m) for m in models)
    )
    fingerprint = ""
    if cache_enabled:
        fingerprint = rp._score_cache_mod.snapshot_fingerprint(
            rows, peak_ctx=peak_ctx, measured_hit=measured_hit
        )
        cached = rp._score_cache_mod.load_shared_targets(
            models, fingerprint=fingerprint, cache_path=cache_path
        )
        if cached is not None:
            if deny_fn is not None:
                stripped = rp._strip_denied_channels(cached, deny_fn)
                if stripped is not None and stripped:
                    return stripped
            return cached
    result = rp._gates_mod.member_targets(
        rows,
        models,
        denylist=denylist,
        measured_hit=measured_hit,
        peak_ctx=peak_ctx,
        deny_fn=deny_fn,
        recent_multipliers_by_model=recent_multipliers_by_model,
        soft_denied_by_model={m: soft_for(m) for m in models},
        cost_bleed_by_model=bleed_map,
        in_pool_sched_by_model=in_pool_sched_by_model,
    )
    if cache_enabled and fingerprint and result:
        try:
            rp._score_cache_mod.save_shared_targets(
                result, fingerprint=fingerprint, cache_path=cache_path
            )
        except OSError:
            pass
    return result


def _select_pins(
    rp: Any,
    rows: list[dict],
    models: list[str],
    *,
    topk: int | None = None,
    denylist: dict | None = None,
    measured_hit=None,
    peak_ctx: dict | None = None,
) -> tuple[dict[str, list[int]], dict[str, list[dict]]]:
    pins: dict[str, list[int]] = {}
    candidates_by_model: dict[str, list[dict]] = {}
    for model in models:
        selection = rp.rank_pin_candidates(
            rows,
            model,
            topk=topk,
            denylist=denylist,
            measured_hit=measured_hit,
            peak_ctx=peak_ctx,
        )
        pins[model] = list(selection["pins"])
        candidates_by_model[model] = selection["candidates"]
    return pins, candidates_by_model


def _ideal_pins(
    rp: Any,
    rows: list[dict],
    models: list[str],
    *,
    topk: int | None = None,
    denylist: dict | None = None,
    measured_hit=None,
    peak_ctx: dict | None = None,
) -> dict[str, list[int]]:
    pins, _candidates = rp._select_pins(
        rows,
        models,
        topk=topk,
        denylist=denylist,
        measured_hit=measured_hit,
        peak_ctx=peak_ctx,
    )
    return pins


def reconcile_plan(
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
    min_keep: int | None = None,
    allow_remove: bool | None = None,
    replace_gain: float = DEFAULT_REPLACE_GAIN,
) -> dict[str, dict]:
    """逐模型「严格门槛 config + 目标成员集合」vs live 的动作清单（纯函数，plan/apply 共用）。"""
    targets_by_model = targets_by_model or {}
    stale_by_model = dict(stale_by_model or {})
    if stale_gates:
        for model in models:
            stale_by_model.setdefault(model, "snapshot_stale")
    min_keep_explicit = None if min_keep is None else int(min_keep)
    base_min_keep = pool_preview.MEMBER_MIN if min_keep_explicit is None else min_keep_explicit
    plan: dict[str, dict] = {}
    for model in models:
        subs = subs_by_model.get(model, [])
        entry: dict = {
            "mode": rp.UNKNOWN_MODE,
            "actions": [],
            "subscription_count": len(subs),
            "config_overrides": dict(rp.model_overrides(model)),
            "members": {"current": [], "removed": [], "schedulable": [], "defects": []},
            "target": {
                "members": [],
                "source": None,
                "degraded": False,
                "width": 0,
                "declared": False,
            },
            "evidence": {"stale": False, "note": None},
            "blocked": None,
            "reconciled": False,
        }
        if not subs:
            spec = targets_by_model.get(model) or {}
            target_ids = list(dict.fromkeys(int(c) for c in (spec.get("members") or [])))
            entry["mode"] = rp.MANUAL_MODE
            entry["target"] = {
                "members": target_ids,
                "source": spec.get("source") or "strict",
                "degraded": bool(spec.get("degraded")),
                "width": len(target_ids),
                "declared": True,
            }
            entry["actions"].append({
                "op": "create",
                "config": "strict",
                "channels": [{"channel_id": cid} for cid in target_ids],
            })
            plan[model] = entry
            continue
        ordered = sorted(subs, key=lambda item: int(item.get("id") or 0))
        sub = pool_preview.canonical_subscription(subs) or ordered[0]
        if len(ordered) > 1:
            entry["duplicate_subscriptions"] = len(ordered)
            entry["actions"].append({
                "op": "note",
                "detail": (
                    f"存在 {len(ordered)} 个 subscription，canonical=min(id)="
                    f"{sub.get('id')}；成员写只作用于 canonical 订阅"
                ),
            })
        mode = rp._pool_mode(sub)
        entry["mode"] = mode
        current = rp._member_ids(sub)
        defects = rp._member_defects(sub)
        sched = rp._schedulable_member_ids(sub)
        dead_members = rp._pool_ops_mod._dead_member_ids(sub)
        cooling_members = rp._pool_ops_mod._cooling_member_ids(sub)
        cooling_set = set(cooling_members)
        healthy_sched_members = (
            [c for c in sched if c not in cooling_set] if sched is not None else None
        )
        entry["members"] = {
            "current": list(current or []),
            "removed": rp._historical_member_ids(sub),
            "schedulable": list(sched or []),
            "healthy_schedulable": list(healthy_sched_members or []),
            "dead": list(dead_members),
            "cooling": list(cooling_members),
            "defects": list(defects),
        }
        auto_matched = pool_preview.observed_matched(sub) if mode == rp.AUTO_MODE else None
        entry["pool_auto_matched"] = auto_matched
        entry["pool_auto_empty"] = auto_matched is not None and auto_matched < 1
        if entry["pool_auto_empty"]:
            if len(sched or []) >= int(pool_preview.MEMBER_MIN):
                detail = (
                    "[FIXED-POOL] auto 池 matched=0，固定成员 ≥"
                    f"{pool_preview.MEMBER_MIN} 可调度：按固定池运行"
                )
            else:
                detail = (
                    "[POOL-EMPTY] auto 池 matched=0 且固定成员不足池底："
                    "巡检成员质量或走 doctor --fix"
                )
            entry["actions"].append({"op": "note", "detail": detail})
        spec = targets_by_model.get(model)
        scores: dict[int, float] = {}
        raw_ratios: dict[int, float] = {}
        hijackers: set[int] = set()
        hard_unhealthy: set[int] = set()
        soft_unhealthy: set[int] = set()
        evict_bad: set[int] = set()
        anchor_score: float | None = None
        best_score: float | None = None
        if spec is None:
            target_ids = list(current or [])
            entry["target"] = {
                "members": target_ids,
                "source": "current",
                "degraded": False,
                "width": len(target_ids),
                "declared": False,
            }
        else:
            excluded_live = set(dead_members) | cooling_set
            target_ids = [
                cid
                for cid in dict.fromkeys(int(c) for c in (spec.get("members") or []))
                if cid not in excluded_live
            ]
            scores = {int(k): v for k, v in (spec.get("scores") or {}).items()}
            raw_ratios = {int(k): v for k, v in (spec.get("raw_ratios") or {}).items()}
            hijackers = {int(c) for c in (spec.get("hijackers") or [])}
            hard_unhealthy = {int(c) for c in (spec.get("hard_unhealthy") or [])}
            soft_unhealthy = {int(c) for c in (spec.get("soft_unhealthy") or [])}
            evict_bad = {int(c) for c in (spec.get("evict_bad") or [])}
            anchor_score = rp._pool_ops_mod._num(spec.get("anchor_score"))
            best_score = rp._pool_ops_mod._num(spec.get("best_score"))
            entry["target"] = {
                "members": target_ids,
                "source": spec.get("source") or "rank",
                "degraded": bool(spec.get("degraded")),
                "width": len(target_ids),
                "declared": True,
                "cliff_at": spec.get("cliff_at"),
                "hijackers": sorted(hijackers),
                "hard_unhealthy": sorted(hard_unhealthy),
                "soft_unhealthy": sorted(soft_unhealthy),
                "evict_bad": sorted(evict_bad),
                "holds": list(spec.get("holds") or []),
                "degradations": list(spec.get("degradations") or []),
            }
        if (
            min_keep_explicit is None
            and entry["target"]["declared"]
            and not entry["target"]["degraded"]
            and len(target_ids) == 1
        ):
            eff_min_keep = 1
        else:
            eff_min_keep = base_min_keep
        entry["min_keep"] = eff_min_keep
        stale_note = stale_by_model.get(model)
        if stale_note:
            entry["evidence"] = {"stale": True, "note": stale_note}
        if defects:
            entry["blocked"] = "members_unknown"
            entry["actions"].append({
                "op": "note",
                "detail": "成员身份不可判定（" + ", ".join(defects) + "）：本轮零写，不猜",
            })
            plan[model] = entry
            continue
        if mode == rp.UNKNOWN_MODE:
            entry["blocked"] = "pool_mode_unknown"
            entry["actions"].append({
                "op": "note",
                "detail": "池模式不可判定（pool_preview.pool_mode）：本轮零写，不猜",
            })
            plan[model] = entry
            continue
        _cal_map = calibrations_by_model or {}
        live_priority_scores = rp.member_priority_scores(model, sub)
        priority_scores = dict(live_priority_scores)
        for cid, value in scores.items():
            try:
                priority_scores.setdefault(int(cid), float(value))
            except (TypeError, ValueError):
                continue
        priority_members = sorted(set(current or []) | set(target_ids))
        priority_enabled = sub.get("sort_strategy") == "user_priority_desc"
        use_priorities = (
            priority_enabled
            and bool(priority_members)
            and any(cid in priority_scores for cid in priority_members)
        )
        priorities = (
            rp._pool_ops_mod.assign_member_priorities(priority_members, priority_scores)
            if use_priorities
            else {}
        )
        entry["priorities"] = priorities
        entry["sort_strategy"] = "user_priority_desc" if use_priorities else None
        desired = (
            rp.manual_desired_config(model, sub, use_priorities=use_priorities)
            if mode == rp.MANUAL_MODE
            else rp.desired_config(model, 0, live_sub=sub)
        )
        if use_priorities:
            desired["sort_strategy"] = "user_priority_desc"
        elif priority_enabled:
            desired["sort_strategy"] = sub.get("sort_strategy") or desired["sort_strategy"]
        entry["desired_config"] = {k: desired[k] for k in rp.CONFIG_FIELDS}
        drift = rp._config_drift(sub, desired)
        priority_drift = rp._priority_drift(sub, priorities) if use_priorities else []
        if drift or priority_drift:
            if len(sched or []) < eff_min_keep:
                entry["config_write_held"] = True
                entry["actions"].append({
                    "op": "note",
                    "detail": (
                        f"{mode} 订阅当前可调度手动成员 {len(sched or [])} < "
                        f"{eff_min_keep}：先补齐成员再写配置（暂停 update_config）"
                    ),
                })
            else:
                switches = {key: desired[key] for key in rp.STRICT_SWITCH_FIELDS}
                if use_priorities:
                    switches["sort_strategy"] = desired["sort_strategy"]
                drift_detail = [
                    {"field": field, "desired": want, "live": got}
                    for field, want, got in drift
                ]
                drift_detail += [
                    {
                        "field": "priority",
                        "channel_id": item["channel_id"],
                        "desired": item["want"],
                        "live": item["live"],
                    }
                    for item in priority_drift
                ]
                action = {
                    "op": "update_config",
                    "sub_id": sub.get("id"),
                    "drift": drift_detail,
                    "switches": switches,
                }
                if priorities:
                    action["priorities"] = priorities
                entry["actions"].append(action)
        target_set = set(target_ids)
        removable: dict[int, bool] = {}
        protected: set[int] = set()
        for member in pool_preview.manual_members(sub):
            if member.channel_id in target_set:
                continue
            if rp._satisfies_strict_gate(member.raw, sub):
                protected.add(member.channel_id)
            removable[member.channel_id] = rp._strict_gate_violation(member.raw)
        model_allow_remove = True if allow_remove is None else bool(allow_remove)
        policy_remove = (
            mode == rp.MANUAL_MODE
            or (bool(entry.get("pool_auto_empty")) and len(sched or []) >= eff_min_keep)
        )
        allow_add = True
        if entry["target"]["declared"] and (entry["target"]["degraded"] or len(target_ids) < eff_min_keep):
            model_allow_remove = False
            entry["actions"].append({
                "op": "note",
                "detail": f"目标成员 {len(target_ids)} 条 < {eff_min_keep}：只补位不删（degraded）",
            })
        if stale_note and not quick_fix:
            allow_add = False
            model_allow_remove = False
            entry["actions"].append({
                "op": "note",
                "detail": (
                    f"证据过期/缺失（{stale_note}）：常规成员写暂停，只做 config 收敛；"
                    "请先 refresh-channels 或确认渠道硬失败后走 --force-recovery"
                ),
            })
        snap_ts = (snapshot_ts_by_model or {}).get(model)
        eff_snap_ts = None if quick_fix else snap_ts
        healthy_sched = [
            c
            for c in (sched or [])
            if c not in hard_unhealthy and c not in cooling_set and c in scores and c in raw_ratios
        ]
        winner_ok = False
        if healthy_sched and best_score is not None and best_score > 0:
            winner_cid = min(healthy_sched, key=lambda c: (raw_ratios[c], c))
            winner_ok = scores[winner_cid] <= best_score * 1.12
        core_threshold = (
            anchor_score * 1.15 if (anchor_score is not None and anchor_score > 0) else None
        )
        base_sched = healthy_sched_members if cooling_set else sched
        active_healthy = (
            [c for c in base_sched if c not in hard_unhealthy]
            if base_sched is not None
            else None
        )
        ops = rp.plan_member_ops(
            current or [],
            target_ids,
            schedulable=sched,
            healthy_schedulable=active_healthy,
            removable=removable,
            protected=protected,
            hijackers=hijackers,
            hard_unhealthy=hard_unhealthy,
            soft_unhealthy=soft_unhealthy,
            evict_bad=evict_bad,
            scores=scores,
            created_at=rp._pool_ops_mod._member_created_at(sub),
            removed_at=rp._pool_ops_mod._member_removed_at(sub),
            snapshot_ts=eff_snap_ts,
            min_keep=eff_min_keep,
            policy_remove=policy_remove,
            replace_gain=replace_gain,
            lazy_pool=lazy_pool,
            winner_ok=winner_ok,
            core_threshold=core_threshold,
            allow_add=allow_add,
            allow_remove=model_allow_remove,
            dead_members=set(dead_members) if dead_members else None,
        )
        for cid in ops["adds"]:
            entry["actions"].append({
                "op": "add_member",
                "sub_id": sub.get("id"),
                "channel_id": cid,
            })
        for cid in ops["removes"]:
            action = {
                "op": "remove_member",
                "sub_id": sub.get("id"),
                "channel_id": cid,
                "why": ops["reasons"].get(cid, "strict_gate_violated"),
            }
            paired = ops["pairs"].get(cid)
            if paired is not None:
                action["paired_with"] = paired
                action["score_gain"] = (
                    round(1.0 - scores[paired] / scores[cid], 4)
                    if scores.get(cid) and scores.get(paired) is not None
                    else None
                )
            entry["actions"].append(action)
        if ops["holds"]:
            entry["member_holds"] = ops["holds"]
        entry["reconciled"] = not any(
            a.get("op") in rp.ACTIONABLE_OPS for a in entry["actions"]
        )
        plan[model] = entry
    return plan
