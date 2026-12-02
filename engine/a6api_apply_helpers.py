"""A6API apply 执行器的纯/无状态辅助（create 候选、错误分类、幂等收养）。

从 `a6api_apply_exec.py` 拆出以满足单模块体量守卫；不持有状态、不导入 CLI。
"""
from __future__ import annotations

from typing import Any

from . import a6api_http
from . import a6api_pool_ops as _pool_ops
from . import pool_preview

ApiError = a6api_http.ApiError
#: 上游 409 明确错误码：同一 token×model 已有订阅（并发/另一腿已建）→ 幂等收养。
DUPLICATE_SUBSCRIPTION_CODE = "subscription_duplicate_token_model"


def _create_candidates(create: dict) -> list[int]:
    """create action 的证据序候选（channels 在前、fallback 顺延；去重保序）。"""
    out: list[int] = []
    for raw in create.get("channels") or []:
        cid = raw.get("channel_id") if isinstance(raw, dict) else raw
        try:
            value = int(cid)
        except (TypeError, ValueError):
            continue
        if value > 0 and value not in out:
            out.append(value)
    for raw in create.get("fallback_channel_ids") or ():
        try:
            value = int(raw)
        except (TypeError, ValueError):
            continue
        if value > 0 and value not in out:
            out.append(value)
    return out


def _is_channel_unavailable_error(err: object) -> bool:
    """判定上游写接口返回的渠道不可用/已停用/已下架错误（可顺延尝试下一候选）。"""
    text = str(err or "").lower()
    return (
        "channel_disabled_or_unavailable" in text
        or "channel_not_found" in text
        or "channel_not_in_marketplace" in text
    )


def _member_identity_unjudgeable(err: object) -> bool:
    """成员写失败是否已使池身份不可判定：此时删除不安全，必须整轮零删。"""
    text = str(err or "").lower()
    return "成员身份不可判定" in str(err or "") or "readbackerror" in text


def _switch_same(field: str, live: object, want: object) -> bool:
    """config 开关等值（字符串/数字混合由 billing_adapter 口径判定）。"""
    try:
        from .billing_adapter import _switch_same as _impl
    except Exception:  # noqa: BLE001 — 缺实现时退化为直接比较
        return live == want
    return bool(_impl(field, want, live))


def _adopt_duplicate_create(
    rp: Any,
    ba: Any,
    writer: Any,
    model: str,
    *,
    base: str,
    sess: str,
    uid: str,
    token_id: int,
    desired: dict,
    wanted_cids: list[int],
    steps: list[str],
    gate_digest: str,
    hard: bool,
) -> dict:
    """409 ``subscription_duplicate_token_model`` 的幂等收养：重 fetch → config/成员补位。

    不发失败：同一 token×model 已有订阅是「另一腿已建」的正常并发结果。按 token 定位
    唯一订阅后，以 update_config（仅差异开关）+ add_member（缺失成员）收养，读回成立
    才 `record_write(ok=True, kind="create")`（不计 fail_streak）。
    """
    subs = rp.fetch_subscriptions(base, sess, uid, token_id)
    mine = [
        sub for sub in subs or ()
        if isinstance(sub, dict) and sub.get("model_name") == model
    ]
    sub_ids = sorted({int(sub.get("id")) for sub in mine
                      if isinstance(sub.get("id"), int) or str(sub.get("id") or "").isdigit()})
    if len(sub_ids) != 1:
        raise ApiError(
            f"create 撞 409 {DUPLICATE_SUBSCRIPTION_CODE}，但 token 下 model={model!r} "
            f"订阅命中 {len(sub_ids)} 个（无法唯一收养）"
        )
    steps.append(
        f"create 撞 409 {DUPLICATE_SUBSCRIPTION_CODE}：收养已有 sub id={sub_ids[0]}"
    )
    writes = 0
    for _attempt in (0, 1):
        pool = writer.read_pool(model)
        identity = {"channels": pool.get("channels_raw") or []}
        current = _pool_ops._member_ids(identity) or []
        live_switches = dict(pool.get("switches") or {})
        diff = {
            key: desired[key]
            for key in ba.POOL_SWITCH_FIELDS
            if key in desired and not _switch_same(key, live_switches.get(key), desired[key])
        }
        version = pool.get("config_version")
        if diff and isinstance(version, int) and not isinstance(version, bool) and version >= 1:
            rb = writer.write_config(
                model, switches=diff, expected_config_version=version
            )
            if not rb.ok:
                raise ApiError(f"收养 update_config 失败: {rb.error}")
            writes += 1
            steps.extend(rb.steps)
            steps.append(f"收养 update_config：{sorted(diff)}")
        added: list[int] = []
        for cid in wanted_cids:
            if cid in current:
                continue
            rb = writer.add_member(model, cid)
            if not rb.ok:
                if _is_channel_unavailable_error(rb.error):
                    steps.append(f"收养候选 {cid} 上游不可用，跳过")
                    continue
                raise ApiError(f"收养 add_member {cid} 失败: {rb.error}")
            writes += 1
            current.append(cid)
            added.append(cid)
            steps.extend(rb.steps)
        if diff and not (isinstance(version, int) and version >= 1):
            raise ApiError("收养读回缺 config_version（整数 >= 1），无法 update_config")
        break
    final = writer.read_pool(model)
    final_view = {"channels": final.get("channels_raw") or []}
    got = _pool_ops._member_ids(final_view) or []
    sched = _pool_ops._schedulable_member_ids(final_view) or []
    missing = [cid for cid in wanted_cids if cid not in got]
    if missing:
        steps.append(f"收养后仍缺成员 {missing}（降级，留待下轮）")
    rp.record_write(model, ok=True, kind="create")
    if hard:
        rp.mark_hard_write(model)
    rp._log_decision(
        model, "write", writes=writes, note="adopted_duplicate_token_model",
        gate_digest=gate_digest, tolerated=[],
    )
    return {
        "ok": True, "held": False, "writes": writes, "steps": steps,
        "error": None, "degraded": bool(missing),
        "members": got, "schedulable": sched, "pool_view": final,
    }


def preview_gate_plan(
    models: list[str],
    subs_by_model: dict[str, list[dict]],
    active_models: set[str],
) -> tuple[dict[str, dict], dict[str, str]]:
    """按平台 preview 给每个 live 订阅选本轮 desired 门槛，并记录决策（诊断用）。"""
    gates: dict[str, dict] = {}
    decisions: dict[str, str] = {}
    for model in models:
        subs = subs_by_model.get(model) or []
        if not subs:
            decisions[model] = "needs_provisioning"
            continue
        sub = pool_preview.canonical_subscription(subs)
        if sub is None:
            decisions[model] = "needs_provisioning"
            continue
        gate = pool_preview.live_gate(sub)
        matched = pool_preview.observed_matched(sub)
        items = pool_preview.preview_items(sub)
        if gate is None:
            decisions[model] = "unknown_gate"
            continue
        if matched is None:
            gates[model] = gate.as_config()
            decisions[model] = "unknown"
            continue
        if not pool_preview.sim_calibrated(items, gate, matched):
            gates[model] = gate.as_config()
            decisions[model] = "uncalibrated"
            continue
        active = model in active_models
        if matched == 0:
            choice = pool_preview.choose_top_gate(items)
            if choice is None:
                for want in range(pool_preview.TOP_TARGET, 0, -1):
                    fallback = pool_preview.choose_widen_gate(
                        items, gate, want_min=want, want_max=want)
                    if fallback is not None:
                        choice = fallback
                        break
            if choice is None:
                gates[model] = gate.as_config()
                decisions[model] = "no_expressible_top"
            else:
                chosen, count = choice
                gates[model] = chosen.as_config()
                decisions[model] = f"recover_top{count}"
            continue
        if matched < pool_preview.TARGET_MIN:
            widened = None
            for want_min, want_max in (
                (matched + 1, min(pool_preview.TOP_TARGET, matched + 2)),
                (pool_preview.TARGET_MIN, pool_preview.TOP_TARGET),
            ):
                if want_min > want_max:
                    continue
                widened = pool_preview.choose_widen_gate(
                    items, gate, want_min=want_min, want_max=want_max)
                if widened is not None:
                    break
            if widened is None:
                gates[model] = gate.as_config()
                decisions[model] = "hold:low"
            else:
                chosen, count = widened
                gates[model] = chosen.as_config()
                decisions[model] = f"widen_top{count}(was{matched})"
            continue
        if matched <= pool_preview.TARGET_MAX:
            gates[model] = gate.as_config()
            decisions[model] = "converged" if active else "idle"
            continue
        if not active:
            gates[model] = gate.as_config()
            decisions[model] = "hold:cold_high"
            continue
        choice = pool_preview.choose_top_gate(items)
        if choice is None:
            choice = pool_preview.choose_gate(
                items, gate, target_min=pool_preview.TARGET_MIN,
                target_max=pool_preview.TOP_TARGET, allow_loosen=False)
        if choice is None:
            gates[model] = gate.as_config()
            decisions[model] = "hold:no_expressible_top"
            continue
        chosen, count = choice
        tighter = (
            chosen.max_ratio <= gate.max_ratio
            and chosen.min_cache_hit_rate_bps >= gate.min_cache_hit_rate_bps
        )
        if not tighter:
            gates[model] = gate.as_config()
            decisions[model] = "hold:not_tighter"
        elif count < pool_preview.TARGET_MIN and matched >= pool_preview.TARGET_MIN:
            gates[model] = gate.as_config()
            decisions[model] = f"hold:cliff{matched}->{count}"
        elif count > pool_preview.TOP_TARGET:
            gates[model] = gate.as_config()
            decisions[model] = f"hold:no_expressible_top(count={count})"
        else:
            gates[model] = chosen.as_config()
            decisions[model] = f"tighten_top{count}"
    return gates, decisions
