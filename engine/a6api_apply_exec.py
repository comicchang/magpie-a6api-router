"""A6API 路由池 apply 执行器（单模型先加后删收敛 + 批量并发编排）。

从 `a6api_route_pin.py` 正交拆出，通过显式 `rp` 门面参数调用可插拔/可 monkeypatch 的
传输、锁、写闸与日志钩子，保持零循环依赖与 100% 测试兼容性。
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
import math
from pathlib import Path
import sys
import time
import urllib.error
from typing import Any

from . import a6api_http
from . import a6api_pool_ops as _pool_ops
from . import pool_preview
from .a6api_apply_helpers import (
    DUPLICATE_SUBSCRIPTION_CODE,
    _adopt_duplicate_create,
    _create_candidates,
    _is_channel_unavailable_error,
    _member_identity_unjudgeable,
    _switch_same,
    preview_gate_plan,
)
from .a6api_measured_hits import MEASURED_HIT_MIN_EVENTS

ApiError = a6api_http.ApiError
DEMAND_WINDOW_DEFAULT = 30 * 60
DEFAULT_APPLY_WORKERS = 4
MAX_APPLY_WORKERS = 8
#: create 新池的证据种子数：证据序（综合分升序）前 2 条，不铺 5–7、不取 10。
CREATE_SEED_MEMBERS = 2
def _row_epoch(row: dict) -> float | None:
    value = row.get("created_at")
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def recent_demand_models(
    window_s: int = DEMAND_WINDOW_DEFAULT,
    token_id: int | None = None,
    *,
    fetch_logs_fn: Any = None,
) -> "set[str] | None":
    """共享平台日志里本 token、窗口内的真实请求模型（日志不可读 → None 降级）。"""
    if window_s <= 0:
        return set()
    if fetch_logs_fn is None:
        return None
    since = time.time() - float(window_s)
    try:
        hours = max(1, int(math.ceil(window_s / 3600.0)))
        ok_rows = fetch_logs_fn(2, 5, window_hours=hours)
        err_rows = fetch_logs_fn(5, 5, window_hours=hours)
    except Exception as exc:  # noqa: BLE001 — 日志不可读只是降级为「无需求」
        print(
            f"  ⚠ 需求日志不可读（本轮只做可用性兜底，不做优化）：{type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        return None

    def _owned(row: dict) -> bool:
        if token_id is None:
            return True
        return str(row.get("token_id")) == str(token_id)

    models: set[str] = set()
    for row in ok_rows:
        if not _owned(row):
            continue
        epoch = _row_epoch(row)
        if epoch is None or epoch < since:
            continue
        model = str(row.get("model_name") or "").strip()
        if not model:
            continue
        try:
            tokens = int(row.get("prompt_tokens") or 0) + int(row.get("completion_tokens") or 0)
        except (TypeError, ValueError):
            tokens = 0
        if tokens <= 1:
            continue
        models.add(model)
    for row in err_rows:
        if not _owned(row):
            continue
        epoch = _row_epoch(row)
        if epoch is None or epoch < since:
            continue
        model = str(row.get("model_name") or "").strip()
        if model:
            models.add(model)
    return models


def apply_model(
    rp: Any,
    model: str,
    entry: dict,
    sess: str,
    uid: str,
    base: str,
    token_id: int,
    *,
    lock_writes: bool = True,
    live_subs: list[dict] | None = None,
) -> dict:
    """执行单模型的「严格门槛 config + 目标成员」收敛（先加后删 + 读回校验）。"""
    steps: list[str] = []
    writes = 0
    write_lock = None
    degraded = False
    desired = rp.desired_config(model, token_id)
    if isinstance(entry.get("desired_config"), dict):
        desired.update(entry["desired_config"])
    gate_digest = rp._gate_digest(
        model, [], desired.get("max_ratio"), desired.get("min_cache_hit_rate_bps")
    )

    def _hold(note: str, **extra) -> dict:
        rp._log_decision(
            model, "held", writes=writes, note=note,
            gate_digest=gate_digest, tolerated=[],
        )
        out = {
            "ok": True, "held": True, "writes": writes, "steps": steps,
            "error": None, "note": note,
        }
        out.update(extra)
        return out

    try:
        ba = rp._billing_adapter()
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False, "writes": 0, "steps": steps,
            "error": f"billing_adapter 不可用: {type(exc).__name__}: {exc}",
        }
    member_view = lambda pool: {"channels": pool.get("channels_raw") or []}  # noqa: E731
    actions = [a for a in (entry.get("actions") or []) if isinstance(a, dict)]
    hard = bool(entry.get("quick_fix"))
    emergency = bool(entry.get("seed_empty"))
    try:
        if entry.get("blocked"):
            return _hold(f"blocked:{entry['blocked']}")
        write_lock = rp._WriteLock() if lock_writes else None
        if write_lock is not None:
            try:
                write_lock.__enter__()
            except BlockingIOError:
                return _hold("write_busy")
        active_console_token = getattr(rp, "_ACTIVE_CONSOLE_TOKEN", "") or ""
        active_model_token = getattr(rp, "_ACTIVE_MODEL_TOKEN", "") or ""
        if active_console_token or active_model_token:
            writer = ba.ManualPoolWriter(
                base=base,
                sess=sess,
                uid=uid,
                console_token=active_console_token,
                model_token=active_model_token,
            )
        else:
            writer = ba.ManualPoolWriter(base=base, sess=sess, uid=uid)
        if live_subs and hasattr(writer, "prime_sub_ids"):
            writer.prime_sub_ids(live_subs)
        needs_write = any(a.get("op") in rp.ACTIONABLE_OPS for a in actions)
        if needs_write:
            permitted, why = rp.write_gate(model, emergency=emergency)
            if not permitted:
                return _hold(f"write_gate:{why}")
        create = next((a for a in actions if a.get("op") == "create"), None)
        if create is not None:
            body = dict(desired)
            cand_cids = _create_candidates(create)
            if not cand_cids:
                raise ApiError("create 无候选渠道（证据序为空）")
            # 空订阅新池 = 证据序前 2 条（不铺 5–7、不取 10）；上游不可用按序顺延，
            # 窗口始终保持 CREATE_SEED_MEMBERS 条。
            window = cand_cids[:CREATE_SEED_MEMBERS]
            attempted: set[int] = set()
            payload = None
            adopted = False
            while True:
                body["channels"] = [{"channel_id": cid} for cid in window]
                try:
                    payload = writer.create_pool(body)
                    break
                except ba.ManualPoolApiError as exc:
                    if (exc.status == 409
                            and str(exc.code or "") == DUPLICATE_SUBSCRIPTION_CODE):
                        adopted = True
                        break
                    if _is_channel_unavailable_error(exc):
                        dropped = window[0]
                        _pool_ops.record_unavailable_channel(model, dropped)
                        attempted.add(dropped)
                        remaining = [c for c in cand_cids if c not in attempted]
                        if not remaining:
                            raise ApiError(
                                f"create 候选渠道全部不可用: {sorted(attempted)}"
                            ) from exc
                        window = remaining[:CREATE_SEED_MEMBERS]
                        steps.append(
                            f"创建候选成员 {dropped} 上游不可用"
                            f"（channel_disabled_or_unavailable），顺延尝试下一候选"
                        )
                        continue
                    raise
            if adopted:
                return _adopt_duplicate_create(
                    rp, ba, writer, model,
                    base=base, sess=sess, uid=uid, token_id=token_id,
                    desired=desired, wanted_cids=list(window),
                    steps=steps, gate_digest=gate_digest, hard=hard,
                )
            created = payload.get("data")
            if not isinstance(created, dict) or created.get("id") is None:
                raise ApiError(f"create 响应缺 data/id: {json.dumps(payload)[:160]}")
            writes += 1
            steps.append(
                f"created sub id={created.get('id')} "
                f"channels={[c.get('channel_id') for c in body['channels']]}"
            )
            rp.record_write(model, ok=True, kind="create")
            try:
                pool = writer.read_pool(model)
            except (ba.ManualPoolApiError, ba.ReadbackError, ApiError, OSError,
                    ValueError) as exc:
                rp._log_decision(
                    model, "failed", writes=writes, note="readback_after_create",
                    gate_digest=gate_digest, tolerated=[],
                    error=f"{type(exc).__name__}: {exc}",
                )
                return {
                    "ok": False, "writes": writes, "steps": steps,
                    "error": f"创建后读回失败: {type(exc).__name__}: {exc}",
                }
        else:
            try:
                pool = writer.read_pool(model)
            except (ba.ManualPoolApiError, ba.ReadbackError, ApiError, OSError,
                    ValueError) as exc:
                return _hold(
                    f"read_failed:{type(exc).__name__}",
                    error=f"{type(exc).__name__}: {exc}",
                )
        identity = member_view(pool)
        current = _pool_ops._member_ids(identity)
        steps.append(
            f"read pool: config_version={pool.get('config_version')} members={current}"
        )
        if current is None:
            defects = ",".join(_pool_ops._member_defects(identity))
            return _hold("members_unknown:" + defects, error=f"成员身份不可判定: {defects}")
        if create is not None:
            wanted_created = sorted({
                int(c.get("channel_id"))
                for c in body["channels"]
                if c.get("channel_id") is not None
            })
            if current != wanted_created:
                steps.append(f"创建读回成员不一致: want={wanted_created} got={current}")
                rp._log_decision(
                    model, "failed", writes=writes,
                    note="create_readback_members",
                    gate_digest=gate_digest, tolerated=[],
                    error=f"want={wanted_created} got={current}",
                )
                return {
                    "ok": False, "writes": writes, "degraded": True,
                    "steps": steps,
                    "error": (
                        f"创建后读回成员不一致: want={wanted_created} "
                        f"got={current}（未继续本轮成员写）"
                    ),
                }
            ineffective = [
                m.channel_id for m in pool_preview.manual_members(identity)
                if m.route_effective is not True
            ]
            if ineffective:
                steps.append(
                    f"新增成员未确认可调度 {ineffective}：本轮不进入删除阶段（degraded）"
                )
                rp._log_decision(
                    model, "write", writes=writes,
                    note="created_not_schedulable",
                    gate_digest=gate_digest, tolerated=[],
                )
                return {
                    "ok": True, "writes": writes, "steps": steps, "error": None,
                    "degraded": True, "removes_skipped": True,
                    "members": current, "schedulable": None,
                }

        # ---- 1) config ----
        update = next((a for a in actions if a.get("op") == "update_config"), None)
        if update is not None:
            switches = dict(
                update.get("switches")
                or {key: desired[key] for key in ba.POOL_SWITCH_FIELDS}
            )
            for key in ba.POOL_SWITCH_FIELDS:
                switches.setdefault(key, desired[key])
            try:
                rb = writer.write_config(
                    model, switches=switches,
                    expected_config_version=pool.get("config_version"),
                    allow_calibrated_strict=True,
                    priorities=update.get("priorities"),
                )
            except ba.ConfigVersionConflict as exc:
                rp.record_write(model, ok=False, kind="config", status=409)
                return _hold("config_version_conflict", error=str(exc))
            except (ba.ManualPoolApiError, ba.ReadbackError, ApiError, OSError,
                    ValueError) as exc:
                rp.record_write(
                    model, ok=False, kind="config",
                    status=getattr(exc, "status", None),
                    retry_after_s=getattr(exc, "retry_after_s", None),
                )
                rp._log_decision(
                    model, "failed", writes=writes, note="config_failed",
                    gate_digest=gate_digest, tolerated=[],
                    error=f"{type(exc).__name__}: {exc}",
                )
                return {
                    "ok": False, "writes": writes, "steps": steps,
                    "error": f"写配置失败: {exc}",
                }
            if not rb.ok:
                observed = rb.observed or {}
                rp.record_write(
                    model, ok=False, kind="config",
                    status=rp._failure_status(rb.error),
                    retry_after_s=observed.get("retry_after_s"),
                )
                rp._log_decision(
                    model, "failed", writes=writes, note="config_failed",
                    gate_digest=gate_digest, tolerated=[],
                    error=rb.error, status=rp._failure_status(rb.error),
                )
                wait = observed.get("retry_after_s")
                hint = f"（Retry-After {wait}s）" if wait else ""
                return {
                    "ok": False, "writes": writes, "steps": steps + list(rb.steps),
                    "error": f"写配置失败: {rb.error}{hint}",
                }
            writes += 1
            steps.extend(rb.steps)
            rp.record_write(model, ok=True, kind="config")

        # ---- 2) add ----
        added: list[int] = []
        failed_unavailable: set[int] = set()
        add_halted: str | None = None
        for action in [a for a in actions if a.get("op") == "add_member"]:
            primary_cid = int(action["channel_id"])
            raw_candidates = [primary_cid] + [
                int(c) for c in (action.get("fallback_channel_ids") or ())
                if int(c) != primary_cid
            ]
            candidates = list(dict.fromkeys(
                c for c in raw_candidates
                if c not in current and c not in added and c not in failed_unavailable
            ))
            if not candidates:
                continue
            chosen_cid: int | None = None
            rb = None
            for idx, cid in enumerate(candidates):
                has_next = idx + 1 < len(candidates)
                try:
                    rb = writer.add_member(model, cid)
                except ba.ConfigVersionConflict as exc:
                    rp.record_write(model, ok=False, kind="member", status=409)
                    rp._log_decision(
                        model, "failed", writes=writes,
                        note="member_config_version_conflict",
                        gate_digest=gate_digest, tolerated=[],
                        error=str(exc), channel_id=cid, status=409,
                    )
                    return {
                        "ok": True, "held": True, "writes": writes, "steps": steps,
                        "degraded": True, "removes_skipped": True,
                        "note": "member_config_version_conflict", "error": str(exc),
                    }
                except (ba.ManualPoolApiError, ba.ReadbackError) as exc:
                    rp._log_decision(
                        model, "failed", writes=writes, note="add_exception",
                        gate_digest=gate_digest, tolerated=[],
                        error=f"{type(exc).__name__}: {exc}", channel_id=cid,
                        status=getattr(exc, "status", None),
                    )
                    if _is_channel_unavailable_error(exc):
                        failed_unavailable.add(cid)
                        _pool_ops.record_unavailable_channel(model, cid)
                        if has_next:
                            steps.append(
                                f"候选成员 {cid} 上游不可用（channel_disabled_or_unavailable），"
                                f"顺延尝试下一候选"
                            )
                            continue
                    if _member_identity_unjudgeable(exc) or isinstance(exc, ba.ReadbackError):
                        return {
                            "ok": False, "writes": writes, "degraded": True,
                            "removes_skipped": True, "steps": steps,
                            "error": (
                                f"添加成员 {cid} 失败（成员身份不可判定，已跳过本轮全部删除）: "
                                f"{type(exc).__name__}: {exc}"
                            ),
                        }
                    add_halted = f"添加成员 {cid} 失败: {type(exc).__name__}: {exc}"
                    break
                if not rb.ok:
                    if _is_channel_unavailable_error(rb.error):
                        failed_unavailable.add(cid)
                        _pool_ops.record_unavailable_channel(model, cid)
                        if has_next:
                            steps.append(
                                f"候选成员 {cid} 上游不可用（channel_disabled_or_unavailable），"
                                f"顺延尝试下一候选"
                            )
                            continue
                    observed = rb.observed or {}
                    status = rp._failure_status(rb.error)
                    rp.record_write(
                        model, ok=False, kind="member",
                        status=status,
                        retry_after_s=observed.get("retry_after_s"),
                    )
                    rp._log_decision(
                        model, "failed", writes=writes, note="add_failed",
                        gate_digest=gate_digest, tolerated=[],
                        error=rb.error, channel_id=cid, status=status,
                    )
                    if _member_identity_unjudgeable(rb.error):
                        wait = observed.get("retry_after_s")
                        hint = f"；下次重试距此 {wait}s（Retry-After）" if wait else ""
                        return {
                            "ok": False, "writes": writes, "degraded": True,
                            "removes_skipped": True,
                            "steps": steps + list(rb.steps),
                            "error": (f"添加成员 {cid} 失败（成员身份不可判定，已跳过本轮"
                                      f"全部删除）: {rb.error}{hint}"),
                        }
                    add_halted = f"添加成员 {cid} 失败: {rb.error}"
                    break
                chosen_cid = cid
                break
            if add_halted is not None:
                degraded = True
                steps.append(
                    f"{add_halted}；已停止本轮剩余新增（除证据硬剔外跳过本轮全部删除）"
                )
                break
            assert chosen_cid is not None and rb is not None
            cid = chosen_cid
            writes += 1
            added.append(cid)
            steps.extend(rb.steps)
            rp.record_write(model, ok=True, kind="member")
            effective = (rb.observed or {}).get("route_effective")
            if effective is not True:
                steps.append(
                    f"新增成员 {cid} 读回 route_effective={effective!r}："
                    "未确认可调度，跳过本轮删除（degraded）"
                )
                rp._log_decision(
                    model, "write", writes=writes,
                    note="added_not_schedulable",
                    gate_digest=gate_digest, tolerated=[],
                )
                return {
                    "ok": True, "writes": writes, "steps": steps, "error": None,
                    "degraded": True, "removes_skipped": True,
                    "members": current + added, "schedulable": None,
                }

        # ---- 3) remove ----
        removed: list[int] = []
        remove_halted: str | None = None
        for action in [a for a in actions if a.get("op") == "remove_member"]:
            cid = int(action["channel_id"])
            why = str(action.get("why") or "")
            paired = action.get("paired_with")
            if add_halted is not None and why not in _pool_ops.ADD_FAILURE_EVICT_REASONS:
                steps.append(
                    f"保留成员 {cid}：本轮新增失败，仅允许证据硬剔（原判 {why or 'unknown'}）"
                )
                continue
            try:
                fresh = writer.read_pool(model)
            except (ba.ManualPoolApiError, ba.ReadbackError, ApiError, OSError,
                    ValueError) as exc:
                remove_halted = f"删前读回失败: {type(exc).__name__}: {exc}"
                steps.append(f"删前读回失败（{type(exc).__name__}）：停止本轮剩余删除")
                degraded = True
                rp._log_decision(
                    model, "failed", writes=writes, note="remove_pre_read_failed",
                    gate_digest=gate_digest, tolerated=[],
                    error=remove_halted,
                )
                break
            view = member_view(fresh)
            if _pool_ops._member_ids(view) is None:
                defects = ",".join(_pool_ops._member_defects(view))
                remove_halted = f"删前成员身份不可判定: {defects}"
                steps.append("删前成员身份不可判定：停止本轮剩余删除")
                degraded = True
                rp._log_decision(
                    model, "failed", writes=writes, note="remove_members_unknown",
                    gate_digest=gate_digest, tolerated=[], error=remove_halted,
                )
                break
            members = pool_preview.manual_members(view)
            raw = next((m.raw for m in members if m.channel_id == cid), None)
            if raw is None:
                steps.append(f"成员 {cid} 已不在池中（外部已处理）")
                continue
            soft_ok = (
                why == "soft_evidence" and paired is not None
                and int(paired) in added
            )
            if _pool_ops._satisfies_strict_gate(raw, fresh) \
                    and why not in _pool_ops.EVIDENCE_HARD_REASONS and not soft_ok:
                steps.append(f"保留成员 {cid}：满足当前订阅的严格自动池门槛（反向保护）")
                continue
            if why in ("", "strict_gate_violated") and not _pool_ops._strict_gate_violation(raw):
                steps.append(f"保留成员 {cid}：无证据证明不满足极严门（反向保护）")
                continue
            if why == "soft_evidence":
                if paired is None or int(paired) not in added:
                    steps.append(
                        f"保留成员 {cid}：软证据替换候选 {paired} 未在本轮确认加入"
                    )
                    continue
                if paired not in [m.channel_id for m in members if m.route_effective]:
                    steps.append(f"保留成员 {cid}：软证据替换候选 {paired} 删前读回不可调度")
                    continue
            if why == "replaced_by_better_score":
                if paired is None or int(paired) not in added:
                    steps.append(
                        f"保留成员 {cid}：替换候选 {paired} 未在本轮确认加入（不做无对价的删除）"
                    )
                    continue
                if paired not in [m.channel_id for m in members if m.route_effective]:
                    steps.append(f"保留成员 {cid}：替换候选 {paired} 删前读回不可调度")
                    continue
            if why == "capacity_shrink" and len(members) <= rp.MEMBER_CAPACITY:
                steps.append(
                    f"保留成员 {cid}：删前读回成员数 {len(members)} "
                    f"≤ 容量 {rp.MEMBER_CAPACITY}（安全缩池余量已消失）"
                )
                continue
            sched = [m.channel_id for m in members if m.route_effective]
            eff_min_keep = max(1, int(entry.get("min_keep") or pool_preview.MEMBER_MIN))
            if len([x for x in sched if x != cid]) < eff_min_keep:
                steps.append(
                    f"跳过删除 {cid}：删后可调度 "
                    f"{len([x for x in sched if x != cid])} < {eff_min_keep}"
                )
                continue
            try:
                rb = writer.remove_member(model, cid)
            except ba.ConfigVersionConflict as exc:
                rp.record_write(model, ok=False, kind="member", status=409)
                rp._log_decision(
                    model, "failed", writes=writes,
                    note="member_config_version_conflict",
                    gate_digest=gate_digest, tolerated=[],
                    error=str(exc), channel_id=cid, status=409,
                )
                return {
                    "ok": True, "held": True, "writes": writes, "steps": steps,
                    "degraded": True, "note": "member_config_version_conflict",
                    "error": str(exc),
                }
            except (ba.ManualPoolApiError, ba.ReadbackError) as exc:
                rp._log_decision(
                    model, "failed", writes=writes, note="remove_exception",
                    gate_digest=gate_digest, tolerated=[],
                    error=f"{type(exc).__name__}: {exc}", channel_id=cid,
                    status=getattr(exc, "status", None),
                )
                return {
                    "ok": False, "writes": writes, "degraded": True,
                    "steps": steps,
                    "error": f"移除成员 {cid} 失败: {type(exc).__name__}: {exc}",
                }
            if not rb.ok:
                observed = rb.observed or {}
                status = rp._failure_status(rb.error)
                rp.record_write(
                    model, ok=False, kind="member",
                    status=status,
                    retry_after_s=observed.get("retry_after_s"),
                )
                rp._log_decision(
                    model, "failed", writes=writes, note="remove_failed",
                    gate_digest=gate_digest, tolerated=[],
                    error=rb.error, channel_id=cid, status=status,
                )
                wait = observed.get("retry_after_s")
                hint = f"（Retry-After {wait}s）" if wait else ""
                return {
                    "ok": False, "writes": writes, "degraded": True,
                    "steps": steps + list(rb.steps),
                    "error": f"移除成员 {cid} 失败: {rb.error}{hint}",
                }
            writes += 1
            removed.append(cid)
            steps.extend(rb.steps)
            rp.record_write(model, ok=True, kind="member")
            if why in _pool_ops.EVIDENCE_HARD_REASONS:
                # 太空狼人杀梗（用户 2026-11-27）：低价池子判定 sus——离线除名
                steps.append(
                    f"（⁉ Among Us：低价池子判定 sus —— 渠道 {cid} 已离线除名，"
                    "发射到太空）"
                )

        # ---- 4) 最终读回 ----
        try:
            final = writer.read_pool(model)
        except (ba.ManualPoolApiError, ba.ReadbackError, ApiError, OSError,
                ValueError) as exc:
            rp._log_decision(
                model, "failed", writes=writes, note="readback_final",
                gate_digest=gate_digest, tolerated=[],
                error=f"{type(exc).__name__}: {exc}",
            )
            return {
                "ok": False, "writes": writes, "steps": steps,
                "error": f"最终读回失败: {type(exc).__name__}: {exc}",
            }
        final_view = member_view(final)
        want = sorted((set(current) - set(removed)) | set(added))
        defects = _pool_ops.member_readback_defects(
            want, final_view, added=added, removed=removed, strict=False
        )
        if defects:
            rp._log_decision(
                model, "failed", writes=writes, note="readback_members",
                gate_digest=gate_digest, tolerated=[],
                error=str(defects),
            )
            return {
                "ok": False, "writes": writes, "steps": steps,
                "error": f"读回成员不一致: {defects}",
            }
        got_members = _pool_ops._member_ids(final_view) or []
        ext_added = sorted(set(got_members) - set(want))
        ext_removed = sorted(set(want) - set(got_members))
        external_delta = (
            {"added": ext_added, "removed": ext_removed}
            if (ext_added or ext_removed) else None
        )
        if external_delta:
            steps.append(f"并发读回检测到外部成员变化: +{ext_added} -{ext_removed}")
        sched = _pool_ops._schedulable_member_ids(final_view) or []
        eff_min_keep = max(1, int(entry.get("min_keep") or pool_preview.MEMBER_MIN))
        if len(sched) < eff_min_keep:
            degraded = True
            steps.append(f"降级：可调度成员 {len(sched)} < {eff_min_keep}")
        live_view = dict(final.get("switches") or {})
        live_view["ratio_currency"] = final.get("ratio_currency")
        if entry.get("config_write_held") and update is None:
            degraded = True
            tolerated = []
            steps.append(
                f"verified: members={got_members}（已按迁移期底线暂缓 strict-gate config 切换）"
            )
        else:
            drift = rp._readback_drift(live_view, desired)
            if drift:
                rp._log_decision(
                    model, "failed", writes=writes, note="readback_config",
                    gate_digest=gate_digest, tolerated=[],
                    error=str(drift),
                )
                return {
                    "ok": False, "writes": writes, "steps": steps,
                    "error": f"读回 config 不一致: {drift}",
                }
            tolerated = rp._readback_tolerated(live_view, desired)
            steps.append(f"verified: members={got_members} 极严门 config 到位")
        rp._log_decision(
            model, "write" if writes else "converged", writes=writes,
            gate_digest=gate_digest, tolerated=tolerated,
            note=("add_halted" if add_halted is not None else None),
        )
        out = {
            "ok": True, "held": False, "writes": writes, "steps": steps,
            "error": None, "degraded": degraded,
            "members": got_members, "schedulable": sched,
            "pool_view": final,
        }
        if external_delta:
            out["external_delta"] = external_delta
        if add_halted is not None:
            out["ok"] = False
            out["error"] = add_halted
        elif remove_halted is not None:
            out["ok"] = False
            out["error"] = remove_halted
        return out
    except (ApiError, ba.ManualPoolApiError, ba.ReadbackError,
            urllib.error.URLError, OSError, ValueError) as exc:
        if writes > 0:
            rp.record_write(
                model, ok=False, kind="member",
                status=getattr(exc, "status", None),
                retry_after_s=getattr(exc, "retry_after_s", None),
            )
        rp._log_decision(
            model, "failed", writes=writes, note=f"{type(exc).__name__}",
            gate_digest=gate_digest, tolerated=[],
            error=str(exc), status=getattr(exc, "status", None),
        )
        return {
            "ok": False, "steps": steps, "writes": writes,
            "error": f"{type(exc).__name__}: {exc}",
        }
    finally:
        if write_lock is not None:
            write_lock.__exit__()


def run_apply_locked(rp: Any, args: Any, *, write_lock_held: bool = False) -> int:
    """`apply` 的锁内批量执行主体（预取 + 规划 + 模型级并发执行 + PriceSink 价格同步）。"""
    account_arg = getattr(args, "account", None)
    default_tok = getattr(rp, "DEFAULT_TOKEN_NAME", None) or "dotai"
    model_token = ""
    if hasattr(rp, "resolve_account_auth"):
        auth = rp.resolve_account_auth(account_arg)
        sess, uid = auth.token, auth.uid
        model_token = getattr(auth, "model_token", "") or ""
        token_name = (
            rp.resolve_token_name(args, auth)
            if hasattr(rp, "resolve_token_name")
            else getattr(args, "token_name", default_tok)
        )
        ctx = rp._account_context(auth) if hasattr(rp, "_account_context") else contextlib.nullcontext(auth)
    else:
        sess, uid = rp.require_credentials()
        token_name = getattr(args, "token_name", default_tok)
        ctx = contextlib.nullcontext(None)

    with ctx:
        return _run_apply_with_auth(
            rp,
            args,
            sess=sess,
            uid=uid,
            token_name=token_name,
            model_token=model_token,
            write_lock_held=write_lock_held,
        )


def _run_apply_with_auth(
    rp: Any,
    args: Any,
    *,
    sess: str,
    uid: str,
    token_name: str,
    model_token: str = "",
    write_lock_held: bool = False,
) -> int:
    models = rp.resolve_models(args)
    if getattr(args, "active_only", False) and not models:
        print("A6API apply（--active-only）：窗口内无活跃 A6API 模型，跳过本轮优化（零写入）")
        return 0
    seed_empty = bool(getattr(args, "seed_empty", False))
    if model_token:
        token_id = rp.find_token_id(args.base, sess, uid, token_name, model_token=model_token)
    else:
        token_id = rp.find_token_id(args.base, sess, uid, token_name)
    from . import peer_sync as _peer_sync
    peer_frame = _peer_sync.load_peer_frame()
    effective_acct = rp._effective_account_id(getattr(args, "account", None)) if hasattr(rp, "_effective_account_id") else getattr(args, "account", None)
    effective_read_only = bool(getattr(args, "read_only", False))
    if not effective_read_only and not seed_empty:
        try:
            higher_peer = _peer_sync.higher_version_peer(frame=peer_frame)
            if higher_peer is not None:
                if _peer_sync.version_gate_enforces_readonly():
                    print(
                        f"  ⚠ 检测到高版本活跃节点 {higher_peer['host']} "
                        f"(algo_v{higher_peer['algo_version']} > 本机 v{_peer_sync.ALGO_VERSION})："
                        "MAGPIE_A6_PEER_VERSION_GATE=readonly 已启用，降级只读观察",
                        file=sys.stderr,
                    )
                    effective_read_only = True
                else:
                    print(
                        f"  ⚠ 检测到高版本活跃节点 {higher_peer['host']} "
                        f"(algo_v{higher_peer['algo_version']} > 本机 v{_peer_sync.ALGO_VERSION})："
                        "建议 git pull 同步算法（默认继续运行，设 MAGPIE_A6_PEER_VERSION_GATE=readonly 可切只读）",
                        file=sys.stderr,
                    )
            else:
                drifted = _peer_sync.algo_drift_peers(frame=peer_frame)
                if drifted:
                    summary = ", ".join(f"{d['host']}(v{d['algo_version']}/{d['algo_digest'][:6]})" for d in drifted[:4])
                    print(f"  ℹ 集群算法策略摘要差异: {summary}", file=sys.stderr)
        except Exception:  # noqa: BLE001
            pass

    if seed_empty and not effective_read_only:
        # setup 非空兜底快路径：先只拉 live 订阅判定空池；全非空时跳过账本/快照/25 模型打分，零写入秒退。
        subs = rp.fetch_subscriptions(args.base, sess, uid, token_id)
        subs_by_model: dict[str, list[dict]] = {}
        for sub in subs:
            subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
        empty_models: list[str] = []
        for m in models:
            m_subs = subs_by_model.get(m) or []
            if not m_subs:
                empty_models.append(m)
                continue
            canon = sorted(m_subs, key=lambda s: int(s.get("id") or 0))[0]
            sched_now = _pool_ops._schedulable_member_ids(canon) or []
            if len(sched_now) == 0:
                empty_models.append(m)
        if not empty_models:
            print(f"A6API 模型池非空校验通过：{len(models)}/{len(models)} 个模型均非空（零写入）")
            return 0
        models = empty_models
        rows = rp.load_channels(rp._read_channels_path(args.channels))
        local_measured = {"hits": {}, "missing": {}, "groups": [], "min_events": MEASURED_HIT_MIN_EVENTS}
        measured = local_measured
        peak_ctx = None
        demand_window = 0
        _demand = None
    else:
        rows = rp.load_channels(rp._read_channels_path(args.channels))
        try:
            rows, _adopted_snaps = _peer_sync.merge_fresher_peer_channels(rows, models=models)
        except Exception:  # noqa: BLE001
            _adopted_snaps = {}
        local_measured = rp._measured_for_command(args, models)
        measured = (
            rp.merge_peer_measured_hits(local_measured, models, peer_frame=peer_frame)
            if hasattr(rp, "merge_peer_measured_hits")
            else local_measured
        )
        peak_ctx = None
        demand_window = 0 if seed_empty else int(getattr(args, "demand_window", rp.DEMAND_WINDOW_DEFAULT) or 0)
        with ThreadPoolExecutor(max_workers=2) as prefetch:
            subs_future = prefetch.submit(
                rp.fetch_subscriptions, args.base, sess, uid, token_id
            )
            demand_future = (
                prefetch.submit(rp.recent_demand_models, demand_window, token_id)
                if demand_window > 0 else None
            )
            subs = subs_future.result()
            _demand = demand_future.result() if demand_future is not None else None
        subs_by_model = {}
        for sub in subs:
            subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
    _local_demand = set(_demand) if _demand is not None else None
    if _demand is not None:
        try:
            _demand = set(_demand) | _peer_sync.peer_hot_models(frame=peer_frame)
        except Exception:  # noqa: BLE001
            pass
    # 无中心多机实时叠加：先用 GET /subscriptions 返回的在册成员实时 market_stats/effective_price
    # 覆盖本机快照旧行，再算候选与目标池，避免本机旧快照误判刚变化/刚恢复的在册成员。
    live_rows = _pool_ops.overlay_live_member_stats(rows, subs_by_model)
    # 公平打分（2026-11-24）：去除拉黑与 pin，所有供应商按统一综合分 S 公平竞争（denylist=None）。
    peak_ctx = rp._current_peak_ctx() if hasattr(rp, "_current_peak_ctx") else None
    _unused_suggested, display_gates = rp.evaluate_pool_inputs(
        live_rows, models, denylist=None, measured_hit=measured, peak_ctx=peak_ctx
    )
    perf_evidence = rp.recent_perf_evidence()
    if hasattr(rp, "resolve_peer_guarded_exclusions"):
        hard_denied_by_model, overcharge_denied, slow_denied, soft_denied_by_model = rp.resolve_peer_guarded_exclusions(
            live_rows, models, perf_evidence=perf_evidence, measured_hit=measured, peer_frame=peer_frame,
        )
    else:
        eligible_by_model = {m: _peer_sync.eligible_channel_ids_from_rows(live_rows, m, measured_hit=measured) for m in models}
        hard_denied_by_model = {
            m: set(_pool_ops.channel_deny_channels(m, eligible_ids=eligible_by_model[m], frame=peer_frame))
            for m in models
        }
        overcharge_denied = rp.overcharge_denied_by_model(models, peer_frame=peer_frame)
        slow_denied = rp.slow_denied_by_model(models, evidence=perf_evidence, peer_frame=peer_frame)
        soft_denied_by_model = None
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
            set(_pool_ops._schedulable_member_ids(sub0) or ())
            - set(_pool_ops._cooling_member_ids(sub0))
        )
    cost_bleed = _pool_ops.detect_cost_bleed_channels(
        _pool_ops.load_a6api_charge_rows(), live_rows, subs_by_model,
        excluded_peers_by_model=excluded_bleed_peers,
    )
    recent_mults_map = rp.recent_multipliers_by_model(models, evidence=perf_evidence, peer_frame=peer_frame)
    mt_kwargs: dict[str, Any] = {
        "denylist": None,
        "measured_hit": measured,
        "peak_ctx": peak_ctx,
        "recent_multipliers_by_model": recent_mults_map,
        "overcharge_denied_by_model": overcharge_denied,
        "slow_denied_by_model": slow_denied,
        "cost_bleed_by_model": cost_bleed,
        "in_pool_sched_by_model": in_pool_sched_by_model,
        "peer_frame": peer_frame,
    }
    if soft_denied_by_model is not None:
        mt_kwargs["hard_denied_by_model"] = hard_denied_by_model
        mt_kwargs["soft_denied_by_model"] = soft_denied_by_model
    targets = rp.member_targets(live_rows, models, **mt_kwargs)
    stale_by_model = rp.model_evidence_notes(rows, models)
    if stale_by_model:
        stale_summary = ", ".join(f"{m}:{note}" for m, note in sorted(stale_by_model.items()))
        print(
            f"  ⚠ 报价证据不足（{stale_summary}）：证据缺失/过期的模型**暂停常规"
            f"成员写**（不伪造观测时间、不把未知当不合格）；config 收敛照常",
            file=sys.stderr,
        )
    allow_create = bool(getattr(args, "allow_create", False)) or seed_empty
    quick_fix = bool(getattr(args, "force_recovery", False)) or seed_empty
    calibrations = {m: rp.calibrate_strict_gate(live_rows, m) for m in models}
    snapshot_ts_by_model = rp.snapshot_ts_by_model(rows)
    is_lazy = not (quick_fix or demand_window <= 0)
    replace_gain = (
        rp.DEFAULT_REPLACE_GAIN
        if not is_lazy
        else _pool_ops.STATELESS_REPLACE_GAIN
    )
    plan = rp.reconcile_plan(
        models, subs_by_model, targets_by_model=targets,
        calibrations_by_model=calibrations,
        stale_by_model=stale_by_model,
        snapshot_ts_by_model=None if not is_lazy else snapshot_ts_by_model,
        quick_fix=quick_fix,
        lazy_pool=is_lazy,
        replace_gain=replace_gain,
    )
    decisions: dict[str, str] = {}
    cold_opt_interval = _peer_sync.cold_opt_interval_s()
    cold_sync_available = (
        (peer_frame is not None and peer_frame.sync_dir is not None)
        or (_peer_sync.peer_sync_dir() is not None)
    )
    now_gate = peer_frame.now if peer_frame is not None else time.time()
    cold_checked_models: set[str] = set()
    for model in models:
        entry = plan[model]
        entry["quick_fix"] = quick_fix
        entry["seed_empty"] = seed_empty
        sched_now = (entry.get("members") or {}).get("schedulable") or []
        target_ids = (entry.get("target") or {}).get("members") or []
        if seed_empty:
            # setup 非空兜底模式：已有 ≥1 条可调度成员即零写跳过；
            # 仅对空池或无订阅模型补 1 条当前综合分最优渠道（遇上游停用时顺延后续候选）。
            if model in subs_by_model and len(sched_now) >= 1:
                entry["actions"] = []
                entry["reconciled"] = True
                decisions[model] = "seed_non_empty_ok"
                continue
            seed_candidates: list[int] = [int(c) for c in target_ids]
            model_target = targets.get(model) or {}
            raw_scores = model_target.get("scores") or {}
            hard_bad = {int(c) for c in (model_target.get("hard_unhealthy") or ())}
            if isinstance(raw_scores, dict):
                scored_extras: list[tuple[float, int]] = []
                for raw_cid, raw_sc in raw_scores.items():
                    try:
                        cid_int = int(raw_cid)
                        sc_val = float(raw_sc)
                    except (TypeError, ValueError):
                        continue
                    if cid_int not in seed_candidates and cid_int not in hard_bad:
                        scored_extras.append((sc_val, cid_int))
                scored_extras.sort(key=lambda pair: (pair[0], pair[1]))
                for _sc, cid_int in scored_extras:
                    seed_candidates.append(cid_int)
            fallback_cids = seed_candidates[2:7]
            if model not in subs_by_model:
                if seed_candidates:
                    # 空订阅建池：证据序前 2 条（与通用 apply create 窗口一致），
                    # 其余候选只作上游不可用时的顺延 fallback。
                    entry["actions"] = [{
                        "op": "create", "config": "strict",
                        "channels": [{"channel_id": cid}
                                     for cid in seed_candidates[:CREATE_SEED_MEMBERS]],
                        "fallback_channel_ids": fallback_cids,
                    }]
                    entry["reconciled"] = False
                    decisions[model] = "seed_create_empty"
                else:
                    entry["actions"] = []
                    entry["reconciled"] = True
                    decisions[model] = "seed_no_candidate"
                continue
            # 有订阅但池空（sched_now == []）
            if seed_candidates:
                sub_id = sorted(subs_by_model[model], key=lambda s: int(s.get("id") or 0))[0].get("id")
                entry["actions"] = [{
                    "op": "add_member", "sub_id": sub_id,
                    "channel_id": seed_candidates[0],
                    "fallback_channel_ids": seed_candidates[1:7],
                }]
                entry["reconciled"] = False
                decisions[model] = "seed_add_empty"
            else:
                entry["actions"] = []
                entry["reconciled"] = True
                decisions[model] = "seed_no_candidate"
            continue
        if model not in subs_by_model and not allow_create:
            entry["actions"] = [a for a in entry["actions"] if a.get("op") != "create"]
            entry["reconciled"] = not entry["actions"]
            decisions[model] = "needs_provisioning"
        elif entry.get("blocked"):
            decisions[model] = f"blocked:{entry['blocked']}"
        elif entry.get("pool_auto_empty"):
            # auto 池命中 0 但固定成员 >=2 可调度：这是固定成员池的常态，不是故障。
            # 只有固定池也不足池底时才保持 degraded，避免每小时误报。
            sched = (entry.get("members") or {}).get("schedulable") or []
            decisions[model] = (
                "fixed_pool"
                if len(sched) >= int(pool_preview.MEMBER_MIN)
                else "degraded:auto_pool_empty"
            )
        elif entry["target"].get("degraded"):
            decisions[model] = "degraded:target"
        elif entry.get("evidence", {}).get("stale"):
            decisions[model] = "held:evidence_stale"
        elif (
            demand_window > 0
            and _demand is not None
            and not quick_fix
            and model not in _demand
            and not any(
                a.get("op") == "update_config"
                or (
                    a.get("op") == "remove_member"
                    and a.get("why") in ("price_asc_hijacker", "hard_unhealthy")
                )
                for a in (entry.get("actions") or [])
            )
        ):
            # 冷池双护栏：
            # 1) 可调度成员跌破池底（< MEMBER_MIN=2）时立即放行补位热备；
            # 2) 启用 peer_sync 时按跨机共享时间戳定期（默认 6h）放行一次 Lazy 软规则优化，
            #    未到期则零写入跳过，避免冷池频繁抖动与切主重复写。
            last_opt = (
                _peer_sync.cluster_last_opt_at(
                    model, account_id=effective_acct, now=now_gate, frame=peer_frame,
                )
                if cold_sync_available
                else 0.0
            )
            cold_due = (
                cold_sync_available
                and cold_opt_interval > 0
                and (last_opt <= 0.0 or (now_gate - last_opt) >= cold_opt_interval)
            )
            if len(sched_now) >= int(pool_preview.MEMBER_MIN) and not cold_due:
                entry["actions"] = [
                    a for a in (entry.get("actions") or [])
                    if a.get("op") not in ("add_member", "remove_member")
                ]
                entry["reconciled"] = not any(
                    a.get("op") in rp.ACTIONABLE_OPS for a in entry["actions"]
                )
                decisions[model] = "idle_floor_ok"
            else:
                cold_checked_models.add(model)
                decisions[model] = "cold_periodic_opt" if entry.get("actions") else "cold_converged"
        elif entry["actions"]:
            # 跨机写协调：routine 模式下若同/高版本 peer 5 分钟内刚写过该模型，且无紧急配置/硬坏/劫持剔除，跳过重复写
            peer_recent = None
            if (
                is_lazy
                and not quick_fix
                and not seed_empty
                and not any(
                    a.get("op") == "update_config"
                    or (
                        a.get("op") == "remove_member"
                        and a.get("why") in ("price_asc_hijacker", "hard_unhealthy")
                    )
                    for a in (entry.get("actions") or [])
                )
            ):
                try:
                    peer_recent = _peer_sync.peer_recent_apply(
                        model, account_id=effective_acct, frame=peer_frame,
                    )
                except Exception:  # noqa: BLE001
                    peer_recent = None
            if peer_recent is not None:
                entry["actions"] = [
                    a for a in (entry.get("actions") or [])
                    if a.get("op") not in ("add_member", "remove_member")
                ]
                entry["reconciled"] = not any(
                    a.get("op") in rp.ACTIONABLE_OPS for a in entry["actions"]
                )
                decisions[model] = f"peer_recent_apply:{peer_recent['host']}({peer_recent['age_s']}s)"
            else:
                decisions[model] = "drift"
        else:
            decisions[model] = "converged"

        # 为常规 add_member 动作挂载同目标带顺延候选：避免 #1 候选在快照后被上游下架
        # （400 channel_disabled_or_unavailable）时整轮中止、永久卡死不补位后续健康目标成员。
        if not seed_empty and target_ids and entry.get("actions"):
            cur_ids = {int(c) for c in ((entry.get("members") or {}).get("current") or ())}
            ordered_target = [int(c) for c in target_ids if int(c) not in cur_ids]
            for act in entry["actions"]:
                if act.get("op") != "add_member" or act.get("fallback_channel_ids"):
                    continue
                pcid = int(act["channel_id"])
                fb = [c for c in ordered_target if c != pcid][:8]
                if fb:
                    act["fallback_channel_ids"] = fb

    if seed_empty and not effective_read_only:
        seed_work = [
            (m, plan[m]) for m in models
            if decisions.get(m) in ("seed_create_empty", "seed_add_empty")
        ]
        if not seed_work:
            non_empty = sum(1 for m in models if decisions.get(m) == "seed_non_empty_ok")
            print(f"A6API 模型池非空校验通过：{non_empty}/{len(models)} 个模型均非空（零写入）")
            return 0

    failures: list[tuple[str, str]] = []
    apply_work: list[tuple[str, dict]] = []
    print(f"token_id={token_id}（name={token_name}）apply 模型 {len(models)} 个")
    rp._print_snapshot_header(rows, args.channels)
    rp._print_measured_hits(measured)
    print("公平无状态软规则模式：不拉黑、不 pin、不记仇、动态池宽（好渠道不封顶、少渠道不凑数）、Lazy 防乒乓")
    for model in models:
        entry = plan[model]
        if effective_read_only:
            actions = [a.get("op") for a in entry.get("actions") or []]
            print(
                f"\n[{model}]{rp._fmt_config_override(entry)} READ-ONLY "
                f"mode={entry['mode']} live_subs={entry['subscription_count']} "
                f"drift={actions or 'none'}"
            )
            g = display_gates.get(model)
            if g:
                print(f"  {rp._fmt_gate(g)}")
            print(
                f"  目标成员（{entry['target'].get('source')}）："
                f"{entry['target'].get('members')}"
            )
            if entry.get("member_holds"):
                print(f"  保留（反向保护/池底）：{entry['member_holds']}")
            if entry.get("pool_auto_empty"):
                print("  ⚠ [POOL-EMPTY] auto 池 matched=0（平台回落固定成员；巡检或 doctor --fix）")
            continue
        if entry.get("subscription_count") == 0 and not allow_create:
            print(
                f"\n[{model}] 跳过：无订阅（needs_provisioning；显式 --allow-create 或控制台创建）"
            )
            continue
        if seed_empty and decisions.get(model) not in ("seed_create_empty", "seed_add_empty"):
            continue
        apply_work.append((model, entry))

    held: list[tuple[str, str]] = []
    degraded_models: list[str] = []
    priced_members: dict[str, list[int]] = {}
    priced_views: dict[str, dict] = {}
    written_models: set[str] = set()

    def emit(model: str, entry: dict, result: dict) -> None:
        status = "OK" if result["ok"] else "FAILED"
        extra = " DEGRADED" if result.get("degraded") else ""
        print(
            f"\n[{model}]{rp._fmt_config_override(entry)} {status}{extra} "
            f"live_subs={entry['subscription_count']}"
        )
        g = display_gates.get(model)
        if g:
            print(f"  {rp._fmt_gate(g)}")
        if decisions.get(model):
            print(f"  调度：{decisions[model]}")
        if entry.get("evidence", {}).get("stale"):
            print(f"  ⚠ 证据过期/缺失（{entry['evidence']['note']}）：常规成员写已暂停")
        if entry.get("pool_auto_empty"):
            print("  ⚠ [POOL-EMPTY] auto 池 matched=0（平台回落固定成员；巡检或 doctor --fix）")
        print(
            f"  目标成员（{entry['target'].get('source')}）："
            f"{entry['target'].get('members')}"
        )
        if entry["target"].get("degraded"):
            print(
                f"  ⚠ 目标池降级："
                f"{'；'.join(entry['target'].get('degradations') or []) or '候选不足'}"
            )
        if entry.get("member_holds"):
            print(f"  保留（反向保护/池底/改善不足）：{entry['member_holds']}")
        if result.get("note"):
            print(f"  持有：{result['note']}")
        for step in result["steps"]:
            print(f"  - {step}")
        if result.get("held"):
            held.append((model, result.get("note") or "held"))
        elif result.get("degraded") or decisions.get(model, "").startswith("degraded"):
            degraded_models.append(model)
        if not result["ok"]:
            failures.append((model, result["error"] or "unknown"))
            print(f"  ! {result['error']}")
        elif result.get("pool_view") is not None or result.get("members") is not None:
            if isinstance(result.get("pool_view"), dict):
                priced_views[model] = result["pool_view"]
            if result.get("members") is not None:
                priced_members[model] = [int(c) for c in result["members"]]
            if int(result.get("writes") or 0) > 0 and not decisions.get(model, "").startswith("peer_recent_apply:"):
                written_models.add(model)

    workers = int(getattr(args, "workers", rp.DEFAULT_APPLY_WORKERS) or rp.DEFAULT_APPLY_WORKERS)
    parallel = write_lock_held and workers > 1 and len(apply_work) > 1
    if parallel:
        with ThreadPoolExecutor(max_workers=min(workers, len(apply_work))) as pool:
            futures = [
                pool.submit(
                    rp.apply_model, model, entry, sess, uid, args.base, token_id,
                    lock_writes=False, live_subs=subs_by_model.get(model),
                )
                for model, entry in apply_work
            ]
            for (model, entry), future in zip(apply_work, futures):
                emit(model, entry, future.result())
    else:
        for model, entry in apply_work:
            emit(model, entry, rp.apply_model(
                model, entry, sess, uid, args.base, token_id,
                lock_writes=not write_lock_held, live_subs=subs_by_model.get(model),
            ))
    priced_models = sorted(set(priced_members) | set(priced_views))
    if not effective_read_only and priced_models:
        rp.sync_omp_pool_prices(
            priced_models, priced_members, rows, pool_views_by_model=priced_views
        )
    # 同步本机池维护元数据与本机一手质量证据到本机 peer 分片（绝不复播他机证据、writes==0 不刷 last_applied_at）
    if not effective_read_only:
        try:
            import statistics as _stats

            from . import peak_pricing as _peak_pricing

            now_pub = time.time()
            row_ratio_by_key: dict[tuple[str, int], float] = {}
            for r in live_rows:
                if not isinstance(r, dict):
                    continue
                rm = r.get("model_name")
                rc = r.get("channel_id")
                rr = _peak_pricing.realtime_listing_ratio(r, at_ts=now_pub)
                if isinstance(rm, str) and isinstance(rc, int) and not isinstance(rc, bool) and rr is not None and rr > 0:
                    row_ratio_by_key[(rm, rc)] = float(rr)

            pool_updates: dict[str, dict] = {}
            failed_or_held = {m for m, _ in failures} | {m for m, _ in held}
            eff_demand_window = float(demand_window if demand_window > 0 else rp.DEMAND_WINDOW_DEFAULT)
            hot_horizon = now_pub + eff_demand_window
            own_root = _peer_sync.peer_sync_dir()
            raw_own_pm = _peer_sync._load_own_doc(own_root).get("pool_meta") if own_root is not None else None
            own_pool_meta = raw_own_pm if isinstance(raw_own_pm, dict) else {}
            for model in models:
                patch: dict = {}
                if _local_demand is not None and model in _local_demand:
                    own_m_meta = own_pool_meta.get(model)
                    prev_hot = _peer_sync._valid_num(own_m_meta.get("hot_until") if isinstance(own_m_meta, dict) else None) or 0.0
                    # 仅当剩余热窗不足一半时才续写 hot_until，避免每轮微变触发 Dropbox 写盘抖动
                    if (prev_hot - now_pub) < (eff_demand_window * 0.5):
                        patch["hot_until"] = hot_horizon
                if model in priced_members:
                    m_list = list(priced_members[model])
                    patch["members"] = m_list
                    ratios = [row_ratio_by_key[(model, c)] for c in m_list if (model, c) in row_ratio_by_key]
                    if ratios:
                        patch["median_ratio"] = float(_stats.median(ratios))
                if model in written_models:
                    patch["last_applied_at"] = now_pub
                if (
                    model in cold_checked_models
                    and model not in failed_or_held
                    and not decisions.get(model, "").startswith("peer_recent_apply:")
                ):
                    patch["last_cold_opt_at"] = now_pub
                if decisions.get(model):
                    patch["decision"] = decisions[model]
                if patch:
                    pool_updates[model] = patch
            if pool_updates:
                _peer_sync.publish_pool_meta(pool_updates, account_id=effective_acct, now=now_pub)

            if not seed_empty:
                # 仅发布本机一手证据，严格透传各源文件的真实生成时间戳（杜绝把 20h 陈旧 channel-health 洗白为 0 秒龄）
                from . import a6api_recent_perf as _rp_local
                local_verdicts = rp._verdicts_snapshot() if hasattr(rp, "_verdicts_snapshot") else {}
                local_overcharge = rp.overcharge_denied_by_model(models, verdicts=local_verdicts)

                ch_src_ts: float | None = None
                try:
                    ch_doc = _pool_ops._load_channel_health_doc(_pool_ops.CHANNEL_HEALTH_PATH, max_age_s=None)
                    if isinstance(ch_doc, dict):
                        ch_src_ts = _pool_ops._epoch_of(
                            ch_doc.get("generated_at") or ch_doc.get("updated_at") or ch_doc.get("observed_at")
                        )
                    if ch_src_ts is None and _pool_ops.CHANNEL_HEALTH_PATH.is_file():
                        ch_src_ts = float(_pool_ops.CHANNEL_HEALTH_PATH.stat().st_mtime)
                except Exception:  # noqa: BLE001
                    ch_src_ts = None

                cs_src_ts: float | None = None
                verdicts_src_ts: float | None = None
                st_dir: Path | None = None
                try:
                    from . import billing_events as _be_local
                    st_dir = Path(_be_local.state_dir())
                except Exception:  # noqa: BLE001
                    st_dir = None
                if st_dir is not None:
                    try:
                        cs_p = st_dir / _rp_local.SNAPSHOT_NAME
                        if cs_p.is_file():
                            cs_doc = json.loads(cs_p.read_text(encoding="utf-8"))
                            a6_sec = ((cs_doc.get("stations") or {}).get("a6api") or {}) if isinstance(cs_doc, dict) else {}
                            cs_src_ts = _pool_ops._epoch_of(a6_sec.get("imported_at")) or float(cs_p.stat().st_mtime)
                    except Exception:  # noqa: BLE001
                        cs_src_ts = None
                    try:
                        v_p = st_dir / "verdicts.json"
                        if v_p.is_file():
                            verdicts_src_ts = float(v_p.stat().st_mtime)
                    except Exception:  # noqa: BLE001
                        verdicts_src_ts = None

                # measured_hits 严格使用逐模型真实事件 latest_ts（绝不借共享 observations 文件 mtime 或 now_ts 洗白）
                mh_model_ts: dict[str, float] | None = None
                if isinstance(local_measured, dict) and isinstance(local_measured.get("hits"), dict):
                    raw_lts = local_measured.get("latest_ts") if isinstance(local_measured.get("latest_ts"), dict) else {}
                    mh_model_ts = {
                        str(m): float(ts)
                        for m, ts in raw_lts.items()
                        if m in set(models) and isinstance(ts, (int, float)) and not isinstance(ts, bool) and ts > 0
                    }

                ch_deny_pub: dict[str, list[int]] = {}
                ch_soft_pub: dict[str, list[int]] = {}
                ch_pen_pub: dict[str, dict[int, float]] = {}
                for m in models:
                    d_set = _pool_ops.channel_deny_channels(m, path=_pool_ops.CHANNEL_HEALTH_PATH, include_peer=False)
                    l_mult, l_soft = _pool_ops.channel_local_failure_signals(
                        m, path=_pool_ops.CHANNEL_HEALTH_PATH, include_peer=False,
                    )
                    if d_set:
                        ch_deny_pub[m] = sorted(d_set)
                    if l_soft:
                        ch_soft_pub[m] = sorted(l_soft)
                    if l_mult:
                        ch_pen_pub[m] = dict(l_mult)
                rp_slow_pub = {
                    m: sorted(s_set)
                    for m in models
                    for s_set in (_rp_local.slow_channels_for(perf_evidence, m),)
                    if s_set
                }
                rp_over_pub = {
                    m: sorted(local_overcharge.get(m) or set())
                    for m in models
                    if local_overcharge.get(m)
                }
                rp_mult_pub = {
                    m: dict(m_map)
                    for m in models
                    for m_map in (_rp_local.multipliers_for(perf_evidence, m),)
                    if any(v > 1.0 for v in m_map.values())
                }
                mh_pub = None
                if (
                    not getattr(args, "no_measured_hits", False)
                    and isinstance(local_measured, dict)
                    and isinstance(local_measured.get("hits"), dict)
                ):
                    mh_pub = {
                        "hits": {
                            m: cmap
                            for m, cmap in local_measured["hits"].items()
                            if m in set(models) and mh_model_ts is not None and m in mh_model_ts
                        }
                    }
                _peer_sync.publish_evidence(
                    channel_health={"deny": ch_deny_pub, "soft_deny": ch_soft_pub, "penalties": ch_pen_pub},
                    channel_health_ts=ch_src_ts,
                    recent_perf={"slow_denied": rp_slow_pub, "overcharge_denied": rp_over_pub, "multipliers": rp_mult_pub},
                    recent_perf_ts=cs_src_ts,
                    overcharge_ts=verdicts_src_ts,
                    measured_hits=mh_pub,
                    measured_hits_model_ts=mh_model_ts,
                    scoped_models=models,
                    now=now_pub,
                )
        except Exception:  # noqa: BLE001
            pass
    if failures:
        print(f"\nFAILED {len(failures)} 个:")
        for model, err in failures:
            print(f"  - {model}: {err}")
        return 1
    if effective_read_only:
        print("\n只读档：以上为判读结果，未写平台")
        return 0
    waiting = [m for m in models if decisions.get(m) == "needs_provisioning"]
    if waiting:
        print(
            f"\n完成；{len(waiting)} 个模型 needs_provisioning（默认不自动创建）："
            f"{', '.join(waiting)}"
        )
    held_names = [m for m, _note in held]
    degraded_names = [m for m in degraded_models if m not in held_names]
    if held_names:
        detail = ", ".join(f"{m}({note})" for m, note in held)
        print(f"\n{len(held_names)} 个模型本轮 held（未写/未收敛）：{detail}")
    if degraded_names:
        print(
            f"{len(degraded_names)} 个模型降级（degraded；可调度/候选不足）："
            f"{', '.join(degraded_names)}"
        )
    if waiting or held_names or degraded_names:
        print("\n未全部收敛：以上模型需后续有证据的周期推进（见各自原因）")
    else:
        print("\n全部收敛 ✓（严格门槛 config + 成员集合到位）")
    return 0


__all__ = [
    "DEFAULT_APPLY_WORKERS",
    "DEMAND_WINDOW_DEFAULT",
    "MAX_APPLY_WORKERS",
    "_row_epoch",
    "apply_model",
    "preview_gate_plan",
    "recent_demand_models",
    "run_apply_locked",
]
