"""Billing guard circuits, coverage, and budget settlement (split from a6api_billing_guard.py)."""
from __future__ import annotations

if not __package__:
    import importlib as _importlib
    import sys as _sys
    from pathlib import Path as _BootstrapPath
    _plugin_root = str(_BootstrapPath(__file__).resolve().parents[2])
    if _plugin_root not in _sys.path:
        _sys.path.insert(0, _plugin_root)
    _importlib.import_module("engine.cli")
    __package__ = "engine.cli"


import argparse
import contextlib
import datetime
import fcntl
import hashlib
import json
import os
import re
import socket
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Iterator

try:
    from .. import find_repo_root as _find_repo_root
except ImportError:
    def _find_repo_root(start: str | Path | None = None) -> Path:
        cur = Path(start or __file__).resolve()
        cur = cur.parent if cur.is_file() else cur
        for cand in (cur, *cur.parents):
            if (cand / "profiles" / "components.json").is_file():
                return cand
        raise FileNotFoundError(f"未找到仓库根目录（缺少 profiles/components.json），起点: {cur}")

REPO_ROOT = _find_repo_root(__file__)
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from . import a6api_spend_watch as spend_watch
from . import a6api_route_pin as route_pin
from .. import billing_adapter
from .. import billing_budget
from .. import billing_guard as bg
# 池模式/成员身份的唯一真源（`pool_mode` / `manual_member_ids`）：守卫不得自带第二套
# 口径，否则「历史 removed_at 记录算不算成员」「极严门算不算手动」两处会分叉。
from .. import pool_preview
from .. import quality_signals
from .. import route_catalog as route_catalog_lib
from .._host_bridge import get_yaml_compat as _get_yaml_compat

yaml = _get_yaml_compat()
from .. import cache_hit_rate as cache_analyzer
# 渠道快照的形状/去重口径唯一真源（守卫不得自带第二套宽容度，见 load_channel_rows）。
from ..channel_ranker import DuplicateChannelRows, load_channel_rows
# 状态目录 env 覆盖顺序的唯一真源（账本/relay circuits/billing_switch/station-hub 同序）
from ..billing_events import STATE_DIR_ENV_VARS

SCHEMA_VERSION = 1
JOB_NAME = "billing-guard"
DEFAULT_BASE = spend_watch.DEFAULT_BASE

from .._compat import (
    env_get,
    kill_switch_candidates,
    resolve_billing_state_dir,
    resolve_cache_path,
    resolve_state_path,
)

STATE_DIR = resolve_billing_state_dir()
ROUTING_DIR = Path.home() / ".config" / "magpie" / "routing"
KILL_SWITCH_PATH = resolve_cache_path("billing-guard.disabled")
_DEFAULT_KILL_SWITCH_PATH = KILL_SWITCH_PATH
# 计划 §5.7：新统一开关（优先级最高：runner 退出 + 新旧电路一起旁路）。
PROTECTION_DISABLED_PATH = resolve_cache_path("billing-protection.disabled")
_DEFAULT_PROTECTION_DISABLED_PATH = PROTECTION_DISABLED_PATH
# relay（circuits.mjs / cache_breaker）与 station-hub 同款的**状态目录内**开关文件名：
# 卡片/拒绝者看 `<state>/billing-protection.disabled`，runner 必须看同一处，否则
# 「界面显示已旁路、runner 照旧动作」。
PROTECTION_DISABLED_NAME = "billing-protection.disabled"
GUARD_DISABLED_NAME = "billing-guard.disabled"
EXECUTORS_ON_PATH = resolve_cache_path("billing-guard.executors-on")
# 名单门读点（scripts/a6api_route_pin.GUARD_VERDICTS_PATH）：verdicts 的派生投影。
DENYLIST_VERDICTS_PATH = resolve_cache_path("billing-guard", "verdicts.json")
MODELS_YML = REPO_ROOT / "profiles" / "omp" / "models.yml"
TRACKED_QUOTES_PATH = REPO_ROOT / "docs" / "pricing-evidence" / "a6api.channels.json"
QUOTES_PATH = resolve_state_path("pricing-evidence", "a6api.channels.json")
FALLBACK_PATH = REPO_ROOT / "profiles" / "omp" / "billing-route-fallback.json"
GENERATED_DIR = REPO_ROOT / "magpie" / "generated"
# 价目白名单（报价快照/合同锚只用这四个数字键：无价即 unknown，绝不补 0）
PRICE_FIELDS = ("input_price_micros", "output_price_micros",
                "cache_read_price_micros", "cache_write_price_micros")
# 倍率证据随市场行下发（诊断/审计面）：渠道价相对官方价的倍率，与价目同一份
# **本轮已消费**的渠道快照行。缺证据 = unknown（绝不补默认值）。
RATIO_EVIDENCE_FIELDS = ("ratio", "realtime_ratio_usd", "realtime_ratio_unavailable")
# 价目**计费语义**元数据（§2.2/§3）：非 token 计费 / 非 USD / 档位或倍率不符时
# price_evidence 必须能判 comparable=False。只留下单价数字会被默认成
# USD/per_1m_tokens/tier=None → 生产可把不适用的价目当可比并累计 price_deviation。
PRICE_META_FIELDS = ("charge_type", "pricing_currency", "pricing_unit", "tier", "multiplier")

A6API_STATION = "a6api"
RELAY_PLUGIN_MARKER = "relay-plugin/provider.mjs"  # 兼容旧路径（relay-plugin/provider.mjs）
RELAY_PLUGIN_MARKERS = (
    RELAY_PLUGIN_MARKER,
    "relay/provider.mjs",  # relay-hub 拆分后的新路径（relay-hub/relay/provider.mjs）
)
_JS_LEX_RE = re.compile(
    r"(?P<comment>/\*[\s\S]*?\*/|//[^\n]*)"
    r"|(?P<regex_bol>\A\s*/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<regex_kw>\b(?:return|throw|case|typeof|void|delete|in|of|yield|await)\s+/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<regex>(?<=[=(:,;!?\[{&|\n])\s*/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<str>\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*')"
    r"|(?P<tpl>`(?:\\.|[^`\\])*`)"
    r"|(?P<id>[A-Za-z_$][\w$]*)"
    r"|(?P<sym>[;:.,={}()*\[\]])"
)


from ._billing_guard_inputs import *  # noqa: F401,F403
from ._billing_guard_inputs import (
    _DEFAULT_KILL_SWITCH_PATH,
    _DEFAULT_PROTECTION_DISABLED_PATH,
    _JS_LEX_RE,
    _imports_relay_provider,
    _HOST,
    _iso,
    _parse_iso,
    _num,
    _same_dir,
    _backup_corrupt,
    _read_runner_state,
    _projection_failed_alert,
    _cost_rows_equal,
    _market_rows_equal,
    _routes_provider_index,
    _station_cost_index,
    _observed_ts,
    _market_key,
    _market_channel,
    _is_configured_price_row,
    _event_channel_id,
    _row_tie_key,
    _market_row_sort_key,
    _wire_index,
    _runway_alert,
)



def policy_revision(policy: dict | None) -> str:
    """策略指纹（sha8）；无策略=unknown，不编造。"""
    if not policy:
        return "unknown"
    blob = json.dumps(policy, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:8]


def merged_layer_policy(policy: dict | None, fallback: dict | None) -> dict:
    """guard policy ← 回退表 policy → 执行面合成策略（真源 billing_autopilot.layer_policy）。"""
    from ..billing_autopilot import layer_policy

    pol = resolve_policy(policy)
    merged = dict(pol)
    merged.update(layer_policy(pol, (fallback or {}).get("policy")))
    return merged


def reads(local: int, remote_control: int = 0) -> dict:
    """§7.3 reads 面：自动检测零远端读取（remote_detection 恒 0）。"""
    return {"local": int(local), "remote_detection": 0, "remote_control": int(remote_control)}


def normalize_coverage(coverage) -> dict:
    """guard_coverage 归一（非法输入不猜：全 0 + unguarded/disabled 空）。

    disabled 是审计面：既不进 protected 也不进 total（已停用 ≠ 保护缺口）。
    """
    if not isinstance(coverage, dict):
        return {"protected": 0, "total": 0, "unguarded": [], "disabled": []}
    unguarded = coverage.get("unguarded")
    disabled = coverage.get("disabled")
    return {
        "protected": int(coverage.get("protected") or 0),
        "total": int(coverage.get("total") or 0),
        "unguarded": list(unguarded) if isinstance(unguarded, list) else [],
        "disabled": list(disabled) if isinstance(disabled, list) else [],
    }


def packet(*, run_id: str, started_at: str, status: str, alerts: list[dict],
           completeness: str, policy_rev: str, armed: bool, dry_run: bool,
           executor_gate: str, guard_coverage: dict, degraded: bool,
           new_events: int, actions: list[dict], reads_view: dict,
           error: str | None = None, **extra) -> dict:
    """完成包（schema v1）：基础字段 + 统一防护字段（index.mjs::validatePacket 契约）。"""
    out = {
        "schema_version": SCHEMA_VERSION,
        "job": JOB_NAME,
        "run_id": run_id,
        "owner_host": _HOST,
        "policy_revision": policy_rev,
        "started_at": started_at,
        "finished_at": _iso(),
        "status": status,
        "alerts": list(alerts or []),
        "completeness": completeness,
        # —— 统一防护必需字段（§7.3）——
        "armed": bool(armed),
        "dry_run": bool(dry_run),
        "executor_gate": str(executor_gate),
        "guard_coverage": normalize_coverage(guard_coverage),
        "degraded": bool(degraded),
        "new_events": int(new_events),
        "actions": list(actions or []),
        "reads": dict(reads_view),
    }
    if error is not None:
        out["error"] = error
    out.update(extra)
    return out



SWITCH_APPLIED = "apply_switch"
# 热 overlay 与模板面**共用同一本执行账**（契约 §3.3）：冷切换写 "apply_switch"，热改
# hot-route.json 写 "route_overlay_applied"。读取侧只认前者会让 overlay 生效后的
# 冷却/双桶观察/记账全部失明（升级瞬间在途事实也会丢）。单一真源是
# `billing_autopilot.SWITCH_APPLIED_ACTIONS`；兄弟模块缺 API 时退回两个字面量，
# 绝不因为依赖面不完整丢掉已经发生的事实。
SWITCH_APPLIED_FALLBACK = ("apply_switch", "route_overlay_applied")


def switch_applied_actions() -> tuple[str, ...]:
    """成功切换结果行名（冷切换 + 热 overlay）→ 读取侧统一判据。

    函数内 import 与 execute_switches 同款（防循环依赖）；不缓存，真源变更即刻生效。
    """
    try:
        from .. import billing_autopilot as autopilot

        names = getattr(autopilot, "SWITCH_APPLIED_ACTIONS", None)
    except Exception:  # noqa: BLE001 — 依赖缺失只影响名字面，绝不冒泡到保护逻辑
        names = None
    return tuple(names) if names else SWITCH_APPLIED_FALLBACK


def execute_switches(actions: list[dict], switch_fn, journal,
                     dry_run: bool = False, now: float | None = None,
                     verdicts: dict | None = None,
                     policy: dict | None = None) -> list[dict]:
    """L2/L3/L4 切换腿（billing_autopilot.execute_switches，函数内 import）。

    模块缺失 → ImportError 冒泡转 status=error（禁止假成功）；verdicts 传入时由腿经
    billing_guard 单写者记账，runner 不二次记。
    """
    from ..billing_autopilot import execute_switches as _exec

    return _exec(actions, switch_fn, journal, dry_run=dry_run, now=now,
                 verdicts=verdicts, policy=policy)


def make_switch_fn(state_dir=None):
    """生产切换执行器（billing_switch.make_switch_fn：仅写 circuits.json / hot-route.json）。

    state_dir 必须与 runner 解析的一致，否则电路/热 overlay 写去默认 HOME 路径、relay 读不到。
    """
    from .. import billing_switch as billing_switch

    return billing_switch.make_switch_fn(
        repo_root=REPO_ROOT, state_dir=str(state_dir) if state_dir else None)


#: 守卫 L1 写面让出的两类原因（计划 §P0「目标令牌与模型只从一条成员调整逻辑写入」）。
POOL_MODE_MANUAL_HOLD = "pool_manual_member_ops"
POOL_MODE_UNKNOWN_HOLD = "pool_mode_unknown"
#: manual 让出的**非 finding** 外显键（同值同时进 `NON_FINDING_ALERT_KEYS`）。
POOL_L1_WRITE_HELD_ALERT = "pool_l1_write_held"


def _existing_pins(sub: dict | None) -> list[int] | None:
    """live subscription 的在册成员 channel id（removed_at 过滤；未知 → None）。

    成员身份唯一口径 = pool_preview.manual_member_ids（历史记录 removed_at != 0 必须过滤）。
    None = 身份不可判定 → 调用方按未知处理，绝不猜某条历史记录算不算成员。
    """
    return pool_preview.manual_member_ids(sub)


def pool_l1_write_gate(subs: list[dict] | None) -> dict | None:
    """L1 applier 的池模式写闸：None = 允许写；非 None = 本轮让出写面（原因外显）。

    自管池成员与 config 由 a6api_route_pin 单写，守卫再写 = 双写事故。manual（含极严门
    签名）→ 让出零写；unknown → fail-closed 让出并外显；auto（迁移遗留）→ 走既有 CLI
    同源收敛（缺省 target=current 不删成员）。breaker 与 disable_channel 不走这条闸。
    """
    sub = pool_preview.canonical_subscription(subs)
    if sub is None:
        return None
    try:
        mode = pool_preview.pool_mode(sub)
    except Exception as exc:  # noqa: BLE001 —— 判据异常按未知处理，不猜
        return {"mode": route_pin.UNKNOWN_MODE, "reason": POOL_MODE_UNKNOWN_HOLD,
                "detail": f"pool_mode 判据异常: {type(exc).__name__}: {exc}"}
    if mode == route_pin.MANUAL_MODE:
        return {"mode": mode, "reason": POOL_MODE_MANUAL_HOLD,
                "detail": "成员与 config 由 add/remove 成员调整逻辑单写，守卫 L1 不写平台"}
    if mode != route_pin.AUTO_MODE:
        return {"mode": route_pin.UNKNOWN_MODE, "reason": POOL_MODE_UNKNOWN_HOLD,
                "detail": "pool_preview.pool_mode 不可判定（字段残缺）"}
    return None


def pool_hold_alerts(events) -> list[dict]:
    """L1 模式闸的让出事件 → 告警行。

    manual（稳态）→ 非 finding 汇总行；unknown → 每模型一条 P1 finding（保护面失明）。
    """
    out: list[dict] = []
    manual_models: list[str] = []
    for ev in events or ():
        if not isinstance(ev, dict):
            continue
        if ev.get("mode") == route_pin.UNKNOWN_MODE:
            out.append({
                "kind": "alert", "key": POOL_MODE_UNKNOWN_HOLD, "severity": "P1",
                "scope": "executors", "reason": POOL_MODE_UNKNOWN_HOLD,
                "model": ev.get("model"), "channel": ev.get("channel"),
                "supplier": None, "evidence_ref": "executors:pool-mode",
                "requires_human_confirm": True,
                "msg": ("池模式不可判定（" + str(ev.get("detail") or "字段残缺") +
                        "）：L1 写面 fail-closed 零写，池成员/config 保持现状；请核对订阅的"
                        " auto_pool_enabled / max_ratio / min_cache_hit_rate_bps"),
            })
        elif ev.get("mode") == route_pin.MANUAL_MODE:
            manual_models.append(str(ev.get("model")))
    if manual_models:
        out.append({
            "kind": "alert", "key": POOL_L1_WRITE_HELD_ALERT, "severity": "P3",
            "scope": "executors", "reason": POOL_MODE_MANUAL_HOLD,
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "executors:pool-mode", "requires_human_confirm": False,
            "msg": ("自管池（manual）L1 写面让出：成员/config 由 add/remove 成员调整逻辑"
                    "单写，守卫本轮零写（models: " +
                    ", ".join(sorted(set(manual_models))) + "）"),
        })
    return out


def _route_pin_auth_context(route_pin, sess: str, uid: str, token: str,
                            console_token: str = "", model_token: str = ""):
    if not console_token and not model_token:
        return contextlib.nullcontext()
    http_mod = getattr(route_pin, "_http_mod", None)
    scope_fn = getattr(route_pin, "_account_context", None)
    if http_mod is None or not callable(scope_fn):
        return contextlib.nullcontext()
    auth = http_mod.ConsoleAuth(
        mode="bearer",
        token=console_token or sess,
        uid=uid,
        account_id="default",
        token_name=token,
        model_token=model_token,
    )
    return scope_fn(auth)


def make_applier(base: str, sess: str, uid: str, *, token_name: str | None = None,
                 market_evidence: list[dict] | None = None,
                 snapshot_rows: list[dict] | None = None,
                 stale_gates: bool = False,
                 pool_hold_events: list | None = None,
                 console_token: str = "",
                 model_token: str = ""):
    """L1 生产 applier：fn(model, channels, prune) → {ok, steps, error}。

    动手前按 pool_l1_write_gate 判池模式：manual → 让出零写（ok=True/writes=0，结算
    l1_attempt 不占预算）；unknown → fail-closed 零写并写 pool_hold_events（P1 外显）；
    auto（迁移遗留）→ CLI 同源收敛，缺省 target=current 不删成员、config 带版本号。
    channels/market_evidence 只做只读判读；token_id 首用才解析（dry_run 永不触网）。
    """
    token = token_name or route_pin.DEFAULT_TOKEN_NAME
    cache: dict = {}

    def _subs_for(model: str) -> list[dict]:
        """该模型的 live 订阅（token_id 首用解析+缓存；订阅每次现读，不缓存池状态）。"""
        with _route_pin_auth_context(route_pin, sess, uid, token, console_token, model_token):
            if "token_id" not in cache:
                cache["token_id"] = (
                    route_pin.find_token_id(base, sess, uid, token, model_token=model_token)
                    if model_token
                    else route_pin.find_token_id(base, sess, uid, token)
                )
            subs = route_pin.fetch_subscriptions(base, sess, uid, cache["token_id"])
        return [s for s in subs if isinstance(s, dict) and s.get("model_name") == model]

    def _write_yielded(model: str, hold: dict) -> dict:
        """让出写面的统一出口：**零写**、不进货真台账。

        故意**不**返回 `held=True`：`execute_l1` 的 held 分支不结算先行的 `l1_attempt`
        行，台账里会留下孤儿 attempt。`ok=True / writes=0` 走 converged_noop 分支
        （结算 attempt、零写、不入 applied 台账，语义 = 守卫这条写面没有待收敛动作）；
        让出原因经 `pool_hold_events` → `pool_hold_alerts` 进 packet.alerts 外显
        （manual 非 finding / unknown 为 P1）。
        """
        event = dict(hold)
        event["model"] = model
        if isinstance(pool_hold_events, list):
            pool_hold_events.append(event)
        return {"ok": True, "writes": 0, "steps": [], "error": None,
                "pool_mode": event["mode"], "pool_hold": event["reason"],
                "note": f"{event['reason']}: {event['detail']}"}

    def applier(model: str, pins, prune: bool) -> dict:
        # 先做**只读**模式预判：manual/unknown 的让出路径根本不碰 route_write.lock，
        # 因此绝不会因为成员调整逻辑正在写（抢锁 BlockingIOError）被记成 ok=False 的
        # 假故障（那会吃预算、把 status 翻成 findings，并掩盖真实失败）。
        hold = pool_l1_write_gate(_subs_for(model))
        if hold is not None:
            return _write_yielded(model, hold)
        # 写面短临界区：覆盖「读 live 订阅 → reconcile → 写 → 记账」，与 CLI apply 共用
        # 同一把 route_write.lock；只在 apply_model 内加锁时两腿仍能先后读到「无订阅」
        # 再各自 POST（create 是 hard bypass，冷却拦不住）。
        with route_pin._WriteLock():
            return _applier_locked(model, pins, prune)

    def _applier_locked(model: str, pins, prune: bool) -> dict:
        # 与 CLI 完全同源：平台 preview -> TOP 3~5 决策 -> reconcile -> apply。
        # 守卫 L1 也使用同一份需求语义（事件本身就是真实需求，active=True），
        # 不再从本地快照派生门槛，否则单机两条腿就会互相覆盖。
        subs = _subs_for(model)
        if not subs:
            return {"ok": False, "writes": 0, "steps": [],
                    "error": "needs_provisioning：共享 token 下不自动创建订阅"}
        token_id = cache["token_id"]
        # 池模式闸（锁内复核：预判到取锁之间迁移可能已把模式改成 manual）：
        # manual/unknown 一律让出写面（见 docstring），绝不凭本地快照猜模式。
        hold = pool_l1_write_gate(subs)
        if hold is not None:
            return _write_yielded(model, hold)
        by_model = {model: subs}
        live_sub = pool_preview.canonical_subscription(subs)
        gates, decisions = route_pin._preview_gate_plan(
            [model], by_model, {model})
        decision = decisions.get(model)
        if decision in {"unknown_gate", "needs_provisioning"}:
            return {"ok": True, "writes": 0, "steps": [], "held": True,
                    "error": None, "note": f"held:{decision}"}
        # 遗留 auto 模式安全边界（计划 §P0 + FixBillingGuardBridge #2）：
        # 守卫 L1 绝不把 auto 订阅静默翻成严格门槛（max_ratio=0.0001）——模式切换
        # 只能由 route_pin 迁移/成员流程在确认 ≥2 条可调度手动成员后完成。
        # 无可校准 preview（unknown/uncalibrated/hold/converged/idle）时，除非
        # MODEL_CONFIG_OVERRIDES 显式声明了与 live 偏离的人工政策，否则零写。
        overrides = dict(route_pin.model_overrides(model))
        gate = gates.get(model)
        auto_write_decisions = ("recover_top", "widen_top", "tighten_top")
        preview_actionable = bool(
            gate and decision and any(decision.startswith(p) for p in auto_write_decisions)
        )
        override_drift = {
            k: v for k, v in overrides.items()
            if k in billing_adapter.POOL_SWITCH_FIELDS and live_sub.get(k) != v
        }
        target_pins = {
            int(c) for c in (pins or ())
            if isinstance(c, int) and not isinstance(c, bool) and c > 0
        }
        live_cids = _existing_pins(live_sub)
        # 仅当目标 pin 集非空、存在被剔除的现网成员、且剔除后仍保留 ≥1 条在册成员时执行真删，
        # 避免 write_config 原样回传旧成员导致 cache_collapse 坏渠道永不出池。
        to_remove = (
            [cid for cid in live_cids if cid not in target_pins]
            if (prune and target_pins and len(live_cids) > 1)
            else []
        )
        if len(live_cids) - len(to_remove) < 1:
            to_remove = []
        if not preview_actionable and not override_drift and not to_remove:
            return {"ok": True, "writes": 0, "steps": [], "error": None,
                    "note": f"auto_noop:{decision or 'no_preview'}"}
        writer_kwargs: dict = {"base": base, "sess": sess, "uid": uid}
        if console_token:
            writer_kwargs["console_token"] = console_token
        if model_token:
            writer_kwargs["model_token"] = model_token
        writer = billing_adapter.ManualPoolWriter(**writer_kwargs)
        all_steps: list[str] = []
        total_writes = 0
        if to_remove:
            for cid in to_remove:
                rm_rb = writer.remove_member(model, cid)
                all_steps.extend(rm_rb.steps)
                if not rm_rb.ok:
                    return {"ok": False, "writes": total_writes, "steps": all_steps,
                            "error": rm_rb.error}
                total_writes += 1
        if not preview_actionable and not override_drift:
            return {"ok": True, "writes": total_writes, "steps": all_steps,
                    "readback_ok": True, "error": None}
        desired_switches: dict = {}
        for key in billing_adapter.POOL_SWITCH_FIELDS:
            if key in live_sub:
                desired_switches[key] = live_sub[key]
        if preview_actionable and isinstance(gate, dict):
            for key in ("max_ratio", "min_cache_hit_rate_bps"):
                if key in gate:
                    desired_switches[key] = gate[key]
        for key, val in overrides.items():
            if key in billing_adapter.POOL_SWITCH_FIELDS:
                desired_switches[key] = val
        try:
            pool = writer.read_pool(model)
        except (billing_adapter.ManualPoolApiError, billing_adapter.ReadbackError,
                route_pin.ApiError, OSError, ValueError) as exc:
            if total_writes > 0:
                return {"ok": False, "writes": total_writes, "steps": all_steps,
                        "error": f"read_failed:{type(exc).__name__}"}
            return {"ok": True, "held": True, "writes": 0, "steps": all_steps,
                    "error": None, "note": f"read_failed:{type(exc).__name__}"}
        try:
            rb = writer.write_config(
                model, switches=desired_switches,
                expected_config_version=pool.get("config_version"))
        except billing_adapter.ConfigVersionConflict as exc:
            if total_writes > 0:
                return {"ok": True, "writes": total_writes, "steps": all_steps,
                        "readback_ok": True, "error": None,
                        "note": "members_pruned_config_version_conflict"}
            return {"ok": True, "held": True, "writes": 0, "steps": all_steps,
                    "error": None, "note": "config_version_conflict"}
        all_steps.extend(rb.steps)
        if not rb.ok:
            return {"ok": False, "writes": total_writes, "steps": all_steps,
                    "error": rb.error}
        return {"ok": True, "writes": total_writes + 1, "steps": all_steps,
                "readback_ok": True, "error": None}

    return applier


def make_current_pins(base: str, sess: str, uid: str, *, token_name: str | None = None,
                      console_token: str = "", model_token: str = ""):
    """L1 幂等判定的当前在册成员读取器：fn(model) -> list[int] | None。

    单轮只建一次凭据/订阅视图，逐模型复用；身份走 _existing_pins（removed_at 过滤）。
    读取失败/身份不可判定 → None（execute_l1 跳过幂等判定）；dry_run 永不调用。
    """
    from . import a6api_route_pin as route_pin

    token = token_name or route_pin.DEFAULT_TOKEN_NAME
    cache: dict = {}

    def current_pins(model: str) -> list[int] | None:
        if "by_model" not in cache:
            with _route_pin_auth_context(route_pin, sess, uid, token, console_token, model_token):
                token_id = (
                    route_pin.find_token_id(base, sess, uid, token, model_token=model_token)
                    if model_token
                    else route_pin.find_token_id(base, sess, uid, token)
                )
                subs = route_pin.fetch_subscriptions(base, sess, uid, token_id)
            by_model: dict = {}
            for sub in subs or []:
                if isinstance(sub, dict) and sub.get("model_name") is not None:
                    by_model[str(sub["model_name"])] = _existing_pins(sub)
            cache["by_model"] = by_model
        return cache["by_model"].get(str(model))

    return current_pins


def make_pins_snapshot(base: str, sess: str, uid: str, *, token_name: str | None = None,
                       console_token: str = "", model_token: str = ""):
    """计划面的当前在册成员快照：fn() -> {model: [channel_id] | None}（单轮一次拉取）。

    与 make_current_pins 同一控制面授权。计划面必须看到真实成员集，否则 L1 永远提案、
    升级不可达。身份 = manual_member_ids（removed_at 过滤）；None = 不可判定。
    """
    from . import a6api_route_pin as route_pin

    token = token_name or route_pin.DEFAULT_TOKEN_NAME
    cache: dict = {}

    def snapshot() -> dict:
        if "by_model" not in cache:
            with _route_pin_auth_context(route_pin, sess, uid, token, console_token, model_token):
                token_id = (
                    route_pin.find_token_id(base, sess, uid, token, model_token=model_token)
                    if model_token
                    else route_pin.find_token_id(base, sess, uid, token)
                )
                subs = route_pin.fetch_subscriptions(base, sess, uid, token_id)
            by_model: dict = {}
            for sub in subs or []:
                if isinstance(sub, dict) and sub.get("model_name") is not None:
                    by_model[str(sub["model_name"])] = _existing_pins(sub)
            cache["by_model"] = by_model
        return dict(cache["by_model"])

    return snapshot


def executors_gate(enable_executors: bool, on_path: Path, *,
                   offline: bool = False, replay: bool = False) -> tuple[bool, str]:
    """远端控制面执行三重门（缺一 → 强制 dry_run）：--apply / --enable-executors / executors-on。

    --offline 与 --replay 额外关门，理由逐条可追溯；本地电路见 local_executors_gate。
    """
    if replay:
        return False, "gate: --replay 只走注入依赖（禁生产 applier/setup/切换）"
    if offline:
        return False, "gate: --offline 锁定 remote_control=0（禁 setup 联网与控制面事务）"
    if not enable_executors:
        return False, "gate: --enable-executors 未给（缺执行器显式授权）"
    if not Path(on_path).exists():
        return False, f"gate: executors-on 状态文件缺失 {on_path}"
    return True, "all gates open"


def local_executors_gate(apply_changes: bool, enable_executors: bool, on_path: Path, *,
                         replay: bool = False) -> tuple[bool, str]:
    """本地写面闸（只覆盖 breaker 的 circuits.json 发布）。

    offline 只锁远端控制，本地原子写仍须放行（否则等于关掉 429 止付）；--replay 零写面。
    """
    if replay:
        return False, "local: --replay 零写面（本地电路也不发布）"
    if not apply_changes:
        return False, "local: --apply 未给（默认 dry_run）"
    if not enable_executors:
        return False, "local: --enable-executors 未给（缺执行器显式授权）"
    if not Path(on_path).exists():
        return False, f"local: executors-on 状态文件缺失 {on_path}"
    return True, "local: all gates open"



def apply_events(verdicts: dict, events: list[dict], frame: int = 0, *,
                 quotes: dict | None = None, contract: dict | None = None,
                 aliases: dict | None = None) -> dict:
    """billing_guard.apply_events 接线壳（事件 → 账本证据；依赖未就绪 → 显式失败）。

    quotes/contract 是价格可比证据的唯一来源，缺失即 None（绝不补 0）；aliases 只认
    已登记别名与大小写，未登记前缀/日期不盲剥。
    """
    fn = getattr(bg, "apply_events", None)
    if fn is None:
        raise RuntimeError("billing_guard.apply_events 未就绪（统一事件消费依赖缺失）")
    return fn(verdicts, events, frame=frame, quotes=quotes, contract=contract,
              aliases=aliases)


def load_aliases(fallback: dict) -> dict:
    """回退表 → 按站作用域的已登记 wire 别名（{station_id: {model: set(wire)}}）。

    作用域是 (station, model)：A 站别名不能证伪 B 站 served。缺失/异常 → {}（只认大小写）。
    """
    fn = getattr(bg, "station_aliases", None)
    try:
        if fn is not None:
            out = fn(fallback)
        else:  # 旧依赖面：逐站抽表（billing_guard.aliases_from_fallback(doc, sid))
            flat = getattr(bg, "aliases_from_fallback", None)
            if flat is None or not isinstance(fallback, dict):
                return {}
            out = {}
            for sid in (fallback.get("stations") or {}):
                table = flat(fallback, sid)
                if isinstance(table, dict) and table:
                    out[str(sid).lower()] = table
    except Exception:  # noqa: BLE001 — 别名只是身份证据的辅助面，坏表不阻断主流程
        return {}
    return out if isinstance(out, dict) else {}


def replay_identity_evidence(verdicts: dict, aliases: dict, *,
                             clean_frames: int = 2, now: int | None = None) -> dict | None:
    """billing_guard.replay_identity_evidence 接线壳（别名迁移回放；缺失 → None=不迁移）。

    只转交：缺失依赖时按「未迁移」外显，绝不自己重算。
    """
    fn = getattr(bg, "replay_identity_evidence", None)
    if fn is None:
        return None
    return fn(verdicts, aliases, clean_frames=clean_frames, now=now)


def identity_admission_report(verdicts: dict, events: list[dict], aliases: dict, *,
                              limit: int = 8) -> dict:
    """身份隔离的证据充分性外显（只读，不改任何状态）。

    把已登记别名 + 真实 route_event 按 60min 帧重算（billing_events.identity_evidence_frames
    + alias_admission），作用域限定在当前仍被身份阻断的 (station, model)。不写 verdicts、
    不改 state、不发请求；解除仍只由 replay_identity_evidence 做。只认显式 state_reason
    以 identity 开头的条目；返回 {blocked, eligible, insufficient, routes}（routes 有界）。
    """
    from .. import billing_events as billing_events

    out: dict = {"blocked": 0, "eligible": 0, "insufficient": 0, "routes": []}
    if not isinstance(verdicts, dict):
        return out
    seen: set[tuple[str | None, str]] = set()
    for holder in ("channels", "models"):
        bucket = verdicts.get(holder)
        if not isinstance(bucket, dict):
            continue
        for entry in bucket.values():
            if not isinstance(entry, dict):
                continue
            state = str(entry.get("state") or "allow")
            if state not in bg.CHANNEL_BLOCK_STATES:
                continue
            reason = entry.get("state_reason")
            if not isinstance(reason, str) or not reason.startswith("identity"):
                continue      # 归属不明/非身份判据：解除不归身份证据，本报告不列
            station = entry.get("station") or entry.get("provider")
            station = str(station) if station else None
            model = entry.get("model")
            if not isinstance(model, str) or not model:
                continue
            key = (station, model)
            if key in seen:
                continue
            seen.add(key)
            out["blocked"] += 1
            report = billing_events.identity_evidence_frames(
                events, aliases=aliases, station_id=station, model=model)
            pending = entry.get("pending") if isinstance(entry.get("pending"), dict) else {}
            blockers = [value for value in (reason, pending.get("reason"))
                        if isinstance(value, str) and not value.startswith("identity")]
            verdict = billing_events.alias_admission(report, blockers=blockers)
            if verdict["eligible"]:
                out["eligible"] += 1
            else:
                out["insufficient"] += 1
            if len(out["routes"]) < max(int(limit or 0), 0):
                out["routes"].append({
                    "station_id": station,
                    "model": model,
                    "reason": reason,
                    "eligible": verdict["eligible"],
                    "reasons": list(verdict["reasons"]),
                    "clean_frame_count": verdict["clean_frame_count"],
                    "required_clean_frames": verdict["required_clean_frames"],
                    "served_mismatch": verdict["served_mismatch"],
                    "unregistered_wires": list(verdict["unregistered_wires"]),
                    "evidence_ref": verdict["evidence_ref"],
                })
    return out


def validate_action(action: dict, policy_revision_str: str = "") -> dict | None:
    """billing_guard.validate_action 接线壳；缺失 → None（调用方按未校验处理并外显）。"""
    fn = getattr(bg, "validate_action", None)
    if fn is None:
        return None
    return fn(action, policy_revision=policy_revision_str)


def record_switch_applied(verdicts: dict, action: dict, *, applied_at: str,
                          evidence_cursor: str) -> dict | None:
    """billing_guard.record_switch_applied 接线壳（只收真实 apply+读回通过；缺失 → None）。

    生产路径由 autopilot 直调 billing_guard；本壳给直接调用方与测试（不复制台账逻辑）。
    """
    fn = getattr(bg, "record_switch_applied", None)
    if fn is None:
        return None
    return fn(verdicts, action, applied_at=applied_at, evidence_cursor=evidence_cursor)


def make_ledger(root: Path, routing_dir: Path | None, *, charge_snapshot: Path,
                balance_snapshot: Path):
    """事件账本工厂（billing_events.EventLedger；缺失 → RuntimeError=监控故障）。"""
    from ..billing_events import EventLedger

    return EventLedger(root, routing_dir=routing_dir, charge_snapshot=charge_snapshot,
                       balance_snapshot=balance_snapshot)



def denylist_context(fallback: dict) -> dict:
    """plan_layers 的 denylist 面：只认策略排除，绝不搬观测态。

    观测态（blacklist/hold/quarantine）由 layer1_pool 消费，塞进 denylist 会绕掉白名单
    免疫并二次判罚。只取回退表显式声明；缺声明 = 空集，绝不按「最近失败过」猜。
    """
    raw = (fallback or {}).get("denylist")
    if not isinstance(raw, dict):
        return {"stations": [], "channels": [], "suppliers": []}
    out: dict = {}
    for key in ("stations", "channels", "suppliers"):
        vals = raw.get(key)
        out[key] = [str(v) for v in vals
                    if isinstance(v, (str, int)) and not isinstance(v, bool)] \
            if isinstance(vals, list) else []
    return out


def plan_usage_rows(events: list[dict], *, now: float,
                    window_s: float = PLAN_USAGE_WINDOW_S) -> list[dict]:
    """近 2h route_event → plan_layers 的 usage 面（真实负载/命中/成功率画像输入）。

    只取 route_event（账单行是实付视图，绝不相加）；站归属用 event_station_id。
    分区语义必须随行透传 usage_protocol（anthropic 的 in 不含 cache），缺失保持 None。
    """
    floor = float(now) - float(window_s)
    out: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "route_event":
            continue
        if event.get("dispatch_only") is True:
            # 决策行派生的债务证据（无 usage）：只给债务/状态面，不参与负载/质量画像。
            continue
        ts = _parse_iso(event.get("occurred_at"))
        model = event.get("model")
        if ts is None or ts < floor or ts > float(now) or model is None:
            continue
        ref = event.get("evidence_ref")
        evidence_ref = dict(ref) if isinstance(ref, dict) else {}
        protocol = evidence_ref.get("usage_protocol")
        if not isinstance(protocol, str) or not protocol.strip():
            # 兼容显式顶层声明（normalizer 契约写在 evidence_ref；两者同义）
            protocol = event.get("usage_protocol")
        protocol = protocol.strip() if isinstance(protocol, str) and protocol.strip() else None
        if protocol is not None:
            evidence_ref["usage_protocol"] = protocol
        explicit_station = event.get("station_id")
        out.append({
            "ts": ts,
            "occurred_at": event.get("occurred_at"),
            # 站推断标记随行透传：消费方（质量/债务）不得把 carrier 兜底当真实站。
            "station_inferred": not (isinstance(explicit_station, str) and explicit_station.strip()),
            "source": "route_event",
            "station_id": event_station_id(event),
            "provider_id": event.get("provider_id"),
            "model": str(model),
            # usage 分区（cache_read/cache_write/cache_write_1h）随 usage 原样透传
            "usage": event.get("usage"),
            "usage_protocol": protocol,
            "evidence_ref": evidence_ref,
            "route": event.get("route"),
        })
    return out


def switch_target_identity(row: dict, fallback: dict | None = None) -> dict:
    """switch 行/台账项 → 目标身份 {stations, providers, model}（只认已声明值）。

    station_id/provider_id 在动作里是源身份，观察面只认 target（目的地），否则会把「旧站
    还在失败」误读成「新目标仍命中」。provider→站取 provider_ids。
    """
    target = row.get("target") if isinstance(row.get("target"), dict) else {}
    model = target.get("model") or row.get("model")
    providers = set()
    for value in (target.get("provider_id"), target.get("provider"),
                  target.get("station_id"), target.get("station")):
        text = str(value).strip() if value is not None else ""
        if text:
            providers.add(text)
    stations = set(providers)  # 事件里 provider_id 常直接是 carrier uid（=站 uid）
    for sid, decl in ((fallback or {}).get("stations") or {}).items():
        ids = {str(p) for p in ((decl or {}).get("provider_ids") or [])}
        if ids & providers:
            stations.add(str(sid))
    return {"stations": stations, "providers": providers,
            "model": str(model) if model is not None else None}


def _switch_applied_row(row: dict) -> bool:
    """journal 行是否证明「真的执行了」：结果行 ∧ (applied ∨ ok 且读回未失败)。

    动作名同时认 apply_switch 与 route_overlay_applied（真源 switch_applied_actions），
    漏认会让 post_switch/冷却/升级对 overlay 失明。
    """
    if str(row.get("action") or "") not in switch_applied_actions():
        return False
    if row.get("applied") is True:
        return True
    return row.get("ok") is True and row.get("readback_ok") is not False


def _l1_applied_row(row: dict) -> bool:
    """L1 行是否证明「真的执行了」：action=="apply" ∧ (applied ∨ ok 且读回未失败)。

    L1 不产 apply_switch 行；不认它观察面会永远停在 awaiting_evidence。
    """
    if str(row.get("action") or "") != "apply":
        return False
    if row.get("applied") is True:
        return True
    return row.get("ok") is True and row.get("readback_ok") is not False


def _l1_identity(row: dict, fallback: dict | None = None) -> dict:
    """L1 成功动作的观察身份 = 源路由本身（pin 池重建不换站、不换模型）。

    L1 的目的地就是源路由，故 station_id/provider_id/model 都是观察对象。
    """
    model = row.get("model")
    providers = set()
    for value in (row.get("provider_id"), row.get("station_id")):
        text = str(value).strip() if value is not None else ""
        if text:
            providers.add(text)
    stations = set(providers)  # 事件里 provider_id 常直接是 carrier uid（=站 uid）
    for sid, decl in ((fallback or {}).get("stations") or {}).items():
        ids = {str(p) for p in ((decl or {}).get("provider_ids") or [])}
        if ids & providers:
            stations.add(str(sid))
    return {"stations": stations, "providers": providers,
            "model": str(model) if model is not None else None}


def route_key_of(station_id, provider_id, model) -> str:
    """路由键（与 billing_autopilot._route_key 同形：station|provider|model）。"""
    return f"{station_id or '*'}|{provider_id or '*'}|{model or '*'}"


def build_applied_switches(verdicts: dict, journal_rows: list[dict]) -> list[dict]:
    """verdicts["switches"]（真实 apply 台账）→ plan_layers 的 applied_switches 面。

    route_key 由同 action_id 的 journal 行补全（switch 认 apply_switch，L1 认 apply）；
    补不出源身份就不带 route_key。key 保留台账键供审计；predicate 不下发。
    """
    switches = (verdicts or {}).get("switches")
    if not isinstance(switches, dict) or not switches:
        return []
    by_id = {}
    for row in journal_rows or []:
        if not isinstance(row, dict):
            continue
        if not _switch_applied_row(row) and not _l1_applied_row(row):
            continue
        ident = row.get("action_id")
        if ident:
            by_id.setdefault(str(ident), row)
    out: list[dict] = []
    for key, rec in switches.items():
        if not isinstance(rec, dict):
            continue
        action_id = rec.get("action_id")
        row = by_id.get(str(action_id)) if action_id else None
        entry = {
            "key": str(key),
            "action_id": action_id,
            "level": rec.get("level"),
            "applied_at": rec.get("applied_at"),
            "applied_frame": rec.get("applied_frame"),
            "target": rec.get("target"),
        }
        if isinstance(row, dict):
            entry["route_key"] = route_key_of(row.get("station_id"),
                                             row.get("provider_id"), row.get("model"))
        out.append(entry)
    return out


def _price_reason_hints() -> tuple[str, ...]:
    """价格族理由线索词（真源 billing_autopilot.PRICE_REASON_HINTS）；缺失 → 空元组。"""
    try:
        from ..billing_autopilot import PRICE_REASON_HINTS
    except Exception:  # noqa: BLE001 — 依赖缺失不得让观察面崩
        return ()
    return tuple(str(hint) for hint in PRICE_REASON_HINTS or ())


def _failed_event(event: dict) -> bool:
    """该路由事件是否真实失败（失败闭集：client/429/auth/未知都不算站点失败）。

    真源 billing_autopilot._event_outcome；依赖缺失/异常 → False（宁可不升级）。
    """
    try:
        from ..billing_autopilot import _event_outcome
    except Exception:  # noqa: BLE001
        return False
    try:
        return _event_outcome(event) == "fail"
    except Exception:  # noqa: BLE001
        return False


def derive_post_switch(journal_rows: list[dict], events: list[dict], *,
                       fallback: dict | None = None, now: float) -> dict:
    """journal 执行行 + 动作后事件 → {action_id|route_key: {buckets, still_matching}}。

    只看新目标自己在动作之后的真实流量（60min 归桶）；升级判定由 plan_layers/gate 做。
    只认真实执行行，没流量不产桶（绝不凭空升级）；still_matching 只对故障族成立。
    """
    price_hints = _price_reason_hints()
    out: dict = {}
    for row in journal_rows or []:
        if not isinstance(row, dict):
            continue
        l1 = _l1_applied_row(row)
        if not l1 and not _switch_applied_row(row):
            continue
        ts = _num(row.get("ts"))
        if ts is None:
            ts = _parse_iso(row.get("at"))
        if ts is None or float(ts) > float(now):
            continue
        ident = _l1_identity(row, fallback) if l1 else switch_target_identity(row, fallback)
        reason = str(row.get("reason") or "").lower()
        family = "cache" if "cache" in reason else (
            "price" if any(h in reason for h in price_hints) else "failure")
        model = ident["model"]
        idents = ident["stations"] | ident["providers"]
        if model is None or not idents:
            continue  # 身份不全：不产观察桶（宁缺勿猜）
        # L1 没有目的地：键用真执行行的 action_id；缺 id 时退到源路由键（observe_state 的
        # route_key 查找路径），绝不伪造 id。
        key = row.get("action_id")
        key = str(key) if key else (
            route_key_of(row.get("station_id"), row.get("provider_id"), row.get("model"))
            if l1 else None)
        if not key:
            continue
        current = out.get(key)
        if isinstance(current, dict) and float(
                _parse_iso(current.get("applied_at")) or 0.0) >= float(ts):
            continue   # 同键已有更晚的执行：观察窗从**最近一次**动作起算
        buckets: dict[int, dict] = {}
        for event in events or []:
            if not isinstance(event, dict):
                continue
            if event.get("source") == "charge_event":
                continue  # 账单行不是流量视图（滞后且无路由状态）：观察桶只数真实流量
            ev_ts = _parse_iso(event.get("occurred_at"))
            if ev_ts is None or ev_ts <= float(ts) or ev_ts > float(now):
                continue
            if str(event.get("model") or "") != model:
                continue
            if event_station_id(event) not in idents and \
                    event.get("provider_id") not in idents:
                continue
            slot = buckets.setdefault(int(ev_ts // POST_SWITCH_BUCKET_S),
                                      {"events": 0, "failed": 0})
            slot["events"] += 1
            if _failed_event(event):
                slot["failed"] += 1
        if not buckets:
            continue  # 动作后无目标流量：awaiting_evidence（不在本面造桶）
        rows = [{"bucket": str(idx), "events": slot["events"],
                 "still_matching": bool(slot["failed"]) if family == "failure" else False}
                for idx, slot in sorted(buckets.items())]
        out[key] = {
            "buckets": rows,
            "still_matching": all(r["still_matching"] for r in rows),
            "predicate_family": family,
            "applied_at": _iso(float(ts)),
            "events": sum(r["events"] for r in rows),
            # L1 的观察层就是它自己（rebuild_pool）；switch 行按 kind 原样外显
            "level": "rebuild_pool" if l1 else str(row.get("kind") or "") or None,
        }
    return out


OVERLAY_FAILURE_ACTION = "route_overlay_applied"   # 热 overlay 完成结果行（attempt 不算）


def _overlay_source_route(row: dict) -> dict | None:
    """热 overlay journal 行 → **精确**源路由身份；缺任一分量 → None（绝不按 `*` 归并）。"""
    if not isinstance(row, dict):
        return None
    station = row.get("station_id")
    provider = row.get("provider_id")
    model = row.get("model")
    parts = []
    for value in (station, provider, model):
        if not isinstance(value, str) or not value.strip():
            return None
        parts.append(value.strip())
    return {"station_id": parts[0], "provider_id": parts[1], "model": parts[2]}


def _overlay_target_route(row: dict) -> dict | None:
    """热 overlay 完成行的目标身份 `{provider_id, model}`；不完整 → None（不猜）。"""
    target = row.get("target")
    if not isinstance(target, dict):
        return None
    provider = target.get("provider_id") or target.get("provider")
    model = target.get("model")
    if not (isinstance(provider, str) and provider.strip()
            and isinstance(model, str) and model.strip()):
        return None
    return {"provider_id": provider.strip(), "model": model.strip()}


def _overlay_publication_verdict(row: dict) -> str | None:
    """route_overlay_applied 完成行 → "failed" / "resolved" / None（不可证=跳过）。

    只认完成结果真值：resolved = 发布且读回通过，或 no_change；failed = ok=false 或成功
    标记缺失/读回未过；None = ok 非布尔（既不立失败也不清除）。
    """
    ok = row.get("ok")
    if not isinstance(ok, bool):
        return None
    applied = row.get("applied")
    readback = row.get("readback_ok")
    changed = row.get("changed")
    if ok and applied is True and readback is True:
        return "resolved"
    if ok and changed is False and applied is not True:
        return "resolved"
    if not ok:
        return "failed"
    if applied is False or readback is False:
        return "failed"
    return None


def build_overlay_publish_failures(journal_rows: list[dict], *,
                                   policy: dict | None = None,
                                   now: float) -> dict[str, dict]:
    """已读 journal 行 → {源路由键: 最近一次热 overlay 发布失败}（零 IO）。

    只认 route_overlay_applied 完成行、当前北京日、源/目标身份精确齐全；同一源路由按时间序
    累计自上次成功/no_change 以来的连续失败次数 `consecutive_failures`（后来的成功/no_change
    即已解决并归零）。条目含 planner 冻结形状 + source/day 审计字段。
    """
    now_ts = float(now)
    day, day_start = beijing_day(now_ts)
    ordered: list[tuple[float, int, str, str, dict, dict, dict]] = []
    for idx, row in enumerate(journal_rows or []):
        if not isinstance(row, dict) or row.get("action") != OVERLAY_FAILURE_ACTION:
            continue
        ts = _num(row.get("ts"))
        if ts is None:
            ts = _parse_iso(row.get("at"))
        if ts is None or ts < day_start or ts > now_ts:
            continue   # 不可定日/上一北京日/未来行：不参与当日发布面
        source = _overlay_source_route(row)
        target = _overlay_target_route(row)
        verdict = _overlay_publication_verdict(row)
        if source is None or target is None or verdict is None:
            continue   # 身份/结论不可证：不立失败，也不清除（坏行不触发保护）
        route_key = route_key_of(source["station_id"], source["provider_id"],
                                 source["model"])
        ordered.append((float(ts), idx, route_key, verdict, row, source, target))

    ordered.sort(key=lambda item: (item[0], item[1]))
    latest: dict[str, dict] = {}
    for ts_val, _idx, route_key, verdict, row, source, target in ordered:
        prev = latest.get(route_key)
        if verdict != "failed":
            latest[route_key] = {
                "ts": ts_val, "verdict": verdict, "row": row,
                "source": source, "target": target,
                "consecutive_failures": 0, "seen_action_ids": set(),
            }
            continue
        seen_ids = set(prev["seen_action_ids"]) if (prev and prev["verdict"] == "failed") else set()
        consec = int(prev["consecutive_failures"]) if (prev and prev["verdict"] == "failed") else 0
        aid = str(row.get("action_id") or "").strip()
        if not aid or aid not in seen_ids:
            consec += 1
            if aid:
                seen_ids.add(aid)
        latest[route_key] = {
            "ts": ts_val, "verdict": verdict, "row": row,
            "source": source, "target": target,
            "consecutive_failures": consec, "seen_action_ids": seen_ids,
        }

    failed = {key: slot for key, slot in latest.items()
              if slot["verdict"] == "failed"}
    if not failed:
        return {}
    try:
        from .. import billing_autopilot as autopilot

        overlay_identities = autopilot._overlay_identities_of
    except Exception:  # noqa: BLE001 — 条目身份不可用只影响审计字段
        overlay_identities = None

    out: dict[str, dict] = {}
    for route_key, slot in failed.items():
        row = slot["row"]
        model = slot["source"]["model"]
        raw_entries = row.get("overlay_entries")
        entries = ([dict(entry) for entry in raw_entries if isinstance(entry, dict)]
                   if isinstance(raw_entries, list) else [])
        identities: list = []
        if overlay_identities is not None:
            try:
                identities = [list(ident) for ident in overlay_identities(entries)]
            except Exception:  # noqa: BLE001 — 审计面缺条目身份不影响失败判定
                identities = []
        out[route_key] = {
            # —— planner 冻结形状（`_overlay_publish_failure` 读 ts/target/consecutive_failures；
            #    其余字段供卡片/审计与后续消费者共用一份真源）
            "route_key": route_key,
            "station_id": slot["source"]["station_id"],
            "provider_id": slot["source"]["provider_id"],
            "model": model,
            "kind": row.get("kind"),
            "scope": row.get("scope"),
            "supplier": row.get("supplier"),
            "action_id": row.get("action_id"),
            "ts": slot["ts"],
            "ok": row.get("ok"),
            "readback_ok": row.get("readback_ok"),
            "changed": row.get("changed"),
            "target": dict(slot["target"]),
            "identities": identities,
            "error": row.get("error"),
            "consecutive_failures": int(slot["consecutive_failures"]),
            # —— 本面附加审计字段（Main 冻结：reason/overlay_entries 原样透传）
            "reason": row.get("reason"),
            "overlay_entries": entries,
            "source": dict(slot["source"]),
            "day": day,
        }
    return out


QUALITY_REEMIT_S = 6 * 3600  # 同一质量 finding 的重发间隔（避免每 tick 刷同一结论）


def quality_alerts(events, *, now: float, state: dict | None = None,
                   reemit_s: float = QUALITY_REEMIT_S):
    """被动质量代理 → P2 告警（finding-only，永不产动作/电路）。

    只消费已发生 route_event；同一身份在 reemit_s 内只报一次。返回 (alerts, 新 state)。
    """
    prev = state if isinstance(state, dict) else {}
    try:
        summary = quality_signals.summarize(events, now=now)
        # 基线来自同窗其他站的 p50（被动证据）；无同模型其他站时按同站历史窗回落。
        findings = quality_signals.quality_findings(
            summary, baseline=summary.get("groups") or [])
    except (TypeError, ValueError):  # 坏事件不应打断主链：质量面只是观察
        return [], dict(prev)
    out: list[dict] = []
    kept: dict = {}
    for f in findings:
        if not isinstance(f, dict):
            continue
        key = "|".join(str(f.get(k) or "") for k in
                       ("station_id", "provider_id", "model", "reason"))
        last = prev.get(key)
        if last is not None and now - float(last) < float(reemit_s):
            kept[key] = last
            continue
        kept[key] = now
        out.append({
            "kind": "alert", "key": "quality_{0}".format(f.get("reason")),
            "severity": "P2", "scope": "quality", "reason": f.get("reason"),
            "model": f.get("model"), "channel": None, "supplier": None,
            "evidence_ref": "quality:{0}/{1}/{2}".format(
                f.get("station_id") or "-", f.get("provider_id") or "-",
                f.get("model") or "-"),
            "requires_human_confirm": False,
            "msg": f.get("note") or "质量代理信号（被动观察，不执行动作）",
        })
    return out, kept


def plan_alerts(plan: dict) -> list[dict]:
    """plan_layers 的 findings → 告警面（只外显，不执行）。

    deferred/proposed/refusals 留在各自字段；缺证据类 findings 用 NON_FINDING_ALERT_KEYS
    降噪（证据不存在 ≠ 站点有问题）。
    """
    out: list[dict] = []
    for item in (plan or {}).get("findings") or []:
        if not isinstance(item, dict):
            continue
        reason = str(item.get("reason") or item.get("kind") or "finding")
        alert = {
            "kind": "alert", "key": reason, "severity": "P2",
            "scope": str(item.get("scope") or item.get("layer") or "plan"),
            "reason": reason, "model": item.get("model"), "channel": None,
            "supplier": None,
            "evidence_ref": item.get("evidence_ref") or f"plan:{item.get('layer') or '?'}",
            "requires_human_confirm": False, "layer": item.get("layer"),
            "note": item.get("note"),
        }
        if item.get("blocked_by"):
            alert["blocked_by"] = item["blocked_by"]
        out.append(alert)
    return out


def plan_summary(plan: dict) -> dict:
    """plan_layers → 完成包的三个摘要面（layers/routes/cache），缺项给空壳不造数。"""
    plan = plan if isinstance(plan, dict) else {}
    layers = plan.get("layers")
    routes = plan.get("routes")
    cache = plan.get("cache")
    return {
        "layers": dict(layers) if isinstance(layers, dict) else {},
        "routes": routes if isinstance(routes, dict) else {},
        "cache": dict(cache) if isinstance(cache, dict) else {},
    }



def event_frame(event: dict) -> int | None:
    """事件帧号（occurred_at // 3600）；缺时间=不可归帧。"""
    ts = _parse_iso((event or {}).get("occurred_at"))
    return None if ts is None else int(ts) // 3600


def new_events(events: list[dict], applied_ids: dict) -> list[dict]:
    """事件去重：按 event_id 排除已应用项，同批重复只留首条。"""
    out: list[dict] = []
    seen: set[str] = set()
    for ev in events or []:
        if not isinstance(ev, dict):
            continue
        eid = ev.get("event_id")
        if not isinstance(eid, str) or not eid:
            continue
        if eid in applied_ids or eid in seen:
            continue
        seen.add(eid)
        out.append(ev)
    return out


def prune_applied(applied: dict, now: float) -> dict:
    """applied_event_ids 只留 APPLIED_ID_RETAIN_S（48h）内。

    48h 覆盖「24h 事件窗 + 一次崩溃重放」，更长只会让 runner-state.json 线性膨胀。
    """
    cutoff = now - APPLIED_ID_RETAIN_S
    out = {}
    for eid, at in (applied or {}).items():
        ts = _parse_iso(at)
        if ts is None or ts >= cutoff:
            out[eid] = at if isinstance(at, str) else _iso(now)
    return out


def _invalid_event_alert(item: dict) -> dict:
    """坏事件 → invalid_event finding（带 file:line/reason，不造空模型条目）。"""
    file = str(item.get("file") or "?")
    line = item.get("line")
    reason = str(item.get("reason") or "invalid_event")
    return {
        "kind": "alert", "key": "invalid_event", "severity": "P2",
        "scope": "events", "reason": "invalid_event",
        "model": None, "channel": None, "supplier": None,
        "evidence_ref": f"{file}:{line}",
        "requires_human_confirm": False,
        "msg": f"事件非法（已跳过，不计请求/实付）：{file}:{line} {reason}",
    }



class CoverageError(RuntimeError):
    """coverage 输入不可读/非法：覆盖不可证 = 部署失败（不得报 healthy）。"""


def env_base(env: str) -> str:
    """三段式 env → base（与 drivers 同口径：work-online-gui → work）。"""
    return str(env or "").split("-")[0].split("[")[0]


def current_env(env: str | None = None, *, env_fn=None) -> tuple[str, str]:
    """(上次 setup 的记录值, base)。记录缺失或返回空值 → RuntimeError（fail-closed，不把 None 转成 'None'）。"""
    if env is not None:
        val = str(env).strip()
        if not val:
            raise RuntimeError("env 参数为空，无法确定投影环境")
        return val, env_base(val)
    fn = env_fn
    if fn is None:
        from .._host_bridge import last_setup_env

        fn = last_setup_env
    raw = fn()
    if raw is None or not str(raw).strip():
        raise RuntimeError("无 setup env 记录（~/.local/share/magpie/setup-env.json 缺失或无效）")
    name = str(raw).strip()
    return name, env_base(name)


def projection_envs(env_name: str) -> list[str]:
    """生成物候选 env 目录：完整 env 优先，其次 base（三段式 work-online-gui → work）。

    用 base 顶替 live 会把已停用站与另一套投影算成覆盖缺口；都没有 = 覆盖不可证。
    """
    name = str(env_name or "").strip()
    base = env_base(name)
    out: list[str] = []
    if name and name != base:
        out.append(name)
    if base and base not in out:
        out.append(base)
    return out


def resolve_projection(env_name: str, *, generated_dir: Path | None = None
                       ) -> tuple[Path, Path, str]:
    """→ (routes.json, plugins.json, 命中的 env 目录名)；缺生成物=覆盖不可证（CoverageError）。"""
    root = Path(GENERATED_DIR if generated_dir is None else generated_dir)
    candidates = projection_envs(env_name)
    for candidate in candidates:
        routes = root / candidate / "routes.json"
        plugins = root / candidate / "plugins.json"
        if routes.exists() and plugins.exists():
            return routes, plugins, candidate
    raise CoverageError(
        f"generated_projection_missing: {root}/{{{','.join(candidates)}}} "
        f"缺 routes.json 或 plugins.json")


def load_plugins(plugins_path: Path) -> tuple[set[str], dict, set[str]]:
    """plugins.json → (relay guard 承载者 uid, {station_uid: 展示名}, 已停用 uid)。

    guard 证据 = 生成插件目录 index.mjs 是否 import relay-plugin/provider.mjs；off:true 的
    插件单列 disabled（既不算 protected 也不算 total）；非本地路径插件不算覆盖。
    """
    try:
        data = json.loads(Path(plugins_path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise CoverageError(f"plugins_unreadable: {plugins_path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise CoverageError(f"plugins_invalid: {plugins_path}: {exc}") from exc
    entries = data.get("plugins") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        raise CoverageError(f"plugins_invalid: {plugins_path} 缺 plugins 数组")
    guarded: set[str] = set()
    disabled: set[str] = set()
    names: dict = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        spec = entry.get("spec")
        if not isinstance(spec, str) or not spec.startswith("/"):
            continue
        plugin_dir = Path(spec)
        if entry.get("off"):
            disabled.add(plugin_dir.name)  # 已停用：请求到不了 relay，不计覆盖分母
            continue
        options = entry.get("options") if isinstance(entry.get("options"), dict) else {}
        station = options.get("station")
        if isinstance(station, str) and station:
            name = options.get("name")
            if isinstance(name, str) and name:
                names[station] = name
        try:
            index_text = (plugin_dir / "index.mjs").read_text(encoding="utf-8")
        except OSError:
            continue
        if _imports_relay_provider(index_text):
            guarded.add(plugin_dir.name)
    return guarded, names, disabled


def guard_coverage(routes_path: Path, plugins_path: Path) -> dict:
    """覆盖明细：{coverage:{protected,total,unguarded,disabled}, stations:{...}, names}。

    订阅/私有按量/off:true 都不计入 total（单列 disabled 供审计）；其余按量路由的 upstream
    必须是 relay 承载者，缺即 unguarded（fail-closed）。
    """
    guarded, names, disabled_carriers = load_plugins(plugins_path)
    try:
        raw = json.loads(Path(routes_path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise CoverageError(f"routes_unreadable: {routes_path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise CoverageError(f"routes_invalid: {routes_path}: {exc}") from exc
    if not isinstance(raw, list):
        raise CoverageError(f"routes_invalid: {routes_path} 顶层非数组")
    total = 0
    protected = 0
    stations: dict = {}
    unguarded: list[dict] = []
    disabled: list[dict] = []
    seen_unguarded: set[tuple] = set()
    seen_disabled: set[tuple] = set()
    for route in raw:
        if not isinstance(route, dict):
            continue
        if route.get("subscription") or route.get("private") or route.get("native_provider"):
            continue
        carrier = str(route.get("upstream") or "")
        model = route.get("model")
        if carrier in disabled_carriers:
            key = (carrier, model)
            if key not in seen_disabled:
                seen_disabled.add(key)
                disabled.append({"carrier": carrier, "model": model})
            continue  # 已停用：既不算 protected 也不算 total
        total += 1
        slot = stations.setdefault(carrier, {"protected": 0, "total": 0})
        slot["total"] += 1
        if carrier in guarded:
            protected += 1
            slot["protected"] += 1
            continue
        key = (carrier, model)
        if key in seen_unguarded:
            continue
        seen_unguarded.add(key)
        unguarded.append({"carrier": carrier, "model": model})
    return {
        "coverage": {"protected": protected, "total": total,
                     "unguarded": unguarded, "disabled": disabled},
        "stations": stations,
        "names": names,
        # 已解析的生成物行：价目别名/订阅面判定要用同一份（不二次解析同一文件）
        "routes": [route for route in raw if isinstance(route, dict)],
    }


def relay_coverage_from(coverage_detail: dict | None, fallback: dict | None = None) -> dict:
    """覆盖明细 → {站 uid: {模型: bool}}：relay 是否真的承载这条生成路由。

    只投影生成物里真实存在的按量路由：键 = routes.json 的 upstream + wire 名（模型侧认
    已登记别名）。值 true 仅当该站在岗（protected == total）；unguarded/disabled → false。
    订阅/私有/矛盾/冲突读数一律缺键（unknown），绝不返回「整站可承载」。
    """
    detail = coverage_detail if isinstance(coverage_detail, dict) else {}
    routes = detail.get("routes")
    if not isinstance(routes, list):
        return {}
    summary = detail.get("coverage") if isinstance(detail.get("coverage"), dict) else {}
    stations = detail.get("stations") if isinstance(detail.get("stations"), dict) else {}

    def _pairs(key: str) -> set[tuple[str, str]]:
        pairs: set[tuple[str, str]] = set()
        for item in summary.get(key) or []:
            if not isinstance(item, dict):
                continue
            carrier, model = item.get("carrier"), item.get("model")
            if isinstance(carrier, str) and carrier \
                    and isinstance(model, str) and model:
                pairs.add((carrier, model))
        return pairs

    unguarded = _pairs("unguarded")
    disabled = _pairs("disabled")
    # 站在岗证据（不读插件）：protected == total（>0）⇔ 该站所有按量路由都被 relay 承载。
    guarded_station: dict[str, bool] = {}
    for sid, slot in stations.items():
        if not isinstance(slot, dict):
            continue
        total = _num(slot.get("total"))
        protected = _num(slot.get("protected"))
        guarded_station[str(sid)] = bool(total) and protected == total
    # 站内已注册别名（canonical → [wire...]）；未登记的绝不进索引。
    aliases_by_station: dict[str, dict[str, list[str]]] = {}
    decls = (fallback or {}).get("stations") if isinstance(fallback, dict) else None
    for sid, decl in (decls or {}).items():
        aliases = decl.get("aliases") if isinstance(decl, dict) else None
        if not isinstance(aliases, dict):
            continue
        for canonical, wires in aliases.items():
            if not isinstance(canonical, str) or not canonical:
                continue
            names = [wires] if isinstance(wires, str) else list(wires or [])
            aliases_by_station.setdefault(str(sid), {})[canonical] = [
                str(wire) for wire in names if isinstance(wire, str) and wire.strip()]
    claims: dict[str, dict[str, set]] = {}
    for route in routes:
        if not isinstance(route, dict):
            continue
        # 跳过判据必须与 `guard_coverage` **逐字同源**（truthy，不是 `is True`）：标记为
        # 订阅/私有的路由根本不经 relay 按量面——即便同站插件在岗也不能投影成 true，
        # 否则 `subscription: 1`/`private: "true"` 这类非 bool/宽松标记会被伪造成
        # 「已被 relay 承载」（gate 侧把订阅/私有当可自动目标，绕过隐私/计费约束）。
        if route.get("subscription") or route.get("private"):
            continue
        station, model = route.get("upstream"), route.get("model")
        if not isinstance(station, str) or not station.strip() \
                or not isinstance(model, str) or not model.strip():
            continue
        station, model = str(station), str(model)
        key = (station, model)
        if key in disabled or key in unguarded:
            value: bool | None = False
        elif guarded_station.get(station) is True:
            value = True
        else:
            value = None        # 明细自相矛盾 = 未知（不猜承载/不载）
        if value is None:
            continue
        names = {model}
        for canonical, wires in (aliases_by_station.get(station) or {}).items():
            if model == canonical or model in wires:
                names.add(canonical)
                names.update(wires)
        slot = claims.setdefault(station, {})
        for name in names:
            slot.setdefault(name, set()).add(value)
    out: dict = {}
    for sid, slot in claims.items():
        known = {name: next(iter(values))
                 for name, values in slot.items() if len(values) == 1}
        if known:               # 冲突（既 true 又 false）= 未知 → 缺键
            out[sid] = known
    return out



OVERLAY_FINDINGS_NAME = "overlay-findings.jsonl"
# 只读尾部：relay 逐请求追加，长期运行的文件会很长；冷却只关心「最近还在失败」。
OVERLAY_FINDINGS_TAIL_BYTES = 256 * 1024
OVERLAY_FINDINGS_TAIL_LINES = 400
# relay 写的 finding kind（与 provider.mjs 同名字面量一一对应）。
#   ① `overlay_target_unavailable` = **目标本身不可用**（manifest 缺失/模型不在档/无自带
#      凭据/协议或能力不符/canonical 不符）——这才是「该目标上游不可用」，进冷却。
OVERLAY_TARGET_FINDING_KIND = "overlay_target_unavailable"
#   ② `overlay_guard_blocked` = **本地闸门**（缓存 v5 闩锁 / 慢层电路）拒绝的目标。它不是
#      上游不可用：计划 §4.3 只允许缓存信号进排序，绝不允许它变成目标硬冷却（否则一次闩锁
#      就把多渠道站上的同模型目标永久打出局——正是 2026-11-15 缓存策略要避免的误报形态）。
OVERLAY_GUARD_FINDING_KIND = "overlay_guard_blocked"
#   ③ `overlay_guard_peek_error` = peek（breaker.inspect）自身抛异常：预筛能力失效的诊断
#      证据（必须外显，不许静默退化成「不预筛」），同样不产冷却。
OVERLAY_PEEK_FINDING_KIND = "overlay_guard_peek_error"
# 旧版 relay 把闸门拒绝写成 ① + detail 前缀：升级瞬间的历史行仍必须按闸门拒绝分类，
# 否则跨版本边界上一次缓存闩锁就会被读成「上游不可用」。只做读侧兼容，不新增写入口。
OVERLAY_GUARD_DETAIL_PREFIX = "guard_blocked:"


def overlay_findings_path(state_dir: Path | str) -> Path:
    """relay 写的失败 finding 档（与 hot-route.json 同目录，同一 state-dir 解析）。"""
    return Path(state_dir) / OVERLAY_FINDINGS_NAME


def read_overlay_findings(state_dir: Path | str) -> dict:
    """读 <state>/overlay-findings.jsonl 尾部 → 按 kind 分类的近期 finding。

    只解析尾部（relay 每退源请求追加一行）。缺档 → missing/stale；读不动 → unreadable；
    坏行计数但其余照常解析。records 只收 overlay_target_unavailable（唯一冷却证据）；
    guard_blocked/peek_errors 只作分类审计，绝不进冷却。未知键丢弃。
    """
    path = overlay_findings_path(state_dir)
    out: dict = {"source": "missing", "stale": True, "truncated": False,
                 "bad_lines": 0, "records": [], "guard_blocked": [],
                 "peek_errors": [], "path": str(path)}
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            back = min(size, OVERLAY_FINDINGS_TAIL_BYTES)
            fh.seek(size - back)
            chunk = fh.read()
    except FileNotFoundError:
        return out
    except OSError:
        out["source"] = "unreadable"
        return out
    out["source"] = "file"
    out["stale"] = False
    out["truncated"] = size > back
    lines = chunk.decode("utf-8", "replace").splitlines()
    if out["truncated"] and lines:
        lines = lines[1:]        # 截断处的半行（可能是任何位置）不解析
    for line in lines[-OVERLAY_FINDINGS_TAIL_LINES:]:
        text = line.strip()
        if not text:
            continue
        try:
            row = json.loads(text)
        except json.JSONDecodeError:
            out["bad_lines"] += 1
            continue
        if not isinstance(row, dict):
            continue
        record = {
            "ts": row.get("ts"),
            "carrier": row.get("carrier"),
            "source_model": row.get("source_model"),
            "target_station": row.get("target_station"),
            "target_provider": row.get("target_provider"),
            "target_model": row.get("target_model"),
            "target_wire": row.get("target_wire"),
            "overlay_revision": row.get("overlay_revision"),
            "overlay_opened_at": row.get("overlay_opened_at"),
            "detail": row.get("detail"),
        }
        kind = row.get("kind")
        if kind == OVERLAY_GUARD_FINDING_KIND or (
                kind == OVERLAY_TARGET_FINDING_KIND
                and str(record.get("detail") or "").startswith(OVERLAY_GUARD_DETAIL_PREFIX)):
            # 本地闸门拒绝（含旧版前缀写法的历史行）：分类归闸门，绝不进冷却。
            out["guard_blocked"].append(record)
            continue
        if kind == OVERLAY_PEEK_FINDING_KIND:
            out["peek_errors"].append(record)
            continue
        if kind != OVERLAY_TARGET_FINDING_KIND:
            continue
        out["records"].append(record)
    return out


OVERLAY_TARGET_FIELDS = ("target_station", "target_provider", "target_model")
OVERLAY_FALLBACK_FIELD = "fallback_targets"


def overlay_entry_targets(entry: dict) -> list[dict]:
    """active overlay 条目 → 该条目承载的全部目标身份（主目标在前 + 冷备目标）。

    relay 的退源 finding 写实际尝试的那个目标，故必须摊平主目标 + 合法备目标（≤1 条）。
    只用三个字符串身份字段（target_wire 不参与）；坏形态只跳过该目标，不猜不编。
    """
    if not isinstance(entry, dict):
        return []
    raw_targets = [entry]
    fallbacks = entry.get(OVERLAY_FALLBACK_FIELD)
    if isinstance(fallbacks, list):
        raw_targets.extend(fallbacks)
    out: list[dict] = []
    for raw in raw_targets:
        if not isinstance(raw, dict):
            continue
        values: dict = {}
        for name in OVERLAY_TARGET_FIELDS:
            value = raw.get(name)
            if not isinstance(value, str) or not value.strip():
                values = {}
                break
            values[name] = value.strip()
        if values:
            out.append(values)
    return out


def _finding_detail_counts(records: list[dict] | None) -> dict:
    """finding 记录 → `{"count", "details": {detail: n}, "last_ts"}`（分类外显，不含身份）。"""
    rows = [r for r in (records or ()) if isinstance(r, dict)]
    details: dict = {}
    for row in rows:
        detail = str(row.get("detail") or "unknown")
        details[detail] = int(details.get(detail) or 0) + 1
    return {"count": len(rows), "details": details,
            "last_ts": rows[-1].get("ts") if rows else None}


def overlay_target_findings(state_dir: Path | str, doc: dict | None,
                            *, now: float) -> dict:
    """失败 finding → context["overlay_findings"]（失效目标的冷却证据）。

    只对当前仍生效的同一条 overlay 条目成立：身份逐字相同 + finding.revision 等于档
    revision + opened_at 等于父条目。冷却键是被尝试的那个目标（主/备各自独立）。
    stale=True = 无可靠证据（按「无冷却」处理）；只有 overlay_target_unavailable 进冷却。
    """
    collected = read_overlay_findings(state_dir)
    revision = doc.get("revision") if isinstance(doc, dict) else None
    entries = []
    try:
        from .. import hot_route
        entries = hot_route.active_entries(doc, now=now)
    except Exception:  # noqa: BLE001 — 坏档/依赖缺失 = 无 active 条目（不产冷却）
        entries = []
    keyed: dict = {}
    for entry in entries:
        carrier, source_model = entry.get("carrier"), entry.get("source_model")
        for target in overlay_entry_targets(entry):
            # 同一目标身份可能同时是 A 条目主目标与 B 条目备目标：全部保留，任一
            # revision/opened_at 对得上就构成冷却证据（不能只认最后一条条目）。
            keyed.setdefault((carrier, source_model, target["target_station"],
                              target["target_provider"], target["target_model"]),
                             []).append((entry, target))
    targets: dict = {}
    for record in collected.get("records") or []:
        key = (record.get("carrier"), record.get("source_model"),
               record.get("target_station"), record.get("target_provider"),
               record.get("target_model"))
        candidates = keyed.get(key)
        if not candidates:
            continue
        revision_ok = [item for item in candidates
                       if record.get("overlay_revision") == revision
                       and record.get("overlay_opened_at") == item[0].get("opened_at")]
        if not revision_ok:
            continue
        target = revision_ok[0][1]
        station = target["target_station"]
        provider = target["target_provider"]
        model = target["target_model"]
        route_key = route_key_of(station, provider, model)
        stamp = _parse_iso(record.get("ts"))
        previous = targets.get(route_key)
        record_ts = stamp if stamp is not None else -1.0
        if previous is not None and previous.get("_ts", -1.0) >= record_ts:
            previous["count"] = int(previous.get("count") or 0) + 1
            continue
        targets[route_key] = {
            "station_id": station, "provider_id": provider, "model": model,
            "carrier": record.get("carrier"), "source_model": record.get("source_model"),
            "overlay_revision": record.get("overlay_revision"),
            "opened_at": record.get("overlay_opened_at"),
            "reason": "overlay_target_unavailable",
            "detail": record.get("detail"),
            "last_ts": record.get("ts"),
            "count": int((previous or {}).get("count") or 0) + 1,
            "_ts": record_ts,
        }
    for value in targets.values():
        value.pop("_ts", None)
    return {
        "source": collected.get("source"),
        "stale": bool(collected.get("stale")),
        "truncated": bool(collected.get("truncated")),
        "bad_lines": int(collected.get("bad_lines") or 0),
        "targets": targets,
        # 非冷却分类（审计/诊断面）：本地闸门拒绝与 peek 异常都在这里计数外显，绝不进
        # `targets`——同一份证据不能既当「上游不可用」又当「本地保护生效」。
        "guard_blocked": _finding_detail_counts(collected.get("guard_blocked")),
        "peek_errors": _finding_detail_counts(collected.get("peek_errors")),
    }



class ImportInvalid(ValueError):
    """快照导入源非法（exit 2 且原快照不变）。"""


# console 站名 ↔ 路由站 id（stations.json overlay + MAGPIE_BALANCE_STATION_ALIASES / DOTAI_BALANCE_STATION_ALIASES）。
def _load_balance_aliases() -> dict[str, str]:
    from .._compat import load_stations_overlay

    out = dict(load_stations_overlay()["balance_aliases"])
    raw = env_get("MAGPIE_BALANCE_STATION_ALIASES", "DOTAI_BALANCE_STATION_ALIASES")
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                out.update({str(k).strip().lower(): str(v).strip().lower() for k, v in parsed.items()})
        except ValueError:
            pass
    return out


def _build_console_to_route_aliases(
    aliases: dict[str, str],
    excluded: frozenset[str] | set[str] | None = None,
) -> dict[str, str]:
    skip = frozenset(str(x).strip().lower() for x in (excluded or ()) if str(x).strip())
    return {
        console_sid: route_sid
        for route_sid, console_sid in aliases.items()
        if route_sid not in skip and console_sid not in skip
    }


def _load_protected_alias_stations() -> frozenset[str]:
    from .._compat import load_stations_overlay

    overlay = load_stations_overlay()
    return frozenset(
        (overlay.get("internal_stations") or frozenset())
        | (overlay.get("preserve_uid_stations") or frozenset())
    )


BALANCE_STATION_ALIASES: dict[str, str] = _load_balance_aliases()
_PROTECTED_ALIAS_STATIONS: frozenset[str] = _load_protected_alias_stations()
_CONSOLE_TO_ROUTE_ALIASES = _build_console_to_route_aliases(
    BALANCE_STATION_ALIASES, _PROTECTED_ALIAS_STATIONS
)


def canonical_station_id(station_id: str | None) -> str | None:
    """将 console 别名站 id 归一到路由规范站 id。"""
    if not isinstance(station_id, str):
        return None
    key = station_id.strip().lower()
    if not key:
        return None
    return _CONSOLE_TO_ROUTE_ALIASES.get(key, key)


def snapshot_stations(path: Path) -> dict:
    """快照 → {station_id: entry}；坏档 → {}（未知≠0，绝不当成余额为零）。

    同一站在两个命名面出现（console vs 路由）：读侧归一，否则资金门看不到读数。
    """
    data = load_json(path, {})
    stations = data.get("stations") if isinstance(data, dict) else None
    if not isinstance(stations, dict):
        return {}
    out = dict(stations)
    for route_sid, console_sid in BALANCE_STATION_ALIASES.items():
        if route_sid not in out and console_sid in out:
            out[route_sid] = out[console_sid]
    return out


def fresh_balance(snapshot: dict, station_id: str, now: float) -> float | None:
    """同站新鲜余额（>BALANCE_TTL_S 陈旧 → None，不拿旧读数当钱）。"""
    entry = (snapshot or {}).get(station_id)
    if not isinstance(entry, dict):
        return None
    balance = _num(entry.get("balance_usd"))
    at = _parse_iso(entry.get("imported_at"))
    if balance is None or at is None:
        return None
    if now - at > BALANCE_TTL_S:
        return None
    return balance


def active_circuits(circuits: dict, *, station_id: str | None = None,
                    now: float | None = None) -> list[dict]:
    """circuits.json → 仍生效的 open 电路（过期即不计；只读，不发布）。"""
    entries = circuits.get("entries") if isinstance(circuits, dict) else None
    out: list[dict] = []
    for entry in entries or []:
        if not isinstance(entry, dict) or entry.get("state") != "open":
            continue
        expires = entry.get("expires_at")
        if isinstance(expires, str):
            ts = _parse_iso(expires)
            if ts is not None and now is not None and ts <= now:
                continue
        if station_id is not None and entry.get("station_id") != station_id:
            continue
        out.append({
            "scope": entry.get("scope"),
            "station_id": entry.get("station_id"),
            "provider_id": entry.get("provider_id"),
            "model": entry.get("model"),
            "reason": entry.get("reason"),
            "evidence_ref": entry.get("evidence_ref"),
        })
    return out



def observations_path_of(circuits_file: Path) -> Path:
    """观察账本与 circuits.json **同目录**（relay 的 stateDir 是两者唯一真源）。"""
    return Path(circuits_file).parent / OBSERVATION_LEDGER_NAME


def observation_epoch_of(value) -> int:
    """观察 epoch 归一（与 relay epochOf 同口径）：只有非负整数有效，其余归 0。"""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return int(value)


def observation_key(record: dict) -> str | None:
    """观察记录消费键 = `(entry_key, observation_epoch, ts)`；缺项/非字符串 → None（不可消费）。"""
    if not isinstance(record, dict):
        return None
    entry_key = record.get("entry_key")
    ts = record.get("ts")
    if not isinstance(entry_key, str) or not entry_key.strip():
        return None
    if not isinstance(ts, str) or not ts.strip():
        return None
    epoch = observation_epoch_of(record.get("observation_epoch"))
    return f"{entry_key.strip()}#epoch:{epoch}#{ts.strip()}"


def load_circuit_observations(path: Path) -> tuple[list[dict], list[dict]]:
    """circuit-observations.jsonl → (phase=seam_observe 记录, 坏行明细)。

    坏行只进明细不作废整份账本；文件不存在 = 空表。OSError 上抛（读不到 ≠ 没观察过）。
    """
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return [], []
    records: list[dict] = []
    errors: list[dict] = []
    for lineno, line in enumerate(text.split("\n"), 1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            record = json.loads(stripped)
        except ValueError:
            errors.append({"line": lineno, "reason": "bad_json"})
            continue
        if not isinstance(record, dict):
            errors.append({"line": lineno, "reason": "not_object"})
            continue
        if record.get("phase") != OBSERVATION_PHASE:
            continue   # 别的 phase 不属于本消费面（不是坏行）
        records.append(record)
    return records, errors


def route_outcome_class(event: dict) -> str:
    """route_event → 恢复口径结论（闭集）。判据单一真源 = billing_autopilot._quality_outcome。"""
    if not isinstance(event, dict):
        return "unknown"
    try:
        from ..billing_autopilot import _quality_outcome

        return str(_quality_outcome(event) or "unknown")
    except Exception:  # noqa: BLE001 — 依赖缺失/坏行：unknown（绝不猜恢复）
        route = event.get("route")
        outcome = route.get("outcome_class") if isinstance(route, dict) else None
        return outcome.strip().lower() if isinstance(outcome, str) and outcome.strip() \
            else "unknown"


def _route_evidence(event: dict) -> str | None:
    """route 事件的稳定证据引用：优先 `route:<event_id>`（与动作/台账同口径）。"""
    eid = (event or {}).get("event_id")
    if isinstance(eid, str) and eid.strip():
        return f"route:{eid.strip()}"
    return _evidence_ref(event)


def _circuit_station_decl(fallback: dict | None, entry: dict) -> dict | None:
    """电路条目自身的站声明（回退表 stations.<sid>）；定位不唯一/没有 → None。

    只按条目身份定位；绝不用事件的站查别名表（跨站别名互借会伪造恢复证明）。
    """
    stations = fallback.get("stations") if isinstance(fallback, dict) else None
    if not isinstance(stations, dict):
        return None
    want_sid = _circuit_token(entry.get("station_id"))
    want_pid = _circuit_token(entry.get("provider_id"))
    hits: list[dict] = []
    for sid, decl in stations.items():
        if not isinstance(decl, dict):
            continue
        keys = {_circuit_token(sid)}
        pids = {_circuit_token(p) for p in (decl.get("provider_ids") or [])}
        pids.discard(None)
        matched = (want_sid is not None and want_sid in keys) \
            or (want_pid is not None and want_pid in (pids | keys))
        if matched:
            hits.append(decl)
    return hits[0] if len(hits) == 1 else None


def observation_model_group(entry: dict, fallback: dict | None = None) -> set[str]:
    """该电路条目可接受的模型身份集合（canonical + 已登记 wire 别名；小写）。

    只取条目自身站的别名表；未登记前缀/日期不剥不猜。空集 = 条目没有模型身份。
    """
    model = _circuit_token(entry.get("model"))
    if model is None:
        return set()
    group = {model}
    decl = _circuit_station_decl(fallback, entry)
    aliases = (decl or {}).get("aliases") if isinstance(decl, dict) else None
    if not isinstance(aliases, dict):
        return group
    for canonical, wires in aliases.items():
        names = {_circuit_token(canonical)}
        for wire in ([wires] if isinstance(wires, str) else list(wires or [])):
            names.add(_circuit_token(wire))
        names.discard(None)
        if model in names:
            group |= names
    return group


# 观察判定排除「保护自拒」行（2026-11-27 实证 a6api/deepseek-v4.1-flash-1017 六轮
# 重武装死锁）：电路到期后 relay 放行一次观察请求的同时，会把其它请求按
# unverified_release/熔断拒成 429——这些 429 是**保护层自己的拒绝**，不是上游真实
# 结果；把它们记成失败证据会让「观察请求成功 → 电路必重开」永远锁死。
_PROTECTION_REJECTION_MARKS = (
    "账单防护熔断",
    "账单防护未验证释放",
    "账单防护状态不可读",
    "缓存命中已结构性坍缩",
)


def _is_protection_rejection(event: dict) -> bool:
    """route 事件是否只是保护层（慢层电路 / v5 缓存闸）的自拒，而非上游真实结果。

    只认错误文本标记（按文本不按状态码，避免把上游真 rate_limit 当自拒洗掉）。
    """
    route = event.get("route")
    if not isinstance(route, dict):
        return False
    texts: list[str] = []
    err = route.get("error")
    if isinstance(err, str) and err:
        texts.append(err)
    for attempt in route.get("attempts") or []:
        if not isinstance(attempt, dict):
            continue
        e = attempt.get("error")
        if isinstance(e, str) and e:
            texts.append(e)
    if not texts:
        return False
    joined = "\n".join(texts)
    return any(mark in joined for mark in _PROTECTION_REJECTION_MARKS)


def observation_result_events(events: list[dict], *, entry: dict, since: float,
                              window_s: float = OBSERVATION_RESULT_WINDOW_S,
                              models: set[str] | None = None) -> list[dict]:
    """观察时刻后 window_s 内、同一 (站, provider, 模型) 的 route_event（按时间升序）。

    身份认 provider 块名或站 uid；模型只认 canonical + 该站已登记 wire 别名（或逐字相等），
    事件侧多认 route.served——必须与 relay 的 seam 同口径。全局条目只按模型匹配。
    """
    wanted = {str(v).strip().lower() for v in
              (entry.get("provider_id"), entry.get("station_id"))
              if isinstance(v, str) and v.strip()}
    allowed = {m for m in (models or set()) if m}
    if not allowed:
        model = _circuit_token(entry.get("model"))
        allowed = {model} if model is not None else set()
    floor = float(since) - OBSERVATION_START_SKEW_S
    opened = _parse_iso(entry.get("opened_at"))
    if opened is not None and opened > floor:
        floor = opened
    rows: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "route_event":
            continue
        # 保护自拒不算上游结果：观察请求的**真实**结果才有恢复/失败意义
        # （自拒会把成功观察覆盖成失败证据 → 无限重武装，2026-11-27 实证）。
        if _is_protection_rejection(event):
            continue
        ts = _parse_iso(event.get("occurred_at"))
        if ts is None or ts < floor or ts > float(since) + float(window_s):
            continue
        if allowed:
            route = event.get("route")
            served = route.get("served") if isinstance(route, dict) else None
            got = {_circuit_token(event.get("model")), _circuit_token(served)}
            got.discard(None)
            if not (allowed & got):
                continue
        # 显式站矛盾 = 这条事件不属于该电路：`provider_id=a6api, station_id=relay-a`
        # 不能因为 provider 相交就被当成 A6API 的恢复证据（2026-11-21 复核 P1）。
        explicit = event.get("station_id")
        if isinstance(explicit, str) and explicit.strip():
            target_station = str(entry.get("station_id") or "").strip().lower()
            if target_station:
                allowed_stations = {target_station}
                counter = BALANCE_STATION_ALIASES.get(target_station)
                if counter:
                    allowed_stations.add(counter)
                for route_sid, console_sid in BALANCE_STATION_ALIASES.items():
                    if console_sid == target_station:
                        allowed_stations.add(route_sid)
                if explicit.strip().lower() not in allowed_stations:
                    continue
        idents = {str(v).strip().lower() for v in
                  (event.get("provider_id"), event_station_id(event))
                  if isinstance(v, str) and v.strip()}
        if wanted and not (wanted & idents):
            continue
        rows.append({"ts": ts, "event": event, "outcome": route_outcome_class(event)})
    rows.sort(key=lambda row: row["ts"])
    return rows


def observation_verdict(rows: list[dict]) -> dict | None:
    """观察窗内的 route 结果 → release / rearm / inconclusive（None = 还没有任何结果）。

    rows 必须按时间升序。最近可判结论 ok 且其后无失败 → release；有失败证据 → rearm；
    只有 client_cancel/unknown → inconclusive；无结果 → None（awaiting，不消费）。
    """
    if not rows:
        return None
    ok_rows = [row for row in rows if row["outcome"] in OBSERVATION_OK]
    fail_rows = [row for row in rows if row["outcome"] in OBSERVATION_FAILURES]
    last_ok = ok_rows[-1] if ok_rows else None
    last_fail = fail_rows[-1] if fail_rows else None
    if last_ok is not None and (last_fail is None or last_ok["ts"] > last_fail["ts"]):
        return {"action": "release", "outcome": "ok",
                "evidence_ref": _route_evidence(last_ok["event"]),
                "at": _iso(last_ok["ts"])}
    if last_fail is not None:
        return {"action": "rearm", "outcome": last_fail["outcome"],
                "evidence_ref": _route_evidence(last_fail["event"]),
                "at": _iso(last_fail["ts"])}
    last = rows[-1]
    return {"action": "inconclusive", "outcome": last["outcome"],
            "evidence_ref": _route_evidence(last["event"]),
            "at": _iso(last["ts"]), "note": last["outcome"]}


def prune_observation_marks(marks: dict, keep: int = OBSERVATION_KEEP) -> dict:
    """已消费观察标记有界化（保留最近 `keep` 条；状态文件不得随观察次数无界增长）。"""
    if not isinstance(marks, dict) or len(marks) <= int(keep):
        return dict(marks or {})
    ordered = sorted(marks.items(),
                     key=lambda kv: str((kv[1] or {}).get("at") or ""), reverse=True)
    return dict(ordered[:int(keep)])


def _circuit_token(value) -> str | None:
    """身份/理由字段归一（大小写与空白不敏感）；缺失 → None（未知不等于匹配）。"""
    if value is None:
        return None
    text = str(value).strip().lower()
    return text or None


def _block_tokens(entry: dict, blocked_states) -> list[str]:
    """条目上的活跃阻断裁决/价格资金身份理由（去重保序；空 = 不是反向证据）。

    state=="allow" 时 state_reason 是解封原因，绝不是阻断理由；pending.reason 照常检查。
    """
    tokens: list[str] = []
    state = _circuit_token(entry.get("state"))
    if state in blocked_states:
        tokens.append(f"state:{state}")
    pending = entry.get("pending") if isinstance(entry.get("pending"), dict) else {}
    reasons = [pending.get("reason")]
    if state != "allow":
        reasons.insert(0, entry.get("state_reason"))
    for reason in reasons:
        text = _circuit_token(reason)
        if not text or not any(text.startswith(p) for p in CIRCUIT_RELEASE_BLOCK_REASONS):
            continue
        token = f"reason:{text}"
        if token not in tokens:
            tokens.append(token)
    return tokens


def circuit_release_blockers(verdicts: dict | None, entry: dict) -> list[dict]:
    """该电路身份下仍然活跃的价格/资金/身份 finding 或阻断裁决（release 的反向证据门）。

    一次成功不等于可解封：同名目标还有活跃 finding 时解封会立刻再撞同一事故。作用域按
    条目身份收窄（station/provider/model/channel_ids）。verdicts 不可读 → fail-closed
    verdicts_unavailable，绝不放行。
    """
    blocked_states = set(getattr(bg, "BLOCK_STATES", ("blacklist", "quarantine", "hold")))
    entry = entry if isinstance(entry, dict) else {}
    if not isinstance(verdicts, dict):
        return [{"source": "verdicts", "state": None, "channel": None, "model": None,
                 "reasons": ["verdicts_unavailable"]}]
    want_scope = _circuit_token(entry.get("scope"))
    want_station = _circuit_token(entry.get("station_id") or entry.get("supplier_id"))
    want_provider = _circuit_token(entry.get("provider_id"))
    want_model = _circuit_token(entry.get("model"))
    want_channels = {str(c).strip() for c in (entry.get("channel_ids") or [])
                     if str(c).strip()}
    # model 级电路（未指定 channel_ids）只看模型级裁决，不被单个历史/退市渠道的
    # unlisted_no_quote / 单渠道 hold 锁死整条模型电路 7 天（2026-11-27 生产实证：
    # 渠道 6621/7085 离场无报价导致 model 级 cache_collapse 熔断无法解封）。
    containers = ("models",) if (want_scope == "model" and not want_channels) else ("channels", "models")
    out: list[dict] = []
    for container in containers:
        for key, item in (verdicts.get(container) or {}).items():
            if not isinstance(item, dict):
                continue
            got_station = _circuit_token(item.get("station") or item.get("supplier"))
            if want_station and got_station and want_station != got_station:
                continue
            got_provider = _circuit_token(item.get("provider"))
            if want_provider and got_provider and want_provider != got_provider:
                continue
            got_model = _circuit_token(item.get("model"))
            if want_model and got_model and want_model != got_model:
                continue
            channel = item.get("channel")
            if want_channels and channel is not None \
                    and str(channel).strip() not in want_channels:
                continue
            tokens = _block_tokens(item, blocked_states)
            if tokens:
                out.append({"source": f"{container}:{key}", "state": item.get("state"),
                            "channel": channel, "model": item.get("model"),
                            "reasons": tokens})
    sup_id = _circuit_token(entry.get("supplier_id"))
    if sup_id:
        for key, item in (verdicts.get("suppliers") or {}).items():
            if not isinstance(item, dict) or _circuit_token(key) != sup_id:
                continue
            state = _circuit_token(item.get("state"))
            if state in blocked_states or state == "blocked":
                out.append({"source": f"suppliers:{key}", "state": state,
                            "channel": None, "model": None,
                            "reasons": [f"state:{state}"]})
    return out


def release_fund_circuits_on_fresh_balance(circuits_file: Path, balance_snapshot: dict,
                                           *, now: float, local_open: bool,
                                           local_why: str = "") -> dict:
    """资金类永久电路（expires_at=null）的新鲜余额释放闭环。

    expires_at=null 的条目永不过期 → relay 永不观察 → 永无恢复证据。只对 open ∧ 无
    expires_at ∧ 资金类 reason 的条目，用同站新鲜余额 > 0 释放（released_by=fresh_balance）。
    余额缺失/陈旧/为 0 保持原状；写面受 local_executors_gate（未授权只出 preview）。
    """
    from .. import billing_switch as switch_mod

    out: dict = {"released": [], "preview": [], "skipped": [], "findings": [],
                 "changed": False, "revision": None, "gate": local_why or None}
    try:
        doc = switch_mod._load_circuits(Path(circuits_file))
    except switch_mod.SwitchError as exc:
        out["findings"].append({"kind": "alert", "key": "circuits_unreadable_fund_release",
                                "severity": "P1", "scope": "state",
                                "reason": "circuits_unreadable_fund_release",
                                "msg": f"资金电路释放被跳过（circuits 不可读）：{exc}"})
        return out
    if doc is None:
        return out
    targets: list[dict] = []
    for entry in doc.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("state") or "").lower() != "open":
            continue
        reason = str(entry.get("reason") or "")
        if not switch_mod._is_fund_reason(reason):
            continue
        # 资金类即使带到期时间也可被「同站新鲜正余额」提前释放：充值成功是比等待
        # F11 观察更强的恢复证据（2026-11-21 复核 P1：此前有到期时间一律跳过，
        # 充值后仍要等 6h）。非资金类有到期时间 ⇒ 交给 F11，不在这里抢。
        station = str(entry.get("station_id") or "")
        balance = fresh_balance(balance_snapshot, station, now)
        if balance is None or balance <= 0:
            out["skipped"].append({"station_id": station, "model": entry.get("model"),
                                   "reason": reason, "balance": balance})
            continue
        targets.append({k: entry.get(k) for k in
                        ("scope", "station_id", "provider_id", "model", "supplier_id",
                         "channel_ids") if entry.get(k) is not None})
    if not targets:
        return out
    plan = switch_mod._plan_circuit_release(Path(circuits_file), targets, now_ts=now)
    for note in plan.get("notes") or []:
        if "无对应" in note:
            out["skipped"].append({"note": note})
    if not plan.get("changed"):
        return out
    out["revision"] = plan["revision"]
    if not local_open:
        out["preview"] = [{"station_id": t.get("station_id"), "model": t.get("model")}
                          for t in targets]
        return out
    for entry in plan.get("entries") or []:
        if isinstance(entry, dict) and str(entry.get("state") or "").lower() == "released" \
                and str(entry.get("released_at") or "") == switch_mod._iso(now):
            entry["released_by"] = "fresh_balance"     # 证据来源可审计
    switch_mod._apply_circuits(plan, now)
    out["changed"] = True
    out["released"] = [{"station_id": e.get("station_id"), "model": e.get("model"),
                        "reason": e.get("reason")} for e in plan.get("released") or []]
    return out


def release_channel_scoped_model_circuits(circuits_file: Path, *, now: float,
                                          local_open: bool,
                                          local_why: str = "") -> dict:
    """存量纠偏：把 A6API 的 model 级渠道证据电路标为 released。

    cache_collapse 是单渠道证据，旧 planner 曾升级成 scope=model 的 429。只迁移存量条目
    （保留 evidence/opened_at，released_by=scope_correction），不动资金/站级/真硬故障。
    """
    from .. import billing_switch as switch_mod

    out: dict = {"released": [], "preview": [], "changed": False,
                 "revision": None, "gate": local_why or None}
    try:
        doc = switch_mod._load_circuits(Path(circuits_file))
    except switch_mod.SwitchError:
        return out
    if doc is None:
        return out
    targets: list[dict] = []
    for entry in doc.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("state") or "").lower() != "open":
            continue
        if str(entry.get("scope") or "").lower() != "model":
            continue
        if str(entry.get("station_id") or "").lower() != bg.A6API_STATION:
            continue
        if str(entry.get("reason") or "").strip() not in bg.CHANNEL_EVIDENCE_REASONS:
            continue
        targets.append({k: entry.get(k) for k in
                        ("scope", "station_id", "provider_id", "model", "supplier_id",
                         "channel_ids") if entry.get(k) is not None})
    if not targets:
        return out
    plan = switch_mod._plan_circuit_release(Path(circuits_file), targets, now_ts=now)
    if not plan.get("changed"):
        return out
    out["revision"] = plan["revision"]
    if not local_open:
        out["preview"] = [{"station_id": t.get("station_id"), "model": t.get("model")}
                          for t in targets]
        return out
    for entry in plan.get("entries") or []:
        if isinstance(entry, dict) and str(entry.get("state") or "").lower() == "released" \
                and str(entry.get("released_at") or "") == switch_mod._iso(now):
            entry["released_by"] = "scope_correction"
    switch_mod._apply_circuits(plan, now)
    out["changed"] = True
    out["released"] = [{"station_id": e.get("station_id"), "model": e.get("model"),
                        "reason": e.get("reason")} for e in plan.get("released") or []]
    return out


def consume_circuit_observations(*, circuits_file: Path, observations_file: Path,
                                 events: list[dict], state: dict | None,
                                 now: float, local_open: bool = False,
                                 local_why: str = "",
                                 verdicts: dict | None = None,
                                 fallback: dict | None = None) -> dict:
    """消费 relay 观察账本：release / re-arm / awaiting（全程 fail-soft）。

    只消费 phase=seam_observe；消费键 (entry_key, observation_epoch, ts) 永不重复处理。
    电路身份按 scope/station/provider/model/supplier/channel_ids 匹配；结果取观察后 1h 内
    同身份 route 事件，无结果 → awaiting（不消费）。模型身份只认条目自身站的已登记别名。
    inconclusive 不是终态（窗口关闭后有界重开，避免 unverified_release 死锁）。写面受
    local_executors_gate（未授权只出 preview 且不记消费标记）；release 还要过反向证据门；
    写回原子写 + 读回断言，异常只转 finding。
    """
    from .. import billing_switch as switch_mod

    result: dict = {"path": str(observations_file), "loaded": 0, "bad_lines": 0,
                    "actions": [], "findings": [], "revision": None, "writes": 0,
                    "awaiting": [], "consumed": {}, "document": None,
                    # 写面门外显：committed=真的写过 circuits；preview=被门挡下的待授权动作；
                    # blocked=观察成功但反向证据（价格/资金/身份）仍活跃，拒绝解封
                    "gate": local_why or None, "committed": False,
                    "preview": [], "blocked": []}
    consumed: dict = {}
    raw_marks = (state or {}).get("consumed") if isinstance(state, dict) else None
    if isinstance(raw_marks, dict):
        for key, value in raw_marks.items():
            if isinstance(key, str) and key:
                consumed[key] = dict(value) if isinstance(value, dict) \
                    else {"at": str(value)}
    result["consumed"] = consumed

    def _finding(severity: str, reason: str, msg: str, *, model=None,
                 evidence_ref=None, scope: str = "state") -> dict:
        return {
            "kind": "alert", "key": reason, "severity": severity, "scope": scope,
            "reason": reason, "model": model, "channel": None, "supplier": None,
            "evidence_ref": evidence_ref or f"state:{observations_file}",
            "requires_human_confirm": False, "msg": msg,
        }

    try:
        records, errors = load_circuit_observations(Path(observations_file))
    except OSError as exc:
        result["findings"].append(_finding(
            "P1", "circuit_observations_unreadable",
            "观察账本不可读（本轮不消费任何观察，电路保持原状）："
            f"{type(exc).__name__}: {exc}"))
        return result
    result["loaded"] = len(records)
    result["bad_lines"] = len(errors)
    if errors:
        result["findings"].append(_finding(
            "P1", "circuit_observations_corrupt",
            f"观察账本有 {len(errors)} 行无法解析（该行不消费，其余记录照常判）："
            f"首个 line={errors[0].get('line')} reason={errors[0].get('reason')}"))

    keyed: list[tuple[str, dict]] = []
    unkeyed = 0
    for record in records:
        key = observation_key(record)
        if key is None:
            unkeyed += 1     # 缺 entry_key/ts：无法界定「这一次观察」，不作恢复依据
            continue
        if key in consumed:
            continue
        keyed.append((key, record))
    if unkeyed:
        result["bad_lines"] += unkeyed
        result["findings"].append(_finding(
            "P2", "circuit_observation_unkeyed",
            f"观察账本有 {unkeyed} 条记录缺 entry_key/ts（无法消费，不作恢复依据）"))
    if not keyed:
        return result

    try:
        doc = switch_mod._load_circuits(Path(circuits_file))
    except Exception as exc:  # noqa: BLE001 — SwitchError/OSError：损坏/不可读
        result["findings"].append(_finding(
            "P1", "circuit_observation_blocked",
            "circuits.json 不可读，观察结果本轮不落盘（绝不覆盖已生效电路）："
            f"{type(exc).__name__}: {exc}"))
        return result
    if doc is None:
        # 账本里有观察、但电路档已不存在：证据失去对象，记账消费，不再每轮重读。
        for key, _record in keyed:
            consumed[key] = {"at": _iso(now), "action": "no_circuit_state"}
        return result

    entries = [dict(entry) for entry in (doc.get("entries") or [])]
    by_key: dict = {}
    for index, entry in enumerate(entries):
        by_key.setdefault(switch_mod._circuit_key(entry), []).append(index)

    def _match(record: dict) -> int | None:
        """按身份字段匹配电路条目（同一事故同一 incarnation 才算数）。

        reason 与 `opened_at` 也必须一致（或至少一方缺失）：身份键不含 reason/打开时刻，
        同一目标被**重新**判罚后（新的 opened_at/新 reason）旧观察结果不得拿来解封新电路。
        """
        want_key = switch_mod._circuit_key(record)
        want_reason = switch_mod._nz(record.get("reason"))
        want_opened = _parse_iso(record.get("opened_at"))
        for index in by_key.get(want_key) or []:
            got_reason = switch_mod._nz(entries[index].get("reason"))
            if want_reason is not None and got_reason is not None and want_reason != got_reason:
                continue
            got_opened = _parse_iso(entries[index].get("opened_at"))
            if want_opened is not None and got_opened is not None \
                    and abs(want_opened - got_opened) > 1.0:
                continue   # 重新发布过的条目：这条观察属于上一次事故
            return index
        return None

    staged: list[tuple[str, dict]] = []      # 需要改档的结论（release/rearm）
    immediate: list[tuple[str, dict]] = []   # 不改档的结论（孤儿 / 未定）
    changed = False
    for key, record in keyed:
        index = _match(record)
        if index is None:
            immediate.append((key, {"at": _iso(now), "action": "orphan"}))
            result["findings"].append(_finding(
                "P3", "circuit_observation_orphan",
                f"观察记录找不到对应电路条目（重新发布/已删除，不作恢复依据）：{key}"))
            continue
        entry = entries[index]
        label = switch_mod._circuit_label(entry)
        if str(entry.get("state") or "").lower() != "open":
            immediate.append((key, {"at": _iso(now), "action": "not_open"}))
            continue
        epoch_now = observation_epoch_of(entry.get("observation_epoch"))
        epoch_obs = observation_epoch_of(record.get("observation_epoch"))
        if epoch_now > epoch_obs:
            # 崩溃窗口（写已落盘、标记未落盘）：epoch 已前进，绝不重复 bump
            immediate.append((key, {"at": _iso(now), "action": "already_rearmed"}))
            continue
        since = _parse_iso(record.get("ts"))
        if since is None:
            immediate.append((key, {"at": _iso(now), "action": "invalid_ts"}))
            result["findings"].append(_finding(
                "P2", "circuit_observation_invalid_ts",
                f"观察记录时间不可解析，无法界定结果窗（不作恢复依据）：{key}",
                model=entry.get("model")))
            continue
        models = observation_model_group(entry, fallback)
        # 恢复结果必须认真实派发站：把 relay 决策行并入观察事件（宿主 routing 行缺站，
        # 目标站电路否则永远拿不到证据；2026-11-21 复核 P1）。
        from .. import route_dispatch

        observation_events = list(events or []) + route_dispatch.as_route_events(
            route_dispatch.load_dispatch_rows(now=now))
        rows = observation_result_events(observation_events, entry=entry, since=since,
                                         models=models)
        verdict = observation_verdict(rows)
        if verdict is None:
            if now >= since + OBSERVATION_RESULT_WINDOW_S:
                # 结果窗早已关闭却一条可判事件都没有（日志缺失/身份对不上/行丢失）：
                # 必须消费并重开有界观察，否则 `awaiting` 永久停留 → relay 永远
                # `unverified_release` → 该目标永久 429（2026-11-21 复核 P1）。
                verdict = {"action": "inconclusive", "note": "result_window_elapsed_no_events",
                           "evidence_ref": None}
                result["findings"].append(_finding(
                    "P2", "circuit_observation_window_elapsed",
                    f"{label}：观察窗已过且无任何可判结果——重开有界观察，不静默等待",
                    model=entry.get("model"), scope="circuit"))
            else:
                result["awaiting"].append(key)   # 还没有结果：不消费，下一轮再看
                continue
        if verdict["action"] == "inconclusive" \
                and now < since + OBSERVATION_RESULT_WINDOW_S:
            # 结果窗还开着、当前只有取消/未知：**不消费**——同一观察下一轮可能补上可判
            # 证据（取消后的重试成功、迟到失败行）。提前消费等于把结果窗关死。
            result["awaiting"].append(key)
            continue
        if verdict["action"] == "release":
            blockers = circuit_release_blockers(verdicts, entry)
            if blockers:
                # 观察窗内最近一次请求成功 ≠ 可以解封：该身份仍有活跃的价格/资金/身份
                # finding 或阻断裁决。保留原电路（仍 open/到期=unverified_release），
                # 不消费这条观察——证据清除或新帧到达后下一轮重判。
                blocked_row = {"entry": label, "model": entry.get("model"),
                               "evidence_ref": verdict["evidence_ref"],
                               "blockers": blockers,
                               "reasons": sorted({t for b in blockers
                                                  for t in (b.get("reasons") or [])})}
                result["blocked"].append(blocked_row)
                result["findings"].append(_finding(
                    "P2", "circuit_release_blocked",
                    f"{label}：观察窗内请求成功，但该目标仍有活跃阻断证据"
                    f"（{', '.join(blocked_row['reasons'])}）——不解除电路，"
                    "待证据清除/新帧后重判",
                    model=entry.get("model"), evidence_ref=verdict["evidence_ref"],
                    scope="circuit"))
                continue
            updated = dict(entry)
            updated["state"] = "released"
            updated["released_at"] = switch_mod._iso(now)
            updated["released_by"] = "observation"
            updated["evidence_ref"] = verdict["evidence_ref"]
            entries[index] = updated
            changed = True
            staged.append((key, {"at": _iso(now), "action": "released",
                                 "entry": label, "model": entry.get("model"),
                                 "evidence_ref": verdict["evidence_ref"]}))
        else:
            # 失败证据（rearm）或结果窗关闭后仍只有取消/未知（inconclusive）：都**重新
            # 武装一次有界观察**。inconclusive 若不重开，条目会永远停在 relay 的
            # `unverified_release`（新请求一律 429），成为永久死锁；重开间隔有上限
            # （OBSERVATION_REARM_MAX_S），不会变成探针。
            inconclusive = verdict["action"] == "inconclusive"
            attempts = int(_num(entry.get("observation_attempts")) or 0) + 1
            backoff = min(OBSERVATION_REARM_MAX_S,
                          OBSERVATION_REARM_BASE_S * (2 ** attempts))
            updated = dict(entry)
            updated["observation_attempts"] = attempts
            updated["observation_epoch"] = epoch_now + 1
            updated["rearmed_at"] = switch_mod._iso(now)
            updated["expires_at"] = switch_mod._iso(now + backoff)
            updated["observation_evidence_ref"] = verdict["evidence_ref"]
            if inconclusive:
                updated["observation_rearm_reason"] = "inconclusive"
            entries[index] = updated
            changed = True
            staged.append((key, {"at": _iso(now), "action": "rearmed",
                                 "entry": label, "model": entry.get("model"),
                                 "evidence_ref": verdict["evidence_ref"],
                                 "attempts": attempts,
                                 "expires_at": updated["expires_at"],
                                 "note": verdict.get("note") if inconclusive else None}))

    for key, mark in immediate:
        consumed[key] = mark

    if changed and not local_open:
        # 写面门未开：只出预览，不改档也不消费——观察记录必须留给授权后的同一轮消费
        # （dry-run 提前记「已处理」= 把待授权动作的证据丢了）。
        for key, mark in staged:
            result["preview"].append({
                "action": mark["action"], "entry": mark.get("entry"),
                "model": mark.get("model"), "evidence_ref": mark.get("evidence_ref"),
                "attempts": mark.get("attempts"), "expires_at": mark.get("expires_at"),
                "note": mark.get("note"),
                "committed": False, "gate": local_why or "local gate closed"})
        result["findings"].append(_finding(
            "P3", "circuit_observation_preview",
            f"本地写面闸未开（{local_why or 'local gate closed'}）："
            f"{len(staged)} 条电路观察只出预览，circuits.json 与消费标记都不写"
            "（授权后同一观察继续消费）",
            scope="circuit"))
        return result

    if changed:
        revision = int(doc.get("revision") or 0) + 1
        plan = {"path": Path(circuits_file), "revision": revision, "entries": entries}
        try:
            switch_mod._atomic_write_json(Path(circuits_file), {
                "schema_version": doc.get("schema_version") or 2,
                "revision": revision,
                "written_at": switch_mod._iso(now),
                "entries": entries,
            })
            switch_mod._readback_circuits(plan)
        except Exception as exc:  # noqa: BLE001 — 写/读回失败：不记账，下一轮重试
            result["findings"].append(_finding(
                "P1", "circuit_observation_write_failed",
                "电路恢复写回失败（本轮不记账、电路保持原状，下一轮重试）："
                f"{type(exc).__name__}: {exc}"))
            return result
        result["writes"] = 1
        result["committed"] = True
        result["revision"] = revision
        result["document"] = {"schema_version": doc.get("schema_version") or 2,
                              "revision": revision, "entries": entries}
        for key, mark in staged:
            consumed[key] = mark
            result["actions"].append({
                "action": mark["action"], "entry": mark.get("entry"),
                "model": mark.get("model"), "evidence_ref": mark.get("evidence_ref"),
                "attempts": mark.get("attempts"), "expires_at": mark.get("expires_at"),
                "note": mark.get("note"),
                "revision": revision})
            if mark["action"] == "released":
                result["findings"].append(_finding(
                    "P2", "circuit_released",
                    f"{mark.get('entry')}：观察窗内最近一次真实请求成功 → 解除电路"
                    f"（revision {revision}）",
                    model=mark.get("model"), evidence_ref=mark.get("evidence_ref"),
                    scope="circuit"))
            elif mark.get("note"):
                result["findings"].append(_finding(
                    "P2", "circuit_rearmed_inconclusive",
                    f"{mark.get('entry')}：结果窗关闭后仍只有客户端取消/未知"
                    f"（{mark.get('note')}）→ 重新武装一次有界观察"
                    f"（attempts={mark.get('attempts')}，expires_at={mark.get('expires_at')}，"
                    f"revision {revision}），既不解封也不死锁",
                    model=mark.get("model"), evidence_ref=mark.get("evidence_ref"),
                    scope="circuit"))
            else:
                result["findings"].append(_finding(
                    "P2", "circuit_rearmed",
                    f"{mark.get('entry')}：观察仍是失败证据 → 重新武装一次真实观察"
                    f"（attempts={mark.get('attempts')}，expires_at={mark.get('expires_at')}，"
                    f"revision {revision}）",
                    model=mark.get("model"), evidence_ref=mark.get("evidence_ref"),
                    scope="circuit"))
    return result


def cache_snapshot_from_evidence(evidence: dict, verdicts: dict | None = None) -> dict:
    """v5 断路证据 + 实测命中 → 卡片用 {"stations": {carrier: {state, ratio}}}。

    state：任一 incident → incident；仅 probation → probation；否则 ok。ratio 为 hit_bps
    均值/100（无样本 None）。证据 stale（>24h）→ 不写该 carrier（不冒充 healthy）。
    """
    carriers = (evidence or {}).get("carriers") if isinstance(evidence, dict) else None
    if not isinstance(carriers, dict):
        return {}
    hits: dict[str, list[float]] = {}
    for entry in ((verdicts or {}).get("models") or {}).values():
        if not isinstance(entry, dict):
            continue
        station = entry.get("station")
        hit = _num((entry.get("evidence") or {}).get("hit_bps"))
        if isinstance(station, str) and hit is not None:
            hits.setdefault(station, []).append(hit)
    out: dict[str, dict] = {}
    for carrier, data in carriers.items():
        if not isinstance(data, dict) or data.get("stale"):
            continue
        pairs = data.get("pairs") or {}
        states = [p for p in pairs.values() if isinstance(p, dict)]
        if any(p.get("incident_active") for p in states):
            state = "incident"
        elif any(p.get("probation_active") for p in states):
            state = "probation"
        elif states:
            state = "ok"
        else:
            state = None
        samples = hits.get(str(carrier)) or []
        entry: dict = {}
        if state is not None:
            entry["state"] = state
        if samples:
            entry["ratio"] = round(sum(samples) / len(samples) / 100.0, 2)  # bps → %
        if entry:
            out[str(carrier)] = entry
    return {"stations": out} if out else {}


def cache_state_of(cache_snapshot: dict, station_id: str) -> tuple[str | None, float | None]:
    """缓存快照 → (state, ratio)（未知 → (None, None)，绝不把未知当命中 0）。"""
    stations = cache_snapshot.get("stations") if isinstance(cache_snapshot, dict) else None
    entry = (stations or {}).get(station_id)
    if not isinstance(entry, dict):
        return None, None
    state = entry.get("state", entry.get("cache_state"))
    ratio = _num(entry.get("ratio", entry.get("cache_ratio")))
    return (str(state) if isinstance(state, str) and state else None), ratio


def _default_cache_paths() -> tuple[Path, Path]:
    """缓存证据默认路径（与 cache_hit_rate 同一解析器）；分析器不可导入 → 固定默认。"""
    try:
        from .. import cache_hit_rate as analyzer
        return (Path(analyzer.get_state_path()).parent,
                Path(analyzer.get_summary_path()))
    except Exception:  # noqa: BLE001 — 缺分析器不影响其它检测面
        from .._compat import resolve_cache_path

        base = resolve_cache_path("cache-hit-rate")
        return base, base / "summary-v1.json"


# v5 快照 shadow 观测里的证据字段 → 归一类型（`None` = 该字段不在快照里 = unknown）。
# 只搬**已经写进快照**的读数，绝不补默认值：`run:0`（没形成低命中 run）与「没有这次判定」
# 是两件事，前者照抄 0，后者保持 None。
# 字段集必须与 relay 的 `verdict.evidence`（cache_breaker.mjs `windowEvidence()` +
# `minuteEvidence` + 守卫计数）一一对应：漏一个就等于把该读数从证据面抹掉，
# `warmChains/chains/latestLowChains/coldExcluded/ctxExcluded` 正是解释「窗口里到底
# 有没有暖链 / 多少条链最新仍低 / 冷链排除了多少」的原始读数，缺了它们只能看 lowWin
# 猜构成。字段名保持 camelCase（下游 `_cache_adjusted_hit` 按这些字面键读）。
CACHE_DEGRADATION_FIELDS = (
    ("run", "count"),
    ("lowWin", "count"),
    ("chains", "count"),
    ("latestLowChains", "count"),
    ("warmChains", "count"),
    ("coldExcluded", "count"),
    ("ctxExcluded", "count"),
    ("base", "count"),
    ("baseMissing", "flag"),
    ("depthMin", "count"),
    ("warmCounterparts", "count"),
    ("pairLow", "count"),
    ("pairWarm", "count"),
    ("pairLowShare", "ratio"),
    ("warmSuppressed", "flag"),
    ("pairSuppressed", "flag"),
    ("minuteBuckets", "count"),
    ("minuteGateOk", "flag"),
    ("eligibleLowBuckets", "count"),
    ("lowDurationMs", "ms"),
    ("missingBucket", "count"),
    ("lastClosedBucket", "count"),
    ("cohortMinuteBuckets", "count"),
    ("cohortLowDurationMs", "ms"),
)


def _degradation_value(raw, kind: str):
    """证据字段归一：bool 只认 true/false，数值只认有限数；其余一律 None（unknown）。

    绝不把缺失折成 0/False（否则「没有证据」会冒充「健康读数」）。
    """
    if kind == "flag":
        return raw if isinstance(raw, bool) else None
    number = _num(raw)
    if number is None or number != number or number in (float("inf"), float("-inf")):
        return None
    return int(number) if kind == "count" else float(number)


def _cache_degradation(pair: dict) -> dict:
    """v5 pair 的 shadow 观测 → `cache_degradation`（**只读证据面**，不参与任何判定）。

    为什么单列：`incident_active`/`probation_active` 是**闩锁态**（要不要 429），而
    `shadow.lastEvidence`/`lastTripEvidence` 是**判定证据**（分钟桶构成、低命中 run、
    暖对照与 pair 聚合的否决计数、基线是否 weak）。只有前者进决策，后者用来解释
    「为什么没熔断 / 为什么熔断」以及给慢层排序提供 `lowWin`/`pairLowShare` 的原始读数。
    窗口构成（`chains`/`latestLowChains`/`warmChains`/`coldExcluded`/`ctxExcluded`）
    与 `lowWin` 同源同口径：没有它们无法区分「真的全站低命中」与「窗口里全是冷链/上下文
    边界被排除后的残余」，也就无法解释慢层为何给出 0 命中惩罚。因此这里：
    - 绝不改写 incident/probation/rejected/samples/capable（闩锁与电路判据一个字都不动）；
    - 绝不产出任何 reason/urgent 字符串（不新增触发路径，本字段不参与 gate 判定）；
    - 缺字段保持 None（unknown），显式 0/false 原样保留。
    """
    shadow = pair.get("shadow") if isinstance(pair, dict) else None
    shadow = shadow if isinstance(shadow, dict) else {}

    def _evidence(raw) -> dict | None:
        if not isinstance(raw, dict):
            return None          # 没有这次判定 = unknown，不编造空证据
        return {name: _degradation_value(raw.get(name), kind)
                for name, kind in CACHE_DEGRADATION_FIELDS}

    return {
        "source": "shadow",       # 证据来源（relay 只写 shadow 面，绝不来自看板输入）
        "last_trip": _evidence(shadow.get("lastTripEvidence")),
        "last_evidence": _evidence(shadow.get("lastEvidence")),
    }


def _breaker_pairs(raw: dict, now: float) -> dict:
    """v5 快照 pairs → 契约面 {incident_active,probation_active,rejected,samples,capable}。

    capable/probation_active 用 ms 时间戳对 now 现算（旧档里的 probationUntil 可能已过期，
    不能照抄写入时的瞬时判定）；异常 = incident_active ∨ probation_active。
    `cache_degradation` 是并列的**只读证据面**（shadow.lastTripEvidence/lastEvidence），
    绝不参与上面任何一个布尔量，也不进入 gate/电路判据（见 `_cache_degradation`）。
    """
    pairs: dict = {}
    raw_pairs = raw.get("pairs") if isinstance(raw, dict) else None
    if not isinstance(raw_pairs, dict):
        return pairs
    for name in sorted(raw_pairs):
        pair = raw_pairs.get(name)
        if not isinstance(pair, dict):
            continue
        model = str(name).strip()
        if not model:
            continue
        capable_until = _num(pair.get("capableUntil"))
        probation_until = _num(pair.get("probationUntil"))
        rejected = _num(pair.get("rejected"))
        samples = _num(pair.get("samples"))
        pairs[model] = {
            "incident_active": pair.get("incidentActive") is True,
            "probation_active": bool(probation_until is not None
                                    and probation_until / 1000.0 > now),
            "rejected": int(rejected) if rejected is not None else 0,
            "samples": int(samples) if samples is not None else 0,
            "capable": bool(capable_until is not None and capable_until / 1000.0 > now),
            "cache_degradation": _cache_degradation(pair),
        }
    return pairs


def _breaker_carrier(path: Path, now: float, errors: list) -> dict:
    """单个 carrier 快照 → 契约面；不可读/帧不可解析/龄期 >24h → stale=true。

    陈旧不是监控故障（不 exit 2）：它只把该 carrier 从自动换路面剔除，绝不拿旧读数
    当现况，也绝不因为旧档 incidentActive=false 就声称健康。
    """
    data, status = load_json_status(path)
    written_ms = _num(data.get("writtenAt")) if status == "ok" else None
    written_ts = (written_ms / 1000.0) if written_ms is not None else None
    age = (now - written_ts) if written_ts is not None else None
    if status != "ok":
        errors.append({"source": str(path), "error": status})
    elif written_ts is None:
        errors.append({"source": str(path), "error": "writtenAt_unparsable"})
    stale = (age is None or age > CACHE_EVIDENCE_TTL_S or age < -CACHE_CLOCK_SKEW_S)
    bypass_until = _num(data.get("bypassUntil")) if isinstance(data, dict) else None
    return {
        "written_at": _iso(written_ts) if written_ts is not None else None,
        "stale": bool(stale),
        "disabled": (data.get("disabled") is True) if isinstance(data, dict) else False,
        "bypass_active": bool(bypass_until is not None and bypass_until / 1000.0 > now),
        "pairs": _breaker_pairs(data, now),
    }


CACHE_PYTHON_EVIDENCE_STATES = ("incident", "chronic")


def _cache_python_view(path: Path) -> dict:
    """Python 分析器 summary → {state, window, source, observed_at, incidents}。

    state ∈ ok|incident|chronic|unknown（**读不清/输入过期/无分组 → unknown**：不是 0，
    也不是 healthy）。只有 firing incident / chronic 才是慢层换路的附加证据。

    `incidents` 保留**每组的 provider/model/state + 观测时刻**：双算法分工里 Python 分析
    器管慢性退化，v5 管逐链绝对崩塌；把分组压成单一 state 会让「已 firing 的 chronic/
    incident 但未触发 v5」在慢层完全消失。身份只取 summary 自带字段（不伪造 ID），时间
    取 alert 的 last_seen，缺失则退回 summary 的 generated_at（拿不到就 None）。
    """
    view = {"state": "unknown", "window": None, "source": str(path),
            "observed_at": None, "incidents": []}
    data, status = load_json_status(path)
    if status != "ok":
        return view
    source = data.get("source") if isinstance(data.get("source"), dict) else {}
    if source.get("stale") is True:
        # 分析器自己的输入窗过期：读数不能当现况（§4.6「source 未 stale」）
        return view
    generated_ts = _observed_ts(data.get("generated_at"))
    if generated_ts is not None:
        view["observed_at"] = _iso(generated_ts)
    groups = data.get("groups") if isinstance(data.get("groups"), list) else []
    alerts = data.get("alerts") if isinstance(data.get("alerts"), list) else []
    group_states = {str(g.get("status") or "").strip().lower()
                    for g in groups if isinstance(g, dict)}
    group_states.discard("")
    firing_kinds = {str(a.get("kind") or "").strip().lower()
                    for a in alerts
                    if isinstance(a, dict)
                    and str(a.get("state") or "").strip().lower() == "firing"}

    incidents: dict = {}

    def _add(provider, model, state: str, window, observed_ts) -> None:
        prov = provider.strip() if isinstance(provider, str) else ""
        name = model.strip() if isinstance(model, str) else ""
        if not prov or not name:
            return  # 无身份的分组不得进结构化面（不伪造 ID）
        key = (prov, name, state)
        if key in incidents:
            return
        stamp = observed_ts if observed_ts is not None else generated_ts
        incidents[key] = {
            "provider": prov,
            "model": name,
            "state": state,
            "window": window,
            "observed_at": _iso(stamp) if stamp is not None else None,
            "evidence_ref": f"cache-python:{prov}/{name}:{state}",
        }

    for alert in alerts:
        if not isinstance(alert, dict):
            continue
        if str(alert.get("state") or "").strip().lower() != "firing":
            continue
        kind = str(alert.get("kind") or "").strip().lower()
        if kind not in CACHE_PYTHON_EVIDENCE_STATES:
            continue
        _add(alert.get("provider"), alert.get("model"), kind,
             alert.get("window") if isinstance(alert.get("window"), str) else None,
             _observed_ts(alert.get("last_seen")))
    for group in groups:
        if not isinstance(group, dict):
            continue
        gstate = str(group.get("status") or "").strip().lower()
        if gstate not in CACHE_PYTHON_EVIDENCE_STATES:
            continue
        _add(group.get("provider"), group.get("model"), gstate, None, generated_ts)
    view["incidents"] = [incidents[key] for key in sorted(incidents)]

    if "incident" in group_states or "incident" in firing_kinds:
        view.update({"state": "incident", "window": "2h"})
        return view
    if "chronic" in group_states or "chronic" in firing_kinds:
        view.update({"state": "chronic", "window": "7d"})
        return view
    if group_states and group_states <= {"healthy"}:
        view.update({"state": "ok", "window": None})
        return view
    return view  # 无分组 / 只有 low|unknown|stale：证据不足，不当正常


def read_cache_evidence(breaker_dir: Path | None = None, summary_path: Path | None = None,
                        now: float | None = None) -> dict:
    """本地缓存证据（v5 断路快照 + Python 分析器 summary）→ 统一缓存面（纯本地/零网络）。

    返回 `{generated_at, stale, carriers, python, errors}`：
    - carriers：`{<carrier>: {written_at, stale, disabled, bypass_active, pairs}}`；
      pairs = `{<model>: {incident_active, probation_active, rejected, samples, capable}}`；
      龄期 >24h / 帧不可解析 / JSON 损坏 → 该 carrier `stale=true`（不参与自动换路）。
    - python：`{state: ok|incident|chronic|unknown, window, source}`。
    - 顶层 `stale`：没有任何新鲜 carrier 证据时为 true（缺证据 ≠ 健康）。
    - errors：读不动的源（诊断用；陈旧/缺失不是监控故障，不进 alerts）。
    """
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    default_dir, default_summary = _default_cache_paths()
    bdir = Path(breaker_dir).expanduser() if breaker_dir is not None else default_dir
    spath = Path(summary_path).expanduser() if summary_path is not None else default_summary
    carriers: dict = {}
    errors: list[dict] = []
    try:
        files = sorted(bdir.glob(CACHE_BREAKER_GLOB)) if bdir.is_dir() else []
    except OSError as exc:
        files = []
        errors.append({"source": str(bdir), "error": "{0}: {1}".format(
            type(exc).__name__, exc)})
    prefix, suffix = "cache-breaker-", ".json"
    for path in files:
        carrier = path.name[len(prefix):-len(suffix)].strip()
        if not carrier:
            continue
        carriers[carrier] = _breaker_carrier(path, now_ts, errors)
    python_view = _cache_python_view(spath)
    fresh = [c for c in carriers.values() if not c.get("stale")]
    return {
        "generated_at": _iso(now_ts),
        "stale": not fresh,
        "carriers": carriers,
        "python": python_view,
        "errors": errors,
    }


def cache_evidence_summary(evidence: dict) -> dict:
    """packet.cache_evidence：只出计数与 python 状态（不外泄 carrier/model/channel 明细）。

    `degradation` = 有 shadow 判定证据（lastTripEvidence 或 lastEvidence）的 pair 数：
    它回答「有多少 pair 拿到了可解释的窗口证据」，**不是**熔断/健康结论——`abnormal`
    仍只数 incident/probation（闩锁态），两者口径互不替代。
    """
    carriers = evidence.get("carriers") if isinstance(evidence, dict) else None
    carriers = carriers if isinstance(carriers, dict) else {}
    abnormal = stale = degradation = 0
    for entry in carriers.values():
        if not isinstance(entry, dict):
            continue
        if entry.get("stale"):
            stale += 1
            continue
        pairs = entry.get("pairs") if isinstance(entry.get("pairs"), dict) else {}
        if any(isinstance(p, dict) and (p.get("incident_active") or p.get("probation_active"))
               for p in pairs.values()):
            abnormal += 1
        for pair in pairs.values():
            evidence_face = (pair.get("cache_degradation")
                             if isinstance(pair, dict) else None)
            if not isinstance(evidence_face, dict):
                continue
            if evidence_face.get("last_trip") is not None \
                    or evidence_face.get("last_evidence") is not None:
                degradation += 1
    python_view = evidence.get("python") if isinstance(evidence, dict) else None
    state = (python_view or {}).get("state") if isinstance(python_view, dict) else None
    state = state if state in CACHE_PYTHON_STATES else "unknown"
    return {"carriers": len(carriers), "abnormal": abnormal, "stale": stale,
            "degradation": degradation,
            "python": state, "source": "local"}


def estimate_usd(event: dict, station_costs: dict, station_id: str | None) -> float | None:
    """route_event 估算费用（USD）：真实 usage × 该站配置锚价（五分区全算）。

    计算走**共享分区实现** `billing_adapter.partition_cost_usd`（与账单/可比性同一套）：
    uncached/read/write5m/write1h/output 五个分区各自计价，
    C = Σ tokens × micros / 1e12。硬约束（缺证据不猜）：
    · 分区语义取 `evidence_ref.usage_protocol`（routing 行恒 anthropic：`in` 不含 cache，
      所以不再二次减 cache 分区；缺协议按 openai 解释，与 adapter 默认一致）；
    · **零量分区不需要价**：usage 里没有 cache_write_1h 时，价目缺该档不算 unknown
      （旧实现要求四档全有，把全体只读请求都判成缺价 → 站级 estimated 恒 null）；
    · 被使用分区缺价 / token 非法（负数、小数、非数字）/ 计数不守恒 → None（unknown，
      绝不拿 0 冒充，也绝不按输入价代输出价）；
    · 价目按站取（同名模型跨站不混价；站内歧义见 `_station_cost_index`），模型键既认
      canonical 也认回退表登记的 wire 别名；未登记 wire（`zzz/xxx`）保持 unknown。
    全零 usage（真实发生过但没有任何 token）→ 0.0（不是 unknown：那是真的零用量）。
    """
    model = event.get("model")
    table = (station_costs or {}).get(str(station_id)) or {}
    cost = table.get(str(model)) if model is not None else None
    usage = event.get("usage")
    if not isinstance(cost, dict) or not isinstance(usage, dict) or not usage:
        return None
    if all(usage.get(key) is None for key in USAGE_PARTITION_KEYS):
        # 全部 token 分区缺失 = **没有用量证据**（失败/取消行）：unknown，绝不按 0 计。
        # 显式的 0（真实发生过但零 token）不在此列，见下。
        return None
    prices = {
        "input_price_micros": cost.get("input"),
        "output_price_micros": cost.get("output"),
        "cache_read_price_micros": cost.get("cache_read"),
        "cache_write_price_micros": cost.get("cache_write"),
        # models.yml 不登记 1h 缓存写档：只有 usage 真的用到该分区时才算缺价（unknown）
        "cache_write_1h_price_micros": cost.get("cache_write_1h"),
    }
    protocol = usage_protocol_of(event)
    try:
        if protocol is None:
            return billing_adapter.partition_cost_usd(usage, prices)
        return billing_adapter.partition_cost_usd(usage, prices, protocol=protocol)
    except ValueError:
        # 未知协议 = 分区语义不可证：不按默认协议猜（那会把分区算反）
        return None


def usage_protocol_of(event: dict) -> str | None:
    """事件分区语义：`evidence_ref.usage_protocol` → 顶层同义键 → None（= adapter 默认）。

    只返回 `billing_adapter.PROTOCOLS` 已知的值；未知/缺失返回 None，由调用方**不传**
    protocol（交给 `partition_cost_usd` 的默认，与 `billing_adapter._protocol_of` 同口径：
    normalizer 写 evidence_ref，旧行可能只有顶层键）。绝不在这里复制一份默认值。
    """
    ref = event.get("evidence_ref") if isinstance(event, dict) else None
    protocol = ref.get("usage_protocol") if isinstance(ref, dict) else None
    if not isinstance(protocol, str) or not protocol.strip():
        protocol = event.get("usage_protocol") if isinstance(event, dict) else None
    text = protocol.strip().lower() if isinstance(protocol, str) else ""
    return text if text in billing_adapter.PROTOCOLS else None


def reserve_route_events(state_dir: Path, events: list[dict], station_costs: dict,
                         *, ledger=None, limit_usd: float | None = None,
                         warn_usd: float | None = None,
                         day: str | None = None,
                         subscription: dict | None = None,
                         free_stations: set | list | tuple | None = None,
                         no_bill_stations: set | list | tuple | None = None) -> dict:
    """route_event 的**有效估算** → 北京日 `route_reservation`（§2.4 真实负载预算门）。

    自动付费上限管的是「真实负载」：只结算 charge_event 时，账单没到之前日内的大量真实
    请求完全不占额度。这里用与卡片估算同口径的价（真实 usage × 该站锚价，`estimate_usd`）
    给每条 route_event 落一笔预留，**一次批处理**（`BudgetLedger.reserve_many`：一次 flock
    + 一次整档 `_load` + 一次写）：

    - 逐条 `reserve()` 每次都整档解析账本（12k 行 ≈ 40ms/条），18k 事件 backlog 会烧十几
      分钟墙钟并拖垮 60s 调度 tick——这正是本函数改成批处理的唯一原因，语义不变。
    - 幂等键 = `request_id`（缺失回退 `event_id`）+ 站 + 模型 + 北京日（record_id 由账本
      派生，批内重复/账本已有都按 duplicate 计数、零追加）。
    - **北京日归属按 `event.occurred_at`**（每条 item 自带 `ts`，账本内部按该时刻归日）：
      00:00 之后才入账的昨晚事件写在昨天，绝不误占今天额度。
    - 缺 usage/缺该站锚价 = unknown：既不估算也**不写 0**，计数进 `unpriced`；金额为 0
      （免费/零 token）不写预留。批处理返回的 `invalid`（金额非法/条目非 dict）单独外显，
      不静默丢。
    - **完整性只由当前北京日的未知付费用量决定**（`day` 给定时）：事件视图是 24h 窗，
      昨天（跨零点后）的未知价事件不该把今天的预算视图标成不完整——那会让价格优化在
      跨日之后仍被永久降级。分桶：
        `unpriced`            当前北京日 + 非订阅/非免费面的未知价（阻塞完整性）
        `unpriced_other_day`  非当前北京日（不阻塞今天）
        `unpriced_subscription` 当前北京日但生成物 routes.json 明确 `subscription: true`
        `unpriced_free`       当前北京日但回退表显式声明 `stations.<sid>.free is True`
      订阅/免费面判定**只认显式声明**（生成物 subscription 位、回退表 free 位），绝不从
      「价目缺失/为 0」反推免费。
    - **不做上限判定**：ingest 记的是已发生的真实负载，超限也如实入账（否则 `total` 卡在
      限额下方、`exhausted` 假阴性）。上限只在选路侧（`reserve_if_affordable`）。
    - 站归属用 `event_station_id`（route 无站字段时回退 provider=carrier uid）。
    返回 `{reserved, existing, unpriced, unpriced_other_day, unpriced_subscription,
    unpriced_free, unkeyed, unpriced_samples, invalid, invalid_samples, error, state}`；
    `state` = 追加后的预算视图（账本注入时钟当天，与 `state()` 同口径，调用方可直接复用，
    省掉一次全量读）。
    """
    ledger = ledger if ledger is not None \
        else billing_budget.BudgetLedger(state_dir=state_dir)
    current_day = str(day) if isinstance(day, str) and day else None
    subs = subscription if isinstance(subscription, dict) else {}
    free = {str(s) for s in (free_stations or ()) if str(s)}
    # 不计入预算的站：显式政策声明（回退表 `stations.<sid>.no_bill: true`），不是从缺价反推免费。
    # 命中即整条不写预留（历史行保留，只停止新增虚高估算）。
    no_bill = {str(s) for s in (no_bill_stations or ()) if str(s)}
    out: dict = {"reserved": 0, "existing": 0, "unpriced": 0, "unpriced_other_day": 0,
                 "unpriced_subscription": 0, "unpriced_free": 0, "no_bill": 0,
                 "unkeyed": 0, "unpriced_samples": [], "invalid": 0,
                 "request_owned": 0,
                 "invalid_samples": [], "error": None, "state": None}
    items: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "route_event":
            continue
        station = event_station_id(event)
        provider = event.get("provider_id") or station
        model = event.get("model")
        request_id = event.get("request_id")
        action_id = request_id if isinstance(request_id, str) and request_id.strip() \
            else event.get("event_id")
        ts = _parse_iso(event.get("occurred_at"))
        if (not isinstance(action_id, str) or not action_id.strip() or not station
                or not provider or not model or ts is None):
            # 缺请求身份/时刻 = 无法幂等归日：不记账（外显），绝不让每轮重放涨账
            out["unkeyed"] += 1
            continue
        if str(station) in no_bill or str(provider) in no_bill:
            out["no_bill"] += 1
            continue
        amount = estimate_usd(event, station_costs, station)
        if amount is None:
            event_day = billing_budget.beijing_day(ts)
            if current_day is not None and event_day != current_day:
                out["unpriced_other_day"] += 1
                continue
            if str(model) in (subs.get(str(station)) or set()):
                out["unpriced_subscription"] += 1
                continue
            if str(provider) in free or str(station) in free:
                out["unpriced_free"] += 1
                continue
            out["unpriced"] += 1
            if len(out["unpriced_samples"]) < 5:
                out["unpriced_samples"].append({
                    "event_id": event.get("event_id"), "station_id": station,
                    "model": model})
            continue
        if amount <= 0:
            continue
        items.append({"action_id": action_id.strip(), "station_id": station,
                      "provider_id": provider, "model": model,
                      "estimated_usd": amount, "ts": ts})
    # 已准入流量绝不二次预留（请求 seam 的 `request_reservation` 与慢层 ingest 记同一
    # 笔请求会双计 → 10 USD 闸提前误拒）。去重本体在
    # `billing_autopilot.dedupe_request_reservations`（账本助手 `existing_request_ids`
    # 优先，口径 = **请求身份足迹**：请求预留/取消/事故的 request_uuid 及其结算
    # request_id；**动作预留 action_id 不参与 ingest 预过滤**——普通 action-kind 重放
    # 照旧流进 `reserve_many` 由其 record_id 幂等计 `existing`）。
    if items:
        from ..billing_autopilot import dedupe_request_reservations
        deduped = dedupe_request_reservations(ledger, items)
        out["request_owned"] = int(deduped.get("skipped") or 0)
        items = deduped["items"]
    res = ledger.reserve_many(
        items,
        limit_usd=billing_budget.DEFAULT_LIMIT_USD if limit_usd is None else limit_usd,
        warn_usd=billing_budget.DEFAULT_WARN_USD if warn_usd is None else warn_usd)
    out["reserved"] = int(res.get("appended") or 0)
    out["existing"] = int(res.get("duplicate") or 0)
    out["invalid"] = int(res.get("invalid") or 0)
    out["invalid_samples"] = list(res.get("invalid_items") or [])[:5]
    out["state"] = res.get("state") if isinstance(res.get("state"), dict) else None
    return out


def charge_settlement_identity(event: dict) -> dict:
    """charge_event → 结算身份三件套 `{charge_identity, request_id, identity, source}`。

    折合键必须是「同一笔账单」，不是「同一版金额」：`event_id` = 内容身份 + 金额标签，
    金额被更正就会换 id；拿它当结算身份等于把一次更正算成两笔钱。

    来源优先级（与 `billing_events._charge_identity` 的写者口径同序，不另立形态）：
      ① `charge.identity`（写者派生的内容身份，**不含金额**）——首选，也是预算账本的
         `charge_identity=` 参数（同身份多金额版本取最大值折叠）；
      ② 顶层 `request_id`（站方物理请求 id）：仅在写者没给内容身份时兜底；控制台序号
         形态（`station:charge:<序号>`）不算身份（`billing_budget.ordinal_charge_id`）；
      ③ `event_id` 兜底 → `source="event_id"`，调用方据此把「金额版本化身份」外显，
         绝不静默当成与内容身份等价。
    """
    out = {"charge_identity": None, "request_id": None,
           "identity": None, "source": "missing"}
    if not isinstance(event, dict):
        return out
    charge = event.get("charge") if isinstance(event.get("charge"), dict) else {}
    for holder, key, field in ((charge, "identity", "charge_identity"),
                               (event, "request_id", "request_id")):
        value = holder.get(key)
        if isinstance(value, str) and value.strip():
            out[field] = value.strip()
    if out["charge_identity"] is not None:
        out["identity"], out["source"] = out["charge_identity"], "charge.identity"
    elif out["request_id"] is not None and not billing_budget.ordinal_charge_id(
            out["request_id"]):
        out["identity"], out["source"] = out["request_id"], "request_id"
    else:
        value = event.get("event_id")
        if isinstance(value, str) and value.strip():
            out["identity"], out["source"] = value.strip(), "event_id"
    return out


def settle_charge_events(state_dir: Path, events: list[dict], *,
                         ledger=None) -> dict:
    """charge_event 实付 → 北京日 `route_settlement`（幂等预筛，只对新/改账行写一次）。

    逐条 `settle()` 每次都要整档 `_load()`（12k 行 ≈ 39ms/条 + flock/open）：24h 视图每
    tick 重放会把十几秒墙钟烧在同一条账上。这里先**一次** `records()` 读出已有结算身份，
    只对账本里没有的 `(请求身份, 站, 金额)` 调 `settle()`：

    - **折合身份取内容身份**（`charge_settlement_identity`：`charge.identity` 首选 →
      非序号的顶层 `request_id` → 回退 `event_id`）。`settle()` 同时收到
      `charge_identity=`（账本按它折叠金额版本取最大）与 `request_id=`；带金额标签的
      `event_id` 兜底时计入 `amount_versioned`，让「同一笔账因金额更正被落成两条」外显。
    - **预筛键 = (折合身份, 站, 金额)**，与账本 `_stable_settlement_identity` 同口径且
      **不含金额标签/北京日**：`record_id` 的身份是 `(站, 金额, 事件日, 身份)`，同一笔
      账单换个写入日重放仍落在同一条记录上。预筛若按写入日/账行 `day` 分桶，一条日归属
      曾经写错的旧行会让预筛不命中 → `settle` 再按正确事件日追加一条，同一笔账在两个
      北京日各算一次。去掉 day 只是收紧预筛，最终去重仍是 `settle`。
    - **日归属只认 `event.occurred_at`**：显式 `occurred_at=` 传给 `settle`（事件自身的
      时刻决定 day/ts），账本时钟只作兼容兜底；迟到的昨日账单仍记昨日，缺时刻 → `unkeyed`
      不落账（无法定日就无法幂等归日），非法时刻由 `settle` 抛 ValueError → 本轮停止。
    - **写面用注入的那个账本**：预筛与写入必须是同一份账本（root/lock 都一致），否则
      按 `state_dir` 另建一个实例会把记录写进另一本账（预筛永远不命中 = 每 tick 重写）。
    返回 `{settled, existing, unkeyed, amount_versioned, error}`；账本读失败照常上抛
    OSError（调用方按预算面故障 P1 处理）。
    """
    ledger = ledger if ledger is not None \
        else billing_budget.BudgetLedger(state_dir=state_dir)
    known: set[tuple[str, str, float]] = set()
    for record in ledger.records():
        if not isinstance(record, dict) \
                or record.get("kind") != billing_budget.KIND_SETTLEMENT:
            continue
        amount = _num(record.get("settled_usd"))
        # 折合身份口径与账本一致（`_stable_settlement_identity`：内容身份 > 预留 > 请求 id，
        # 序号不算身份）——预筛键**不含金额标签**，否则同一笔账的每个金额版本都会重写一遍。
        known.add((str(billing_budget._stable_settlement_identity(record) or ""),
                   str(record.get("station_id")),
                   round(float(amount or 0.0), 6)))
    out: dict = {"settled": 0, "existing": 0, "unkeyed": 0,
                 "amount_versioned": 0, "error": None}
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "charge_event":
            continue
        amount = _num(event.get("settled_usd"))
        station = event_station_id(event)
        if amount is None or not station:
            continue          # 失败台账行（无实付）不是零付款，也不是结算
        identity = charge_settlement_identity(event)
        occurred_at = event.get("occurred_at")
        if identity["identity"] is None or _parse_iso(occurred_at) is None:
            out["unkeyed"] += 1
            continue
        key = (identity["identity"], str(station), round(float(amount), 6))
        if key in known:
            out["existing"] += 1
            continue
        try:
            ledger.settle(
                station_id=station, settled_usd=amount,
                charge_identity=identity["charge_identity"],
                # 回退到 event_id 时必须把它当 request_id 传下去：账本靠它幂等
                # （不传 = 每 tick 都按匿名结算追加一行，重放直接双计）。
                request_id=identity["request_id"] if identity["request_id"] is not None
                else (identity["identity"] if identity["source"] == "event_id" else None),
                occurred_at=occurred_at)
        except Exception as exc:  # noqa: BLE001 — 账本写失败=预算面故障，本轮停止
            out["error"] = f"{type(exc).__name__}: {exc}"
            break
        known.add(key)
        out["settled"] += 1
        if identity["source"] == "event_id":
            out["amount_versioned"] += 1
    return out


def finalize_route_budget(state: dict | None, *, reservations: dict | None = None,
                          settlements: dict | None = None,
                          ledger_path: Path | None = None) -> dict:
    """`BudgetLedger` 视图 → 完成包/决策面消费的**唯一**形态（§1.4/§2.4 诚实性收口）。

    账本视图只回答「这个北京日的已知花费是多少」；本函数补上「这份总额有多可信」，并把
    结论折成决策面可执行的键（`incomplete` / `estimated_complete`）：

    - 缺证据：有真实请求**估不出来**（`unpriced`/`unkeyed`/`invalid` 预留、
      `unkeyed` 结算）、账本有坏行、账本**写面**失败（本轮账单/预留没落账）、或旧账里有
      **无法证明身份**的结算行（`reconciliation.estimated_complete=False`：控制台序号
      账单 id 既不能去重也不能证明归属）→ 总额只是**下界**。
    - 决策面据 `estimated_complete=false` 把价格优化降为提案；执行层
      `reserve_if_affordable` 另有同口径硬拒（`ledger_incomplete` /
      `settlement_unresolved`）。两处结论必须一致，否则「决策放行 → 执行拒绝」每轮白产
      一个动作，而账本看起来还很健康。
    - `error` 原样外显（绝不吞成健康读数）；`route_budget_unpriced`(P3 缺证据) 只外显，
      写面失败/身份不可证 = 自动付费被拒的真实原因，必须进告警面（P1）并标 degraded。
    - `ledger_path` 仅用于 `evidence_ref`（不读盘不写盘）。

    返回 `{view, alerts, degraded, incomplete}`：`view` 是放进 context/packet 的 dict，
    `alerts` 是完整告警对象（调用方只 extend），`degraded` 表示「监控面有故障」。
    """
    view = dict(state) if isinstance(state, dict) else {
        "source": "missing", "total_usd": None, "warn": False, "exhausted": False}
    resv = reservations if isinstance(reservations, dict) else {}
    settle = settlements if isinstance(settlements, dict) else {}
    view["settled_rows"] = int(settle.get("settled") or 0)
    view["settlements"] = dict(settle)
    # `state` 是同一个预算视图对象本身：放进 view 会自引用（JSON 序列化即 circular）
    # ——对外只保留计数面（reserved/existing/unpriced/unkeyed/invalid/samples/error）。
    view["reservations"] = {key: value for key, value in resv.items() if key != "state"}
    reconciliation = view.get("reconciliation")
    reconciliation = dict(reconciliation) if isinstance(reconciliation, dict) else {}
    view["reconciliation"] = reconciliation
    # 序号账单 id 没有内容身份 = 总额构成不可证明（与账本 `settlement_unresolved` 同源）。
    identities_unproven = reconciliation.get("estimated_complete") is False
    error = resv.get("error") or settle.get("error")
    line_errors = view.get("line_errors")
    line_errors = line_errors if isinstance(line_errors, int) else 0
    lacking = bool(resv.get("unpriced") or resv.get("unkeyed") or resv.get("invalid")
                   or settle.get("unkeyed"))
    incomplete = bool(lacking or line_errors > 0 or error or identities_unproven)
    view["incomplete"] = incomplete
    view["estimated_complete"] = not incomplete
    if error:
        view["error"] = str(error)
    ref = f"state:{ledger_path}" if ledger_path is not None else "state:route_budget"
    alerts: list[dict] = []
    if lacking:
        # 缺证据不造假数：为无法估价的真实请求单独外显（不阻塞保护逻辑，也不改 status）
        alerts.append({
            "kind": "alert", "key": "route_budget_unpriced", "severity": "P3",
            "scope": "budget", "reason": "route_budget_unpriced", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": False,
            "msg": (f"北京日预算有 {resv.get('unpriced', 0)} 条真实请求缺 usage/"
                    f"锚价、{resv.get('unkeyed', 0)} 条预留缺请求身份/时刻、"
                    f"{resv.get('invalid', 0)} 条预留金额非法、"
                    f"{settle.get('unkeyed', 0)} 条账单缺请求身份/时刻："
                    "这些请求不按 0 计（预算视图 incomplete）。"
                    f"另有 {resv.get('unpriced_other_day', 0)} 条非当前北京日、"
                    f"{resv.get('unpriced_subscription', 0)} 条订阅面、"
                    f"{resv.get('unpriced_free', 0)} 条免费面的未知价请求"
                    "（不阻塞今日完整性）"),
        })
    if line_errors > 0:
        # 坏行 = 总额只是下界（与预算 owner 的 `ledger_incomplete` 同语义）：监控故障，
        # 绝不静默当成「完整读数」——那会把 10 USD 硬上限算小、把下界当余额。
        alerts.append({
            "kind": "alert", "key": "route_budget_incomplete", "severity": "P1",
            "scope": "budget", "reason": "route_budget_incomplete", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": False,
            "msg": (f"北京日路由预算账本有 {line_errors} 行无法解析：总额只是下界"
                    "（价格优化只提案；修复/轮转账本后自动恢复）"),
        })
    if error:
        # 写面失败：本轮有账单/预留没进账本，`total_usd` 由「完整读数」降级为下界。
        # 静默吞掉会让下一次价格优化按虚低的总额放行（金额面 fail-open）。
        alerts.append({
            "kind": "alert", "key": "route_budget_write_failed", "severity": "P1",
            "scope": "budget", "reason": "route_budget_write_failed", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": False,
            "msg": (f"北京日路由预算写面失败（本条之后的事件本轮未入账，总额只是下界）："
                    f"{error}"),
        })
    if identities_unproven:
        # 身份不可证不是坏行，但也绝不是「完整额」：付费预留会被账本以
        # `settlement_unresolved` 拒绝，先把原因摆出来，别让人从拒绝码反推。
        alerts.append({
            "kind": "alert", "key": "route_budget_settlement_unproven", "severity": "P1",
            "scope": "budget", "reason": "route_budget_settlement_unproven", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": True,
            "msg": (f"北京日路由预算有 {reconciliation.get('unsafe_identities')} 条账单用"
                    "控制台序号 id（无法证明身份/无法去重）：付费预留会以 "
                    "settlement_unresolved 拒绝，直到离线更正把它们绑到稳定身份"),
        })
    return {"view": view, "alerts": alerts,
            "degraded": bool(error or identities_unproven or line_errors > 0),
            "incomplete": incomplete}


def _evidence_ref(event: dict) -> str | None:
    ref = event.get("evidence_ref")
    if isinstance(ref, dict):
        file = ref.get("file")
        line = ref.get("line")
        if file:
            return f"{file}:{line}" if line is not None else str(file)
        return None
    return ref if isinstance(ref, str) else None


def event_station_id(event: dict) -> str | None:
    """事件站归属：charge 用 station_id；route 无站字段 → provider（=carrier uid）兜底。"""
    if not isinstance(event, dict):
        return None
    sid = event.get("station_id")
    if isinstance(sid, str) and sid:
        return sid
    if event.get("source") == "route_event":
        provider = event.get("provider_id")
        if isinstance(provider, str) and provider:
            return provider
    return None


def dedupe_events(events: list[dict]) -> list[dict]:
    """按 event_id 去重（重复行/重放窗口交集不得在卡片/封顶/画像里双计）。"""
    seen: set[str] = set()
    out: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict):
            continue
        eid = event.get("event_id")
        if isinstance(eid, str) and eid:
            if eid in seen:
                continue
            seen.add(eid)
        out.append(event)
    return out


def station_event_counts(events: list[dict]) -> dict:
    """站级事件计数：{station_id: {route_requests, charge_rows}}（两个视图各计其数，绝不相加）。"""
    out: dict = {}
    for event in events or []:
        if not isinstance(event, dict):
            continue
        source = event.get("source")
        if source not in ("route_event", "charge_event"):
            continue
        sid = event_station_id(event)
        if not sid:
            continue
        row = out.setdefault(sid, {"route_requests": 0, "charge_rows": 0})
        if source == "route_event":
            row["route_requests"] += 1
        else:
            row["charge_rows"] += 1
    return out


BEIJING_UTC_OFFSET_S = 8 * 3600  # 北京时区固定偏移（UTC+8，无夏令时）


def beijing_day(now: float) -> tuple[str, float]:
    """本轮北京日界 → `(日期 "YYYY-MM-DD", 当日 00:00 的 epoch 秒)`。

    日界口径唯一真源是 `cache_hit_rate.beijing_day_start_utc`（与 `provider_status.today_usd`
    / relay usage 同日界）；日期标签由该日界瞬间按同一固定偏移格式化，不另写一套时区推算。
    """
    start = cache_analyzer.beijing_day_start_utc(
        datetime.datetime.fromtimestamp(float(now), datetime.timezone.utc))
    stamp = start.timestamp()
    day = datetime.datetime.fromtimestamp(
        stamp + BEIJING_UTC_OFFSET_S, datetime.timezone.utc).strftime("%Y-%m-%d")
    return day, stamp
