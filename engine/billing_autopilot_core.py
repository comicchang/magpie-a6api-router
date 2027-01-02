#!/usr/bin/env python3
"""billing_autopilot — BILLGUARD L1/L2/L3 自动执行面（计划、执行、回退、记账）。

决策面在 billing_guard.gate()；本模块不产新判据、不新增 HTTP 调用面。
- plan_l1：gate 输出 → L1 动作；其余 kind 原样进 journal 待人工（requires_human_confirm）。
- execute_l1：预算闸（同模型 ≤1 次/日、全局 ≤3 次/日）+ 幂等 + apply 前 pins_before 记账。
- plan_layers：固定层序 L0 观察 → L1 池 → L2 同模型异站 → L3 异模型 → L4 精确电路 →
  L5 拒绝；同一路由每 tick 只选一个最低可行层，足证紧急先换路、最后才熔断。
- 未知证据（价格/余额/质量/绑定/承载）只提案或 deferred，绝不自动选中。
台账 append-only jsonl（actions.jsonl）；dry_run/skip 落同目录 actions-noise.jsonl。
"""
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

JOURNAL_PATH = resolve_cache_path("billing-guard", "actions.jsonl")
# 审计台账 append-only；每轮复算预算/冷却/退避只需要「最近」部分：
#   · Path 形态只读尾部 JOURNAL_TAIL_BYTES 字节（不每轮全量解析历史）
#   · 只关心 JOURNAL_LOOKBACK_S 内的行（7 天 = 计划 §1 的事件保留窗）
JOURNAL_TAIL_BYTES = 4 * 1024 * 1024
JOURNAL_LOOKBACK_S = 7 * 86_400
# 审计台账轮转阈值（§5）：超过 8MB 就把当前档改名成日档并移入系统废纸篓。
# 台账只收状态变更行（dry_run/skip 进噪声 ring），8MB ≫ 7 天回看窗，轮转不会吃掉
# 预算/冷却复算需要的近期行。
JOURNAL_ROTATE_BYTES = 8 * 1024 * 1024
# 删除一律走系统废纸篓（仓库红线：绝不 rm/rm -rf）；都不可用时保留日档在原目录。
TRASH_COMMANDS = ("/usr/bin/trash", "trash-put", "trashy", "gtrash")
# 非状态变更行：dry_run（零控制写）与 skip（幂等/预算/冷却/退避拒绝）不改变任何状态，
# 每 tick 都落审计台账只会把它刷成噪声 —— 只进同目录的轻量 ring 文件（保留最近 N 行）。
NOISE_ACTIONS = ("dry_run", "skip")
NOISE_RING_MAX = 200

# L1 下放面（自动执行）；其余 kind 一律原样进 journal 待人工
L1_KINDS = ("rebuild_pool", "disable_channel")
# pin 集合大小（用户 2026-11-14 裁定：pin 3–5 个优质渠道、平台在集合内按价选择）
PIN_TOPK = 4
# 出池态（§15.2 共识表定谳 B 语义）：
#   blacklist（integrity 判黑）/hold（unlisted 无审计报价）→ **出池**，不进候选；
#   quarantine 同 blacklist 类（身份判疑，出池）
#   downgrade（坍缩/劣贵降权）→ **不出池**，保留候选但排序沉底（allow 之后）
POOL_DENY_STATES = ("blacklist", "hold", "quarantine")
# 沉底态（保留候选、排 allow 之后；不影响「是否入池」，只影响次序）
SINK_STATES = ("downgrade",)



def _channel_id(v):
    """渠道 id 归一为 int（verdicts/行里的 channel 常是 str）；不可转 → None。"""
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _eff_key(entry) -> float:
    """eff 升序键：settled_micros（micro-USD/1M prompt）；缺失排最后（inf）。"""
    eff = ((entry or {}).get("evidence") or {}).get("settled_micros")
    try:
        return float(eff)
    except (TypeError, ValueError):
        return float("inf")


def pool_candidates(verdicts, model: str, topk: int = PIN_TOPK) -> list[int]:
    """该模型的 pin 候选集（B 语义：降权不出池）。

    组序：allow 按 eff 升序 topk → downgrade 沉底殿后 → 白名单末尾补位。
    出池只认 blacklist/hold/quarantine、跨模型判黑与短上下文渠道（白名单不豁免）。
    无候选 → []（NO_CANDIDATE，不下发动作）。
    """
    entries = (verdicts or {}).get("channels") or {}
    wl = set(whitelist_ids(verdicts))
    # 短上下文档渠道永不出池（2026-11-16）：A6API 不能按模型指定供应商，L1 自动腿
    # 若把它们留在候选里，平台 price_asc 就会把长请求路由到 260k 渠道，模型的 1M
    # 登记随之失真。白名单也不豁免——能力不足不是名单问题。
    banned = _ranker().short_context_excluded(model)
    blacklisted = set()
    for e in entries.values():
        if (e or {}).get("state") == "blacklist":
            cid = _channel_id((e or {}).get("channel"))
            if cid is not None:
                blacklisted.add(cid)
    allow, sunk = [], []
    seen = set()
    for e in entries.values():
        if not isinstance(e, dict) or str(e.get("model")) != model:
            continue
        cid = _channel_id(e.get("channel"))
        if cid is None or cid in seen or cid in banned:
            continue
        seen.add(cid)
        state = e.get("state")
        if (state in POOL_DENY_STATES or cid in blacklisted) and cid not in wl:
            continue  # 出池（blacklist/hold/quarantine/跨模型判黑）；白名单豁免
        if state == "allow":
            allow.append((_eff_key(e), cid))
        elif state in SINK_STATES:
            sunk.append((_eff_key(e), cid))  # 降权沉底：保留候选，殿后
        elif cid not in wl:
            continue  # watch 等非 allow 态：非白名单不进候选
        # 白名单非 allow/非 downgrade 态 → 留给 ③ 补位组（含判黑/hold 免疫）
    allow.sort()
    sunk.sort()
    included = {cid for _, cid in allow} | {cid for _, cid in sunk}
    pad = [cid for cid in sorted(wl) if cid not in included and cid not in banned]
    ranked = [cid for _, cid in allow] + [cid for _, cid in sunk] + pad
    return ranked[:max(1, int(topk))]


def _proposed_pins(verdicts, model: str, topk: int = PIN_TOPK) -> list[int]:
    """plan 层 pin 提案入口（= pool_candidates；排序单一来源在此）。"""
    return pool_candidates(verdicts, model, topk)


def whitelist_ids(verdicts) -> list[int]:
    """verdicts 白名单渠道（升序；白名单补位用）。"""
    out = set()
    for c in (((verdicts or {}).get("whitelist") or {}).get("channels") or []):
        cid = _channel_id(c)
        if cid is not None:
            out.add(cid)
    return sorted(out)


def _dedupe_rebuild(actions) -> dict:
    """rebuild_pool 按 model 合并（同模型多渠道触发 → 单次池重建），首条动作作模板。"""
    merged: dict[str, dict] = {}
    for a in actions or []:
        if not isinstance(a, dict) or a.get("kind") != "rebuild_pool":
            continue
        model = a.get("model")
        if model is None:
            continue
        model = str(model)
        slot = merged.get(model)
        if slot is None:
            slot = {"action": dict(a), "reasons": [], "evidence_refs": []}
            merged[model] = slot
        if a.get("reason") and a["reason"] not in slot["reasons"]:
            slot["reasons"].append(a["reason"])
        ref = a.get("evidence_ref")
        if ref and ref not in slot["evidence_refs"]:
            slot["evidence_refs"].append(ref)
    return merged


def plan_l1(verdicts, policy, now, topk: int = PIN_TOPK, context=None):
    """gate() 决策 → L1 计划（内部跑 gate，决策面单写者；不重复实现判据）。

    l1 只含 L1_KINDS，disable_channel 恒 requires_human_confirm；其余 kind 原样进
    deferred。空候选的 rebuild_pool 留在 deferred（NO_CANDIDATE），绝不重建成空池。
    """
    from . import billing_guard as bg  # 延迟导入：防 future 循环引用

    ctx = context if isinstance(context, dict) else {}
    gate_ctx = _gate_context(ctx, _fallback_data(ctx), policy)
    actions = list(bg.gate(verdicts, policy, now, gate_ctx))
    now = int(now or 0)
    l1: list[dict] = []
    deferred: list[dict] = []

    merged = _dedupe_rebuild(actions)
    # 状态驱动补全：gate 只在状态迁移帧发动作；plan_l1 可对任意帧重跑（幂等由
    # execute_l1 的 pins 比对负责），故对「当前仍处出池/降权态」的模型补齐
    # rebuild 提案（迁移帧已被 gate 覆盖的模型沿用 gate 的 reasons/evidence）。
    # 只认真出池/降权态（POOL_DENY_STATES + SINK_STATES）：watch 是保守观察态
    # （不出池、不降权），不触发池重建——否则低流量 watch 噪声带来持续 pin churn。
    rebuild_states = tuple(POOL_DENY_STATES) + tuple(SINK_STATES)
    for e in ((verdicts or {}).get("channels") or {}).values():
        if not isinstance(e, dict):
            continue
        state = str(e.get("state") or "allow")
        if state not in rebuild_states:
            continue
        model = str(e.get("model"))
        if model not in merged:
            merged[model] = {"reasons": ["state_{0}".format(state)],
                             "evidence_refs": ["{0}:{1}".format(model, e.get("channel"))]}
    for model in sorted(merged):
        slot = merged[model]
        pins = _proposed_pins(verdicts, model, topk)
        act = {
            "kind": "rebuild_pool",
            "action": "rebuild_pool",
            "model": model,
            "channel": None,
            "pins": pins,
            "reasons": slot["reasons"],
            "evidence_refs": slot["evidence_refs"],
            "frame": now,
            "topk": int(topk),
            "requires_human_confirm": False,
        }
        if pins:
            l1.append(act)
        else:
            act["requires_human_confirm"] = True
            act["note"] = "NO_CANDIDATE：无 allow 候选渠道，禁自动重建空池（人工复核）"
            deferred.append(act)

    for a in actions:
        if not isinstance(a, dict):
            continue
        kind = a.get("kind")
        if kind == "rebuild_pool":
            continue  # 已合并进 l1/deferred
        if kind == "disable_channel":
            row = dict(a)
            row["frame"] = now
            row["action"] = "disable_channel"
            row["requires_human_confirm"] = True
            row["note"] = ("站方 disable API 未接线（marketplace_disableable 可用但"
                           "禁用接口未实现）：本模块只记账，待人工在控制台执行")
            l1.append(row)
            continue
        row = dict(a)
        row["frame"] = now
        row["action"] = "journal_only"
        row["requires_human_confirm"] = True
        deferred.append(row)

    def _key(a):
        kind = a.get("kind")
        order = bg.ACTION_ORDER
        idx = order.index(kind) if kind in order else len(order)
        return (idx, str(a.get("model") or ""), str(a.get("channel") or ""))

    return {"l1": sorted(l1, key=_key), "deferred": sorted(deferred, key=_key)}


# plan_layers() 是 gate（判据单写者）之外唯一的**编排面**：把「某条路由有毛病」的
# 诊断映射成**一个最低可行层**的修复动作，并按 §3.4 预算 / §3.5 双桶升级记账。
# 它不产生新判据（诊断来自 gate 动作 + verdicts 出池/降权态），也不做任何控制面
# 写入（执行仍是 execute_l1/execute_switches 的活）。
#
# 上下文（context，全部可选、缺项按 unknown 处理，绝不猜）：
#   market: [{station_id|station, model, channel|channel_id, supplier,
#             input_price_micros, output_price_micros, cache_read_price_micros,
#             cache_write_price_micros, observed_at}]       # 本地市场快照（≤24h）
#   usage:  [route_event 包]                                # 最近 2h / ≤100 个完整请求
#   fallback: 回退表路径或 dict（v1/v2；缺省读仓库真源）
#   balance: {station_id: {balance_usd, imported_at}}       # ≤2h
#   denylist: {stations:[], suppliers:[], channels:[]}      # 硬排除（名单不豁免）
#   current_pins: {model: [channel_id]}                     # L1 幂等判定
#   capabilities: {"<station>/<provider>/<model>": {...}}   # 协议/工具/图片/上限/隐私
#   stability: {"<station>/<provider>"|station: 0..1}       # 同价稳定性降序
#   applied_switches / post_switch: 双桶观察面（见 observe_state）
#   cache: v5 快照（read_cache_evidence 产物：carriers/pairs/incident/probation）
#   cache_python_incidents: [{provider, model, state:incident|chronic, observed_at}]
#                            # Python 慢层 firing 身份（source=cache_hit_rate；只走 L2）
#   circuits: 慢层电路快照（circuits.json 只读）+ circuit_failures：发布退避
#   route_budget: BudgetLedger.state() 形状的北京日预算视图（可缺 = 无台账：
#                 {day, source, total_usd, limit_usd, warn_usd, warn, exhausted}
#                 ——缺/陈旧/预警都会把**自动价格优化**关掉，故障救火按预估放行）
#   global_allow: [station_id]                              # global 电路 allowlist
#   env / env_base / policy_revision / now

# 层序（§3.3）：L0 观察 → L1 池 → L2 异站 → L4 精确电路 → L5 拒绝（L3 role_swap 已删除）
LAYERS = ("L0_observe", "L1_pool", "L2_station_swap",
          "L4_circuit_open", "L5_refuse")
LAYER_RANK = {name: idx for idx, name in enumerate(LAYERS)}
KIND_LAYER = {"rebuild_pool": "L1_pool", "station_swap": "L2_station_swap",
              "breaker": "L4_circuit_open"}


def _executable_kinds() -> tuple:
    """契约 §4 可执行 kind（真源 billing_guard.EXECUTABLE_KINDS；延迟取用防环）。

    只有这些 kind 能驱动修复；alert/disable_channel/supplier_block 是 finding，绝不
    当执行理由（否则一条隔离告警会被层序一路推到 L4 电路 → 429）。
    """
    from . import billing_guard
    return tuple(getattr(billing_guard, "EXECUTABLE_KINDS",
                         ("rebuild_pool", "station_swap", "breaker")))


def _state_kind(state) -> str:
    """verdict 状态 → 动作 kind（真源 billing_guard.STATE_ACTIONS）。

    已提交状态不带理由字段，判据理由要回查产生它的动作（`kind_reasons[<kind>]`）。
    """
    from . import billing_guard
    table = getattr(billing_guard, "STATE_ACTIONS", {}) or {}
    entry = table.get(str(state))
    return str((entry or ("alert", False))[0])


A6API_STATION = "a6api"
A6API_PROVIDER = "A6API"
# 预算日界：北京时区固定 +08:00（无夏令时；计划 §3.4）
BEIJING_TZ = datetime.timezone(datetime.timedelta(hours=8))
# 证据新鲜度（§3.5）：价格/健康 ≤24h、余额 ≤2h；过期不参与自动换路
MARKET_TTL_S = 86_400
BALANCE_TTL_S = 7_200
# 同一真实负载重算窗口（§4.4）：最近 2h、最多 100 个完整 usage 请求
USAGE_WINDOW_S = 7_200
USAGE_MAX_EVENTS = 100
# 实测命中占比 → 条件命中率换算（`_conditional_hit`）除零保护：Workload.reusable_fraction
# 为 0 时无可缓存部分（cost_line 的 slope 也恒 0），夹到 0 不影响费用。
HIT_REUSABLE_EPS = 1e-9
# 双桶升级（§3.5）：60min 桶，≥2 个不同桶
OBSERVE_BUCKET_S = 3_600
OBSERVE_BUCKETS_REQUIRED = 2
# 电路发布失败退避（§3.4）：1h → 4h → 24h
CIRCUIT_BACKOFF_S = (3_600, 14_400, 86_400)
# 拒绝决策的默认 Retry-After：与 relay 同口径（profiles/magpie/relay-plugin/circuits.mjs
# 的 DEFAULT_RETRY_AFTER_SEC = 240）——无 expires_at 的无期限电路给同一个值，客户端
# 在两处看到的退避提示必须一致。
DEFAULT_REFUSE_RETRY_AFTER_S = 240
# 跨模型自动换路默认只许普通 task（§3.3 L3；其它角色集合默认空）
DEFAULT_LAYER_POLICY = {
    "cross_model_allow": {"task": ["glm-5.3", "deepseek-v4.1-flash-1214", "glm-5.3-flash"]},
    # 只有这些角色参与跨模型/异站目标解析（gate §4 的 cross_model_roles 同口径）
    "cross_model_roles": ["task"],
    "price_evidence_ttl_s": MARKET_TTL_S,
    "balance_ttl_s": BALANCE_TTL_S,
    # 自动付费路由的北京日预算（§2.4）：全站合计 10 USD/日，7.5 USD 起只降不升。
    # 这是**预算闸**，不是欺诈裁决——超限只拒绝自动付费目标，已授权的免费/订阅目标照常。
    "route_budget_limit_usd": 10.0,
    "route_warning_usd": 7.5,
    "route_budget_timezone": "Asia/Shanghai",
    # 质量门（§2.1/§4.2）：目标画像窗口与样本/成功率/部分失败门
    "usage_window_s": USAGE_WINDOW_S,
    "target_quality_min_events": 20,
    "target_success_min": 0.90,
    "target_partial_stream_max": 0.10,
    # 未知质量目标只允许**人工提案**（`canary_allowed` 只是个能力标记）：本轮没有任何
    # 自动 canary 调用方，因此不声明「每日次数/冷却」这类额度——声明一个没人读的上限
    # 只会让人以为自动 canary 在跑（提案边界见 `_quality_rejection`/`_choose_candidate`）。
    "canary_enabled": True,
    # 热 overlay（§3.2）条目有效期：过期条目 relay 侧不命中（退回源路由），发布面也必须
    # 自证时间顺序。太短会让每次 tick 都重新发布，故设下限 `OVERLAY_TTL_MIN_S`。
    "overlay_ttl_s": 1800,
    # 周期选优（健康路由）：**默认开启**（用户要求「健康时也按真实负载选最优/次优路由」）。
    # 关掉它等于只剩异常才换路——那正是本轮要修的行为。关闭必须显式配置 False，
    # 且 `plan["optimization"]["state"]="disabled"` 外显（绝不静默）。
    "optimization_scan_enabled": True,
    "a6api_auto_pool": True,
}
# 分层 policy 的已登记键（单一真源 = 回退表 JSON 的 policy 块）。`DEFAULT_LAYER_POLICY`
# 只在回退表缺该键时兜底，且必须与 JSON 逐键相等——tests/test_billing_autopilot.py 的
# LayerPolicySourceTests 钉死这条不漂移；改 JSON 必须同步默认值。
LAYER_POLICY_KEYS = ("cross_model_allow", "cross_model_roles",
                     "price_evidence_ttl_s", "balance_ttl_s",
                     "route_budget_limit_usd",
                     "route_warning_usd", "route_budget_timezone", "usage_window_s",
                     "target_quality_min_events", "target_success_min",
                     "target_partial_stream_max", "canary_enabled", "overlay_ttl_s",
                     "optimization_scan_enabled", "a6api_auto_pool")
# 预算时区只支持北京时间（模块内所有日界/retry_after 都是 +08:00 固定偏移；登记别的
# 时区必须显式失败，绝不悄悄按 +08:00 解释一个别的时区的日期）。
ROUTE_BUDGET_TZ = "Asia/Shanghai"
# 价格证据来源（§2.1）：`configured` = models.yml 派生行，mtime 只说明**配置文件**被改过，
# 既不证明价格被观测过、也不证明它当前有效 → 与 stale 同权，永不参与自动换路。
PRICE_SOURCE_CONFIGURED = "configured"
# 质量口径结论（闭集，与 billing_adapter `route.outcome_class` 同值域）：只有
# `failed` 进成功率分母的失败面；`client_cancel`（取消）单独计数，`client_error`/
# `auth_error`/`rate_limited`/`unknown` 不进分母（都不是「站不可用」的证据）。
QUALITY_FAILURE_CLASSES = ("failed",)
# 预算/质量 policy 键的数值分组（类型与合法区间单一真源：float 金额 / int 计数与秒）
BUDGET_NUMERIC_KEYS = ("route_budget_limit_usd", "route_warning_usd", "usage_window_s")
QUALITY_NUMERIC_KEYS = ("target_quality_min_events", "target_success_min",
                        "target_partial_stream_max")
BUDGET_FLOAT_KEYS = ("route_budget_limit_usd", "route_warning_usd")
QUALITY_RATIO_KEYS = ("target_success_min", "target_partial_stream_max")
# 热 overlay 有效期下限（秒）：低于它等于「发布即过期/每 tick 重发」，登记即显式失败
# （`layer_policy` ValueError），绝不悄悄夹值成一条永不命中的条目。
OVERLAY_TTL_MIN_S = 60
# 热 overlay 的 wildcard 角色：只能表达**同模型**换站（relay/hot_route 双端硬校验
# canonical 相等）；跨模型必须有具体角色 + `x-magpie-role`，OMP 无该钩子 → 永久关闭。
OVERLAY_WILDCARD_ROLE = "*"
# ---- 周期选优（健康路由）----
# 诊断槽标记：`optimization_only=True` 的槽**只**走 L2 同模型选优，L1/L3/L4 结构性不可达
# （`_plan_model` 顶部就分流到 `_plan_optimization`，异常层序一行都不会执行）。
OPTIMIZATION_REASON = "healthy_optimization"
OPTIMIZATION_ONLY_KEY = "optimization_only"
# 场景固定站（可经 `MAGPIE_INTERNAL_STATIONS` 逗号分隔配置，默认空集）：
# 与 route_catalog.INTERNAL_STATIONS 同源。这些站不做周期价格寻优；
# 订阅面（`stations.<sid>.free is True`）同规则，由 `_station_free` 判定。
from ._compat import env_get, load_stations_overlay

NO_PRICE_OPTIMIZATION_STATIONS = (
    frozenset(
        part.strip().lower()
        for part in env_get("MAGPIE_INTERNAL_STATIONS", "DOTAI_INTERNAL_STATIONS").split(",")
        if part.strip()
    )
    or load_stations_overlay()["no_price_optimization_stations"]
)
# 周期选优的上下文开关：`context["optimization_scan"] is False` 显式关闭；其余情况只要
# 权威输入（`binding_roles` + models.yml 库存 `provider_models`）在场就跑。**绝不用
# 「便宜的默认源站」兜底**：绑定面/库存缺一即不产槽（报告里逐项外显原因）。
OPTIMIZATION_SCAN_KEY = "optimization_scan"
# 备份目标（`fallback_targets`）契约：最多 1 条，每项**恰好**这四个键（relay 侧按
# `target_wire` == 目标 manifest `def.id` 定位；身份/顺序都进 overlay 续租身份）。
FALLBACK_TARGETS_MAX = 1
FALLBACK_TARGET_FIELDS = ("target_station", "target_provider", "target_model",
                          "target_wire")
# 路由摘要里排名的行数上限（Top2 可见 + 被拒原因；输出有界，卡片/审计不膨胀）。
RANKING_ROWS_MAX = 8
# 预算观测码（规划面 `_budget_gate` 的 `budget_note` / `would_refuse`）：紧急分支据此
# 把 note 记成 `urgent_circuit_budget`（「买不起」与「没有目标」是两种根因，卡片/审计
# 必须能分开读，不许合并成一句「无替代」）。它们**不是**拒绝理由。
BUDGET_BLOCK_WHYS = ("budget_exhausted", "budget_exceeded", "route_budget_warning",
                     "route_budget_unavailable", "route_budget_incomplete")
# 紧急足证（§3.3/§3.1）：资金欠费/缓存崩塌/runway → **先换路**（合格目标 → switch/
# overlay），解析不出合格目标或预算闸拒绝才开精确电路；再异步修复。
# **不含** low_sample_*：样本门未达只是观察面（`_urgent` 另外硬排除该前缀）。
URGENT_REASON_HINTS = ("debt", "insufficient_quota", "station_balance", "runway",
                       "cache_collapse", "cache_degradation", "cache_breach")
# 账户/站点级紧急信号（即使由单渠道事件携带也代表整站/整账户风险，绝不降级为单渠道修池）
ACCOUNT_URGENT_HINTS = ("debt", "insufficient_quota", "station_balance", "runway")
# 价格类诊断 → 走「价格优化」护栏（候选必须**严格更便宜** + 跨站基准，§2.2）；
# 其余 → 故障换路护栏（不追高）。
PRICE_REASON_HINTS = ("price", "drift", "downgrade", "cost", "expensive")
# **不可比**价格证据（§2.1「只作解释/换路提案」）：`price_drift*` 来自 billing_guard 的
# ratio_cons（总实付 / input-only 挂牌价）——没有同 token 分区可比证据，不能证明「贵」，
# 也不能据此自动 429/换路（缺 output/cache-write 分区、只是输出较多的诚实行会中招）。
PRICE_INCOMPARABLE_HINTS = ("price_drift",)
# 自动换路的**必需**能力（§2.1「positive source+target」）：双端都必须显式声明，
# 任一缺失 = 未知 = 不可自动（只进人工提案，绝不按「未声明=兼容」放行）。
CAPABILITY_REQUIRED_FIELDS = ("protocol", "images", "context_window", "max_output")
# 源**已声明**才约束的可选面：目标必须也声明且一致（隐私/工具/思考档绝不因缺证据放宽）。
CAPABILITY_OPTIONAL_FIELDS = ("tools", "privacy", "effort")
# 数值下限口径（候选 ≥ 源）：required 里需要「证足」的字段。
CAPABILITY_SUFFICIENCY_FIELDS = ("context_window", "max_output")


def _ranker():
    """channel_ranker（成本经济模型单一来源；延迟导入防模块循环）。"""
    from . import channel_ranker
    return channel_ranker


def _num(value):
    """None/非数值/非有限 → None（bool 不算数值）；其余 → float。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        out = float(value)
        return out if math.isfinite(out) else None
    return None


def _policy_number(value, key) -> float:
    """policy 数值项 → 有限 float；bool/非数/非有限 → ValueError（不猜值）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not math.isfinite(float(value)):
        raise ValueError("layer policy.{0} 非法: {1!r}".format(key, value))
    return float(value)


def _ts(value):
    """ISO8601 / epoch 秒 / 毫秒 → epoch 秒；不可解析 → None（不猜时间）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        if not math.isfinite(num):
            return None
        return num / 1000.0 if num > 1e12 else num
    try:
        return datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _text(value):
    """None/空串 → None；其余 → 去空白的 str。"""
    if value is None:
        return None
    out = str(value).strip()
    return out or None


def _station(value):
    """station_id 归一（全小写；magpie 的 uid 硬约束同口径）。"""
    text = _text(value)
    return text.lower() if text else None


def _pick(context, *path, default=None):
    """context 点路径读（None 容错；缺项 → default）。"""
    node = context
    for seg in path:
        if not isinstance(node, dict):
            return default
        node = node.get(seg)
        if node is None:
            return default
    return node if node is not None else default


def _as_str_set(values):
    out = set()
    for v in values or []:
        text = _text(v)
        if text:
            out.add(text)
    return out


def _unit_prices(row):
    """市场行/报价 → {input,output,read,write}（USD/1M）；缺 input/output → None。
    缓存价缺失或为 0 时用 input 价（不假设免费缓存）。"""
    row = row or {}
    inp = _num(row.get("input_price_micros"))
    out = _num(row.get("output_price_micros"))
    if inp is None or out is None or inp <= 0 or out <= 0:
        return None
    read = _num(row.get("cache_read_price_micros"))
    write = _num(row.get("cache_write_price_micros"))
    return {
        "input": inp / 1_000_000,
        "output": out / 1_000_000,
        "read": (read / 1_000_000) if read and read > 0 else inp / 1_000_000,
        "write": (write / 1_000_000) if write and write > 0 else inp / 1_000_000,
    }


def _row_station(row):
    return _station((row or {}).get("station_id") or (row or {}).get("station"))


def _event_usage(ev):
    """route_event → (prompt, completion, cache_read)（缺项 None，不补零）。"""
    ev = ev if isinstance(ev, dict) else {}
    usage = ev.get("usage")
    if not isinstance(usage, dict):
        usage = ev
    prompt = _num(usage.get("prompt", usage.get("input")))
    completion = _num(usage.get("completion", usage.get("output")))
    cache_read = _num(usage.get("cache_read"))
    return prompt, completion, cache_read


def _event_total_input(ev):
    """总输入 token：anthropic 的 `in` 是 uncached 部分，必须加回 cache 分区才能算命中。"""
    usage = ev.get("usage") if isinstance(ev.get("usage"), dict) else (ev or {})
    total = _num(usage.get("prompt", usage.get("input")))
    if total is None:
        return None
    proto = _text(((ev or {}).get("evidence_ref") or {}).get("usage_protocol")) or "openai"
    if proto == "anthropic":
        for key in ("cache_read", "cache_write", "cache_write_1h"):
            total += _num(usage.get(key)) or 0
    return total


def _event_outcome(ev):
    """失败闭集：ok / client / rate_limit / auth / fail / unknown。

    顶层 2xx ≠ 干净成功，结论真源是 outcome_class/partial_stream_failure/attempts；
    只有 ok 与 fail 进站点可用性分母（client/rate_limit/auth/unknown 不进）。
    """
    route = ev.get("route") if isinstance(ev, dict) else None
    route = route if isinstance(route, dict) else {}
    status = _num(route.get("status"))
    if status is None:
        status = _num((ev or {}).get("status")) if isinstance(ev, dict) else None
    classified = _text(route.get("outcome_class"))
    if classified is not None:
        return {"ok": "ok", "partial_failure": "fail", "failed": "fail",
                "client_cancel": "client", "client_error": "client",
                "rate_limited": "rate_limit", "auth_error": "auth"}.get(
                    classified, "unknown")
    if status is not None:
        if status in (400, 499):
            return "client"
        if status == 429:
            return "rate_limit"
        if status in (401, 403):
            return "auth"
        if not 200 <= status < 300:
            return "fail"
    # ---- 这里要么顶层 2xx、要么没有结论状态：只认归一层的「不干净」证据
    if route.get("partial_stream_failure") is True:
        return "fail"
    attempts = route.get("attempts")
    if isinstance(attempts, list):
        for attempt in attempts:
            if not isinstance(attempt, dict):
                continue
            attempt_status = _num(attempt.get("status"))
            if attempt_status is not None and not 200 <= attempt_status < 300:
                return "fail"
            if _text(attempt.get("error")) is not None:
                return "fail"
    if route.get("final_ok") is False:
        return "fail"          # 顶层 2xx 但归一结论是否：不判干净
    return "ok" if status is not None else "unknown"


def usage_profile(usage, *, now, model=None, station_id=None, provider_id=None,
                  window_s=USAGE_WINDOW_S, max_events=USAGE_MAX_EVENTS) -> dict:
    """真实负载画像（被动 route_event）：最近 window_s 内最多 max_events 个请求。

    命中 = Σcache_read/Σprompt；usage 不完整的不进负载/命中，但仍计成功率。
    """
    t_end = float(now)
    t_start = t_end - float(window_s)
    picked = []
    for ev in usage or []:
        if not isinstance(ev, dict):
            continue
        ts = _ts(ev.get("occurred_at", ev.get("ts")))
        if ts is None or ts < t_start or ts > t_end:
            continue
        if model is not None and _text(ev.get("model")) != model:
            continue
        if station_id is not None and _station(ev.get("station_id")) != station_id:
            continue
        if provider_id is not None and _text(ev.get("provider_id")) != provider_id:
            continue
        picked.append((ts, ev))
    picked.sort(key=lambda item: item[0])
    picked = picked[-int(max_events):] if max_events else picked

    prompts, completions = [], []
    cache_sum = prompt_sum = 0.0
    cache_seen = 0
    ok = fail = 0
    for _, ev in picked:
        _prompt, completion, cache_read = _event_usage(ev)
        prompt = _event_total_input(ev)
        if prompt is not None and completion is not None and prompt > 0:
            prompts.append(prompt)
            completions.append(completion)
            if cache_read is not None:
                cache_sum += max(0.0, cache_read)
                prompt_sum += prompt
                cache_seen += 1
        outcome = _event_outcome(ev)
        if outcome == "ok":
            ok += 1
        elif outcome == "fail":
            fail += 1
    hit = min(1.0, cache_sum / prompt_sum) if cache_seen and prompt_sum > 0 else None
    workload = None
    if prompts:
        avg_in = int(round(sum(prompts) / len(prompts)))
        avg_out = int(round(sum(completions) / len(completions)))
        if avg_in + avg_out > 0:
            workload = _ranker().Workload(input_tokens=avg_in, output_tokens=avg_out)
    return {
        "requests": len(picked),
        "usage_requests": len(prompts),
        "workload": workload,
        "hit": hit,
        "hit_known": hit is not None,
        "success_rate": (ok / (ok + fail)) if (ok + fail) else None,
        "success_known": bool(ok + fail),
        "window": [picked[0][0], picked[-1][0]] if picked else None,
        "cursor": ("{0}-{1}".format(int(picked[0][0]), int(picked[-1][0]))
                   if picked else "no-usage"),
    }


def _conditional_hit(hit, workload) -> float:
    """实测命中（Σcache_read/Σprompt）→ cost_line 的条件命中率 min(1.0, hit/r)。

    cost_line 的 h 是「可缓存部分内的命中」；直传实测值会把缓存收益按 r 打折。
    """
    if hit is None:
        return 0.0
    r = getattr(workload, "reusable_fraction", 0.0) if workload is not None else 0.0
    return min(1.0, max(0.0, float(hit)) / max(float(r), HIT_REUSABLE_EPS))


# v5 断路器判定的基线绝对下限（cache_breaker.mjs `lowAbsFloor` 默认值，token）：
# 判定链自身健康基线 H < 该值是冷链/弱基线（生产者用 `baseMissing=true` 早退标出），
# 低命中在冷链上不成立。这里只**读**证据解释代价，绝不参与/改写 v5 判定。
CACHE_BASELINE_FLOOR = 512


def _station_alias_wires(fallback, station, canonical) -> list:
    """该站 `aliases.<canonical>` 登记到的 wire 名（逐字；站未登记 → 空）。"""
    decl = _station_decl(fallback, station)
    aliases = (decl or {}).get("aliases")
    if not isinstance(aliases, dict) or canonical is None:
        return []
    out: list = []
    for key, wires in aliases.items():
        if _text(key) != canonical:
            continue
        out.extend(sorted(_as_str_set(wires)))
    return out


def _cache_pair(pairs, fallback, station_id, model):
    """carrier 快照 pairs → 该目标的 pair 行（canonical 身份匹配，绝不猜前缀）。

    查找序：模型串 → canonical → 本站登记 wire → 全局唯一 wire；每步都重验 canonical。
    """
    if not isinstance(pairs, dict) or not pairs:
        return None
    canonical = _text(canonical_model(fallback, model))
    if canonical is None:
        return None
    names = [_text(model), canonical] + _station_alias_wires(fallback, station_id, canonical)
    names.extend(sorted(wire for wire, key in _alias_index(fallback).items()
                        if key == canonical))
    seen = set()
    for name in names:
        if name is None or name in seen:
            continue
        seen.add(name)
        row = pairs.get(name)
        if not isinstance(row, dict):
            continue
        if _text(canonical_model(fallback, name)) != canonical:
            continue
        return row
    return None


def _cache_degradation_evidence(pair, degradation):
    """pair → 现况证据：last_evidence 优先，缺失且仍 incident_active 才用 last_trip。

    旧的熔断证据绝不覆盖更新的健康判定；两者皆无 → None（没有现况证据，不是低命中）。
    """
    current = degradation.get("last_evidence")
    if isinstance(current, dict):
        return current
    if pair.get("incident_active") is True:
        trip = degradation.get("last_trip")
        if isinstance(trip, dict):
            return trip
    return None


def _cache_evidence_is_low(evidence) -> bool:
    """该判定是否已证实持续低命中（v5）：基线达标 ∧ 分钟门 ∧ 未被暖对照/pair 否决。

    baseMissing 只拒显式 true；pairSuppressed/warmSuppressed 必须显式 false，缺失按未知。
    """
    if not isinstance(evidence, dict):
        return False
    if evidence.get("baseMissing") is True:
        return False
    base = _num(evidence.get("base"))
    if base is None or base < CACHE_BASELINE_FLOOR:
        return False
    if evidence.get("minuteGateOk") is not True:
        return False
    if (_num(evidence.get("lowWin")) or 0) <= 0 \
            or (_num(evidence.get("eligibleLowBuckets")) or 0) <= 0:
        return False
    if evidence.get("pairSuppressed") is not False \
            or evidence.get("warmSuppressed") is not False:
        return False
    return True


def _cache_carrier(fallback, station_id, provider_id) -> str | None:
    """(站, provider) → 快照 carrier uid（cache-breaker-<carrier>.json 的文件名段）。

    carrier = relay manifest id = operator/站 uid，不是 models.yml 块名；块名须由
    provider_ids 解析到目标站，解析到别站/歧义 → None（中性，不借别站读数）。
    """
    carrier = _carrier_of(provider_id)
    sid = _station(station_id)
    if carrier is None or sid is None:
        return None
    owner = _provider_owner(fallback, sid, provider_id)
    if owner is not None:
        return sid if owner == sid else None
    return sid if carrier == sid else None


def _cache_adjusted_hit(context, station_id, provider_id, model, hit):
    """代价估算用命中：只有新鲜且已证实持续的 v5 低命中折成 0，其余原样（中性）。

    只服务 effective_cost/steady_cost 估算，绝不产生 urgent/换路/电路。
    """
    if hit is None:
        return hit
    cache = _pick(context, "cache", default=None)
    if not isinstance(cache, dict) or cache.get("stale") is not False:
        return hit
    carriers = cache.get("carriers")
    if not isinstance(carriers, dict):
        return hit
    fallback = context.get("fallback") if isinstance(context, dict) else None
    carrier = _cache_carrier(fallback, station_id, provider_id)
    entry = carriers.get(carrier) if carrier is not None else None
    if not isinstance(entry, dict) or entry.get("stale") is not False:
        return hit
    pair = _cache_pair(entry.get("pairs"), fallback, station_id, model)
    if not isinstance(pair, dict):
        return hit
    degradation = pair.get("cache_degradation")
    if not isinstance(degradation, dict):
        return hit
    evidence = _cache_degradation_evidence(pair, degradation)
    return 0.0 if _cache_evidence_is_low(evidence) else hit


def _profile(st, station_id=None, provider_id=None, model=None) -> dict:
    """画像缓存（同一次编排内同一目标只算一次）；候选站无证据按未知（hit=0）估。"""
    key = (station_id, provider_id, model)
    if key in st["profiles"]:
        return st["profiles"][key]
    usage = st["usage"]
    now = st["now"]
    chain = [{"station_id": station_id, "provider_id": provider_id, "model": model},
             {"station_id": station_id, "model": model}]
    if station_id is None:
        chain.append({"model": model})
    for kwargs in chain:
        prof = usage_profile(usage, now=now, **kwargs)
        if prof["requests"]:
            st["profiles"][key] = prof
            return prof
    prof = usage_profile(usage, now=now, model=model) if station_id is None else \
        usage_profile(usage, now=now, station_id=station_id, model=model)
    st["profiles"][key] = prof
    return prof


def _cost_hit(st, station_id, provider_id, model, workload):
    """(站, provider, 模型) 真实负载下的代价命中率（唯一换算链）。

    实测命中 → v5 坍缩折算 → 可缓存部分换算；源/L2L3 候选/L1 池共用此链。
    """
    profile = _profile(st, station_id, provider_id, model)
    hit_for_cost = _cache_adjusted_hit(st["context"], station_id, provider_id,
                                       model, profile["hit"])
    return profile, hit_for_cost, _conditional_hit(hit_for_cost, workload)


def _alias_index(fallback) -> dict:
    """stations[*].aliases 逆查表：wire 名 → canonical（只收回退表真实存在的键）。

    同一 wire 指向多个 canonical → 两个都不收（歧义不猜）。
    """
    table: dict = {}
    ambiguous = set()
    models = (fallback or {}).get("models") if isinstance(fallback, dict) else None
    if not isinstance(models, dict):
        return {}
    for decl in ((fallback or {}).get("stations") or {}).values():
        aliases = (decl or {}).get("aliases") if isinstance(decl, dict) else None
        if not isinstance(aliases, dict):
            continue
        for canonical, wires in aliases.items():
            key = _text(canonical)
            if key is None or key not in models:
                continue
            for wire in _as_str_set(wires):
                if wire in table and table[wire] != key:
                    ambiguous.add(wire)
                    continue
                table[wire] = key
    for wire in ambiguous:
        table.pop(wire, None)
    return table


def canonical_model(fallback, model):
    """wire 名 → 回退表 models 键（别名逆映射，逐字匹配）。

    未登记前缀/日期绝不盲剥；未知原样返回（调用方按未知处理）。
    """
    text = _text(model)
    if text is None:
        return model
    models = (fallback or {}).get("models") if isinstance(fallback, dict) else None
    if isinstance(models, dict) and text in models:
        return text
    return _alias_index(fallback).get(text, text)


def _alias_wires(context, canonical) -> set:
    """回退表里登记到该 canonical 键的 wire 名（只读 context 注入面，不读磁盘）。"""
    fallback = _pick(context, "fallback", default=None)
    key = _text(canonical)
    if not isinstance(fallback, dict) or key is None:
        return set()
    out = set()
    for decl in (fallback.get("stations") or {}).values():
        aliases = (decl or {}).get("aliases") if isinstance(decl, dict) else None
        if not isinstance(aliases, dict):
            continue
        for canonical_key, wires in aliases.items():
            if _text(canonical_key) == key:
                out |= _as_str_set(wires)
    return out


def _quality_outcome(ev) -> str:
    """route_event → 质量口径结论（闭集；优先 adapter 归一字段，旧行按 status 派生）。"""
    route = ev.get("route") if isinstance(ev.get("route"), dict) else {}
    outcome = _text(route.get("outcome_class"))
    if outcome is not None:
        return outcome
    base = _event_outcome(ev)
    if base == "client":
        # 499 = 客户端掐断（取消）；其余 4xx 是请求形态问题，都不是站故障
        return "client_cancel" if _num(route.get("status")) == 499 else "client_error"
    return {"ok": "ok", "fail": "failed", "rate_limit": "rate_limited",
            "auth": "auth_error"}.get(base, "unknown")


def _percentile(values, q):
    """最近秩百分位（无观测 → None；不发散）。"""
    vals = sorted(float(v) for v in values or [])
    if not vals:
        return None
    idx = min(len(vals) - 1, max(0, int(math.ceil(float(q) * len(vals))) - 1))
    return vals[idx]


def _carrier_of(value) -> str | None:
    """provider/站 token → carrier uid（只大小写归一；不做归属猜测）。"""
    text = _text(value)
    return text.lower() if text else None


def _provider_owner(fallback, station, provider) -> str | None:
    """provider token → 已登记站 uid（provider_ids 反查，两侧按 _carrier_of 折叠）；不唯一 → None。"""
    want = _carrier_of(provider)
    if want is None or not isinstance(fallback, dict):
        return None
    hits = set()
    for sid, decl in (fallback.get("stations") or {}).items():
        for declared in ((decl or {}).get("provider_ids") or []) \
                if isinstance(decl, dict) else ():
            if _carrier_of(declared) == want:
                hits.add(_station(sid))
    if len(hits) == 1:
        return next(iter(hits))
    # 站名本身就是 provider 块名（A6API → a6api），但仅当该站真的这样声明时有意义
    return None


def _quality_identity(ev, sid, pid, *, fallback=None) -> bool:
    """事件是否属于该目标身份：provider 是真实载体身份，站 uid 只作校验。

    能唯一解析到站就必须与目标站一致；解析不出只接受 operator uid；矛盾 → 排除。
    """
    # 2026-11-21：route 事件缺站时（客户端 routing 行只记源 provider）不得计入任何
    # (station, model) 的质量——enforce/wildcard 下真实派发站可能是别站，计入就是把
    # 别站的 402/403 算成源站成功率（事故：a6api/1017 被 deepseek 的错误拖到 8%）。
    if ev.get("station_inferred") is True:
        return False
    if _text(ev.get("source")) == "route_event" and _station(ev.get("station_id")) is None:
        return False
    ev_provider = _text(ev.get("provider_id"))
    ev_station = _station(ev.get("station_id"))
    pid = _text(pid)
    if pid is not None:
        block_owner = _provider_owner(fallback, sid, pid)
        if ev_provider is not None:
            ev_owner = _provider_owner(fallback, None, ev_provider)
            if ev_owner is not None:
                if block_owner is None or ev_owner != block_owner:
                    return False
            elif _carrier_of(ev_provider) != sid:
                # 未登记/歧义 token：只接受「事件 provider 就是 operator uid」这一种
                if ev_station != sid:
                    return False
                if isinstance(fallback, dict) and block_owner is None:
                    return False   # 回退表在手却解析不出目标块归属 → 证不出，不归因
        elif ev_station != sid:
            return False  # 无 provider 身份时只能按站归属判（绝不「无身份=通吃」）
    if sid is not None and ev_station is not None and ev_station != sid:
        return False
    return True


def target_quality(context, station_id, provider_id, canonical_model, *,
                   now=None, window_s=None) -> dict:
    """目标质量画像（被动聚合）：(站, provider, canonical 模型) 的 route 事件。

    成功 = outcome_class ∈ {ok, partial_failure}；client/auth/rate_limit/unknown 不进
    分母；延迟取 attempts[*].ms；分母优先用归一层未截断字段，旧行才回退 len(attempts)。
    requests 只数 window_s 内；last_ts/fresh 看全部匹配事件（旧证据 = stale）。
    """
    ctx = context if isinstance(context, dict) else {}
    window = _num(window_s)
    if window is None or window <= 0:
        window = float(USAGE_WINDOW_S)
    now_ts = _num(now)
    if now_ts is None:
        now_ts = _num(ctx.get("now"))
    wanted = _text(canonical_model)
    empty = {"requests": 0, "success_rate": None, "partial_rate": None,
             "attempt_failure_rate": None, "p50_ms": None, "p95_ms": None,
             "last_ts": None, "fresh": False, "cancellations": 0}
    if wanted is None:
        return empty
    wires = {wanted} | _alias_wires(ctx, wanted)
    sid = _station(station_id)
    pid = _text(provider_id)
    fallback = ctx.get("fallback") if isinstance(ctx.get("fallback"), dict) else None
    # relay 决策行 = 唯一带**真实派发站**的证据面（宿主 routing 行缺站）。
    # 有它时质量按派发行计算；没有则回退到 usage 行（旧证据/隔离测试），未知仍为未知。
    dispatch = ctx.get("dispatch") if isinstance(ctx.get("dispatch"), list) else None
    if dispatch:
        d_ok = d_failed = d_partial = d_cancels = 0
        d_last = None
        for row in dispatch:
            if not isinstance(row, dict):
                continue
            if _station(row.get("station_id")) != sid:
                continue
            if _text(row.get("model")) not in wires:
                continue
            ts = _num(row.get("ts"))
            if ts is None:
                ts = _ts(row.get("occurred_at"))
            if ts is None or (now_ts is not None and (ts < now_ts - window or ts > now_ts)):
                continue
            d_last = ts if d_last is None else max(d_last, ts)
            outcome = _text(row.get("outcome_class"))
            if outcome == "ok":
                d_ok += 1
            elif outcome == "partial_failure":
                d_ok += 1
                d_partial += 1
            elif outcome == "client_cancel":
                d_cancels += 1
            elif outcome == "failed":
                d_failed += 1
        judged = d_ok + d_failed
        if judged > 0 or d_cancels > 0:
            return {
                "requests": judged + d_cancels,
                "success_rate": (d_ok / judged) if judged else None,
                "partial_rate": (d_partial / judged) if judged else None,
                "attempt_failure_rate": None,
                "p50_ms": None,
                "p95_ms": None,
                "last_ts": d_last,
                "fresh": bool(d_last is not None and now_ts is not None
                              and 0 <= (now_ts - d_last) <= window),
                "cancellations": d_cancels,
                "source": "dispatch",
            }
    ok = failed = partial = cancels = picked = 0
    attempts_total = attempts_failed = 0
    latencies: list = []
    last_ts = None
    for ev in ctx.get("usage") or []:
        if not isinstance(ev, dict):
            continue
        if not _quality_identity(ev, sid, pid, fallback=fallback):
            continue
        if _text(ev.get("model")) not in wires:
            continue
        ts = _ts(ev.get("occurred_at", ev.get("ts")))
        if ts is None:
            continue
        last_ts = ts if last_ts is None else max(last_ts, ts)
        if now_ts is not None and (ts < now_ts - window or ts > now_ts):
            continue
        picked += 1
        outcome = _quality_outcome(ev)
        if outcome == "client_cancel":
            cancels += 1
        elif outcome in ("ok", "partial_failure"):
            ok += 1
            if outcome == "partial_failure":
                partial += 1
        elif outcome in QUALITY_FAILURE_CLASSES:
            failed += 1
        route = ev.get("route") if isinstance(ev.get("route"), dict) else {}
        attempts = route.get("attempts")
        # 尝试级计数**优先不截断字段**：`attempts` 明细最多 20 条，长重试链只用它会
        # 把分母/失败数一起截断（21 条之后的中断就消失了）。旧行没有 `availability_*`
        # → 回退 `len(attempts)` 与短键 `failed_attempts`（adapter 保持同值镜像）。
        available = _num(route.get("availability_attempts"))
        unclean = _num(route.get("availability_failed_attempts"))
        if unclean is None:
            unclean = _num(route.get("failed_attempts"))
        if available is None and isinstance(attempts, list):
            available = float(len(attempts))
        if available is not None:
            attempts_total += max(0, int(available))
        if unclean is not None:
            attempts_failed += max(0, int(unclean))
        if isinstance(attempts, list):
            for attempt in attempts:
                ms = _num((attempt or {}).get("ms")) if isinstance(attempt, dict) else None
                if ms is not None and ms >= 0:
                    latencies.append(ms)
    denominator = ok + failed
    attempt_rate = None
    if attempts_total:
        attempt_rate = min(1.0, max(0.0, attempts_failed / float(attempts_total)))
    return {
        "requests": picked,
        "success_rate": (ok / float(denominator)) if denominator else None,
        "partial_rate": (partial / float(ok)) if ok else None,
        "attempt_failure_rate": attempt_rate,
        "p50_ms": _percentile(latencies, 0.50),
        "p95_ms": _percentile(latencies, 0.95),
        "last_ts": last_ts,
        "fresh": bool(now_ts is not None and last_ts is not None
                      and (now_ts - last_ts) <= window),
        "cancellations": cancels,
    }


def _market_rows(context):
    rows = _pick(context, "market", default=[]) or []
    return [r for r in rows if isinstance(r, dict)]


def _market_row(context, station_id, model):
    """该 (station, model) 最新一条市场报价行（多条取 observed_at 最新）。"""
    best, best_ts = None, -1.0
    for row in _market_rows(context):
        if _row_station(row) != station_id or _text(row.get("model")) != model:
            continue
        ts = _ts(row.get("observed_at", row.get("ts"))) or 0.0
        if ts >= best_ts:
            best, best_ts = row, ts
    return best


def _row_price_state(row, *, now, ttl) -> dict:
    """单条市场/报价行 → 价格状态（唯一判据，_market_price/_channel_price 共用）。

    状态闭集：missing/invalid/stale/configured/fresh；configured 与 stale 同权（只解释）。
    """
    if row is None:
        return {"state": "missing", "prices": None, "observed_at": None}
    prices = _unit_prices(row)
    observed = _ts(row.get("observed_at", row.get("ts")))
    tariff_evidence = None
    if "tariff" in row:
        from .billing_tariff import TariffError, resolve_tariff
        try:
            declaration = row["tariff"]
            if not isinstance(declaration, dict):
                raise TariffError("tariff_invalid")
            base = prices or {}
            document = {"currency": "USD", "unit": "per_1m_tokens",
                        "observed_at": observed,
                        "prices": {"input": base.get("input"), "output": base.get("output"),
                                   "cache_read": base.get("read"), "cache_write": base.get("write")},
                        **declaration}
            tariff_evidence = resolve_tariff(document, at=now)
        except TariffError as exc:
            return {"state": "invalid", "prices": None, "observed_at": observed,
                    "tariff_error": exc.reason}
        rates = tariff_evidence["rates_usd_per_1m"]
        if rates["input"] is None or rates["output"] is None:
            return {"state": "invalid", "prices": None, "observed_at": observed,
                    "tariff_error": "price_missing:input_or_output"}
        prices = {"input": rates["input"], "output": rates["output"],
                  "read": rates["cache_read"] if rates["cache_read"] is not None
                  else rates["input"],
                  "write": rates["cache_write"] if rates["cache_write"] is not None
                  else rates["input"]}
    if prices is None:
        return {"state": "invalid", "prices": None, "observed_at": observed}
    if _text(row.get("price_source")) == PRICE_SOURCE_CONFIGURED:
        return {"state": "configured", "prices": prices, "observed_at": observed,
                "tariff": tariff_evidence}
    if observed is None or float(now) - observed > float(ttl):
        # 无时间戳/过期：无法证明是「请求发生时」有效价目 → 不参与自动换路
        return {"state": "stale", "prices": prices, "observed_at": observed,
                "tariff": tariff_evidence}
    return {"state": "fresh", "prices": prices, "observed_at": observed,
            "tariff": tariff_evidence}


def _market_price(context, station_id, model, *, now, ttl) -> dict:
    """价格证据状态：missing/invalid/stale/configured/fresh + USD/1M 单价。

    configured 的 observed_at 只是配置 mtime，与 stale 同权：只解释/提案（见 _price_usable）。
    """
    return _row_price_state(_market_row(context, station_id, model), now=now, ttl=ttl)


def _price_usable(price) -> bool:
    """价格证据能否支撑自动动作：只有 fresh 可以；stale 与 configured 只解释/提案。"""
    return str((price or {}).get("state")) == "fresh"


def _balance_state(context, station_id, *, now, ttl) -> dict:
    """同站余额新鲜度（≤2h）：fresh/stale/exhausted/unknown/missing。
    fresh 只认有限且 >0 的金额；未知一律 unknown + None，绝不按 0 猜「有钱」。"""
    snap = _pick(context, "balance", default={}) or {}
    rec = snap.get(station_id) if isinstance(snap, dict) else None
    if not isinstance(rec, dict):
        return {"state": "missing", "balance_usd": None, "age_s": None}
    bal = _num(rec.get("balance_usd"))
    imported = _ts(rec.get("imported_at"))
    if imported is None:
        return {"state": "missing", "balance_usd": bal, "age_s": None}
    age = float(now) - imported
    if age > float(ttl):
        return {"state": "stale", "balance_usd": bal, "age_s": age}
    if bal is None:
        # 时间新、金额不可读：既不是 fresh（可换入）也不是 exhausted（已知欠费）
        return {"state": "unknown", "balance_usd": None, "age_s": age}
    if bal <= 0:
        return {"state": "exhausted", "balance_usd": bal, "age_s": age}
    return {"state": "fresh", "balance_usd": bal, "age_s": age}


# denylist 硬排除面的已登记契约键（与 `billing_switch.load_fallback` 同一份 schema：
# {stations: list[str], suppliers: list[str], channels: list[int>0]}）。
DENYLIST_FIELDS = ("stations", "suppliers", "channels")


def _norm_denylist(raw, *, tolerant_ids: bool = False) -> tuple[dict, str | None]:
    """denylist 声明归一 → ({stations, suppliers, channels}, error|None)。

    缺席/缺字段 = 空列表；未知键/类型错 = error，绝不静默丢一条人工屏蔽。
    tolerant_ids 只给消费侧（guard 投影把渠道 id 转成字符串）。
    """
    empty = {"stations": [], "suppliers": [], "channels": []}
    if not isinstance(raw, dict):
        return empty, "denylist_not_object"
    out = {"stations": [], "suppliers": [], "channels": []}
    for key in raw:
        if str(key) not in DENYLIST_FIELDS:
            return empty, "denylist_unknown_key:{0}".format(key)
    for key in DENYLIST_FIELDS:
        if key not in raw:
            continue
        values = raw.get(key)
        if values is None:
            return empty, "denylist_{0}_null".format(key)
        if not isinstance(values, (list, tuple)):
            return empty, "denylist_{0}_not_list".format(key)
        for item in values:
            if key == "channels":
                cid = _channel_id(item) if tolerant_ids else (
                    item if isinstance(item, int) and not isinstance(item, bool) else None)
                if cid is None or cid <= 0:
                    return empty, "denylist_channels_not_positive_int"
                value = cid
            else:
                value = _text(item)
                if value is None:
                    return empty, "denylist_{0}_not_str".format(key)
            if value not in out[key]:
                out[key].append(value)
    return out, None


def _denylist(context) -> dict:
    """硬排除面（站/供应商/渠道）：denylist 不因白名单豁免（策略排除，不是观测态）。

    来源：context["denylist"] 优先，缺席读 context["fallback"]["denylist"]。
    类型错 → error，调用方必须 fail-closed，绝不把「读不懂」当「没有排除」。
    """
    ctx = context if isinstance(context, dict) else {}
    raw = _pick(ctx, "denylist", default=None)
    tolerant_ids = raw is not None
    if raw is None:
        fb = _pick(ctx, "fallback", default=None)
        if isinstance(fb, dict):
            if fb.get("denylist_error"):
                # 已归一的回退表声明非法：名单读不懂 = unknown（fail-closed），不回退成空集
                return {"stations": set(), "suppliers": set(), "channels": set(),
                        "error": _text(fb.get("denylist_error"))}
            if "denylist" in fb:
                raw = fb.get("denylist")
                tolerant_ids = False
    out = {"stations": set(), "suppliers": set(), "channels": set(), "error": None}
    if raw is None and (not isinstance(ctx.get("fallback"), dict)
                        or "denylist" not in ctx["fallback"]):
        return out
    norm, error = _norm_denylist(raw, tolerant_ids=tolerant_ids)
    if error is not None:
        out["error"] = error
        return out
    out["stations"] = set(norm["stations"])
    out["suppliers"] = set(norm["suppliers"])
    out["channels"] = set(norm["channels"])
    return out


def _market_unhealthy(row: dict) -> str | None:
    """市场快照行的健康资格门（归属站适配器；L1 自动 pin 是生产执行，坏渠道绝不进池）。"""
    return adapters.adapter_for(adapters.A6API_STATION).market_unhealthy(row)


def _ranker_rows(market_rows, model, *, station=None, now=None):
    """市场快照行 → rank_pin_candidates 认的行（只翻译键，不排序）。

    缺 recent_success_rate 的渠道不臆造成功率：ranker 会排除它，绝不因缺证据自动剔除。
    """
    out = []
    for row in market_rows or []:
        if not isinstance(row, dict):
            continue
        if _text(row.get("model")) != model:
            continue
        if station is not None and _row_station(row) != station:
            continue
        cid = _channel_id(row.get("channel", row.get("channel_id")))
        if cid is None:
            continue
        bridged = {
            "model_name": model, "channel_id": cid,
            "pricing_currency": row.get("pricing_currency") or "USD",
            "pricing_unit": row.get("pricing_unit") or "per_1m_tokens",
            "charge_type": row.get("charge_type") or "per_token",
        }
        for key in ("input_price_micros", "output_price_micros",
                    "cache_read_price_micros", "cache_write_price_micros",
                    "recent_success_rate", "last_sample_at", "cache_hit_rate_24h",
                    "cache_hit_state", "supplier", "ratio", "listing_availability",
                    "supplier_channel_disabled", "user_channel_disabled", "status",
                    "sample_count"):
            if row.get(key) is not None:
                bridged[key] = row[key]
        if "tariff" in row:
            resolved = _row_price_state(row, now=now, ttl=MARKET_TTL_S)
            if not _price_usable(resolved):
                continue
            for key, field in (("input", "input_price_micros"),
                               ("output", "output_price_micros"),
                               ("read", "cache_read_price_micros"),
                               ("write", "cache_write_price_micros")):
                bridged[field] = resolved["prices"][key] * 1_000_000
        out.append(bridged)
    return out


def _approved_pins(model, *, current_pins=None):
    """自动面的批准集：只有「当前 live pins」一个来源。

    有 live pins 即批准集（只能在其内重排/剔除）；没有 → unknown=True（只提案）。
    """
    if current_pins is None:
        return [], None, True
    live = [cid for cid in (_channel_id(x) for x in (current_pins or []))
            if cid is not None]
    return sorted(set(live)), "current_pins", False


def _channel_cache_slot(context, fallback, model, field: str) -> dict:
    """context["channel_cache_hits"] 的单字段面（hits/missing）→ 该目标模型的 {channel_id: 值}。

    上游可存完整 measured 报告（hits+missing+groups…，见 billing_guard
    context 投影）也可存旧式裸 hits dict；完整报告按字段解包，裸 dict 只认
    hits 面（missing 恒空）。模型身份只走显式别名，歧义渠道丢弃。
    """
    raw = _pick(context, "channel_cache_hits", default=None)
    if not isinstance(raw, dict) or not raw:
        return {}
    if isinstance(raw.get("hits"), dict) and any(k in raw for k in ("groups", "skipped", "min_events")):
        raw = raw.get(field) if isinstance(raw.get(field), dict) else {}
    elif field != "hits":
        return {}
    fallback = fallback if isinstance(fallback, dict) else {}
    canonical = _text(canonical_model(fallback, model))
    if canonical is None:
        return {}
    merged: dict = {}
    conflicting: set = set()
    for key, slot in raw.items():
        if not isinstance(slot, dict):
            continue
        if _text(canonical_model(fallback, key)) != canonical:
            continue
        for raw_cid, rate in slot.items():
            cid = _channel_id(raw_cid)
            value = _num(rate)
            if cid is None or value is None:
                continue
            value = max(0.0, min(1.0, value))
            if cid in merged and abs(merged[cid] - value) > 1e-9:
                conflicting.add(cid)
                continue
            merged[cid] = value
    for cid in conflicting:
        merged.pop(cid, None)
    return merged


def _channel_cache_hits(context, fallback, model) -> dict:
    """context["channel_cache_hits"] → 该目标模型的 {channel_id: 实测命中}（兼容完整报告与旧裸 dict）。"""
    return _channel_cache_slot(context, fallback, model, "hits")


def _channel_cache_missing(context, fallback, model) -> dict:
    """context["channel_cache_hits"]（完整报告）→ 该目标模型的 {channel_id: cache_read 缺失率}。"""
    return _channel_cache_slot(context, fallback, model, "missing")


def _channel_cache_measured(context, fallback, model) -> dict:
    """该目标模型的完整 measured 面（hits+missing）→ rank_pin_candidates 的 measured_hit。

    键恒为入参 `model`（rank_pin_candidates 按行 model_name 查）；空证据 → {}。
    """
    hits = _channel_cache_hits(context, fallback, model)
    missing = _channel_cache_missing(context, fallback, model)
    if not hits and not missing:
        return {}
    return {"hits": ({model: hits} if hits else {}),
            "missing": ({model: missing} if missing else {}),
            "groups": [], "skipped": {}, "min_events": MEASURED_HIT_MIN_EVENTS}


def layer1_pool(verdicts, model, context=None, *, topk: int = PIN_TOPK,
                now=None, workload=None) -> dict:
    """L1 池提案（A6API 内部渠道重建）：批准集内按缓存折合有效费用取 topk。

    排序唯一来源是 rank_pin_candidates；本层只做资格门（观测态/denylist/健康/价格）与
    批准集门（只能剔除重排，新便宜渠道只进 new_candidates；未知批准集必须只提案）。
    """
    ctx = context if isinstance(context, dict) else {}
    now_ts = _num(now if now is not None else ctx.get("now"))
    # a6api_auto_pool 只开启 L1 周期复核；自动候选仍严格受批准集约束。
    topk = min(5, max(1, int(topk)))
    entries = (verdicts or {}).get("channels") or {}
    wl = set(whitelist_ids(verdicts))
    deny_states = set(POOL_DENY_STATES)
    sink_states = set(SINK_STATES)
    blacklisted = set()
    for e in entries.values():
        if isinstance(e, dict) and e.get("state") == "blacklist":
            cid = _channel_id(e.get("channel"))
            if cid is not None:
                blacklisted.add(cid)
    deny = _denylist(ctx)
    market = {}
    for row in _market_rows(ctx):
        if _text(row.get("model")) != model:
            continue
        if _row_station(row) != adapters.A6API_STATION:
            continue
        cid = _channel_id(row.get("channel", row.get("channel_id")))
        if cid is None:
            continue
        ts = _ts(row.get("observed_at", row.get("ts"))) or 0.0
        if cid not in market or ts >= market[cid][0]:
            market[cid] = (ts, row)

    excluded: list[dict] = []
    # ---- 观测态资格 + 出池图（决策层判据，不是排序）
    state_of: dict[int, str] = {}
    entry_of: dict[int, dict] = {}
    for e in entries.values():
        if not isinstance(e, dict) or str(e.get("model")) != model:
            continue
        cid = _channel_id(e.get("channel"))
        if cid is None or cid in state_of:
            continue
        state_of[cid] = str(e.get("state") or "allow")
        entry_of[cid] = e
    blocked: set[int] = set()
    for cid, state in state_of.items():
        sup = _text((entry_of.get(cid) or {}).get("supplier"))
        if cid in deny["channels"]:
            blocked.add(cid)
            excluded.append({"channel": cid, "supplier": sup, "why": "denylist"})
            continue
        if (state in deny_states or cid in blacklisted) and cid not in wl:
            blocked.add(cid)
            excluded.append({"channel": cid, "supplier": sup,
                             "why": "state_{0}".format(state)})
    for cid, (ts, row) in market.items():
        sup = _text(row.get("supplier") or row.get("supplier_id"))
        if cid in deny["channels"] or (sup and sup in deny["suppliers"]):
            blocked.add(cid)
            excluded.append({"channel": cid, "supplier": sup, "why": "denylist"})
            continue
        why = _market_unhealthy(row)
        if why is not None:
            blocked.add(cid)
            excluded.append({"channel": cid, "supplier": sup, "why": why})
            continue
        prices = _unit_prices(row)
        if prices is None:
            blocked.add(cid)
            excluded.append({"channel": cid, "supplier": sup, "why": "price_invalid"})
            continue
        if _row_price_state(row, now=now_ts if now_ts is not None else 0,
                            ttl=MARKET_TTL_S)["state"] != "fresh":
            blocked.add(cid)
            excluded.append({"channel": cid, "supplier": sup, "why": "price_{0}".format(
                _row_price_state(row, now=now_ts if now_ts is not None else 0,
                                 ttl=MARKET_TTL_S)["state"])})

    # ---- 批准集（自动面唯一可改动的集合）
    approved, approved_source, approved_unknown = _approved_pins(
        model, current_pins=_current_pins(ctx, model))
    if deny.get("error"):
        # 名单读不懂 = 不知道哪些渠道被人工屏蔽：自动面弃权（不猜「没有排除」）
        approved_unknown = True
        excluded.append({"channel": None, "supplier": None,
                         "why": "denylist_invalid:{0}".format(deny["error"])})
    live_ok = [cid for cid in approved if cid not in blocked]

    # ---- 排序：唯一源 = rank_pin_candidates（Layer 1 a6api_pool_gates，零反向导入 CLI）
    try:
        from . import a6api_pool_gates as route_pin
    except Exception as exc:  # noqa: BLE001 — 排序源不可读：不猜次序，只提案
        return {"pins": [], "ranked": [], "excluded": excluded,
                "considered": len(excluded), "approved": approved,
                "approved_source": approved_source, "approved_unknown": True,
                "new_candidates": [], "denylist_error": deny.get("error"),
                "error": "{0}: {1}".format(type(exc).__name__, exc)}
    selection = route_pin.rank_pin_candidates(
        _ranker_rows(_market_rows(ctx), model, station=adapters.A6API_STATION, now=now_ts),
        model, workload=workload,
        measured_hit=_channel_cache_measured(ctx, ctx.get("fallback"), model)
        or None, topk=topk)
    ranked_ids = [c["channel_id"] for c in selection.get("candidates") or []]
    for item in selection.get("excluded") or []:
        if item.get("why") != "denylist":  # denylist 已在上面记过（含站/供应商面）
            excluded.append({"channel": item.get("channel_id"), "supplier": None,
                             "why": item.get("why")})
    order = {cid: idx for idx, cid in enumerate(ranked_ids)}
    # 沉底态殿后：降权不出池，但绝不排在 allow 之前（B 语义）
    def _sort_key(cid):
        state = state_of.get(cid, "allow")
        sink = 1 if state in sink_states else 0
        return (sink, order.get(cid, len(order)), cid)

    approved_sorted = sorted(live_ok, key=_sort_key)
    # 自动面严格限制在批准集：只允许健康/价格/名单门对已批准渠道做剔除与重排。
    # 市场排名之外的新渠道留在 new_candidates，等待人工批准后才可进入 pin 集。
    pads = [cid for cid in sorted(wl)
            if cid not in approved_sorted and cid not in blocked]
    ranked = approved_sorted + pads
    # live pins 未知 = 批准集不可证：自动面**弃权**（不凭 override 清单猜「当前池」，
    # 也绝不引入市场渠道）。调用方据此只提案/继续走 L2–L4。
    pins = ranked[:topk] if ranked and not approved_unknown else []
    approved_set = set(approved)
    new_candidates = [cid for cid in ranked_ids
                      if cid not in approved_set and cid not in blocked
                      and cid not in wl]
    return {"pins": pins, "ranked": ranked, "excluded": excluded,
            "considered": len(ranked) + len(excluded), "approved": approved,
            "approved_source": approved_source, "approved_unknown": approved_unknown,
            "new_candidates": new_candidates,
            # 名单读不懂时 approved_unknown=True（自动面弃权），error 供卡片/审计直读
            "denylist_error": deny.get("error"),
            # 实测命中证据（该模型、该组渠道）：来源=context["channel_cache_hits"]
            # 的显式别名解析结果；空 = 没有本目标的渠道级证据（排序回落声明命中）。
            "channel_cache_hits": _channel_cache_hits(ctx, ctx.get("fallback"), model)}



def _norm_fallback(data) -> dict:
    """v1/v2 回退表 → 只暴露已登记契约键（未知键/注记忽略，不猜语义）。

    denylist 必须原样保留给 _denylist/denylist_context；类型错落 denylist_error。
    """
    out = {"schema_version": 1, "roles": {}, "models": {}, "stations": {},
           "policy": {}, "denylist": {"stations": [], "suppliers": [], "channels": []},
           "denylist_error": None, "error": None}
    if not isinstance(data, dict):
        out["error"] = "fallback_not_object"
        return out
    version = data.get("schema_version")
    if isinstance(version, int) and not isinstance(version, bool):
        out["schema_version"] = version
    for key in ("roles", "models", "stations", "policy"):
        val = data.get(key)
        if isinstance(val, dict):
            out[key] = val
    if "denylist" in data:
        out["denylist"], out["denylist_error"] = _norm_denylist(data.get("denylist"))
    return out


def _layer_policy_keys(mapping) -> dict:
    """policy 映射 → 只取分层已登记键（其余注记/扩展键忽略，不猜语义）。"""
    if not isinstance(mapping, dict):
        return {}
    return {key: mapping[key] for key in LAYER_POLICY_KEYS if key in mapping}


def _raw_policy_block(path) -> dict:
    """回退表 JSON 的 policy 原始块（分层 policy 单一真源；load_fallback 不暴露它）。

    读不到/坏 JSON → {}（缺键由 layer_policy 兜底并记 source=default）。
    """
    text = _text(path)
    if text is None:
        return {}
    try:
        data = json.loads(Path(text).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return _layer_policy_keys(data.get("policy") if isinstance(data, dict) else None)


def _fallback_data(context) -> dict:
    """回退表：context 注入优先，缺省读仓库真源（billing_switch.load_fallback）。

    读不到/损坏 → {"error": ...}（L2/L3 记 swap_unavailable，不猜替代）。
    """
    raw = _pick(context, "fallback")
    if isinstance(raw, dict):
        out = _norm_fallback(raw)
        out["layer_policy"] = _layer_policy_keys(raw.get("policy"))
        return out
    try:
        from . import billing_switch
        data = billing_switch.load_fallback(raw) if raw is not None else billing_switch.load_fallback()
    except Exception as exc:  # noqa: BLE001 — 缺表=swap_unavailable，不中断编排
        return {"schema_version": 1, "roles": {}, "models": {}, "stations": {},
                "policy": {}, "layer_policy": {},
                "error": "{0}: {1}".format(type(exc).__name__, exc)}
    out = _norm_fallback(data)
    # 磁盘形态：policy 原始块直读（billing_switch 投影会丢掉 cross_model_roles）
    out["layer_policy"] = (_raw_policy_block(data.get("path"))
                           or _layer_policy_keys(out.get("policy")))
    return out


def layer_policy(policy=None, fallback_policy=None) -> dict:
    """分层 policy：模块默认 ← guard policy ← 回退表 policy（只认已登记键）。

    非法值 → ValueError（显式失败不猜值）；要键来源用 layer_policy_with_sources。
    """
    return layer_policy_with_sources(policy, fallback_policy)[0]


def layer_policy_with_sources(policy=None, fallback_policy=None) -> tuple[dict, dict]:
    """→ (合成 policy, {key: 来源})；来源 ∈ default / caller_policy / fallback_json。

    回退表给了该键就以它为准；来源必须外显（policy_sources + policy_default:<key>）。
    """
    out = {"cross_model_allow": {}, "cross_model_roles": [],
           "price_evidence_ttl_s": MARKET_TTL_S,
           "balance_ttl_s": BALANCE_TTL_S,
           "route_budget_timezone": ROUTE_BUDGET_TZ,
           "canary_enabled": bool(DEFAULT_LAYER_POLICY["canary_enabled"]),
           "overlay_ttl_s": int(DEFAULT_LAYER_POLICY["overlay_ttl_s"]),
           "optimization_scan_enabled": bool(
               DEFAULT_LAYER_POLICY["optimization_scan_enabled"])}
    out["a6api_auto_pool"] = DEFAULT_LAYER_POLICY["a6api_auto_pool"]
    for key in BUDGET_NUMERIC_KEYS + QUALITY_NUMERIC_KEYS:
        out[key] = DEFAULT_LAYER_POLICY[key]
    sources = {key: "default" for key in LAYER_POLICY_KEYS}
    for role, models in DEFAULT_LAYER_POLICY["cross_model_allow"].items():
        out["cross_model_allow"][role] = list(models)
    out["cross_model_roles"] = list(DEFAULT_LAYER_POLICY["cross_model_roles"])
    for label, src in (("caller_policy", policy), ("fallback_json", fallback_policy)):
        if not isinstance(src, dict):
            continue
        if "cross_model_roles" in src:
            roles = src["cross_model_roles"]
            if not isinstance(roles, (list, tuple)) or not all(
                    isinstance(r, str) and r for r in roles):
                raise ValueError("layer policy.cross_model_roles 非角色名列表: {0!r}".format(roles))
            out["cross_model_roles"] = [str(r) for r in roles]
            sources["cross_model_roles"] = label
        for key in ("price_evidence_ttl_s", "balance_ttl_s"):
            if key not in src:
                continue
            val = src[key]
            if isinstance(val, bool) or not isinstance(val, (int, float)) or val <= 0:
                raise ValueError("layer policy.{0} 非法: {1!r}".format(key, val))
            out[key] = int(val)
            sources[key] = label
        # 预算/质量门（§2.1/§2.4）：金额=正有限数、计数/秒=正整数、比率∈[0,1]。
        # 非法值一律显式失败（把 0 或字符串悄悄当「关闭闸门」会让上限形同虚设）。
        for key in BUDGET_NUMERIC_KEYS:
            if key not in src:
                continue
            val = _policy_number(src[key], key)
            if val <= 0:
                raise ValueError("layer policy.{0} 非法: {1!r}".format(key, src[key]))
            out[key] = val if key in BUDGET_FLOAT_KEYS else int(val)
            sources[key] = label
        for key in QUALITY_NUMERIC_KEYS:
            if key not in src:
                continue
            val = _policy_number(src[key], key)
            if key in QUALITY_RATIO_KEYS:
                if not 0 <= val <= 1:
                    raise ValueError(
                        "layer policy.{0} 必须在 [0,1]: {1!r}".format(key, src[key]))
                out[key] = val
            else:
                if val <= 0:
                    raise ValueError(
                        "layer policy.{0} 非法: {1!r}".format(key, src[key]))
                out[key] = int(val)
            sources[key] = label
        if "route_budget_timezone" in src:
            tz = src["route_budget_timezone"]
            if not isinstance(tz, str) or tz.strip() != ROUTE_BUDGET_TZ:
                raise ValueError(
                    "layer policy.route_budget_timezone 只支持 {0}: {1!r}".format(
                        ROUTE_BUDGET_TZ, tz))
            out["route_budget_timezone"] = ROUTE_BUDGET_TZ
            sources["route_budget_timezone"] = label
        if "canary_enabled" in src:
            flag = src["canary_enabled"]
            if not isinstance(flag, bool):
                raise ValueError(
                    "layer policy.canary_enabled 非法: {0!r}".format(flag))
            out["canary_enabled"] = flag
            sources["canary_enabled"] = label
        if "optimization_scan_enabled" in src:
            # 周期选优开关：只接受布尔——字符串 "false"/0 一律显式失败（静默按 falsy
            # 解释一个非布尔值，会让「配置写着开、行为却是关」永远查不出来）。
            flag = src["optimization_scan_enabled"]
            if not isinstance(flag, bool):
                raise ValueError(
                    "layer policy.optimization_scan_enabled 非法: {0!r}".format(flag))
            out["optimization_scan_enabled"] = flag
            sources["optimization_scan_enabled"] = label
        if "a6api_auto_pool" in src:
            flag = src["a6api_auto_pool"]
            if not isinstance(flag, bool):
                raise ValueError("layer policy.a6api_auto_pool 须为布尔值")
            out["a6api_auto_pool"] = flag
            sources["a6api_auto_pool"] = label
        if "overlay_ttl_s" in src:
            # 热 overlay 条目有效期：正整数且 ≥ OVERLAY_TTL_MIN_S（太短 = 发布即过期，
            # 等价于把 overlay 面关掉却假装发布过；静默夹值同样是「配置与行为不符」）。
            val = _policy_number(src["overlay_ttl_s"], "overlay_ttl_s")
            if val < OVERLAY_TTL_MIN_S:
                raise ValueError(
                    "layer policy.overlay_ttl_s 非法（须 ≥{0} 秒）: {1!r}".format(
                        OVERLAY_TTL_MIN_S, src["overlay_ttl_s"]))
            out["overlay_ttl_s"] = int(val)
            sources["overlay_ttl_s"] = label
        if "cross_model_allow" in src:
            allow = src["cross_model_allow"]
            if not isinstance(allow, dict):
                raise ValueError("layer policy.cross_model_allow 非对象: {0!r}".format(allow))
            table = {}
            for role, models in allow.items():
                if not isinstance(models, (list, tuple)) or not all(
                        isinstance(m, str) and m for m in models):
                    raise ValueError(
                        "layer policy.cross_model_allow[{0!r}] 非模型名列表".format(role))
                table[str(role)] = list(models)
            out["cross_model_allow"] = table
            sources["cross_model_allow"] = label
    return out, sources


def _primary_station(model, fallback) -> str:
    """模型的当前站：回退表 models.<model>.primary_station；缺声明 → a6api。

    只用于声明面（target 解析的源站排除）；诊断/动作身份必须走 _route_station()。
    """
    decl = (fallback.get("models") or {}).get(model) or {}
    return _station(decl.get("primary_station")) or A6API_STATION


def _verdict_station(verdicts, model) -> str | None:
    """verdicts 里该模型唯一出现的站（多个站并存 → None：不能任选一个当身份）。"""
    stations = set()
    for container in ("models", "channels"):
        for e in ((verdicts or {}).get(container) or {}).values():
            if not isinstance(e, dict) or _text(e.get("model")) != model:
                continue
            station = _station(e.get("station"))
            if station:
                stations.add(station)
    return next(iter(stations)) if len(stations) == 1 else None


def _route_station(verdicts, model, fallback, station_id=None) -> str | None:
    """诊断/动作的站身份：动作自带 → verdicts 条目（唯一）→ 回退表声明。

    三处都没有 → None（拒发电路）；绝不默认 a6api（会把别站结论落成 a6api 电路）。
    """
    station = _station(station_id) or _verdict_station(verdicts, model)
    if station:
        return station
    decl = (fallback.get("models") or {}).get(model) or {}
    return _station(decl.get("primary_station"))


def _model_block(context, model):
    """`context["model_providers"][model]` → 该模型所在 provider 块名（只认字符串）。"""
    table = _pick(context, "model_providers", default=None)
    block = table.get(model) if isinstance(table, dict) else None
    return block.strip() if isinstance(block, str) and block.strip() else None


def _provider_models(context):
    """context["provider_models"]：models.yml 的 {provider 块: 模型 id 集}；缺 → None。

    None = 未注入（旧路径不可证）；在场 = 块是否真实提供该模型必须由它证明。
    """
    raw = _pick(context, "provider_models", default=None)
    if not isinstance(raw, dict):
        return None
    out: dict[str, set] = {}
    for block, models in raw.items():
        if isinstance(models, str):
            models = [models]
        if not isinstance(models, (list, tuple, set)):
            continue
        names = {str(m) for m in models if isinstance(m, str) and m.strip()}
        out[str(block)] = names
    return out


def _block_match(block_models, model, aliases=()) -> str | None:
    """该块里真实登记的 wire 模型名（逐字 / 已登记别名 / 末段唯一命中）。

    多个候选同时命中 → None（歧义不猜）；执行器需要精确 wire 才能校验。
    """
    want = {str(model)}
    want |= {str(a) for a in aliases or () if isinstance(a, str) and a}
    exact = sorted({str(c) for c in (block_models or ()) if str(c) in want})
    if exact:
        # 逐字/别名命中优先：同块里另有共享末段的其它 wire 不构成歧义。
        return exact[0] if len(exact) == 1 else None
    tails = {w.rsplit("/", 1)[-1] for w in want}
    hits = sorted({str(c) for c in (block_models or ())
                   if str(c).rsplit("/", 1)[-1] in tails})
    return hits[0] if len(hits) == 1 else None


def _block_serves(block_models, model, aliases=()) -> bool:
    """该块是否真实提供该模型（`_block_match` 的布尔面，语义同源）。"""
    return _block_match(block_models, model, aliases) is not None


def _station_decl(fallback, station):
    """回退表 stations.<sid> 声明（不在表 → None：**站身份未登记**，不是「无 provider」）。"""
    sid = _station(station)
    if not sid:
        return None
    decl = (fallback.get("stations") or {}).get(sid)
    return decl if isinstance(decl, dict) else None


def _provider_ids(decl) -> list:
    return [p.strip() for p in ((decl or {}).get("provider_ids") or [])
            if isinstance(p, str) and p.strip()]


def _provider_of(station, fallback, model=None, context=None) -> str | None:
    """站 → provider 块名（只认字符串块名，绝不把 list str() 成 "['A6API']"）。

    顺序：绑定投影 → provider_ids（单块即它，多块按库存唯一命中）→ 站名原样。
    判不出（多块站无投影/命中不唯一）→ None，绝不取「首块」写错面。
    """
    sid = _station(station)
    decl = _station_decl(fallback, station)
    ids = _provider_ids(decl)
    mapped = _model_block(context, model)
    if mapped is not None and (not ids or mapped in ids):
        return mapped
    if len(ids) == 1:
        return ids[0]
    if ids:
        inventory = _provider_models(context)
        if inventory is None or model is None:
            return None
        aliases = ((decl or {}).get("aliases") or {}).get(model) or ()
        hits = [block for block in ids
                if _block_serves(inventory.get(block), model, aliases)]
        return hits[0] if len(hits) == 1 else None
    if sid == A6API_STATION:
        return A6API_PROVIDER
    return _text(station) or None


def _breaker_provider(st, station, model) -> tuple:
    """电路身份：源 provider 块名 → (块名, wire 登记名, blocked_by)。

    电路身份必须是 models.yml 块名且真实提供该模型，否则永不命中；站未登记 →
    unknown_station（绝不默认 a6api）。库存未注入只做块名解析档，不额外否决。
    """
    decl = _station_decl(st["fallback"], station)
    if decl is None:
        return None, None, "unknown_station"
    block = _provider_of(station, st["fallback"], model, st["context"])
    if not block:
        return None, None, "no_provider_binding"
    inventory = _provider_models(st["context"])
    if inventory is None:
        # 库存未注入 = 旧路径不可证：块名可解析就放行，wire 精确性交给执行器复核。
        return block, None, None
    block_models = inventory.get(block)
    if block_models is None:
        return None, None, "unregistered_provider"
    aliases = (decl.get("aliases") or {}).get(model) or ()
    wire = _block_match(block_models, model, aliases)
    if wire is None:
        return None, None, "no_provider_binding"
    # 电路条目 model 用**请求面名字**（relay seam/manifest key），执行器另收精确 wire
    # 校验 models.yml 登记（billing_switch._breaker_target）；两者缺一都不可执行。
    return block, wire, None


def _swap_provider(context, station, model, fallback) -> str | None:
    """换路动作的源 provider 身份：绑定投影 → 单块站/别名命中；判不出 → None。

    动作 provider_id 必须是 models.yml 块名；判不出就不写（绝不取「首块」）。
    """
    return _provider_of(station, fallback, model, context)


def _models_on_station(fallback, station) -> list[str]:
    sid = _station(station)
    out = []
    for model, decl in sorted((fallback.get("models") or {}).items()):
        if isinstance(decl, dict) and _station(decl.get("primary_station")) == sid:
            out.append(str(model))
    return out


def _production_shape(context) -> bool:
    """生产形态：context 已注入 models.yml 投影（model_providers/provider_models）。

    runner 一定同时注入 binding_roles；只有投影在场而绑定表整个缺席才算「绑定面不可证」。
    """
    for key in ("model_providers", "provider_models"):
        if isinstance(_pick(context, key, default=None), dict):
            return True
    return False


def _binding_gap(context) -> str | None:
    """生产形态缺 binding_roles → 缺口原因串（不产 switch target）；None=可解析。

    无生产投影且无 binding_roles = 无绑定面（调用点 bound=None → faces 空 → binding_unavailable）。
    """
    if isinstance(_pick(context, "binding_roles", default=None), dict):
        return None
    return "binding_roles_missing" if _production_shape(context) else None


def _binding_faces(context, model, *, allow_roles=None, prefer_roles=None):
    """该模型的真实绑定面 [{role, locator, provider}]；None=binding_roles 未注入。

    动作绑定只能取自这里（「角色名 == 模型」的旧推断会让 locator 与 model 不一致）。
    跨模型硬 deny 由调用点用 billing_guard.cross_model_block 判，不在这里一刀切。
    """
    table = _pick(context, "binding_roles", default=None)
    if not isinstance(table, dict):
        return None
    return [{"role": row["role"], "locator": row["locator"],
             "provider": row.get("provider")}
            for row in _guard().binding_rows(
                table, model, allow_roles=allow_roles, prefer_roles=prefer_roles)]


def _select_faces(st, faces):
    """→ (选中面, 同角色其它面)：默认每模型一条动作（最优角色首个面）；
    `multi_binding` 才返回全部绑定面（诊断/回填用，绝不自动多写）。"""
    if st.get("multi_binding"):
        return list(faces), []
    groups: dict = {}
    order: list = []
    for face in faces:
        role = face["role"]
        if role not in groups:
            groups[role] = []
            order.append(role)
        groups[role].append(face)
    if not order:
        return [], []
    first = groups[order[0]]
    return first[:1], first[1:]


def _source_bound_faces(fallback, station_id, faces):
    """把绑定面限定到源站自己的 provider 块：→ (kept, unproven)。

    face.provider 不在源站 provider_ids 里就不是这条路由的绑定面；归属不可证一律
    unproven（调用方不出动作 binding_source_unproven），绝不按「同模型」就近猜。
    """
    ids = set(_provider_ids(_station_decl(fallback, station_id)))
    kept, unproven = [], []
    for face in faces or []:
        provider = _text(face.get("provider"))
        if ids and provider is not None and provider in ids:
            kept.append(face)
        else:
            unproven.append(face)
    return kept, unproven


def _provider_station(provider, stations_tbl):
    """provider 块 → 已登记 operator station_id（stations[*].provider_ids 反查）。"""
    if not provider:
        return None
    for sid, decl in (stations_tbl or {}).items():
        ids = (decl or {}).get("provider_ids") if isinstance(decl, dict) else None
        if isinstance(ids, list) and provider in ids:
            return _station(sid)
    return None


def _registered_station(alt, stations_tbl):
    """候选 → 已登记 operator station_id；未登记 → None（station/provider 两种写法都认）。"""
    decl = _row_station(alt)
    if decl and _station(decl) in {_station(k) for k in (stations_tbl or {})}:
        return _station(decl)
    provider = _text(alt.get("provider_id")) or _text(alt.get("provider"))
    return _provider_station(provider, stations_tbl)


def resolve_targets(fallback, policy=None, binding_roles=None, provider_models=None) -> dict:
    """gate 的 switch 目标解析（契约：switch 必须带 target+locator，绝不编造）。

    同模型异站要 semantics=="equivalent"；跨模型要在 cross_model_allow[role]。公共硬条件：
    provider 已登记、模型真实存在、目标站 ≠ 当前站；无合法目标 → 空 dict。
    binding_roles 在场时逐模型解析并随带 locator；生产形态缺绑定投影 → 恒空。
    """
    pol = policy if isinstance(policy, dict) else {}
    if isinstance(provider_models, dict) and provider_models and binding_roles is None:
        # 生产投影在场（models.yml 库存）但绑定表整个缺席：绑定面不可证 → 不产 target。
        # 旧路径（既无投影也无绑定）保持下面的角色派生历史行为不动。
        return {}
    allowed_roles = [str(r) for r in (pol.get("cross_model_roles")
                                      or DEFAULT_LAYER_POLICY["cross_model_roles"])]
    models_tbl = fallback.get("models") or {}
    stations_tbl = fallback.get("stations") or {}
    roles_tbl = fallback.get("roles") or {}
    out: dict = {}

    def _model_exists(model):
        decl = models_tbl.get(model)
        return isinstance(decl, dict) and bool(_text(decl.get("primary_station")))

    def _node(alt, role, *, exclude_station):
        provider = (_text(alt.get("provider_id")) or _text(alt.get("provider"))
                    or _text(alt.get("station")))
        target_model = _text(alt.get("model"))
        if not provider or not target_model:
            return None
        station_id = _registered_station(alt, stations_tbl)
        if station_id is None or station_id == exclude_station:
            return None
        if not _model_exists(target_model):
            return None
        return {"provider_id": provider, "model": target_model, "role": role}

    def _resolve(model, role, *, exclude_station, provider=None, provider_models=None):
        alts = [a for a in list((models_tbl.get(model) or {}).get("alternates") or [])
                + list((roles_tbl.get(role) or {}).get("alternates") or [])
                if isinstance(a, dict)]
        # 仅保留同模型 wire 等价异站（L2 station_swap）；跨模型 role_swap 已删除。
        for alt in alts:
            if _text(alt.get("model")) != model:
                continue
            if _text(alt.get("semantics")) != "equivalent":
                continue
            node = _node(alt, role, exclude_station=exclude_station)
            if node is not None:
                return node
        return None

    provider_models = _provider_models({"provider_models": provider_models}) \
        if isinstance(provider_models, dict) else None
    for role, model, locator, provider in _source_bindings(roles_tbl, allowed_roles,
                                                           binding_roles):
        station_id = _primary_station(model, fallback)
        node = _resolve(model, role, exclude_station=station_id, provider=provider,
                        provider_models=provider_models)
        if node is None:
            continue
        if locator is not None:
            node = dict(node, locator=locator)
        out.setdefault("model:{0}".format(model), node)
        # 站级批量换由 gate 按受影响模型逐条展开：每站每可承载模型一条
        # `station:<sid>:<model>`（target 精确到模型），`station:<sid>` 继续保留为该站
        # 首个模型节点以兼容旧调用/旧 gate（v1 行为不回退）。
        out.setdefault("station:{0}:{1}".format(station_id, model), node)
        out.setdefault("station:{0}".format(station_id), node)
    return out


def _source_bindings(roles_tbl, allowed_roles, binding_roles):
    """→ [(role, model, locator|None, provider|None)]：每个源模型只取真实绑定它的角色。

    binding_roles 缺失 = 旧路径（按 cross_model_roles 取回退表角色，locator 由 gate 派生）；
    在场 = 严格路径（逐模型选一个绑定角色，优先 allowed_roles）。无绑定 → 不产 target。
    """
    if not isinstance(binding_roles, dict):
        picks = []
        for role in allowed_roles:
            model = _text((roles_tbl.get(role) or {}).get("model"))
            if model is not None:
                picks.append((role, model, None, None))
        return picks
    picks = []
    for model in sorted(str(m) for m in binding_roles):
        choice = _guard().select_binding(binding_roles, model,
                                         prefer_roles=allowed_roles)
        if choice is None:
            continue
        picks.append((choice["role"], model, choice["locator"], choice.get("provider")))
    return picks


def _gate_context(context, fallback, policy) -> dict:
    """gate 的 context：只补 targets（调用方注入优先），不改调用方 dict。

    binding_roles 在场时按真实绑定逐模型解析；缺绑定投影 → targets 恒空（只出
    swap_unavailable，绝不发无真实绑定的 switch）。
    """
    ctx = dict(context) if isinstance(context, dict) else {}
    if "targets" not in ctx:
        if _binding_gap(ctx):
            ctx["targets"] = {}
        else:
            ctx["targets"] = resolve_targets(
                fallback, policy, binding_roles=ctx.get("binding_roles"),
                provider_models=ctx.get("provider_models"))
    return ctx


def _capabilities_declared(context) -> dict:
    """context["capabilities"] 的已声明表（缺失/非对象 → {}，即「无可证明的兼容性」）。"""
    table = _pick(context, "capabilities", default=None)
    return table if isinstance(table, dict) else {}


def _capability(context, station_id, provider_id, model):
    table = _capabilities_declared(context)
    if not table:
        return {}
    for key in ("{0}/{1}/{2}".format(station_id, provider_id, model),
                "{0}/{1}".format(station_id, provider_id), provider_id, station_id):
        val = table.get(key)
        if isinstance(val, dict):
            return val
    return {}


def _capability_conflict(source, candidate) -> tuple:
    """能力/边界不兼容 → (kind, reason)；kind ∈ {"reject","unknown"}，可接受 → (None,None)。

    双端都必须显式声明 protocol/images/context_window/max_output，任一缺 = unknown（只
    提案）；proven 不兼容 → reject；源声明的 tools/privacy/effort 必须目标也一致。
    """
    src = source or {}
    cand = candidate or {}
    def _positive(value):
        """能力数值必须**严格正**且有限：0/负数/非数都不是有效上限（0/0 不得互相证足）。"""
        num = _num(value)
        return num if num is not None and num > 0 else None
    for field in CAPABILITY_REQUIRED_FIELDS:
        if field in CAPABILITY_SUFFICIENCY_FIELDS:
            need = _positive(src.get(field))
            got = _positive(cand.get(field))
            if need is None:
                return "unknown", "capability_{0}_source_unknown".format(field)
            if got is None:
                return "unknown", "capability_{0}_target_unknown".format(field)
            if got < need:
                return "reject", "capability_{0}_insufficient".format(field)
            continue
        want = _text(src.get(field))
        have = _text(cand.get(field))
        if want is None:
            return "unknown", "capability_{0}_source_unknown".format(field)
        if have is None:
            return "unknown", "capability_{0}_target_unknown".format(field)
        if field == "images":
            if want != have and not (want == "text" and have == "image"):
                return "reject", "capability_images_insufficient"
            continue
        if want != have:
            return "reject", "capability_{0}_mismatch".format(field)
    for field in CAPABILITY_OPTIONAL_FIELDS:
        want = src.get(field)
        if want is None:
            continue
        have = cand.get(field)
        if have is None:
            return "unknown", "capability_{0}_target_unknown".format(field)
        if str(want) != str(have):
            return "reject", "capability_{0}_mismatch".format(field)
    return None, None


def _relay_coverage(context, fallback, station_id, model, canonical=None) -> tuple:
    """relay 是否真的承载该目标路由 → (True/False/None, 稳定短因|None)。

    真源 = context["relay_coverage"]（{站 uid: {模型: bool}}），键 = routes.json 的
    upstream + wire 名，模型侧认已注册别名。键缺失/非布尔/冲突都不构成承载证据。
    """
    table = _pick(context, "relay_coverage", default=None)
    if not isinstance(table, dict):
        return None, "relay_coverage_missing"
    sid = _station(station_id)
    slot = table.get(sid) if sid is not None else None
    if not isinstance(slot, dict):
        return None, "relay_coverage_missing"
    canonical = _text(canonical) or _text(canonical_model(fallback, model))
    names: list = []
    for name in (_text(model), canonical):
        if name is not None and name not in names:
            names.append(name)
    for wire in _station_alias_wires(fallback, sid, canonical):
        if wire not in names:
            names.append(wire)
    values = set()
    found = False
    for name in names:
        if name not in slot:
            continue
        found = True
        value = slot.get(name)
        if isinstance(value, bool):
            values.add(value)
        else:
            return None, "relay_coverage_unknown"
    if not found:
        return None, "relay_coverage_missing"
    if len(values) > 1:
        return None, "relay_coverage_unknown"
    if not values:
        return None, "relay_coverage_unknown"
    value = next(iter(values))
    return value, None if value else "relay_coverage_false"


def _target_state_blocked(st, station_id, provider_id, model, canonical) -> str | None:
    """目标侧模型级观测态硬排除（blacklist/hold/quarantine）→ 稳定短因；None=无排除。

    站必须逐字相同，模型按 canonical 匹配；模型级条目命中即否决整目标，渠道级条目只有
    当全部已知渠道都被否决才失格（白名单按池面口径豁免）。
    """
    verdicts = st.get("verdicts") if isinstance(st, dict) else None
    verdicts = verdicts if isinstance(verdicts, dict) else {}
    sid = _station(station_id)
    if sid is None:
        return None
    fallback = st.get("fallback") if isinstance(st, dict) else None
    wanted = {name for name in (_text(model), _text(canonical)) if name is not None}
    if not wanted:
        return None
    deny_states = set(POOL_DENY_STATES)
    blocked_states = {"blacklist": "target_state_blacklist",
                      "hold": "target_state_hold",
                      "quarantine": "target_state_quarantine"}

    def _same_model(name) -> bool:
        text = _text(name)
        if text is None:
            return False
        return text in wanted or _text(canonical_model(fallback, text)) in wanted

    for key, entry in (verdicts.get("models") or {}).items():
        if not isinstance(entry, dict):
            continue
        state = str(entry.get("state") or "allow")
        if state not in deny_states:
            continue
        text_key = str(key)
        if "|" in text_key:
            entry_station, _, entry_model = text_key.partition("|")
        else:
            # 旧键（裸模型名）：身份只认条目**显式**字段，绝不默认成 a6api 之类的
            # 「外来站」——那会把别的站的状态误算到本目标头上。
            entry_model = text_key
            entry_station = entry.get("station")
        if _station(entry_station) != sid or not _same_model(entry_model):
            continue
        return blocked_states.get(state, "target_state_blocked")
    channel_states: list = []
    for entry in (verdicts.get("channels") or {}).values():
        if not isinstance(entry, dict):
            continue
        entry_station = _station(entry.get("station")) \
            or _station(entry.get("supplier")) or A6API_STATION
        if entry_station != sid or not _same_model(entry.get("model")):
            continue
        cid = _channel_id(entry.get("channel"))
        state = str(entry.get("state") or "allow")
        if cid is None:
            # 模型级条目（无渠道可禁的真实形态，如 identity quarantine）→ 直接否决
            if state in deny_states:
                return blocked_states.get(state, "target_state_blocked")
            continue
        if cid in whitelist_ids(verdicts):
            continue
        channel_states.append(state)
    # 渠道面作用域：**任一**渠道判黑/隔离只由 L1 剔那个渠道，不否决整站；但该目标站
    # 的**全部已知渠道**都在否决态 ⇒ 没有可用渠道，整目标失格（不是「未知」）。
    if channel_states and all(state in deny_states for state in channel_states):
        for state in ("quarantine", "blacklist", "hold"):
            if state in channel_states:
                return blocked_states[state]
    return None


def _stability(context, station_id, provider_id) -> float:
    table = _pick(context, "stability", default={}) or {}
    if not isinstance(table, dict):
        return 0.0
    for key in ("{0}/{1}".format(station_id, provider_id), station_id, provider_id):
        val = _num(table.get(key))
        if val is not None:
            return max(0.0, min(1.0, val))
    return 0.0


def _current_pins(context, model):
    raw = _pick(context, "current_pins", default={}) or {}
    pins = raw.get(model) if isinstance(raw, dict) else None
    if pins is None:
        return None
    out = [c for c in (_channel_id(x) for x in pins) if c is not None]
    return sorted(out)


def _quality_rejection(quality, policy) -> tuple:
    """质量门判定（单一真源）→ (rejected|None, canary_allowed)。

    顺序：证据陈旧 → 样本不足（唯一可 canary 档）→ 成功率过低 → 部分流式失败过多。
    """
    pol = policy if isinstance(policy, dict) else DEFAULT_LAYER_POLICY
    quality = quality if isinstance(quality, dict) else {}
    if not quality.get("fresh") and quality.get("last_ts") is not None:
        # 有证据但全部早于窗口：不是「无样本」而是「陈旧」——先刷新证据再说
        return "quality_stale", False
    min_events = int(pol.get("target_quality_min_events",
                             DEFAULT_LAYER_POLICY["target_quality_min_events"]))
    rate = _num(quality.get("success_rate"))
    if int(_num(quality.get("requests")) or 0) < min_events or rate is None:
        # 证据不足/无可判结论：只允许有界 canary 或人工提案，绝不自动选中
        return ("quality_insufficient_samples",
                bool(pol.get("canary_enabled", True)))
    if rate < float(pol.get("target_success_min",
                            DEFAULT_LAYER_POLICY["target_success_min"])):
        # 100% 失败（全 503）也落在这里：0 < 0.90，换过去只会把钱继续打给坏路
        return "quality_success_low", False
    partial = _num(quality.get("partial_rate"))
    if partial is not None and partial > float(
            pol.get("target_partial_stream_max",
                    DEFAULT_LAYER_POLICY["target_partial_stream_max"])):
        # 顶层 2xx 但链路上反复流式中断：拿到结果不等于这条路可靠
        return "quality_partial_streams", False
    return None, False


def _overlay_finding(ctx, station, provider, model, canonical=None):
    """context["overlay_findings"] → 该 (站, provider, 模型) 的命中条目（否则 None）。

    键必须等于 _route_key，绝不升格到站级/模型级；target_model(canonical) 与 wire 两个
    键都查。stale（不可读/过旧）→ None：不构成豁免，也不构成健康证据。
    """
    table = _pick(ctx, "overlay_findings", default=None)
    if not isinstance(table, dict):
        return None
    if table.get("stale") is True:
        return None
    targets = table.get("targets")
    if not isinstance(targets, dict):
        return None
    sid = _station(station)
    pid = _text(provider)
    keys = [_route_key(sid, pid, _text(model))]
    if _text(canonical) and canonical != model:
        keys.append(_route_key(sid, pid, _text(canonical)))
    for key in keys:
        hit = targets.get(key)
        if isinstance(hit, dict):
            return hit
    return None


def _target_candidate(st, alt, *, source_station, source_model, cross_model):
    """单个回退候选 → 候选行；硬筛不过 → {"rejected": why}（不参与排序）。

    硬筛：denylist/语义等价/canonical 身份/目标观测态/relay 承载/价格新鲜/能力/余额/质量。
    未知证据 → auto_blocked（只提案）；未知质量 → quality_insufficient_samples。
    """
    ctx = st["context"]
    pol = st["policy"]
    now = st["now"]
    deny = _denylist(ctx)
    provider = (_text(alt.get("provider_id")) or _text(alt.get("provider"))
                or _text(alt.get("station")))
    model = _text(alt.get("model"))
    # 站身份统一到 operator uid（回退表 stations 以 uid 为键；候选行里可能写 provider 名）
    station = _registered_station(alt, st["fallback"].get("stations") or {}) \
        or _row_station(alt)
    if not station or not provider or not model:
        return {"rejected": "target_incomplete", "evidence_ref": None}
    ref = "{0}/{1}/{2}".format(station, provider, model)
    canonical = canonical_model(st["fallback"], model)
    if deny.get("error"):
        # 名单读不懂 = 不知道哪些目标被人工屏蔽：自动面fail-closed（不猜「没有排除」）。
        return {"rejected": "denylist_unavailable", "evidence_ref": ref,
                "canonical_model": canonical, "denylist_error": deny["error"]}
    source_canonical = canonical_model(st["fallback"], source_model)
    if station in deny["stations"]:
        return {"rejected": "denylist_station", "evidence_ref": ref,
                "canonical_model": canonical}
    deny_suppliers = {_carrier_of(s) for s in deny["suppliers"] if _carrier_of(s)}
    if _carrier_of(provider) in deny_suppliers:
        return {"rejected": "denylist_supplier", "evidence_ref": ref,
                "canonical_model": canonical}
    if cross_model:
        if canonical == source_canonical:
            return {"rejected": "not_cross_model", "evidence_ref": ref,
                    "canonical_model": canonical}
    else:
        if canonical != source_canonical:
            return {"rejected": "not_same_model", "evidence_ref": ref,
                    "canonical_model": canonical}
        if station == source_station:
            return {"rejected": "same_station", "evidence_ref": ref,
                    "canonical_model": canonical}
    finding = _overlay_finding(ctx, station, provider, model, canonical)
    if finding is not None:
        # relay 已证实「这条目标在真实请求上不可用」（manifest/凭据/协议）：轻检不含它，
        # 但绝不再把它当热 overlay 目标（否则同一坏目标每 tick 反复发布/续租）。
        return {"rejected": "overlay_target_unavailable", "evidence_ref": ref,
                "canonical_model": canonical, "overlay_finding": finding}
    semantics = _text(alt.get("semantics"))
    if not cross_model and semantics != "equivalent":
        # §4.2：无 wire 等价证明（v1 表/带日期变体）不得自动换站
        return {"rejected": "semantics_{0}".format(semantics or "undeclared"),
                "evidence_ref": ref, "canonical_model": canonical}
    blocked = _target_state_blocked(st, station, provider, model, canonical)
    if blocked is not None:
        # 目标侧观测态（blacklist/hold/quarantine）是**目标自己的**资格否决：别的站/别的
        # 模型同状态不扩散（作用域=站+canonical/wire），也不因白名单外的人工提案复活。
        return {"rejected": blocked, "evidence_ref": ref,
                "canonical_model": canonical}
    # ---- 自动面前置证据（§2.1）：relay 承载 + 双端正向能力。缺证据 = 不可自动，
    #      但保留为人工提案（auto_blocked）；证伪（False/不兼容）才是硬失格。
    auto_blocked = None
    coverage, coverage_why = _relay_coverage(ctx, st["fallback"], station, model,
                                             canonical)
    if coverage is False:
        return {"rejected": "relay_coverage_false", "evidence_ref": ref,
                "canonical_model": canonical}
    if coverage is not True:
        auto_blocked = coverage_why or "relay_coverage_missing"
    conflict_kind, conflict = _capability_conflict(
        _capability(ctx, source_station,
                    _provider_of(source_station, st["fallback"], source_model, ctx),
                    source_model),
        _capability(ctx, station, provider, model))
    if conflict_kind == "reject":
        return {"rejected": conflict, "evidence_ref": ref,
                "canonical_model": canonical}
    if conflict_kind == "unknown" and auto_blocked is None:
        auto_blocked = conflict
    price = _market_price(ctx, station, model, now=now,
                          ttl=pol["price_evidence_ttl_s"])
    if not _price_usable(price):
        return {"rejected": "price_{0}".format(price["state"]), "evidence_ref": ref,
                "canonical_model": canonical, "price_observed_at": price["observed_at"]}
    balance = _balance_state(ctx, station, now=now, ttl=pol["balance_ttl_s"])
    if balance["state"] == "exhausted":
        # 已知欠费站：换过去立刻失败（余额 0 不是「便宜」），直接失格而不是当提案
        return {"rejected": "balance_exhausted", "evidence_ref": ref,
                "canonical_model": canonical}
    # ---- 目标质量门（§2.1/§4.2）：样本/成功率/部分流式失败/新鲜度，单一判据 target_quality
    quality = target_quality(ctx, station, provider, canonical, now=now,
                             window_s=pol["usage_window_s"])
    workload = st.get("workload")
    profile, hit_for_cost, conditional = _cost_hit(st, station, provider, model, workload)
    cost = None
    if workload is not None:
        cost = _ranker().effective_cost(price["prices"], conditional, workload)
    steady_cost = cost
    if workload is not None and price.get("tariff") is not None:
        # 换站/换模型的首个真实请求不能继承源端缓存；不臆造未来续写次数摊薄冷罚。
        cost = _ranker().effective_cost(price["prices"], 0.0, workload)
    rejected, canary = _quality_rejection(quality, pol)
    row = {
        "station_id": station, "provider_id": provider, "model": model,
        "canonical_model": canonical,
        "semantics": semantics or "undeclared", "prices": price["prices"],
        "price_observed_at": price["observed_at"],
        "hit": profile["hit"], "hit_known": profile["hit_known"],
        "hit_cost": hit_for_cost,
        # 费用用的是同一 cache-degradation 换算后的条件命中率。
        "hit_conditional": conditional,
        "estimated": not profile["hit_known"],
        "success_rate": profile["success_rate"], "success_known": profile["success_known"],
        "requests": profile["requests"], "quality": quality,
        "cost_usd": cost, "stability": _stability(ctx, station, provider),
        "steady_cost_usd": steady_cost,
        "cold_penalty_usd": (cost - steady_cost)
        if cost is not None and steady_cost is not None else None,
        "tariff_evidence": price.get("tariff"),
        "balance": balance, "affordable": balance["state"] == "fresh",
        "evidence_ref": ref,
        # relay 承载证据（自动面前置门）：只有 True 才可自动
        "relay_coverage": coverage,
        # 质量不合格的行仍带完整身份/经济性（审计与人工提案要用），但绝不自动选中
        "rejected": rejected,
    }
    if auto_blocked is not None:
        # 未知证据（承载/必需能力）→ 只提案：`_auto_ready` 拒绝自动，`_choose_candidate`
        # 仍可把它作为最优人工提案（附稳定原因），绝不按「缺证据=兼容」放行。
        row["auto_blocked"] = auto_blocked
    if canary:
        # 未知质量目标唯一出路：有界 canary 或人工提案（`_choose_candidate` 保证不自动）
        row["canary_allowed"] = True
    return row


def _rank_key(cand):
    """排序主键 = 缓存折合有效费用（effective_cost）升序，成功率调整只做次键。

    不可比（cost 未知）排最后（inf），绝不按 0 当最便宜。
    """
    cost = _num(cand.get("cost_usd"))
    rate = _num(cand.get("success_rate"))
    if cost is None:
        adjusted = float("inf")
    elif rate is None:
        adjusted = cost
    else:
        adjusted = cost / max(rate, 0.05)
    return (cost if cost is not None else float("inf"),
            adjusted,
            -float(cand.get("stability") or 0.0),
            str(cand.get("provider_id") or ""), str(cand.get("model") or ""))


def _guardrail(intent, cost_before, cost_after) -> bool | None:
    """成本护栏（无 1.30 支配门）：价格优化必须严格更便宜，平局不算优化。

    故障恢复不设价格否决（保服务优先），但代价不可比时返回 None（无证据不自动）。
    """
    if cost_before is None or cost_after is None:
        return None
    before, after = float(cost_before), float(cost_after)
    if intent == "price":
        return bool(after < before)
    return True


def _beijing_day(now) -> str:
    """unix 秒 → 北京时间日名（预算账本的日界真源，ISO 日期）。"""
    return datetime.datetime.fromtimestamp(float(now or 0), BEIJING_TZ).date().isoformat()


def _seconds_to_beijing_midnight(now) -> int:
    """到下一个北京零点的秒数（预算拒绝的 Retry-After：跨日才重新开放自动付费）。"""
    ts = float(now or 0)
    local = datetime.datetime.fromtimestamp(ts, BEIJING_TZ)
    midnight = datetime.datetime.combine(
        local.date() + datetime.timedelta(days=1), datetime.time(0, 0), BEIJING_TZ)
    return max(1, int(math.ceil(midnight.timestamp() - ts)))


def _station_free(fallback, station_id) -> bool:
    """该站是否免费面（`stations.<sid>.free is True`）：预算耗尽时唯一可继续的路。"""
    decl = _station_decl(fallback, station_id) or {}
    return decl.get("free") is True


def _subscription_stations(ctx) -> set:
    """订阅面站集合（生产 context 注入，来源 = 生成物 subscription: true）。

    与 free 是两个真源（free 在回退表，订阅在生成路由）；绝不拿缺价/价为 0 反推。
    """
    raw = (ctx or {}).get("subscription_stations") or ()
    return {sid for sid in raw if isinstance(sid, str) and sid}


def _budget_view(context, policy, *, now) -> dict:
    """context["route_budget"] → 预算视图（可缺，无猜测）。

    state 优先级：exhausted > warn > stale > missing > ok；total_usd 未知一律 None。
    """
    pol = policy if isinstance(policy, dict) else {}
    limit = _num(pol.get("route_budget_limit_usd"))
    if limit is None:
        limit = float(DEFAULT_LAYER_POLICY["route_budget_limit_usd"])
    warn_usd = _num(pol.get("route_warning_usd"))
    if warn_usd is None:
        warn_usd = float(DEFAULT_LAYER_POLICY["route_warning_usd"])
    raw = _pick(context, "route_budget", default=None)
    if not isinstance(raw, dict):
        return {"state": "missing", "source": "missing", "total_usd": None,
                "limit_usd": limit, "warn_usd": warn_usd, "day": None,
                "exhausted": False, "warn": False, "estimated_complete": False,
                "line_errors": None,
                "retry_after_s": _seconds_to_beijing_midnight(now)}
    total = _num(raw.get("total_usd"))
    day = _text(raw.get("day"))
    source = _text(raw.get("source")) or "missing"
    exhausted = raw.get("exhausted") is True
    warn = raw.get("warn") is True
    # runner 侧估算完整性（契约：`route_budget.estimated_complete=false` = 有 route_event
    # 因价格/用量未知而无法估算，总额是**下界**不是「已用满额」）。下界不能当「还剩很多」
    # 用：价格优化一律只提案；故障救火可由执行层 reserve 再兜一道 fail-closed。
    complete = raw.get("estimated_complete")
    # 两种拼写都认：runner 产 `route_budget["incomplete"]=true`，契约面写
    # `estimated_complete=false`（二者同义，任一为真即视为下界估算）。未知费用绝不能
    # 被当成「还剩很多额度」。
    incomplete = (complete is False or raw.get("incomplete") is True
                  or str(raw.get("source") or "") == "incomplete")
    line_errors = raw.get("line_errors")
    if exhausted:
        state = "exhausted"
    elif warn:
        state = "warn"
    elif source == "missing":
        state = "missing"
    elif incomplete:
        state = "incomplete"
    elif day is not None and day != _beijing_day(now):
        state = "stale"
    else:
        state = "ok"
    return {"state": state, "source": source, "total_usd": total,
            "limit_usd": limit, "warn_usd": warn_usd, "day": day,
            # 与 state 同源的布尔面（卡片/审计直接读，不必自己再比一遍阈值）
            "exhausted": state == "exhausted", "warn": state == "warn",
            "estimated_complete": bool(complete is not False and not incomplete),
            "line_errors": line_errors if isinstance(line_errors, int) else None,
            "retry_after_s": _seconds_to_beijing_midnight(now)}


def _budget_gate(st, cand) -> dict:
    """自动付费路由的预算观测面（预算不拒付、不降级动作，只外显口径）。

    → {budget_note, would_refuse, reservation, state, free_target, view}。
    结论只走 budget_note 与 would_refuse（按旧语义会被拒的原因；证据缺失为 None）。
    """
    pol = st["policy"]
    view = _budget_view(st["context"], pol, now=st["now"])
    estimate = _num((cand or {}).get("cost_usd"))
    sid = _station((cand or {}).get("station_id"))
    free = _station_free(st["fallback"], sid) if sid else False
    reservation = {"estimated_usd": estimate,
                   "total_before_usd": view["total_usd"],
                   "limit_usd": view["limit_usd"], "day": view["day"],
                   # 执行层把预留记到**目标站**（不是源站）：站级视图/对账要回答「这笔钱
                   # 花在哪个站」，源站身份在执行行自己的 station_id 里。缺目标站身份 →
                   # 执行层只能记「未预留」并外显诊断（绝不拿源站顶替）。
                   "station_id": sid,
                   "provider_id": _text((cand or {}).get("provider_id")),
                   "model": _text((cand or {}).get("model")),
                   # 免费/订阅目标不产生付费预留（预算耗尽后仍是唯一合法目标）。
                   "free": free,
                   "warn": view["warn"], "state": view["state"],
                   "source": view["source"]}
    out = {"budget_note": None, "would_refuse": None,
           "reservation": reservation, "state": view["state"],
           "free_target": free, "view": view}
    if view["state"] == "exhausted":
        out["budget_note"] = ("route_budget_free_target" if free
                              else "route_budget_exhausted_observed")
        out["would_refuse"] = None if free else "budget_exhausted"
        return out
    total = view["total_usd"]
    if total is not None and estimate is not None \
            and total + estimate > view["limit_usd"]:
        out["budget_note"] = "route_budget_exceeded_observed"
        out["would_refuse"] = "budget_exceeded"
        return out
    if view["state"] in ("warn", "missing", "stale", "incomplete"):
        # 预算证据不可用/告警**不再**把价格换路降级为提案：动作照常可执行，预算结论
        # 只随动作携带（`budget_note`）。这才是「预算不计算」的完整语义——既不放行成
        # 「按 0 花费跑」（reservation 仍带未知估算让执行层如实记账），也不假装成功。
        out["budget_note"] = (
            "route_budget_warning" if view["state"] == "warn"
            else "route_budget_incomplete" if view["state"] == "incomplete"
            else "route_budget_unavailable")
    return out


def price_benchmark(context, fallback, *, source_station, canonical_model,
                    workload, now, exclude_provider=None, verdicts=None) -> dict:
    """跨站同模型基准：合格候选中缓存折合有效费用最低者（可自动档才算）。

    不可用的低价不是「便宜」而是「买不到」，绝不能当锚；与选择面吃同一套目标态排除。
    exclude_provider 排除已选目标；无合格候选 → 三项全 None。
    """
    ctx = context if isinstance(context, dict) else {}
    fb = fallback if isinstance(fallback, dict) else {}
    canonical = _text(canonical_model)
    empty = {"cost_usd": None, "station_id": None, "evidence_ref": None}
    if canonical is None:
        return empty
    decl = (fb.get("models") or {}).get(canonical)
    if not isinstance(decl, dict):
        return empty
    pol = layer_policy(None, fb.get("layer_policy") or fb.get("policy"))
    st = {"verdicts": verdicts if isinstance(verdicts, dict) else {},
          "policy": pol, "now": float(_num(now) or 0),
          "context": ctx, "fallback": fb, "revision": "0",
          "usage": [e for e in (ctx.get("usage") or []) if isinstance(e, dict)],
          "profiles": {}, "workload": workload, "multi_binding": False}
    excluded = _text(exclude_provider)
    best = None
    for alt in decl.get("alternates") or []:
        if not isinstance(alt, dict):
            continue
        cand = _target_candidate(st, alt, source_station=source_station,
                                 source_model=canonical, cross_model=False)
        if cand.get("rejected"):
            continue
        if not _auto_ready(cand, True):
            # 余额过期/成功率未知的候选**不是**「便宜选项」：它连自动面都进不去，
            # 因此不得作为基准锚去否决别的可用目标（§2.1 eligible 含 fresh balance）。
            continue
        if excluded is not None and _text(cand.get("provider_id")) == excluded:
            continue
        cost = _num(cand.get("cost_usd"))
        if cost is None:
            continue
        key = (cost, str(cand.get("station_id")), str(cand.get("evidence_ref")))
        if best is None or key < best[0]:
            best = (key, cand)
    if best is None:
        return empty
    return {"cost_usd": float(best[0][0]), "station_id": best[1].get("station_id"),
            "evidence_ref": best[1].get("evidence_ref")}


def _intent(reasons) -> str:
    for reason in reasons or []:
        text = str(reason).lower()
        if any(hint in text for hint in PRICE_REASON_HINTS):
            return "price"
    return "failure"


def _urgent(reasons) -> bool:
    """足证紧急判据（只吃驱动修复的原因，调用方传 slot["repair_reasons"]）。

    low_sample_* 是观察面信号，永远不是足证（不能触发「先开电路再修」）。
    """
    for reason in reasons or []:
        text = str(reason).lower()
        if text.startswith("low_sample"):
            continue
        if any(hint in text for hint in URGENT_REASON_HINTS):
            return True
    return False



def _route_key(station_id, provider_id, model) -> str:
    return "{0}|{1}|{2}".format(station_id or "*", provider_id or "*", model or "*")


def _target_of(rec):
    """台账/观察记录 → 切换目标 `{provider_id, model}`；缺项 → None（不猜）。"""
    tgt = rec.get("target") if isinstance(rec, dict) else None
    if not isinstance(tgt, dict):
        return None
    provider = _text(tgt.get("provider_id")) or _text(tgt.get("provider"))
    model = _text(tgt.get("model"))
    if not provider or not model:
        return None
    return {"provider_id": provider, "model": model}


def _escalation_target(st, route_key, station_id, model) -> tuple[dict | None, str]:
    """双桶升级的目标身份 → ({"station_id","provider_id","model"}, "") 或 (None, why)。

    只认「这条路由真实 apply 成功的切换目标」：applied_switches 的 route_key 必须等于本
    路由；台账项按 source==(源站,本模型) 认。目标不唯一/归属不可证 → (None, why)。
    """
    proven: list = []
    weak: list = []
    for rec in _pick(st["context"], "applied_switches", default=[]) or []:
        if not isinstance(rec, dict):
            continue
        tgt = _target_of(rec)
        if tgt is None:
            continue
        row_key = _text(rec.get("route_key"))
        if row_key is not None and row_key != route_key:
            continue
        (proven if row_key == route_key else weak).append(
            (_ts(rec.get("applied_at")) or 0.0, tgt))
    ledger = (st["verdicts"] or {}).get("switches")
    for key, rec in (ledger or {}).items():
        if not isinstance(rec, dict):
            continue
        source = rec.get("source") if isinstance(rec.get("source"), dict) else None
        tgt = _target_of(rec)
        if source is not None:
            if (_text(source.get("model")) != model
                    or _station(source.get("station_id")) != _station(station_id)):
                continue
            if tgt is None:
                # L1（rebuild_pool）不改站/块：目的地面 = 该路由自身（源身份可证）。
                # 池重建无效后的升级电路就该开在这条路由上——这不是「回退源站」，而是
                # 台账证明过的目的地。
                if _text(rec.get("level")) != "rebuild_pool":
                    continue
                provider = _text(source.get("provider_id"))
                if provider is None:
                    continue
                tgt = {"provider_id": provider, "model": model}
            proven.append((_ts(rec.get("applied_at")) or 0.0, tgt))
            continue
        if tgt is None:
            continue
        if str(key) not in ("model:{0}".format(model),
                            "station:{0}".format(station_id)):
            continue
        weak.append((_ts(rec.get("applied_at")) or 0.0, tgt))
    pool = proven or weak
    if not pool:
        return None, "escalate_no_applied_switch"
    if not proven:
        distinct = {(t["provider_id"], t["model"]) for _, t in weak}
        if len(distinct) > 1:
            return None, "escalate_target_ambiguous"
    pool.sort(key=lambda item: item[0])
    target = dict(pool[-1][1])
    station = _provider_station(target["provider_id"],
                                st["fallback"].get("stations") or {})
    if station is None:
        return None, "escalate_target_station_unproven"
    target["station_id"] = station
    return target, ""


def _diagnose(verdicts, actions, *, fallback, context=None) -> tuple[dict, list, list, list]:
    """gate 动作 + verdicts 出池/降权态 → {route_key: 诊断}（只归类不改判）。

    repair 只由可执行动作驱动：disable_channel/supplier_block/alert 只记 reasons/kinds，
    永不置 repair。站身份：动作自带 → verdicts 唯一 → 回退表声明；都不默认 a6api。
    """
    routes, globals_, station_acts, findings = {}, [], [], []

    def _slot(station, provider, model):
        key = _route_key(station, provider, model)
        slot = routes.get(key)
        if slot is None:
            slot = {"route_key": key, "station_id": station, "provider_id": provider,
                    "model": model, "reasons": [], "repair_reasons": [],
                    "kind_reasons": {}, "evidence_refs": [], "kinds": [],
                    "repair": False, "non_channel_repair": False}
            routes[key] = slot
        return slot

    def _mark(slot, kind, reason, ref, *, scope=""):
        """记录动作证据；只有可执行 kind 才构成 repair 驱动原因。

        kind_reasons 保证动作 reason 来自它自己层级的判据；repair_reasons 是跨层驱动集合。
        """
        if reason not in slot["reasons"]:
            slot["reasons"].append(reason)
        if ref and ref not in slot["evidence_refs"]:
            slot["evidence_refs"].append(ref)
        if kind not in slot["kinds"]:
            slot["kinds"].append(kind)
        bucket = slot["kind_reasons"].setdefault(kind, [])
        if reason not in bucket:
            bucket.append(reason)
        if kind in _executable_kinds():
            slot["repair"] = True
            if reason not in slot["repair_reasons"]:
                slot["repair_reasons"].append(reason)
            reason_l = str(reason).lower()
            is_account_urgent = any(h in reason_l for h in ACCOUNT_URGENT_HINTS)
            if kind != "rebuild_pool" or scope != "channel" or is_account_urgent:
                slot["non_channel_repair"] = True

    for act in actions or []:
        if not isinstance(act, dict):
            continue
        kind = str(act.get("kind") or "")
        scope = str(act.get("scope") or "")
        reason = _text(act.get("reason")) or kind or "unspecified"
        refs = act.get("evidence_refs")
        ref = _text(act.get("evidence_ref"))
        if not ref and isinstance(refs, (list, tuple)) and refs:
            ref = _text(refs[0])
        if kind == "breaker" and scope == "station" and not act.get("model"):
            # 站级电路（资金硬封顶/站级事故）：seam 按 station 身份匹配，绝不能当成
            # global（global 需要 allowlist 且会全停）；单独交给站级发布路径。
            station_acts.append(act)
            continue
        if kind == "breaker" and (scope == "global" or not act.get("model")):
            globals_.append(act)
            continue
        model = _text(act.get("model"))
        supplier = _text(act.get("supplier"))
        if kind == "station_swap" and supplier and not model:
            targets = _models_on_station(fallback, supplier) or []
            if not targets:
                findings.append({"layer": "L0_observe", "kind": kind, "reason": reason,
                                 "station_id": _station(supplier), "model": None,
                                 "note": "站级诊断无已登记模型：只记账，不改判"})
                continue
            for model_name in targets:
                station = _station(supplier)
                slot = _slot(station, _provider_of(station, fallback, model_name, context),
                             model_name)
                _mark(slot, kind, reason, ref, scope=scope)
            continue
        if model is None:
            findings.append({"layer": "L0_observe", "kind": kind, "reason": reason,
                             "evidence_ref": ref, "model": None,
                             "note": "无模型身份的动作只进观察面"})
            continue
        station = _route_station(verdicts, model, fallback, act.get("station_id"))
        slot = _slot(station, _provider_of(station, fallback, model, context), model)
        _mark(slot, kind, reason, ref, scope=scope)
        if kind == "alert" or kind not in _executable_kinds():
            # finding 只进 L0 观察面（含 swap_unavailable：缺合法 target 不编造动作）
            findings.append({"layer": "L0_observe", "kind": kind, "reason": reason,
                             "scope": scope, "station_id": station, "model": model,
                             "evidence_ref": ref,
                             "note": "observe_only" if kind == "alert" else "finding_only",
                             "blocked_by": act.get("blocked_by")})

    rebuild_states = tuple(POOL_DENY_STATES) + tuple(SINK_STATES)
    for e in (verdicts or {}).get("channels", {}).values():
        if not isinstance(e, dict):
            continue
        state = str(e.get("state") or "allow")
        if state not in rebuild_states:
            continue
        model = _text(e.get("model"))
        if model is None:
            continue
        station = _route_station(verdicts, model, fallback, e.get("station"))
        slot = _slot(station, _provider_of(station, fallback, model, context), model)
        reason = "state_{0}".format(state)
        ref = "{0}:{1}".format(model, e.get("channel"))
        # 这里是**渠道视图**（charge 证据）的已提交状态：它回答的是「这个渠道还能不能进
        # 池」（blacklist/quarantine/hold 出池，downgrade 沉底），池空了就是真实修复理由
        # ——与 gate 的那条 finding 动作无关（finding 本身不可执行）。
        # 路由视图（models）的隔离不进这个循环：那只是 served/观测结论，只外显不修复
        # （P0：一条 identity finding 不得变成可执行电路）。
        if reason not in slot["reasons"]:
            slot["reasons"].append(reason)
        if ref not in slot["evidence_refs"]:
            slot["evidence_refs"].append(ref)
        if reason not in slot["repair_reasons"]:
            slot["repair_reasons"].append(reason)
        # 驱动理由优先用产生该状态的判据（如 price_deviation_2.00x / unlisted），
        # `state_<state>` 只是没有判据动作时的兜底说法。
        judged = [r for r in (slot["kind_reasons"].get(_state_kind(state)) or [])
                  if not str(r).startswith("state_")]
        driver = judged[0] if judged else reason
        pool_bucket = slot["kind_reasons"].setdefault("rebuild_pool", [])
        if driver not in pool_bucket:
            pool_bucket.append(driver)
        slot["repair"] = True

    for slot in routes.values():
        drivers = slot["repair_reasons"] or slot["reasons"]
        slot["urgent"] = _urgent(slot["repair_reasons"])
        slot["channel_only_repair"] = (
            bool(slot["repair"]) and not bool(slot.get("non_channel_repair"))
        )
        slot["intent"] = _intent(drivers)
    return routes, globals_, station_acts, findings


def _has_active_allow_channel(verdicts, model, ctx) -> bool:
    """多渠道站（A6API）该模型是否仍保有活跃健康（allow）渠道。

    单渠道降权不等于整模型不可用：只要还有非黑/非降权、未退市、reqs_7d>0 的 allow
    渠道，就不得把个别渠道降权升级成整模型 L4 429（未批准 new_candidates 不算）。
    """
    deny = _denylist(ctx if isinstance(ctx, dict) else {})
    for e in ((verdicts or {}).get("channels") or {}).values():
        if not isinstance(e, dict) or _text(e.get("model")) != model:
            continue
        cid = _channel_id(e.get("channel"))
        if cid is None or cid in deny["channels"]:
            continue
        sup = _text(e.get("supplier"))
        if sup and sup in deny["suppliers"]:
            continue
        if str(e.get("state") or "allow") != "allow":
            continue
        ev = e.get("evidence") if isinstance(e.get("evidence"), dict) else {}
        if ev.get("unlisted") is True:
            continue
        if (_num(ev.get("reqs_7d")) or 0) > 0:
            return True
    return False



CACHE_REASON = "cache_degradation"
# 缓存异常只走「同模型异站」修复面（L2）：不自动跨模型、不新开电路（§3.3/§4.6）
CACHE_PYTHON_EVIDENCE = ("incident", "chronic")
# Python 分析器 firing 身份的证据源标签（卡片/审计用：来自 cache_hit_rate 慢层分析，
# 不是 v5 实时闸；实时拒绝仍只由 cache_breaker.mjs 单写）
CACHE_PYTHON_SOURCE = "cache_hit_rate"
# firing 身份的新鲜度窗口：与 carrier 快照同口径（>24h 的读数不能当现况）
CACHE_PYTHON_INCIDENT_TTL_S = 86_400


def _python_incident_routes(context, fallback, now) -> tuple[dict, dict]:
    """context["cache_python_incidents"] → 慢层缓存异常路由（source=cache_hit_rate）。

    只走 L2 换路/观察（cache_only），实时拒绝仍由 v5 cache_breaker.mjs 单写。
    observed_at 必须可解析且在 24h 内；返回 (routes, {used, stale, ignored})。
    """
    rows = _pick(context, "cache_python_incidents", default=[]) or []
    routes: dict = {}
    stats = {"used": 0, "stale": 0, "ignored": 0}
    if not isinstance(rows, (list, tuple)):
        return routes, stats
    stations = fallback.get("stations") or {}
    for row in rows:
        if not isinstance(row, dict):
            stats["ignored"] += 1
            continue
        model = _text(row.get("model"))
        provider = _text(row.get("provider"))
        state = _text(row.get("state"))
        if not model or not provider or state not in CACHE_PYTHON_EVIDENCE:
            stats["ignored"] += 1
            continue
        ts = _ts(row.get("observed_at"))
        if now is None or ts is None or float(now) - ts > CACHE_PYTHON_INCIDENT_TTL_S:
            stats["stale"] += 1
            continue
        station = _station(provider) if _station_decl(fallback, provider) else \
            _provider_station(provider, stations)
        reason = "{0}:python_{1}".format(CACHE_REASON, state)
        ref = "cache_python:{0}/{1}:{2}".format(provider, model, state)
        key = _route_key(station, provider, model)
        slot = routes.get(key)
        if slot is None:
            slot = {"route_key": key, "station_id": station, "provider_id": provider,
                    "model": model, "reasons": [], "repair_reasons": [],
                    "kind_reasons": {}, "evidence_refs": [], "kinds": ["cache"],
                    "repair": True, "urgent": False, "intent": "failure",
                    "cache_only": True, "source": CACHE_PYTHON_SOURCE,
                    # Python 慢层证据没经过 v5 的 capable/TTL/probation 门 → 只提案/
                    # 观察（不自动换路、不开电路）；实时拒绝仍只在 v5 单写者。
                    "cache_proposal_only": True, "observed_at": ts}
            routes[key] = slot
        if reason not in slot["reasons"]:
            slot["reasons"].append(reason)
        if reason not in slot["repair_reasons"]:
            slot["repair_reasons"].append(reason)
        bucket = slot["kind_reasons"].setdefault("cache", [])
        if reason not in bucket:
            bucket.append(reason)
        if ref not in slot["evidence_refs"]:
            slot["evidence_refs"].append(ref)
        stats["used"] += 1
    return routes, stats


def cache_diagnosis(context, *, fallback, now=None) -> tuple[dict, dict]:
    """context["cache"]（read_cache_evidence 产物）→ 缓存异常路由 + 汇总。

    只消费被动证据、不写 v5 闩锁；只有 incident_active 算异常（probation 只进诊断），
    stale/缺字段 fail-closed 当 unknown。diagnostic 槽固定 urgent=False/intent=failure。
    返回 (routes, summary)；state ∈ ok|degraded|stale|unknown。
    """
    ctx = context if isinstance(context, dict) else {}
    summary = {"state": "unknown", "carriers": 0, "stale": 0, "abnormal": 0,
               "probation": 0, "python": "unknown",
               "python_incidents": 0, "python_stale": 0}
    routes: dict = {}
    python_routes, python_stats = _python_incident_routes(ctx, fallback, now)
    routes.update(python_routes)
    summary["python_incidents"] = python_stats["used"]
    summary["python_stale"] = python_stats["stale"]
    raw = _pick(ctx, "cache")
    if not isinstance(raw, dict):
        # 只有 Python firing 身份也能成慢层诊断（缺 carrier 快照 ≠ 健康）
        if routes:
            summary["state"] = "degraded"
        return routes, summary  # 无 cache 输入 = 无证据（不是 healthy）
    python_state = _text(_pick(raw, "python", "state", default=None)) or "unknown"
    if python_state not in ("ok",) + CACHE_PYTHON_EVIDENCE:
        python_state = "unknown"
    summary["python"] = python_state
    carriers = _pick(raw, "carriers", default={})
    carriers = carriers if isinstance(carriers, dict) else {}
    summary["carriers"] = len(carriers)
    reason_base = CACHE_REASON
    if python_state in CACHE_PYTHON_EVIDENCE:
        reason_base = "{0}:python_{1}".format(CACHE_REASON, python_state)
    fresh = 0
    for carrier in sorted(carriers):
        entry = carriers.get(carrier)
        if not isinstance(entry, dict):
            summary["stale"] += 1  # 形状不对 = 不可用证据
            continue
        station = _station(carrier)
        if entry.get("stale") is not False:
            summary["stale"] += 1
            continue
        pairs = entry.get("pairs") if isinstance(entry.get("pairs"), dict) else {}
        fresh += 1
        for model in sorted(pairs):
            pair = pairs.get(model)
            if not isinstance(pair, dict) or not station or not _text(model):
                continue
            incident = pair.get("incident_active") is True
            probation = pair.get("probation_active") is True
            if probation:
                # 观察期只记诊断：不进 abnormal、不造路由、不触发换路（§4.6）
                summary["probation"] += 1
            if not incident:
                continue
            summary["abnormal"] += 1
            provider = _provider_of(station, fallback, model, ctx)
            ref = "cache:{0}/{1}:incident".format(carrier, model)
            if python_state in CACHE_PYTHON_EVIDENCE:
                ref = "{0}|python_{1}".format(ref, python_state)
            key = _route_key(station, provider, model)
            slot = routes.get(key)
            if slot is None:
                slot = {"route_key": key, "station_id": station,
                        "provider_id": provider, "model": _text(model),
                        "reasons": [], "repair_reasons": [], "kind_reasons": {},
                        "evidence_refs": [], "kinds": ["cache"], "repair": True,
                        "urgent": False,
                        "intent": "failure", "cache_only": True}
                routes[key] = slot
            if reason_base not in slot["reasons"]:
                slot["reasons"].append(reason_base)
            # 缓存异常是**足证修复驱动原因**（它已过 v5 TTL/probation 门），进
            # repair_reasons；它仍只走 L2（cache_only 拦截 L4 电路）。
            if reason_base not in slot["repair_reasons"]:
                slot["repair_reasons"].append(reason_base)
            cache_bucket = slot["kind_reasons"].setdefault("cache", [])
            if reason_base not in cache_bucket:
                cache_bucket.append(reason_base)
            if ref not in slot["evidence_refs"]:
                slot["evidence_refs"].append(ref)
            if probation:
                slot["probation"] = True  # 诊断字段：不参与层序/换路决策
    if summary["abnormal"] or summary["python_incidents"] \
            or python_state in CACHE_PYTHON_EVIDENCE:
        summary["state"] = "degraded"
    elif fresh:
        summary["state"] = "ok"  # v5 快照新鲜且无异常（python 未知仍单列可见）
    elif carriers:
        summary["state"] = "stale"  # 有快照但全部不可用：不是健康
    return routes, summary


def _ledger_switch(ledger, route_key, action_id=None):
    """guard 执行台账（verdicts["switches"]）→ 观察面记录；证不出源路由 → None。

    只有 source→route_key 与本路由一致才算本路由的动作，绝不按模型近邻猜。
    """
    if not isinstance(ledger, dict):
        return None
    best, best_ts = None, None
    for rec in ledger.values():
        if not isinstance(rec, dict):
            continue
        ident = _text(rec.get("action_id"))
        if action_id and ident and ident != action_id:
            continue
        source = rec.get("source") if isinstance(rec.get("source"), dict) else None
        if source is None:
            continue
        row_key = _route_key(_station(source.get("station_id")),
                             _text(source.get("provider_id")),
                             _text(source.get("model")))
        if row_key != route_key:
            continue
        ts = _ts(rec.get("applied_at"))
        if best is None or ts is None or best_ts is None or ts >= best_ts:
            best, best_ts = rec, ts
    if best is None:
        return None
    return {"route_key": route_key, "action_id": _text(best.get("action_id")),
            "applied_at": best.get("applied_at"), "predicate": None,
            "target": best.get("target"), "pins": best.get("pins"),
            "level": best.get("level")}


def _ledger_overlay_managed(ledger, *, action_id=None, route_key=None) -> bool:
    """该路由已成功执行的动作是否属热 overlay 面（台账 surface=hot_route）。

    停发动作 = TTL 一过没人续租 → relay 回到坏源站；故 planner 必须每 tick 重发同一目标。
    认 action_id（applied_switches 与台账同源），无 id 时按源路由认。
    """
    if not isinstance(ledger, dict):
        return False
    ident = _text(action_id)
    for rec in ledger.values():
        if not isinstance(rec, dict) or str(rec.get("surface") or "") != "hot_route":
            continue
        if ident is not None:
            if _text(rec.get("action_id")) == ident:
                return True
            continue
        source = rec.get("source") if isinstance(rec.get("source"), dict) else None
        if source is None:
            continue
        if _route_key(_station(source.get("station_id")),
                      _text(source.get("provider_id")),
                      _text(source.get("model"))) == route_key:
            return True
    return False


def observe_state(context, *, route_key, now, predicate=None, action_id=None,
                  ledger=None) -> dict:
    """切换后观察面（双桶）：只看新目标自己的证据，≥2 个不同 60min 桶才升级。

    无新目标流量 → awaiting_evidence（不升级不解封）；只见一个桶 → 不升级。
    台账项证不出源路由时不用（宁可不升级，也不把别站动作算到这条路由）。
    """
    ctx = context if isinstance(context, dict) else {}
    applied = [r for r in (_pick(ctx, "applied_switches", default=[]) or [])
               if isinstance(r, dict)]
    rec = None
    for row in applied:
        rid = _text(row.get("action_id"))
        if action_id and rid and rid == action_id:
            rec = row
        elif _text(row.get("route_key") or row.get("key")) == route_key:
            rec = row
    if rec is None:
        rec = _ledger_switch(ledger, route_key, action_id)
    if rec is None:
        return {"state": "no_switch", "buckets": 0, "events": 0,
                "predicate": None, "reason": None, "target": None, "action_id": None,
                "overlay_managed": False}
    # 热 overlay 面：动作由执行器按实时存活续租/重发 → planner 不得在这里停发（见
    # `_ledger_overlay_managed`）。判据只认台账（`context["applied_switches"]` 的
    # action_id 与台账同源，故按 id 补一次即可覆盖两条读路径）。
    overlay_managed = _ledger_overlay_managed(
        ledger, action_id=_text(rec.get("action_id")), route_key=route_key)
    post = _pick(ctx, "post_switch", default={}) or {}
    entry = None
    if isinstance(post, dict):
        rid = _text(rec.get("action_id"))
        if rid:
            entry = post.get(rid)
        if not isinstance(entry, dict):
            entry = post.get(route_key)
    if not isinstance(entry, dict):
        return {"state": "awaiting_evidence", "buckets": 0, "events": 0,
                "predicate": _text(rec.get("predicate")),
                "reason": "no_post_switch_traffic",
                "target": rec.get("target") if isinstance(rec.get("target"), dict) else None,
                "action_id": _text(rec.get("action_id")),
                "overlay_managed": overlay_managed}
    buckets = [b for b in (entry.get("buckets") or []) if isinstance(b, dict)]
    seen = {}
    events = 0
    for b in buckets:
        count = int(_num(b.get("events")) or 0)
        if count <= 0:
            continue
        ident = _text(b.get("bucket"))
        if ident is None:
            ts = _ts(b.get("start_ts", b.get("ts")))
            # 时间戳按 60min 归桶（同桶多次采样只算一个桶，避免过度升级）
            ident = "h{0}".format(int(ts // OBSERVE_BUCKET_S)) if ts is not None else None
        if ident is None:
            continue
        events += count
        seen[ident] = bool(b.get("still_matching", entry.get("still_matching", True)))
    prev_pred = _text(entry.get("predicate")) or _text(rec.get("predicate"))
    # 记录里的目标身份原样外露：升级电路必须开在**切换目的地**（deferred 也用它）
    exposed = {"target": rec.get("target") if isinstance(rec.get("target"), dict) else None,
               "action_id": _text(rec.get("action_id")),
               "overlay_managed": overlay_managed}
    if len(seen) < OBSERVE_BUCKETS_REQUIRED:
        return dict({"state": "awaiting_evidence", "buckets": len(seen), "events": events,
                     "predicate": prev_pred,
                     "reason": "need_{0}_buckets_got_{1}".format(
                         OBSERVE_BUCKETS_REQUIRED, len(seen))}, **exposed)
    if not all(seen.values()):
        return dict({"state": "clean", "buckets": len(seen), "events": events,
                     "predicate": prev_pred, "reason": "post_switch_clean"}, **exposed)
    if predicate and prev_pred and prev_pred != predicate:
        return dict({"state": "awaiting_evidence", "buckets": len(seen), "events": events,
                     "predicate": prev_pred, "reason": "predicate_changed"}, **exposed)
    return dict({"state": "escalate", "buckets": len(seen), "events": events,
                 "predicate": prev_pred,
                 "reason": "still_matching_{0}_buckets".format(len(seen))}, **exposed)



def _circuit_entries(context) -> list[dict]:
    entries = _pick(context, "circuits", "entries", default=[]) or []
    return [e for e in entries if isinstance(e, dict)]


def _circuit_expired(entry, now) -> bool:
    expires = _ts(entry.get("expires_at"))
    return expires is not None and expires <= float(now)


def _global_applies(station_id, context, fallback) -> bool:
    """global 电路只匹配 allowlist（§4.3 L4：global 默认禁用，需 allowlist）。"""
    allow = {_station(s) for s in _as_str_set(_pick(context, "global_allow", default=[]))}
    if station_id in allow:
        return True
    decl = (fallback.get("stations") or {}).get(station_id or "") or {}
    return decl.get("global_breakable") is True


def _circuit_matches(entry, *, station_id, provider_id, model, context, fallback) -> bool:
    """电路条目是否覆盖该路由（global→station→provider/model 由调用方取最严格者）。"""
    scope = str(entry.get("scope") or "").lower()
    if str(entry.get("state") or "").lower() != "open":
        return False
    if scope == "global":
        return _global_applies(station_id, context, fallback)
    if scope == "station":
        return _station(entry.get("station_id")) == station_id
    if scope == "supplier":
        return False  # supplier/channel 电路只在 A6API 内部兑现，不在跨站路由面上
    if scope == "channel":
        return (_station(entry.get("station_id")) == station_id
                and _text(entry.get("model")) == model)
    entry_station = _station(entry.get("station_id"))
    entry_provider = _text(entry.get("provider_id"))
    entry_model = _text(entry.get("model"))
    if entry_station is not None and entry_station != station_id:
        return False
    if entry_provider is not None and entry_provider != provider_id:
        return False
    return entry_model is None or entry_model == model


def _refusal(entry, *, station_id, provider_id, model, now) -> dict:
    """L5 拒绝决策（只描述，不发 HTTP）：retry_after 与 relay 同一口径。

    真源 = circuits.mjs::retryAfterOf：无 expires_at → 240s；有 → max(1, ceil(expires-now))，
    不设上限（封顶会让长电路在客户端侧提前重试），下限 1 保证 header 合法。
    """
    expires = _ts(entry.get("expires_at"))
    retry_after = (max(1, int(math.ceil(expires - float(now))))
                   if expires is not None else DEFAULT_REFUSE_RETRY_AFTER_S)
    return {
        "kind": "refuse",
        "scope": str(entry.get("scope") or "model").lower(),
        "station_id": station_id, "provider_id": provider_id, "model": model,
        "supplier_id": _text(entry.get("supplier_id")),
        "reason": _text(entry.get("reason")) or "circuit_open",
        "evidence_ref": _text(entry.get("evidence_ref")),
        "retry_after": retry_after,
        "expires_at": entry.get("expires_at"),
        "opened_at": entry.get("opened_at"),
        "layer": "L5_refuse",
    }


def _circuit_block(st, *, station_id, provider_id, model, reason) -> dict:
    """电路发布面（§3.4）：同一 revision 只发布一次 + 失败退避 1h→4h→24h。"""
    ctx = st["context"]
    now = st["now"]
    for entry in _circuit_entries(ctx):
        if not _circuit_matches(entry, station_id=station_id, provider_id=provider_id,
                                model=model, context=ctx, fallback=st["fallback"]):
            continue
        if not _circuit_expired(entry, now):
            return {"publish": False, "why": "already_open",
                    "entry": entry}
    ident = "{0}|{1}|{2}".format(station_id, provider_id, model)
    fails = _pick(ctx, "circuit_failures", default={}) or {}
    slot = fails.get(ident) if isinstance(fails, dict) else None
    if isinstance(slot, dict):
        count = int(_num(slot.get("count")) or 0)
        last = _ts(slot.get("last_ts"))
        if count > 0 and last is not None:
            delay = CIRCUIT_BACKOFF_S[min(count, len(CIRCUIT_BACKOFF_S)) - 1]
            if now - last < delay:
                return {"publish": False, "why": "backoff",
                        "backoff_s": delay, "attempts": count}
    return {"publish": True, "why": reason, "attempts": 0}



def _evidence_digest(reasons, evidence_refs) -> str:
    raw = "\x1f".join(sorted(str(r) for r in (reasons or []))) + "\x1e" + \
          "\x1f".join(sorted(str(r) for r in (evidence_refs or [])))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _guard():
    from . import billing_guard
    return billing_guard


def _cross_model_block(name, *, provider=None, provider_models=None):
    """跨模型硬 deny 判据（真源 billing_guard.cross_model_block）。

    依赖缺失 → None（不额外否决）；契约层 validate_action 仍会拒绝 deny 名下的 role_swap。
    """
    fn = getattr(_guard(), "cross_model_block", None)
    if fn is None:
        return None
    return fn(name, provider=provider, provider_models=provider_models)


def _proposal_only(name, *, provider=None, provider_models=None) -> bool:
    """该绑定面是否只提案（private / 订阅；单一真源 billing_guard.proposal_only）。"""
    fn = getattr(_guard(), "proposal_only", None)
    if fn is None:
        return False
    return bool(fn(name, provider=provider, provider_models=provider_models))


def _validate(action, policy_revision=""):
    """动作校验（契约单写者 billing_guard.validate_action）。

    编排面绝不自行重算 action_id、不伪造 target/missing；冲突按契约报错（fail-closed）。
    """
    bg = _guard()
    fn = getattr(bg, "validate_action", None)
    if fn is None:
        raise RuntimeError("billing_guard.validate_action 缺失：编排面拒绝自行补 action_id")
    return fn(action, policy_revision=policy_revision)


def _make_action(kind, scope, *, station_id, provider_id, model=None, supplier_id=None,
                 channel_ids=None, role_locator=None, target=None, reason,
                 evidence_refs=(), cost_before=None, cost_after=None,
                 cost_basis="unknown", evidence_cursor, policy_revision,
                 allowlist=(), requires_human_confirm=None, wire_model=None,
                 extra=None, raw_extra=None) -> dict:
    """构造契约动作：canonical 字段由 validate_action 归一，规划元数据后置附加。

    raw_extra（surface/overlay_entries/budget_reservation）必须在 _validate 之前进场：
    validate_action 的自指豁免读原始动作，放进 extra 会跳过验证。未知键仍被丢弃。
    """
    raw = {
        "kind": kind, "scope": scope, "station_id": station_id,
        "provider_id": provider_id, "model": model, "supplier_id": supplier_id,
        "channel_ids": list(channel_ids or []), "role_locator": role_locator,
        "wire_model": wire_model,
        "target": target, "reason": reason, "evidence_refs": list(evidence_refs or []),
        "cost_before_usd": cost_before, "cost_after_usd": cost_after,
        "cost_basis": cost_basis, "evidence_cursor": evidence_cursor,
        "allowlist": list(allowlist or []),
    }
    for key, val in (raw_extra or {}).items():
        if key not in raw and val is not None:
            raw[key] = val
    if requires_human_confirm is not None:
        raw["requires_human_confirm"] = bool(requires_human_confirm)
    action = _validate(raw, policy_revision)
    for key, val in (extra or {}).items():
        if key not in action:  # 只补规划元数据（pins/candidate/circuit/note…），不改 canonical
            action[key] = val
    action["layer"] = KIND_LAYER.get(action["kind"], "L1_pool")
    return action


def _current_cost(st, station_id, provider_id, model, workload) -> dict:
    """当前源在同一负载下的有效费用（口径与候选一致，才能比）。"""
    if workload is None:
        return {"cost_usd": None, "basis": "unknown", "why": "no_workload"}
    price = _market_price(st["context"], station_id, model, now=st["now"],
                          ttl=st["policy"]["price_evidence_ttl_s"])
    if not _price_usable(price):
        return {"cost_usd": None, "basis": "unknown", "why": "price_{0}".format(price["state"])}
    profile, hit_for_cost, conditional = _cost_hit(st, station_id, provider_id,
                                                   model, workload)
    return {
        "cost_usd": _ranker().effective_cost(price["prices"], conditional, workload),
        "basis": "estimated",
        "why": None,
        "hit": profile["hit"], "hit_cost": hit_for_cost,
        "hit_known": profile["hit_known"],
        "price_observed_at": price["observed_at"],
        "tariff_evidence": price.get("tariff"),
    }


def _channel_price(context, station_id, model, channel_id, *, now, ttl):
    """(站, 模型, 渠道) 报价 → USD/1M 单价；缺/过期/configured/非法 → None。

    与 _market_price 同一状态判据：L1 池代价也不能建立在配置派生的 mtime 价上。
    """
    best, best_ts = None, None
    for row in _market_rows(context):
        if _row_station(row) != station_id or _text(row.get("model")) != model:
            continue
        if _channel_id(row.get("channel", row.get("channel_id"))) != channel_id:
            continue
        ts = _ts(row.get("observed_at", row.get("ts")))
        if ts is None:
            continue
        if best is None or ts >= best_ts:
            best, best_ts = row, ts
    if best is None:
        return None
    price = _row_price_state(best, now=now, ttl=ttl)
    return price["prices"] if _price_usable(price) else None


def _pool_cost(st, station_id, provider_id, model, pins, workload, current) -> dict:
    """L1 新池在同一真实负载下的有效费用（与 _current_cost 同口径）。

    自动 pin 是生产写入，锁到更贵的池等于用「修」追高；任一未知 → cost_usd=None（只提案）。
    """
    if workload is None:
        return {"cost_usd": None, "basis": "unknown", "why": "no_workload",
                "channels": {}, "current_usd": (current or {}).get("cost_usd")}
    profile, _hit_for_cost, hit = _cost_hit(st, station_id, provider_id, model, workload)
    if not profile["hit_known"]:
        return {"cost_usd": None, "basis": "unknown", "why": "hit_unknown",
                "channels": {}, "current_usd": (current or {}).get("cost_usd")}
    per_channel: dict = {}
    for cid in pins or []:
        price = _channel_price(st["context"], station_id, model, cid,
                               now=st["now"], ttl=MARKET_TTL_S)
        if price is None:
            return {"cost_usd": None, "basis": "unknown",
                    "why": "price_unknown:{0}".format(cid),
                    "channels": per_channel,
                    "current_usd": (current or {}).get("cost_usd")}
        per_channel[cid] = _ranker().effective_cost(price, hit, workload)
    current_usd = (current or {}).get("cost_usd")
    if current_usd is None:
        return {"cost_usd": None, "basis": "unknown", "why": "current_cost_unknown",
                "channels": per_channel, "current_usd": None}
    # 池内由平台按价选择 → 池代价取池内最低（保守：不把「最贵的那个 pin」当预期）
    return {"cost_usd": min(per_channel.values()) if per_channel else None,
            "basis": "estimated", "why": None, "channels": per_channel,
            "current_usd": float(current_usd)}


def _l1_pool_gate(st, pool, *, station, provider, model, current, workload, intent,
                  traffic_ok, traffic_why, incomparable_price=None,
                  cache_proposal_only=False) -> dict:
    """A6API L1 池变更的同一套安全门（异常面与健康面共用）。

    → {confirm, reason, note, pool_cost, budget}；任一证据不成立即 confirm=True（只提案）。
    顺序即诊断优先级：无真实流量 → 批准集不可证 → 承载非 True → 价格不可比 → 慢层缓存
    未过门 → 新池不可算/更贵 → 预算非 ok（价格意图只提案；救火仅 exhausted 降级）。
    """
    # 2026-11-18 取消渠道 pin：不再有 FROZEN 名单闸（pin 动作本身已不存在）。
    pool_cost = _pool_cost(
        st, station, provider, model, pool.get("pins") or [], workload, current)
    out = {"confirm": False, "reason": None, "note": None,
           "pool_cost": pool_cost, "budget": None, "coverage_why": None}

    def _hold(reason, note):
        out["confirm"] = True
        out["reason"] = reason
        out["note"] = note
        return out

    if not traffic_ok:
        return _hold("no_traffic_evidence",
                     "no_traffic_evidence:{0}：本轮无新 route 流量，pin 只提案".format(
                         traffic_why))
    if pool.get("approved_unknown"):
        return _hold("approved_set_unknown",
                     "L1_approved_set_unknown：批准集不可证，pin 动作只提案")
    coverage, coverage_why = _relay_coverage(
        st["context"], st["fallback"], station, model,
        canonical_model(st["fallback"], model))
    out["coverage_why"] = coverage_why
    if coverage is not True:
        return _hold("relay_coverage",
                     "L1_relay_coverage:{0}：relay 承载不可证，pin 只提案".format(
                         coverage_why or "relay_coverage_missing"))
    if incomparable_price:
        return _hold("incomparable_price",
                     "incomparable_price:{0}：价格证据不可比，pin 只提案".format(
                         incomparable_price))
    if cache_proposal_only:
        return _hold("cache_python_diagnosis_only",
                     "cache_python_diagnosis_only：慢层缓存诊断只提案，pin 不自动")
    if pool_cost is None or pool_cost.get("why") is not None:
        return _hold("cost_unknown",
                     "L1_cost_unknown:{0}：新池代价不可比，pin 只提案".format(
                         (pool_cost or {}).get("why") or "pool_cost_unavailable"))
    current_usd = _num(pool_cost.get("current_usd"))
    if current_usd is not None and pool_cost["cost_usd"] > current_usd:
        return _hold("cost_regression",
                     ("L1_cost_regression：新池有效费用 ${0:.6f} > 当前 ${1:.6f}"
                      "（同负载估算），pin 只提案").format(
                          pool_cost["cost_usd"], current_usd))
    view = _budget_view(st["context"], st["policy"], now=st["now"])
    out["budget"] = view
    state = view["state"]
    # 预算不再是决策输入（用户裁定 2026-11-19）：任何 state（ok/warn/exhausted/
    # incomplete/missing）都只记观测，不阻断 L1 收敛或价格寻优。
    if state != "ok":
        out.setdefault("notes", []).append("budget_{0}_observed".format(state))
    return out


def _price_signal_uncomparable(diag, current) -> str | None:
    """该路由的价格判据是否只有不可比证据 → 原因串（可比/与价格无关 → None）。

    price_drift（input-only 挂牌价）只解释/提案，绝不自动 429/换路；cost_basis unknown 同理。
    """
    reasons = [str(r).lower() for r in (diag.get("reasons") or [])]
    drift = [r for r in reasons
             if any(r.startswith(hint) for hint in PRICE_INCOMPARABLE_HINTS)]
    if drift:
        return "input_only_ratio:{0}".format(drift[0])
    if diag.get("intent") == "price" and (current or {}).get("cost_usd") is None:
        return "cost_basis_unknown:{0}".format(
            (current or {}).get("why") or "no_comparable_cost")
    return None


def _auto_ready(cand, verdict) -> bool:
    """候选能否自动执行：护栏通过 ∧ 余额新鲜 ∧ 成功率已知且 >0 ∧ 前置证据齐备。

    成功率 0 不是「未知」（换过去等于继续打给已知坏路）；auto_blocked 只允许人工提案。
    """
    if verdict is not True or cand.get("affordable") is not True:
        return False
    if cand.get("auto_blocked") is not None:
        return False
    if cand.get("success_known") is not True:
        return False
    return float(cand.get("success_rate") or 0.0) > 0
