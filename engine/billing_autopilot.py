#!/usr/bin/env python3
"""billing_autopilot — BILLGUARD P1 L1 自动执行器（gate 动作→自动换血，全链可回退可审计）。

设计 = 计划稿 §15.1–15.3（ROUND2 共识）的**执行面**收口：决策面在
billing_guard.gate()（纯函数，P0 影子核），本模块只做 gate 输出中 **L1 范围内**
动作的计划、执行、回退与记账——不产生新判据、不新增 HTTP 调用面（生产 applier
封装 a6api_route_pin 的 plan→apply→读回语义）。

四件面：
- plan_l1()：gate() 输出 → L1 计划（kind∈{rebuild_pool, disable_channel}）。
  rebuild_pool 按 model 去重合并，pin 提案 = 该模型 verdicts 的 allow 渠道按
  eff 升序 top-4（不足取实际）→ downgrade 渠道沉底补足 → whitelist 渠道最优先
  补位（B 语义定谳 2026-11-14：降权不出池）。出池只认 blacklist/hold/quarantine
  与 deny_channel（integrity 判黑渠道，跨模型）。其余 kind（supplier_block/
  role_swap/station_swap/breaker/alert）**原样**进 journal 待人工
  （requires_human_confirm=True），不下放执行。
- execute_l1()：预算闸（同模型 ≤1 次/日、全局 ≤3 次/日，按 journal 当日同 kind
  记录数）+ 幂等（目标集==当前集 → skip）+ rollback 前态记账（apply 前把
  pins_before 写进 journal）+ 失败行带 revert 建议。dry_run=True 只产计划行。
- revert()：按 journal 记录的 pins_before 走同一 applier 回滚并读回。
- disable_channel：站方 disable API 未接线（marketplace_disableable=true 但禁用
  接口未接）→ **只产 journal 待人工行**（requires_human_confirm=True + note）。

分层编排（计划 §3.3/§4.4，2026-11-15 落地）：
- plan_layers(verdicts, policy, now, context, *, max_one_per_route=True) →
  {layers, actions, proposed, deferred, findings, refusals, routes, policy,
  policy_revision, notes}：固定层序 L0 观察 → L1 池 → L2 同模型异站 →
  L3 异模型（仅 policy.cross_model_allow 的普通 task）→ L4 最小精确电路 →
  L5 结构化拒绝；同一路由（站/供应商/模型）每 tick 只选一个最低可行层的修复
  动作。**足证紧急（资金欠费/缓存崩塌/runway）先换路、最后才熔断**（§3.1）：
  先按同一套资格门解析合格目标（`_urgent_has_target`）并让层序产出 switch/
  overlay 动作；只有「解析不出合格目标」或「预算闸拒绝」才发 L4 精确电路
  （note `urgent_circuit_no_target:<why>` / `urgent_circuit_budget`）。目标存在但
  下游本 tick 无从执行 → `urgent_target_unresolved` deferred，绝不同 tick 又换路
  又熔断。`now` 是 **unix 秒**（TTL/冷却/余额新鲜度），gate 的帧号由
  policy.frame_minutes 推导或由 context["frame"] 覆盖。context 形状见
  「分层编排面」小节注释。
- resolve_targets(fallback, policy)：gate 的 switch 目标（契约禁止无 target 的
  switch）。只认 policy.cross_model_roles 内的角色 + wire 等价（semantics=
  equivalent）+ 已登记站 + 真实存在的模型；缺项返回空 dict（gate 出
  swap_unavailable，绝不编造）。plan_l1/plan_layers 自动把它放进 gate 的
  context["targets"]（调用方显式注入优先）。
- 分层 policy 单一真源 = 回退表 JSON 的 policy 块（`cross_model_allow`/
  `cross_model_roles` 与配额/新鲜度同处声明）；`DEFAULT_LAYER_POLICY` 只在回退表
  缺该键时兜底，且必须与 JSON 逐键相等（一致性测试钉死不漂移）。缺键走默认时
  plan["policy_sources"] 与 `policy_default:<key>` note 外显，绝不静默。
- 绑定面：生产形态（context 含 `model_providers`/`provider_models` 投影）但
  `binding_roles` 整个缺席时，绑定面不可证 → **不产 switch target**（L2/L3 跳过，
  只留 L1 池/观察/精确电路）并出 L0 finding `binding_unavailable`；无生产投影的
  旧路径（测试/诊断注入）保持按回退表角色派生绑定面的历史行为。
- 绑定面收窄（§4.3）：注入的真实绑定带 `provider`，L2/L3 选面前用回退表
  `stations[*].provider_ids` 把绑定面限定到**源站**的 provider；归属不可证
  （provider 缺/不在源站）→ 不出动作（deferred `binding_source_unproven`），绝不按
  「同模型」就近改别站绑定。
- 经济性判据口径：实测命中占比（Σcache_read/Σprompt）先过 v5 坍缩折算
  （`_cache_adjusted_hit`：只有新鲜 ∧ 基线达标 ∧ 分钟门达标 ∧ 未被暖对照/pair 聚合
  否决的 `last_evidence` 才折成 0 命中；未知/陈旧/被否决/旧的 `last_trip` 一律中性），
  再换成 `channel_ranker.cost_line` 的条件命中率（可缓存部分内的命中，见
  `_conditional_hit`）算有效费用；当前源、L2/L3 候选、L1 池代价共用 `_cost_hit`
  这一条换算链。
- 自动执行门（§4.4）：护栏通过 ∧ 余额新鲜（`fresh` 只认有限且 >0 的金额；快照新但
  金额缺失=unknown，不当有钱）∧ 质量门通过 ∧ 预算放行；已知 exhausted/质量失格的
  候选直接失格（见下面的质量门与预算闸）。排第一的候选不可自动时继续看后续候选
  （一次过期快照不整体卡成提案）。
- L4 电路身份：升级分支必须用「该路由最近一次真实 apply 成功的**切换目标**」
  （`_escalation_target`：context.applied_switches 的同 route_key 记录，或台账补了
  `source` 的同源项）；证不出目的地 → 不发电路（deferred `escalate_target_unproven`），
  绝不回退到源站电路。价格证据不可比（`price_drift` 的 input-only 比值 / 当前代价
  算不出）时一律不自动换路、不开电路，只 finding/提案（deferred `incomparable_price`）。
- L1 池重建护栏：新池按同一负载算有效费用（池内最低）并与当前源同口径比较；任一未知
  （workload/实测命中/某 pin 渠道价）或新池更贵 → `requires_human_confirm=True`。
- 价格证据（§2.1）：状态判据单点 = `_row_price_state` + `_price_usable`。只有 `fresh`
  （TTL 内的实测/市场行）能支撑**自动**动作；`configured`（models.yml 派生行，mtime
  只说明配置被改过）与 `stale` 同权 → 只解释/提案，永不自动换路。
- 目标质量门（§2.1/§4.2）：`target_quality` 按 (站, provider, canonical 模型) 聚合
  route 事件（成功含部分流式失败、取消不进分母、延迟取 attempts.ms）；样本 <
  `target_quality_min_events`(20) / 成功率 < `target_success_min`(0.90) / 部分流式失败
  > `target_partial_stream_max`(0.10) / 证据陈旧 → 失格。**未知质量**只出人工提案
  （`canary_allowed` 只是能力标记；本轮无自动 canary 调用方），绝不自动选中。
- 价格优化基准（§2.2）：`price_benchmark` = 合格候选里的最低有效费用；价格意图**只有**
  同时低于当前与基准才自动，当前已是最低价 → deferred `already_cheapest`（不动、不熔断）。
  故障意图不受基准约束（救火优先）。
- 预算闸（§2.4）：`context["route_budget"]`（可缺）→ `_budget_view`/`_budget_gate`。
  耗尽 → 结构化 refusal `budget_exhausted`（retry_after = 到北京零点）+ deferred，只放行
  `stations.<sid>.free is True` 的目标；预估超上限 → refusal `budget_exceeded`（不夹值）；
  预警/来源缺失 → 价格意图只提案。每个 switch/overlay 动作带 `budget_reservation`。
- switch 执行面（execute_switches）：attempt 与 applied 分开记账——真实控制尝试
  先写 switch_attempt 再写结果行（崩溃不白吃预算），日预算数 attempt、24h 成功
  冷却数 applied（失败不吃成功冷却）；电路发布（breaker）豁免普通预算但同一
  revision 只发布一次、失败退避 1h→4h→24h；verdicts["switches"] 只由
  billing_guard.record_switch_applied 写（本模块只转交，不复制台账）。
- switch 生效判据（`_switch_applied`）：只有 `applied===true`（= changed ∧ 读回通过）
  才记成功冷却/进 verdicts["switches"]；`changed=false`（no_change = 模板已是目标态）
  与 `readback_ok!==true` 一律不算 applied，且 no_change 不占普通预算（journal 复算
  也按结果行中性化）。switch 侧字段缺失 = 未 applied（严格判定，绝不脑补）。
- 热 overlay 面（§3.2）：**只有 L2 同模型异站**动作携带 `surface="hot_route"` +
  `overlay_entries`（`role="*"`，`canonical_model` 必须逐字等于源/目标模型；精确上游名
  走 `target_wire`，由 models.yml 库存/报价行证明，证不出就保持冷换站并外显
  `overlay_wire_unproven`）。跨模型 `role_swap` 永不带该面：OMP 没有请求头钩子
  （§3.5 contingency）→ 跨模型热路由不可证，只能走冷模板+setup+读回。条目 TTL =
  `policy.overlay_ttl_s`（默认 1800s、下限 60s）。执行面 `_switch_spec` 原样转发这两个
  字段，发布/读回/幂等归 `billing_switch`（本模块不写状态文件）。
- L1 执行面（execute_l1）：成功（`ok` ∧ 读回未失败）→ 台账（同一单写者），台账项
  补 `source`（源站/块/模型）与 `pins`（新池），观察面据此把 rebuild_pool 归到本路由。
- 请求选择器所有权（慢层/选择器分工）：plan_layers 读与预算账本**同目录**的
  `route-balancer-runtime.json`（`state_dir` 由 runner 注入），只有**新鲜 enforce**
  读回才摘除该模型受管路由上的自动 switch/overlay 动作并记 reason
  `request_selector_owned`；证据收集、findings 与电路（breaker）保持活跃。
  陈旧（>`ROUTE_BALANCER_TTL_S`）/shadow/off/非法一律不跳过（fail-open 回慢层判据）。
- ingest 去重（dedupe_request_reservations）：慢层把 route_event 记成预留之前，先用
  账本助手 `BudgetLedger.existing_request_ids` 去掉「已有**请求身份足迹**」的请求身份
  （请求预留/取消/事故 + 结算关联；动作预留 action_id 不算）——已准入流量绝不二次
  预留（同一笔请求两本账 = 10 USD 闸提前误拒），而普通 action-kind 重放照旧交给
  账本 `record_id` 幂等计 `existing`。

审计面：append-only jsonl（~/.cache/dotai/billing-guard/actions.jsonl），每行
{at, frame, kind, model, pins_before, pins_after, ok, steps, error,
requires_human_confirm}（+ note/action/prev）。台账只收**状态变更行**：dry_run 与
skip（幂等/预算拒绝/成功冷却/电路退避）不改状态，只落同目录 `actions-noise.jsonl`
轻量 ring（保留最近 NOISE_RING_MAX 行）；读取只取尾部窗口（read_journal 的
tail/since），不每轮全量解析。revert 用 record 形如
{"at","frame","kind":"revert","model","pins_before":<当前态>,"pins_after":<前态>,"ok",...}。

applier 契约（注入，生产=封装 route_pin.apply_model 语义）：
    fn(model, pins, prune) -> {"ok": bool, "steps": [str], "error": str|None}
另可注入 current_pins(model) -> list[int]|None（读当前 pin 集，幂等判定与
pins_before 记账用；缺省 None=未知 → 幂等判定跳过、pins_before 记 null）。

边界：不碰 verdicts 状态（决策面单写者是 gate，执行台账单写者是
billing_guard.record_switch_applied）、不新增 HTTP 调用面（A6API pin 事务与模板
写入都走既有 applier/switch_fn）、不做 IK/服务/数据库（§15.3 KISS 硬约束）。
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

from scripts.libs import billing_adapters as adapters

JOURNAL_PATH = Path.home() / ".cache" / "dotai" / "billing-guard" / "actions.jsonl"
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
# 预算闸（§15.1「动作预算沿用 selfheal」：≤1/模型/日、≤3/全局/日）
BUDGET_PER_MODEL_PER_DAY = 1
BUDGET_GLOBAL_PER_DAY = 3
# pin 集合大小（用户 2026-11-14 裁定：pin 3–5 个优质渠道、平台在集合内按价选择）
PIN_TOPK = 4
# 出池态（§15.2 共识表定谳 B 语义）：
#   blacklist（integrity 判黑）/hold（unlisted 无审计报价）→ **出池**，不进候选；
#   quarantine 同 blacklist 类（身份判疑，出池）
#   downgrade（坍缩/劣贵降权）→ **不出池**，保留候选但排序沉底（allow 之后）
POOL_DENY_STATES = ("blacklist", "hold", "quarantine")
# 沉底态（保留候选、排 allow 之后；不影响「是否入池」，只影响次序）
SINK_STATES = ("downgrade",)


# ---------------------------------------------------------------- 纯函数面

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
    """该模型的 pin 候选集（B 语义定谳 2026-11-14：降权不出池）。

    组序（截 topk；不足取实际）：
      ① allow 态渠道，eff 升序（settled_micros；缺 eff 排组末）；
      ② downgrade（坍缩/劣贵降权）**沉底殿后**——保留候选但排 ① 之后
         （downgrade 内部也按 eff 升序）；
      ③ 白名单渠道**末尾补位**——不在 ①② 的白名单渠道补空位（无论其态是
         hold/quarantine/判黑免疫还是根本没有该模型条目；名单免疫面）。
    出池（彻底不进候选）只认：非白名单渠道的 blacklist/hold/quarantine 态 +
    非白名单的跨模型 integrity 判黑渠道（deny_channel）+ 该模型声明的短上下文
    渠道（`channel_ranker.SHORT_CONTEXT_CHANNELS`，白名单同样不豁免：能力不足不是
    名单问题）。白名单不豁免降级——
    downgrade 态白名单渠道照沉 ②（次序不豁免）。watch 等其他非 allow 态：非
    白名单不进候选（只认 allow 是原始规格；watch 是保守观察态非确认可 pin）。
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
    """plan 层 pin 提案（plan_l1 用）：= pool_candidates。

    历史上提案层比候选层多一步「白名单渠道无条目也补位」；该补位已下沉进
    pool_candidates 的 ③ 组（白名单末尾补位），故这里只保留同名入口（既有调用面
    / 测试契约），语义单一来源，不再各自实现一份排序。
    """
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
    """rebuild_pool 按 model 合并（同模型多条渠道触发 → 单次池重建）。

    返回 {model: {"reasons": [...], "evidence_refs": [...], ...}}；保留首条动作
    作为模板（kind/model/supplier 等）。
    """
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
    """gate() 决策 → L1 计划（内部跑 gate，决策面单写者）。

    入参 verdicts/policy/now：直接喂给 billing_guard.gate(verdicts, policy, now,
    context)——gate 是纯决策面单写者（惯性/斜坡/供应商记账都在里面），本函数绝不
    重复实现判据，也绝不旁路调用。context 缺省只补 `targets`（resolve_targets：
    gate 的 switch 必须带 target/locator，缺合法目标就 swap_unavailable，不编造）。
    输出 {"l1": [Action...], "deferred": [Action...]}：
    - l1：kind∈L1_KINDS 的动作。rebuild_pool 按 model 合并为一条，pin 提案按
      B 语义定谳（allow eff 升序 topk → downgrade 沉底补足 → whitelist 补位）；
      disable_channel 恒 requires_human_confirm=True + note（站方 disable API
      未接线，只记账待人工）。
    - deferred：其余 kind 原样（含 alert；supplier_block/role_swap/station_swap/
      breaker 一律不下放），requires_human_confirm=True。
    空候选的 rebuild_pool 保留在 deferred（NO_CANDIDATE，人工复核），不下放自动
    执行——不能把池重建成空集。
    """
    from scripts.libs import billing_guard as bg  # 延迟导入：防 future 循环引用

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


# ---------------------------------------------------------------- 分层编排面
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

# 层序（§3.3 固定）：L0 观察 → L1 池 → L2 异站 → L3 跨模型 → L4 精确电路 → L5 拒绝
LAYERS = ("L0_observe", "L1_pool", "L2_station_swap", "L3_role_swap",
          "L4_circuit_open", "L5_refuse")
LAYER_RANK = {name: idx for idx, name in enumerate(LAYERS)}
KIND_LAYER = {"rebuild_pool": "L1_pool", "station_swap": "L2_station_swap",
              "role_swap": "L3_role_swap", "breaker": "L4_circuit_open"}


def _executable_kinds() -> tuple:
    """契约 §4 可执行 kind（单一真源 billing_guard.EXECUTABLE_KINDS；延迟取用防环）。

    只有这些 kind 能驱动「修复」；alert/disable_channel/supplier_block 是 finding——诊断面
    **不得**把 finding 当执行理由（否则一条隔离告警会被层序一路推到 L4 电路 → 429）。
    """
    from scripts.libs import billing_guard
    return tuple(getattr(billing_guard, "EXECUTABLE_KINDS",
                         ("rebuild_pool", "station_swap", "role_swap", "breaker")))


def _state_kind(state) -> str:
    """verdict 状态 → 由它产生的动作 kind（单一真源 billing_guard.STATE_ACTIONS）。

    渠道视图的已提交状态没有自带理由字段（`_commit` 会清掉 pending），所以判定
    「该状态的判据理由」要回到产生它的那条动作（`kind_reasons[<kind>]`）。
    """
    from scripts.libs import billing_guard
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
# 成功切换后的重复冷却（只防重复成功动作；失败不吃这份冷却）
SWITCH_SUCCESS_COOLDOWN_S = 86_400
# 电路发布失败退避（§3.4）：1h → 4h → 24h
CIRCUIT_BACKOFF_S = (3_600, 14_400, 86_400)
# 拒绝决策的默认 Retry-After：与 relay 同口径（profiles/magpie/relay-plugin/circuits.mjs
# 的 DEFAULT_RETRY_AFTER_SEC = 240）——无 expires_at 的无期限电路给同一个值，客户端
# 在两处看到的退避提示必须一致。
DEFAULT_REFUSE_RETRY_AFTER_S = 240
# 跨模型自动换路默认只许普通 task（§3.3 L3；其它角色集合默认空）
DEFAULT_LAYER_POLICY = {
    "cross_model_allow": {"task": ["glm-5.3", "deepseek-v4.1-flash-1017", "glm-5.3-flash"]},
    # 只有这些角色参与跨模型/异站目标解析（gate §4 的 cross_model_roles 同口径）
    "cross_model_roles": ["task"],
    "ordinary_per_route_day": 1,
    "ordinary_global_day": 3,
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
LAYER_POLICY_KEYS = ("cross_model_allow", "cross_model_roles", "ordinary_per_route_day",
                     "ordinary_global_day", "price_evidence_ttl_s", "balance_ttl_s",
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
# canonical 相等）；跨模型必须有具体角色 + `x-dotai-role`，OMP 无该钩子 → 永久关闭。
OVERLAY_WILDCARD_ROLE = "*"
# ---- 周期选优（健康路由）----
# 诊断槽标记：`optimization_only=True` 的槽**只**走 L2 同模型选优，L1/L3/L4 结构性不可达
# （`_plan_model` 顶部就分流到 `_plan_optimization`，异常层序一行都不会执行）。
OPTIMIZATION_REASON = "healthy_optimization"
OPTIMIZATION_ONLY_KEY = "optimization_only"
# 场景固定站（内网 mify/mify-home）：与 route_catalog.INTERNAL_STATIONS 同值
# （tests 钉住相等）。这些站按场景使用，**不做**周期价格寻优——不爬价、不比价、不换路；
# 订阅面（`stations.<sid>.free is True`）同规则，由 `_station_free` 判定。
NO_PRICE_OPTIMIZATION_STATIONS = frozenset({"mify", "mify-home"})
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
    from scripts.libs import channel_ranker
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

    缓存价缺失或为 0 时用 input 价（与 channel_ranker.prices 同口径：导出里的零缓存
    价语义不明，绝不假设免费缓存）。
    """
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
    """总输入 token（分区正确口径）：anthropic 的 `in` 不含 cache，必须加上分区。

    routing 的 `in` 是 uncached 部分（adapter 明确按 anthropic 语义归一）。若直接拿它
    当总输入算 hit，会把 in=1000/cache_read=9000 算成 100% 命中，同时漏掉 9k 缓存
    token 的成本负载（复核 P1）。
    """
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
    """失败闭集（§2.7）：ok / client / rate_limit / auth / fail / unknown。

    **顶层 2xx ≠ 干净成功**：归一层的 `route.outcome_class`/`partial_stream_failure`/
    `attempts` 才是结论真源（顶层 200 但链路上有 502/PROTOCOL_ERROR 的请求在观察面
    就是「仍命中」，不能因为状态码好看就判恢复）。判据顺序：
      ① adapter 归一分类（最具体）：`failed` 与 `partial_failure` 都是站点可用性失败；
         `client_cancel`/`client_error`/`rate_limited`/`auth_error` 保持各自类别；
      ② 旧行（无 `outcome_class`）：顶层 status 闭集优先（4xx 客户端/429/401/403），
         仍是 2xx 时再看归一证据（部分流失败标记、任一非 2xx 尝试、`final_ok is False`）。

    client（400 invalid_request、499 canceled）与 rate_limit（429）/auth（401/403）
    是客户端或配置面问题，不进站点成功率分母；只有 ok 与 fail 参与可用性统计。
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
    """真实负载画像（被动 route_event）：同一负载 token 均值 + 实测缓存命中/成功率。

    只认「最近 window_s 内、最多 max_events 个请求」（§4.4）；usage 不完整的事件不
    参与负载与命中，但仍计入成功率。缓存命中 = Σcache_read / Σprompt（与
    cache_hit_rate 的逐请求口径一致：prompt 已含缓存命中部分）。
    返回 {"requests","usage_requests","workload","hit","hit_known","success_rate",
          "success_known","window","cursor"}。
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
    """实测缓存命中占比（Σcache_read/Σprompt）→ `channel_ranker.cost_line` 的条件命中率。

    `cost_line` 的 h 是「**可缓存部分**（input × Workload.reusable_fraction，默认 0.8）
    内的命中率」；route_event 实测的 hit 是「全部输入里的命中占比」。直接传实测值会把
    缓存收益按 r 打折：100k 输入 / 90k cache_read（实测 0.9）在 r=0.8 时被当 90% 条件
    命中，只抵掉 0.072 的可缓存写-读差价，而真实可缓存部分几乎全命中 → 少算 ~20%。
    换算 `min(1.0, hit / r)`；hit 未知（None）返回 0（零收益估算，调用方仍标 estimated）。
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
    """carrier 快照 `pairs` → 该目标的 pair 行（canonical 身份匹配，绝不猜前缀）。

    relay 的 pair 键是**它收到的模型串**：既可能是 canonical 键，也可能是登记 wire
    （生产实测 `cb/deepseek-v4.1-flash`），而调用方给的是回退表模型键。因此按「模型串 →
    canonical → 本站登记 wire → 全局唯一登记 wire」顺序找，且每个候选键都重新验证
    canonical 相同：不同模型的行绝不当本目标证据（拿别的模型的坍缩给这个目标涨价 =
    跨身份借证据）。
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
    """pair → **现况**判定证据（`last_evidence` 优先；只有熔断态仍成立才用 `last_trip`）。

    relay 的 `shadow.lastEvidence` 每次判定都写（不熔断的健康判定也写，链断/证据不足
    时清成 null），`shadow.lastTripEvidence` 只在熔断那一次写；两者都没有时间戳，先后
    关系只能按生产语义：`last_evidence` 恒不旧于 `last_trip`。所以：
    - 有 `last_evidence` → 它就是现况：**旧的熔断证据绝不覆盖更新的健康判定**；
    - `last_evidence` 缺失且 pair 仍 `incident_active` → 用 `last_trip`（熔断态成立，
      最后一次判定就是那次熔断）；
    - 其余（无判定 / 已恢复）→ None：没有现况证据，不是低命中。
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
    """该判定是否**已证实持续低命中**（v5 口径；未知/被守卫拦下一律不算）。

    - 基线：`baseMissing=true` 是冷链早退（基线 < lowAbsFloor）；基线有效时生产者
      **不写这个键**，所以这里只拒显式 true，数值 `base` 仍须 ≥ `CACHE_BASELINE_FLOOR`
      （生产者换了 floor 时两者互补，缺一不可）。
    - 持续性：`minuteGateOk=true`（连续 5 个已结束分钟桶各含合格低命中 ∧ 首条低命中起
      ≥5min）∧ `eligibleLowBuckets ≥ 1` ∧ `lowWin ≥ 1`；缺键/0 = 没到分钟门 = 不算。
    - 守卫：`pairSuppressed`/`warmSuppressed` 必须显式 false —— 被暖对照或 pair 聚合
      否决说明站内仍有暖通道，本链低命中不是坍缩；缺失（旧快照）按未知处理。

    COHORT 熔断（仅显式开启才有）不在此列：它的分钟门是 `cohortMinuteBuckets`，代价面
    不为它另立第二套口径（计划要求 COHORT 默认关），保持中性 = 不罚。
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
    """(站, provider) → 快照 carrier uid（`cache-breaker-<carrier>.json` 的文件名段）。

    carrier = relay **manifest id** = operator/站 uid（生产者实证：`provider.mjs` 用
    `manifest.id` 作 `effCarrier` → `breaker.check`，快照按 `${provider}/...` 的站段
    写 `cache-breaker-<manifest.id>.json`）。并站（mify 的 Mify/Mify-mimo/Mify-ppio）
    共用同一份文件，models.yml 的 provider 块名**不是**载体身份——用块名查只会永远
    miss（旧实现据此把整站证据读成中性）。

    归属必须显式：块名须由回退表 `stations.<sid>.provider_ids` 解析到目标站；解析
    不出时只接受「块名折叠后就是站 uid」（单块站旧形状），解析到别的站 → None：
    中性，绝不拿别站的读数给这个目标定价。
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
    """实测命中 → 代价估算用命中：只有**新鲜且已证实持续**的 v5 低命中折成 0。

    中性（原样返回）：命中未知、无 `context["cache"]`、快照/carrier 非显式新鲜
    （`stale` 缺键 = 未知）、carrier 归属证不出或跨站、该模型没有现况证据、证据未到
    分钟门或被暖对照/pair 聚合否决（见 `_cache_evidence_is_low`）。本函数只服务
    `effective_cost`/`steady_cost` 估算，绝不产生 urgent/换路/电路。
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
    """画像缓存（同一次编排内同一目标只算一次）。

    放宽链只放宽 provider 面，**绝不跨站借流量**：候选站没有自己的 route 证据时
    必须承认「未知」（hit 按 0 估、标 estimated），不能拿源站的命中率冒充候选实测。
    """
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
    """(站, provider, 模型) 在真实负载下的代价用命中率（**唯一换算链**）。

    实测命中 → v5 坍缩折算（`_cache_adjusted_hit`）→ 可缓存部分换算（`_conditional_hit`）。
    当前源、L2/L3 候选、L1 池代价全部走这一条链：任何一处自己再算一遍，同一负载就会在
    两个目标上用不同命中率比价。返回 `(profile, hit_for_cost, conditional)`。
    """
    profile = _profile(st, station_id, provider_id, model)
    hit_for_cost = _cache_adjusted_hit(st["context"], station_id, provider_id,
                                       model, profile["hit"])
    return profile, hit_for_cost, _conditional_hit(hit_for_cost, workload)


def _alias_index(fallback) -> dict:
    """`stations[*].aliases` 的逆查表：wire 名 → canonical 模型键（逐字，不剥前缀）。

    只收录回退表 `models` 里**真实存在**的键（`glm-5.3-flash` 这类只出现在 aliases 的
    历史键不收录——它没有登记模型，映射过去等于凭空造模型）；同一 wire 指向多个
    canonical（跨站登记冲突）→ 两个都不收（有歧义不猜，与 `_block_match` 同口径）。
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
    """wire 名 → 回退表 `models` 键（`stations[*].aliases` 的逆映射，逐字匹配）。

    站内登记的多段 wire（`zhipuai/glm-5.3`、`cb/deepseek-v4.1-flash`）在**不同站**上是
    同一个模型，身份判据必须是 canonical 键；未登记前缀/日期绝不盲剥（§4.1），未知 →
    原样返回（调用方仍按未知处理，不猜）。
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
    """provider/站 token → **carrier uid**（全小写；`A6API`→`a6api`、`Jiji-Glm`→`jiji-glm`）。

    只做大小写归一，**不做** `Jiji-Glm`→`jiji` 这类猜测：那需要回退表 stations 声明，
    由 `_provider_owner` 显式解析；单独一个 token 无法证明它属于哪个 operator。
    """
    text = _text(value)
    return text.lower() if text else None


def _provider_owner(fallback, station, provider) -> str | None:
    """provider token → 它属于的已登记站 uid（`stations.<sid>.provider_ids` 反查）。

    两侧都按 `_carrier_of` 折叠：回退表写 `Jiji-Glm`/`A6API`，route_event 写
    `a6api`/`mify`（magpie carrier uid 全小写）。命中唯一声明 → 该站 uid；
    未登记/不唯一 → None（**不猜**：判不出归属就不做质量归因）。
    """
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
    """事件是否属于该目标身份（provider 是路由行的真实载体身份，站 uid 只作校验）。

    route_event 的站归属由 guard 的 `event_station_id` 决定：route 视图没有真站字段时
    **站 uid 就是 carrier uid**（`station_id == provider_id == a6api`），而回退表声明的是
    provider 块名（`A6API`/`Mify`/`Mify-ppio`/`Jiji-Glm`）。判据是**归属**而不是字面：

    · 事件 provider 若能被 `stations.<sid>.provider_ids` 唯一解析到某个站，就必须与
      目标站一致；字面相等（`A6API` ≡ `a6api`）只是其中一种形态，不再要求块名逐字
      相等——`mify`（operator/manifest id）是 `Mify-ppio` 这个块的真实载体身份；
    · 事件 provider 解析不出（operator uid / 未登记 / 歧义）时，只接受「它就是目标
      operator uid」且目标块确属该站：绝不让 `a6api` 的流量记到 `alt-a` 的账上；
    · 事件有站字段而站不是目标站 → 矛盾，直接排除（宁可 unknown，不算错身份）。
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
    """目标质量画像（被动聚合；§2.1/§4.2）：(站, provider, canonical 模型) 的 route 事件。

    口径（单一真源，禁止调用方另算）：
    - 成功 = `route.outcome_class ∈ {ok, partial_failure}`（`final_ok is True` 即拿到
      结果）；`partial_stream_failure` **同时**计一次部分失败（顶层 2xx ≠ 干净成功）；
    - `client_cancel` 不进成功率分母（客户端掐断绝不是站故障），另计 `cancellations`；
      `client_error`/`auth_error`/`rate_limited`/`unknown` 同样不进分母；
    - 延迟取 `route.attempts[*].ms`（p50/p95，最近秩）；尝试级失败率 =
      Σavailability_failed_attempts / Σavailability_attempts（有尝试证据时）。
      **分母/分子优先取归一层的未截断字段**：`route.attempts` 明细最多保留 20 条，
      拿 `len(attempts)` 当分母会在长重试链上低估尝试数与失败数；旧行没有
      `availability_*` 才回退 `len(attempts)` 与短键 `failed_attempts`（同值镜像）。
    - `requests` 只数 `window_s`（默认 2h，与 `USAGE_WINDOW_S` 同口径）内的事件；
      `last_ts`/`fresh` 看**全部**匹配事件的最新时间（旧证据 = stale，不是「无样本」）。
    事件模型按 canonical 身份匹配（同站登记的 wire 别名视为同一目标），身份维度用
    `_quality_identity`（provider 为准，站 uid 只作显式归属校验）。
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
    """单条市场/报价行 → 价格状态（**唯一判据**，`_market_price`/`_channel_price` 共用）。

    状态闭集：missing/invalid/stale/configured/fresh。`configured`（models.yml 派生）
    与 `stale` 同权：都只解释/提案，永不支撑自动换路——判据单点是 `_price_usable`。
    """
    if row is None:
        return {"state": "missing", "prices": None, "observed_at": None}
    prices = _unit_prices(row)
    observed = _ts(row.get("observed_at", row.get("ts")))
    tariff_evidence = None
    if "tariff" in row:
        from scripts.libs.billing_tariff import TariffError, resolve_tariff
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

    `configured` = models.yml 派生行（`price_source == "configured"`）：它的
    `observed_at` 只是配置文件 mtime——**配置被改过**既不等于「价格被观测过」，也不
    等于「它当前有效」（一次 setup 就会刷新整表 mtime，却不会有任何真实报价验证）。
    因此 configured 与 stale 同权：只进解释/提案面，永不支撑自动换路（判据单点是
    `_price_usable`，调用方不得另立口径）。
    """
    return _row_price_state(_market_row(context, station_id, model), now=now, ttl=ttl)


def _price_usable(price) -> bool:
    """价格证据能否支撑**自动**动作：只有实测新鲜的市场/观测行可以。

    单一判据：`fresh` 才可自动；`stale`（过期/无时间戳）与 `configured`（配置派生）
    一律只解释/提案。所有读价格状态的调用方都必须走这里，避免出现第二套口径。
    """
    return str((price or {}).get("state")) == "fresh"


def _balance_state(context, station_id, *, now, ttl) -> dict:
    """同站余额新鲜度（≤2h）：fresh/stale/exhausted/unknown/missing。

    `fresh` 只认**有限且 >0** 的金额：快照时间新但金额缺失/非法（provider_status 的
    `build_snapshot_stations` 每次刷新都会写「新 imported_at + null 余额」）不是「有钱」。
    旧实现把这种快照当 fresh → 候选被当成 affordable 可自动换入、global 余额门也只认
    state（未知被静默当成可用）。未知一律 `unknown` + `balance_usd=None`，绝不按 0 猜。
    """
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

    schema（与 `billing_switch.load_fallback` 同口径，单一真源）：
    `{stations: [str], suppliers: [str], channels: [int > 0]}`。
    · 整个 denylist 缺席 = 三个空列表（无排除）；在场但不是对象（含 None）→ error；
    · 缺字段 = 空列表（声明是「只排除这些」）；未知键 → error（拼错的排除名单不能静默
      变成「没有排除」）；
    · 已知字段类型错 / 渠道非正整数 → error（**绝不**静默丢弃一条人工屏蔽）。
    `tolerant_ids=True` 只给**消费侧**用：guard 的 `denylist_context` 投影历史上把渠道 id
    转成字符串，消费时按 `_channel_id` 归一；声明侧（回退表/context 原始面）仍要求正整数。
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
    """硬排除面（站点/供应商/渠道）：denylist 不因白名单豁免（策略排除，不是观测态）。

    来源：`context["denylist"]`（runner 注入的投影）优先；缺席时读
    `context["fallback"]["denylist"]`（回退表声明——只有 dict 形态能读，路径形态由
    runner/guard 先把投影注入 context）。两份都是同一 schema（`_norm_denylist`）。

    已知键类型错 → 返回 `error`；调用方必须 fail-closed（`layer1_pool` 弃权、
    `_target_candidate` 拒绝），绝不把「名单读不懂」当成「没有排除」。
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
    """市场快照行的健康资格门（实现归属站适配器，决策层不硬编码 A6API 字段）。

    L1 自动 pin 是**生产执行**：低价但下架或近期全失败的渠道进池只会把流量打到坏路。
    """
    return adapters.adapter_for(adapters.A6API_STATION).market_unhealthy(row)


def _ranker_rows(market_rows, model, *, station=None, now=None):
    """市场快照行 → `a6api_route_pin.rank_pin_candidates` 认的行（**只翻译键，不排序**）。

    决策层的市场行与 ranker 行本来就是同一套 micros 字段（`input_price_micros` 等），
    差的是 ranker 需要的 `model_name` / `channel_id` 与定价口径声明键。缺
    `recent_success_rate` 的渠道**不臆造成功率**——ranker 会按成功率不足排除它，自动面
    因此只在「有成功率证据的批准渠道」里排序（批准但无证据的渠道保留原状，不因缺证据
    被自动剔除）。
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
    """自动面的**批准集**：只有「当前 live pins」一个来源（2026-11-18 取消人工 pin）。

    规则：
      · 有 live pins → 它就是批准集（自动面只能在其内重排/剔除）。
      · 没有 live pins → `unknown=True`（自动面弃权，只提案）。
    返回 `(approved_ids, source, unknown)`。
    """
    if current_pins is None:
        return [], None, True
    live = [cid for cid in (_channel_id(x) for x in (current_pins or []))
            if cid is not None]
    return sorted(set(live)), "current_pins", False


def _channel_cache_hits(context, fallback, model) -> dict:
    """`context["channel_cache_hits"]` → 该目标模型的 `{channel_id: 实测命中}`。

    runner 直接落 `a6api_route_pin.measured_hit_evidence(已载入事件窗)["hits"]` 的预聚合
    结果（`{model: {cid: rate}}`，键是 relay/账单面上的原始模型串）；规划面**零 IO**、
    零窗口过滤——窗口口径由生产者唯一决定，planner 不再另立第二套。

    模型身份只走回退表**显式**别名（raw model → canonical）：别的 canonical 的命中绝不
    借给本目标（渠道 hit 是 (模型, 渠道) 属性）；同一渠道出现互相矛盾的读数 → 该渠道
    丢弃（未知不猜）；非数值/非法渠道 id 跳过。
    """
    raw = _pick(context, "channel_cache_hits", default=None)
    if not isinstance(raw, dict) or not raw:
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


def layer1_pool(verdicts, model, context=None, *, topk: int = PIN_TOPK,
                now=None, workload=None) -> dict:
    """L1 池提案（A6API 内部渠道重建）：**批准集内**按缓存折合有效费用取 topk。

    唯一候选/排序源是 `a6api_route_pin.rank_pin_candidates`（与 `_ideal_pins`、pin 任务
    面同一份实现、同一个 `PIN_TOPK`）。本函数只做两件决策层的事：
      ① 资格门：观测态出池（非白名单 blacklist/hold/quarantine/跨模型判黑）、denylist
         （站/供应商/渠道硬排除）、市场健康门、价格新鲜度门；
      ② 批准集门：自动面**只能从批准集里剔除/重排**——新出现的便宜渠道绝不自动引入
         （它们只进 `new_candidates` 证据面，等人工确认）；批准集未知（无 current_pins
         且无 override）→ `approved_unknown=True`，调用方必须只提案。
    返回 {"pins","ranked","excluded","considered","approved","approved_source",
          "approved_unknown","new_candidates"}。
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
        measured_hit=_channel_cache_hits(ctx, ctx.get("fallback"), model)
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


# ---------------------------------------------------------------- 回退表与候选

def _norm_fallback(data) -> dict:
    """v1/v2 回退表 → 只暴露已登记契约键（未知键/注记忽略，不猜语义）。

    `denylist` 是**策略排除面**（人工屏蔽），必须原样保留给 `_denylist`/
    `denylist_context` 消费：`_norm_denylist` 归一已知键（stations/suppliers 字符串列表、
    channels 正整数列表），已知键类型错 → `denylist_error`（不是静默丢弃）；`error`
    只在回退表本身不可用（顶层非对象）时置位。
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
    """回退表 JSON 的 policy **原始块**（分层 policy 的单一真源）。

    `billing_switch.load_fallback` 的投影只暴露它自己的已登记契约键，`cross_model_roles`
    不在其中 → 按 path 直读该块。读不到/坏 JSON → {}（缺键由 layer_policy 兜底并记
    `source=default` 外显，绝不编值）。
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

    `layer_policy` 额外携带 policy 原始块（分层单一真源；缺键由 layer_policy 兜底）。
    读不到/损坏 → {"error": ...}（L2/L3 记 swap_unavailable，不猜替代；§4.2）。
    """
    raw = _pick(context, "fallback")
    if isinstance(raw, dict):
        out = _norm_fallback(raw)
        out["layer_policy"] = _layer_policy_keys(raw.get("policy"))
        return out
    try:
        from scripts.libs import billing_switch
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

    非法值（类型错/非正数/allowlist 非 {str: [str]}）→ ValueError（显式失败不猜值）。
    需要知道每个键的来源（是否走了默认）用 `layer_policy_with_sources`。
    """
    return layer_policy_with_sources(policy, fallback_policy)[0]


def layer_policy_with_sources(policy=None, fallback_policy=None) -> tuple[dict, dict]:
    """→ (合成 policy, {key: 来源})；来源 ∈ `default` / `caller_policy` / `fallback_json`。

    单一真源是回退表 JSON 的 policy 块（`cross_model_allow`/`cross_model_roles` 与配额/
    新鲜度同处声明）：回退表给了该键就**以它为准**（覆盖调用方 guard policy），只有回退
    表缺键才回退调用方 policy、再缺才用模块默认。来源必须外显（plan["policy_sources"]
    + `policy_default:<key>` note）——把默认值静默当成配置值正是本次要消灭的漂移。
    """
    out = {"cross_model_allow": {}, "cross_model_roles": [],
           "ordinary_per_route_day": 1,
           "ordinary_global_day": 3, "price_evidence_ttl_s": MARKET_TTL_S,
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
        for key in ("ordinary_per_route_day", "ordinary_global_day",
                    "price_evidence_ttl_s", "balance_ttl_s"):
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
    """模型的当前站：回退表 models.<model>.primary_station；缺声明 → a6api（唯一能按
    channel 过滤的站，也是观测态 verdicts 的来源站）。

    仅用于「回退表的声明面」（target 解析的源站排除）；**诊断/动作身份**必须走
    `_route_station()`：动作站身份不允许从缺声明直接默认 a6api（会给别站的路由发
    a6api 电路）。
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
    """诊断/动作的站身份（顺序固定）：动作自带 → verdicts 条目（唯一）→ 回退表声明。

    三处都没有 → None（调用方据此拒绝发布电路：`circuit_skip:no_station`）。**绝不**
    默认 a6api——那会把 jiji/订阅站的观测结论落成 a6api 的电路（错误站点被拒付）。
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
    """`context["provider_models"]`：models.yml 的 `{provider 块: 模型 id 集}`；缺 → None。

    None = **未注入**（旧路径不可证，只按单块站声明判身份）；在场（含空表）= models.yml
    真源已给出，块是否「真实提供该模型」必须由它证明（逐字 / 已登记别名 / 末段相等）。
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
    """该块里**真实登记**的 wire 模型名（逐字 / 已登记别名 / **末段**唯一命中）。

    别名只认回退表 `stations.<sid>.aliases[<model>]` 已登记的 wire（未登记前缀/日期不盲剥）。
    多个候选同时命中（末段撞名）→ None（歧义不猜）：执行器需要精确 wire 才能校验。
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
    """站 → provider 块名（**只认字符串块名**，绝不把 list `str()` 成 "['A6API']"）。

    顺序：① `context["model_providers"][model]`（绑定投影，最权威，须属于该站）；
    ② 该站的 `provider_ids`：单块 → 该块；多块 → 用 models.yml 库存（`provider_models`）
    按「别名/末段」唯一命中；③ 站未声明 provider_ids → 站名原样（a6api → A6API）。
    **判不出（多块站无投影/命中不唯一）→ None**：既有实现取「首块」会给并站（bytecat/
    mify 这类）写出错块名，电路永不命中、执行器改错面。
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
    """电路身份的源 provider 块名 → `(provider|None, wire_model|None, blocked_by|None)`。

    契约（§3.4/§4.3）：relay 的 429 seam 只带 provider/model，**电路身份必须是 models.yml
    块名且真实提供该模型**，否则发布出去永不命中（卡片显示熔断而请求照放）。返回
    `(块名, wire 登记名, blocked_by)`：wire 名交给执行器校验，条目写请求面名字：
    · 站不在回退表 `stations` → `unknown_station`（电路无处安放，绝不默认 a6api）；
    · 用绑定投影/单块站/别名末段解析出块（`_provider_of`）；判不出 → `no_provider_binding`；
    · models.yml 库存在场时块必须登记（否则 `unregistered_provider`）且真实提供该模型
      （别名/末段，否则 `no_provider_binding`）。
    库存未注入（None）= 旧路径不可证：只做「块名解析」档，不额外否决（与 `_provider_of`
    同口径，绝不凭空发明证据）。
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

    动作 `provider_id` 必须是 models.yml 块名。并站（bytecat/mify 这类多块站）里取「首个
    块」会让执行器改错面/电路永不命中——判不出就不写身份（宁可缺省，不写错）。回退表没
    声明该站的 provider_ids 时沿用 `_provider_of` 的既有口径（A6API / 站名原样）。
    """
    return _provider_of(station, fallback, model, context)


def _roles_for_model(fallback, model) -> list[str]:
    """引用该模型的角色（task 优先，其余字典序；L2/L3 的 locator 由此而来）。"""
    roles = []
    for role, decl in sorted((fallback.get("roles") or {}).items()):
        if isinstance(decl, dict) and _text(decl.get("model")) == model:
            roles.append(str(role))
    return sorted(roles, key=lambda r: (r != "task", r))


def _models_on_station(fallback, station) -> list[str]:
    sid = _station(station)
    out = []
    for model, decl in sorted((fallback.get("models") or {}).items()):
        if isinstance(decl, dict) and _station(decl.get("primary_station")) == sid:
            out.append(str(model))
    return out


def _role_locators(role) -> list[dict]:
    """单 role 的两个绑定面（§4.3 分别定位，与 billing_guard/billing_switch 同形）：

    `modelRoles.<role>`（kind=role）与 `<role>.agentModelOverrides.<role>`
    （kind=agent，parent=<role>）。一个动作只带一个 locator。
    """
    role = str(role)
    return [
        {"path": "modelRoles.{0}".format(role), "kind": "role", "name": role,
         "parent": None},
        {"path": "{0}.agentModelOverrides.{1}".format(role, role), "kind": "agent",
         "name": role, "parent": role},
    ]


def _selected_locators(st, locators) -> list[dict]:
    """动作的绑定面选择：默认只取第一面（每路由每 tick 一个动作）；
    `multi_binding`（plan_layers(max_one_per_route=False)）才返回全部绑定面。"""
    return list(locators) if st.get("multi_binding") else list(locators)[:1]


def _production_shape(context) -> bool:
    """生产形态：context 已注入 models.yml 投影（`model_providers`/`provider_models`）。

    runner 一定同时注入 `binding_roles`（读失败也注入 `{}` + `binding_roles_unavailable`
    alert）；只有投影在场而绑定表**整个缺席**才是本工具的「绑定面不可证」缺口。
    """
    for key in ("model_providers", "provider_models"):
        if isinstance(_pick(context, key, default=None), dict):
            return True
    return False


def _binding_gap(context) -> str | None:
    """生产形态缺 `binding_roles` → 缺口原因串（不产 switch target）；None=可解析。

    无生产投影 = 旧路径（测试/诊断注入的回退表形态），保持按回退表角色派生绑定面的
    历史行为不动——那条路径的「角色名 == 模型」推断只在缺少真实绑定投影时使用。
    """
    if isinstance(_pick(context, "binding_roles", default=None), dict):
        return None
    return "binding_roles_missing" if _production_shape(context) else None


def _binding_faces(context, model, *, allow_roles=None, prefer_roles=None):
    """该模型的**真实绑定面** `[{role, locator, provider}]`；None=`binding_roles` 未注入。

    注入面由 runner 按当前 env 可写 config 只读投影而来；`role` 是**绑定名**（agent 面取
    agent 名，不继承 parent）。动作绑定只能取自这里——「角色名 == 模型」的旧推断会让 glm
    的换站动作改到绑着 deepseek 的 `modelRoles.task` 上（locator 与 model 不一致，执行面
    必然拒绝）。跨模型硬 deny 由调用点（L3/`resolve_targets`）用
    `billing_guard.cross_model_block` 判：L2 同模型异站对 oracle 面仍合法，不能在这里一刀切。
    """
    table = _pick(context, "binding_roles", default=None)
    if not isinstance(table, dict):
        return None
    return [{"role": row["role"], "locator": row["locator"],
             "provider": row.get("provider")}
            for row in _guard().binding_rows(
                table, model, allow_roles=allow_roles, prefer_roles=prefer_roles)]


def _legacy_faces(fallback, model, *, allow_roles=None):
    """旧路径绑定面（按回退表 roles 里引用该模型的角色派生两个绑定面）。"""
    allowed = {str(r) for r in allow_roles} if allow_roles is not None else None
    out = []
    for role in _roles_for_model(fallback, model):
        if allowed is not None and str(role) not in allowed:
            continue
        for locator in _role_locators(role):
            out.append({"role": str(role), "locator": locator, "provider": None})
    return out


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
    """把绑定面限定到**源站自己的 provider 块**：→ (kept, unproven)。

    同一模型多站各绑不同角色时（生产：a6api/glm 与 mify/glm 同时存在），glm 在 mify 的
    诊断不得改 A6API 的绑定面——face.provider 不在源站 `stations.<sid>.provider_ids` 里
    就不是这条路由的绑定面。归属不可证（源站声明缺失 / face 无 provider / provider 不在
    任何已声明块里）一律算 unproven：调用方据此**不出动作**（`binding_source_unproven`），
    绝不按「同模型」就近猜绑定。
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
    """候选 → 已登记 operator station_id；未登记 → None。

    v2 回退表的 `stations` 以 operator uid 为键（a6api/jiji/mify…），provider 块归属
    由 `provider_ids` 声明；候选行里的 `station` 仍可能是 provider 名，故两种写法都认。
    """
    decl = _row_station(alt)
    if decl and _station(decl) in {_station(k) for k in (stations_tbl or {})}:
        return _station(decl)
    provider = _text(alt.get("provider_id")) or _text(alt.get("provider"))
    return _provider_station(provider, stations_tbl)


def resolve_targets(fallback, policy=None, binding_roles=None, provider_models=None) -> dict:
    """gate 的 switch 目标解析（契约：switch 必须带 target+locator，绝不编造）。

    两档判据（计划 §3.3/§4.4）：
      · 同模型异站（station_swap）：必须 `semantics == "equivalent"`（wire 等价证明）；
      · 跨模型（role_swap）：目标模型在 `policy.cross_model_allow[role]` 里即可
        （**允许 variant**——cross_model_allow 就是那条显式授权），但仍需
        role ∈ `policy.cross_model_roles`、目标 provider 已登记、目标模型真实存在、
        目标站 ≠ 当前站。
    公共硬条件：① 目标 provider 已在 fallback["stations"][*].provider_ids 登记；
      ② 目标模型在 fallback["models"] 里真实存在（有 primary_station）；
      ③ 目标站 ≠ 当前站（同站不是「换」）。
    返回 `{"model:<m>": node, "station:<sid>:<m>": node, "station:<sid>": node}`：
    - model 键：该角色当前模型的替代（先同模型等价异站，再 allowlist 内的跨模型）；
    - `station:<sid>:<m>` 键：每站每可承载模型一条（站级批量换由 gate 按受影响模型
      逐条展开到这里，target 精确到模型，不按裸站批量换所有模型）；
    - `station:<sid>` 键：该站首个可解析模型节点（保留旧键语义，缺省回退面）。
    无合法目标 → 空 dict（gate 出 swap_unavailable 告警，不编造 target）。
    `binding_roles`（`{model: [{role,parent,provider,locator}]}`，见
    `billing_guard.binding_rows`）：在场时**逐模型**解析，角色必须是真实绑定该模型的
    角色（优先 `cross_model_roles`），节点随带该绑定的 locator；无绑定 → 该模型无 target。
    `provider_models`（models.yml 库存投影）在场而 `binding_roles` 缺席 = 生产形态缺绑定
    投影 → **恒空**（绑定面不可证，绝不按角色名推断 locator）。
    """
    pol = policy if isinstance(policy, dict) else {}
    if isinstance(provider_models, dict) and provider_models and binding_roles is None:
        # 生产投影在场（models.yml 库存）但绑定表整个缺席：绑定面不可证 → 不产 target。
        # 旧路径（既无投影也无绑定）保持下面的角色派生历史行为不动。
        return {}
    allowed_roles = [str(r) for r in (pol.get("cross_model_roles")
                                      or DEFAULT_LAYER_POLICY["cross_model_roles"])]
    allow_table = pol.get("cross_model_allow")
    if not isinstance(allow_table, dict):
        allow_table = DEFAULT_LAYER_POLICY["cross_model_allow"]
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

    def _resolve(model, role, *, exclude_station, provider=None, provider_models=None,
                 denied=False):
        alts = [a for a in list((models_tbl.get(model) or {}).get("alternates") or [])
                + list((roles_tbl.get(role) or {}).get("alternates") or [])
                if isinstance(a, dict)]
        # 跨模型硬 deny：oracle-/private-code-/reviewer/vision 绑定名，或订阅/未登记
        # provider 的绑定面 → ② 档整段不产（同模型异站不受影响，另有 proposal-only 规则）。
        allowed_models = set() if denied else {
            str(m) for m in (allow_table.get(role) or [])}
        # ① 同模型 wire 等价异站优先（L2 层，必须 equivalent）
        for alt in alts:
            if _text(alt.get("model")) != model:
                continue
            if _text(alt.get("semantics")) != "equivalent":
                continue
            node = _node(alt, role, exclude_station=exclude_station)
            if node is not None:
                return node
        # ② allowlist 内的跨模型（L3 层：cross_model_allow 即显式授权，variant 可用）
        for alt in alts:
            target_model = _text(alt.get("model"))
            if target_model is None or target_model == model:
                continue
            if target_model not in allowed_models:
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
        denied = _cross_model_block(role, provider=provider,
                                    provider_models=provider_models) is not None
        node = _resolve(model, role, exclude_station=station_id, provider=provider,
                        provider_models=provider_models, denied=denied)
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
    """→ [(role, model, locator|None, provider|None)]：每个源模型只取真实绑定该模型的角色。

    `binding_roles` 缺失（None）= 旧路径：按 `policy.cross_model_roles` 顺序取回退表
    `roles.<role>.model`，locator 由 gate 按角色名派生（本层返回 None）。
    `binding_roles` 在场 = 严格路径：遍历绑定表里的真实模型，逐模型选一个绑定角色
    （优先 `allowed_roles` 内的角色 —— 普通 task 面），locator 随节点下发（gate 仍会
    用同一选择逻辑复选，两者同源不漂移）。角色 = **绑定名**（agent 面不继承 parent）。
    **模型没有任何绑定时不产 target**：gate 因此只能发 swap_unavailable，绝不拿别的
    模型的绑定冒充。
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
    """gate 的 context：只补 `targets`（调用方显式注入优先），不改调用方 dict。

    `binding_roles` 在场时 targets 也按真实绑定逐模型解析（同一选择逻辑，杜绝两份漂移）。
    生产形态缺 `binding_roles`（`_binding_gap`）→ targets 恒空：gate 只能出
    swap_unavailable，绝不发无真实绑定的 switch（L0 finding binding_unavailable）。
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
    """能力/边界不兼容 → `(kind, reason)`；`kind` ∈ {"reject", "unknown"}，可接受 → (None, None)。

    自动换路要求**双端都显式声明**必需能力（positive source+target）：
    `protocol`/`images`/`context_window`/`max_output`。任一侧缺字段 = 未知 =
    不可自动（`unknown` → 只进人工提案；绝不按「未声明=兼容」放行）。
    兼容判据（proven 不兼容 → `reject`，硬失格）：
      · protocol 逐字相等；
      · images：目标 `image` 是源 `text` 的**超集**（允许），目标 `text` 装不下
        源 `image`（`capability_images_insufficient`）；
      · context_window/max_output：候选 ≥ 源；
      · 源已声明的可选约束 `tools`/`privacy`/`effort` 必须目标也声明且一致
        （目标缺 = unknown；不一致 = reject）——隐私/私有代码绝不因缺证据放宽。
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
    """relay 是否**真的承载**该目标路由 → `(True/False/None, 稳定短因|None)`。

    唯一真源 = `context["relay_coverage"]`（runner 注入 `{站 uid: {模型: bool}}`，
    只投影生成物里真实存在的按量路由）。键 = 生成物 `routes.json` 的 `upstream`
    （= relay manifest id = operator 站 uid）+ `model`（逐字 wire 名）；规划面按回退表
    把 provider 块映射到站，模型侧同时认**已注册**的 canonical ↔ wire 对应身份
    （`stations.<sid>.aliases`）——两者是同一个真实生成目标，查哪个键都得同一答案。

    不猜：未登记前缀/日期绝不剥着拆；键缺失（`missing`）、非布尔或同名读数冲突
    （`unknown`）都不构成承载证据。只有 `True` 支撑自动换路；`False` 是「确实不承载」。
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
    """目标侧**模型级**观测态硬排除（blacklist/hold/quarantine）→ 稳定短因；None=无排除。

    作用域（§4.2/§4.3，避免模型/渠道作用域混淆）：
      · 站必须**逐字相同**（别的站同模型判黑/隔离不影响本目标）；
      · 模型按 canonical 身份匹配（同站登记的 wire 别名 = 同一真实目标），不做前缀/
        日期猜测；
      · **模型级条目**（`verdicts["models"][station|model]`、裸模型键 + 显式站字段、
        channel=None 的条目）命中即否决整目标；
      · **渠道级条目**：任一渠道判黑/隔离只由 L1 把那个渠道剔出，不否决整站；只有当该
        目标站在该模型上的**全部已知渠道**都处于否决态（且至少一条）→ 整目标失格。
        白名单渠道与池面同口径豁免。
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

    顺序（诊断优先）：证据陈旧 → 样本不足/无可判结论（唯一可 canary 档）→ 成功率过低
    （含 100% 失败）→ 部分流式失败过多。阈值全部来自 policy（生产默认 20/0.90/0.10）。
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
    """`context["overlay_findings"]` → 该 (站, provider, 模型) 的命中条目（否则 None）。

    relay 在 overlay 目标不可用（manifest 缺失/目标模型不在档/无自带凭据/协议不符）时写
    `overlay-findings.jsonl`；上游注入面按 `station|provider|model` 精确索引，**只**包含
    当前仍生效的 overlay 条目（同 revision/opened_at/target）——本函数不再做任何放宽：
    · `stale`（文件不可读/过旧）→ 不构成豁免也不构成健康证据：直接返回 None
      （冷却失效 = 允许再次尝试，但目标仍须过其它硬门）；
    · 键必须等于 `_route_key`（站/provider/模型），**绝不**升格到站级/模型级；
    · overlay 条目的 `target_model` 是 canonical，而候选行写的是 wire 原名：两个键都查
      （同一条目标的两种合法写法），任一命中即视为同一目标的失败证据。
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

    硬筛（§3.3/§4.4）：denylist（站/供应商）、语义（L2 必须 equivalent）、**canonical
    模型身份**（同站登记的 wire 别名算同一模型）、目标侧观测态（blacklist/hold/
    quarantine，作用域=站 × canonical/wire）、relay 承载（`context["relay_coverage"]`：
    False 硬失格）、价格新鲜度（`_price_usable`：configured 与 stale 同样不可自动）、
    能力（必需 protocol/images/context_window/max_output 双端正向声明；proven 不兼容
    硬失格）、余额（已知 exhausted 失格；unknown 不得自动换入）、目标质量门（样本/
    成功率/部分流式失败/新鲜度，`target_quality`）。

    未知证据（承载缺键、必需能力缺声明）→ `auto_blocked`：保留为**人工提案**，永不
    自动选中（`_auto_ready` 挡在自动面外，`price_benchmark` 也绝不拿它当价格锚）。
    未知质量（样本不足/无可判结论）→ `quality_insufficient_samples` + `canary_allowed`：
    同样只允许有界 canary 或人工提案。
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
    """排序主键 = **缓存折合有效费用**（`effective_cost`）升序，成功率调整只做次键。

    §2.1 定稿：选「缓存后最便宜」而不是「成功率调整后最便宜」。调整值只是安全次序
    （同价时更可靠者先），不再让一个贵 30% 但成功率更高的目标顶到最前——那等于绕开
    计划刚删掉的溢价门。不可比（cost 未知）排最后（`inf`），绝不按 0 当最便宜。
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
    """成本护栏（§4.4，2026-11-15 定稿：**无 1.30 支配门**）。

    价格优化：候选必须**严格更便宜**（`cost_after < cost_before`）——价格优化不允许
    平局，平局就是「没优化」，不构成自动改路由的依据。
    故障恢复：本函数**不设价格否决**（源站故障时「保服务」优先于「不涨价」；目标仍须
    过能力/质量/余额/可用性/预算门），只在代价不可比时返回 None（无证据不自动）。
    两类意图都不得靠不可比价格自动追高。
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
    """订阅面站集合（生产 context 注入，来源 = 生成物 `subscription: true`）。

    与 `free` 旗标是**两个不同真源**：免费面在回退表 `stations.<sid>.free`，订阅面在
    `profiles/magpie/subscriptions.json` 的生成路由（`billing-route-fallback.json` 里
    从来没有这个旗标）。两族同一条用户裁定（2026-11-19：「使用 mify/订阅时不要自动
    价格选择机制」），所以这里与 `_station_free` 并列判定，绝不拿缺价/价为 0 反推。
    """
    raw = (ctx or {}).get("subscription_stations") or ()
    return {sid for sid in raw if isinstance(sid, str) and sid}


def _budget_view(context, policy, *, now) -> dict:
    """`context["route_budget"]`（`BudgetLedger.state()`）→ 预算视图（可缺，无猜测）。

    state 优先级：exhausted > warn > stale（账本日 != 今天，旧读数不能当今天的余额）>
    missing（无来源）> ok。`total_usd` 只认数值——未知一律 None，绝不按 0 猜「还有额度」。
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
    """自动付费路由的预算**观测面**（§2.4 已按 2026-11-19 裁定降级）。

    → `{budget_note, would_refuse, reservation, state, free_target, view}`

    规则（单一真源，调用方不得另立口径）：
    - 预算**不拒付、不降级动作**（用户裁定：「预算其实不计算比较好，任务要求、无法优化，
      只要保证花销最优」）。`exhausted` / 预估超限 / `warn` / 来源缺失或陈旧或下界估算，
      全部照常产出可执行动作；
    - 观测结论只走两个诊断字段：`budget_note`（口径外显：`route_budget_free_target` /
      `*_observed` / `route_budget_warning` / `route_budget_unavailable` /
      `route_budget_incomplete`）与 `would_refuse`（若按**旧**预算语义会被拒的原因；
      证据缺失时为 None——未知不能被说成「本来会拒」）；
    - `reservation` 仍是执行层记账身份（目标站 + 估算），与是否告警无关。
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
    """跨站同模型基准（§2.2）：**合格**候选中缓存折合有效费用最低者。

    与 `_target_candidate` 同一资格门（价格可用、余额、能力、质量、denylist）**再加**
    `_auto_ready` 的自动可执行档（余额新鲜、成功率已知且 >0）——基准回答的是「合格集合里
    还有没有更便宜的可用目标」，所以不可用的低价永远不能当锚：
    低价 + 全失败/无覆盖/余额过期/成功率未知 = 不是「便宜」，是「买不到」。少了这道档，
    一条余额过期或成功率未知的极低价候选会把「换到真正能用的次低价」按基准门
    （`price_benchmark_lower`）卡住——那是让不可用报价支配自动路由。
    `exclude_provider` 排除已选目标自身（基准要回答「还有没有别的更便宜选项」）。
    `verdicts` 是 guard 台账（`new_verdicts()` 形状）：基准候选与选择面吃**同一套**目标态
    硬排除（`_target_state_blocked`：blacklist/hold/quarantine，作用域=站 ×
    canonical/wire），否则一条被隔离的极低报价会当锚，把「换到真正能用的目标」按
    `price_benchmark_lower` 卡住，甚至让当前路由在价格意图下误判「不是最低价」。缺省
    （None）不编造排除，仅供无台账的独立诊断调用。
    无合格候选 → 三项全 None（不编造锚）。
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
    """足证紧急判据（只吃**驱动修复**的原因；调用方传 slot["repair_reasons"]）。

    `low_sample_*` 是观察面信号（样本门未达的保守态），永远不是足证——一条
    `low_sample_watch_cache_collapse` 不能触发「先开电路再修」。
    """
    for reason in reasons or []:
        text = str(reason).lower()
        if text.startswith("low_sample"):
            continue
        if any(hint in text for hint in URGENT_REASON_HINTS):
            return True
    return False


# ---------------------------------------------------------------- 诊断与升级面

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

    升级证据是**切换之后**新目标上的失败流量；把 429 开回源站只会继续给坏目标放行
    （事故：escalate 分支用诊断源 station/provider/model 发布电路）。本函数只认
    「这条路由真实 apply 成功的切换目标」：
      ① `context["applied_switches"]`：`route_key` 由 journal 行的**源身份**补全，只有
         `route_key == 本路由` 才算这条路由执行出去的动作（最强证明）；记录里带
         `route_key` 但不是本路由 → 直接排除。
      ② `verdicts["switches"]`（guard 台账，单写者）：执行面补了 `source` 的项按
         source==(源站, 本模型) 认；L1（`level=rebuild_pool`）不改站/块，其目的地就是
         该路由自身（同样由 source 证明）。无 `source` 的旧项台账键只到 `model:`/
         `station:` 粒度，同一模型多源路由时不可证 → **只有目标唯一**时才用。
    无记录 / 目标不唯一 / provider 归属站不可证 → (None, why)；调用方不得回退到源站。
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
    """gate 动作 + verdicts 出池/降权态 → {route_key: 诊断}（诊断只归类不改判）。

    返回 (routes, global_actions, findings)；reasons/evidence_refs 原样保留（gate 是
    判据单写者，本函数不做二次判据）。

    **repair 只由可执行动作驱动**（P0：finding 不是执行理由）：`disable_channel` /
    `supplier_block` / `alert` 只记 reasons/kinds 进诊断面，永不置 `repair`——否则一条
    隔离告警会被层序当成「必须修复」而一路走到 L4 电路，把观察结论变成 429。真正驱动
    修复的原因另存 `repair_reasons`（电路/动作的 reason 只取这里，缺则回退 reasons）。
    站点身份顺序：动作自带 station_id → verdicts 条目唯一的 station → 回退表
    `models.<model>.primary_station`；三处都没有 → None（**绝不默认 a6api**）。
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

        `kind_reasons` 保留「哪个 kind 由哪个理由驱动」：动作的 reason 必须来自**它自己**
        层级的判据（station_swap 的 reason 不能是 role_swap 的 pool_exhausted，否则卡片/
        审计里动作与理由对不上）；`repair_reasons` 是跨层级的驱动原因集合（电路回退用）。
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
    """多渠道站（A6API）该模型是否仍在 verdicts.channels 里保有活跃健康（allow）渠道。

    单渠道 cache_collapse / honest_expensive / unlisted_no_quote 只代表个别渠道需沉底或出池，
    不等于整模型不可用；只要 verdicts.channels 里仍有非黑/非降权、未退市且有近期真实请求
    （reqs_7d > 0）的 `state == "allow"` 渠道，L1/L2/L3 照常尝试优化或换路，但在无可用替代时
    不得把个别渠道降权升级成整模型 L4 429 熔断（未批准的 market new_candidates 不算活跃健康）。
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


# ---------------------------------------------------------------- 缓存慢层输入

CACHE_REASON = "cache_degradation"
# 缓存异常只走「同模型异站」修复面（L2）：不自动跨模型、不新开电路（§3.3/§4.6）
CACHE_PYTHON_EVIDENCE = ("incident", "chronic")
# Python 分析器 firing 身份的证据源标签（卡片/审计用：来自 cache_hit_rate 慢层分析，
# 不是 v5 实时闸；实时拒绝仍只由 cache_breaker.mjs 单写）
CACHE_PYTHON_SOURCE = "cache_hit_rate"
# firing 身份的新鲜度窗口：与 carrier 快照同口径（>24h 的读数不能当现况）
CACHE_PYTHON_INCIDENT_TTL_S = 86_400


def _python_incident_routes(context, fallback, now) -> tuple[dict, dict]:
    """`context["cache_python_incidents"]` → 慢层缓存异常路由（`source=cache_hit_rate`）。

    输入 = runner 注入的**结构化 Python firing 身份**（`[{provider, model, state,
    observed_at}]`，state ∈ incident|chronic；缺失/坏行 = 空表）。输出与 carrier 快照同形
    的慢层诊断槽：`cache_only=True`（只走 L2 换路/观察，不开 L4 电路、不自动跨模型），
    实时拒绝仍只由 v5 `cache_breaker.mjs` 单写——慢层不得冒充 v5 闩锁。
    新鲜度：`observed_at` 必须可解析且在 24h 内（无时间戳 = 证不出新鲜 → 计 stale 不用）。
    返回 (routes, {"used","stale","ignored"})。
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
    """context["cache"]（runner read_cache_evidence 产物）→ 缓存异常路由 + 汇总。

    只消费既有被动证据，不新造算法、不写 v5 闩锁（v5 实时闸仍是 cache_breaker 单写者）：
    - carrier 快照 stale（>24h/帧不可解析/缺 `stale` 字段）→ 该 carrier 整个不参与自动
      换路（旧读数不能当现况）；缺字段按 unknown 处理，fail-closed 不当新鲜。
    - 只有 `incident_active` = 异常（慢层换路的唯一路由身份来源）；`probation_active`
      只进诊断字段（`summary["probation"]`），**不触发**换路/电路——probation 是 v5 的
      观察期状态，实时闸自己管，慢层不得据此动作（计划 §4.6）。
    - python 分析器 `incident|chronic` 只作**附加证据**（reason 里标 `python_<state>`）；
      `unknown` 既不当正常也不当异常（缺证据≠健康）。
    - `context["cache_python_incidents"]`（runner 注入的结构化 Python firing 身份，见
      `_python_incident_routes`）：有 provider/model 身份 → 单独成慢层路由诊断
      （`source=cache_hit_rate`），同样只走 L2、绝不当 v5 闸/开电路。`now` 是新鲜度
      判据（unix 秒）；缺省 None = 证不出新鲜 → 该面不用（fail-closed）。
    - 诊断槽固定 urgent=False / intent=failure：缓存慢层不自动追高（故障换路护栏
      C_candidate≤C_current），也不因缓存判据开 L4 电路。

    返回 (routes, summary)：routes={route_key: 诊断槽}，summary={state, carriers,
    stale, abnormal, probation, python, python_incidents, python_stale}；
    state ∈ ok|degraded|stale|unknown。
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
    """guard 执行台账（`verdicts["switches"]`）→ 观察面记录；证不出源路由 → None。

    台账由 `billing_guard.record_switch_applied` 单写，键只到 `model:`/`station:`/
    `channel:` 粒度，**不含源路由身份**；执行面在台账项上补 `source`
    （{station_id, provider_id, model}，见 `_record_l1_applied`）。只有 source→route_key
    与本路由一致才算「这条路由执行出去的动作」——绝不按模型近邻猜（那会把别站的切换
    记成这里的动作，进而用错误的目标升级电路）。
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
    """该路由已成功执行的动作是否属**热 overlay** 面（台账 `surface=hot_route`）。

    热 overlay 的存活/续租/重发由执行器（`_overlay_action_state`）按 hot-route.json 的
    实时状态决定；planner 的职责只是**每 tick 重新资格校验后把同一目标再送一次**。
    一旦 planner 把这类路由当成「已切换成功、观察中」而停发动作，TTL（默认 1800s）一过
    就没人续租 → relay 回到出故障的源站。故这是「planner 是否放行」的唯一判据：
    认 `action_id`（`context["applied_switches"]` 补充面与台账同源），无 id 时按源路由认。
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
    """切换后观察面（§3.5 双桶）：只看新目标自己的证据，≥2 个不同 60min 桶才升级。

    context["applied_switches"]（可选）：[{"route_key"|"key","action_id","applied_at",
      "predicate","target"}]（execute_switches 成功行 + 调用方补 route_key）。
    `ledger`（可选）= `verdicts["switches"]`：L1（rebuild_pool）不产 journal
    apply_switch 行，观察身份只存在于这份台账（执行面补的 `source`）。台账项证不出
    源路由时**不用**（宁可 awaiting_evidence，也不把别站动作算到这条路由上）。
    context["post_switch"]（可选）：{action_id|route_key: {"predicate":str,
      "still_matching":bool, "buckets":[{"bucket"|"start_ts"|"ts","events":n,
      "still_matching":bool}]}}。
    返回 {"state": "no_switch"|"awaiting_evidence"|"clean"|"escalate",
          "buckets": n, "events": n, "predicate": str|None, "reason": str|None,
          "target": dict|None, "action_id": str|None}。
    无新目标流量 → awaiting_evidence（不升级不解封）；只看到一个桶 → 不升级。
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


# ---------------------------------------------------------------- 电路与拒绝面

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
    """L5 拒绝决策（只描述，不发 HTTP）：retry_after 与 relay **同一口径**。

    口径真源 = relay seam（`profiles/magpie/relay-plugin/circuits.mjs::retryAfterOf`）：
    - 无 `expires_at`（无期限电路）→ `DEFAULT_REFUSE_RETRY_AFTER_S`（240，同
      `DEFAULT_RETRY_AFTER_SEC`）；
    - 有 `expires_at` → `max(1, ceil(expires - now))`（**不设上限**）：客户端退避要等的
      是「还有多久解封」，封顶 86400 会让长电路在客户端侧提前重试（与 relay 的
      Retry-After 头不一致，两套提示互相矛盾）；下限 1 保证 header 合法。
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


# ---------------------------------------------------------------- 动作构造/校验

def _evidence_digest(reasons, evidence_refs) -> str:
    raw = "\x1f".join(sorted(str(r) for r in (reasons or []))) + "\x1e" + \
          "\x1f".join(sorted(str(r) for r in (evidence_refs or [])))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _guard():
    from scripts.libs import billing_guard
    return billing_guard


def _cross_model_block(name, *, provider=None, provider_models=None):
    """跨模型硬 deny 判据（单一真源 `billing_guard.cross_model_block`）。

    依赖缺失 → None（不额外否决）；规划面仍受 `cross_model_allow` 约束，且契约层
    `validate_action` 会拒绝 deny 名下的 role_swap（兜底不丢）。
    """
    fn = getattr(_guard(), "cross_model_block", None)
    if fn is None:
        return None
    return fn(name, provider=provider, provider_models=provider_models)


def _proposal_only(name, *, provider=None, provider_models=None) -> bool:
    """该绑定面是否只提案（private-code / 订阅；单一真源 billing_guard.proposal_only）。"""
    fn = getattr(_guard(), "proposal_only", None)
    if fn is None:
        return False
    return bool(fn(name, provider=provider, provider_models=provider_models))


def _validate(action, policy_revision=""):
    """动作校验：**只**用 billing_guard.validate_action（契约 §4 单写者）。

    编排面绝不自行重算 action_id、绝不伪造 target/missing 字段：缺必需字段或语义
    冲突一律按契约报错（fail-closed），由调用方落 deferred/finding 外显。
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
    """构造契约动作：canonical 字段全部由 validate_action 归一，规划元数据后置附加。

    `raw_extra`：**参与契约校验**的规划面字段（`surface`/`overlay_entries`/
    `budget_reservation`）。它们必须在 `_validate` 之前进场——`validate_action` 的自指豁免
    （`_self_hot_overlay_target`）与规划元数据白名单都读原始动作；放进 `extra` 会被
    「只补不在场键」跳过验证，自指撤回动作会在构造期被 `switch_target_equals_source` 拒掉。
    未知键仍由 validate_action 丢弃，绝不整 dict 透传。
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

    与 `_market_price` 同一状态判据（`_row_price_state` + `_price_usable`）：L1 池代价
    也不能建立在配置派生的 mtime 价上。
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
    """L1 新池在**同一真实负载**下的有效费用（与 `_current_cost` 同口径）。

    自动 pin 是生产写入：坏渠道剔除后若把流量锁到更贵的池上，等于用「修」的动作追高。
    返回 {"cost_usd": float|None, "basis": "estimated"|"unknown", "why": str|None,
          "channels": {cid: cost}, "current_usd": float|None}。
    任一未知（workload / 实测命中 / 某个 pin 的渠道价缺失或过期 / 当前代价不可算）→
    cost_usd=None：调用方降级为「只提案」（人工确认），绝不按零成本猜。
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
    """A6API L1 池变更的**同一套安全门**（异常面 `_plan_model` 与健康面
    `_plan_optimization` 共用一个实现）。

    → {"confirm", "reason", "note", "pool_cost", "budget"}：任一证据不成立即
    `confirm=True`（动作降级为人工提案）。自动 pin 写的是生产模板，缺证据时「晚一轮
    生效」远比「改错了没人救」便宜。顺序 = 诊断优先级（先命中先解释）：

      ① 无真实 route 流量（边车模式：空转 tick 不改生产模板）；
      ② 批准集不可证（`approved_unknown`，含 denylist 读不懂的弃权）；
      ③ relay 承载不是 True（证明不了请求会走 429 seam）；
      ④ 价格证据不可比（input-only 比值 / 当前代价算不出）；
      ⑤ Python 慢层缓存诊断（未过 v5 门）；
      ⑥ 新池代价不可算 / 比当前池更贵（同负载口径，不追高）；
      ⑦ 价格寻优预算不是 ok（warn/missing/stale/incomplete/exhausted）→ 价格意图只提案；
         **故障救火**只在 `exhausted` 时降级（保服务优先；真钱闸仍在执行层
         `reserve_if_affordable`）。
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
    """该路由的价格判据是否只有**不可比**证据 → 原因串（可比/与价格无关 → None）。

    §2.1：`price_drift`（ratio_cons = 总实付 / input-only 挂牌价）只解释/提案，绝不自动
    429 或自动换路——它没有同 token 分区的可比证据（缺 output / cache-write），一条输出
    较多的诚实行也会被算成「贵」。价格族意图下当前负载代价不可算（cost_basis unknown）
    同样不可比：证明不了「更贵」，就没有自动动作的依据。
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
    """候选能否**自动执行**：护栏通过 ∧ 余额新鲜 ∧ 成功率已知且 >0 ∧ 前置证据齐备。

    成功率 0（自观测全失败）不是「未知」：换过去等于把钱继续打给已知坏路。
    `auto_blocked`（relay 承载/必需能力只有未知证据）只允许人工提案：没有 `True` 承载
    就没法证明请求会走 429 seam，没有双端正向能力就没法证明目标装得下这条负载。
    """
    if verdict is not True or cand.get("affordable") is not True:
        return False
    if cand.get("auto_blocked") is not None:
        return False
    if cand.get("success_known") is not True:
        return False
    return float(cand.get("success_rate") or 0.0) > 0


def _ranked_candidates(cands):
    """候选 → `(可排序候选, 被硬拒候选)`：排序的**唯一**口径是 `_rank_key`。

    选择器（`_choose_candidate`）与周期选优（Top2 / 备份目标）必须看同一份有序列表：
    任何调用方自己再排一遍，就会出现第二个「最便宜」定义，主目标与备份可能互换。
    """
    rows = [c for c in (cands or ()) if isinstance(c, dict)]
    ranked = sorted([c for c in rows if c.get("rejected") is None], key=_rank_key)
    rejected = [c for c in rows if c.get("rejected") is not None]
    return ranked, rejected


def _choose_candidate(st, cands, *, intent, cost_before) -> tuple[dict | None, dict | None, list]:
    """候选 → 选一个（`_rank_key`：缓存折合有效费用最低）并给出（动作性, 提案性, 拒绝理由）。

    §2.1：**一个**确定性选择器（L2/L3 与紧急预检共用），排序主键是 `effective_cost`
    （成功率调整只做次键、稳定 provider/model 殿后），不设 1.3 倍/2 倍溢价门。

    - 可自动：成本可比 ∧ 护栏通过 ∧ 余额新鲜 ∧ 质量门通过（`_auto_ready`）；
    - 只提案：成本不可比/余额 unknown/命中未知的**最优**候选（人工确认后才动）；
      未知质量（`quality_insufficient_samples` + `canary_allowed`）也只在这条路上出现：
      没有证据的目标只能有界 canary 或人工提案，绝不自动选中；
    - 拒绝：护栏不过（涨价/追高）、余额已知耗尽、成功率过低、部分流式失败过多、
      质量证据陈旧（不进 ranked，见 `_target_candidate`）。

    遍历**全部**候选：排第一的候选不可自动（余额过期/命中未知）时不能就此收工——
    后面可能还有余额新鲜、护栏通过的候选（否则一次过期快照就把换路整体卡成提案）。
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
    """`_choose_candidate` + 预算**观测**：→ `(auto, proposal, notes, refusals, gate)`。

    预算不再是闸（2026-11-19 裁定：预算不参与派发决策），因此这里只判一次、只记诊断：
    - 候选集与排序仍由 `_choose_candidate`/`_rank_key` 单点决定（不另立排序）；
    - `gate` 是**最终候选**的预算观测面（None=连候选都没有），调用方据此写
      `decision["budget"]`、动作上的 `budget_note` 与执行层预留身份；
    - `refusals` 恒为空列表（保留返回形状，免得每个调用方各自分支）；预算口径只以
      notes 里的 `route_budget_*` 与外显诊断出现。
    """
    chosen, proposal, notes = _choose_candidate(
        st, cands, intent=intent, cost_before=cost_before)
    pick = chosen or proposal
    gate = _budget_gate(st, pick) if pick is not None else None
    if gate is not None and gate["budget_note"]:
        notes = list(notes) + [gate["budget_note"]]
    return chosen, proposal, notes, [], gate


def _overlay_wire(st, cand) -> str | None:
    """候选的**精确 upstream wire** 名；证不出 → None（绝不发明 wire）。

    来源顺序（与电路身份 `_breaker_provider` 同源，不拼凑）：
    ① 该 (站, 模型) 最新报价行的 `wire_model`/`wire` 字段（观测面登记的精确 wire）；
    ② models.yml 库存投影（`context["provider_models"]`）：候选 provider 块必须登记该
       模型（逐字 / 回退表已登记别名 / 末段唯一命中，`_block_match` 同口径）。
    库存未注入（旧路径不可证）且报价行无 wire 字段 → None：hot overlay 把请求改派到
    一个证不出的模型名上，relay 只会记 `target_model_missing` 并退回源路由，所以必须
    退化成冷 `station_swap`。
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
    """备份目标列表归一：最多 `FALLBACK_TARGETS_MAX` 条，字段**恰好**是契约四键。

    契约（relay/`hot_route` 共同消费，双方都只认这四个键）：`{target_station,
    target_provider, target_model, target_wire}`。缺一项/空白一律丢弃——发布一条残条目
    等于让 relay 在 failover 时拿半截身份去定位 manifest（只会退源，白写状态）。
    顺序即优先级（本模块只发 1 条；列表形状保留给 relay 的显式扩容）。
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
    """同模型异站候选 → 热 overlay 条目 `(entry, None)` 或 `(None, 不可证原因)`。

    `role="*"` 只能表达**同模型**换站：`canonical_model` 必须逐字等于源模型与目标模型
    （`hot_route.validate_entry` 与 relay `pickOverlayEntry` 双端硬校验，别名/变体一律
    不算同一模型）。跨模型必须有具体角色 + `x-dotai-role`，而 OMP 没有请求头钩子
    （§3.5 contingency）→ 本函数只服务 L2 同模型面，`role_swap` 永不调用它。
    `target_model` 取 canonical（wildcard 的硬约束），精确上游名走 `target_wire`
    （relay 优先按 wire == manifest `def.id` 定位目标模型）。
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

    免费/订阅面（`stations.<sid>.free is True`）不是「贵一点」，是**另一个计费域**：把它的
    流量自动迁到按量付费站等于替用户开一个新的付费面，超出「选更便宜的同模型路由」的授权
    范围。故价格意图下这类切换一律降级为人工提案；故障救火不受本条限制（保服务优先，
    预算闸照常）。目标站也是 free（或未声明为付费）时不算迁移。
    """
    if _station_free(fallback, target_station):
        return False
    return _station_free(fallback, source_station)


def _backup_authorized(st, target_station) -> bool:
    """overlay 备份目标是否**已授权**（`stations.<sid>.free is True`）。

    动作契约只有一个 `budget_reservation` 槽：主目标的付费预留无法覆盖备份目标，relay 在
    主目标不可用时会直接切到备份并持续使用 → 那条花费对 10 USD 北京日账本完全不可见。
    因此付费站不能当备份；免费/订阅站不产生付费面，允许。源站备份不走这个判据：它是
    **已在跑的原路由**（overlay 失效退回源站），不是新增付费面。
    """
    return _station_free((st or {}).get("fallback"), _station(target_station))


def _fallback_targets_for(st, *, primary, ranked, source_station, source_provider,
                          source_model, canonical, intent) -> tuple[list[dict], list[str]]:
    """主目标之后**一个**备份目标（`fallback_targets`）+ 跳过原因（可审计）。

    备份不是「第二个提案」，是 relay 在主 overlay 目标不可用时立刻可切的路由，所以它必须
    与主目标过**同一套硬门**，缺一不可：
    · 候选：`_target_candidate` 已硬拒（价格不新鲜/余额耗尽/质量失格/承载 False/能力证伪）
      的行根本不在 `ranked` 里；这里再要求 `_auto_ready(cand, True)`（余额新鲜、承载/能力
      是**真 True**、成功率已知 >0）且 `cost_usd` 可算（可比较的有效费用）；
    · 预算：不在备份门上（2026-11-19 裁定：预算不参与派发决策）；预算口径只随动作
      以 `budget_note` 外显；
    · overlay：wire 必须可证（`_overlay_wire`），canonical 必须逐字相同；
    · 身份：与主目标（站/块/模型）不同——同一个目标不是「备份」；
    · **预算**：动作契约只有**一个** `budget_reservation` 槽（`billing_guard` 白名单是单条
      预留），主目标与付费备份无法各自完整预留 → 付费备份会变成一条 relay 运行期可静默
      切过去、从未进 10 USD 北京日账本的旁路。故备份只接受**已授权免费/订阅站**
      （`stations.<sid>.free is True`）或源站（= 已在跑的原路由，不是新增付费面）；
      付费备用一律排除并记 `backup_paid_unreserved:<ref>`（不做静默绕过）；
    · 免费/付费边界：价格意图下免费源站不往付费站带备份（与主目标同一条闸）；
    · 源站兜底：源站只在过完**同一套**硬门（价格新鲜、余额新鲜、质量门、承载 True、目标态
      未黑白、成功率已知）后才可以是备份；任何未知/失格都不进列表——宁可没有备份，也不把
      一条买不到的路当兜底。
    费用口径：候选一律用 `_target_candidate` 的**首呼冷缓存**保守成本（`cost_usd`，已有的
    唯一投影），绝不拿 `steady_cost_usd`（那是摊薄后的暖价）当备份报价。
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
    """源站作为**备份**目标 → (row, None) / (None, why)：与候选同一套硬门。

    relay 在主 overlay 目标不可用时会退回源站（或缺省不发请求），所以「源站可当备份」只有
    在它**当前确实可用**时才有意义：价格新鲜（`_price_usable`）、余额新鲜、目标态未
    blacklist/hold/quarantine、质量门通过、relay 承载为 True、成功率已知 >0、wire 可证。
    任一未知/失格 → 不进备份列表（`why` 是稳定短因，卡片直接读）。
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

    排序口径与选择器**同源**（`_rank_key`）；incumbent 用它的实测成本参与排序（并列时排
    在候选之前：平局不构成换路理由）。每行 `status` 闭集：
    `incumbent` / `primary` / `eligible`（可作备份）/ `proposal`（只提案）/ `blocked`。
    费用口径逐行外显（`cost_basis`）：候选=`cold_first_call`（首呼冷缓存保守投影），
    incumbent=`measured`（当前实测命中）——两者不可混读，也不允许把暖价摊薄当候选报价。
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
    """周期选优的健康路由槽：**只**枚举真实绑定源路由（权威投影），绝不猜源站。

    输入（缺一不产槽，原因逐项进 report）：
    · `context["binding_roles"]`：runner 每 tick 注入的绑定投影 `{model: [row, ...]}`；
    · `context["provider_models"]`：models.yml 库存 `{provider 块: [模型 id]}`；
    · 回退表 `models.<canonical>`：该模型的 alternatives 声明。
    槽的源身份 = `billing_guard.select_binding` 选出的**那一条**绑定行的 provider →
    `_provider_station` 反查到的已登记站。硬性要求（任一不满足即跳过并记原因）：
    · provider 必须在本站 `provider_ids` 里；
    · models.yml 块必须真实提供该模型（`_block_match`：逐字/已登记别名/末段唯一）；
    · 该模型**所有**绑定面都必须属于源站（`_source_bound_faces` 无 unproven）——overlay 是
      `role="*"` 的整站改派，只要还有绑定面挂在别站，改派就会把不属于本站的请求一起带走；
    · 同一 canonical 只产一个槽（`binding_roles` 的多段 wire 别名会给出多个键）。
    已存在诊断槽（异常路由）时由调用方按 **anomaly precedence** 跳过——健康选优绝不覆盖
    一条正在修复的路由的决策权。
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
    """健康路由的**周期选优**（`optimization_only`）：价格意图、只走 L2 同模型等价异站。

    与异常层序的边界（全部显式闸住，绝不静默 fallthrough）：
    · 绑定面不可证（生产投影在场但 `binding_roles` 缺失 / 该模型没有绑定行 / 绑定面挂在
      别站）→ `optimization_unavailable` / `optimization_source_unproven` deferred：
      **不猜源站、不跨模型（L3）、不开电路（L4）**；
    · 无候选 / 全被硬拒 → `no_eligible_target`（附逐条原因）；`already_best` 只在「当前
      成本可算且没有任何合格候选更便宜」时成立。两者都**永不** L3/L4；
    · 目标不更便宜（`_guardrail` 严格 `<`）→ 不动；目标存在但不可自动 → 只提案；
    · 免费/订阅源站 → 付费目标只提案（`_free_to_paid`，不替用户开新付费面）；
    · 预算拒绝 → 按同一排序看下一个合格候选（`_choose_with_budget`），绝不因第一名被拒
      就结束 tick。
    Top2/备份：`optimization["ranked"]` 是**同一份** `_rank_key` 有序表（incumbent 一起
    排），`fallback_targets` 取主目标之后第一个过完同一套硬门的目标（同 canonical、wire
    可证、预算可承受、身份不同）；源站只在过完同一套硬门后才进备份。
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

    # 场景固定站（内网 mify/mify-home 与订阅面）**不做价格寻优**（用户裁定 2026-11-19：
    # 「使用 mify/订阅时不要自动价格选择机制」）。这里在比价/取候选之前就收手：不换路、
    # 不爬取、不算最优；健康/质量面仍由异常层序（本函数之外的 L0–L4 修复路径）接管。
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
        face_auto = auto and not _proposal_only(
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
    """同一排序里第一条**过完全部硬门**的备用目标（只报告，不切换）。

    用途：源站已是最低价时，卡片/审计仍要能回答「如果源站失格，下一跳是谁、要不要加钱」。
    这与 `fallback_targets` 不是一回事：备份是**进 overlay 的 failover 身份**（必须比主目标
    更可执行），standby 只是「下一个合格候选」，可以比源站贵（故障时用），所以允许它出现
    在 already_best 的结论里而不触发换路。
    门与候选面同源：`_target_candidate` 硬拒的行已不在 `ranked`；这里再要求 `_auto_ready`
    + 可算有效费用 + wire 可证 + canonical 逐字相等。预算不作门（2026-11-19 裁定）：
    证据缺失/告警的候选照样可以是 standby，预算口径由动作上的 `budget_note` 外显。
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
    """本轮是否有**真实流量证据**（边车模式裁定）→ (ok, why)。

    区分「调度空转」与「消费到新证据」的唯一判据在 runner：`context["new_route_events"]`
    是真实 route_event 计数（权威）；旧面 `context["new_events"]` 计入所有事件（含
    charge/price），只能当回退。**键缺席 = 未知**（旧调用方/诊断注入）→ 按允许处理，
    保持既有行为；显式 0 = 明确的「本轮没有流量」→ 不重算/不续租/不新发动作。
    """
    for key in ("new_route_events", "new_events"):
        count = _num(_pick(context, key, default=None))
        if count is not None:
            if int(count) <= 0:
                return False, "{0}_zero".format(key)
            return True, key
    return True, "unknown"


def _overlay_slot_state(st, *, carrier, source_model) -> dict:
    """该 (carrier, source_model) 在 `hot-route.json` 里的**现状**（健康扫描的输入）。

    只读 `context["hot_route_doc"]`（runner 注入的**已加载**档；缺键 = 未注入，不猜）：
    · `present=False`：没有生效条目（从未发布/被删除/已过期）→ 健康路由如果算出更便宜的
      目标，照常发布（这就是「重建」）；源站已是最优时**不**凭空造条目。
    · `expired=True`：条目的 `expires_at` 已过（relay 不再命中，流量已在源站）→ 若有更优
      目标必须重发，`status` 记 `expired`。
    · `cooled=True`：relay 对**该目标**写过 `overlay_target_unavailable` finding（同一
      revision/opened_at/target 的 active 条目命中 `_overlay_finding`）：这条目标必须被
      换掉，而不是每 tick 重发一个已知不可用的 target。
    · `target` 是条目当前指向的 (station, provider, model)，供卡片回答「现在实际在跑谁」。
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
    """条目列表是否**全部**指向源站自身（撤回/改回源站）→ True。

    这是「撤回旧 overlay」与「换到别站」的唯一判据：执行面用它决定是否豁免成功冷却/
    普通尝试预算、并把当日「撤回已尝试」的 journal 行认出来（规划面读的是
    `_overlay_slot_state` 的 target 三元组，同一个 (站, 块, canonical) 比较；两处判据必须
    同形，否则同一条动作会在 planner 被当撤回、在 executor 被当普通换路，或反过来，
    `switch_target_equals_source` 的豁免也就没有一致口径）。不变量（任一不满足即 False，
    与 `billing_guard._self_hot_overlay_target` 同一形状）：
    · 条目非空；
    · 每条 `carrier`/`target_station` 逐字等于源站、`target_provider` 等于源块；
    · role="*" 的同模型三串自洽：`target_model == source_model == canonical_model`；
    · 显式给 `model` 时还要逐字相等（动作 `target.model` = 条目的目标模型）。
    canonical/wire/目标可达性等语义仍由 `hot_route.validate_entry` + `billing_switch` 读回
    单点判定，这里只判「目标身份是不是源站自己」。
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
    """紧急足证下是否**已有合格可自动**的换路目标（§3.1：先换路/热 overlay，最后才熔断）。

    与 L2/L3 决策面**同一套机器**（零网络、零 IO、不编造目标）：
    ① 绑定面（`_binding_faces`/`_legacy_faces` + `_source_bound_faces` 归属收窄）；
    ② 候选行（`_target_candidate`：deny/quarantine、wire 等价、价格新鲜、余额、能力、
       目标质量门）；
    ③ 选择器（`_choose_candidate`：成本护栏 + `_auto_ready` 可自动）；
    ④ 预算闸（`_budget_gate`：不拒绝、不降级为提案）。
    同模型等价异站（L2）优先，无 L2 候选才解析 allowlist 内跨模型（L3）——与层序一致。

    返回 `{"ok","candidate","why","gate"}`：`why` 是稳定短因（binding_unavailable /
    binding_source_unproven / no_target / <候选拒绝原因> / proposal_only /
    budget_exhausted / budget_exceeded），note/卡片直接消费，不做文案二次拼接。
    `gate` 是预算闸结果（含结构化 refusal，调用方据此外显预算拒绝）。
    只读视图：绝不改调用方 `st`（workload/时钟用显式参数补齐）。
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
    faces = bound if bound is not None else _legacy_faces(fallback, model)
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
    if chosen is None and proposal is None:
        # 无同模型目标才解析跨模型（与 L3 的判据同源）；拒绝原因仍要保留下来归因
        allow_tbl = pol["cross_model_allow"]
        allow_tbl = allow_tbl if isinstance(allow_tbl, dict) else {}
        provider_models = _provider_models(ctx)
        face_provider = {face["role"]: face.get("provider") for face in faces}
        cross = []
        for role in sorted({face["role"] for face in faces}):
            if _cross_model_block(role, provider=face_provider.get(role),
                                  provider_models=provider_models) is not None:
                continue
            allowed = allow_tbl.get(role) or []
            if not allowed:
                continue
            for alt in (((fallback.get("roles") or {}).get(role) or {})
                        .get("alternates") or []):
                if not isinstance(alt, dict) or _text(alt.get("model")) not in allowed:
                    continue
                cross.append(_target_candidate(
                    view, alt, source_station=station, source_model=model,
                    cross_model=True))
        if cross:
            evaluated = evaluated + cross
            chosen, proposal, _notes = _choose_candidate(
                view, cross, intent=intent, cost_before=current["cost_usd"])
    if chosen is not None:
        # 预算只带诊断（`budget_note`），不改变「有没有合格目标」这个回答（2026-11-19 裁定）
        gate = _budget_gate(view, chosen)
        return {"ok": True, "candidate": chosen, "why": None, "gate": gate}
    rejected = [c for c in evaluated if c.get("rejected")]
    why = (rejected[0].get("rejected") if rejected
           else ("proposal_only" if proposal is not None else "no_target"))
    return {"ok": False, "candidate": proposal, "why": why, "gate": None}


OVERLAY_FAILURE_HOLD_STATUS = "overlay_publish_failed_circuit_held"


def _overlay_publish_failure(st, *, station, provider, model, cand, now) -> tuple:
    """本路由的 overlay 发布失败记录（预算耗尽）→ `(record|None, 不触发原因|None)`。

    冻结形状（guard 生产、OverlayFailureContext 写入；planner 只读）：
    `context["overlay_publish_failures"][route_key] = {route_key, station_id,
    provider_id, model, action_id, ts, ok, readback_ok, changed, error, target,
    attempts, per_route_cap, global_attempts, global_cap,
    attempt_budget_exhausted}`，且 map 中**只有最近一次真实 `route_overlay_applied`
    失败**（后续成功由生产者清除）。

    触发条件（§3.3 兜底面，全部满足才把决定权从换路转成源电路）：
      · `route_key` 精确等于源路由（别的站/模型/块的失败绝不借用）；
      · `ts` 落在当前北京日内（跨日预算已重置 → 应允许重试，不是熔断理由）；
      · `attempt_budget_exhausted is True`（还有剩余尝试 → 继续走换路/重发）；
      · `target` 与本 tick 计划发布的目标逐字相同（目标已变 = 旧失败不适用）。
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
    if record.get("attempt_budget_exhausted") is not True:
        return None, "overlay_publish_attempts_remain"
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
        """该层级动作自己的判据理由（按 kinds 顺序找，找不到回退 reason0）。

        例：station_swap 的 reason 要是 station_swap 那条判据（price_deviation），
        不能是同一路由上 role_swap 的 pool_exhausted——动作与理由必须同源。
        """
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
        """发布 model 级精确电路：默认开在诊断源路由，`target` 非空时开在**切换目标**。

        `target` = `{"station_id","provider_id","model"}`（升级分支用 `_escalation_target`
        解析出来的目的地）。升级证据来自新目标上的失败流量，开回源站会继续给坏目标放行。
        `publish=False`：证据不可比（§2.1 只解释/提案）→ 只做身份解析（blocked 原因照常
        外显），绝不发布。
        `overlay_failure`：热 overlay 发布/读回失败的记录（§3.3 兜底面）→ provenance
        写进 `action["circuit"]["overlay_failure"]`（action_id/ts/error/target），执行器
        据此把失败发布与这条 429 关联起来；电路身份仍是**源路由**，绝不指向失败目标。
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
    # 绑定真源：注入 binding_roles 时只用该模型的**真实绑定**（同模型站内换位接受任意
    # 绑定角色）；未注入才回退「引用该模型的角色 → 两个绑定面」的旧推断。
    # 生产形态缺 binding_roles（binding_gap）= 绑定面不可证：faces 空 → L2/L3 都不产
    # target（只留 L1 池/观察/精确电路），并已在外显 finding binding_unavailable。
    bound = None if binding_gap else _binding_faces(
        ctx, model, prefer_roles=pol["cross_model_roles"])
    strict_bindings = bound is not None
    faces = bound if strict_bindings else ([] if binding_gap
                                           else _legacy_faces(fallback, model))
    # 源 provider 归属（§4.3）：同一模型多站各绑不同角色时，本路由的诊断只能改**源站
    # provider** 上的绑定面——否则 mify/glm 的诊断会改掉 A6API/glm 的绑定（反之亦然）。
    # 归属不可证（face 无 provider / 源站未声明 provider_ids）→ 不出动作（deferred），
    # 绝不按「同模型」就近猜。旧路径（无绑定投影，face 无 provider）保持历史行为不动：
    # 那条路径的整张绑定面本来就是推断面，不是这里要收窄的生产事实。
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

        两类证据不足：① 价格证据不可比（input-only 比值/当前代价算不出，§2.1）；
        ② Python 慢层缓存诊断（未过 v5 门，只提案/观察，§4.6）。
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
        """预算**观测**面（§2.4 已按 2026-11-19 裁定降级）：→ gate 字典。

        预算不产拒绝、不落 deferred：所有状态（耗尽/超预估/预警/证据缺失）都照常产动作；
        这里只把口径登记进 `decision["budget"]` 与 notes，金额与预留身份留给动作的
        `budget_reservation` / `budget_note`。
        `gate` 可预计算（`_choose_with_budget` 已在选择阶段判过同一候选）：预算视图是纯
        函数，重复判不会变，但传进来能保证「选择时的结论」与「落账时的结论」逐字一致。
        """
        gate = gate if gate is not None else _budget_gate(st, cand)
        if gate["budget_note"]:
            decision["notes"].append(gate["budget_note"])
        decision["budget"] = gate["view"]
        return gate

    def _price_benchmark_defers(cand):
        """价格优化的跨站基准门（§2.2）：只有**严格更便宜**的合格同模型目标才是否决理由。

        价格优化只允许切到「合格集合里缓存折合最低价档」；但**平局不是次优**：
        跨站基准与目标有效费用相等时，两者同属最低价档，选谁只由 `_rank_key` 的稳定
        次序（成功率调整 → 稳定性 → provider/model 字典序）决定。旧实现在平局时也
        `price_benchmark_lower` 否决，等于让「并列最低」的合法目标永远不能自动切换——
        而真实数据里两个站的报价常常正好相等（同源上游/同步调价）。
        真正要挡的是「基准**严格更低**」（那就还没到最低价）。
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
            face_auto = auto and not _proposal_only(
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

    # ---- L3：异模型（仅 policy.cross_model_allow 的普通 task）+ role allowlist
    # 绑定名 = 跨模型的身份判据（agent 面不继承 parent）；硬 deny 先于 allowlist：
    # oracle-/private-code-/reviewer/vision 与订阅/未登记 provider 面永不换模型。
    cross = []
    allow = pol["cross_model_allow"]
    provider_models = _provider_models(ctx)
    face_provider = {face["role"]: face.get("provider") for face in faces}
    cross_roles = []
    for role in roles:
        if _cross_model_block(role, provider=face_provider.get(role),
                              provider_models=provider_models) is not None:
            decision["notes"].append("cross_model_denied:{0}".format(role))
            continue
        allowed = allow.get(role) or []
        if not allowed:
            continue
        cross_roles.append(role)
        for alt in (fallback.get("roles") or {}).get(role, {}).get("alternates") or []:
            if not isinstance(alt, dict):
                continue
            if _text(alt.get("model")) not in allowed:
                continue
            cross.append(_target_candidate(st, alt, source_station=station,
                                           source_model=model, cross_model=True))
    chosen3, proposal3, notes3 = _choose_candidate(st, cross, intent=intent,
                                                   cost_before=current["cost_usd"])
    decision["notes"].extend(notes3)
    if chosen3 is not None or proposal3 is not None:
        cand = chosen3 or proposal3
        budget = _budget_defers(cand)
        target = {"provider_id": cand["provider_id"], "model": cand["model"]}
        # 同 L2：不可比价格证据下跨模型换路同样只提案（追高/降质的依据不成立）；
        # 预算不参与（2026-11-19 裁定），只随动作带 `budget_note`。
        auto = (chosen3 is not None and not _auto_blocked_by_evidence(chosen3)
                and traffic_ok)
        if not traffic_ok and chosen3 is not None:
            decision["notes"].append("overlay_paused_no_traffic")
        acts, props = [], []
        # 只对**同角色 allowlist 内**的绑定面产动议（跨模型身份判据；deny 名已在上段剔除）
        cross_faces = [face for face in faces
                       if face["role"] in cross_roles
                       and _text(cand["model"]) in (allow.get(face["role"]) or [])]
        selected, also = _select_faces(st, cross_faces)
        for face in selected:
            action = _make_action(
                "role_swap", "model", station_id=station, provider_id=swap_provider,
                model=model, role_locator=face["locator"], target=target,
                reason=_layer_reason("role_swap", "rebuild_pool"),
                evidence_refs=diag["evidence_refs"] + [cand["evidence_ref"]],
                cost_before=current["cost_usd"], cost_after=cand["cost_usd"],
                cost_basis="estimated", evidence_cursor=cursor,
                policy_revision=st["revision"],
                requires_human_confirm=not auto,
                extra={"candidate": cand,
                       "budget_reservation": budget["reservation"],
                       "budget_note": budget.get("budget_note"),
                       "also_locators": [f["locator"] for f in also]
                       if face is selected[0] else []})
            (acts if auto else props).append(action)
        if acts:
            decision["layer"] = "L3_role_swap"
            decision["action"] = acts[0]
            decision["extra_actions"] = acts[1:]
            return decision
        if props:
            decision["layer"] = "L3_role_swap"
            decision["proposal"] = props[0]
            decision["extra_proposals"] = props[1:]
            decision["notes"].append("proposal_only")
            if incomparable_price is not None:
                decision["notes"].append(
                    "incomparable_price:{0}".format(incomparable_price))
            return decision

    # ---- 紧急且预检已解析出合格目标：本 tick 的决定权在下游层（L1/L2/L3）。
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


# ---------------------------------------------------------------- ingest 去重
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
    from scripts.libs import billing_budget as bb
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
    """已有**请求身份足迹**的 request 身份集合（账本助手优先，records 兜底）。

    账本助手（`BudgetLedger.existing_request_ids`）是唯一真值面：它按请求身份判定，
    覆盖「请求预留/取消/事故 + 结算关联」；只有助手不存在（并行车道尚未落地）时才
    在本地按同一张 kind→字段表扫 records——两边口径必须一致，否则同一条流量会在
    「助手在/不在」两种部署下得到不同的记账结果。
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
    """ingest 预留项 → 跳过**已准入请求**的条目（已准入流量绝不二次预留）。

    `items`：`BudgetLedger.reserve_many` 的入参形状（`action_id / station_id /
    provider_id / model / estimated_usd / ts|day|canary`），其中 route_event 的
    `action_id` 就是 `request_id`（缺省回退 `event_id`）。若键缺失就无法证明「这条
    item 属于哪个请求」，**保守保留**——去重只摘身份已能证明重复的条目，绝不因身份
    不可证就把真实负载从账上抹掉（那会让 `total` 停在限额下方）。

    只滤**请求身份足迹**（见 `_request_footprint_fields`）：过滤掉的计
    `request_owned`；纯 action-kind 重放不在此列，照旧交给 `reserve_many` 的
    `record_id` 幂等（`existing`）计数。

    返回 `{items, skipped, skipped_ids, checked, source}`：
    - `items`：过滤后的预留项（可直接喂 `reserve_many`）；
    - `skipped`：被摘掉的条目数；`skipped_ids`：对应请求身份（≤20 样本）；
    - `source`：`ledger_helper`（账本助手）/`records_scan`（兜底）/`none`（无账本）。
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

# ---------------------------------------------------------------- 请求选择器运行态
# `<state-dir>/route-balancer-runtime.json`（插件车道发布，慢层 runner 只读）：
# 请求选择器对 `models` 内的**受管路由**拥有目标选择权。慢层 runner 只在**确认
# enforce 读回**（mode="enforce" ∧ 文件新鲜）后跳过与该选择器重叠的自动
# switch/overlay 动作，并把跳过显式记成 reason `request_selector_owned`（绝不静默）。
# 慢层证据收集与电路动作**保持活跃**：本模块只摘 kind∈{station_swap, role_swap}
# （含它们携带的热 overlay 面），breaker/rebuild_pool 与全部 finding 原样保留。
ROUTE_BALANCER_RUNTIME_NAME = "route-balancer-runtime.json"
ROUTE_BALANCER_TTL_S = 600  # 契约：`started_at` 超 10min 视为 stale（不得据此跳过）
ROUTE_BALANCER_MODES = ("off", "shadow", "enforce")
REQUEST_SELECTOR_OWNED_KINDS = ("station_swap", "role_swap")
REQUEST_SELECTOR_OWNED_REASON = "request_selector_owned"

def selector_state_dir(context=None):
    """运行态文件的 state dir：context 显式注入 > 预算账本同源解析（env 感知）。

    唯一真值 = `billing_budget` 决定账本目录的那条解析（`BudgetLedger(root)` 用它
    定位 `route_budget.jsonl`）：runtime 文件必须与账本/电路**同目录**，否则发布写
    一处、runner 读另一处 → 永远读成缺失，跳过语义静默失效。
    """
    ctx = context if isinstance(context, dict) else {}
    for key in ("state_dir", "sdir"):
        text = _text(ctx.get(key))
        if text:
            return Path(text).expanduser()
    from scripts.libs import billing_budget as bb  # 延迟导入：防 future 循环引用
    resolver = getattr(bb, "_resolve_state_dir", None)
    if resolver is not None:
        try:
            return Path(resolver(None)).expanduser()
        except (OSError, TypeError, ValueError):
            return None
    from scripts.libs.billing_events import state_dir as _events_state_dir
    return Path(_events_state_dir(None)).expanduser()

def interpret_route_balancer_runtime(doc, *, now=None) -> dict:
    """运行态文档（读盘产物或 context 注入）→ 归一视图（同一套新鲜度/字段规则）。

    `state ∈ {enforce, shadow, off, stale, missing, invalid}`：**只有** `enforce`
    且新鲜才让慢层跳过 switch/overlay；其余一律不跳过（fail-open 回慢层自己的判据）。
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
    """请求选择器运行态（`<state-dir>/route-balancer-runtime.json`）→ 归一视图。

    读不到文件 = `missing`（不跳过）；解析/字段非法 = `invalid`（不跳过）。判据见
    `interpret_route_balancer_runtime`（注入面共用同一份实现，不另立一套口径）。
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

    身份判定按 **canonical 模型**：运行态 `models` 写的是 canonical id，而动作的
    `model` 可能是回退表里的 wire 别名（同一真实目标的另一种合法写法）。回退表可用
    时两种写法都算命中；回退表缺席时只按逐字相等判定（不猜别名）。

    回滚/撤回（`revert`/`withdraw` 标记）**不算**目标选择：它们撤掉的是本模块自己发布
    的模板/热路由面，不是与选择器抢一次新选区；跳过它们只会把陈旧 overlay 留在原地。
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

    计划输出三处可见（绝不静默）：`plan["request_selector"]` 汇总块、
    `plan["deferred"]`（status=`request_selector_owned`，人工复核面照旧收）与
    对应路由摘要的 status/notes。层计数同步扣减被摘动作的那一层——动作没了就不能
    继续算作已修，否则卡片会读到「本轮修了 N 条」。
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
    """分层修复编排（§3.3/§4.4）：同一路由每 tick 只选一个最低可行层的修复动作。

    verdicts：[guard verdicts]（决策台账；本函数只在 gate 里推进惯性，不写
    verdicts["switches"]——那是 billing_guard.record_switch_applied 的活）。
    policy：guard policy（原样喂 gate）；分层 policy 由 layer_policy 合成。
    context：见文件头注释（market/usage/fallback/balance/... 全部可选）。
    max_one_per_route：True=每路由（站/供应商/模型）每 tick 一个动作，其余绑定面与
      其它候选记 also_locators/notes；False=允许同层多动作（诊断/回填用）。

    返回 {"layers","actions","proposed","deferred","findings","refusals","routes",
          "request_selector","policy","policy_revision","notes"}：
    - actions：可自动执行（各自带 layer/action_id/成本口径）；proposed：只提案（人工
      确认后才动：成本不可比/余额未知/成功率未知/FROZEN）；
    - deferred：无可执行动作的待人工（swap_unavailable/双桶观察中/电路待发布；
      请求选择器拥有的 switch/overlay 也落这里，status=`request_selector_owned`）；
    - request_selector：运行态读回（state/mode/models）与被摘动作清单——**新鲜 enforce**
      才非空，其余状态一律不跳过（见「请求选择器运行态」小节）；
    - refusals：L5 结构化拒绝决策（只描述 retry_after/scope，不发 HTTP）；
    - routes：每路由决策摘要（layer/status/target/action_id/notes）。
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
                           if a.get("kind") in ("station_swap", "role_swap")})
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


# ---------------------------------------------------------------- journal 面

def _now_iso(now=None) -> str:
    if now is None:
        return datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    return datetime.datetime.fromtimestamp(float(now)).astimezone().isoformat(timespec="seconds")


def _day_start_ts(now_ts: float) -> float:
    """北京日界（固定 +08:00，无夏令时）当日 00:00 的 epoch 秒。

    计划 §3.4「普通换路共享北京日界预算」：显式 +08:00，不依赖宿主时区；
    L1 pin 与 L2-L4 switch 共用这一份日界（两种预算各自成账）。
    """
    local = datetime.datetime.fromtimestamp(float(now_ts), BEIJING_TZ)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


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
    """读 journal（list 直用 / Path 或 str 读 jsonl；缺失→[]；坏行跳过不报错）。

    Path 形态只读**尾部** `tail_bytes` 字节：append-only 台账每轮全量解析纯浪费，而
    预算/冷却/退避复算只需要最近的行。截断处的首行是残缺物理尾（不是坏行），丢掉；
    `since_ts` 再按时间窗过滤（无 ts 的行保留）。list 形态（测试/回放）原样使用。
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
    """超过 `JOURNAL_ROTATE_BYTES` 的审计台账 → 改名日档（北京日）并送废纸篓。

    返回日档路径（已轮转）/None（未达阈值或无法轮转）。轮转只动**旧档**：当前档保持
    原名继续追加，读取面（read_journal 单路径）不受影响。废纸篓不可用时日档留在同目录
    ——宁可多一个文件，绝不不可恢复地删审计记录。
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

    落盘口径（§5）：文件 0600（审计台账含模型/站/动作身份，不是公开数据）；
    达 `JOURNAL_ROTATE_BYTES` 先轮转再追加（旧档送废纸篓，绝 rm）。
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
    """噪声 ring 路径（与审计台账同目录：actions.jsonl → actions-noise.jsonl）。

    list 形态无落盘位置 → None（只计数：行仍原样出现在返回值里）。
    """
    if journal is None or isinstance(journal, (list, tuple)):
        return None
    p = Path(journal)
    return p.with_name("{0}-noise{1}".format(p.stem, p.suffix or ".jsonl"))


def append_noise(journal, records) -> int:
    """非状态变更行（NOISE_ACTIONS）的轻量 ring：只留最近 NOISE_RING_MAX 行。

    返回写入/计数的行数。绝不进 actions 审计台账（那是「谁改了什么」的台账，
    dry_run/skip 什么都没改）。list 形态只计数不落盘。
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
    """待人工行的去重身份：`(kind, model, reason, evidence_cursor, status)`。

    同一条「待人工」结论（同一动作、同一模型、同一理由、同一证据游标）每 tick 都会
    重算出来——若每轮都追加，台账会被同值行刷成噪声（实测同一行重复 38 次）。身份只
    取**结论**字段：时间/帧/前态/note 都随轮次变化，不能进身份。
    `status` 取 rec 的 status/action 语义（deferred 分支的 note 只是文案，不参与）。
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


def _ordinary_budget_state(journal, now_ts: float):
    """journal → 普通换路预算的**共享**台账（计划 §3.4：L1 与 L2/L3 同一本账）。

    返回 (l1_per_model, switch_per_key, models_with_l1, total)：
    - `l1_per_model`：当日 L1 真实执行（action="apply" 且 kind∈L1_KINDS）按模型计数；
    - `switch_per_key`：当日 switch 真实控制尝试（attempt/apply，breaker 豁免）按预算键；
    - `models_with_l1`：当日已做过 L1 修复的模型集合——同模型当日不再叠加 L2/L3；
    - `total`：两层合计的当日真实动作数（全局上限用）。
    dry_run/skip/deferred/revert 不消耗预算。热 overlay **证实成功的续租**（完成行 ok ∧
    applied，`_renewal_exempt`）不是新的控制尝试，不进 per_key/global 计数（否则 TTL 续租
    第一次就被 1 次/日挡死）；**失败/未证实的续租照常计一次**——跨日成功后若失败仍免账，
    planner 的 `attempt_budget_exhausted` 兜底面永远等不到，请求会每 tick 重发下去。
    """
    day_start = _day_start_ts(now_ts)
    l1_per_model: dict[str, int] = {}
    total = 0
    # 先收「已结算」的 apply 行，再补「孤儿 attempt」：同一 (model, ts) 的 attempt
    # 只是崩溃保护的先行行，成功/失败后由 apply 行代表，不能双计。
    applied_keys = set()
    noop_settled = set()
    attempts = []

    def _attempt_key(rec: dict):
        """attempt 的结算键：优先稳定 action_id（同一模型同一秒的多条 attempt 才
        不会互相抵销）；旧行没有 action_id 时退回 (model, ts)。"""
        aid = _text(rec.get("action_id"))
        if aid:
            return ("action_id", aid)
        return ("model_ts", _text(rec.get("model")), _row_ts(rec))

    for rec in journal or []:
        if not isinstance(rec, dict):
            continue
        action = rec.get("action")
        if action == "skip" and (
            str(rec.get("note") or "").startswith("converged_noop")
            or (rec.get("held") is True and (rec.get("writes") or 0) == 0)
        ):
            # 零写入收敛或零写入 held：先行 attempt 行被这次 skip 结算，不计预算
            # （否则空转或安全让出会吃掉 per-model 日额度，把真正需要的动作挡到次日）。
            noop_settled.add(_attempt_key(rec))
            continue
        if action not in ("apply", "l1_attempt"):
            continue
        kind = rec.get("kind")
        # 旧 L1 行无 kind 字段：按 L1 计（兼容历史 journal，不因升级丢预算事实）。
        if kind is not None and kind not in L1_KINDS:
            continue
        ts = _row_ts(rec)
        if ts is None or ts < day_start:
            continue
        model = _text(rec.get("model"))
        if not model:
            continue
        if action == "l1_attempt":
            attempts.append((_attempt_key(rec), model, ts))
            continue
        applied_keys.add(_attempt_key(rec))
        total += 1
        l1_per_model[model] = l1_per_model.get(model, 0) + 1
    for key, model, ts in attempts:
        if key in applied_keys or key in noop_settled:
            continue
        total += 1
        l1_per_model[model] = l1_per_model.get(model, 0) + 1
    per_key: dict[str, int] = {}
    switched_models: set[str] = set()
    for slot in _switch_attempts(journal, now_ts).values():
        if slot.get("kind") == "breaker":
            continue
        if _renewal_exempt(slot):
            # **证实成功**的热 overlay 续租不是一次新的换路尝试（同一目标只换有效期
            # 窗口）：让它吃每条路由 1 次/日的尝试预算，第一次续租之后就只能看着
            # overlay 过期、流量回到坏源站。付费成本仍由预算账本
            # （`reserve_if_affordable`）把关。
            # 失败/未证实的续租**照常计一次**（跨日不变量）：昨天的成功不能给今天的
            # 失败永久免账，否则每 tick 都能以 continuation 重发且永不耗尽预算，
            # planner 的 `attempt_budget_exhausted` 兜底面与精确源电路永远等不到。
            continue
        total += 1
        per_key[slot["key"]] = per_key.get(slot["key"], 0) + 1
        model = _text(slot.get("model"))
        if model:
            switched_models.add(model)
    return l1_per_model, per_key, switched_models, total


def _budget_state(journal, now_ts: float) -> tuple[dict, int]:
    """兼容薄封装：L1 视角的 (同模型当日动作数, 当日全局动作数)。

    口径与 `_ordinary_budget_state` **同一份实现**（含跨层共享），避免第二套计数漂移。
    """
    l1, _keys, switched, total = _ordinary_budget_state(journal, now_ts)
    per_model = dict(l1)
    for model in switched:
        per_model[model] = per_model.get(model, 0) + 1
    return per_model, total


# ---------------------------------------------------------------- 执行面

def _call_applier(applier, model, pins, prune):
    """调 applier 并归一返回（异常→ok=False + error，绝不向上炸）。

    `readback_ok`：生产 applier 的读回断言（缺省 None=applier 用 ok 自己担保）。透传
    它让 L1 与 switch 面同口径——ok 但读回未通过不算 applied，也不入执行台账。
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


def execute_l1(actions, applier, journal, budget=None, dry_run=False,
               current_pins=None, now=None, prune=True, verdicts=None):
    """执行 L1 计划；返回逐条结果行（同时 append 进 journal）。

    actions：plan_l1() 输出 dict（{"l1","deferred"}；deferred 也记 journal——
      breaker/supplier_block 等原样入账不执行）或 l1 Action 列表，或直接传
      gate() 输出（内部只认 L1_KINDS，其余自动降级为 deferred 记账）。
    applier：fn(model, pins, prune) -> {"ok","steps","error"}（生产封装 route_pin）。
    journal：Path（append-only jsonl）或 list（就地 extend）。**只有状态变更行**
      （apply/deferred/revert…）进审计台账；dry_run 与 skip（幂等/预算拒绝/冷却）不改
      任何状态，只落同目录 `actions-noise.jsonl` 轻量 ring（list 形态只计数），避免每
      tick 刷屏。读取只取尾部窗口（read_journal 的 tail/since），不每轮全量解析。
    budget：{"per_model_per_day":1,"global_per_day":3}——缺省走模块常量；数的是
      journal 里**当日 action=="apply"** 的记录（预算闸口径）。
    dry_run=True：只产计划行（ok=True/action="dry_run"），**零次**调用 applier
      （deferred 行照常记账——待人工行不是执行面，不受 dry_run 抑制）。
    current_pins：fn(model)->list|None，读当前 pin 集（幂等判定 + pins_before）。
    now：unix 秒（journal ts 与当日窗口同源；供测试注入）。
    prune：传给 applier（prune 后集合外 pin 才删；默认 True=集合外一律清）。
    verdicts：传 guard verdicts 时，成功动作（apply 且读回通过）交
      `billing_guard.record_switch_applied` 记执行台账（单写者，见
      `_record_l1_applied`）；失败/skip/dry_run/deferred 一律不入账。不传（runner 自己
      记账/纯离线执行）→ 不写 switches_not_recorded（正常形态，不是缺陷）。

    结果行形态：{at, ts, frame, action, kind, model, pins_before, pins_after,
    ok, steps, error, requires_human_confirm, note?, action_id?, station_id?,
    provider_id?, channel_ids?, policy_revision?}。
    action ∈ {apply, dry_run, skip, deferred, revert}。
    """
    seq = _plan_sequence(actions)
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    at = _now_iso(now)
    budget = budget or {}
    per_model_cap = int(budget.get("per_model_per_day", BUDGET_PER_MODEL_PER_DAY))
    global_cap = int(budget.get("global_per_day", BUDGET_GLOBAL_PER_DAY))

    hist = read_journal(journal, since_ts=now_ts - JOURNAL_LOOKBACK_S)
    per_model_used, _switch_keys, switched_models, global_used = _ordinary_budget_state(
        hist, now_ts)
    # 跨层共享：同模型当日已被 L2/L3 修过 → L1 不再叠加（计划 §3.4 同一本账）。
    for _m in switched_models:
        per_model_used[_m] = per_model_used.get(_m, 0) + 1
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

        # 预算闸：同模型 ≤cap/日 ∧ 全局 ≤cap/日（dry_run 也要过，才能如实展示
        # 「真跑会被拒」；dry_run 自身不记账不消耗）
        reasons = []
        if per_model_used.get(model, 0) >= per_model_cap:
            reasons.append("per-model daily")
        if global_used >= global_cap:
            reasons.append("global daily")
        if reasons:
            rec["action"] = "skip"
            rec["ok"] = False
            rec["requires_human_confirm"] = True
            rec["note"] = "预算拒绝: " + ";".join(reasons)
            rec["budget_reject_reason"] = ";".join(reasons)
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
            # 同样必须结算先行的 l1_attempt 行，否则孤儿 attempt 会被
            # `_ordinary_budget_state` 当成一次真实执行并误扣每日预算。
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
        # 预算记账（本轮内多条同模型动作也逐条累计）
        per_model_used[model] = per_model_used.get(model, 0) + 1
        global_used += 1
        out.append(rec)

    _commit_journal(journal, out)
    return out


def revert(entry, applier, journal=None, prune=True, now=None):
    """按 journal 记录的前态 pin 集回滚（走同一 applier，读回由 applier 断言）。

    entry：journal 记录（或 revert 建议 dict）——取 model + pins_before
    （revert 建议面亦认 "pins"）。pins_before 为空/缺失 → 拒绝（无法回滚，
    返回 ok=False 行，绝不猜一个集合写下去）。
    返回结果行（append 进 journal，action="revert"；revert 不占自动动作预算）。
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


# ---------------------------------------------------------------- switch 执行面
# L2/L3/L4（role_swap/station_swap/breaker）执行面：与 L1 同构的预算闸/幂等/
# 回滚/审计，只是执行器换成 switch_fn（生产 = billing_switch.make_switch_fn，
# 零网络：改 repo 模板 + 调 setup + 读回）。决策面仍是 gate（本模块不产判据）。

# switch 下放面（自动执行）；其余 kind 一律原样进 journal 待人工
SWITCH_KINDS = ("role_swap", "station_swap", "breaker")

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

    备份目标（`fallback_targets`，最多 1 条）**进身份**：只换备份不改主目标时，如果身份
    不变，执行器会判 `active` → skip，这条变化永远发不出去（热路由的备份面就永远停在
    旧目标上）。身份是「逻辑路由形状」，所以按条目顺序拼 `站/块/模型/wire`；无备份时
    保持原来的 6 元组（既有档/测试的身份不变）。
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

    条目只从 `spec`（生产写入面）与行自身的 `overlay_entries` 读：绝不从 `model`/
    `target` 反推一条 overlay（那会把冷切换也当成热路由事实）。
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
    """**零 IO** 的存活性空快照（`resolved=False` = 存活性未知，按普通闸处理）。

    本批没有热 overlay 动作时用它：普通 L1/冷切换 tick 绝不探真实状态目录（生产 HOME
    的 hot-route.json 与测试无关），也不因为「没读」就宣称「没有 overlay」。
    """
    return {"resolved": False, "present": False, "readable": False, "error": None,
            "path": None, "entries": [], "identities": {}}

def _overlay_liveness(state_dir, *, now) -> dict:
    """`state_dir` 下 hot-route.json 的**存活快照**（续租/冷却豁免的唯一真源，只读）。

    → `{"resolved","present","readable","error","path","entries","identities"}`
    · `resolved=False`（连状态目录都解析不出）→ 存活性未知：调用方按普通闸处理，
      绝不因为「读不到」就宣称「没有 overlay」；
    · `present=True ∧ readable=False`（档在但坏）→ 不可读：overlay 面显式 deferred；
    · `present=False`（从未发布/被运维删除）→ **已知的空集**：源站当前没有 overlay 保护。
    """
    out = {"resolved": False, "present": False, "readable": False, "error": None,
           "path": None, "entries": [], "identities": {}}
    if state_dir is None:
        return out
    from scripts.libs import hot_route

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
    """journal → 每个 overlay 身份的发布台账 `{identity: info}`（两个事实同一份）。

    · `action_id`/`ts`：最近一次**证实发布**（`route_overlay_applied ∧ ok ∧ applied`，
      读回由执行器断言）的结果行——续租复用它做预算幂等键（同一次真实换路的费用只
      预留一次），失败/未证实的发布不能当续租依据；
    · `last_ts`/`last_completed`/`last_applied`/`last_action`：该身份**最近一次真实
      事件**（attempt 或结果行）的结论——续租豁免只认它，绝不只看「历史上成功过」：
      昨天的成功不能给今天失败（或崩溃的孤儿 attempt）永久免账，否则每个 tick 都能
      以 continuation 重发、永不耗尽普通预算，planner 的 `attempt_budget_exhausted`
      兜底面永远等不到（只用 journal 既有事实，不新增定时器/探测）。
    同刻 attempt 与结果行并存时**完成行胜出**；同刻同形态取保守（失败覆盖成功）。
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
        from scripts.libs import hot_route

        opened = hot_route.parse_iso(entry.get("opened_at"))
        expires = hot_route.parse_iso(entry.get("expires_at"))
    except Exception:  # noqa: BLE001 — 坏条目不能炸执行面（调用方会按 unknown 处理）
        return None
    if opened is None or expires is None:
        return None
    return (expires - opened).total_seconds()


def _overlay_action_state(act, live, *, now_ts, history=None) -> dict:
    """热 overlay 动作执行前的**存活性判定**（只读；零请求、零写入、零状态变更）。

    这是 TTL（默认 1800s）与成功冷却（86400s）之间的桥：冷却说的是「同一条源路由今日
    已成功切换过」，而 overlay 的存活只有 30 分钟。把「已成功」当成「还在生效」，过期
    后流量就回到出故障的源站、且 24h 内不许再发 —— 等于用冷却把服务钉死在坏路上。

    `state` 闭集（调用方只认这些）：
    - `active`：现存条目身份相同且剩余寿命 > ttl×`OVERLAY_RENEW_RATIO` → 什么都不做；
    - `renewal`：身份相同但快过期 → 用同一目标换新窗口（计划窗口必须**真的延长**）；
    - `republish`：该身份当前**没有生效条目**（过期/缺失/被撤）→ 立即重发（源站裸奔中）；
    - `changed_target`：同 (carrier, model, role) 上挂着**别的**目标 → 走普通闸，不抢；
    - `unreadable`：档存在但读不出来 → 显式 deferred（绝不猜存活性）；
    - `unknown`：状态目录解析不出/条目不可识别 → 走普通闸（同样不猜）。

    `carried_action_id`：该身份上次**证实发布**用的 action_id（续租复用它做预算幂等键，
    同一次真实换路只预留一次费用；找不到就 None → 照常走 cap 检查，绝不绕过上限）。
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
            from scripts.libs import hot_route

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
    """续租豁免前提：每个条目身份的**最近一次真实事件**都是证实成功的完成行。

    只用 journal 既有事实（`_overlay_publish_history` 的 `last_*` 字段；不新增定时器/
    探测）：一次失败或一次只开始未收尾的 attempt 之后的「重发」不再是续租，必须回到
    普通冷却/预算闸——否则 continuation 会让失败的续租每 tick 无限重试且永不耗尽预算。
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
    """预算计账键：站点类动作按**源路由**（站+模型）计，模型类按模型计。

    `station` 优先（autopilot 动作带 station_id，supplier 可能为 None）；supplier 仅作
    旧 journal 行的兼容回退——只认 supplier 会让不同站同模型坍缩成 `route:?:model`。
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
    """journal → 当日 **attempt 台账**（去重到「一次真实控制尝试」）。

    attempt 行（action="switch_attempt"/`route_overlay_attempt`，尝试前写）与结果行
    （action="apply_switch"/`route_overlay_applied`）按同一 identity 归并成**一个**槽；
    无 action_id 的旧行按 (kind, 预算键, ts) 归并——旧格式一次动作只有一行，故不会重复计。
    结论字段（`ok`/`applied`/`changed`）**只以完成结果行为准**：attempt 行只是「开始」，
    乱序/尾部窗口里即使排在完成行之后也不得覆盖它（`completed` 标记该槽已收结论）。
    dry_run/skip/deferred/revert_switch 不计。热 overlay 与模板面同账：动作名不同，
    预算/冷却事实必须被同一份台账认到（见 `SWITCH_ATTEMPT_ACTIONS`）。
    结果行明确 `changed=false ∧ ok`（no_change：模板已是目标态）→ 该次尝试从台账剔除
    （没发生变更，不占普通预算；只剩 attempt 行时 changed 未知 → 保守计数）。
    slot 落 `model`/`station_id`/`provider_id`：预算与观察面共用同一事实，L1 侧据此判
    「同模型当日已被 L2/L3 修过」；`renewal_of`/`renewal` 标记续租身份（豁免与否由
    `_renewal_exempt` 按**完成结论**判，跨日不变量见该函数）。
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
        # 同路由不同时刻的重试必须各计一次（否则预算永远只算 1 次）。
        dedupe = (("id", ident) if ident else ("kind", rec.get("kind"))) + (key, ts)
        applied = rec.get("applied")
        if applied is None:
            applied = (not attempt_row) and bool(rec.get("ok"))
        slot = {"key": key, "kind": rec.get("kind"), "ts": ts,
                # 预算跨层共享（§3.4）：L1 侧要用 `model` 判「同模型当日已被 L2/L3 修过」，
                # 执行侧要用站身份把预算键收窄到同一条路由。旧实现不落这两个事实 →
                # `_ordinary_budget_state` 的 switched_models 恒空，switch→L1 方向永远
                # 认为该模型没动过（L1→switch 方向却有计数）。
                "model": _text(rec.get("model")),
                "station_id": _station(rec.get("station_id")),
                "provider_id": _text(rec.get("provider_id")),
                "changed": rec.get("changed"), "ok": rec.get("ok"),
                # 热 overlay 面：条目是存活判定的身份来源（成功冷却要靠它区分「还在生效」
                # 和「早已过期」）；只有**证实过前次发布**的续租（`renewal_of` 存在）才
                # 不是新的控制尝试、不占普通预算。首次发布/无历史的重发（carried=None）
                # 仍是真实控制尝试，照常计一次（否则第一次换路会凭空不占额度）。
                "overlay_entries": _row_overlay_entries(rec),
                # `completed`：该槽是否已有**完成结果行**（attempt 行只有「开始」事实）。
                # 续租豁免只看完成结论（`_renewal_exempt`），崩溃孤儿 attempt 照常计一次。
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


def _renewal_exempt(slot) -> bool:
    """热 overlay 续租是否**证实成功**（同一目标只延长有效期窗口 → 不是新的控制尝试）。

    只有读了完成行且 `applied`（ok ∧ readback_ok）的续租才豁免普通尝试预算；失败的
    完成续租、只剩 attempt 行的崩溃孤儿都照常计一次真实尝试。跨日不变量：昨天的成功
    不能给今天的失败永久免账——否则每 tick 都能以续租重发且永不耗尽预算，planner 的
    `attempt_budget_exhausted` 兜底面与精确源电路永远等不到（§3.3/§3.4）。
    失败不吃成功冷却（`_switch_applied_state` 只收 applied 槽），预算照吃。
    """
    return bool(slot.get("renewal")) and bool(slot.get("applied"))


def _switch_budget_state(journal, now_ts: float) -> tuple[dict, int]:
    """兼容薄封装：switch 视角的 (当日同 key attempt 数, 当日 attempt 总数)。

    与 `_ordinary_budget_state` 同源；breaker 仍豁免普通预算（不进入 per_key）。
    """
    _l1, per_key, _switched, _total = _ordinary_budget_state(journal, now_ts)
    return per_key, sum(per_key.values())


def _switch_applied_state(journal, now_ts: float,
                          *, window_s: float = SWITCH_SUCCESS_COOLDOWN_S,
                          live_keys=None) -> dict:
    """journal → 当日成功切换台账 {预算键: 最近 applied ts}（§3.5 成功冷却面）。

    只有「apply 且读回通过」的尝试进这份台账：失败 attempt 吃的是日预算，不吃成功
    冷却（失败可在证据更新后重试，成功动作 24h 内不重复）。

    `live_keys`（热 overlay 面的**当前存活身份**，来自 `_overlay_liveness`）：
    overlay 的「成功」只等于「已发布且当时读回通过」，而条目的有效期是分钟级
    （`overlay_ttl_s`，默认 1800s）。一旦该身份**不再存活**（过期/被撤/目标被换），
    这条成功事实就不再代表路由仍被保护——继续用它吃 24h 冷却等于把流量钉回坏源站。
    传入 `live_keys` 时这类槽位不再计入冷却；冷 `apply_switch` 槽位（无 overlay 条目）
    完全不受影响，保持原有 24h 冷却。传 None（默认）＝不判存活，行为与旧版逐字一致。
    """
    out: dict[str, float] = {}
    for slot in _switch_attempts(journal, now_ts).values():
        if not slot.get("applied"):
            continue
        ts = slot["ts"]
        if now_ts - ts > float(window_s):
            continue
        if live_keys is not None and slot.get("overlay_entries"):
            idents = _overlay_identities_of(slot["overlay_entries"])
            if idents and not all(ident in live_keys for ident in idents):
                continue
        key = slot["key"]
        out[key] = max(out.get(key, 0.0), ts)
    return out


def _breaker_identity(rec) -> str:
    """电路发布闸的**稳定身份**：scope|station|provider|model|reason。

    `evidence_cursor`（进而 action_id/revision）只进证据，**不进身份**：否则每一轮新
    证据都会把失败计数清零，退避阶梯永远停在第一级（§3.4 要求 1h→4h→24h 真的升级）。
    """
    return "|".join((
        _text(rec.get("scope")) or "global",
        _text(rec.get("station_id")) or "*",
        _text(rec.get("provider_id")) or "*",
        _text(rec.get("model")) or "*",
        _text(rec.get("reason")) or "*",
    ))


def _breaker_revision(rec) -> str:
    """发布闸的 revision 键：有 action_id 用它；缺 action_id（原生/旧行）退回稳定身份。

    两条不同的闸互不替代：revision 决定「同一份证据只发布一次」，稳定身份决定失败退避
    阶梯跨 cursor 累加（B5）。
    """
    return _text(rec.get("action_id")) or "ident:{0}".format(_breaker_identity(rec))


def _breaker_history(journal, now_ts: float = 0) -> dict:
    """电路发布台账（结果行权威），两套互不干扰的键：

    - `published`：revision（action_id；缺则稳定身份）→ 最近发布时间：同一 revision
      只发布一次；
    - `failures`：稳定身份（`_breaker_identity`）→ {failures, last_failure}：失败退避
      1h→4h→24h 跨 cursor 累加（B5：新证据不得重置阶梯）；发布成功即清零。

    now_ts 仅保留签名（时间窗由 read_journal 的 since_ts/tail 面负责），不做过滤——
    旧发布的 revision 仍必须拦住重复发布。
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
    """把「已 apply 且读回通过」的 switch 交给 billing_guard（switches 台账单写者）。

    返回 None=无需/已记账；否则返回未记账原因（依赖未落地/契约拒绝/异常）。绝不本地
    复制台账——verdicts["switches"] 只能由 billing_guard.record_switch_applied 写。

    `verdicts is None` = 调用方（runner）自己不接管这份台账、由它自己记：这是正常运行
    形态，不是缺陷，**不写** switches_not_recorded（否则每一行都带一条假告警）。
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
    """L1 成功（apply 且读回通过）→ guard 执行台账（`switches` **单写者**）。

    与 switch 面共用 `billing_guard.record_switch_applied`（本模块绝不写台账）。契约适配：
    · 台账只收 canonical 动作（内部 `validate_action` 复算 action_id）——转交**规划动作**
      本身（带 kind/scope/station_id/provider_id/channel_ids/evidence_cursor/
      policy_revision），不用 journal 行：plan_layers 的 L1 动作 action_id 与 journal 行
      同源，转交后 action_id 一致（幂等判定/观察面靠它 join）。
    · `record_switch_applied` 只存 `target`（目的地）。rebuild_pool 不改站/块，目的地面
      没有变化 → 记账后把 `source`（源站/块/模型）与 `pins`（新池）补进返回的台账项：
      观察面（`observe_state(ledger=...)`）据此把这条记录归到本路由，`target` 保持
      None（绝不伪造切换目的地）。
    · 旧 `plan_l1` 行（无 action_id / 站身份 / evidence_cursor）身份不可证 → 不记账并返回
      原因外显（返回 None=已记账或调用方不接管台账）。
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
    """switch 结果 → 是否**真实生效**（成功冷却与执行台账的唯一依据）。

    新契约（2026-11-15）：`applied` 必须是有据可证的正向事实——
    · switch 侧显式给 `applied` 时以它为准（False/缺失 → 未生效）；
    · 否则要求 `ok` ∧ `changed is not False` ∧ `readback_ok is True`；
    · `changed is False`（no_change：模板已经是目标态 = 没发生切换）一律不算 applied，
      也不进成功冷却/台账（它连「切换」都没发生）。
    字段缺失 = 未 applied（严格判定）：宁可不吃冷却重复评估，也不把未证实的动作记成事实。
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
    """执行面**预算/状态目录**的唯一解析：显式 state_dir > journal 所属目录 > None。

    journal 在生产里就是 `<state_dir>/actions.jsonl`（runner `sdir / "actions.jsonl"`），
    所以 journal 父目录与 circuits/hot-route/预算账本同源；调用方不得另推 HOME 默认目录
    （测试注入的临时目录会被绕过，进而写进真实 HOME）。都解析不出 → None：执行层据此
    拒自动付费（预算未知不是「免费」）。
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
    from scripts.libs.billing_budget import BudgetLedger

    return BudgetLedger(root, now=now_ts)


def _reservation_target(act, reservation) -> dict:
    """预留身份：**目标站**优先（budget_reservation > target > candidate），绝不用源站顶替。

    源站是动作自身的 `station_id`（决策面按源路由计预算键），花钱的却是目标站；把源站
    写进预留会让站级视图/对账回答错问题。判不出目标站 → `None`（调用方拒自动付费）。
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
    """把放行结果标上执行结局（**不改金额、不删记录**：账本只追加）。

    失败/no_change 的预留仍是「可能已花的钱」：实现层唯一能做的就是如实外显，把
    「静默释放额度再重试」这条破口堵死。
    """
    resv = rec.get("budget_reservation")
    if isinstance(resv, dict):
        resv["outcome"] = outcome


def _reserve_paid_route(ledger, act, rec, now_ts, policy=None, *,
                        reservation_action_id=None):
    """真实执行前的预算**记账**（`BudgetLedger.reserve_if_affordable`，同锁读+判+写）。

    → {"ok", "why", "free", "reservation", "note", "budget_note", "reserved"}：
    - breaker：不发钱（只写本地 circuits.json）→ 不预留；
    - 免费/订阅目标：不产生付费预留（`free is True`，预算耗尽后唯一合法目标）；
    - 其余：估算/目标站/账本任一如未知 ⇒ **照常执行**，只是不预留（`reserved=False`），
      原因进 `budget_note`——预算不参与派发决策（2026-11-19 裁定），但「没记上账」这件事
      必须外显，绝不假装预留成功（`None` 绝不当 0）。
    已存在的同 id 预留 → 放行且 `duplicate=True`（重放不二次占用预算）。

    `reservation_action_id`：账本幂等键的显式覆盖（热 overlay **续租**复用上次证实发布
    的 action_id）。同一 id 已预留 → 账本返回 `duplicate` 且零追加，所以续租不会把同一
    次真实换路反复记账；反过来，找不到上次的 action_id 时这里仍是普通 id → 照常按当日
    合计判上限，**绝不绕过 10 USD 闸**。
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


def execute_switches(actions, switch_fn, journal, budget=None, dry_run=False, now=None,
                     verdicts=None, policy=None, ledger=None, state_dir=None):
    """执行 L2/L3/L4 switch 动作；返回逐条结果行（同时 append 进 journal）。

    actions：plan_layers 输出（actions/deferred）或 gate() 输出（list[Action]）或
      {"l1": [...], "deferred": [...]}。只执行 kind∈SWITCH_KINDS；其余原样
      action="deferred" 记账待人工，绝不执行（proposed/refusals 不在序列里）。
    switch_fn：fn(spec) -> {"ok","steps","error","before","after"[,"readback_ok"]}
      （生产 = billing_switch.make_switch_fn；读回断言由它负责）。
    journal：Path（append-only jsonl）或 list（就地 extend）。**只有状态变更行**
      （switch_attempt/apply_switch/deferred/revert…）进审计台账；dry_run 与 skip
      （去重/成功冷却/预算拒绝/电路退避）不改任何状态，只落同目录
      `actions-noise.jsonl` 轻量 ring（list 形态只计数），避免每 tick 刷屏。读取只取
      尾部窗口（read_journal 的 tail/since），不每轮全量解析。
    budget：{"per_model_per_day":1,"global_per_day":3}——缺省走 policy 的
      ordinary_per_route_day/ordinary_global_day（再缺省=模块常量）。数的是**真实
      控制尝试**（switch_attempt 行；失败也数），成功动作另记 applied 过 24h 冷却。
    policy：分层 policy（ordinary_* 预算键）；breaker 发布/持续拒绝豁免普通预算。
    dry_run=True：只产计划行（action="dry_run"），**零次**调用 switch_fn、**零预留**。
    ledger / state_dir：付费放行的预算账本（`BudgetLedger.reserve_if_affordable`，同 flock
      内读预算+判定+追加预留）。`ledger` 显式注入优先；否则按 `state_dir`（显式 >
      journal 所属目录）构造；都解析不出 → 自动付费动作被拒（未知预算不是免费）。
      breaker 不预留（不发钱）；免费/订阅目标不预留。放行结果透传进 spec
      `budget_reservation` 供执行器与审计消费；已产生的预留**永不删除**（账本 append-only），
      失败/no_change 只记不下调（费用风险不能被静默消掉）。
    verdicts：传 guard verdicts 时，成功动作交 billing_guard.record_switch_applied
      记台账（单写者；缺依赖只外显 note，绝不本地复制台账）。不传（runner 自己记账）
      → 不写 switches_not_recorded：那是正常形态，不是缺陷。
    now：unix 秒（journal ts 与当日窗口同源；供测试注入）。

    结果行：{at, ts, frame, action, kind, model, supplier, scope, reason, spec,
    action_id, before, after, ok, applied, readback_ok, steps, error,
    requires_human_confirm, note?, budget_reservation?}。action ∈
    {switch_attempt, apply_switch, route_overlay_attempt, route_overlay_applied,
    dry_run, skip, deferred}（热 overlay 面用后者，预算/冷却与模板面同账）；一次真实
    尝试写两行（先 attempt 后结果，崩溃也不会白吃预算）。同批重复（action_id 或
    kind+key+reason 相同）→ 第二条 skip。

    热 overlay 面的附加语义（§3.2 有效期 vs §3.5 成功冷却）：执行前读一次 hot-route.json
    判存活（`_overlay_action_state`）——`active` → skip（仍在保护，不刷 revision）；
    `renewal`/`republish` → 不吃成功冷却、不占普通尝试预算（同一目标只换有效期窗口），
    但**照常过付费账本闸**（续租复用上次证实发布的 action_id → 同 id 去重、零追加；
    找不到即普通 id → 10 USD 日上限照判）；`changed_target` → 普通闸（不抢现有目标）；
    档在但坏 → `deferred`（绝不猜存活性）。冷切换（无 overlay 条目）的 24h 冷却不变。
    `renewal`/`republish` 的豁免还有跨日前提：该身份**最近一次真实事件**必须是证实成功的
    完成行（`_overlay_renewal_proven`）——上一次续租失败（或只开始未收尾）后，本次重发
    回到普通冷却/预算闸并由失败本身计一次尝试，绝不以 continuation 无限重试。
    """
    seq = _plan_sequence(actions)
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    at = _now_iso(now)
    budget = budget or {}
    pol = policy if isinstance(policy, dict) else {}
    per_key_cap = int(budget.get("per_model_per_day",
                                 pol.get("ordinary_per_route_day", BUDGET_PER_MODEL_PER_DAY)))
    global_cap = int(budget.get("global_per_day",
                                pol.get("ordinary_global_day", BUDGET_GLOBAL_PER_DAY)))

    hist = read_journal(journal, since_ts=now_ts - JOURNAL_LOOKBACK_S)
    l1_per_model, per_key_used, _switched, global_used = _ordinary_budget_state(
        hist, now_ts)
    # 热 overlay 的存活性只有一个真源：state_dir 下的 hot-route.json（与 relay 同源）。
    # 本批没有 overlay 动作时**不读档**（普通 L1/冷切换 tick 零额外 IO）。解析不出状态
    # 目录/档坏 → `live_keys=None`（**不判存活**）：成功冷却与冷路径行为逐字保持旧版，
    # 绝不因为「读不到」就宣称「没有 overlay」。
    wants_overlay = any(
        isinstance(act, dict)
        and str(act.get("surface") or "").strip() == OVERLAY_SURFACE_NAME
        for act in seq)
    if wants_overlay:
        overlay_live = _overlay_liveness(execution_state_dir(journal, state_dir),
                                        now=now_ts)
        live_keys = (set(overlay_live["identities"])
                     if overlay_live["readable"] else None)
        overlay_hist = _overlay_publish_history(hist)
    else:
        # 零 IO：本批没有 overlay 动作 → 绝不探真实状态目录（生产 HOME 的 hot-route.json
        # 与普通 L1/冷切换 tick 无关），`live_keys=None` = 不判存活（旧行为逐字不变）。
        overlay_live = _inert_overlay_liveness()
        live_keys = None
        overlay_hist = {}
    applied_state = _switch_applied_state(hist, now_ts, live_keys=live_keys)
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
        # 续租/重发：同一目标只换有效期窗口 → 不是新的控制尝试。成功冷却与普通尝试预算
        # 都不得把它挡回去（否则 TTL 一过流量就回到出故障的源站，直到次日），但付费账本
        # 闸照常执行（复用上次证实发布的 action_id → 同 id 去重；否则按当日常规判上限）。
        # **必须**有已证实的前次发布（journal 里 `route_overlay_applied ∧ ok` 的同身份行）：
        # 首次发布 / 历史不可证的重发只是普通控制尝试，照常吃冷却与日预算——否则「叫重发」
        # 就能凭空绕过 24h 冷却与 1 次/日额度。
        carried = (_text((overlay_state or {}).get("carried_action_id"))
                   if overlay_state else None)
        # 续租豁免的**跨日**前提：该身份最近一次真实事件是证实成功的发布。昨天的成功
        # 不能为今天失败（或只开始未收尾的孤儿 attempt）永久免账——否则每 tick 都能以
        # continuation 重发、永不耗尽普通预算，planner 的 `attempt_budget_exhausted`
        # 兜底面与精确源电路永远等不到（判定只用 journal 既有事实，不新增定时器/探测）。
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
        else:
            # 顺序：先「成功冷却」（成功动作 24h 内不重复），再日预算（真实尝试次数）。
            # 两者都只拦「重复/超量」，失败 attempt 吃预算但不吃成功冷却。撤回（自指
            # 目标）除外：它撤掉的就是那条成功改派本身，被那条事实的冷却/额度挡住等于
            # 让旧 overlay 只能等 TTL 自愈（见上）。
            if withdraw and applied_state.get(key, 0.0):
                prior = _text(rec.get("overlay_note"))
                rec["overlay_note"] = ("{0}；撤回不吃上次改派的 24h 成功冷却".format(prior)
                                       if prior else
                                       "撤回不吃上次改派的 24h 成功冷却（撤掉的就是那条改派）")
            if applied_state.get(key, 0.0) and not continuation and not withdraw:
                rec["action"] = "skip"
                rec["note"] = ("success_cooldown：24h 内该路由已成功切换，不重复同一动作"
                               "（失败 attempt 不吃这份冷却）")
                out.append(rec)
                continue
            reasons = []
            model = _text(rec.get("model"))
            used = per_key_used.get(key, 0) + (1 if model and l1_per_model.get(model) else 0)
            if used >= per_key_cap:
                reasons.append("per-route daily")
            if global_used >= global_cap:
                reasons.append("global daily")
            if reasons and not continuation and not withdraw:
                rec["action"] = "skip"
                rec["ok"] = False
                rec["requires_human_confirm"] = True
                rec["note"] = "预算拒绝: " + ";".join(reasons)
                rec["budget_reject_reason"] = ";".join(reasons)
                out.append(rec)
                continue
            if reasons and withdraw:
                prior = _text(rec.get("overlay_note"))
                text = "撤回豁免普通尝试预算（{0}；付费账本闸照常）".format(
                    ";".join(reasons))
                rec["overlay_note"] = "{0}；{1}".format(prior, text) if prior else text
            if reasons and continuation:
                rec["overlay_note"] = (
                    "{0}；续租豁免普通尝试预算（{1}；同一目标仅延长有效期窗口）").format(
                        rec.get("overlay_note") or "ordinary_attempt_budget",
                        ";".join(reasons))

        if dry_run:
            rec["action"] = "dry_run"
            rec["note"] = ("dry_run：未调用 switch_fn（预算/冷却已按当日用量核验通过；"
                           "零预算预留）")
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
                           "不进成功冷却/台账")
            rec["requires_human_confirm"] = True
        if kind != "breaker":
            # no_change（changed=false）不是一次变更尝试：不耗普通预算（§3.4）。读回
            # 未通过但 changed 非 False 时写入真的发生了 → 仍计 attempt（否则会无限重试）。
            # 只有**证实成功**的续租（`renewal_of` ∧ applied）才豁免普通尝试预算：它是同一
            # 目标的有效期窗口延长，不是新的换路尝试。首次发布/无历史重发（carried=None）
            # 仍是真实控制尝试 → 照常计一次；**失败/未证实的续租同样计一次**（跨日不变量：
            # 昨天的成功不能给今天的失败永久免账，否则会绕开 `attempt_budget_exhausted`）。
            renewal_exempt = bool(_text(rec.get("renewal_of"))) and bool(rec["applied"])
            if rec["changed"] is not False and not renewal_exempt:
                per_key_used[key] = per_key_used.get(key, 0) + 1
                global_used += 1
            if rec["applied"]:
                applied_state[key] = now_ts
        else:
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

    entry：execute_switches 的结果行（或 revert 建议 dict）——取 before.edits
    （[{path, locator, value}]；revert 建议面亦认 revert.edits）。快照缺失/为空 →
    拒绝（返回 ok=False 行，绝不猜一个目标态写下去）。
    action="revert_switch"（不占自动动作预算）；读回断言由 switch_fn 负责。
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
