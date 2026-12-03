#!/usr/bin/env python3
"""billing_guard — 统一被动账单防护的决策核（证据面 + 决策面 + 已执行台账）。

三件套：
- 证据：`update_verdicts()`（旧 /api/log/self 账单行入口）与 `apply_events()`（契约 §1
  统一事件包 route_event/charge_event/price_observation）只积累证据；纯本地数据，
  **绝不发探针**（无 completion、无控制台 GET、无健康请求）。
- 决策：`gate()` 纯函数（无 IO）；`_transition()` 单条证据→状态提案；L1-L4 阶梯只读
  verdicts + `context` 注入的慢属性（gate 禁 IO）。
- 台账：`record_switch_applied()` 是 `verdicts["switches"]` 的**唯一写者**（只收真实
  apply 且读回通过者）；`migrate_legacy_switches()` 把历史「提案即落账」的假执行按
  journal 事实迁移；`validate_action()` 是动作契约唯一校验器。

价格判据（2026-11-15 重写，根除历史五条误报 breaker 的机制性错误）：
- 旧口径 `settled_micros = 实付/Σprompt`、`ratio_cons = settled/listed_input` 只与
  input-only 锚比较；总扣费含 output/cache 分区 → 诚实渠道被算成「超收 3 倍」。
- 新口径只认**分区齐全**的可比证据（同 token 分区同负载）：
  `C_expected=(uncached*P_in+read*P_read+write5m*P_w5+write1h*P_w1h+output*P_out)/1e12`
  （P 单位 micros/1M），`C_settled` = 独立账单实付；实现复用
  `billing_adapter.price_evidence()`（三栏证据 + 分区守恒 + 档位/币种对齐）。
  `cmp_reqs/cmp_settled_usd/cmp_expected_usd/price_ratio` 是唯一可触发价格不一致的字段；
  `ratio_cons/settled_micros` 降为解释字段（只产 `price_drift` 软信号 + `alert` 观测，
  **绝不**产任何 switch/breaker/rebuild_pool 动作：input-only 比值证明不了同负载超收，
  据此换路或跳闸等于用不可比证据做修复决策）。
- 足量门 reqs_min=20 / spend_min_usd=0.05 + 误差 > max(1%, 1 micro-USD) +
  **两个不同 60min 证据桶**确认（`cmp_drift_frames`）才判 `price_deviation`；帧内单次不判。

身份判据（`passive_identity()`，§2.6）：
- `{requested, served, aliases, mismatch_count, equivalent, unregistered, source}`；
  aliases 只来自 `billing-route-fallback.json` 的 `stations[station].aliases` 与显式 wire
  （`aliases_from_fallback()`/`station_aliases()` 纯函数抽取），**未登记前缀/日期不盲剥**。
- 作用域是 **(station, model)**：runner 传按站表（`station_aliases()`），只认事件所属站的
  登记——A 站登记过别名不等于 B 站的 served 可被证伪。
- 等价只有两条路：大小写无关同字 ∨ 命中**已登记别名**（双向）。
- 该模型**登记过别名**而不等价 → `mismatch_count=1`，累计到 `identity_mismatch_min(3)`
  才提隔离；该模型**没有登记**（含整站无表/订阅站）时未登记 wire 无法证伪 → 只 finding
  （`identity.unregistered` 计数 + `identity_unregistered_served` 告警），**永不累计**。
  判据是「该模型有登记」而非「表非空」——全局表非空不足以证伪一条未登记模型的 served。
- **绝不填 probe_fails**、不沿用「probe 双题 fail」判据；账单 channel 不继承无关联的
  served finding（只认同 station/provider 关联的 route 证据）。
- 别名补齐后旧结论必须能回滚：`replay_identity_evidence()` 按**当前**别名表重算每条
  条目的 `identity`（等价时把「迁移基线及更早」帧的 mismatch 错账归零，并留
  `identity.replay` 审计；基线之后的新证据绝不回写）。解除阻断要四条同时成立：重算
  mismatch=0 ∧ 全窗 `served_mismatch`=0（迁移基线之后的残留不符＝另一条 wire 的真实
  finding）∧ 当前态理由以 `identity` 开头（`_identity_reason()`）∧ 已累计 `clean_frames`
  个**不同的**清洁帧（既有 `frames` 里 `route_reqs>0 ∧ served_mismatch=0` 的 60min 桶，
  帧号严格大于游标 `identity.replay_clean_frame`——同帧重复回放/空 tick/只做别名迁移
  都不推进计数）；价格/unlisted/欠费/额度类阻断**永不**由它解除，`BLOCK_STATES` 语义不变。
  未知 served 只是 finding（`identity.unregistered/unregistered_frame` 原样保留），不自动
  隔离，也不能当清洁证据。

口径与边界：
- 扣费行 50 万 quota/$1（与 a6api_spend_watch.usd_charge 同源）；帧=60min；7d 滚动窗=168 帧。
- 两视图永不相加：`settled_usd/spend_7d` 只来自 charge 证据（账单行/charge_event），
  请求数只来自 route 证据（route_event），`price_observation` 只补价格快照、不增计数。
- 渠道证据容器键带**站身份**（`_channel_key()`）：A6API 的历史规范键就是
  `model:channel`（旧档/消费方/白名单口径不变），其它站一律 `station|model:channel`。
  两个站同模型 + 相同数字 channel 绝不共用一个条目（实付/cmp_*/欠费证据不串账）。
  旧 verdicts 载入时按条目自带 station 一次性归键（`from_json` → `_migrate_channel_keys`），
  无 station 的条目保持旧键，历史帧不丢。
- quotes 按**站作用域**查找（`station|model:channel` → 旧 `model:channel` → 渠道键）；
  缺失=UNLISTED→hold 出池，永不直接 blacklist；无账单证据的 route-only 条目不受
  unlisted 判据影响。
- 模型级判据（价格信号/池耗尽/证据门槛/劣贵地板/支出占比）一律**按站独立**计算，
  绝不把两站数字相加后再判定（`_model_stations()` + 各 `*_entries(station=…)`）。
- 证据分两容器：`verdicts["channels"]`（charge 渠道视图）与 `verdicts["models"]`
  （route 视图，键 `station|model`）。route_event 没有渠道维度，`_event_channel()` 对它
  恒返回 None → 条目按 model 聚合，**绝不造** "model:None"/幻影渠道条目；route 条目也
  **不参与**渠道级联/名单（`integrity_cross_model` 只对 A6API 的 int channel 条目生效，
  provider 级条目永不联锁扩散到同块其它模型）。
- 阶梯聚合 `_agg_reqs()` 按**视图择一**：route 视图优先、charge 单独记；同一请求同时有
  route+charge 证据时请求数仍是 1（不是 2）。
- `gate()` 与 `apply_events()`/`update_verdicts()` 都**原地**改 verdicts（状态机/证据/
  台账）；需要旧快照的调用方必须自己 `copy.deepcopy()`（既有 API 语义，签名不变）。
- peer/floor 只在同帧同批可比样本内计算（禁跨帧外推）；floor 只取**可比较** eff。
- 缓存坍缩（规则 4）保留 hit/peer 判据；v5 实时闸（relay-plugin/cache_breaker.mjs）是
  实时保护唯一算法，本模块不改其闩锁，只做慢层换路与卡片。

L1-L4 阶梯（context 缺省=None 时整段不发射，旧行为不变）：
- L2 role_swap（model 级）：pool_exhausted / price_deviation（可比）。判据按站独立聚合
  （命中站即动作的 station/provider 身份）；`price_drift` 只作 alert/低样本 watch 观测，
  **绝不**产任何 switch/breaker。
  无已登记替代 → `swap_unavailable` 告警（绝不编造 target）。
- L3 station_swap（**站×模型**级）：debt_storm（24h 欠费渠道数）/ supplier_blacklisted
  （7d 出池/隔离渠道数）只回答「哪个站出事」，动作按受影响模型逐条展开——每条只带
  一个模型 + 单 role locator + 同模型等价异站 target（不按裸站批量换所有角色）。
- switch 类动作身份三件套同源取自 `context["targets"][<key>]`：
  `target{provider_id,model}`（models.yml 块名）+ `role_locator`
  （model 级 `modelRoles.<role>`；agent 级 `<role>.agentModelOverrides.<agent>`，
  parent=`<role>`）+ `role`（**绑定名**：agent 面取 agent 名，不继承 parent）；
  动作自身 `provider_id` 由 context 注入的
  station→provider 投影（`station_providers`/`stations`、以及 `model_providers`）落成块名，
  多块站判不出源块就给 None（**绝不**取首个块、绝不把 list `str()` 成 `"['A6API']"`）。
- **绑定真源**：`context["binding_roles"] = {model: [{role,parent,provider,locator}]}`
  由 runner 从当前 env 可写 config 只读投影而来（`billing_switch._iter_bindings`）：
  · 键缺失 = 旧路径（locator 由 target 节点的 role 派生，语义不变）；
  · 键在场（含空表）= **严格路径**：动作的 role/locator **只能**取自该模型的真实绑定
    （同模型 station_swap 允许任意绑定角色；跨模型 role_swap 仍限 `cross_model_roles`
    且过硬 deny），取不到 → 不发 switch，只发 `swap_unavailable`
    （`blocked_by=no_binding_for_model`）。
    绝不再按「角色名 = 模型」猜 locator（`modelRoles.task` 绑定的是 deepseek 时，
    glm 的 station_swap 只会改 oracle-glm/task 面那条真实绑定）。
  · **跨模型硬 deny**（`cross_model_block`）：绑定名以 `oracle-`/`private-code-`/
    `reviewer`/`vision` 开头，或绑定 provider 在 `context["provider_models"]`（models.yml）
    查不到（订阅/未登记）→ 永不产 role_swap，即使被写进 `cross_model_allow`。
  · `private-code-*` 与订阅面连 station_swap 也只提案（`requires_human_confirm=True`）。
- L4 breaker：global（`policy["global_breaker_allow"]` 显式 allowlist，默认禁用）；
  model/station 升级不再看冷却帧，改看 `context["post_switch"][action_id]`：
  `{"buckets": [...], "still_matching": bool}`，**≥2 个不同 60min 桶且仍命中**才升级；
  无新目标流量 → `awaiting_evidence`（不升级、不解封、不发动作）。
- 成功冷却只由 `record_switch_applied()` 建立（24h 防重复成功动作），提案本身不占冷却。
- 可执行作用域（F10）：relay 的 429 seam 只认 station/provider/model，`channel`/`supplier`
  作用域的 switch/breaker 在 `validate_action()` 直接拒绝（否则卡片显示熔断而请求照放）。
"""
from __future__ import annotations

import hashlib
import json

from scripts.libs import billing_adapter

DEFAULT_POLICY = {
    "reqs_min": 20, "spend_min_usd": 0.05,
    "integrity_ratio": 3.0, "identity_ratio": 2.0,
    "downgrade_low": 1.5, "downgrade_high": 3.0, "floor_ratio": 1.3,
    "hit_floor_bps": 5000, "write_ratio": 3.0, "peer_eff_ratio": 1.5,
    "spend_share_alert": 0.20,
    "supplier_blacklist_channels": 2, "supplier_window_days": 7,
    "clean_frames_to_allow": 2, "frame_minutes": 60,
    # L3/L4 阶梯判据（via gate(context=) 注入慢属性；context=None 时不发射）
    "station_debt_channels": 3,    # 同 supplier 24h 内欠费渠道数 → station_swap
    "station_debt_models": 2,      # 被动链等效口径：同站 24h 内欠费模型数（多模型足证）
    "breaker_runway_h": 1.0,       # context.runway_h 低于此值 → global breaker
    "switch_cooldown_frames": None,  # None→24*60/frame_minutes（1 天）成功动作冷却窗
    # 价格证据/身份/升级判据（2026-11-15 契约 §2/§3/§4）
    "price_error_pct": 0.01,        # 误差门：> 1%
    "price_error_usd": 1e-06,       # 误差门：> 1 micro-USD
    "cmp_confirm_frames": 2,        # 两个不同 60min 证据桶才算价格不一致
    "identity_mismatch_min": 3,     # served 不符累计到此数才隔离提案
    "hit_min_samples": 3,           # 缓存命中率至少这么多带 cache 信息的样本才判
    "cross_model_roles": ("task",),  # L3 异模型只允许这些角色的显式 allowlist
    "post_switch_buckets": 2,       # 切换后观察桶数（升级判据）
    "global_breaker_allow": (),     # 空=global 跳闸默认禁用（需显式 allowlist）
}

ACTION_ORDER = ["alert", "rebuild_pool", "disable_channel", "supplier_block",
                "role_swap", "station_swap", "breaker"]

# 动作契约（契约 §4）：可执行 kind（switch/breaker）＋ 记账类 finding（不可执行）
EXECUTABLE_KINDS = ("rebuild_pool", "station_swap", "role_swap", "breaker")
FINDING_KINDS = ("alert", "disable_channel", "supplier_block")
ACTION_KINDS = EXECUTABLE_KINDS + FINDING_KINDS
SWITCH_KINDS = ("role_swap", "station_swap")     # 必须 locator + target
ACTION_SCOPES = ("channel", "supplier", "model", "station", "global")
COST_BASES = ("settled", "estimated", "unknown")
CHANNEL_SCOPES = ("channel", "supplier")         # 只允许 A6API 站内渠道/供货商
A6API_STATION = "a6api"
# 池内证据理由：只能驱动 L1 池沉底/出池，绝不能发布整模型 429。
# relay seam 只带 provider/model，model 级电路会直接杀死所有 Agent 会话。
# honest_expensive 只是相对贵，不是渠道不可信；预算/账户闸另管。
CHANNEL_EVIDENCE_REASONS = frozenset((
    "cache_collapse", "cache_degradation", "cache_breach", "honest_expensive",
))

# 绑定名硬 deny（契约 §3.3 L3，2026-11-15 定案）：**跨模型**动作一律不产，即使有人把名字
# 写进 policy.cross_model_allow 也不放行——Oracle 不换模型、reviewer 不做代码审查换脑、
# vision 不离开订阅视觉通道。判据面是「绑定名」（modelRoles.<name> / agentModelOverrides.<name>），
# **不看父作用域**：`task.agentModelOverrides.oracle-astra` 的名字是 oracle-astra。
CROSS_MODEL_DENY_PREFIXES = ("oracle-", "private-code-", "reviewer", "vision")
# 精确名 deny（不是前缀）：`scout` 是恢复位（侦察子任务），计划明文不跟随跨模型；
# `librarian` 同理（检索面）。用前缀会误伤 scout-* 之外的自由命名，故单列精确集。
CROSS_MODEL_DENY_NAMES = frozenset({"scout", "librarian"})
# 规划面元数据白名单（validate_action 归一**必须**保留，否则 runner 用 checked 替换
# 规划动作时执行面会丢预算/热 overlay 面——实付闸与热 overlay 双双静默失效）：
# - `budget_reservation`：付费放行身份 + 估算（执行器据此 reserve_if_affordable 并审计）；
# - `surface`：执行面（hot_route=热 overlay / template=冷模板 / circuits=本地电路）；
# - `overlay_entries`：热 overlay 条目（**语义**校验归 hot_route.validate_entry +
#   billing_switch；本层只验形状，绝不复制第二套规则）。
# 只保留已知键、逐键验类型：**绝不** dict 全透（透传会把任意字段塞进执行面）。
PLANNED_SURFACES = ("hot_route", "template", "circuits")
RESERVATION_TEXT_FIELDS = ("station_id", "target_station", "provider_id", "model",
                           "record_id", "day", "state", "source", "action_id",
                           "why", "note", "outcome")
RESERVATION_NUM_FIELDS = ("estimated_usd", "total_before_usd", "total_usd",
                          "limit_usd", "warn_usd", "remaining_usd", "reserved_usd",
                          "settled_usd", "unbilled_usd")
RESERVATION_BOOL_FIELDS = ("free", "warn", "duplicate", "canary")
# hot_route.ENTRY_FIELDS 的落盘契约字段（形状面）：必填非空串 8 个 + 3 个可选字段。
OVERLAY_TEXT_FIELDS = ("carrier", "source_model", "role", "target_station",
                       "target_provider", "target_model", "target_wire",
                       "canonical_model")
OVERLAY_OPTIONAL_TEXT_FIELDS = ("reason", "opened_at", "expires_at")

# 仅提案（连**同模型异站**也绝不自动执行）：私有代码面只能走已批准的 owned_by=xiaomi
# 路由，自动改站会跨域/换供应商，必须人工确认（契约 §4.2）。
PROPOSAL_ONLY_PREFIXES = ("private-code-",)
# 订阅/未登记 provider（无 models.yml 条目）的绑定面：不迁付费、不跨模型（契约 §4.2）。
SUBSCRIPTION_DENY_REASON = "unregistered_provider"

# 状态→(Action kind, requires_human_confirm)；supplier_block 恒人工确认（§15.2 disable 前人工确认）
STATE_ACTIONS = {
    "blacklist": ("disable_channel", False),
    "quarantine": ("disable_channel", False),
    "hold": ("rebuild_pool", False),
    "downgrade": ("rebuild_pool", False),
    "watch": ("rebuild_pool", False),
}
# 白名单免疫面（不免降级）。blacklist 只为**旧档兼容**保留：新判据不再产出它
# （价格/身份不一致走 quarantine），但旧 verdicts.json 里的黑名单条目仍须能解封。
BLOCK_STATES = ("blacklist", "quarantine", "hold")
CHANNEL_BLOCK_STATES = ("blacklist", "quarantine")  # 跨模型联锁/供货商记账面

QUOTA_PER_USD = 500_000.0  # 扣费行口径（50 万 quota/$1，与 a6api_spend_watch.usd_charge 同源）
WINDOW_FRAMES = 168  # 7d×24h×(60min/帧) 滚动窗

_PROTOCOL_OPENAI = "openai"
_PROTOCOL_ANTHROPIC = "anthropic"


class ActionInvalid(RuntimeError):
    """动作非法（未知 kind/scope、缺 locator/target、越权 scope、字段类型错）。"""


# ---------------------------------------------------------------- 容器/默认形态

def _evidence_defaults():
    """证据面默认值（解释层 + 可比层 + 身份层）。"""
    return {
        # 解释层（不得触发 blacklist/quarantine）
        "ratio_cons": None, "settled_micros": None, "eff_usd_per_1m": None,
        "credits": 0.0, "price_drift": False,
        # 可比分区证据（唯一可触发价格不一致的字段）
        "cmp_reqs": 0, "cmp_settled_usd": 0.0, "cmp_expected_usd": 0.0,
        "cmp_prompt_tokens": 0, "cmp_uncomparable": 0,
        "price_ratio": None, "cmp_eff_micros": None, "cmp_error_usd": None,
        "cmp_drift_frames": [],
        # 请求/缓存/账本
        "reqs_7d": 0, "charge_reqs": 0, "route_reqs": 0,
        "spend_7d": 0.0, "unlisted": False, "listed_input_micros": None,
        "hit_bps": None, "write_ratio": None, "debt_events": 0, "cache_samples": 0,
        # 被动身份（route 证据专用；账单 channel 不继承无关联的 served finding）
        "served_mismatch": 0,
        "identity": {"requested": None, "served": None, "aliases": [],
                     "mismatch_count": 0, "source": None, "equivalent": None,
                     "unregistered": 0, "unregistered_frame": None},
        # 价格快照（price_observation 只写这里，不增计数）
        "reported_prices": None, "price_source": None,
    }


def _frame_bucket():
    """单帧（60min 桶）累计值。"""
    return {
        "charge_reqs": 0, "route_reqs": 0, "spend_usd": 0.0,
        "prompt": 0, "cache_read": 0, "cache_info": 0, "served_mismatch": 0,
        "cmp_reqs": 0, "cmp_settled_usd": 0.0, "cmp_expected_usd": 0.0,
        "cmp_prompt": 0, "cmp_uncomparable": 0, "cmp_drift": False, "credits": 0.0,
    }


def new_verdicts():
    """全新 verdicts 容器。whitelist 用 set；序列化走 to_json/from_json（set↔list）。

    channels：charge 渠道视图条目（键 `model:channel`，含渠道级联/名单面）。
    models：route 视图条目（键 `station|model`）——没有渠道维度，按 model 聚合，
    不参与渠道级联/名单；请求数/缓存/身份证据只在这里。
    switches：**已执行**动作台账（record_switch_applied 唯一写者），键
    `model:<m>`/`station:<sid>`/`global`，值
    `{action_id, level, applied_at, evidence_cursor, reason, target}`；
    旧档 `{level, last_frame, reason}`（提案即落账的假执行）由
    migrate_legacy_switches() 按 journal 迁移，未迁移前**不构成冷却**。
    legacy_unexecuted：迁移出的未执行旧提案（审计用，不占冷却）。
    price_snapshots：无 channel 的 price_observation 价格快照（按 model）。
    migrations：迁移标记（幂等，`migration:<旧key>:<last_frame>`）。
    """
    return {
        "channels": {}, "models": {}, "suppliers": {},
        "whitelist": {"channels": set(), "suppliers": set()},
        "switches": {}, "legacy_unexecuted": {}, "price_snapshots": {},
        "migrations": [],
        # 事件级幂等标记（与 verdicts 同文件原子写）：崩溃在 verdicts 已写、
        # runner-state 未写之间时，重跑不会把同一事件再计一次（P0 双计修复）。
        "applied_event_ids": {},
    }


def _blank_entry(model, channel, frame=0):
    """条目模板（channels 与 models 两容器共用；channel=None 即 route 视图条目）。

    counted_frame：惯性/清洁帧计数的「已计数帧」（同帧重复 gate 调用必须幂等）；
    identity_signal_frame：最近一次未登记 served 的告警帧（每观测只告警一次）；
    state_reason：进入当前状态的判据理由（`_commit()` 写入；`identity.<reason>` 才有
    资格被别名迁移回放解除，见 `replay_identity_evidence()`）。
    """
    return {
        "model": model, "channel": channel, "supplier": None,
        "station": None, "provider": None,
        "state": "allow", "state_reason": None, "evidence": _evidence_defaults(),
        "since": frame, "clean_frames": 0, "state_path": ["allow"],
        "frames": {}, "pending": None,
        "last_debt_frame": None, "debt_signal_frame": None,
        "counted_frame": None, "identity_signal_frame": None,
    }


def _channel_key(model, channel, station=None):
    """渠道条目主键（证据容器）：站身份 + model + channel。

    A6API 是历史单站账本：`model:channel` **就是**它的规范键——旧 verdicts、白名单、
    消费方（autopilot/route_pin）与既有测试都按这个口径，加前缀只会制造两份历史。
    其它站一律 `station|model:channel`：两个站同模型 + 相同数字 channel 时，旧键会把
    后到账单累计进先到站的条目（实付/cmp_*/欠费证据全串账，价格判据跨站误判）。
    无站归属（旧档/未归一的 price_observation）→ 保持旧键（无站身份就无冲突可解）。
    """
    if station is None or str(station) == A6API_STATION:
        return "{0}:{1}".format(model, channel)
    return "{0}|{1}:{2}".format(station, model, channel)


def _entry(verdicts, model, channel, frame=0, station=None):
    """get-or-create channels[_channel_key(model, channel, station)] 模板条目。

    `station` 参与键构造（站身份隔离），同时落到条目字段；缺省（旧调用/手造 verdicts）
    走 A6API 历史键 `model:channel`，行为与旧版一致。
    """
    key = _channel_key(model, channel, station)
    e = verdicts.setdefault("channels", {}).get(key)
    if e is None:
        e = _blank_entry(model, channel, frame)
        e["station"] = station
        verdicts["channels"][key] = e
    return e


def _route_key(station, model):
    """route 视图条目键：`station|model`（同模型跨站不混——站归属是 L3/债务判据的身份）。"""
    return "{0}|{1}".format(station or "unknown", model)


def _route_entry(verdicts, model, station, frame=0):
    """get-or-create models[f"{station}|{model}"]：route 证据按 model 聚合的条目。"""
    store = verdicts.setdefault("models", {})
    key = _route_key(station, model)
    e = store.get(key)
    if e is None:
        e = _blank_entry(model, None, frame)
        e["station"] = station
        store[key] = e
    return e


def _all_entries(verdicts):
    """渠道视图 + route 视图条目（证据重算/阶梯聚合的遍历面）。"""
    out = list((verdicts.get("channels") or {}).values())
    out.extend((verdicts.get("models") or {}).values())
    return out


def _entry_station(e):
    """条目站身份：station 优先，回退 supplier（旧账单行口径），缺省 a6api（历史单站）。"""
    return (_text((e or {}).get("station")) or _text((e or {}).get("supplier"))
            or A6API_STATION)


def _entry_in_station(e, station):
    """条目是否属于给定站（station=None 表示不筛：旧调用面/全站聚合）。"""
    return station is None or str(_entry_station(e)) == str(station)


def _station_of_key(key):
    """渠道键 → (station, model, channel)；旧键 `model:channel` 的站是 None（a6api 口径）。"""
    text = str(key or "")
    if "|" in text:
        station, _, rest = text.partition("|")
        model, _, channel = rest.partition(":")
        return station or None, model, channel
    model, _, channel = text.partition(":")
    return None, model, channel


def _supplier_entry(verdicts, sid):
    s = verdicts.setdefault("suppliers", {}).get(sid)
    if s is None:
        s = {"supplier": sid, "state": "allow", "blacklist_events": {}, "state_path": ["allow"]}
        verdicts.setdefault("suppliers", {})[sid] = s
    return s


def _policy(policy=None):
    p = dict(DEFAULT_POLICY)
    if policy:
        p.update(policy)
    # 冷却窗默认按帧长推：1 天 = 24*60/frame_minutes 帧（显式传入优先）
    if p.get("switch_cooldown_frames") is None:
        p["switch_cooldown_frames"] = int(24 * 60 / max(int(p["frame_minutes"]), 1))
    return p


# ---------------------------------------------------------------- 小工具

def _text(value):
    """去空白字符串；None/空串 → None（未知不写成 ""）。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _int_like(value):
    """int 或数字字符串 → int；其它 → None（channel id 归一用）。"""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("+-").isdigit():
        return int(value.strip())
    return None


def _to_num(v):
    if isinstance(v, bool):
        return 0
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, str):
        try:
            return float(v)
        except ValueError:
            return None
    return None


def _row_get(row, *names, default=None):
    for n in names:
        if n in row and row[n] is not None:
            return row[n]
    return default


def _other_dict(row):
    """row['other'] 容错：json str 或 dict 均可。"""
    other = row.get("other")
    if isinstance(other, dict):
        return other
    if isinstance(other, str):
        try:
            parsed = json.loads(other)
        except (ValueError, TypeError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _cache_read_tokens(row, other):
    for src in (other, row):
        for key in ("cache_read_tokens", "cached_tokens", "cache_tokens", "prompt_cache_hit_tokens"):
            if key in src and src[key] is not None:
                return src[key]
    return None


def _is_debt_event(row):
    """402/欠费事件行：flags 在 row.content 或 type==5。"""
    if row.get("type") == 5:
        return True
    content = row.get("content")
    if isinstance(content, str):
        low = content.lower()
        return "402" in content or "debt" in low or "insufficient" in low
    return False


def _quote_for(quotes, model, channel, station=None):
    """报价查找（**站作用域**）：站内 `station|model:channel` / `station|channel` 优先。

    旧键（`model:channel` / 裸渠道键 / int 渠道键）只属于 A6API 的历史单站命名空间：
    只在 station 缺省或就是 a6api 时才回落到它们。**非 A6API 站绝不借用 A6API 的
    渠道价**——两站同模型同数字 channel 价格不同时，借用会把别站价格当成自己的应计
    锚（要么冤判超收，要么用高价宽恕）。
    """
    keys = []
    if station is not None:
        keys.extend(["{0}|{1}:{2}".format(station, model, channel),
                     "{0}|{1}".format(station, channel)])
    if station is None or str(station) == A6API_STATION:
        keys.extend([f"{model}:{channel}", channel, str(channel)])
    for key in keys:
        try:
            if key in quotes:
                return quotes[key]
        except TypeError:
            continue
    if station is not None and str(station) != A6API_STATION:
        return None
    try:
        ich = int(channel)
        if ich in quotes:
            return quotes[ich]
    except (TypeError, ValueError):
        pass
    return None


def _quote_namespace_covers(quotes, station):
    """该站的报价快照是否在场：A6API/无站 = 历史命名空间（裸渠道键），其它站必须有
    `station|…` 前缀键。缺站内快照 → 价格=unknown（§7.5），**绝不**按「没这个渠道」
    判 unlisted 出池。"""
    if station is None or str(station) == A6API_STATION:
        return True
    prefix = "{0}|".format(station)
    return any(str(key).startswith(prefix) for key in (quotes or {}))


def _has_price_fields(mapping):
    return isinstance(mapping, dict) and any(
        mapping.get(field) is not None for field in billing_adapter.PRICE_FIELDS)


def _has_price_source(quotes, contract):
    """是否存在本地价目来源（空/None 皆视为 unknown，不是「全部未挂牌」）。"""
    if isinstance(quotes, dict) and quotes:
        return True
    if not isinstance(contract, dict):
        return False
    return bool(contract) and (
        _has_price_fields(contract) or isinstance(contract.get("models"), dict))


def _prices_for(quotes, contract, model, channel, station=None):
    """本地有效价目：quotes（站/渠道键）优先，其次 contract（flat 或 {models:{…}}）。

    contract 的 `models` 允许 `station|model` 精确键：先试 `station|model`（站内价目），再试
    `model`（全局价目）——两站同名模型价格不同时绝不互相顶替。
    """
    if quotes is not None:
        q = _quote_for(quotes, model, channel, station)
        if isinstance(q, dict):
            return q
    if not isinstance(contract, dict):
        return None
    by_model = contract.get("models")
    if isinstance(by_model, dict):
        for key in (["{0}|{1}".format(station, model)] if station is not None else []) + [model]:
            found = by_model.get(key)
            if isinstance(found, dict):
                return found
        return None
    return contract if _has_price_fields(contract) else None


def _total_input(usage, protocol):
    """总输入 token（hit_bps 分母口径）：anthropic 另计 cache 分区，openai 已含。"""
    prompt = int(_to_num(usage.get("prompt")) or 0)
    if protocol == _PROTOCOL_ANTHROPIC:
        for key in ("cache_read", "cache_write", "cache_write_1h"):
            prompt += int(_to_num(usage.get(key)) or 0)
    return prompt


def _usage_complete(usage, protocol):
    """可比性的前提：**被计价分区必须有真实计数**（缺失=unknown，禁当 0）。

    - prompt/completion 缺失 → 不可比（output 当 0 会低估应计、放大比值＝历史误报源）。
    - anthropic 分区独立计价：cache_read 缺失会把总输入算小（同样放大比值）→ 不可比。
    - openai/gemini 的总输入已含 cache 分区：cache 缺失只会把 uncached 算大（应计偏高、
      比值偏小）＝fail-safe，允许缺省。
    """
    if _to_num(usage.get("prompt")) is None or _to_num(usage.get("completion")) is None:
        return False
    if protocol == _PROTOCOL_ANTHROPIC and _to_num(usage.get("cache_read")) is None:
        return False
    return True


# ---------------------------------------------------------------- 价格证据

def _price_evidence(event, prices):
    """单次请求的价格三栏证据（委托 billing_adapter.price_evidence，契约 §3）。"""
    return billing_adapter.price_evidence(event, prices)


def _cmp_drift(settled_usd, expected_usd, policy):
    """帧内可比证据是否已构成「价格不一致」量级（比值 + 误差双门）。"""
    if expected_usd <= 0:
        return False
    ratio = settled_usd / expected_usd
    if ratio <= policy["integrity_ratio"]:
        return False
    return (settled_usd - expected_usd) > max(
        policy["price_error_pct"] * expected_usd, policy["price_error_usd"])


def _accumulate_comparable(fb, settled_usd, expected_usd, prompt_tokens, policy):
    """可比样本累计（分区齐全才进来）；过门即在帧上标 drift 桶。"""
    fb["cmp_reqs"] += 1
    fb["cmp_settled_usd"] += float(settled_usd)
    fb["cmp_expected_usd"] += float(expected_usd)
    fb["cmp_prompt"] += int(prompt_tokens or 0)
    # 不在入账时定格 drift：桶内累计比值可能被后续正常请求稀释，判定统一在 _recompute。


def _charge_row_usage(row, other):
    """账单行 → 契约 §1 usage 形态（面板口径：prompt_tokens 已含 cache 分区）。"""
    return {
        "prompt": _to_num(_row_get(row, "prompt_tokens", default=None)),
        "completion": _to_num(_row_get(row, "completion_tokens", default=None)),
        "cache_read": _to_num(_cache_read_tokens(row, other)),
        "cache_write": _to_num(_row_get(other, "cache_write_tokens", default=None)),
        "cache_write_1h": _to_num(_row_get(other, "cache_write_1h_tokens", default=None)),
    }


def _charge_row_evidence(row, other, settled_usd, prices):
    """账单行 → 价格三栏证据（reported=账单 marketplace_price_*，expected=本地价目）。"""
    reported = {field: None for field in billing_adapter.PRICE_FIELDS}
    # 只读 adapter 白名单里**已实证**的账单价键（其余三项站方未暴露，猜读即假价）
    for field, bill_key in billing_adapter.BILL_PRICE_KEYS.items():
        reported[field] = _to_num(other.get(bill_key))
    event = {
        "source": "charge_event",
        "usage": _charge_row_usage(row, other),
        "reported_prices": reported if any(v is not None for v in reported.values()) else None,
        "settled_usd": settled_usd,
        "evidence_ref": {"usage_protocol": _PROTOCOL_OPENAI},
    }
    return _price_evidence(event, prices)


# ---------------------------------------------------------------- 身份证据

def aliases_from_fallback(doc, station_id=None):
    """从 billing-route-fallback.json（已加载 dict）抽已登记别名 → {model: set(小写)。

    只认 `stations[*].aliases`（请求 model → 明确 wire 别名）与显式 `wire`/`wires`
    列表；未登记前缀/日期一律不派生（不盲剥）。纯函数：文件 IO 归 runner。
    """
    out = {}
    stations = (doc or {}).get("stations") or {}
    if not isinstance(stations, dict):
        return out
    if station_id is not None:
        stations = {station_id: stations.get(station_id)}
    for _sid, st in stations.items():
        if not isinstance(st, dict):
            continue
        aliases = st.get("aliases") or {}
        if isinstance(aliases, dict):
            for model, wires in aliases.items():
                if isinstance(wires, str):
                    wires = [wires]
                if not isinstance(wires, (list, tuple, set, frozenset)):
                    continue
                bucket = out.setdefault(str(model), set())
                for wire in wires:
                    token = _text(wire)
                    if token:
                        bucket.add(token.lower())
        else:
            for model in (aliases if isinstance(aliases, (list, tuple)) else []):
                token = _text(model)
                if token:
                    out.setdefault(token, set()).add(token.lower())
        for key in ("wire", "wires"):
            wires = st.get(key)
            if isinstance(wires, str):
                wires = [wires]
            if not isinstance(wires, (list, tuple, set, frozenset)):
                continue
            for wire in wires:
                token = _text(wire)
                if token:
                    out.setdefault(token, set()).add(token.lower())
    return out


def station_aliases(doc):
    """回退表 → **按站作用域**的别名表 `{station_id: {model: set(小写 wire)}}`。

    runner 生产面用这张表喂 `apply_events(aliases=…)`：身份判据的作用域是
    **(station, model)**，A 站登记的 wire 不能拿去证伪 B 站的 served。缺站/坏形状
    一律跳过（不猜别名）。
    """
    out = {}
    stations = (doc or {}).get("stations") or {}
    if not isinstance(stations, dict):
        return out
    for sid in stations:
        table = aliases_from_fallback(doc, sid)
        if table:
            out[str(sid).lower()] = table
    return out


def _scoped_aliases(aliases, station_id):
    """别名参数归一：扁平表原样返回；按站表只取该站那一张（缺站 → 空表）。

    两种形态由值类型区分（按站表的值是 dict，扁平表的值是 str/list）：
    - 扁平 `{model: [wire,…]}`：旧调用面/单站调用，语义不变；
    - 按站 `{station_id: {model: [wire,…]}}`：**绝不跨站回退**——该站没登记别名就等于
      没有注册表（served 无法证伪 → 只 finding，不累计、不指控）。
    """
    if not isinstance(aliases, dict) or not aliases:
        return aliases if isinstance(aliases, dict) else {}
    nested = all(isinstance(v, dict) for v in aliases.values())
    if not nested:
        return aliases
    table = aliases.get(str(station_id).lower()) if station_id else None
    return table if isinstance(table, dict) else {}


def passive_identity(event, *, aliases=None, station_id=None):
    """被动身份证据（§2.6）：requested/served/aliases/mismatch_count/equivalent/source。

    等价只有两条路：大小写无关同字 ∨ 命中**已登记别名**（requested→served 或反向都算）；
    未登记前缀/日期不盲剥。没有 served 就是 unknown：不猜、不判、不计数。
    别名作用域是 **(station, model)**：`aliases` 可以是扁平表（旧调用面/单站）或按站表
    `{station_id: {model: [wire]}}`（runner 生产面）——后者只认事件所属站的登记，
    绝不拿别站的表去证伪本站 served。
    **未登记 wire 的处理分两档**（判据是「该模型登记过别名」而非「表非空」）：
    - 该模型有已登记别名（`names` 非空）→ 该 served 可被证伪 → `mismatch_count=1`（累计）；
    - 该模型没有登记 → 既不能证等价也不能证不符 → `mismatch_count=0` + `unregistered=True`
      （调用方只发 finding，永不计入累计 —— 不盲剥即不指控）。
    绝不发探针——本函数只读事件里已经存在的 served 字段。
    """
    route = event.get("route") if isinstance(event, dict) else None
    route = route if isinstance(route, dict) else {}
    model = _text(event.get("model")) if isinstance(event, dict) else None
    requested = _text(route.get("requested")) or model
    served = _text(route.get("served"))
    station = (_text(station_id)
               or _text(event.get("station_id") if isinstance(event, dict) else None)
               or _text(event.get("provider_id") if isinstance(event, dict) else None))
    aliases = _scoped_aliases(aliases, station)
    reg = {}
    if isinstance(aliases, dict):
        for model_key, values in aliases.items():
            if isinstance(values, str):
                values = [values]
            if isinstance(values, (list, tuple, set, frozenset)):
                reg[str(model_key).lower()] = {str(v).lower() for v in values if _text(v)}
    elif isinstance(aliases, (list, tuple, set, frozenset)):
        reg["*"] = {str(v).lower() for v in aliases if _text(v)}
    names = set(reg.get((requested or "").lower(), set())) | set(reg.get("*", set()))
    equivalent = None
    mismatch = 0
    if served is not None and requested is not None:
        same = served.lower() == requested.lower() or served.lower() in names
        back = requested.lower() in reg.get(served.lower(), set())
        if same or back:
            equivalent = True
        elif names:
            equivalent = False        # 该模型登记过别名 → 可证不等价
            mismatch = 1
        # 该模型没有登记别名 → 不可判定（equivalent=None，只 finding 不累计）
    unregistered = served is not None and equivalent is not True
    source = "route_event" if (route or (isinstance(event, dict)
                                        and event.get("source") == "route_event")) else None
    return {"requested": requested, "served": served, "aliases": sorted(names),
            "mismatch_count": mismatch, "equivalent": equivalent,
            "unregistered": bool(unregistered), "source": source}


def _identity_applies(e, event):
    """served 证据只归同 station/provider 的条目（不同源不互相继承 finding）。"""
    station = _text(event.get("station_id")) if isinstance(event, dict) else None
    provider = _text(event.get("provider_id")) if isinstance(event, dict) else None
    if station and e.get("station") and station != e.get("station"):
        return False
    if provider and e.get("provider") and provider != e.get("provider"):
        return False
    return True


def _identity_reason(e, policy):
    """条目当前阻断态的**身份归属**（返回身份理由串；非身份/归属不明 → None）。

    `state_reason` 由 `_commit()` 写在条目上（新档唯一真源）：只要它不是 `identity…` 开头就
    一律不归身份判据（`price_deviation*`/`integrity_cross_model`/`unlisted_no_quote`
    全部原样返回 None）。
    旧档没有 `state_reason`：只在「身份累计是唯一可能命中的阻断判据」时才按身份归属回推
    ——价格偏离、unlisted+账单、欠费任一在域内命中都判**归属不明**（宁可不剥，绝不误剥）。
    """
    reason = _text((e or {}).get("state_reason"))
    if reason:
        return reason if reason.startswith("identity") else None
    ev = (e or {}).get("evidence") or {}
    mismatch = int(ev.get("served_mismatch") or 0)
    if mismatch < int(policy["identity_mismatch_min"]):
        return None
    ratio = ev.get("price_ratio")
    if ratio is not None and ratio > policy["integrity_ratio"]:
        return None
    if len(ev.get("cmp_drift_frames") or []) >= int(policy["cmp_confirm_frames"]):
        return None
    if bool(ev.get("unlisted")) and int(ev.get("charge_reqs") or 0) > 0:
        return None
    if int(ev.get("debt_events") or 0) > 0:
        return None
    if int(ev.get("route_price_guard") or 0) > 0:
        return None
    return "identity_mismatch_{0}".format(mismatch)


def _replay_clock(e, now=None):
    """回放时间戳：显式 `now`（与 gate 同口径的帧号）优先，否则取该条目最新证据桶。"""
    stamp = _to_num(now)
    if stamp is not None:
        return int(stamp)
    frames = (e or {}).get("frames") or {}
    if frames:
        return int(max(int(f) for f in frames))
    return int(_to_num((e or {}).get("since")) or 0)


def _frame_ids(e):
    """条目既有证据桶的帧号（升序去重；坏键跳过）。

    只读既有 `frames`（证据唯一账本），不建第二套帧账。
    """
    out = []
    for raw in (e.get("frames") or {}):
        try:
            out.append(int(raw))
        except (TypeError, ValueError):
            continue
    return sorted(set(out))


def _reset_replay_clean(e, ident):
    """清洁帧计数归零，游标推到「当前最新帧」：旧帧不能事后被算成清洁证据。

    `identity.replay_clean_frame` 是**已记账**的最新清洁帧；`identity.replay_clean_frames`
    是自上次重置以来的不同清洁帧数。两者都持久化在条目里（不是模块全局），同帧重复
    回放、空 tick、只迁移旧账都不会推进它。
    """
    ids = _frame_ids(e)
    ident["replay_clean_frames"] = 0
    ident["replay_clean_frame"] = max(ids) if ids else None


_MAX_FRAME_WIRES = 16


def _frame_int(raw):
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _record_frame_wire(fb, served):
    """决议 A6 ③：在帧桶记录有界 served wire 样本（去重、上限 _MAX_FRAME_WIRES）。"""
    token = _text(served)
    if not token:
        return
    wires = fb.get("wires")
    if not isinstance(wires, list):
        wires = fb["wires"] = []
    if token not in wires and len(wires) < _MAX_FRAME_WIRES:
        wires.append(token)


def _replay_clean_evidence_frames(e, ident, baseline=None):
    """帧级清洁证据（计划 §4.1）：只认「有真实 route 观测 ∧ 该帧没有任何身份不符」的 60min 桶。

    判据全部取既有 `frames` 桶字段，不新增帧账：
    - `route_reqs > 0`：该帧有真实 route 证据（charge-only 帧不推进身份清洁）；
    - `served_mismatch == 0`：该帧没有可证伪的 identity 不符；
    - 帧号**严格大于**游标（`replay_clean_frame`）与迁移基线（`replay_baseline`）：
      同一帧重复回放不重复计，别名迁移本身也不能把「别名表缺项时期」的旧帧算成清洁帧；
    - 帧号必须**大于** `identity.unregistered_frame`：那里（及更早）有无法证伪的 served
      观测（unknown wire 只是 finding，不是清洁证据；它的帧永远不推进计数）。
    返回按帧号升序的清单（调用方只数**不同**帧）。
    """
    floor = None
    for cand in (baseline, ident.get("replay_clean_frame")):
        val = _to_num(cand)
        if val is not None and (floor is None or int(val) > floor):
            floor = int(val)
    unreg = _to_num(ident.get("unregistered_frame"))
    out = []
    for raw, bucket in (e.get("frames") or {}).items():
        if not isinstance(bucket, dict):
            continue
        try:
            fid = int(raw)
        except (TypeError, ValueError):
            continue
        if floor is not None and fid <= floor:
            continue
        if unreg is not None and fid <= int(unreg):
            continue
        if int(_to_num(bucket.get("route_reqs")) or 0) <= 0:
            continue
        if int(_to_num(bucket.get("served_mismatch")) or 0) != 0:
            continue
        out.append(fid)
    return sorted(set(out))


def replay_identity_evidence(verdicts, aliases, *, station_id=None, clean_frames=2, now=None):
    """别名迁移回放：按**当前**别名表重算身份证据，两帧清洁证据后才解除身份阻断。

    真实事故面（计划 §4.1）：某个 wire 名先被观测成「未登记/不符」→ mismatch 累计到阈值
    把路由推成 quarantine；之后把该 wire 补登记进 `stations[].aliases`，账本里的旧累计与
    旧隔离态**不会自己回滚**（`_recompute()` 只会继续从帧级 `served_mismatch` 相加）。
    本函数是这次迁移的唯一入口，也是唯一会解除身份阻断的地方：

    - 遍历 `channels` + `models` 两容器条目；只有同时带 `identity.requested` 与
      `identity.served` 的条目参与（没有 served 观测＝没有身份证据，不猜、不建条目）。
      `station_id` 给定时只重放该站的条目（显式作用域；别名表的作用域仍按条目站取）。
    - 用当前别名表重跑 `passive_identity()`（作用域仍是 (station, model)：按站表只认本站
      登记），覆盖 `identity.mismatch_count/equivalent/source`。重算**等价**时只把
      **迁移基线及更早**帧的 `served_mismatch` 归零（旧累计是别名表缺项造成的错账；
      留着它下一次 `_recompute()` 会立刻把 quarantine 推回来），基线之后的新证据绝不
      回写——别名再变、或另一条未登记 wire 再出现，都不能洗白旧结论。
      帧级清零不可按 served 拆分，故 `identity.replay.mismatch_before` 留档原始计数。
    - 每次通过都写 `identity.replay = {at, mismatch_before, mismatch_after,
      residual_mismatch, alias_registered}`；`mismatch_before` 只记**首次**迁移前的值，
      重复回放不覆盖审计。
    - 解除阻断四条全满足才做：重算 mismatch=0 ∧ 全窗 `evidence.served_mismatch=0`
      （迁移基线之后仍有真实不符＝另一条 wire 的 finding，绝不解除）∧ 当前阻断理由以
      `identity` 开头（`_identity_reason()`）∧ 已累计 `clean_frames` 个**不同的**清洁帧。
      清洁帧＝既有 `frames` 里 `route_reqs>0 ∧ served_mismatch=0` 的 60min 桶，且帧号
      严格大于游标 `identity.replay_clean_frame`：同一帧重复回放、空 tick（没有新事件）、
      只做别名迁移本身都**不**推进计数（游标与计数持久化在条目里，不是模块全局）。
      价格/unlisted/欠费/额度类阻断**永不被本函数解除**；`BLOCK_STATES` 语义、
      `blacklist`/`supplier` 记账面不变（解封时同步摘掉该条目的 supplier 记账，与
      `_unseal()` 同口径）。
    - 未知 served 只是 finding：`identity.unregistered/unregistered_frame` 原样保留
      （本函数不清零），其所在帧也不算清洁帧；它既不会自动隔离，也不能当清洁证据。
    - 幂等：同一别名表重复调用不重复计数、不重复解除（清完状态已是 allow，
      `mismatch_before` 保留首次值）。

    返回 `{"replayed": n, "cleared": m, "still_mismatch": k, "migrated": j, "advanced": a}`：
    参与重算的条目数 / 本轮解除的身份阻断数 / 仍有身份不符（含迁移基线之后的残留）的
    条目数 / 本轮**首次**把旧累计 mismatch 归零的条目数 / 本轮推进了清洁帧计数的条目数
    （不可判定（该模型没登记别名）三面都不计）。`migrated` 让调用方只对「别名补齐真的
    改判了旧结论」发 finding：每 tick 都会重算，恒发就是永久噪声。
    """
    pol = _policy(None)
    need = max(int(clean_frames or 1), 1)
    replayed = cleared = still = migrated = advanced = 0
    for e in _all_entries(verdicts):
        ev = e.get("evidence") if isinstance(e.get("evidence"), dict) else {}
        ident = ev.get("identity") if isinstance(ev.get("identity"), dict) else {}
        requested = _text(ident.get("requested"))
        served = _text(ident.get("served"))
        if not requested or not served:
            continue
        if station_id is not None and not _entry_in_station(e, station_id):
            continue      # 显式站作用域：别的站的条目不在本次迁移面
        replayed += 1
        # 归属判定必须在清零**之前**：旧档没有 state_reason 时只能按当前证据回推身份态，
        # 清零后 mismatch 归零会让回推永远判成「非身份」（迁移死锁）。
        reason = _identity_reason(e, pol)
        fresh = passive_identity({"source": "route_event",
                                  "route": {"requested": requested, "served": served}},
                                 aliases=aliases, station_id=_entry_station(e))
        after = int(fresh.get("mismatch_count") or 0)
        agg = int(_to_num(ev.get("served_mismatch")) or 0)   # 全窗累计（清零前）
        prior = ident.get("replay") if isinstance(ident.get("replay"), dict) else {}
        prior_zeroed = (int(_to_num(prior.get("mismatch_before")) or 0) > 0
                        and int(_to_num(prior.get("mismatch_after")) or 0) == 0)
        before = _to_num(prior.get("mismatch_before"))
        if before is None:
            before = _to_num(ident.get("mismatch_count"))
        at = _replay_clock(e, now)
        ident["mismatch_count"] = after
        if fresh.get("equivalent") is not None:
            ident["equivalent"] = bool(fresh["equivalent"])
        if fresh.get("source"):
            ident["source"] = fresh["source"]
        ev["identity"] = ident
        if after > 0 or fresh.get("equivalent") is not True:
            # 仍不符（最新 served 就能证伪）/ 不可判定（该模型没登记别名）：
            # 结论不变、不清洁、不解除、也不新增证据；游标推到当前最新帧。
            if after > 0:
                still += 1
            _reset_replay_clean(e, ident)
            ident["replay"] = {
                "at": at, "mismatch_before": int(before or 0),
                "mismatch_after": after, "residual_mismatch": agg,
                "alias_registered": False,
            }
            continue
        # 等价 → 迁移「别名表缺项」时期的错账：只动**迁移基线及更早**的帧
        if "replay_baseline" not in ident:
            ids = _frame_ids(e)
            ident["replay_baseline"] = max(ids) if ids else None
        baseline = _to_num(ident.get("replay_baseline"))
        for raw in list((e.get("frames") or {}).keys()):
            bucket = (e.get("frames") or {}).get(raw)
            if not isinstance(bucket, dict):
                continue
            try:
                fid = int(raw)
            except (TypeError, ValueError):
                continue
            if baseline is not None and fid > int(baseline):
                continue      # 基线之后的新证据绝不回写（别名再变也不洗白旧结论）
            bucket["served_mismatch"] = 0
        healed_through = _to_num(ident.get("healed_through_frame"))
        residual = sum(int(_to_num(fb.get("served_mismatch")) or 0)
                       for raw_k, fb in (e.get("frames") or {}).items()
                       if isinstance(fb, dict)
                       and (healed_through is None or _frame_int(raw_k) is None or _frame_int(raw_k) > int(healed_through)))
        if residual > 0:
            # 决议 A6 自愈（2026-11-27 会诊）：迁移基线之后的残留帧**逐字锚重判**——
            # 帧内所有 served 观测都等于当前 requested（或已人工确认的别名 wire）时，
            # 该帧在任何别名表下等价（不依赖别名登记 → 无洗白面：若平台真 serve 别的
            # wire，观测里一定出现别的值，不清零）；无可重判样本（wires 缺失）保留。
            confirmed = {str(c.get("wire")).lower() for c in
                         (ident.get("confirmations") if isinstance(
                             ident.get("confirmations"), list) else [])
                         if isinstance(c, dict) and c.get("wire")}
            anchor = {requested.lower()} | confirmed
            for raw, bucket in (e.get("frames") or {}).items():
                if not isinstance(bucket, dict):
                    continue
                fid = _frame_int(raw)
                if fid is None:
                    continue
                if baseline is not None and fid <= int(baseline):
                    continue      # 基线及更早已在上面清零
                if healed_through is not None and fid <= int(healed_through):
                    continue
                if int(_to_num(bucket.get("served_mismatch")) or 0) == 0:
                    continue
                wires = bucket.get("wires")
                if not isinstance(wires, list) or not wires:
                    continue
                if {str(w).lower() for w in wires} <= anchor:
                    bucket["served_mismatch"] = 0
            residual = sum(int(_to_num(fb.get("served_mismatch")) or 0)
                           for raw_k, fb in (e.get("frames") or {}).items()
                           if isinstance(fb, dict)
                           and (healed_through is None or _frame_int(raw_k) is None or _frame_int(raw_k) > int(healed_through)))
        # 决议 A6 ① 净尾自愈（2026-11-27 会诊共识）：仅对缺失 `wires` 样本的历史遗留帧
        # （A6 之前的旧账本）生效——若任一未清残留帧显式记录了未确认的他 wire（如 `zz/other-wire`），
        # 属已证他 wire 真 finding，必须走 `--confirm-alias-change` 人工门，绝不被后续干净帧洗白；
        # 仅当全部残留帧均无 `wires`（不可按逐字锚重判的历史账）且其后已有连续 N 个干净路由帧，
        # 才推进 healed_through_frame 解锁（历史帧原样不可变，新 mismatch 立即重置窗口，非身份 block 不解锁）。
        healed_now = False
        if residual > 0 and reason is not None:
            mm_items = [
                (fid, fb) for raw_k, fb in (e.get("frames") or {}).items()
                if isinstance(fb, dict)
                and (fid := _frame_int(raw_k)) is not None
                and (healed_through is None or fid > int(healed_through))
                and int(_to_num(fb.get("served_mismatch")) or 0) > 0
            ]
            has_foreign_wire = any(
                isinstance(fb.get("wires"), list) and bool(fb.get("wires"))
                for _, fb in mm_items
            )
            if mm_items and not has_foreign_wire:
                latest_mm = max(fid for fid, _ in mm_items)
                unreg = _to_num(ident.get("unregistered_frame"))
                tail_clean = sorted({
                    fid for raw_k, fb in (e.get("frames") or {}).items()
                    if isinstance(fb, dict)
                    and (fid := _frame_int(raw_k)) is not None
                    and fid > latest_mm
                    and (unreg is None or fid > int(unreg))
                    and int(_to_num(fb.get("route_reqs")) or 0) > 0
                    and int(_to_num(fb.get("served_mismatch")) or 0) == 0
                })
                if len(tail_clean) >= need:
                    ident["healed_through_frame"] = latest_mm
                    ident["replay_clean_frame"] = tail_clean[-1]
                    ident["replay_clean_frames"] = len(tail_clean)
                    residual = 0
                    healed_now = True
                    advanced += 1
        ev["served_mismatch"] = residual
        if (agg > 0 or int(before or 0) > 0) and not prior_zeroed:
            migrated += 1   # 首次把该条目的旧累计 mismatch 归零（重复回放不重复计）
        ident["replay"] = {
            "at": at, "mismatch_before": int(before or 0), "mismatch_after": after,
            "residual_mismatch": residual, "alias_registered": True,
        }
        if residual > 0:
            # 迁移基线之后仍有真实不符（另一条 wire 的 finding）：不是清洁证据，绝不解除
            still += 1
            _reset_replay_clean(e, ident)
            continue
        if not healed_now:
            clean = _replay_clean_evidence_frames(e, ident, baseline)
            total = int(_to_num(ident.get("replay_clean_frames")) or 0)
            if clean:
                ident["replay_clean_frame"] = clean[-1]
                total += len(clean)
                advanced += 1
            ident["replay_clean_frames"] = total
        else:
            total = int(_to_num(ident.get("replay_clean_frames")) or 0)
        state = str(e.get("state") or "allow")
        if state not in CHANNEL_BLOCK_STATES or total < need:
            continue
        if reason is None:
            continue      # 归属不明/非身份判据：本函数没有资格解除
        release_reason = "identity_replay_clean_tail" if healed_now else "identity_replay_alias_registered"
        _commit(e, "allow", at, release_reason)
        sid = e.get("supplier")
        sup = (verdicts.get("suppliers") or {}).get(sid) if sid is not None else None
        if isinstance(sup, dict):
            (sup.get("blacklist_events") or {}).pop(
                "{0}:{1}".format(e.get("model"), e.get("channel")), None)
        cleared += 1
    return {"replayed": replayed, "cleared": cleared, "still_mismatch": still,
            "migrated": migrated, "advanced": advanced}


# ---------------------------------------------------------------- 证据累积（旧账单行入口）

def update_verdicts(rows, verdicts, frame, quotes=None, contract=None):
    """账本行（/api/log/self 形态）增量更新证据；只计 type==2。

    quotes[channel_id] = 价格字典（或 "model:channel" 精确键）；缺失=UNLISTED。
    contract = 本地有效价目（flat 或 {"models": {model: prices}}，缺省时用 quotes）。
    规则：
    - 实付/请求数只来自账单行（charge 视图）；ratio_cons/settled_micros 只是解释字段。
    - 分区齐全（input/output/cache_read/cache_write/cache_write_1h 覆盖实际用量）且
      价格/币种/档位对齐 → 计入 cmp_* 可比证据；否则只计 cmp_uncomparable（unknown）。
    - supplier 取 row['other']['marketplace_supplier_id']（json str 或 dict 均容错）。
    - 身份：本入口没有别名注册表 → 账单行 `served_model` 只是「无法证伪的观测」，
      **不累计** mismatch（不盲剥即不指控）；真正的身份判据只认
      `apply_events(aliases=…)` 的 route 证据（§2.6）。
    - 样本门未达（reqs<reqs_min 或 spend<spend_min）→ 只积累；命中异常信号由 gate
      单帧进 watch（§15.1 低样本只进 watch 不入名单）。
    - 402/debt 事件行（content flags 或 type==5）→ 记 last_debt_frame，由 gate 发
      watch+rebuild_pool。
    """
    policy = _policy()
    frame = int(frame)
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        model = _row_get(row, "model_name", "model")
        channel = _row_get(row, "channel_id", "channel")
        if model is None or channel is None:
            continue
        model, channel = str(model), str(channel)
        # 站身份参与条目键：本入口只吃 A6API 账单行（/api/log/self），键仍是历史
        # `model:channel`（_channel_key 对 a6api 保持旧口径），不迁移既有条目。
        e = _entry(verdicts, model, channel, frame, station=A6API_STATION)
        if e.get("station") is None:
            e["station"] = A6API_STATION
        if e.get("provider") is None:
            e["provider"] = A6API_STATION
        other = _other_dict(row)
        if e.get("supplier") is None:
            sid = other.get("marketplace_supplier_id")
            if sid is not None:
                e["supplier"] = str(sid)
                _supplier_entry(verdicts, e["supplier"])
        if row.get("type") == 2:
            fb = e["frames"].setdefault(frame, _frame_bucket())
            settled = (_to_num(_row_get(row, "quota", default=0)) or 0) / QUOTA_PER_USD
            usage = _charge_row_usage(row, other)
            fb["charge_reqs"] += 1
            fb["spend_usd"] += settled
            fb["prompt"] += _total_input(usage, _PROTOCOL_OPENAI)
            crt = usage.get("cache_read")
            if crt is not None:
                fb["cache_info"] += 1
                fb["cache_read"] += int(crt)
            served = other.get("served_model", other.get("actual_model"))
            if served is not None:
                ident = passive_identity({"route": {"requested": model,
                                                    "served": str(served)},
                                          "model": model})
                if _identity_applies(e, {"station_id": A6API_STATION,
                                         "provider_id": A6API_STATION}):
                    fb["served_mismatch"] += ident["mismatch_count"]
            evidence = _charge_row_evidence(
                row, other, settled,
                _prices_for(quotes, contract, model, channel, A6API_STATION))
            if evidence["comparable"] and _usage_complete(usage, _PROTOCOL_OPENAI):
                _accumulate_comparable(fb, evidence["settled_request_usd"],
                                       evidence["expected_request_usd"],
                                       _total_input(usage, _PROTOCOL_OPENAI), policy)
            else:
                fb["cmp_uncomparable"] += 1
        if _is_debt_event(row):
            e["last_debt_frame"] = frame
            e["evidence"]["debt_events"] = int(e["evidence"].get("debt_events") or 0) + 1
    # 滚动 7d 窗＋报价快照重算证据（含本帧无行的条目：空窗/报价变化也是证据）
    for e in _all_entries(verdicts):
        _roll(e, frame, quotes, contract, policy)
    return verdicts


# ---------------------------------------------------------------- 证据累积（契约 §1 事件包）

def _event_source(event):
    """事件包形态校验（source/schema_version/event_id）；非法 → ValueError。"""
    if not isinstance(event, dict):
        raise ValueError("event_not_dict")
    source = event.get("source")
    if source not in billing_adapter.EVENT_SOURCES:
        raise ValueError("event_source_invalid:{0}".format(source))
    version = event.get("schema_version")
    if version != billing_adapter.EVENT_SCHEMA_VERSION:
        raise ValueError("event_schema_version_invalid:{0}".format(version))
    if not _text(event.get("event_id")):
        raise ValueError("event_identity_invalid")
    return source


def _event_channel(event):
    """事件 → 渠道身份（int channel_id，或 station/provider 串）；route_event 恒 None。

    route 证据没有渠道维度（relay 只知道站/模型）→ 按 model 聚合到 `verdicts["models"]`，
    绝不建 channel 条目：否则会产生 "model:None"/幻影渠道，并让路由证据混进渠道级联与
    名单（跨模型联锁误扩散）。
    """
    if isinstance(event, dict) and event.get("source") == "route_event":
        return None
    cid = _int_like(event.get("channel_id"))
    if cid is not None:
        return cid
    return _text(event.get("station_id")) or _text(event.get("provider_id")) or "unknown"


def _bucket_of(occurred_at, frame, policy):
    """事件归桶：有 occurred_at 就按它 floor 到 frame_minutes，否则用调用方 frame。"""
    import datetime as _dt

    token = _text(occurred_at)
    if token:
        try:
            when = _dt.datetime.fromisoformat(token.replace("Z", "+00:00"))
        except ValueError:
            when = None
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=_dt.timezone.utc)
            minutes = max(int(policy["frame_minutes"]), 1)
            return int(when.timestamp()) // (minutes * 60)
    return int(frame)


def apply_events(verdicts, events, frame=0, *, quotes=None, contract=None,
                 aliases=None, policy=None):
    """契约 §1 统一事件包 → 证据面（三源各司其职，绝不相加）。

    - charge_event：**唯一**实付来源（spend_7d/cmp_*），并建/更新 channel 级 entry
      （`verdicts["channels"]`）。
    - route_event：**唯一**请求数/缓存/served 证据来源（reqs_7d/hit_bps/identity）；
      没有渠道维度 → 按 model 聚合进 `verdicts["models"]`（键 `station|model`），
      credits 只作解释字段（网关估算不是独立实付）。
    - price_observation：只更新价格快照（reported_prices），**绝不**增请求数/实付；
      无 channel_id 时只写 model 级快照，**不建条目**（不造幻影渠道）。
    归桶按 occurred_at floor 到 frame_minutes（缺时间才用传入 frame）；返回
    `{"applied": n, "skipped": n, "invalid": [...], "by_source": {...}}`。
    """
    pol = _policy(policy)
    quotes = quotes or None
    applied, skipped, invalid = 0, 0, []
    by_source = {source: 0 for source in billing_adapter.EVENT_SOURCES}
    latest = int(frame)
    for raw in events or []:
        try:
            source = _event_source(raw)
        except ValueError as exc:
            invalid.append({"event_id": (raw or {}).get("event_id") if isinstance(raw, dict) else None,
                            "reason": str(exc)})
            skipped += 1
            continue
        model = _text(raw.get("model"))
        if model is None:
            skipped += 1
            invalid.append({"event_id": raw.get("event_id"), "reason": "missing_model"})
            continue
        bucket = _bucket_of(raw.get("occurred_at"), frame, pol)
        latest = max(latest, bucket)
        station = _text(raw.get("station_id"))
        provider = _text(raw.get("provider_id"))
        inferred_station = False
        if source == "route_event" and station is None:
            # 2026-11-21 实证：enforce/wildcard 下 carrier ≠ 派发站（a6api→deepseek 的
            # 402 被记到 a6api 头上）。条目仍按 carrier 建（历史卡片/动作面兼容），但标记
            # `station_inferred`：**质量与资金判据不得采信**（见 debt 闸与 quality 身份）。
            station = provider
            inferred_station = True
        if source == "route_event":
            channel = None
            e = _route_entry(verdicts, model, station, bucket)
        elif source == "price_observation" and raw.get("channel_id") is None:
            channel = None
            e = None  # 无 channel 的价格观测只补 model 级快照，不造条目
        else:
            channel = _event_channel(raw)
            # 站身份参与键：非 A6API 站 → `station|model:channel`（两站同数字 channel
            # 绝不共账）；A6API 仍是历史键 `model:channel`。缺 station 时用 provider
            # 兜底当站段（宁可分成两条也不与别站同数字 channel 混账）。
            e = _entry(verdicts, model, channel, bucket, station=station or provider)
        if e is not None:
            # 键已按站隔离，这里只补缺省身份（旧档/无站事件）；绝不把异站事件写进
            # 已有所属站的条目——不同站的事件落到不同键。
            if inferred_station:
                e["station_inferred"] = True
            if e.get("station") is None and station is not None:
                e["station"] = station
            if e.get("provider") is None and provider is not None:
                e["provider"] = provider
            sid = _text(raw.get("supplier_id"))
            if e.get("supplier") is None and sid is not None:
                e["supplier"] = sid
                _supplier_entry(verdicts, sid)
        fb = e["frames"].setdefault(bucket, _frame_bucket()) if e is not None else None
        usage = raw.get("usage") if isinstance(raw.get("usage"), dict) else {}
        if source == "charge_event":
            ref = raw.get("evidence_ref") if isinstance(raw.get("evidence_ref"), dict) else {}
            # 账单明示欠费/价格保护：与实付金额无关的失败类别（失败行 settled=None）。
            if ref.get("debt") is True:
                e["last_debt_frame"] = bucket
                e["evidence"]["debt_events"] = int(e["evidence"].get("debt_events") or 0) + 1
                fb["debt_reqs"] = int(fb.get("debt_reqs") or 0) + 1
            if ref.get("price_guard") is True:
                e["evidence"]["route_price_guard"] = int(
                    e["evidence"].get("route_price_guard") or 0) + 1
            settled = _to_num(raw.get("settled_usd"))
            protocol = _protocol_of(raw)
            if settled is None:
                fb["cmp_uncomparable"] += 1  # 失败台账/无实付：不造假账，也不计请求
            else:
                fb["charge_reqs"] += 1
                fb["spend_usd"] += settled
                fb["prompt"] += _total_input(usage, protocol)
                cache_read = _to_num(usage.get("cache_read"))
                if cache_read is not None:
                    fb["cache_info"] += 1
                    fb["cache_read"] += int(cache_read)
                evidence = _price_evidence(
                    raw, _prices_for(quotes, contract, model, channel, station))
                if evidence["comparable"] and _usage_complete(usage, protocol):
                    _accumulate_comparable(fb, evidence["settled_request_usd"],
                                           evidence["expected_request_usd"],
                                           _total_input(usage, protocol), pol)
                else:
                    fb["cmp_uncomparable"] += 1
        elif source == "route_event":
            protocol = _protocol_of(raw)
            fb["route_reqs"] += 1
            fb["prompt"] += _total_input(usage, protocol)
            cache_read = _to_num(usage.get("cache_read"))
            if cache_read is not None:
                fb["cache_info"] += 1
                fb["cache_read"] += int(cache_read)
            credits = _to_num((raw.get("route") or {}).get("credits"))
            if credits is not None:
                fb["credits"] += credits
            # 被动欠费证据：真实派发站已知的 402（A6API 账单行 / relay 决策行派生事件）
            # 即债务事件；宿主 routing 行缺站时标 `station_inferred`，不参与此判据
            # （否则别站的 402 会被记到源站头上，2026-11-21 事故）。
            # 计划 §3.6：站级资金判据需真实欠费证据，不能靠猜。
            route_meta = raw.get("route") if isinstance(raw.get("route"), dict) else {}
            if _to_num(route_meta.get("status")) == 402 and not e.get("station_inferred"):
                err = _text((raw.get("evidence_ref") or {}).get("error")) or ""
                if any(sig in err for sig in billing_adapter.PRICE_GUARD_SIGNATURES):
                    # 402 价格保护（「固定路线因价格变化而暂停」）不是账户欠费：只记
                    # route_price_guard 供诊断，绝不进债务/紧急资金熔断（复核 P1）。
                    fb["price_guard_reqs"] = int(fb.get("price_guard_reqs") or 0) + 1
                    e["evidence"]["route_price_guard"] = int(
                        e["evidence"].get("route_price_guard") or 0) + 1
                else:
                    e["last_debt_frame"] = bucket
                    e["evidence"]["debt_events"] = int(e["evidence"].get("debt_events") or 0) + 1
                    fb["debt_reqs"] = int(fb.get("debt_reqs") or 0) + 1
            ident = passive_identity(raw, aliases=aliases, station_id=station)
            if _identity_applies(e, raw):
                fb["served_mismatch"] += int(ident["mismatch_count"])
                _record_frame_wire(fb, ident.get("served"))
                ev = e["evidence"]
                merged = dict(ev.get("identity") or {})
                merged["requested"] = ident["requested"] or merged.get("requested")
                if ident["served"] is not None:
                    merged["served"] = ident["served"]
                if ident["aliases"]:
                    merged["aliases"] = sorted(set(merged.get("aliases") or [])
                                               | set(ident["aliases"]))
                if ident["equivalent"] is not None:
                    merged["equivalent"] = bool(ident["equivalent"])
                merged["source"] = ident["source"] or merged.get("source")
                if ident["unregistered"] and not ident["mismatch_count"]:
                    # 无注册表可证伪：只计数供 finding 用，绝不进 served_mismatch
                    merged["unregistered"] = int(merged.get("unregistered") or 0) + 1
                    merged["unregistered_frame"] = bucket
                ev["identity"] = merged
        else:  # price_observation：只写价格快照
            prices = raw.get("reported_prices")
            if isinstance(prices, dict):
                snap = {k: v for k, v in prices.items() if v is not None}
                if snap:
                    if e is None:
                        store = verdicts.setdefault("price_snapshots", {})
                        store[model] = {**(store.get(model) or {}), **snap}
                    else:
                        ev = e["evidence"]
                        ev["reported_prices"] = {**(ev.get("reported_prices") or {}), **snap}
                        ev["price_source"] = _text(raw.get("price_source"))
        applied += 1
        by_source[source] += 1
    for e in _all_entries(verdicts):
        _roll(e, latest, quotes, contract, pol)
    return {"applied": applied, "skipped": skipped, "invalid": invalid,
            "by_source": by_source}


def _protocol_of(event):
    """事件分区语义（normalizer 已写入 evidence_ref.usage_protocol）。"""
    ref = event.get("evidence_ref") if isinstance(event, dict) else None
    protocol = _text((ref or {}).get("usage_protocol"))
    return protocol if protocol in billing_adapter.PROTOCOLS else _PROTOCOL_OPENAI


# ---------------------------------------------------------------- 证据重算

def _roll(e, frame, quotes, contract=None, policy=None):
    lo = frame - (WINDOW_FRAMES - 1)
    if e["frames"]:
        e["frames"] = {f: fb for f, fb in e["frames"].items() if f >= lo}
    _recompute(e, quotes, contract, policy)


def _recompute(e, quotes, contract=None, policy=None):
    """滚动窗聚合 → 证据面（解释层 + 可比层 + 身份层）。

    解释层：settled_micros（Σ实付/Σprompt×1e12）、ratio_cons（settled/listed_input）——
    只解释成因，不触发名单/隔离。可比层：cmp_*（分区齐全的同负载比较）——价格不一致
    的唯一判据来源。hit/缓存证据只来自带 cache 信息的样本。
    """
    ev = e["evidence"]
    charge_reqs = route_reqs = prompt = cache_read = cache_info = mismatch = 0
    spend = cmp_reqs = cmp_uncomparable = cmp_prompt = 0
    cmp_settled = cmp_expected = credits = 0.0
    drift_frames = []
    healed_through = _to_num((ev.get("identity") or {}).get("healed_through_frame"))
    for frame in sorted(e["frames"], key=int):
        fb = e["frames"][frame]
        charge_reqs += int(fb.get("charge_reqs") or 0)
        route_reqs += int(fb.get("route_reqs") or 0)
        spend += float(fb.get("spend_usd") or 0.0)
        prompt += int(fb.get("prompt") or 0)
        cache_read += int(fb.get("cache_read") or 0)
        cache_info += int(fb.get("cache_info") or 0)
        fid_int = _frame_int(frame)
        if healed_through is None or fid_int is None or fid_int > int(healed_through):
            mismatch += int(fb.get("served_mismatch") or 0)
        cmp_reqs += int(fb.get("cmp_reqs") or 0)
        cmp_uncomparable += int(fb.get("cmp_uncomparable") or 0)
        cmp_prompt += int(fb.get("cmp_prompt") or 0)
        cmp_settled += float(fb.get("cmp_settled_usd") or 0.0)
        cmp_expected += float(fb.get("cmp_expected_usd") or 0.0)
        credits += float(fb.get("credits") or 0.0)
        # 漂移按**桶内最终累计值**重算（不看历史 sticky 标记）：入账顺序不能决定
        # 隔离结论——早先一笔异常、后续正常大请求稀释回阈值内的桶不算异常窗。
        fb_expected = float(fb.get("cmp_expected_usd") or 0.0)
        if fb_expected > 0 and _cmp_drift(float(fb.get("cmp_settled_usd") or 0.0),
                                          fb_expected, policy or _policy(None)):
            drift_frames.append(int(frame))
    ev["charge_reqs"] = charge_reqs
    ev["route_reqs"] = route_reqs
    # 两视图永不相加：route 视图优先（它是请求级真源），缺 route 才回退账单视图
    ev["reqs_7d"] = route_reqs or charge_reqs
    ev["spend_7d"] = spend
    ev["credits"] = credits
    if prompt > 0:
        settled_micros = spend / prompt * 1e12  # 每 1M prompt tokens 的实付（解释字段）
        ev["settled_micros"] = settled_micros
        ev["eff_usd_per_1m"] = settled_micros / 1e6
    else:
        ev["settled_micros"] = None
        ev["eff_usd_per_1m"] = None
    ev["cache_samples"] = cache_info
    if cache_info > 0 and prompt > 0:
        ev["hit_bps"] = cache_read / prompt * 10000.0
        ev["write_ratio"] = ((prompt - cache_read) / cache_read) if cache_read > 0 else None
    else:
        ev["hit_bps"] = None
        ev["write_ratio"] = None
    ev["served_mismatch"] = mismatch
    identity = dict(ev.get("identity") or _evidence_defaults()["identity"])
    identity["mismatch_count"] = mismatch
    ev["identity"] = identity
    ev["cmp_reqs"] = cmp_reqs
    ev["cmp_uncomparable"] = cmp_uncomparable
    ev["cmp_settled_usd"] = cmp_settled
    ev["cmp_expected_usd"] = cmp_expected
    ev["cmp_prompt_tokens"] = cmp_prompt
    ev["cmp_drift_frames"] = drift_frames
    ev["cmp_error_usd"] = (cmp_settled - cmp_expected) if cmp_expected > 0 else None
    ev["price_ratio"] = (cmp_settled / cmp_expected) if cmp_expected > 0 else None
    ev["cmp_eff_micros"] = (cmp_settled / cmp_prompt * 1e12) if cmp_prompt > 0 else None
    if (_has_price_source(quotes, contract)
            and _quote_namespace_covers(quotes, _entry_station(e))):
        q = _quote_for(quotes or {}, e["model"], e["channel"], _entry_station(e))
        if q is None:
            ev["unlisted"] = True
            ev["listed_input_micros"] = None
        else:
            ev["unlisted"] = False
            ev["listed_input_micros"] = _to_num(
                _row_get(q, "input_price_micros", "input_micros", "input_price",
                         default=None))
    else:
        # 没有本地价目表 / 该站没有站内价目快照＝unknown：缺价格只跳过依赖它的判据
        # （§7.5），绝不据此判 unlisted——审计缺口的前提是「价目表存在但没这个渠道」，
        # 把「没有价目表」当 unlisted 会把事件来源的条目整体误判出池；拿 A6API 的
        # 渠道快照去判别的站更是跨站错判。
        ev["unlisted"] = False
        ev["listed_input_micros"] = None
    settled, listed = ev["settled_micros"], ev["listed_input_micros"]
    if settled is not None and listed is not None and listed > 0:
        ev["ratio_cons"] = settled / listed
    else:
        ev["ratio_cons"] = None
    # 软价格漂移：只有「input-only 口径」且可比证据缺席时成立（只提案，不指控超收）
    limit = _policy(policy)["integrity_ratio"]
    ev["price_drift"] = bool(
        ev["ratio_cons"] is not None and ev["ratio_cons"] > limit and cmp_reqs == 0)


# ---------------------------------------------------------------- 状态提案

def _transition(e, policy, frame, peers=None, floor_micros=None, whitelist=frozenset()):
    """单条证据→状态提案（返回 (new_state, reason) 或 None），按契约 §2/§3 优先级：

    1 price_deviation：cmp_reqs≥reqs_min ∧ cmp_settled≥spend_min_usd ∧ price_ratio>3 ∧
      误差>max(1%,1µUSD) ∧ 两个不同 60min 证据桶 → "quarantine"。
      （旧 ratio_cons/settled_micros 不再参与任何名单/隔离判据：总扣费含 output/cache
      分区，除以 prompt 与 input-only 锚比较必然误报。）
    2 unlisted（且有账单证据）→ "hold"（出池；永不直接 blacklist）
    3 identity：mismatch_count ≥ identity_mismatch_min → "quarantine"（只认 route 证据；
      一次未知 served 只 finding，n 次不符才提案隔离）
    4 collapse：hit_bps < hit_floor_bps ∧ eff>peer_eff_ratio×peer（不再用 write_ratio：
      正常未命中 token 不是异常写入证据）
      → "downgrade"（v5 实时闸独立，本处只做慢层降级）
    5 劣贵：仅**可比较** eff（cmp_eff_micros）> downgrade_low×floor（无上限）→
      "downgrade"；不可比 → 不降级（input-only 漂移只出 alert 观测，见 gate）。
    白名单：channels 集合内 → 永不进 blacklist/quarantine/hold，但 downgrade 照常。
    peer=同(站,模型) 其他渠道最小可比 eff；floor=同(站,模型) 最小可比 eff（同帧同批内
    计算；跨站同名模型绝不互相比较）。
    """
    ev = e["evidence"]
    immune = str(e["channel"]) in {str(c) for c in whitelist}
    # 1 价格不一致：只认分区齐全的独立 charge 证据 + 足量门 + 两桶确认
    ratio = ev.get("price_ratio")
    drift = ev.get("cmp_drift_frames") or []
    if (int(ev.get("cmp_reqs") or 0) >= int(policy["reqs_min"])
            and float(ev.get("cmp_settled_usd") or 0.0) >= float(policy["spend_min_usd"])
            and ratio is not None and ratio > policy["integrity_ratio"]
            and float(ev.get("cmp_error_usd") or 0.0) > max(
                policy["price_error_pct"] * float(ev.get("cmp_expected_usd") or 0.0),
                policy["price_error_usd"])
            and len({int(f) for f in drift}) >= int(policy["cmp_confirm_frames"])):
        if not immune:
            return ("quarantine", "price_deviation_{0:.2f}x".format(ratio))
    # 2 unlisted：无审计报价 → hold 出池（无账单证据的 route-only 条目不受影响）
    if bool(ev.get("unlisted")) and int(ev.get("charge_reqs") or 0) > 0:
        if not immune:
            return ("hold", "unlisted_no_quote")
    # 3 identity：只认累计 mismatch_count（一次未知 served 只 finding）
    mismatch = int(ev.get("served_mismatch") or 0)
    if mismatch >= int(policy["identity_mismatch_min"]):
        if not immune:
            return ("quarantine", "identity_mismatch_{0}".format(mismatch))
    # 4 坍缩：hit<floor_bps ∧ (write_ratio 超限 ∨ eff>1.5×peer)
    hit = ev.get("hit_bps")
    if (hit is not None and int(ev.get("cache_samples") or 0) >= int(policy["hit_min_samples"])
            and hit < policy["hit_floor_bps"]):
        # 不再用 `write_ratio=(prompt-cache_read)/cache_read` 触发坍缩：它把正常未命中
        # token 当成异常写入，冷请求按挂牌价结算也会被误判。慢层坍缩只认**可比 eff**
        # （同负载口径、与同模型其他渠道比），实时坍缩仍由 v5 缓存闸独立判定。
        eff = _peer_eff(e)
        cond_peer = eff is not None and peers is not None and eff > policy["peer_eff_ratio"] * peers
        if cond_peer:
            return ("downgrade", "cache_collapse")
    # 5 劣贵（诚实贵价）：仅可比较 eff（同负载口径）与同 model 可比地板比
    eff_cmp = ev.get("cmp_eff_micros")
    if eff_cmp is not None and floor_micros:
        if eff_cmp > policy["downgrade_low"] * floor_micros:
            return ("downgrade", "honest_expensive")
    return None


def _peer_eff(e):
    """规则 4 的 peer 比较口径：可比 eff 优先，缺可比证据才用解释 eff。"""
    ev = e["evidence"]
    eff = ev.get("cmp_eff_micros")
    return eff if eff is not None else ev.get("settled_micros")


def _evidence_confirms(state, reason):
    """计数/多桶型判据自带确认（不再叠 2 帧惯性）；单帧比值型仍需惯性。"""
    token = str(reason)
    return token.startswith("price_deviation") or token.startswith("identity_mismatch_")


def _anomaly_signal(e, policy, floor_micros=None):
    """低样本异常信号（§15.1「低样本只进 watch，不入名单」）：任一命中返回 reason。

    信号面：price_drift（input-only 口径偏高；只观察不指控）／unlisted（无审计报价）／
    可比 eff>downgrade_low×floor（劣贵；无 floor 不判）／hit_bps<hit_floor_bps（坍缩）。
    """
    ev = e["evidence"]
    ratio = ev.get("price_ratio")
    if ratio is not None and ratio > policy["integrity_ratio"] and (
            float(ev.get("cmp_error_usd") or 0.0) > max(
                policy["price_error_pct"] * float(ev.get("cmp_expected_usd") or 0.0),
                policy["price_error_usd"])):
        return "price_deviation_{0:.2f}x".format(ratio)
    if ev.get("price_drift") and ev.get("ratio_cons") is not None:
        return "price_drift_{0:.2f}x".format(ev["ratio_cons"])
    if bool(ev.get("unlisted")) and int(ev.get("charge_reqs") or 0) > 0:
        return "unlisted_no_quote"
    eff = ev.get("cmp_eff_micros")
    if eff is not None and floor_micros and eff > policy["downgrade_low"] * floor_micros:
        return "eff_above_{0:.1f}x_floor".format(eff / floor_micros)
    hit = ev.get("hit_bps")
    if (hit is not None and int(ev.get("cache_samples") or 0) >= int(policy["hit_min_samples"])
            and hit < policy["hit_floor_bps"]):
        return "cache_collapse"
    return None


def _exclude_candidate_reason(e, policy, floor_micros, model_spend_total):
    """劣贵 exclude 候选判据（P0 只告警不 exclude，requires_human_confirm=True）：

    可比 eff>downgrade_high×floor ∨ 7d spend 占同模型总支出>spend_share_alert（默认 20%）。
    """
    ev = e["evidence"]
    eff = ev.get("cmp_eff_micros")
    if eff is not None and floor_micros and eff > policy["downgrade_high"] * floor_micros:
        return "eff_gt_{0:.0f}x_floor".format(policy["downgrade_high"])
    total = float(model_spend_total or 0.0)
    spend = float(ev.get("spend_7d") or 0.0)
    if total > 0 and spend / total > policy.get("spend_share_alert", 0.20):
        return "spend_share_{0:.0f}pct".format(100.0 * spend / total)
    return None


def _sample_ok(e, policy):
    ev = e["evidence"]
    return (ev.get("reqs_7d", 0) >= policy["reqs_min"]
            and ev.get("spend_7d", 0.0) >= policy["spend_min_usd"])


def _commit(e, state, frame, reason=None):
    """提交状态迁移（`reason` 记录进入该状态的判据，供身份迁移回放判定归属）。

    `state_reason` 只描述**当前态**的判据：allow 也要写（解封理由），这样「历史上的
    identity 阻断」不会因为状态已回 allow 而被误读成当前结论。
    """
    e["state"] = state
    e["state_path"].append(state)
    e["since"] = frame
    e["clean_frames"] = 0
    e["pending"] = None
    e["state_reason"] = _text(reason)


def _record_supplier_blacklist(verdicts, e, frame):
    """供货商级出池/隔离事件记账（键沿用 blacklist_events，值=帧）。

    判据面已改为 CHANNEL_BLOCK_STATES（quarantine/blacklist）：黑名单不再是唯一入口，
    但键名保持兼容旧档与既有消费方。
    """
    sid = e.get("supplier")
    if sid is None:
        return
    s = _supplier_entry(verdicts, sid)
    s["blacklist_events"]["{0}:{1}".format(e["model"], e["channel"])] = frame


def _channel_scoped(e):
    """渠道级联/名单面：只属于 A6API 的**真实渠道**（int channel_id）。

    provider 级条目（字符串 channel = 运营商块名，如 "mify"）只是站内观测聚合，不是
    可隔离的渠道：一个模型的问题绝不能通过 `integrity_cross_model` 扩散到同一运营商块
    下的其它模型（live 事故：text-embedding-3-small:mify mismatch=0 被连带 quarantine）。
    """
    return (_int_like((e or {}).get("channel")) is not None
            and str((e or {}).get("station") or "") == A6API_STATION)


def _others_blocked(verdicts, e):
    """跨模型联锁：同渠道其它 model 条目仍在出池/隔离态（源不解除则不解除）。

    provider 级条目没有渠道身份 → 永不参与联锁（既不锁别人，也不被别人锁）。
    """
    if not _channel_scoped(e):
        return False
    return any(
        other is not e and other.get("state") in CHANNEL_BLOCK_STATES
        and _channel_scoped(other) and other.get("channel") == e["channel"]
        for other in verdicts["channels"].values()
    )


# ---------------------------------------------------------------- 动作契约（§4）

def _channel_ids(value):
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        raise ActionInvalid("invalid_channel_ids")
    out = []
    for item in value:
        cid = _int_like(item)
        if cid is None:
            raise ActionInvalid("invalid_channel_ids")
        if cid not in out:
            out.append(cid)
    return out


def _role_locator(value):
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ActionInvalid("invalid_role_locator")
    path, kind, name = _text(value.get("path")), _text(value.get("kind")), _text(value.get("name"))
    if not path or not kind or not name:
        raise ActionInvalid("invalid_role_locator")
    parent = value.get("parent")
    if parent is not None and not isinstance(parent, str):
        raise ActionInvalid("invalid_role_locator")
    return {"path": path, "kind": kind, "name": name, "parent": parent}


def _target(value):
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ActionInvalid("invalid_target")
    provider_id, model = _text(value.get("provider_id")), _text(value.get("model"))
    if not provider_id or not model:
        raise ActionInvalid("invalid_target")
    return {"provider_id": provider_id, "model": model}


def _string_list(value, field):
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple)):
        raise ActionInvalid("invalid_{0}".format(field))
    out = []
    for item in value:
        if not isinstance(item, str):
            raise ActionInvalid("invalid_{0}".format(field))
        out.append(item)
    return out


def _role_of(value, locator):
    """动作角色名 = **绑定名**（`modelRoles.<name>` / `<host>.agentModelOverrides.<name>`）。

    显式 `role` 优先，否则取 locator.name。**父作用域不参与**：`task.agentModelOverrides.
    oracle-astra` 的绑定名是 `oracle-astra`（旧实现取 parent=task，让所有 agent 绑定都冒充
    普通 task 命中 `cross_model_allow["task"]` → oracle/scout/private-code 被自动换模型）。
    """
    role = _text(value)
    if role is not None:
        return role
    if not isinstance(locator, dict):
        return None
    return _text(locator.get("name"))


def binding_name(locator):
    """locator → 绑定名（坏形态 → None，不抛）。"""
    if not isinstance(locator, dict):
        return None
    return _text(locator.get("name"))


def _prefix_hit(name, prefixes):
    low = str(name or "").strip().lower()
    return next((p for p in prefixes if low.startswith(p)), None)


def cross_model_block(name, *, provider=None, provider_models=None):
    """该绑定面能否做**跨模型**动作 → None=可以；否则返回硬 deny 原因串。

    三档（契约 §3.3/§4.2）：
    · 绑定名以 `oracle-`/`private-code-`/`reviewer`/`vision` 开头，或精确等于
      `scout`/`librarian` → 一律 deny；
    · `provider` 在 `provider_models`（models.yml 的 `{块名: 模型集}`）里查不到 →
      订阅/未登记 provider，deny（订阅不迁付费、私有只走已批准域）；
    · `provider_models` 未注入（None）= 旧路径不可证 → 只按名字 deny（绝不按站猜）。
    `provider` 为空则不判第二档（调用方没有 provider 投影）。
    """
    hit = _prefix_hit(name, CROSS_MODEL_DENY_PREFIXES)
    if hit is not None:
        return "{0}_denied".format(hit.rstrip("-").replace("-", "_"))
    if str(name or "").strip().lower() in CROSS_MODEL_DENY_NAMES:
        return "role_scoped_denied"
    if provider and isinstance(provider_models, dict) and provider not in provider_models:
        return SUBSCRIPTION_DENY_REASON
    return None


def proposal_only(name, *, provider=None, provider_models=None):
    """该绑定面是否**只允许提案**（同模型异站也不自动执行）：private-code 与订阅面。"""
    if _prefix_hit(name, PROPOSAL_ONLY_PREFIXES) is not None:
        return True
    if provider and isinstance(provider_models, dict) and provider not in provider_models:
        return True
    return False


def _source_identity(action):
    """动作源身份串（action_id 的「源身份」段）：station|provider|model|supplier|channels。"""
    return "|".join([
        action.get("station_id") or "",
        action.get("provider_id") or "",
        action.get("model") or "",
        action.get("supplier_id") or "",
        ",".join(str(c) for c in action.get("channel_ids") or []),
    ])


def _action_id(action):
    """sha256(kind + 源身份 + locator + target + evidence_cursor + policy_revision)。"""
    payload = "\x1f".join([
        action["kind"],
        _source_identity(action),
        json.dumps(action.get("role_locator"), sort_keys=True, ensure_ascii=False,
                   separators=(",", ":")),
        json.dumps(action.get("target"), sort_keys=True, ensure_ascii=False,
                   separators=(",", ":")),
        action["evidence_cursor"],
        action.get("policy_revision") or "",
    ])
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _planned_reservation(value):
    """预算预留元数据归一（白名单 + 逐键类型校验；未知键丢弃，绝不整 dict 透传）。

    合法键面 = 规划面 `_budget_gate()['reservation']`（estimated_usd/total_before_usd/
    limit_usd/day/station_id/provider_id/model/free/warn/state/source）∪ 执行面
    `BudgetLedger.reserve_if_affordable()` 的放行记录（record_id/total_usd/…/outcome）。
    `None` 值必须**保留**：执行层把「未知估算/未知上限」当拒绝（绝不当 0），保留才能审计
    出拒绝原因；丢键与留 None 对金额判定等价，但审计不同。
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ActionInvalid("invalid_budget_reservation")
    out = {}
    for key, val in value.items():
        if key in RESERVATION_TEXT_FIELDS:
            if val is None:
                out[key] = None
            elif isinstance(val, str) and val.strip():
                out[key] = val.strip()
            else:
                raise ActionInvalid("invalid_budget_reservation_{0}".format(key))
        elif key in RESERVATION_NUM_FIELDS:
            if val is None:
                out[key] = None
            elif isinstance(val, bool) or not isinstance(val, (int, float)):
                raise ActionInvalid("invalid_budget_reservation_{0}".format(key))
            else:
                out[key] = float(val)
        elif key in RESERVATION_BOOL_FIELDS:
            if val is None:
                out[key] = None
            elif not isinstance(val, bool):
                raise ActionInvalid("invalid_budget_reservation_{0}".format(key))
            else:
                out[key] = val
        # 未知键：丢弃（规划面新增字段必须先登记进白名单才允许进执行面）
    return out


def _planned_overlay_entries(value):
    """热 overlay 条目列表的**形状**归一（语义校验归 hot_route.validate_entry + billing_switch）。

    - 必须是条目对象列表；每条只保留 hot_route 契约字段（未知键丢弃：发布面只认契约字段，
      绝不把任意键塞进热路由档）；
    - 8 个必填字段（carrier/source_model/role/target_station/target_provider/target_model/
      target_wire/canonical_model）须非空字符串；`evidence_refs` 须非空字符串列表（缺省 []）；
      `reason`/`opened_at`/`expires_at` 可缺席，在场则须字符串。
    `role="*"` 的同模型逐字约束、ISO 时间顺序、跨模型 allowlist 等**语义**规则不在这里
    复制（那两个模块是单一真源）；本层只挡「形状坏到执行面会崩」的输入。
    """
    if value is None:
        return None
    if not isinstance(value, (list, tuple)):
        raise ActionInvalid("invalid_overlay_entries")
    out = []
    for idx, entry in enumerate(value):
        if not isinstance(entry, dict):
            raise ActionInvalid("overlay_entries_{0}_not_dict".format(idx))
        kept = {}
        for name in OVERLAY_TEXT_FIELDS:
            val = entry.get(name)
            if not isinstance(val, str) or not val.strip():
                raise ActionInvalid("overlay_entries_{0}_{1}".format(idx, name))
            kept[name] = val.strip()
        refs = entry.get("evidence_refs")
        if refs is None:
            kept["evidence_refs"] = []
        elif isinstance(refs, (list, tuple)) and all(
                isinstance(ref, str) and ref.strip() for ref in refs):
            kept["evidence_refs"] = [ref.strip() for ref in refs]
        else:
            raise ActionInvalid("overlay_entries_{0}_evidence_refs".format(idx))
        for name in OVERLAY_OPTIONAL_TEXT_FIELDS:
            val = entry.get(name)
            if val is None:
                continue
            if not isinstance(val, str):
                raise ActionInvalid("overlay_entries_{0}_{1}".format(idx, name))
            kept[name] = val
        if "fallback_targets" in entry:
            from scripts.libs.hot_route import FALLBACK_FIELDS, FALLBACK_MAX

            backups = entry["fallback_targets"]
            if not isinstance(backups, list) or len(backups) > FALLBACK_MAX:
                raise ActionInvalid("overlay_entries_{0}_fallback_targets".format(idx))
            normalized = []
            for child in backups:
                if not isinstance(child, dict) or set(child) != set(FALLBACK_FIELDS):
                    raise ActionInvalid("overlay_entries_{0}_fallback_target_shape".format(idx))
                if any(not isinstance(child[name], str) or not child[name].strip()
                       for name in FALLBACK_FIELDS):
                    raise ActionInvalid("overlay_entries_{0}_fallback_target_text".format(idx))
                normalized.append({name: child[name].strip() for name in FALLBACK_FIELDS})
            if normalized:
                kept["fallback_targets"] = normalized
        out.append(kept)
    return out


def _planned_surface(value):
    """执行面标签归一：只认热 overlay/冷模板/本地电路三面（None=未指定，走旧路径）。"""
    if value is None:
        return None
    surface = _text(value)
    surface = surface.strip() if surface is not None else ""
    if surface not in PLANNED_SURFACES:
        raise ActionInvalid("unknown_surface:{0}".format(surface or value))
    return surface


def _planned_budget_note(value):
    """预算诊断归一脚注（None=无）。

    2026-11-19 裁定后预算只作观测：慢层把结论（`would_refuse`/未预留原因等）挂在动作上
    供审计。runner 用 checked 动作替换规划动作，这里若丢弃该键，端到端就只剩规划面可见。
    """
    if value is None:
        return None
    note = _text(value)
    note = note.strip() if note is not None else ""
    if not note:
        raise ActionInvalid("invalid_budget_note")
    return note


def _self_hot_overlay_target(action, *, station_id, provider_id, target) -> bool:
    """热 overlay 面的**自指目标**不变量：`switch_target_equals_source` 的唯一豁免形状。

    为什么需要它：健康路由把源站算成最低有效费用时，旧 overlay 仍把流量改派到更贵/已冷却
    的目标，只能等 `overlay_ttl_s`（默认 30min）自然过期。撤回这条旧条目**没有删除语义**
    （`hot_route.publish`/`_plan_overlay` 都是身份键合并），唯一的落地形状就是发一条
    **目标=源站自身** 的同身份键条目把它替换掉——`surface="hot_route"` 不写任何模板，
    relay 命中后按源站自己的 manifest/凭据原样发送（请求身份不变）。

    为什么不能放宽冷模板面：`switch_target_equals_source` 挡的是「切回自己」的生产模板
    写入（no-op 变更 + 白占冷却/预算），而热 overlay 的自指条目恰恰是**撤回动作**本身。

    不变量（任一不满足 → 不豁免，按原规则拒绝）：
      · `surface == "hot_route"` 且 `overlay_entries` 非空；
      · 每条条目的 `carrier`/`target_station` 逐字等于动作站、`target_provider` 等于动作块、
        `target_model` 逐字等于动作 `target.model`；
      · role="*" 的同模型三串自洽：`source_model == target_model == canonical_model`。
    语义（有效期、canonical/wire、目标 manifest 可达性、凭据、能力）仍由
    `hot_route.validate_entry` + `billing_switch` 目标读回单点判定——本层只判「它确实是
    自指目标」，不复制第二套目标校验。
    """
    if action.get("kind") != "station_swap":
        return False
    try:
        surface = _planned_surface(action.get("surface"))
        entries = _planned_overlay_entries(action.get("overlay_entries"))
    except ActionInvalid:
        # 形状坏掉的条目本来就到不了执行面：这里只管「是不是自指目标」，不抢错误归属
        return False
    if surface != "hot_route" or not entries:
        return False
    want_station = _text(station_id)
    want_provider = _text(provider_id)
    want_model = _text((target or {}).get("model"))
    if not want_station or not want_provider or not want_model:
        return False
    for entry in entries:
        if entry.get("role") != "*":
            return False
        target_model = _text(entry.get("target_model"))
        if _text(entry.get("carrier")) != want_station:
            return False
        if _text(entry.get("target_station")) != want_station:
            return False
        if _text(entry.get("target_provider")) != want_provider:
            return False
        if target_model != want_model:
            return False
        if _text(entry.get("source_model")) != target_model \
                or _text(entry.get("canonical_model")) != target_model:
            return False
    return True


def validate_action(action, *, policy_revision=""):
    """动作契约校验 + 归一（契约 §4）。返回带 `action_id` 的规范化动作。

    非法（未知 kind/scope、switch 缺 role_locator 或 target、breaker 缺精确目标、
    global 未在 allowlist、channel/supplier scope 非 a6api、**可执行动作带
    channel/supplier 作用域**、字段类型错）→ ActionInvalid。
    `role` 是派生字段（**绑定名**）：显式 `role` 优先，否则取 locator.name——父作用域不
    继承（`task.agentModelOverrides.oracle-astra` 的角色是 `oracle-astra`，不是 `task`）。
    `role_swap` 的绑定名命中硬 deny（oracle-/private-code-/reviewer/vision）→
    `ActionInvalid("cross_model_role_denied")`：契约层兜底，规划面漏筛也执行不出去。
    `wire_model`（可选，breaker 专用）：models.yml 登记名；请求面 `model` 可能只是它的
    末段/别名，执行器用它证明目标真实登记，电路条目仍写请求面名字给 relay 匹配。
    规划面元数据（`budget_reservation`/`surface`/`overlay_entries`）走**显式白名单**归一：
    只保留已知键并逐键验类型/形状，未知键丢弃（绝不整 dict 透传）；语义（overlay 身份、
    跨模型 allowlist、预留金额闸）仍由 hot_route/billing_switch/BudgetLedger 单点判定。
    runner 用 checked 替换规划动作，所以这三项**必须**在这里存活——丢了就等于执行面没有
    预算闸与热 overlay 面。它们不参与 `action_id`（同源身份/目标/cursor/revision 才有影响）。
    纯函数：无 verdicts/now 依赖，runner 与执行器共用同一校验器。
    """
    if not isinstance(action, dict):
        raise ActionInvalid("action_not_dict")
    kind = action.get("kind")
    if kind not in ACTION_KINDS:
        raise ActionInvalid("unknown_kind:{0}".format(kind))
    scope = action.get("scope")
    if scope not in ACTION_SCOPES:
        raise ActionInvalid("unknown_scope:{0}".format(scope))
    station_id = _text(action.get("station_id"))
    # 动作 provider_id 必须是 models.yml 块名（字符串）；list/dict 一律 None——
    # 绝不让 `str(["A6API"])` 造出 "['A6API']" 这种永不适配的身份。
    provider_id = _provider_text(action.get("provider_id"))
    model = _text(action.get("model"))
    supplier_id = _text(action.get("supplier_id"))
    channel_ids = _channel_ids(action.get("channel_ids"))
    locator = _role_locator(action.get("role_locator"))
    target = _target(action.get("target"))
    # 执行面精确模型名（models.yml 登记名；请求面名字可能只是其末段/别名）。
    # 可选：只在 breaker 需要时由规划面给出，执行器用它校验登记，条目仍写请求面名。
    wire_model = action.get("wire_model")
    if wire_model is not None and (not isinstance(wire_model, str) or not wire_model.strip()):
        raise ActionInvalid("invalid_wire_model")
    wire_model = wire_model.strip() if isinstance(wire_model, str) else None
    reason = action.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise ActionInvalid("missing_reason")
    basis = action.get("cost_basis", "unknown")
    if basis not in COST_BASES:
        raise ActionInvalid("invalid_cost_basis:{0}".format(basis))
    refs = _string_list(action.get("evidence_refs"), "evidence_refs")
    allowlist = _string_list(action.get("allowlist"), "allowlist")
    costs = {}
    for key in ("cost_before_usd", "cost_after_usd"):
        value = action.get(key)
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ActionInvalid("invalid_{0}".format(key))
            value = float(value)
        costs[key] = value
    cursor = action.get("evidence_cursor")
    if not isinstance(cursor, str) or not cursor.strip():
        raise ActionInvalid("missing_evidence_cursor")
    # scope×身份硬约束
    if scope in CHANNEL_SCOPES and station_id != A6API_STATION:
        raise ActionInvalid("scope_requires_a6api")
    if scope == "channel" and not channel_ids:
        raise ActionInvalid("channel_scope_requires_channel_ids")
    if scope == "supplier" and not supplier_id:
        raise ActionInvalid("supplier_scope_requires_supplier_id")
    if scope == "station" and not station_id:
        raise ActionInvalid("station_scope_requires_station")
    if scope == "model" and not model:
        raise ActionInvalid("model_scope_requires_model")
    # 可执行作用域（F10）：relay 的 429 seam 只带 provider/model 身份，channel/supplier
    # 级电路发出去也永不命中，只会让卡片显示「熔断中」而请求照旧放行 → 直接拒绝，
    # 迫使调用方提升到 model/station 精确目标。记账类 finding（alert 等）不受影响。
    if scope in CHANNEL_SCOPES and (kind in SWITCH_KINDS or kind == "breaker"):
        raise ActionInvalid("channel_scope_not_executable:{0}".format(kind))
    # 渠道级证据不得升级为 A6API 整模型 breaker：那是把单个上游渠道的降级变成所有
    # Agent 会话的 429。纯渠道证据只能走 L1 池沉底/出池。
    if (kind == "breaker" and scope == "model" and station_id == A6API_STATION
            and reason.strip() in CHANNEL_EVIDENCE_REASONS):
        raise ActionInvalid("channel_scoped_reason_not_executable:{0}".format(reason.strip()))
    # switch/breaker 精确性
    if kind in SWITCH_KINDS:
        if locator is None:
            raise ActionInvalid("switch_requires_role_locator")
        if target is None:
            raise ActionInvalid("switch_requires_target")
        if model and target["model"] == model and (target["provider_id"] in (provider_id, station_id)):
            # 热 overlay 的自指目标 = 撤回旧改派（见 `_self_hot_overlay_target`）：
            # 不写模板、条目身份逐字指向源站自身，唯一豁免；冷模板/电路的「切回自己」
            # 仍是 no-op 生产变更，照旧拒绝。
            if not _self_hot_overlay_target(action, station_id=station_id,
                                            provider_id=provider_id, target=target):
                raise ActionInvalid("switch_target_equals_source")
    # 跨模型硬 deny（契约层兜底）：Oracle/reviewer/vision/private-code 绑定名永不换模型，
    # 与是否被写进 policy.cross_model_allow 无关。
    if kind == "role_swap" and model and _target(target) is not None \
            and target["model"] != model \
            and cross_model_block(_role_of(action.get("role"), locator)) is not None:
        raise ActionInvalid("cross_model_role_denied")
    if kind == "breaker":
        if scope == "global":
            if "global" not in allowlist:
                raise ActionInvalid("global_requires_allowlist")
        elif not (channel_ids or model or supplier_id or station_id):
            raise ActionInvalid("breaker_requires_exact_target")
    out = {
        "kind": kind, "scope": scope,
        "station_id": station_id, "provider_id": provider_id, "model": model,
        "role_locator": locator, "role": _role_of(action.get("role"), locator),
        "supplier_id": supplier_id, "channel_ids": channel_ids,
        "wire_model": wire_model,
        "target": target, "reason": reason.strip(), "evidence_refs": refs,
        "cost_before_usd": costs["cost_before_usd"],
        "cost_after_usd": costs["cost_after_usd"],
        "cost_basis": basis, "evidence_cursor": cursor, "allowlist": allowlist,
        "requires_human_confirm": bool(action.get("requires_human_confirm",
                                                   kind in FINDING_KINDS)),
        "policy_revision": policy_revision or _text(action.get("policy_revision")) or "",
    }
    for passthrough in ("evidence_ref", "channel", "supplier"):
        if passthrough in action:
            out[passthrough] = action[passthrough]
    # 规划面元数据（白名单 + 形状校验）：runner 会把 checked **替换**原规划动作，
    # 所以这些项必须在这里存活，否则执行面的预算闸/热 overlay 面会被静默丢掉。
    planned = {
        "budget_reservation": _planned_reservation(action.get("budget_reservation")),
        "budget_note": _planned_budget_note(action.get("budget_note")),
        "surface": _planned_surface(action.get("surface")),
        "overlay_entries": _planned_overlay_entries(action.get("overlay_entries")),
    }
    for name, value in planned.items():
        if value is not None:
            out[name] = value
    blocked_by = action.get("blocked_by")
    if blocked_by is not None:
        if not isinstance(blocked_by, str) or not blocked_by.strip():
            raise ActionInvalid("invalid_blocked_by")
        out["blocked_by"] = blocked_by.strip()
    out["action_id"] = _action_id(out)
    return out


def _entry_cursor(e):
    """证据游标＝该条目当前最大证据桶（同输入恒等，新证据才变）。"""
    frames = e.get("frames") or {}
    if frames:
        return str(max(int(f) for f in frames))
    return str(int(_to_num(e.get("since")) or 0))


def _entry_action(kind, e, reason, requires_human_confirm, *, scope=None, basis="unknown",
                  target=None, locator=None, allowlist=None):
    """条目级动作（finding/门级动作一律经 validate_action 归一并发 action_id）。"""
    channel_ids = []
    cid = _int_like(e.get("channel"))
    if cid is not None:
        channel_ids = [cid]
    station = e.get("station") or A6API_STATION
    scope = scope or ("channel" if channel_ids else "model")
    if scope in CHANNEL_SCOPES and station != A6API_STATION:
        scope = "model"  # 契约 §4：channel/supplier 作用域只属于 a6api
    if scope == "supplier" and e.get("supplier") is None:
        scope = "model"
    ref = ("model:{0}".format(e.get("model")) if e.get("channel") is None
           else _channel_key(e.get("model"), e.get("channel"), e.get("station")))
    raw = {
        "kind": kind, "scope": scope, "station_id": station,
        "provider_id": e.get("provider") or A6API_STATION,
        "model": e.get("model"), "supplier_id": e.get("supplier"),
        "channel_ids": channel_ids if scope == "channel" else [],
        "role_locator": locator, "target": target,
        "reason": reason, "evidence_refs": [ref], "evidence_ref": ref,
        "channel": e.get("channel"), "supplier": e.get("supplier"),
        "cost_basis": basis, "evidence_cursor": _entry_cursor(e),
        "allowlist": list(allowlist or []),
        "requires_human_confirm": bool(requires_human_confirm),
    }
    return validate_action(raw)


def _supplier_station(verdicts, sid):
    """供货商所属站（首个带该 supplier 的条目）；未知 → None。"""
    for e in verdicts["channels"].values():
        if str(e.get("supplier")) == str(sid):
            return e.get("station")
    return None


def _supplier_action(kind, sid, reason, requires_human_confirm, *, cursor, basis="unknown",
                     target=None, locator=None, cost_before=None, cost_after=None,
                     station=A6API_STATION):
    ref = "supplier:{0}".format(sid)
    raw = {"kind": kind, "scope": "supplier", "station_id": station,
           "provider_id": station, "model": None, "supplier_id": str(sid),
           "channel_ids": [], "role_locator": locator, "target": target,
           "reason": reason, "evidence_refs": [ref], "evidence_ref": ref,
           "supplier": sid, "cost_basis": basis, "evidence_cursor": str(cursor),
           "cost_before_usd": cost_before, "cost_after_usd": cost_after,
           "requires_human_confirm": bool(requires_human_confirm)}
    return validate_action(raw)


def _ladder_action(kind, reason, *, scope, model=None, supplier=None, station_id=None,
                   provider_id=None, target=None, locator=None, role=None, basis="unknown",
                   cursor="0", refs=None, allowlist=None, cost_before=None, cost_after=None,
                   target_node=None, roles=None, blocked_by=None, confirm=False):
    """阶梯动作（requires_human_confirm=confirm：默认 False=用户已授权自动执行）。

    `confirm=True` = **只提案**（private-code / 订阅绑定面的同模型异站，契约 §4.2）。
    仍须过契约校验。

    `target_node` = `context["targets"][key]` 的节点：给了就由它派生
    `target + role_locator + role`（switch 类的三件套必须同源，契约 §4.3）；派生失败
    （缺 provider/model/role）→ 不编造，直接对返回的 None 走 `swap_unavailable` 告警。
    `roles` = 允许的角色集合（None=不校验；role_swap 传 policy["cross_model_roles"]）。
    `blocked_by` 只出现在 finding 上（`swap_unavailable` 的原因说明），不参与 switch。
    """
    if target_node is not None:
        spec = _target_spec(target_node, roles=roles)
        if spec is None:
            return None
        target, locator, role = spec["target"], spec["locator"], spec["role"]
    elif kind in SWITCH_KINDS and (target is None or locator is None):
        # switch 缺 target/locator（未注入已登记替代）→ 返回 None，调用方发
        # swap_unavailable 告警；绝不编造 target/locator。
        return None
    if supplier is not None:
        ref = "supplier:{0}".format(supplier)
    elif model is not None:
        ref = "model:{0}".format(model)
    else:
        ref = "global"
    raw = {
        "kind": kind, "scope": scope, "station_id": station_id,
        "provider_id": provider_id, "model": model,
        "supplier_id": None if supplier is None else str(supplier),
        "channel_ids": [], "role_locator": locator, "role": role, "target": target,
        "reason": reason, "evidence_refs": list(refs or [ref]), "evidence_ref": ref,
        "supplier": supplier, "cost_basis": basis, "evidence_cursor": str(cursor),
        "allowlist": list(allowlist or []),
        "cost_before_usd": cost_before, "cost_after_usd": cost_after,
        "requires_human_confirm": bool(confirm),
    }
    if blocked_by is not None:
        raw["blocked_by"] = blocked_by
    try:
        return validate_action(raw)
    except ActionInvalid:
        if kind in SWITCH_KINDS:
            # 注入的 target/locator 非法（自指/越权）→ 不抛穿整个 gate 周期，
            # 返回 None 由调用方降级成 swap_unavailable 告警（fail-closed 且留审计）。
            return None
        raise


def _ctx(context, *path, default=None):
    """context 注入面读（KISS）：None 容错＋点路径取值（每级取 dict.get）。"""
    if context is None:
        return default
    node = context
    for seg in path:
        if not isinstance(node, dict):
            return default
        node = node.get(seg)
        if node is None:
            return default
    return node if node is not None else default


# ---------------------------------------------------------------- 已执行台账

def _switches(verdicts):
    """已执行动作台账（旧档/手造 verdicts 缺键 → 补空 dict）。"""
    sw = verdicts.get("switches")
    if not isinstance(sw, dict):
        sw = {}
        verdicts["switches"] = sw
    return sw


def _stamp_frame(value, policy):
    """执行时刻 → 帧（60min 桶）。接受帧号（小整数）/epoch 秒/ISO8601；无法解析 → None。

    调用方两种形态都存在：runner 传 `datetime.isoformat()`，测试与旧代码传帧号。
    数字 <100000 视为帧号（帧号是「小时序号」量级，epoch 秒 ≥1e9），其余按 epoch 秒折算。
    """
    minutes = max(int(policy["frame_minutes"]), 1)
    span = minutes * 60
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return int(num) if abs(num) < 100_000 else int(num // span)
    token = _text(value)
    if token is None:
        return None
    import datetime as _dt

    try:
        when = _dt.datetime.fromisoformat(token.replace("Z", "+00:00"))
    except ValueError:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=_dt.timezone.utc)
    return int(when.timestamp()) // span


def _is_applied(rec):
    """是否已证明执行（applied_at/applied_frame 任一存在；旧 last_frame 不算）。"""
    if not isinstance(rec, dict):
        return False
    return rec.get("applied_at") is not None or _to_num(rec.get("applied_frame")) is not None


def _switch_key(action):
    """台账键：model:<m> / station:<sid> / channel:<id> / supplier:<sid> / global。"""
    scope = action.get("scope")
    if scope == "model" and action.get("model"):
        return "model:{0}".format(action["model"])
    if scope == "station" and action.get("station_id"):
        return "station:{0}".format(action["station_id"])
    if scope == "supplier" and action.get("supplier_id"):
        return "supplier:{0}".format(action["supplier_id"])
    if scope == "channel" and action.get("channel_ids"):
        return "channel:{0}".format(",".join(str(c) for c in action["channel_ids"]))
    return "global"


def _overlay_window_facts(action) -> dict:
    """动作行 → 热 overlay 面的事实 `{"surface","overlay_expiries"}`；非 overlay → `{}`。

    台账（`switches`）必须能自己回答一个问题：**这条「已成功」的切换还在保护路由吗？**
    热 overlay 的有效期是分钟级（`overlay_ttl_s`，默认 1800s），而成功冷却说的是 24h。
    只记 `applied_at` 会让 planner 侧把「30 分钟前发布、早已过期」的 overlay 当成仍在
    生效的成功切换，于是不再发续租/重发，relay 就回到出故障的源站——用冷却把服务钉死
    在坏路上。这里把条目有效期一并落账，判据由消费者按 `expires_at` 自己算（闸不外推）。

    条目可来自动作行顶层（执行面结果行自描述）或其 `spec`（journal 形态）；时间解析
    失败/缺失 → 不落该条（缺证据不等于「永不过期」，消费者只按能证的部分判）。
    """
    def _entries(source):
        raw = (source or {}).get("overlay_entries")
        return [e for e in raw if isinstance(e, dict)] if isinstance(raw, list) else []

    spec = action.get("spec") if isinstance(action.get("spec"), dict) else {}
    surface = _text(action.get("surface")) or _text(spec.get("surface"))
    if surface != "hot_route":
        return {}
    entries = _entries(spec) or _entries(action)
    if not entries:
        return {"surface": "hot_route", "overlay_expiries": []}
    try:
        from scripts.libs import hot_route
    except Exception:  # noqa: BLE001 — 缺依赖只丢有效期事实（不炸唯一台账写者）
        return {"surface": "hot_route"}
    expiries = []
    for entry in entries:
        stamp = hot_route.parse_iso(entry.get("expires_at"))
        if stamp is not None:
            expiries.append(float(stamp.timestamp()))
    return {"surface": "hot_route", "overlay_expiries": sorted(expiries)}


def record_switch_applied(verdicts, action, *, applied_at, evidence_cursor):
    """**唯一**成功台账写者：只收真实 apply 且读回通过的动作（§3.1）。

    写 `{action_id, level, applied_at, applied_frame, evidence_cursor, reason, target}`；
    `applied_at` 原样保留（审计），`applied_frame` 是冷却判据用的 60min 帧号。提案
    （dry_run/deferred/失败/预算拒绝/no_change）永不进入本台账，因此不产生成功冷却。
    热 overlay 动作另带 `surface`/`overlay_expiries`（见 `_overlay_window_facts`）：
    冷却判据据此把「分钟级保护窗口」与「24h 切换冷却」分开。
    """
    act = validate_action(action, policy_revision=_text(action.get("policy_revision")) or "")
    if act["kind"] not in EXECUTABLE_KINDS:
        raise ActionInvalid("finding_not_appliable:{0}".format(act["kind"]))
    frame = _stamp_frame(applied_at, _policy())
    if frame is None:
        raise ActionInvalid("invalid_applied_at:{0!r}".format(applied_at))
    rec = {
        "action_id": act["action_id"],
        "level": act["kind"],
        "applied_at": applied_at,
        "applied_frame": int(frame),
        "evidence_cursor": _text(evidence_cursor) or act["evidence_cursor"],
        "reason": act["reason"],
        "target": act["target"],
    }
    window = _overlay_window_facts(action)
    if window:
        rec.update(window)
    _switches(verdicts)[_switch_key(act)] = rec
    return rec


def _applied_journal_actions():
    """journal 里代表「真实生效」的动作名（单一真源：`autopilot.SWITCH_APPLIED_ACTIONS`）。

    `billing_autopilot` 顶层 import 本模块（决策核），这里只能**局部** import 破环；取不到
    （循环未完成/缺模块）时退回同值的最小子集：模板面 `apply_switch` + 热 overlay 面
    `route_overlay_applied`。绝不在这里另立第三套动作名单。
    """
    try:
        from scripts.libs import billing_autopilot as _autopilot
        names = getattr(_autopilot, "SWITCH_APPLIED_ACTIONS", None)
    except Exception:  # noqa: BLE001 — 循环/缺依赖都退回本地同值集合
        names = None
    return tuple(names) if names else ("apply_switch", "route_overlay_applied")


def _journal_matches(row, level, key, reason):
    """journal 行是否证明该旧台账项真的执行过（applied 动作 ∧ ok=true ∧ 同目标/理由）。

    applied 动作面＝`SWITCH_APPLIED_ACTIONS`（模板面 `apply_switch` ∨ 热 overlay 面
    `route_overlay_applied`）：只认模板面会把「热 overlay 真执行过」的旧台账误判成未执行
    并挪进 legacy_unexecuted（下次 tick 重复同一动作、白吃预算）。
    """
    if not isinstance(row, dict):
        return False
    if str(row.get("action") or "") not in _applied_journal_actions():
        return False
    if row.get("ok") is not True:
        return False
    row_level = str(row.get("level") or row.get("kind") or "")
    if row_level and row_level != level:
        return False
    if key.startswith("model:"):
        target_model = _text(row.get("model"))
        if target_model is not None and target_model != key.split(":", 1)[1]:
            return False
    elif key.startswith("station:"):
        target_station = _text(row.get("station_id")) or _text(row.get("supplier"))
        if target_station is not None and target_station != key.split(":", 1)[1]:
            return False
    elif key.startswith("supplier:"):
        target_supplier = _text(row.get("supplier_id")) or _text(row.get("supplier"))
        if target_supplier is not None and target_supplier != key.split(":", 1)[1]:
            return False
    reasons = row.get("reasons")
    if isinstance(reasons, (list, tuple)):
        row_reasons = [str(r) for r in reasons]
    else:
        row_reasons = [_text(row.get("reason"))] if _text(row.get("reason")) else []
    if reason and row_reasons and str(reason) not in row_reasons:
        return False
    return True


def migrate_legacy_switches(verdicts, journal_rows):
    """启动幂等迁移：旧 `switches`（提案即落账的假执行）按 journal 事实对齐。

    - 有 journal 匹配（applied 动作 ∧ ok=true ∧ 同目标/理由）→ 归一为已执行形态。
    - 无匹配 → 移入 `verdicts["legacy_unexecuted"]`（不再占冷却），追加幂等标记
      `migration:<旧key>:<last_frame>`。
    - 已是执行形态（applied_at）→ 保留不动；重复调用不重复追加标记。
    返回 `{"verified": [...], "moved": [...], "migrations": [...]}`。
    """
    sw = _switches(verdicts)
    legacy = verdicts.setdefault("legacy_unexecuted", {})
    marks = verdicts.setdefault("migrations", [])
    if not isinstance(marks, list):
        marks = []
        verdicts["migrations"] = marks
    rows = [r for r in (journal_rows or []) if isinstance(r, dict)]
    verified, moved = [], []
    for key in sorted(sw):
        rec = sw[key]
        if _is_applied(rec):
            continue  # 已是执行台账
        level = str(rec.get("level") or "")
        reason = _text(rec.get("reason")) or ""
        last = int(_to_num(rec.get("last_frame")) or 0)
        match = next((r for r in rows if _journal_matches(r, level, key, reason)), None)
        if match is not None:
            frame = _stamp_frame(match.get("frame"), _policy())
            sw[key] = {
                "action_id": _text(match.get("action_id")) or "",
                "level": level,
                "applied_at": match.get("frame") if match.get("frame") is not None else last,
                "applied_frame": int(last if frame is None else frame),
                "evidence_cursor": _text(match.get("evidence_cursor")) or str(last),
                "reason": reason,
                "target": match.get("target"),
            }
            verified.append(key)
        else:
            legacy[key] = {"level": level, "last_frame": last, "reason": reason,
                           "state": "unexecuted"}
            del sw[key]
            moved.append(key)
        marker = "migration:{0}:{1}".format(key, last)
        if marker not in marks:
            marks.append(marker)
    return {"verified": verified, "moved": moved, "migrated": moved,
            "migrations": list(marks)}


def _overlay_window_record(rec) -> bool:
    """台账项是否代表**热 overlay** 面（分钟级有效期，续租由执行器判存活）。

    `record_switch_applied` 落 `surface="hot_route"`（+ `overlay_expiries`）；旧档无该字段
    → False（按冷切换冷却处理，行为不变）。
    """
    if not isinstance(rec, dict):
        return False
    return str(rec.get("surface") or "") == "hot_route"


def _cooldown_active(rec, now, policy):
    """成功动作冷却判据（只认已证明执行的台账项；旧 last_frame 不产生冷却）。

    热 overlay 面**不吃这份冷却**：它的保护窗口是 `overlay_ttl_s`（默认 1800s），
    到期后是否需要再发布（续租/重发）只能由执行器按 hot-route.json 的实时存活判定；
    拿 24h 切换冷却把同一目标挡回去，TTL 一过 relay 就回到出故障的源站且当日不许再发。
    所以这里放行的是「让执行器看到同一目标」，不是「重复改一次配置」——执行器对仍有效
    的条目只 skip（零写入、零预留），对变更目标仍走完整预算/冷却闸。
    """
    if not _is_applied(rec):
        return False
    if _overlay_window_record(rec):
        return False
    frame = _to_num(rec.get("applied_frame"))
    if frame is None:
        frame = _stamp_frame(rec.get("applied_at"), policy)
    if frame is None:
        return False
    frame = int(frame)
    if now <= frame:
        return True  # 同帧二次/时间回退：幂等
    return (now - frame) < int(policy["switch_cooldown_frames"])


def _post_switch(context, action_id):
    if not action_id:
        return None
    node = _ctx(context, "post_switch", action_id)
    return node if isinstance(node, dict) else None


def _upgrade_ready(node, policy):
    """切换后升级判据：≥N 个不同 60min 桶 ∧ 仍命中同一谓词。"""
    if not isinstance(node, dict) or node.get("still_matching") is not True:
        return False
    buckets = node.get("buckets")
    if not isinstance(buckets, (list, tuple)):
        return False
    return len({str(b) for b in buckets}) >= int(policy["post_switch_buckets"])


def _mark_observation(rec, node):
    """诊断标注（不是成功冷却）：无新目标流量=awaiting_evidence，有桶=observing。"""
    if not isinstance(rec, dict):
        return
    buckets = (node or {}).get("buckets") if isinstance(node, dict) else None
    rec["observation"] = "observing" if buckets else "awaiting_evidence"


# ---------------------------------------------------------------- 阶梯（L2/L3/L4）

def _model_entries(verdicts, model, station=None):
    """charge 渠道视图条目（渠道状态/名单/价格可比证据面）。

    `station=None` 不筛（旧调用面/单站数据）；给了站就**只**取该站的条目——两站同名
    模型的实付/cmp 证据绝不互相累加。
    """
    return [e for e in (verdicts.get("channels") or {}).values()
            if e.get("model") == model and _entry_in_station(e, station)]


def _model_route_entries(verdicts, model, station=None):
    """route 视图条目（请求数/缓存/被动身份证据面；没有渠道身份）。"""
    return [e for e in (verdicts.get("models") or {}).values()
            if e.get("model") == model and _entry_in_station(e, station)]


def _model_all_entries(verdicts, model, station=None):
    """该模型两个视图的全部条目（证据门槛只看量，动作身份另行精确化）。"""
    return (_model_entries(verdicts, model, station)
            + _model_route_entries(verdicts, model, station))


def _model_stations(verdicts, model):
    """该模型在证据面出现过的站（排序稳定；缺 station 的旧条目按 a6api 计）。"""
    stations = {_entry_station(e) for e in _model_all_entries(verdicts, model)}
    return sorted(stations)


def _agg_reqs(entries):
    """聚合 7d 请求数（阶梯证据门槛口径）：**按视图择一**，绝不把 route+charge 相加。

    同一请求会同时留下 route 证据（请求级真源）与 charge 证据（账单行）；把两者的请求数
    相加就是把 1 个请求算成 2，从而放大门槛通过率。口径：route 视图优先，缺 route 才
    回退 charge 视图；只有 `reqs_7d`（旧档/手造条目，已是单视图值）的条目归 route 侧兜底。
    """
    route = charge = legacy = 0
    for e in entries or []:
        ev = (e or {}).get("evidence") or {}
        r = int(_to_num(ev.get("route_reqs")) or 0)
        c = int(_to_num(ev.get("charge_reqs")) or 0)
        route += r
        charge += c
        if not r and not c:
            legacy += int(_to_num(ev.get("reqs_7d")) or 0)
    return (route + legacy) or charge


def _model_evidence_ok(verdicts, policy, model, station=None):
    """model 级证据门槛：该站聚合请求数 ≥ reqs_min（低流量 model 不参与阶梯判据）。"""
    return _agg_reqs(_model_all_entries(verdicts, model, station)) >= int(policy["reqs_min"])


def _station_evidence_ok(verdicts, policy, sid, storms=None):
    """station 级证据门槛：该站聚合请求数 ≥ reqs_min，或已由欠费风暴坐实。

    debt_storm 的「量」证据是多渠道账本欠费事件计数（非流量抽样）：渠道数已达
    station_debt_channels 时再叠请求量门槛，会把「N 个渠道陷入欠费」的既证事实
    用低流量商家的 reqs 数据作废——故 storms 命中即视为证据充足。
    站归属认 entry.station（operator uid），回退 entry.supplier（旧账单行口径）。
    """
    if storms and str(sid) in {str(k) for k in storms}:
        return True
    entries = [e for e in _all_entries(verdicts)
               if str(e.get("supplier")) == str(sid) or str(e.get("station")) == str(sid)]
    return _agg_reqs(entries) >= int(policy["reqs_min"])


def _pool_exhausted(verdicts, policy, model, station=None):
    """L2 判据一：model 在该站的池耗尽——该站有渠道条目且全部 state ∈ BLOCK_STATES，
    且该站聚合请求数（视图择一）≥ reqs_min（无足量真实用量不判池耗尽：低流量/单渠道
    unlisted 的 hold 属审计缺口，不是舞弊证据）。
    `station=None` = 旧的全量口径（单站数据下与按站完全一致）。"""
    entries = _model_entries(verdicts, model, station)
    if not entries:
        return False
    if _agg_reqs(_model_all_entries(verdicts, model, station)) < int(policy["reqs_min"]):
        return False
    return all(e.get("state") in BLOCK_STATES for e in entries)


def _model_price_signal(verdicts, policy, model, station=None):
    """L2 判据二：价格信号（返回 (reason, cost_basis) 或 None）。

    只按**单个站**的可比证据聚合（`station=None` = 旧全量口径）：两站同名模型的
    cmp_settled/cmp_expected 相加会造出一个两边都不成立的比值。可比（settled 实付口径）
    足量 + 两桶确认 → price_deviation；`price_drift`（input-only 解释口径）**不在这里
    出信号**——它只作 alert/低样本 watch 观测，绝不驱动换路或跳闸。
    """
    entries = _model_entries(verdicts, model, station)
    cmp_reqs = sum(int(_to_num(e["evidence"].get("cmp_reqs")) or 0) for e in entries)
    cmp_settled = sum(float(_to_num(e["evidence"].get("cmp_settled_usd")) or 0.0)
                      for e in entries)
    cmp_expected = sum(float(_to_num(e["evidence"].get("cmp_expected_usd")) or 0.0)
                       for e in entries)
    buckets = set()
    for e in entries:
        for frame in e["evidence"].get("cmp_drift_frames") or []:
            buckets.add(int(frame))
    if cmp_reqs >= int(policy["reqs_min"]) and cmp_settled >= float(policy["spend_min_usd"]) \
            and cmp_expected > 0:
        ratio = cmp_settled / cmp_expected
        error_ok = (cmp_settled - cmp_expected) > max(
            policy["price_error_pct"] * cmp_expected, policy["price_error_usd"])
        if ratio > policy["integrity_ratio"] and error_ok \
                and len(buckets) >= int(policy["cmp_confirm_frames"]):
            return ("price_deviation_{0:.2f}x".format(ratio), "settled")
    return None


def _station_debt_storm(verdicts, policy, now):
    """L3 判据一：同一站/供应商 24h 窗内的欠费证据。

    两个足证口径（取先满足者）：
    - 不同**渠道数** ≥ station_debt_channels（账单侧 channel，传统口径）；
    - 不同**模型数** ≥ station_debt_models（计划 §3.3「多模型足证」：被动 routing
      行没有 channel，只有 402 + station/model，因此多模型是站级可观测的等效证据）。
    站身份优先取 entry["station"]（apply_events 由 provider/carrier uid 给出），
    回退 entry["supplier"]（旧账单行口径）。
    """
    need_ch = int(policy.get("station_debt_channels") or 0)
    need_md = int(policy.get("station_debt_models") or 0)
    if need_ch <= 0 and need_md <= 0:
        return {}
    window = int(24 * 60 / max(int(policy["frame_minutes"]), 1))
    seen: dict[str, dict[str, set]] = {}
    for e in _all_entries(verdicts):
        sid = e.get("station") or e.get("supplier")
        last = _to_num(e.get("last_debt_frame"))
        if sid is None or last is None:
            continue
        if 0 <= now - int(last) <= window:
            slot = seen.setdefault(str(sid), {"channels": set(), "models": set()})
            cid = _int_like(e.get("channel"))
            if cid is not None:  # route 条目/provider 级条目没有渠道维度，不充数
                slot["channels"].add(cid)
            if e.get("model") is not None:
                slot["models"].add(e.get("model"))
    out = {}
    for sid, slot in seen.items():
        ch, md = len(slot["channels"]), len(slot["models"])
        if need_ch > 0 and ch >= need_ch:
            out[sid] = ch
        elif need_md > 0 and md >= need_md:
            out[sid] = md
    return out


def _supplier_blacklisted(verdicts, policy, now):
    """L3 判据二：suppliers[sid].blacklist_events 7d 窗内计数（出池/隔离事件）
    ≥supplier_blacklist_channels → {sid(str): 事件数}。"""
    need = int(policy["supplier_blacklist_channels"])
    if need <= 0:
        return {}
    window = int(policy["supplier_window_days"] * 24 * 60 / max(int(policy["frame_minutes"]), 1))
    out = {}
    for sid in sorted(verdicts.get("suppliers") or {}, key=str):
        events = (verdicts["suppliers"][sid] or {}).get("blacklist_events") or {}
        live = 0
        for frame in events.values():
            f = _to_num(frame)
            if f is not None and now - int(f) <= window:
                live += 1
        if live >= need:
            out[str(sid)] = live
    return out


def _role_locator_of(role):
    """角色绑定定位（§4.2 单 role locator）：modelRoles.<role>。"""
    token = _text(role)
    if token is None:
        return None
    return {"path": "modelRoles.{0}".format(token), "kind": "role", "name": token,
            "parent": None}


def _targets_of(context):
    """`context["targets"]`：阶梯动作的 target/locator 注入面（缺 → 空表）。"""
    targets = _ctx(context, "targets")
    return targets if isinstance(targets, dict) else {}


LOCATOR_KIND_ORDER = ("role", "agent")


def _bindings_table(context):
    """`context["binding_roles"]`：None=旧路径（未注入）；dict（含空表）=严格路径。

    runner 每轮按当前 env 可写 config 只读投影注入（`{model: [{role,parent,provider,
    locator}]}`）。键在场即「绑定真源已知」：动作 role/locator 只能取自这里，取不到就不发
    switch（只发 swap_unavailable + blocked_by），绝不按角色名反推模型绑定。
    """
    table = _ctx(context, "binding_roles", default=None)
    return table if isinstance(table, dict) else None


def _safe_locator(value):
    """宽松 locator 归一（坏形态 → None，不抛）：读注入面，不校验动作。"""
    try:
        return _role_locator(value)
    except ActionInvalid:
        return None


def binding_rows(binding_roles, model, *, allow_roles=None, prefer_roles=None,
                 cross_model=False, provider_models=None):
    """`binding_roles[model]` → 有序绑定行 `[{role,parent,name,provider,locator}]`。

    `role` = **绑定名**（`_role_of` 同口径：`modelRoles.<name>` / `<host>.agentModelOverrides.
    <name>` 都取 name）。**父作用域不继承**——旧实现让 agent 绑定冒充父角色 `task`，
    于是 `task.agentModelOverrides.oracle-astra` 命中 `cross_model_allow["task"]`，
    oracle/private-code/scout 全被自动换模型（2026-11-15 P0）。
    `allow_roles` 非 None → 只留绑定名 ∈ allow_roles（role_swap 的显式授权门）；
    `prefer_roles` → 仅排序优先（不改可接受性）；
    `cross_model=True` → 再按 `cross_model_block` 剔除硬 deny 面（oracle-/private-code-/
    reviewer/vision 前缀，以及 `provider_models` 里查不到的订阅/未登记 provider）。
    排序确定性（prefer → role 面优先 → parent/name）保证同输入同 action_id（幂等）。
    """
    table = binding_roles if isinstance(binding_roles, dict) else {}
    rows = table.get(model)
    allowed = {str(r) for r in allow_roles} if allow_roles is not None else None
    prefer = {str(r) for r in (prefer_roles or ())}
    out = []
    for raw in rows or []:
        if not isinstance(raw, dict):
            continue
        locator = _safe_locator(raw.get("locator"))
        if locator is None:
            continue
        role = _role_of(None, locator)
        if role is None:
            continue
        if allowed is not None and role not in allowed:
            continue
        provider = _provider_text(raw.get("provider"))
        if cross_model and cross_model_block(
                role, provider=provider, provider_models=provider_models) is not None:
            continue
        out.append({"role": role, "parent": locator.get("parent"),
                    "name": locator["name"], "provider": provider,
                    "locator": locator})

    def _key(row):
        kind = row["locator"]["kind"]
        return (row["role"] not in prefer,
                LOCATOR_KIND_ORDER.index(kind) if kind in LOCATOR_KIND_ORDER else 9,
                row["parent"] or "", row["name"])

    return sorted(out, key=_key)


def select_binding(binding_roles, model, *, allow_roles=None, prefer_roles=None,
                   cross_model=False, provider_models=None):
    """该模型唯一选中的绑定行（无 → None：调用方降级 swap_unavailable，绝不猜）。"""
    rows = binding_rows(binding_roles, model, allow_roles=allow_roles,
                        prefer_roles=prefer_roles, cross_model=cross_model,
                        provider_models=provider_models)
    return rows[0] if rows else None


def cross_denied_reason(binding_roles, model, *, provider_models=None):
    """该模型是否有**被硬 deny 的绑定面** → `cross_model_denied` / `no_binding_for_model`。

    只用于 `swap_unavailable` 的 `blocked_by` 归因（「有绑定但不允许换」与「根本没有绑定」
    是两种根因，混成一句话会让运维查错方向）；不改变任何动作的可执行性。
    """
    table = binding_roles if isinstance(binding_roles, dict) else {}
    for raw in table.get(model) or []:
        if not isinstance(raw, dict):
            continue
        role = _role_of(None, _safe_locator(raw.get("locator")))
        if role is None:
            continue
        if cross_model_block(role, provider=_provider_text(raw.get("provider")),
                             provider_models=provider_models) is not None:
            return "cross_model_denied"
    return "no_binding_for_model"


def _target_node(context, policy, key):
    """targets 节点读取：context 注入优先，policy["swap_targets"] 只是旧兜底。"""
    node = _targets_of(context).get(key)
    if not isinstance(node, dict):
        node = _ctx(policy, "swap_targets", key)
    return node if isinstance(node, dict) else None


def _target_only(node):
    """targets 节点 → `{provider_id, model}`（**不要求 role**；坏形态 → None，不抛）。

    绑定真源在场时 role/locator 由 `binding_roles` 里的真实绑定决定，target 只校验
    provider/model 完整性（旧路径仍走 `_target_spec` 的 role 派生）。
    """
    if not isinstance(node, dict):
        return None
    try:
        return _target({"provider_id": node.get("provider_id"),
                        "model": node.get("model")})
    except ActionInvalid:
        return None


def _target_spec(node, *, roles=None):
    """targets 节点 → `{target, locator, role}`（缺项/不合法 → None，绝不编造）。

    两种 locator 来源：
    - 节点显式带 `locator`（绑定真源注入：`binding_roles` 选出的真实绑定）→ 原样用；
    - 否则按单 role 的两个绑定面派生（§4.3 分别定位，一个动作只带一个）：
      model 级 `modelRoles.<role>`（kind=role, parent=None）；agent 级
      `<role>.agentModelOverrides.<agent>`（kind=agent, parent=<role>；节点没写 role 时
      宿主段就是 `task`）。两种面的**角色都是绑定名**：agent 面的角色是 `<agent>`，
      不是宿主 `task`（父作用域不继承）。
    `roles` 非 None 时要求绑定名 ∈ roles（role_swap 的显式 allowlist 判据面）。
    """
    if not isinstance(node, dict):
        return None
    provider_id, model = _text(node.get("provider_id")), _text(node.get("model"))
    if not provider_id or not model:
        return None
    injected = _safe_locator(node.get("locator"))
    if injected is not None:
        role = _role_of(None, injected)
        if role is None:
            return None
        if roles is not None and role not in {str(r) for r in roles}:
            return None
        return {"target": {"provider_id": provider_id, "model": model},
                "locator": injected, "role": role}
    role = _text(node.get("role"))
    agent = _text(node.get("agent"))
    if agent is not None:
        host = role or "task"
        locator = {"path": "{0}.agentModelOverrides.{1}".format(host, agent),
                   "kind": "agent", "name": agent, "parent": host}
        role = agent
    else:
        locator = _role_locator_of(role)
        if locator is None:
            return None
    if roles is not None and role not in {str(r) for r in roles}:
        return None
    return {"target": {"provider_id": provider_id, "model": model},
            "locator": locator, "role": role}


def _station_providers(context):
    """context 注入的 station→models.yml provider 块名投影（缺 → 空表；绝不猜）。

    接受 `{"<sid>": ["A6API"]}`、`{"<sid>": {"provider_ids": [...]}}` 或回退表 v2 的
    `{"stations": {sid: {...}}}` 形态（即 context["stations"]）。块名**只认字符串**：
    嵌套 list/任意对象不会被 `str()` 成 `"['A6API']"`（那会让动作 provider_id 永不适配）。
    """
    table = _ctx(context, "station_providers")
    if not isinstance(table, dict):
        table = _ctx(context, "stations")
    out: dict[str, list[str]] = {}
    if not isinstance(table, dict):
        return out
    for sid, decl in table.items():
        ids = decl.get("provider_ids") if isinstance(decl, dict) else decl
        if not isinstance(ids, (list, tuple)):
            continue
        blocks = [b.strip() for b in ids if isinstance(b, str) and b.strip()]
        if blocks:
            out[str(sid)] = blocks
    return out


def _provider_text(value):
    """provider 身份取值：只认字符串（list/dict/数字一律 None，不做 `str()` 造值）。"""
    return value.strip() if isinstance(value, str) and value.strip() else None


def _provider_block(providers, value):
    """station uid / provider 名 → models.yml provider 块名（无投影则原样返回）。

    动作 `provider_id` 必须是 models.yml 块名（执行器按块名查 registry）；事件里常是
    operator uid（a6api）→ 由注入的 station→provider_ids 投影成块名（A6API）。没有投影
    就原样保留，绝不凭直觉拼写块名；**投影存在但多块**（bytecat/mify 这类并站）→ None：
    判不出源块就不发身份，绝不取首个块充数。
    """
    token = _provider_text(value)
    if token is None:
        return None
    if any(token in blocks for blocks in (providers or {}).values()):
        return token  # 已经是块名
    blocks = (providers or {}).get(token)
    if not blocks:
        return token
    return blocks[0] if len(blocks) == 1 else None


def _source_provider(entries, providers):
    """源 provider 块名：条目自带的 provider 投影优先（多块站不能瞎取首个）。"""
    for e in entries or []:
        token = _provider_text(e.get("provider"))
        if token is None:
            continue
        block = _provider_block(providers, token)
        if block is not None:
            return block
    return None


def _model_provider(context, model, sid=None):
    """`context["model_providers"][model]` → 该模型当前所在的 provider 块名。

    只认字符串块名；给了 sid 且站投影在场时，块必须属于该站（跨站声明=不可信 → None）。
    """
    table = _ctx(context, "model_providers", default=None)
    block = _provider_text(table.get(model)) if isinstance(table, dict) else None
    if block is None:
        return None
    blocks = _station_providers(context).get(str(sid)) if sid is not None else None
    if blocks and block not in blocks:
        return None
    return block


def _action_provider(context, model, sid=None, entries=None):
    """动作源 provider 块名（station/role 动作的身份面）：绑定投影 → 证据 → 单块站。

    绑定投影（`context["model_providers"][model]`）最权威：它就是该模型当前所在块；
    证据里的 provider 通常只是 carrier uid（多块站时 `_provider_block` 判不出 → 跳过）。
    三级都判不出（多块站且无该模型的绑定投影）→ None：宁可身份缺省，也不写错块名
    （错的块名会让执行器改错面/电路永不命中）。
    """
    providers = _station_providers(context)
    return (
        _model_provider(context, model, sid)
        or _source_provider(entries, providers)
        or _provider_block(providers, sid)
    )


def _station_model_entries(verdicts, sid, model):
    """(站, 模型) 的条目面（channels + models 两容器；站身份回退 supplier）。"""
    return [e for e in _all_entries(verdicts)
            if e.get("model") == model
            and str(e.get("station") or e.get("supplier")) == str(sid)]


def _pooled_target_node(pooled, model):
    """`station:<sid>` 声明形态归一：单节点（模型必须同源）或 {model: node} 映射。"""
    if not isinstance(pooled, dict):
        return None
    if _text(pooled.get("provider_id")) or _text(pooled.get("model")):
        return pooled if _text(pooled.get("model")) == model else None
    node = pooled.get(model)
    return node if isinstance(node, dict) else None


def _station_swap_target(context, policy, sid, model, *, require_role=True):
    """L3 单模型换站目标（同模型等价异站；绝不编造，跨模型 target 不冒名）。

    键优先级：`station:<sid>:<model>`（按模型展开的显式声明）→ `station:<sid>`
    （单节点或 model→node 映射）→ `model:<model>`（同模型才算）。任何一级都要求
    `target.model == model`：station_swap 的语义是「同模型换站」，异模型属于 role_swap。
    `require_role=False`（绑定真源在场）：只校验 target（provider/model + 同模型），
    locator/role 由调用方从该模型的真实绑定里选——节点不必自带 role。
    """
    node = _target_node(context, policy, "station:{0}:{1}".format(sid, model))
    if node is None:
        node = _pooled_target_node(_target_node(context, policy,
                                                "station:{0}".format(sid)), model)
    if node is None:
        model_node = _target_node(context, policy, "model:{0}".format(model))
        node = model_node if _text((model_node or {}).get("model")) == model else None
    target = _target_only(node)
    if target is None or target["model"] != model:
        return None
    spec = _target_spec(node)
    if spec is None:
        return None if require_role else {"target": target, "locator": None, "role": None}
    return spec


def _station_models(verdicts, policy, now, sid):
    """该站受影响模型＝24h 欠费证据 ∪ 7d 出池/隔离事件（station_swap 按模型展开的真源）。"""
    window = int(24 * 60 / max(int(policy["frame_minutes"]), 1))
    bwindow = int(policy["supplier_window_days"] * 24 * 60
                  / max(int(policy["frame_minutes"]), 1))
    models = set()
    for e in _all_entries(verdicts):
        if str(e.get("station") or e.get("supplier")) != str(sid):
            continue
        last = _to_num(e.get("last_debt_frame"))
        if last is not None and 0 <= now - int(last) <= window and e.get("model"):
            models.add(str(e["model"]))
    events = ((verdicts.get("suppliers") or {}).get(sid) or {}).get("blacklist_events") or {}
    for key, frame in events.items():
        f = _to_num(frame)
        if f is None or now - int(f) > bwindow:
            continue
        model = str(key).split(":", 1)[0]
        if model and model != "None":
            models.add(model)
    return sorted(models)


def _station_cursor(verdicts, now, sid):
    """站级证据游标＝该站最近证据帧（同证据恒等 → 同 action_id 幂等，新证据才变）。"""
    frames = []
    for e in _all_entries(verdicts):
        if str(e.get("station") or e.get("supplier")) != str(sid):
            continue
        last = _to_num(e.get("last_debt_frame"))
        if last is not None:
            frames.append(int(last))
        for frame in (e.get("frames") or {}):
            val = _to_num(frame)
            if val is not None:
                frames.append(int(val))
    events = ((verdicts.get("suppliers") or {}).get(sid) or {}).get("blacklist_events") or {}
    for frame in events.values():
        val = _to_num(frame)
        if val is not None:
            frames.append(int(val))
    return str(max(frames) if frames else now)


def _model_cursor(verdicts, model, station=None):
    """模型级证据游标（按站取：动作身份所属站的证据帧，跨站证据不参与）。"""
    cursors = [_entry_cursor(e) for e in _model_all_entries(verdicts, model, station)]
    return str(max((int(c) for c in cursors), default=0))


def _current_station(context, model):
    """当前绑定的 provider 块所属站（context 的 station→provider 投影可证时才返回）。"""
    block = _model_provider(context, model)
    if block is None:
        return None
    for sid, blocks in _station_providers(context).items():
        if block in blocks:
            return sid
    return None


def _model_signal(verdicts, policy, context, model):
    """该模型的 L2 信号（**按站独立判定**）→ (station, reason, basis) 或 None。

    每站只用该站自己的证据（池耗尽/可比价格），两站数字绝不相加。多个站同时命中时
    优先「当前绑定所在站」（动作源身份必须对得上真实流量），否则按站名排序取首个
    （确定性输入 → 确定性 action_id）。`price_drift` 不参与（见 `_model_price_signal`）。
    """
    signals = []
    for station in _model_stations(verdicts, model):
        if _pool_exhausted(verdicts, policy, model, station):
            signals.append((station, "pool_exhausted", "unknown"))
            continue
        sig = _model_price_signal(verdicts, policy, model, station)
        if sig is not None:
            signals.append((station, sig[0], sig[1]))
    if not signals:
        return None
    current = _current_station(context, model)
    for row in signals:
        if current is not None and row[0] == current:
            return row
    return signals[0]


def _ladder_models(verdicts, policy, context, now):
    """L2 段：per-model role_swap；已执行且仍在冷却窗内 → 看 post_switch 双桶证据升级。

    提案本身不写台账（不占成功冷却）；无已登记替代 → swap_unavailable 告警。
    判据面按站独立（`_model_signal`）：命中证据属于哪个站，动作的 station/provider
    身份就取哪个站——两站同名模型的实付/cmp 绝不合并成一个比值。
    动作身份三件套（target + role_locator + provider 块名）同源取自
    `context["targets"][model:<m>]` 与注入的 station→provider 投影；缺项绝不编造。
    """
    out = []
    sw = _switches(verdicts)
    models = sorted({e.get("model") for e in _all_entries(verdicts)
                     if e.get("model") is not None})
    for model in models:
        picked = _model_signal(verdicts, policy, context, model)
        if picked is None:
            continue
        station, reason, basis = picked
        entries = _model_entries(verdicts, model, station)
        key = "model:{0}".format(model)
        rec = sw.get(key)
        cursor = _model_cursor(verdicts, model, station)
        provider = _action_provider(context, model, station, entries)
        if _cooldown_active(rec, now, policy):
            if rec.get("level") == "breaker":
                continue  # 已跳闸且冷却窗内：不重复
            node = _post_switch(context, rec.get("action_id"))
            if _upgrade_ready(node, policy) and _model_evidence_ok(
                    verdicts, policy, model, station):
                action = _ladder_action(
                    "breaker", "role_swap_ineffective", scope="model", model=model,
                    station_id=station, provider_id=provider, cursor=cursor)
                if action is not None:
                    out.append(action)
            else:
                _mark_observation(rec, node)
            continue
        node = _target_node(context, policy, "model:{0}".format(model))
        bindings = _bindings_table(context)
        blocked_by = None
        if bindings is None:
            # 旧路径：locator 由 target 节点的 role 派生（未注入绑定真源时语义不变）
            action = _ladder_action(
                "role_swap", reason, scope="model", model=model, station_id=station,
                provider_id=provider, basis=basis, cursor=cursor, target_node=node,
                roles=policy.get("cross_model_roles") or ())
            if action is None:
                blocked_by = "no_legal_target"
        else:
            # 严格路径：role/locator **只能**取该模型的真实绑定（缺绑定先判，根因更准）；
            # target 来自注入节点（只校验 provider/model）。role_swap 额外过硬 deny：
            # 绑定名 oracle-/private-code-/reviewer/vision、订阅/未登记 provider 一律不出。
            choice = select_binding(
                bindings, model,
                allow_roles=policy.get("cross_model_roles") or (),
                prefer_roles=policy.get("cross_model_roles") or (),
                cross_model=True,
                provider_models=_ctx(context, "provider_models", default=None))
            target = _target_only(node)
            if choice is None:
                # 有绑定但被硬 deny（cross_model_denied）≠ 根本没有绑定，blocked_by 分开
                action = None
                blocked_by = cross_denied_reason(
                    bindings, model,
                    provider_models=_ctx(context, "provider_models", default=None))
            elif target is None:
                action, blocked_by = None, "no_legal_target"
            else:
                action = _ladder_action(
                    "role_swap", reason, scope="model", model=model, station_id=station,
                    provider_id=provider, basis=basis, cursor=cursor,
                    target=target, locator=choice["locator"], role=choice["role"])
                if action is None:
                    blocked_by = "action_invalid"
        if action is None:
            # 缺已登记替代 / 无真实绑定 / 动作非法：只告警，绝不编造 target/locator
            out.append(_swap_unavailable(scope="model", sid=station, model=model,
                                         provider=provider, cursor=cursor,
                                         blocked_by=blocked_by))
            continue
        out.append(action)
    return out


def _ladder_stations(verdicts, policy, context, now):
    """L3 段：**按模型展开**的 station_swap（每受影响模型一条动作）。

    站级判据（debt_storm / supplier_blacklisted）只回答「哪个站出事」，动作必须精确到
    模型 + 单 role locator + 同模型等价异站 target —— 一条 station_swap 只改一个模型
    引用的那条绑定，不再按裸 station 批量换掉所有角色（配置错误影响面最小化）。
    无合法 target → 只发 swap_unavailable 告警（绝不编造）。
    已执行且冷却窗内 → post_switch 双桶证据升级（per-model 精确电路）。
    """
    out = []
    sw = _switches(verdicts)
    storms = _station_debt_storm(verdicts, policy, now)
    black = _supplier_blacklisted(verdicts, policy, now)
    for sid in sorted(set(storms) | set(black), key=str):
        if sid in storms:  # 欠费风暴优先于历史判黑计数
            reason = "debt_storm_{0}_channels_24h".format(storms[sid])
        else:
            reason = "supplier_blacklisted_{0}_channels_7d".format(black[sid])
        key = "station:{0}".format(sid)
        rec = sw.get(key)
        cursor = _station_cursor(verdicts, now, sid)
        bindings = _bindings_table(context)
        for model in _station_models(verdicts, policy, now, sid):
            provider = _action_provider(
                context, model, sid, _station_model_entries(verdicts, sid, model))
            if _cooldown_active(rec, now, policy):
                if rec.get("level") == "breaker":
                    continue
                node = _post_switch(context, rec.get("action_id"))
                if _upgrade_ready(node, policy) and _station_evidence_ok(
                        verdicts, policy, sid, storms):
                    action = _ladder_action(
                        "breaker", "station_swap_ineffective", scope="station",
                        station_id=str(sid), supplier=sid, model=model,
                        provider_id=provider, cursor=cursor)
                    if action is not None:
                        out.append(action)
                else:
                    _mark_observation(rec, node)
                continue
            choice = None
            blocked_by = None
            if bindings is not None:
                # 严格路径：同模型 station_swap 允许**任意**真实绑定角色，但必须是
                # 该模型自己的绑定（绝不按裸 model 批量换所有角色/猜 modelRoles.<role>）。
                # 缺绑定先判（根因：该模型在当前 env 根本没有可写绑定）
                choice = select_binding(
                    bindings, model,
                    prefer_roles=policy.get("cross_model_roles") or ())
                if choice is None:
                    blocked_by = "no_binding_for_model"
            swap = None if blocked_by else _station_swap_target(
                context, policy, sid, model, require_role=bindings is None)
            confirm = False
            if choice is not None:
                # 私有代码面 / 订阅（未登记 provider）绑定：同模型异站也**只提案**
                # （契约 §4.2：私有只走已批准域、订阅不迁付费）。
                confirm = proposal_only(
                    choice["role"], provider=choice.get("provider"),
                    provider_models=_ctx(context, "provider_models", default=None))
            elif swap is not None:
                confirm = proposal_only(swap.get("role"))
            if blocked_by is None:
                if swap is None:
                    blocked_by = "no_legal_target"
                elif bindings is None:
                    # 旧路径：locator 来自 target 节点（未注入绑定真源时语义不变）
                    action = _ladder_action(
                        "station_swap", reason, scope="station", station_id=str(sid),
                        supplier=sid, model=model, provider_id=provider,
                        target=swap["target"], locator=swap["locator"], role=swap["role"],
                        basis="unknown", cursor=cursor, confirm=confirm)
                    if action is None:
                        blocked_by = "action_invalid"
                else:
                    action = _ladder_action(
                        "station_swap", reason, scope="station", station_id=str(sid),
                        supplier=sid, model=model, provider_id=provider,
                        target=swap["target"], locator=choice["locator"],
                        role=choice["role"], basis="unknown", cursor=cursor,
                        confirm=confirm)
                    if action is None:
                        blocked_by = "action_invalid"
            if blocked_by is not None:
                out.append(_swap_unavailable(scope="station", sid=sid, model=model,
                                             provider=provider, cursor=cursor,
                                             blocked_by=blocked_by))
                continue
            out.append(action)
    return out


def _swap_unavailable(*, scope, sid, model, provider, cursor, supplier=None, blocked_by=None):
    """无合法换路目标时的唯一出口：只告警（绝不编造 target/locator/provider 块名）。

    station 级动作带 `supplier=<sid>`（站身份记账面）；model 级不带 supplier（否则会把
    站名当供货商 id 混进动作身份）。`blocked_by` 说明为什么没发 switch：
    `no_binding_for_model`（该模型没有真实绑定）/ `cross_model_denied`（有绑定，但绑定面
    被硬 deny：oracle-/private-code-/reviewer/vision 或订阅/未登记 provider）/
    `no_legal_target`（无已登记替代）/ `action_invalid`（注入的 target/locator 过不了
    动作契约）。
    """
    return _ladder_action("alert", "swap_unavailable", scope=scope, station_id=str(sid),
                          supplier=supplier, model=model, provider_id=provider,
                          cursor=cursor, blocked_by=blocked_by)


def _ladder_global_breaker(verdicts, policy, context, now):
    """L4 全局跳闸：context.runway_h < breaker_runway_h ∧ global allowlist 显式开启。

    global 默认禁用（policy["global_breaker_allow"] 空）——资金闸只按站精确打开，
    不允许凭一个余额数字全停；runway_h 由调用方按余额/日销算好注入（gate 禁 IO）。
    """
    runway = _to_num(_ctx(context, "runway_h"))
    if runway is None or runway >= policy["breaker_runway_h"]:
        return []
    allow = [str(a) for a in (policy.get("global_breaker_allow") or [])]
    if "global" not in allow:
        return []
    rec = _switches(verdicts).get("global")
    if _cooldown_active(rec, now, policy):
        return []
    cursor = _text(_ctx(context, "balance_observed_at")) or "0"
    return [_ladder_action("breaker", "runway_low", scope="global",
                           station_id=_text(_ctx(context, "station_id")),
                           cursor=cursor, allowlist=allow, refs=["global"])]


def _ladder_actions(verdicts, policy, context, now):
    """L2+L3+L4 阶梯动作汇总（context=None → 空列表：旧行为不变）。"""
    if context is None:
        return []
    return (_ladder_models(verdicts, policy, context, now)
            + _ladder_stations(verdicts, policy, context, now)
            + _ladder_global_breaker(verdicts, policy, context, now))


def sort_actions(actions):
    """按 ACTION_ORDER 稳定排序（同级按 evidence_ref）。"""
    def _key(a):
        kind = a.get("kind")
        idx = ACTION_ORDER.index(kind) if kind in ACTION_ORDER else len(ACTION_ORDER)
        return (idx, str(a.get("evidence_ref") or ""))
    return sorted(actions, key=_key)


def _dedupe(actions):
    """同帧相同 action_id 去重（幂等：同输入同输出）。"""
    seen = set()
    out = []
    for action in actions:
        aid = action.get("action_id")
        if aid:
            if aid in seen:
                continue
            seen.add(aid)
        out.append(action)
    return out


# ---------------------------------------------------------------- 决策面

def gate(verdicts, policy=None, now=0, context=None):
    """纯函数（无 IO）→ 升序 Action 列表；**原地**改 verdicts（状态机/计数/台账）。

    需要旧快照的调用方必须自己 `copy.deepcopy(verdicts)`（既有 API 语义，签名不变）。
    遍历面＝`verdicts["channels"]`（charge 渠道视图）+ `verdicts["models"]`（route 视图，
    无渠道身份，不参与渠道级联/名单）。流程：
    a) 对每条证据满足样本门的记录跑 _transition；提案状态≠当前状态才记候选。
    b) 惯性判据：连续 2 帧同向提案（entry 里 pending:{state,frames}）才发动作，否则只发
       alert。**计数/多桶型判据自带确认**（price_deviation 两桶、identity 累计阈值）→
       命中即提交，不再叠惯性。计数只认**新帧**（`counted_frame`）：同一帧内重复调用
       幂等（不推进 frames/clean_frames，未确认的 pending 告警照发同一条）。
    c) 斜坡解封：state!=allow 且证据已清洁（不再命中任何规则）→ clean_frames+=1（同帧
       不累加）；≥clean_frames_to_allow → 回 "allow"（发 alert 记录）。
    a') 低样本（样本门未达且有数据）：命中任一异常信号 → 单帧进 watch（保守态：不 disable、
       不出池、无惯性判据；仅 alert 记账）；无信号维持 allow 继续积累。
    a'') 未登记 served（没有别名注册表可证伪）：每次观测只 `identity_unregistered_served`
       finding，绝不累计进 served_mismatch（不累计就不会被推成隔离）。
    d) 商家级：suppliers[sid] 统计其渠道出池/隔离事件数（7d 窗）≥2 → supplier_block
       （requires_human_confirm=True）。
    e) Action：契约 §4 形态经 validate_action 归一（带 action_id）；记账类 finding
       （alert/disable_channel/supplier_block）不可执行。
    e') 渠道级联（integrity_cross_model）只对 A6API 的 int channel 条目生效，白名单豁免；
       provider 级条目（字符串 channel）永不联锁扩散（F2）。
    f) L2/L3/L4 阶梯（context≠None 才发射；L3 按模型展开）。
    g) 输出按 ACTION_ORDER 稳定排序（同级按 key），同帧相同 action_id 去重。
    """
    policy = _policy(policy)
    now = int(now)
    # 计划 §2.4：**无新事件不推进**两次确认/clean_frames——调度每 5min 空转不能凭空
    # 把「连续 2 帧」凑满。context["advance_frames"]=False 时计数原地不动（告警照发）。
    advance_frames = bool((context or {}).get("advance_frames", True))
    entries = verdicts.setdefault("channels", {})
    route_entries = verdicts.setdefault("models", {})
    wl = verdicts.get("whitelist") or {}
    wl_ch = {str(c) for c in (wl.get("channels") or set())}
    wl_sup = {str(s) for s in (wl.get("suppliers") or set())}
    actions = []

    # peer/floor 上下文：同帧同批**可比较**样本内计算（禁跨帧外推）。
    # 分桶键 = (站, 模型)：两站同名渠道 id 的价格地板/peer 绝不互相比较（跨站比价
    # 会把 A 站的贵价算成 B 站的「劣贵」，或把 B 站的地板拿来宽恕 A 站的超收）。
    by_model = {}
    for e in entries.values():
        ev = e["evidence"]
        eff = ev.get("cmp_eff_micros")
        if eff is not None and _sample_ok(e, policy):
            by_model.setdefault((_entry_station(e), e["model"]), {})[e["channel"]] = eff
    floors = {key: min(effs.values()) for key, effs in by_model.items()}

    # 同(站,模型) 7d 总支出（劣贵 exclude 候选 spend 占比分母）
    model_spend = {}
    for e in entries.values():
        key = (_entry_station(e), e["model"])
        model_spend[key] = model_spend.get(key, 0.0) + (e["evidence"].get("spend_7d") or 0.0)

    def _frame_counts(e, frame):
        """F5：惯性/清洁帧只在**新帧**推进（同帧重复 gate 调用必须幂等）。

        调度一帧内多次调用过去会把 `pending.frames`/`clean_frames` 一路推高，导致
        「连续两帧才动作」在同一次调度里就被满足。计数只认严格更新的帧号。
        """
        if not advance_frames:
            return False
        last = _to_num(e.get("counted_frame"))
        if last is not None and frame <= int(last):
            return False
        e["counted_frame"] = int(frame)
        return True

    def _advance(e, proposal, floor):
        """提案→（惯性/自带确认）→状态提交+动作；None=清洁候选走解封斜坡。

        F5：同帧重复调用幂等——未确认的提案照发同一条 pending 告警但**不推进计数**；
        清洁帧斜坡同理（同帧不累加）。
        """
        if proposal is None:
            if e["state"] != "allow":
                if e["state"] in CHANNEL_BLOCK_STATES and _others_blocked(verdicts, e):
                    return  # 跨模型联锁：源条目仍在出池/隔离态，本条目暂不解封
                if not _frame_counts(e, now):
                    return
                e["clean_frames"] = int(e.get("clean_frames") or 0) + 1
                if e["clean_frames"] >= policy["clean_frames_to_allow"]:
                    _unseal(verdicts, e, now, actions)
            return
        p_state, p_reason = proposal
        if p_state == e["state"]:
            e["pending"] = None
            e["clean_frames"] = 0  # 证据仍命中（已在该态，非清洁）
            return
        e["clean_frames"] = 0
        pend = e.get("pending")
        if pend and pend.get("state") == p_state:
            if _frame_counts(e, now):
                pend["frames"] = int(pend.get("frames", 0)) + 1
                pend["reason"] = p_reason
        else:
            pend = {"state": p_state, "frames": 1, "reason": p_reason, "frame": now}
            e["counted_frame"] = now
        e["pending"] = pend
        if not (_evidence_confirms(p_state, p_reason) or pend["frames"] >= 2):
            actions.append(_entry_action(
                "alert", e, "pending_{0}_{1}".format(p_state, p_reason), False))
            return
        _commit(e, p_state, now, p_reason)
        kind, rhc = STATE_ACTIONS.get(p_state, ("alert", False))
        actions.append(_entry_action(kind, e, p_reason, rhc,
                                     basis="settled" if p_state == "quarantine"
                                     else "unknown"))
        if p_state in CHANNEL_BLOCK_STATES:
            _record_supplier_blacklist(verdicts, e, now)
        if p_state == "downgrade" and p_reason == "honest_expensive":
            # 劣贵带宽无上限：eff>3×floor 或 spend 占比超限 → exclude 候选告警
            xr = _exclude_candidate_reason(
                e, policy, floor, model_spend.get((_entry_station(e), e["model"])))
            if xr is not None:
                actions.append(_entry_action(
                    "alert", e, "honest_expensive_exclude_{0}".format(xr), True))

    ordered = [(("channel", k), e) for k, e in entries.items()]
    ordered += [(("route", k), e) for k, e in route_entries.items()]
    for _scope, e in sorted(ordered, key=lambda kv: (kv[0][0], str(kv[0][1]))):
        ev = e["evidence"]

        # 402/欠费事件：新事件帧→watch+建议 L1 池重建（价格回落由清洁帧斜坡解封）
        last_debt = e.get("last_debt_frame")
        if (last_debt is not None and e.get("debt_signal_frame") != last_debt
                and now - last_debt <= policy.get("debt_active_frames", 1)):
            e["debt_signal_frame"] = last_debt
            e["clean_frames"] = 0
            if e["state"] == "allow":
                _commit(e, "watch", now, "debt_402_watch")
            actions.append(_entry_action("rebuild_pool", e, "debt_402_watch", False))

        gate_ok = _sample_ok(e, policy)
        has_data = (ev.get("reqs_7d") or 0) > 0
        floor = floors.get((_entry_station(e), e["model"]))
        ident = ev.get("identity") or {}
        mismatch = int(ev.get("served_mismatch") or 0)
        limit = int(policy["identity_mismatch_min"])
        if 0 < mismatch < limit and ident.get("source"):
            # 一次未知 served 只 finding（隔离提案须累计到阈值）
            actions.append(_entry_action(
                "alert", e, "identity_finding_{0}".format(mismatch), False))
        unreg_frame = ident.get("unregistered_frame")
        if (int(ident.get("unregistered") or 0) and unreg_frame is not None
                and e.get("identity_signal_frame") != unreg_frame):
            # 未登记 wire（没有别名注册表可证伪）：每次观测只 finding，绝不累计成隔离
            e["identity_signal_frame"] = unreg_frame
            actions.append(_entry_action("alert", e, "identity_unregistered_served", False))
        if not gate_ok and has_data:
            # 数量型判据（身份累计）不吃金额样本门；其余只进 watch 观察
            if mismatch >= limit and str(e["channel"]) not in wl_ch:
                _advance(e, ("quarantine", "identity_mismatch_{0}".format(mismatch)), floor)
                continue
            # 低样本（req<reqs_min 或花<spend_min）：只积累；命中任一异常信号→单帧进
            # watch（保守态非动作），否则维持 allow 继续积累。
            sig = _anomaly_signal(e, policy, floor)
            if sig is not None:
                if e["state"] == "watch":
                    e["clean_frames"] = 0
                elif e["state"] == "allow":
                    _commit(e, "watch", now, "low_sample_watch_{0}".format(sig))
                    actions.append(_entry_action(
                        "alert", e, "low_sample_watch_{0}".format(sig), False))
            elif e["state"] == "watch" and _frame_counts(e, now):
                e["clean_frames"] = int(e.get("clean_frames") or 0) + 1
                if e["clean_frames"] >= policy["clean_frames_to_allow"]:
                    _unseal(verdicts, e, now, actions)
            continue

        if gate_ok:
            effs = by_model.get((_entry_station(e), e["model"])) or {}
            others = [v for ch, v in effs.items() if ch != e["channel"]]
            peers = min(others) if others else None
            raw = _transition(e, policy, now, peers, floor, frozenset())
            if raw is not None and raw[0] in BLOCK_STATES and str(e["channel"]) in wl_ch:
                # 白名单：豁免名单类状态不豁免降级 → P0 人工裁决告警，仍继续评 downgrade
                actions.append(_entry_action(
                    "alert", e, "whitelist_immune_{0}".format(raw[0]), True))
            proposal = _transition(e, policy, now, peers, floor, wl_ch)
            # input-only 软漂移：**只出观测 alert**（finding，无可执行语义），绝不换路/跳闸。
            # 理由：ratio_cons = 总实付 / input-only 挂牌价，没有同 token 分区的可比证据
            # （缺 output/cache-write 的诚实行也会被算「贵」）；可比证据缺席就没有修复依据。
            if ev.get("price_drift") and not (proposal is not None and str(
                    proposal[1]).startswith("price_deviation")):
                actions.append(_entry_action(
                    "alert", e, "price_drift_{0:.2f}x".format(ev.get("ratio_cons") or 0.0),
                    False, basis="estimated"))
        else:
            proposal = None  # 7d 窗已空（无行）＝清洁候选

        _advance(e, proposal, floor)

    # 渠道级联锁：同渠道任一条目出池/隔离 → 该渠道其余 (model,channel) 一并拦。
    # 只对 A6API 的**真实渠道**（int channel_id）生效：provider 级条目（字符串 channel）
    # 与 route 视图条目不参与（F2：一个模型的问题不得扩散到同运营商块的其它模型）。
    blocked = {e["channel"] for e in entries.values()
               if e["state"] in CHANNEL_BLOCK_STATES and _channel_scoped(e)}
    if blocked:
        for key in sorted(entries):
            e = entries[key]
            if (e["state"] in CHANNEL_BLOCK_STATES or not _channel_scoped(e)
                    or e["channel"] not in blocked or str(e["channel"]) in wl_ch):
                continue
            _commit(e, "quarantine", now, "integrity_cross_model")
            actions.append(_entry_action(
                "disable_channel", e, "integrity_cross_model", False,
                basis="settled" if int(e["evidence"].get("charge_reqs") or 0) > 0
                else "unknown"))
            _record_supplier_blacklist(verdicts, e, now)

    # 商家级：7d 窗内 ≥2 渠道出池/隔离 同 supplier → supplier_block（disable 前人工确认）
    window_frames = int(policy["supplier_window_days"] * 24 * 60 / max(policy["frame_minutes"], 1))
    for sid in sorted(verdicts.get("suppliers") or {}):
        s = verdicts["suppliers"][sid]
        if s.get("state") != "allow":
            continue
        events = {k: f for k, f in (s.get("blacklist_events") or {}).items()
                  if _to_num(f) is not None and now - int(_to_num(f)) <= window_frames}
        s["blacklist_events"] = events  # 顺手裁剪过期事件
        if len(events) < policy["supplier_blacklist_channels"]:
            continue
        station = _supplier_station(verdicts, sid) or A6API_STATION
        if station != A6API_STATION:
            continue  # 非 a6api 供货商不在本守卫动作面（契约 §4）
        if str(sid) in wl_sup:
            actions.append(_ladder_action(
                "alert", "whitelist_immune_supplier_block", scope="supplier",
                station_id=A6API_STATION, supplier=sid, cursor=str(now),
                refs=["supplier:{0}".format(sid)]))
        else:
            s["state"] = "blocked"
            s["state_path"].append("blocked")
            actions.append(_supplier_action("supplier_block", sid,
                                            "supplier_blacklist_channels_7d", True,
                                            cursor=str(now), station=station))

    # L2/L3/L4 阶梯：只读 verdicts 发动作（context=None → 空，旧行为不变）
    actions.extend(_ladder_actions(verdicts, policy, context, now))

    return sort_actions(_dedupe(actions))


def _unseal(verdicts, e, frame, actions):
    prev = e["state"]
    _commit(e, "allow", frame, "ramp_unseal_clean")
    actions.append(_entry_action("alert", e, "ramp_unseal_clean", False))
    if prev in CHANNEL_BLOCK_STATES:
        sid = e.get("supplier")
        s = (verdicts.get("suppliers") or {}).get(sid) if sid is not None else None
        if s is not None:
            (s.get("blacklist_events") or {}).pop("{0}:{1}".format(e["model"], e["channel"]), None)


def replay(rows_by_frame, quotes, policy=None):
    """{frame: rows} 顺序回放：逐帧 update_verdicts+gate，返回 {frame: [actions]}。"""
    out = {}
    v = new_verdicts()
    for frame in sorted(rows_by_frame):
        update_verdicts(rows_by_frame[frame], v, frame, quotes)
        out[frame] = gate(v, policy=policy, now=frame)
    return out


# ---------------------------------------------------------------- 序列化

def to_json(verdicts):
    """verdicts→JSON 字符串（set→排序 list；int 帧键→str；台账/迁移标记原样）。"""
    def _conv(obj):
        if isinstance(obj, set):
            return sorted(str(x) for x in obj)
        if isinstance(obj, dict):
            return {str(k): _conv(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [_conv(v) for v in obj]
        return obj
    return json.dumps(_conv(verdicts), ensure_ascii=False, sort_keys=True)


def _entry_from_json(raw_e, key=None):
    """单条目的反序列化（frames 键→int；缺项补默认；证据/身份补键）。

    `key` 给了就用于补站身份：站限定键 `station|model:channel` 的条目光凭字段可能缺
    station（旧档/手写档），键本身就是站身份的权威来源。
    """
    e = dict(raw_e)
    e["frames"] = {}
    for frame, bucket in (raw_e.get("frames") or {}).items():
        fb = _frame_bucket()
        fb.update({k: v for k, v in (bucket or {}).items() if k in fb})
        fb["cmp_drift"] = bool(fb.get("cmp_drift"))
        e["frames"][int(frame)] = fb
    e.setdefault("channel", None)
    e.setdefault("pending", None)
    e.setdefault("last_debt_frame", None)
    e.setdefault("debt_signal_frame", None)
    e.setdefault("supplier", None)
    e.setdefault("station", None)
    e.setdefault("provider", None)
    e.setdefault("state_path", ["allow"])
    e.setdefault("state", "allow")
    # 旧档没有 state_reason：保持 None（身份迁移回放只按证据保守回推，绝不猜成身份态）
    if "state_reason" in e and not isinstance(e.get("state_reason"), (str, type(None))):
        e["state_reason"] = None
    e.setdefault("state_reason", None)
    e.setdefault("since", 0)
    e.setdefault("clean_frames", 0)
    # F5 计数帧 / 未登记 served 告警帧：旧档没有 → None（下一个新帧才开始计数）
    if _to_num(e.get("counted_frame")) is None:
        e["counted_frame"] = None
    else:
        e["counted_frame"] = int(_to_num(e["counted_frame"]))
    if _to_num(e.get("identity_signal_frame")) is None:
        e["identity_signal_frame"] = None
    else:
        e["identity_signal_frame"] = int(_to_num(e["identity_signal_frame"]))
    ev = e.setdefault("evidence", {})
    for name, default in _evidence_defaults().items():
        ev.setdefault(name, default)
    if not isinstance(ev.get("identity"), dict):
        ev["identity"] = _evidence_defaults()["identity"]
    for name in ("cmp_drift_frames",):
        if not isinstance(ev.get(name), list):
            ev[name] = list(ev.get(name) or [])
    if key is not None and e.get("station") is None:
        station, model, channel = _station_of_key(key)
        if station is not None:
            e["station"] = station
        if e.get("model") is None and model:
            e["model"] = model
        if e.get("channel") is None and channel:
            e["channel"] = _int_like(channel) if _int_like(channel) is not None else channel
    return e


def _merge_channel_entries(dst, src):
    """同规范键的两个证据分片合并（旧档迁移/手工文件）：**绝不丢历史帧**。

    frames 按桶累加（同一桶的计数就是两条证据的和），`cmp_drift` 取或；标量证据字段
    由 `_recompute` 从 frames 重算，这里只需保证不丢帧。状态取更保守的一侧（allow <
    watch < downgrade < hold < quarantine < blacklist），债务/计数帧取更近者。
    """
    rank = {"allow": 0, "watch": 1, "downgrade": 2, "hold": 3,
            "quarantine": 4, "blacklist": 5}
    for frame, fb in (src.get("frames") or {}).items():
        try:
            idx = int(frame)
        except (TypeError, ValueError):
            continue
        cur = dst["frames"].setdefault(idx, _frame_bucket())
        for name, val in (fb or {}).items():
            if name not in cur:
                continue
            if isinstance(cur[name], bool) or isinstance(val, bool):
                cur[name] = bool(cur[name]) or bool(val)
            elif isinstance(val, (int, float)) and isinstance(cur[name], (int, float)):
                cur[name] = cur[name] + val
    if rank.get(str(src.get("state")), 0) > rank.get(str(dst.get("state")), 0):
        dst["state"] = src.get("state")
        dst["state_path"] = list(src.get("state_path") or ["allow"])
        dst["since"] = src.get("since", dst.get("since"))
        dst["pending"] = src.get("pending")
        dst["state_reason"] = src.get("state_reason")
    for name in ("last_debt_frame", "debt_signal_frame", "counted_frame",
                 "identity_signal_frame"):
        a, b = _to_num(dst.get(name)), _to_num(src.get(name))
        if b is not None and (a is None or int(b) > int(a)):
            dst[name] = int(b)
    if dst.get("supplier") is None:
        dst["supplier"] = src.get("supplier")
    if dst.get("provider") is None:
        dst["provider"] = src.get("provider")


def _migrate_channel_keys(verdicts):
    """旧 verdicts 一次性键迁移（幂等）：带站身份的条目归到规范键 `station|model:channel`。

    旧实现所有渠道条目都写 `model:channel`：非 A6API 站的条目因此可能与 A6API 同模型 +
    同数字 channel 的账混在一起（实付/cmp_*/欠费证据串账）。载入时按条目自带 station
    归键；无 station 的条目保持旧键（没有站身份就没有冲突可解，历史帧原样保留）。
    同键冲突 → 合并（`_merge_channel_entries` 累加帧、取更保守状态），不静默丢数据。
    返回迁移条目数（第二次载入恒为 0）。
    """
    store = verdicts.get("channels") or {}
    moved = 0
    for key in list(store.keys()):
        e = store[key]
        target = _channel_key(e.get("model"), e.get("channel"), e.get("station"))
        if target == key:
            continue
        existing = store.get(target)
        if existing is None:
            store[target] = e
        else:
            _merge_channel_entries(existing, e)
        del store[key]
        moved += 1
    return moved


def from_json(text):
    """to_json 逆变换（whitelist list→set；frames 键→int；台账/证据缺项补默认）。

    载入即做一次渠道键迁移（`_migrate_channel_keys`）：旧档的 `model:channel` 条目按
    自带 station 归到站限定键，无 station 保持旧键；幂等（已是规范键 → 零改动）。
    """
    data = json.loads(text) if isinstance(text, str) else text
    v = new_verdicts()
    for key, raw_e in (data.get("channels") or {}).items():
        v["channels"][key] = _entry_from_json(raw_e, key)
    _migrate_channel_keys(v)
    for key, raw_e in (data.get("models") or {}).items():
        v["models"][key] = _entry_from_json(raw_e, key)
    for sid, s in (data.get("suppliers") or {}).items():
        v["suppliers"][sid] = s
    wl = data.get("whitelist") or {}
    v["whitelist"]["channels"] = set(wl.get("channels") or [])
    v["whitelist"]["suppliers"] = set(wl.get("suppliers") or [])
    # 已执行台账：两种形态都原样保留（旧形态由 migrate_legacy_switches 迁移）
    sw = data.get("switches") or {}
    v["switches"] = {str(k): dict(r) for k, r in sw.items() if isinstance(r, dict)}
    for rec in v["switches"].values():
        for key in ("applied_frame", "last_frame"):
            if _to_num(rec.get(key)) is not None:
                rec[key] = int(_to_num(rec[key]))
    v["legacy_unexecuted"] = {str(k): dict(r) for k, r in
                              (data.get("legacy_unexecuted") or {}).items()
                              if isinstance(r, dict)}
    v["price_snapshots"] = dict(data.get("price_snapshots") or {})
    marks = data.get("migrations") or []
    v["migrations"] = [str(m) for m in marks] if isinstance(marks, list) else []
    applied = data.get("applied_event_ids") or {}
    v["applied_event_ids"] = {str(k): str(val) for k, val in applied.items()} \
        if isinstance(applied, dict) else {}
    return v
