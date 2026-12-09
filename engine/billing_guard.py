#!/usr/bin/env python3
"""billing_guard — 统一被动账单防护的决策核（证据面 + 决策面 + 已执行台账）。

- 证据只来自已发生的本地事件，本模块绝不发探针；`gate()` 纯函数、无 IO、原地改 verdicts。
- 可执行动作（switch/breaker）需要 model/station 级目标；渠道证据只能做 L1 池沉底/出池，绝不发布整模型 429。
- 两视图永不相加：实付只来自 charge 证据、请求数只来自 route 证据、price_observation 只补价格。
- 渠道键带站身份（`station|model:channel`，a6api 保留历史 `model:channel`）；模型级判据一律按站独立计算。
- 身份等价＝同字（忽略大小写）或命中已登记别名；未登记 served 只 finding，永不累计 mismatch。
- 未知价格＝unknown（缺价目只跳过依赖它的判据），绝不据此判 unlisted，也绝不当 0。
- `record_switch_applied()` 是 `switches` 唯一写者（只收真实 apply 且读回通过者）。
"""
from __future__ import annotations

import hashlib
import json

from . import billing_adapter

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

CROSS_MODEL_DENY_PREFIXES = ("oracle-", "private-code-", "reviewer", "vision")
# 精确名 deny（不是前缀）：`scout` 是恢复位（侦察子任务），计划明文不跟随跨模型；
# `librarian` 同理（检索面）。用前缀会误伤 scout-* 之外的自由命名，故单列精确集。
CROSS_MODEL_DENY_NAMES = frozenset({"scout", "librarian"})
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

PROPOSAL_ONLY_PREFIXES = ("private-code-",)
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
    """全新 verdicts 容器。whitelist 用 set；序列化走 to_json/from_json（set↔list）。"""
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
    """条目模板（channels 与 models 两容器共用；channel=None 即 route 视图条目）。"""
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
    """渠道条目主键（证据容器）：站身份 + model + channel。"""
    if station is None or str(station) == A6API_STATION:
        return "{0}:{1}".format(model, channel)
    return "{0}|{1}:{2}".format(station, model, channel)

def _entry(verdicts, model, channel, frame=0, station=None):
    """get-or-create channels[_channel_key(model, channel, station)] 模板条目。"""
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
    """报价查找（**站作用域**）：站内 `station|model:channel` / `station|channel` 优先。"""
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
    """该站的报价快照是否在场：A6API/无站 = 历史命名空间（裸渠道键），其它站必须有"""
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
    """本地有效价目：quotes（站/渠道键）优先，其次 contract（flat 或 {models:{…}}）。"""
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
    """可比性的前提：**被计价分区必须有真实计数**（缺失=unknown，禁当 0）。"""
    if _to_num(usage.get("prompt")) is None or _to_num(usage.get("completion")) is None:
        return False
    if protocol == _PROTOCOL_ANTHROPIC and _to_num(usage.get("cache_read")) is None:
        return False
    return True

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

def aliases_from_fallback(doc, station_id=None):
    """从 billing-route-fallback.json（已加载 dict）抽已登记别名 → {model: set(小写)。"""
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
    """回退表 → **按站作用域**的别名表 `{station_id: {model: set(小写 wire)}}`。"""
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
    """别名参数归一：扁平表原样返回；按站表只取该站那一张（缺站 → 空表）。"""
    if not isinstance(aliases, dict) or not aliases:
        return aliases if isinstance(aliases, dict) else {}
    nested = all(isinstance(v, dict) for v in aliases.values())
    if not nested:
        return aliases
    table = aliases.get(str(station_id).lower()) if station_id else None
    return table if isinstance(table, dict) else {}

def passive_identity(event, *, aliases=None, station_id=None):
    """被动身份证据（§2.6）：requested/served/aliases/mismatch_count/equivalent/source。"""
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
    """条目当前阻断态的**身份归属**（返回身份理由串；非身份/归属不明 → None）。"""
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
    """条目既有证据桶的帧号（升序去重；坏键跳过）。"""
    out = []
    for raw in (e.get("frames") or {}):
        try:
            out.append(int(raw))
        except (TypeError, ValueError):
            continue
    return sorted(set(out))

def _reset_replay_clean(e, ident):
    """清洁帧计数归零，游标推到「当前最新帧」：旧帧不能事后被算成清洁证据。"""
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
    """帧级清洁证据（计划 §4.1）：只认「有真实 route 观测 ∧ 该帧没有任何身份不符」的 60min 桶。"""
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
    """别名迁移回放：按**当前**别名表重算身份证据，两帧清洁证据后才解除身份阻断。"""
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

def update_verdicts(rows, verdicts, frame, quotes=None, contract=None):
    """账本行（/api/log/self 形态）增量更新证据；只计 type==2。"""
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
    """事件 → 渠道身份（int channel_id，或 station/provider 串）；route_event 恒 None。"""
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
    """契约 §1 统一事件包 → 证据面（三源各司其职，绝不相加）。"""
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
            route_meta = raw.get("route") if isinstance(raw.get("route"), dict) else {}
            if _to_num(route_meta.get("status")) == 402 and not e.get("station_inferred"):
                err = _text((raw.get("evidence_ref") or {}).get("error")) or ""
                if any(sig in err for sig in billing_adapter.PRICE_GUARD_SIGNATURES):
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

def _roll(e, frame, quotes, contract=None, policy=None):
    lo = frame - (WINDOW_FRAMES - 1)
    if e["frames"]:
        e["frames"] = {f: fb for f, fb in e["frames"].items() if f >= lo}
    _recompute(e, quotes, contract, policy)

def _recompute(e, quotes, contract=None, policy=None):
    """滚动窗聚合 → 证据面（解释层 + 可比层 + 身份层）。"""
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

def _transition(e, policy, frame, peers=None, floor_micros=None, whitelist=frozenset()):
    """单条证据→状态提案（返回 (new_state, reason) 或 None），按契约 §2/§3 优先级。"""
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
    """低样本异常信号（§15.1「低样本只进 watch，不入名单」）：任一命中返回 reason。"""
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
    """劣贵 exclude 候选判据（P0 只告警不 exclude，requires_human_confirm=True）。"""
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
    """提交状态迁移（`reason` 记录进入该状态的判据，供身份迁移回放判定归属）。"""
    e["state"] = state
    e["state_path"].append(state)
    e["since"] = frame
    e["clean_frames"] = 0
    e["pending"] = None
    e["state_reason"] = _text(reason)

def _record_supplier_blacklist(verdicts, e, frame):
    """供货商级出池/隔离事件记账（键沿用 blacklist_events，值=帧）。"""
    sid = e.get("supplier")
    if sid is None:
        return
    s = _supplier_entry(verdicts, sid)
    s["blacklist_events"]["{0}:{1}".format(e["model"], e["channel"])] = frame

def _channel_scoped(e):
    """渠道级联/名单面：只属于 A6API 的**真实渠道**（int channel_id）。"""
    return (_int_like((e or {}).get("channel")) is not None
            and str((e or {}).get("station") or "") == A6API_STATION)

def _others_blocked(verdicts, e):
    """跨模型联锁：同渠道其它 model 条目仍在出池/隔离态（源不解除则不解除）。"""
    if not _channel_scoped(e):
        return False
    return any(
        other is not e and other.get("state") in CHANNEL_BLOCK_STATES
        and _channel_scoped(other) and other.get("channel") == e["channel"]
        for other in verdicts["channels"].values()
    )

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
    """动作角色名 = **绑定名**（`modelRoles.<name>` / `<host>.agentModelOverrides.<name>`）。"""
    role = _text(value)
    if role is not None:
        return role
    if not isinstance(locator, dict):
        return None
    return _text(locator.get("name"))

def _prefix_hit(name, prefixes):
    low = str(name or "").strip().lower()
    return next((p for p in prefixes if low.startswith(p)), None)

def cross_model_block(name, *, provider=None, provider_models=None):
    """该绑定面能否做**跨模型**动作 → None=可以；否则返回硬 deny 原因串。"""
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
    """预算预留元数据归一（白名单 + 逐键类型校验；未知键丢弃，绝不整 dict 透传）。"""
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
    """热 overlay 条目列表的**形状**归一（语义校验归 hot_route.validate_entry + billing_switch）。"""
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
            from .hot_route import FALLBACK_FIELDS, FALLBACK_MAX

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
    """预算诊断归一脚注（None=无）。"""
    if value is None:
        return None
    note = _text(value)
    note = note.strip() if note is not None else ""
    if not note:
        raise ActionInvalid("invalid_budget_note")
    return note

def _self_hot_overlay_target(action, *, station_id, provider_id, target) -> bool:
    """热 overlay 面的**自指目标**不变量：`switch_target_equals_source` 的唯一豁免形状。"""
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
    """动作契约校验 + 归一（契约 §4）。返回带 `action_id` 的规范化动作。"""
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
    """阶梯动作（requires_human_confirm=confirm：默认 False=用户已授权自动执行）。"""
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

def _switches(verdicts):
    """已执行动作台账（旧档/手造 verdicts 缺键 → 补空 dict）。"""
    sw = verdicts.get("switches")
    if not isinstance(sw, dict):
        sw = {}
        verdicts["switches"] = sw
    return sw

def _stamp_frame(value, policy):
    """执行时刻 → 帧（60min 桶）。接受帧号（小整数）/epoch 秒/ISO8601；无法解析 → None。"""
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
    """动作行 → 热 overlay 面的事实 `{"surface","overlay_expiries"}`；非 overlay → `{}`。"""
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
        from . import hot_route
    except Exception:  # noqa: BLE001 — 缺依赖只丢有效期事实（不炸唯一台账写者）
        return {"surface": "hot_route"}
    expiries = []
    for entry in entries:
        stamp = hot_route.parse_iso(entry.get("expires_at"))
        if stamp is not None:
            expiries.append(float(stamp.timestamp()))
    return {"surface": "hot_route", "overlay_expiries": sorted(expiries)}

def record_switch_applied(verdicts, action, *, applied_at, evidence_cursor):
    """**唯一**成功台账写者：只收真实 apply 且读回通过的动作（§3.1）。"""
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
    """journal 里代表「真实生效」的动作名（单一真源：`autopilot.SWITCH_APPLIED_ACTIONS`）。"""
    try:
        from . import billing_autopilot as _autopilot
        names = getattr(_autopilot, "SWITCH_APPLIED_ACTIONS", None)
    except Exception:  # noqa: BLE001 — 循环/缺依赖都退回本地同值集合
        names = None
    return tuple(names) if names else ("apply_switch", "route_overlay_applied")

def _journal_matches(row, level, key, reason):
    """journal 行是否证明该旧台账项真的执行过（applied 动作 ∧ ok=true ∧ 同目标/理由）。"""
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
    """启动幂等迁移：旧 `switches`（提案即落账的假执行）按 journal 事实对齐。"""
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
    """台账项是否代表**热 overlay** 面（分钟级有效期，续租由执行器判存活）。"""
    if not isinstance(rec, dict):
        return False
    return str(rec.get("surface") or "") == "hot_route"

def _cooldown_active(rec, now, policy):
    """成功动作冷却判据（只认已证明执行的台账项；旧 last_frame 不产生冷却）。"""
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

def _model_entries(verdicts, model, station=None):
    """charge 渠道视图条目（渠道状态/名单/价格可比证据面）。"""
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
    """聚合 7d 请求数（阶梯证据门槛口径）：**按视图择一**，绝不把 route+charge 相加。"""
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
    """station 级证据门槛：该站聚合请求数 ≥ reqs_min，或已由欠费风暴坐实。"""
    if storms and str(sid) in {str(k) for k in storms}:
        return True
    entries = [e for e in _all_entries(verdicts)
               if str(e.get("supplier")) == str(sid) or str(e.get("station")) == str(sid)]
    return _agg_reqs(entries) >= int(policy["reqs_min"])

def _pool_exhausted(verdicts, policy, model, station=None):
    """L2 判据一：model 在该站的池耗尽——该站有渠道条目且全部 state ∈ BLOCK_STATES，"""
    entries = _model_entries(verdicts, model, station)
    if not entries:
        return False
    if _agg_reqs(_model_all_entries(verdicts, model, station)) < int(policy["reqs_min"]):
        return False
    return all(e.get("state") in BLOCK_STATES for e in entries)

def _model_price_signal(verdicts, policy, model, station=None):
    """L2 判据二：价格信号（返回 (reason, cost_basis) 或 None）。"""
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
    """L3 判据一：同一站/供应商 24h 窗内的欠费证据。"""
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
    """L3 判据二：suppliers[sid].blacklist_events 7d 窗内计数（出池/隔离事件）"""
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
    """`context["binding_roles"]`：None=旧路径（未注入）；dict（含空表）=严格路径。"""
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
    """`binding_roles[model]` → 有序绑定行 `[{role,parent,name,provider,locator}]`。"""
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
    """该模型是否有**被硬 deny 的绑定面** → `cross_model_denied` / `no_binding_for_model`。"""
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
    """targets 节点 → `{provider_id, model}`（**不要求 role**；坏形态 → None，不抛）。"""
    if not isinstance(node, dict):
        return None
    try:
        return _target({"provider_id": node.get("provider_id"),
                        "model": node.get("model")})
    except ActionInvalid:
        return None

def _target_spec(node, *, roles=None):
    """targets 节点 → `{target, locator, role}`（缺项/不合法 → None，绝不编造）。"""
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
    """context 注入的 station→models.yml provider 块名投影（缺 → 空表；绝不猜）。"""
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
    """station uid / provider 名 → models.yml provider 块名（无投影则原样返回）。"""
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
    """`context["model_providers"][model]` → 该模型当前所在的 provider 块名。"""
    table = _ctx(context, "model_providers", default=None)
    block = _provider_text(table.get(model)) if isinstance(table, dict) else None
    if block is None:
        return None
    blocks = _station_providers(context).get(str(sid)) if sid is not None else None
    if blocks and block not in blocks:
        return None
    return block

def _action_provider(context, model, sid=None, entries=None):
    """动作源 provider 块名（station/role 动作的身份面）：绑定投影 → 证据 → 单块站。"""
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
    """L3 单模型换站目标（同模型等价异站；绝不编造，跨模型 target 不冒名）。"""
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
    """该模型的 L2 信号（**按站独立判定**）→ (station, reason, basis) 或 None。"""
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
    """L2 段：per-model role_swap；已执行且仍在冷却窗内 → 看 post_switch 双桶证据升级。"""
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
    """L3 段：**按模型展开**的 station_swap（每受影响模型一条动作）。"""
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
    """无合法换路目标时的唯一出口：只告警（绝不编造 target/locator/provider 块名）。"""
    return _ladder_action("alert", "swap_unavailable", scope=scope, station_id=str(sid),
                          supplier=supplier, model=model, provider_id=provider,
                          cursor=cursor, blocked_by=blocked_by)

def _ladder_global_breaker(verdicts, policy, context, now):
    """L4 全局跳闸：context.runway_h < breaker_runway_h ∧ global allowlist 显式开启。"""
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

def gate(verdicts, policy=None, now=0, context=None):
    """纯函数（无 IO）→ 升序 Action 列表；**原地**改 verdicts（状态机/计数/台账）。"""
    policy = _policy(policy)
    now = int(now)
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
    by_model_active = {}
    for e in entries.values():
        ev = e["evidence"]
        eff = ev.get("cmp_eff_micros")
        if eff is not None and _sample_ok(e, policy):
            key = (_entry_station(e), e["model"])
            by_model.setdefault(key, {})[e["channel"]] = eff
            if (not bool(ev.get("unlisted"))
                    and e.get("state") not in ("hold", "quarantine", "exclude")):
                by_model_active.setdefault(key, {})[e["channel"]] = eff
    # 劣贵地板只认仍在架且非封禁/hold 渠道（防止已下架特价渠道如 #7665 锚死地板、把最便宜在架好渠道误标 honest_expensive）
    floors = {
        key: min((by_model_active.get(key) or effs).values())
        for key, effs in by_model.items()
    }

    # 同(站,模型) 7d 总支出（劣贵 exclude 候选 spend 占比分母）
    model_spend = {}
    for e in entries.values():
        key = (_entry_station(e), e["model"])
        model_spend[key] = model_spend.get(key, 0.0) + (e["evidence"].get("spend_7d") or 0.0)

    def _frame_counts(e, frame):
        """F5：惯性/清洁帧只在**新帧**推进（同帧重复 gate 调用必须幂等）。"""
        if not advance_frames:
            return False
        last = _to_num(e.get("counted_frame"))
        if last is not None and frame <= int(last):
            return False
        e["counted_frame"] = int(frame)
        return True

    def _advance(e, proposal, floor):
        """提案→（惯性/自带确认）→状态提交+动作；None=清洁候选走解封斜坡。"""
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
    """单条目的反序列化（frames 键→int；缺项补默认；证据/身份补键）。"""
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
    """同规范键的两个证据分片合并（旧档迁移/手工文件）：**绝不丢历史帧**。"""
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
    """旧 verdicts 一次性键迁移（幂等）：带站身份的条目归到规范键 `station|model:channel`。"""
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
    """to_json 逆变换（whitelist list→set；frames 键→int；台账/证据缺项补默认）。"""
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
