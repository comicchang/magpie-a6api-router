"""A6API 订阅池的两个读面：**成员身份**（`sub.channels`）与**渠道属性**（preview）。

2026-11-23 手动路由改造后，成员身份的唯一来源是 `sub.channels[]`：`removed_at == 0`
的记录才是当前成员（非零是平台保留的历史移除记录）。`manual_members` /
`platform_members` 读这一面；`route_effective` 只判「当下能否调度」，与「是否在池」
是两条轴——冷却中的成员仍在池，可能自行恢复。

`auto_pool_preview.items` 现在只提供每条的实时倍率/缓存命中/首字准入等**属性**。
手动模式下平台不再计算自动池，preview 可能整条为空或缺失：**空 preview ≠ 空池**。
原「自动池命中集」逻辑保留为 `autopool_preview_members`（诊断 / 迁移期对照用），
门槛派生与模拟函数是自动池写面的遗留，手动池不据此判成员。

模式判定有**唯一真源** `pool_mode(sub)`：平台没有「模式」字段，只能读门槛签名——
`auto_pool_enabled` 假是手动；真且 `max_ratio<=0.0001`（极严门，等价于关闭自动入池）
也是手动——此时 `min_cache_hit_rate_bps` 只需「null 或 ≥9000」（null = 平台归一化，
不参与签名；非 null 时必须 ≥9000，否则落 auto）；真且倍率宽松才是自动；
`max_ratio` 不可解析才是 unknown（只报告、不写平台）。别处一律调用它，禁各写一套。

自动池时代的门槛规则（倍率收带 + 缓存地板、TOP 3–5 模拟）仍在
`simulate_*` / `choose_*` 里：先按平台同一套规则模拟，只写模拟结果满足目标区间的
门槛。这样多机看到同一份平台文档时得到同一组候选，本地快照差异不会变成写面差异。
"""
from __future__ import annotations

import hashlib
import json
import sys
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, InvalidOperation
from typing import Any, Iterable, Mapping, Sequence

# 平台缓存准入里表示「样本不足/没调用」的原因：降低地板也不会让它们进入，模拟时排除。
SAMPLE_BLOCK_REASONS = frozenset({"no_calls", "no_data", "insufficient_samples"})
# 写面离散格点：倍率 1e-4，缓存地板 100bps。
RATIO_QUANTUM = Decimal("0.0001")
FLOOR_QUANTUM = 100
#: 目标门槛与相邻渠道之间保留的噪声余量：缓存地板 200bps、倍率 1 个量子。
MARGIN_BPS = 200
MAX_RATIO = Decimal("0.5")
BASELINE_RATIO = Decimal("0.1")
BASELINE_FLOOR = 3000
#: 目标区间（在用模型）：5–7 条。5 条是延迟剔除的下限（再裁就空池），7 条给剔除留
#: 2 条余量；2026-11-23 用户裁定「池子宽 5~7 都 OK」——旧的 3–5 让 20/26 个模型的池
#: ≤5，latency-guard 的 TTFT_POOL_MIN_KEEP=5 直接把剔除闸卡成空转。
TARGET_MIN = 5
TARGET_MAX = 9      # 停带上限：matched ∈ [TARGET_MIN, TARGET_MAX] 不写（含滞后带）
TOP_TARGET = 7      # choose_top_gate 的目标条数
#: 空闲模型只需至少 1 条可用渠道；上限只用于修复时选紧档。
IDLE_MAX = 8
#: 手动池宽（2026-12-01 国内专家团共识：池底 2、目标 soft 5、硬上限 8；与
#: `channel_ranker.POOL_MIN_KEEP/POOL_SOFT_MAX/POOL_HARD_MAX` 同值）。目标只取
#: soft=5，hard=8 是存量收敛与“先加后删”的瞬时安全余量；这里只用于只读验收。
MEMBER_MIN = 2
MEMBER_MAX = 8
#: 自动入池门槛（用户 2026-11-27 裁定放宽，覆盖 11-23 极严门）：`auto_pool_enabled=true`，
#: 门槛 max_ratio=0.001（原 0.0001 万分之一放宽 10 倍——千分之一的超低价仍视为「掉馅饼」）
#: + min_cache_hit_rate_bps=8000（命中率 ≥80%）——platform 在此门槛下能收到掉馅饼渠道，
#: 订阅判为自动池语义（黑名单/配置写面走 auto 路径）。
STRICT_GATE_MAX_RATIO = Decimal("0.001")
STRICT_GATE_MIN_BPS = 8000
#: 「等价关闭自动入池」签名（历史钉死值）：0.0001/9000。pool_mode 用它识别「虽然
#: auto_pool_enabled=true 但门槛钉死到几乎收不到人」的订阅 → 判 manual（不走自动池
#: 写面）。与写面门槛（STRICT_GATE_*）分离：0.001/8000 判 auto，0.0001/9000 判 manual。
MANUAL_SIG_MAX_RATIO = Decimal("0.0001")
MANUAL_SIG_MIN_BPS = 9000


@dataclass(frozen=True)
class Gate:
    max_ratio: Decimal
    min_cache_hit_rate_bps: int

    def as_config(self) -> dict[str, Any]:
        return {"max_ratio": format(self.max_ratio.normalize(), "f"),
                "min_cache_hit_rate_bps": self.min_cache_hit_rate_bps}


def _dec(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def _int(value: Any) -> int | None:
    if value in (None, "") or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
        if not parsed.is_finite() or parsed != parsed.to_integral_value():
            return None
        return int(parsed)
    except (InvalidOperation, ValueError, TypeError, OverflowError):
        return None


def preview_items(sub: Mapping[str, Any] | None) -> list[Mapping[str, Any]]:
    preview = (sub or {}).get("auto_pool_preview")
    if not isinstance(preview, Mapping):
        return []
    items = preview.get("items")
    return [i for i in items or [] if isinstance(i, Mapping)]


def live_gate(sub: Mapping[str, Any] | None) -> Gate | None:
    """当前订阅的生效门槛；字段缺失/畸形返回 None。"""
    if not isinstance(sub, Mapping):
        return None
    cap = _dec(sub.get("max_ratio"))
    floor = _int(sub.get("min_cache_hit_rate_bps"))
    if cap is None or floor is None or cap <= 0 or floor < 0:
        return None
    return Gate(cap, floor)


def observed_matched(sub: Mapping[str, Any] | None) -> int | None:
    preview = (sub or {}).get("auto_pool_preview")
    if not isinstance(preview, Mapping):
        return None
    value = preview.get("matched_count")
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _cache_sample_ok(item: Mapping[str, Any]) -> bool:
    reason = str(item.get("cache_hit_admission_reason") or "")
    return reason not in SAMPLE_BLOCK_REASONS


def _channel_id(item: Mapping[str, Any]) -> int:
    try:
        value = int(item.get("channel_id"))
    except (TypeError, ValueError):
        return 0
    return value if value > 0 else 0


def effective_cost_usd(item: Mapping[str, Any]) -> Decimal | None:
    """平台 preview 的单渠道有效成本（USD / 1M，按 100k 输入 / 4k 输出、80% 复用）。

    只用平台字段；缺价时退回 `realtime_ratio_usd`。这是只读排序键，不参与
    本地快照/账本/峰谷。
    """
    price = item.get("effective_price")
    if not isinstance(price, Mapping):
        price = item.get("current_price")
    if isinstance(price, Mapping):
        def micros(key: str) -> Decimal | None:
            return _dec(price.get(key))
        i = micros("input_price_micros")
        o = micros("output_price_micros")
        if i is not None and i > 0 and o is not None and o > 0:
            r = micros("cache_read_price_micros")
            w = micros("cache_write_price_micros")
            if r is None or r <= 0:
                r = i
            if w is None or w <= 0:
                w = i
            hit = _int(item.get("cache_hit_rate_bps")) or 0
            h = min(max(Decimal(hit) / Decimal(10000), Decimal(0)), Decimal(1))
            reuse = Decimal("0.8")
            cost = (Decimal("0.1") * ((Decimal(1) - reuse) * i + reuse * w)
                    + Decimal("0.004") * o - Decimal("0.1") * reuse * (w - r) * h)
            return cost / Decimal(1000000)
    return _dec(item.get("realtime_ratio_usd"))


def preview_digest(sub: Mapping[str, Any] | None) -> str | None:
    """平台 preview 的稳定摘要；用于写前二次 GET 的 P 一致性检查。

    只纳入会改变决策的字段；item 顺序不影响摘要。不纳入本地时间/版本。
    """
    preview = (sub or {}).get("auto_pool_preview")
    if not isinstance(preview, Mapping):
        return None
    items = []
    for item in preview.get("items") or []:
        if not isinstance(item, Mapping):
            continue
        items.append({
            "channel_id": _channel_id(item),
            "route_effective": bool(item.get("route_effective")),
            "ratio": str(quantize_ratio(item.get("realtime_ratio_usd")) or ""),
            "bps": _int(item.get("cache_hit_rate_bps")),
            "sample_reason": str(item.get("cache_hit_admission_reason") or ""),
            "fresh": bool(item.get("cache_hit_snapshot_fresh", False)),
        })
    items.sort(key=lambda row: row["channel_id"])
    doc = {"total_count": _int(preview.get("total_count")),
           "matched_count": _int(preview.get("matched_count")),
           "items": items}
    raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def simulate_matched(items: Iterable[Mapping[str, Any]], gate: Gate) -> int:
    """按平台分类规则模拟 matched：倍率 <= cap、缓存样本够、bps >= floor。

    这是平台 `auto_pool_preview` 的同构近似；调用方必须用 live gate 的
    `simulate_matched == observed_matched` 做一次校准，不相等时只允许写基准/回滚值。
    """
    count = 0
    for item in items:
        if not item.get("route_effective"):
            continue
        ratio = _dec(item.get("realtime_ratio_usd"))
        if ratio is None or ratio <= 0 or ratio > gate.max_ratio:
            continue
        if not _cache_sample_ok(item):
            continue
        if not item.get("cache_hit_snapshot_fresh", False):
            continue
        bps = _int(item.get("cache_hit_rate_bps"))
        if bps is None or bps < gate.min_cache_hit_rate_bps:
            continue
        count += 1
    return count


def sim_calibrated(items: Sequence[Mapping[str, Any]], gate: Gate,
                   observed: int | None) -> bool:
    return observed is not None and simulate_matched(items, gate) == int(observed)


def quantize_ratio(value: Any) -> Decimal | None:
    dec = _dec(value)
    if dec is None or dec <= 0:
        return None
    return (dec / RATIO_QUANTUM).to_integral_value(rounding=ROUND_CEILING) * RATIO_QUANTUM


def quantize_floor(value: Any) -> int | None:
    raw = _int(value)
    if raw is None or raw < 0:
        return None
    return (raw // FLOOR_QUANTUM) * FLOOR_QUANTUM


def _candidate_gates(items: Sequence[Mapping[str, Any]], current: Gate | None,
                     *, allow_loosen: bool) -> list[Gate]:
    caps: set[Decimal] = set()
    for item in items:
        cap = quantize_ratio(item.get("realtime_ratio_usd"))
        if cap is not None and cap <= MAX_RATIO:
            caps.add(cap)
    caps.update({BASELINE_RATIO, Decimal("0.05"), Decimal("0.2"), MAX_RATIO})
    if current is not None:
        caps.add(quantize_ratio(current.max_ratio) or current.max_ratio)
    if not allow_loosen and current is not None:
        caps = {c for c in caps if c <= current.max_ratio} or {current.max_ratio}
    floors = set(range(0, 10001, 500))
    floors.update({BASELINE_FLOOR, 0})
    if current is not None:
        floors.add(current.min_cache_hit_rate_bps)
    if not allow_loosen and current is not None:
        floors = {f for f in floors if f >= current.min_cache_hit_rate_bps} or {
            current.min_cache_hit_rate_bps}
    return [Gate(cap, floor) for cap in sorted(caps) for floor in sorted(floors)]


def choose_gate(items: Sequence[Mapping[str, Any]], current: Gate | None, *,
                target_min: int = TARGET_MIN, target_max: int = TARGET_MAX,
                allow_loosen: bool = True) -> tuple[Gate, int] | None:
    """选一组平台模拟 matched 落在目标区间的门槛。

    优先级：先让 matched 尽量小（收紧），再压低价格收带，再抬高缓存地板。
    没有落入区间的组合时，选「至少 target_min 条」里最紧的一档；连 target_min
    都达不到则返回最宽候选（调用方决定是否写/报错）。
    """
    candidates = _candidate_gates(items, current, allow_loosen=allow_loosen)
    if not candidates:
        return None
    scored = [(simulate_matched(items, gate), gate) for gate in candidates]
    band = [(n, g) for n, g in scored if target_min <= n <= target_max]
    if band:
        n, g = min(band, key=lambda x: (x[0], x[1].max_ratio,
                                        -x[1].min_cache_hit_rate_bps))
        return g, n
    enough = [(n, g) for n, g in scored if n >= target_min]
    if enough:
        n, g = min(enough, key=lambda x: (x[0], x[1].max_ratio,
                                          -x[1].min_cache_hit_rate_bps))
        return g, n
    n, g = max(scored, key=lambda x: (x[0], -x[1].max_ratio,
                                      x[1].min_cache_hit_rate_bps))
    return (g, n) if n > 0 else None


def choose_repair_gate(items: Sequence[Mapping[str, Any]], current: Gate | None,
                       *, target_min: int = 1) -> tuple[Gate, int] | None:
    """空池兜底：基准优先（全机同值），基准仍空再选紧的可达档。"""
    baseline = Gate(BASELINE_RATIO, BASELINE_FLOOR)
    count = simulate_matched(items, baseline)
    if count >= target_min:
        return baseline, count
    return choose_gate(items, current, target_min=target_min, target_max=IDLE_MAX,
                       allow_loosen=True)


def simulate_items(items: Sequence[Mapping[str, Any]], gate: Gate) -> list[int]:
    """平台 preview 中会被该门槛选中的渠道 id（按 channel_id 排序）。"""
    out: list[int] = []
    for item in items:
        if not item.get("route_effective"):
            continue
        ratio = _dec(item.get("realtime_ratio_usd"))
        if ratio is None or ratio <= 0 or ratio > gate.max_ratio:
            continue
        if not _cache_sample_ok(item):
            continue
        if not item.get("cache_hit_snapshot_fresh", False):
            continue
        bps = _int(item.get("cache_hit_rate_bps"))
        if bps is None or bps < gate.min_cache_hit_rate_bps:
            continue
        out.append(_channel_id(item))
    return sorted(set(out))


# ---- 池模式判定（唯一真源） ----

def pool_mode(sub: Mapping[str, Any] | None) -> str:
    """订阅的池模式：`"manual"` / `"auto"` / `"unknown"`——**唯一真源，别处一律调它**。

    平台没有「模式」字段，只能从配置与在册成员读**签名**（多机必须自洽，签名写死在这里）：
      · `auto_pool_enabled` 缺失/非布尔 → `unknown`。
      · 为假 → `manual`（显式纯手动，规则 05）。
      · 为真：
        - `max_ratio` 或缓存命中率门槛缺失或不可解析 → `unknown`；
        - 策略 A（等价关闭签名）：`max_ratio <= MANUAL_SIG_MAX_RATIO`（0.0001）且
          `min_cache_hit_rate_bps >= MANUAL_SIG_MIN_BPS`（9000）→ `manual`；
        - 策略 B（市场校准极严门 + 自管成员池）：`min_cache_hit_rate_bps >= MANUAL_SIG_MIN_BPS`
          （9000，历史自动池远低于此）**且** `sub` 持有非空、无缺陷的在册手动成员
          （`manual_member_ids(sub)` 非空）→ `manual`；
        - 其他可解析的门槛（含 2026-11-27 自动入池门槛 0.001/8000）→ `auto`。

    平台的 `min_cache_hit_rate_bps=null` 表示不限缓存命中率；不能将其
    推断为 9000。未知门槛下暂停写入，避免将其他配置误判为自管池。

    `unknown` 的调用约定：**只报告、不写平台**（模式不确定就去猜写面 = 双写事故）。
    """
    if not isinstance(sub, Mapping):
        return "unknown"
    enabled = sub.get("auto_pool_enabled")
    if not isinstance(enabled, bool):
        return "unknown"
    if not enabled:
        return "manual"
    ratio = _dec(sub.get("max_ratio"))
    if ratio is None:
        return "unknown"
    raw_bps = sub.get("min_cache_hit_rate_bps")
    bps = None if isinstance(raw_bps, bool) else _int(raw_bps)
    if bps is None:
        return "unknown"
    if bps >= MANUAL_SIG_MIN_BPS:
        if ratio <= MANUAL_SIG_MAX_RATIO:
            return "manual"
        # 策略 B：市场校准极严自动捕手（bps ≥ 9000）+ 已入池自管手动成员。
        if "channels" in sub and isinstance(sub.get("channels"), list):
            mids = manual_member_ids(sub)
            if mids:
                return "manual"
    return "auto"


def canonical_subscription(
    subs: Sequence[Mapping[str, Any]] | None,
) -> Mapping[str, Any] | None:
    """同一模型有多份订阅时的**唯一规范选法**：`min(id)`。

    平台返回顺序不稳定，plan/守卫按 `min(id)` 写成员，而 doctor/preview 若各自取
    `[0]` 就会读到另一份订阅的门槛签名 → `apply_gate` 把模式判成矛盾并落
    `pool_mode_unknown`，白名单外的旧渠道（如低命中 7482）因此无法被及时剔除。
    所有读面必须走这里，禁止再写 `subs[0]`。
    """
    items = [s for s in (subs or []) if isinstance(s, Mapping)]
    if not items:
        return None

    def _key(item: Mapping[str, Any]) -> tuple[int, str]:
        raw = item.get("id")
        try:
            return int(raw), ""
        except (TypeError, ValueError):
            return sys.maxsize, str(raw)

    return min(items, key=_key)


# ---- 手动池成员读面：成员身份唯一来源 = sub.channels[] ----

def _removed_at(entry: Mapping[str, Any]) -> int | None:
    """`channels[].removed_at` → int；显式 null/缺失/非数值 → None（由调用方分档）。

    显式 `null` 与「键不存在」语义不同：null 是平台明说「没有移除时间」（=在册），
    键不存在才是来源不明（成员身份不可判定）。
    """
    raw = entry.get("removed_at")
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            return None
    return None

@dataclass(frozen=True)
class ManualMember:
    """手动池成员（`sub.channels[]` 的一条，已按 `removed_at` 过滤）。

    `raw` 是平台原样条目：写面回传「完整现有成员 + 优先级」时逐字复用，不重建。
    `route_effective=False` 只说明**当下**不可调度（冷却/风控），它仍是池成员。
    """
    channel_id: int
    removed_at: int
    route_effective: bool
    priority: int | None
    raw: Mapping[str, Any]

def _member_scan(sub: Mapping[str, Any] | None
                 ) -> tuple[list[ManualMember], list[str], list[str]]:
    """遍历 `sub.channels[]` → (在册成员, 阻断级缺陷, 降级观察)。

    阻断级 = 成员**身份**不可判定：`channels` 缺失/不是 list、条目不是对象、
    `channel_id` 非法、`removed_at` 不可读、`channel_id` 重复。这类情况下调用方必须
    按「未知」处理并停掉破坏性写入——**不猜**某条历史记录算不算成员。

    降级观察 = 身份可判定、但当下可调度性/优先级字段缺失（值不猜：False / None）。
    """
    if not isinstance(sub, Mapping):
        return [], [f"sub_not_mapping:{type(sub).__name__}"], []
    if "channels" not in sub:
        return [], ["channels_missing"], []
    channels = sub.get("channels")
    if not isinstance(channels, (list, tuple)):
        return [], [f"channels_not_list:{type(channels).__name__}"], []
    members: list[ManualMember] = []
    defects: list[str] = []
    notes: list[str] = []
    seen: set[int] = set()
    for index, entry in enumerate(channels):
        if not isinstance(entry, Mapping):
            defects.append(f"entry_not_mapping:{index}")
            continue
        cid = _int(entry.get("channel_id"))
        if cid is None or cid <= 0:
            defects.append(f"channel_id_invalid:{index}={entry.get('channel_id')!r}")
            continue
        if cid in seen:
            defects.append(f"duplicate_channel_id:{cid}")
            continue
        seen.add(cid)
        if "removed_at" not in entry:
            defects.append(f"removed_at_missing:{cid}")
            continue
        removed_at = _removed_at(entry)
        if removed_at is None:
            if entry.get("removed_at") is None:
                # 显式 null = 平台明说「没有移除时间」（在册）；记录该判读，不静默。
                notes.append(f"removed_at_null:{cid}")
                removed_at = 0
            else:
                defects.append(f"removed_at_unparsed:{cid}={entry.get('removed_at')!r}")
                continue
        if "route_effective" not in entry:
            notes.append(f"route_effective_missing:{cid}")
        if "user_priority" not in entry and "priority" not in entry:
            notes.append(f"priority_missing:{cid}")
        if removed_at != 0:
            continue
        members.append(ManualMember(
            channel_id=cid, removed_at=removed_at,
            route_effective=bool(entry.get("route_effective", False)),
            priority=_int(entry.get("user_priority", entry.get("priority"))), raw=entry))
    members.sort(key=lambda member: member.channel_id)
    return members, defects, notes

def manual_members(sub: Mapping[str, Any] | None) -> list[ManualMember]:
    """手动池**在册成员**（过滤 `removed_at != 0` 历史记录），按 channel_id 排序。

    只判「是否在池」。`route_effective=False` 的成员照样返回：冷却/风控是当下的
    可调度性，不是成员身份（它可能自行恢复，删掉就回不来）。字段残缺不猜，见
    `manual_member_defects` / `manual_member_notes`。
    """
    return _member_scan(sub)[0]

def manual_member_defects(sub: Mapping[str, Any] | None) -> list[str]:
    """成员**身份**面的阻断级缺陷（空列表 = 可判定；非空 = 池成员数未知，禁写）。"""
    return _member_scan(sub)[1]

def manual_member_notes(sub: Mapping[str, Any] | None) -> list[str]:
    """成员面的降级观察（可调度性/优先级字段缺失；不影响成员身份判定）。"""
    return _member_scan(sub)[2]

def manual_member_ids(sub: Mapping[str, Any] | None) -> list[int] | None:
    """在册成员 id（排序）；None = 成员面不可判定（**不是**空池）。"""
    members, defects, _notes = _member_scan(sub)
    if defects:
        return None
    return [member.channel_id for member in members]

def platform_members(sub: Mapping[str, Any] | None) -> list[int] | None:
    """平台侧**当前池成员**（`sub.channels[]` 过滤 `removed_at != 0`），按 id 排序。

    成员身份的唯一读面（2026-11-23 手动路由改造）：成员是脚本 PATCH/DELETE 维护的
    显式集合，不再由平台自动池命中判定。**空 preview ≠ 空池**——手动模式下平台不算
    自动池，`auto_pool_preview` 可能整条为空；拿它判池空会把一个健康的手动池当成零池。

    返回 None = 成员面字段残缺（`channel_id`/`removed_at` 不可读、结构不对）：调用方
    必须按「未知」处理并停掉破坏性写入，禁回退去猜。自动池命中集（诊断/迁移期对照）
    见 `autopool_preview_members`。
    """
    return manual_member_ids(sub)

def member_digest(sub: Mapping[str, Any] | None) -> str | None:
    """手动池成员的稳定摘要（channel_id + priority），用于写前二次 GET 的一致性检查。

    None = 成员面不可判定（同 `manual_member_ids`），调用方不得据此判「无变化」。
    只覆盖在册成员（`removed_at` 历史记录是平台自己保留的账，不参与写面判据）。
    """
    members, defects, _notes = _member_scan(sub)
    if defects:
        return None
    payload = [{"channel_id": member.channel_id, "priority": member.priority}
               for member in members]
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()

def autopool_preview_members(items: Sequence[Mapping[str, Any]]) -> list[int] | None:
    """**自动池**命中集（ratio 带内 + 缓存达门），按 channel_id 排序——诊断/迁移期用。

    平台在每条候选上回带两个独立判定：`ratio_status`（`matched` / `above_max` /
    `circuit_cooling` / `model_excluded`）与 `cache_hit_admission_status`
    （`matched` / `below_min` / `no_calls` / `no_data` / `insufficient_samples`）。
    两者同时 `matched` 的渠道集合与订阅的 `preview.matched_count` **精确相等**：
    2026-11-23 实测 28/28 订阅（含 kimi/k3.1-pro、mimo-v2.6-flash、gpt-6.1-terra
    这三个本地模拟对不上的模型）全部一致。因此**不需要**再用本地门槛模拟去猜平台
    选择——本地 `simulate_matched` 在 7 个订阅上偏离平台，拿它当成员集会把 veto
    施加到错的对象上。

    任一标记缺失（旧 payload / 字段改名）→ None，自动池调用方必须回退到
    simulate_items。**空 preview ≠ 空池**：手动池的成员身份读 `platform_members(sub)`，
    别用本函数判池空/池宽（手动模式下平台根本不计算自动池）。
    """
    out: list[int] = []
    for item in items:
        if "ratio_status" not in item or "cache_hit_admission_status" not in item:
            return None
        if item.get("ratio_status") != "matched":
            continue
        if item.get("cache_hit_admission_status") != "matched":
            continue
        out.append(_channel_id(item))
    return sorted(set(out))


def _top_candidate_gates(items: Sequence[Mapping[str, Any]]) -> list[Gate]:
    """只围绕排序靠前的渠道生成门槛候选，避免 O(渠道数²) 扫描。

    平台只按 (cap, floor) 切矩形；软 TOP-5 的边界只可能落在前 20 名的倍率/
    缓存命中附近。其余渠道只用于模拟计数，不产生候选。
    """
    ranked = sorted(items, key=_ranking_key)[:TOP_TARGET * 4]
    caps: set[Decimal] = set()
    for item in ranked:
        cap = quantize_ratio(item.get("realtime_ratio_usd"))
        if cap is not None and cap <= MAX_RATIO:
            caps.add(cap)
    caps.update({BASELINE_RATIO, Decimal("0.05"), Decimal("0.2"), MAX_RATIO})
    floors: set[int] = {0, BASELINE_FLOOR}
    for item in ranked:
        bps = _int(item.get("cache_hit_rate_bps"))
        if bps is None:
            continue
        for delta in (0, -FLOOR_QUANTUM, -MARGIN_BPS, FLOOR_QUANTUM, MARGIN_BPS):
            value = bps + delta
            if 0 <= value <= 10000:
                floors.add(value)
    return [Gate(cap, floor) for cap in sorted(caps) for floor in sorted(floors)]


def _margin_ok(items: Sequence[Mapping[str, Any]], gate: Gate,
               selected: set[int]) -> bool:
    """目标门槛与相邻渠道保持 200bps / 1 量子余量，避免噪声跨边界。

    选中渠道必须在门槛内且离边界足够远；未选中但只差一点的渠道也不能贴着边界。
    """
    for item in items:
        cid = _channel_id(item)
        ratio = _dec(item.get("realtime_ratio_usd"))
        bps = _int(item.get("cache_hit_rate_bps"))
        if ratio is None or bps is None:
            continue
        if cid in selected:
            if ratio > gate.max_ratio - RATIO_QUANTUM:
                return False
            if bps < gate.min_cache_hit_rate_bps + MARGIN_BPS:
                return False
        else:
            if ratio <= gate.max_ratio and bps < gate.min_cache_hit_rate_bps \
                    and gate.min_cache_hit_rate_bps - bps <= MARGIN_BPS:
                return False
            if bps >= gate.min_cache_hit_rate_bps and ratio > gate.max_ratio \
                    and ratio - gate.max_ratio <= RATIO_QUANTUM:
                return False
    return True


def _ranking_key(item: Mapping[str, Any]) -> tuple:
    """平台 preview 内的稳定排序：有效成本、倍率、缓存命中、channel_id。"""
    cost = effective_cost_usd(item)
    return (cost if cost is not None else Decimal("1e9"),
            _dec(item.get("realtime_ratio_usd")) or Decimal("1e9"),
            -(_int(item.get("cache_hit_rate_bps")) or 0),
            _channel_id(item))


def choose_widen_gate(items: Sequence[Mapping[str, Any]], current: Gate | None, *,
                      want_min: int, want_max: int) -> tuple[Gate, int] | None:
    """池太窄时的**最小放宽**（用户 2026-11-23 规则 1/2：放 1–2 条进来，灵活收放）。

    与 `choose_gate` 的区别在选优序：`choose_gate` 先压匹配数、再压价格，用于收紧；
    放宽若照抄那套键，会为了凑条数把缓存地板一路降到 0（实测 deepseek 4500→0），
    等于把「便宜低命中」的线路整族放进来——那不是「稍微放宽」。

    选优键与 `derive_pool_gates` 同一个量：**选中集合的缓存折合平均成本**（便宜 +
    高命中）。只按地板或只按收带都会把一个维度推到极端——实测按「地板优先」会把
    4500→9000 同时把收带 0.064→0.45（贵 7×），按「收带最小」会把地板拉到 0（整族
    低命中线路进池）。成本是两轴共同的量纲，用它选才可能「稍微」放宽。
    并列时先要更高地板、再要更低收带、最后要更小条数；放宽不得顺手把收带压得比
    live 更窄（判读会失真）。
    """
    candidates = _candidate_gates(items, current, allow_loosen=True)
    by_id = {_channel_id(i): i for i in items}
    best: tuple[tuple, Gate, int] | None = None
    for gate in candidates:
        if current is not None and gate.max_ratio < current.max_ratio - RATIO_QUANTUM:
            continue
        selected = simulate_items(items, gate)  # 返回 channel_id 列表
        count = len(selected)
        if not (want_min <= count <= want_max):
            continue
        costs = [effective_cost_usd(by_id[cid]) or Decimal("1e9")
                 for cid in selected if cid in by_id]
        mean_cost = sum(costs) / len(costs) if costs else Decimal("1e9")
        key = (mean_cost, -gate.min_cache_hit_rate_bps, gate.max_ratio, count)
        if best is None or key < best[0]:
            best = (key, gate, count)
    return (best[1], best[2]) if best is not None else None


def choose_top_gate(items: Sequence[Mapping[str, Any]]) -> tuple[Gate, int] | None:
    """选一个平台可表达的软 TOP-N 门槛。

    平台只能写 `(max_ratio, min_cache_hit_rate_bps)`，不能直接写集合。这里先按
    有效成本/倍率/命中/channel_id 排序，再在候选门槛中优先选“命中集合最接近
    排序前 5 名”的：对称差小者优先，其次命中数接近 5，再按总成本/最差成本/
    门槛字面值决胜。允许 3–5 条；同一 preview 的所有节点结果相同。

    只返回带 1 量子/200bps 余量的解；没有余量解时返回 None，由调用方决定
    是否用无余量软回退。
    """
    eligible = [i for i in items
                if i.get("route_effective")
                and (_dec(i.get("realtime_ratio_usd")) or 0) > 0
                and _cache_sample_ok(i)
                and i.get("cache_hit_snapshot_fresh", False)]
    if len(eligible) < TARGET_MIN:
        return None
    ranked = sorted(eligible, key=_ranking_key)
    top_ids = {_channel_id(i) for i in ranked[:TOP_TARGET]}
    costs = {_channel_id(i): (effective_cost_usd(i) or Decimal("1e9"))
             for i in eligible}
    best: tuple[tuple, Gate, int] | None = None
    for gate in _top_candidate_gates(eligible):
        selected = simulate_items(eligible, gate)
        count = len(selected)
        if count < TARGET_MIN or count > TOP_TARGET:
            continue
        if not _margin_ok(eligible, gate, set(selected)):
            continue
        cids = set(selected)
        symdiff = len(top_ids ^ cids)
        count_distance = abs(count - TOP_TARGET)
        worst = max(costs.get(cid, Decimal("1e9")) for cid in selected)
        total = sum(costs.get(cid, Decimal("1e9")) for cid in selected)
        key = (symdiff, count_distance, total, worst, gate.max_ratio,
               -gate.min_cache_hit_rate_bps, tuple(selected))
        if best is None or key < best[0]:
            best = (key, gate, count)
    return (best[1], best[2]) if best is not None else None


def acceptable(sub: Mapping[str, Any], *, active: bool) -> tuple[bool, list[str]]:
    """只读验收：至少 1 条在册成员即不空；在用池按**当前模式**的宽度带判过宽/过窄。

    手动模式（`auto_pool_enabled` 假，或极严门签名——见 `pool_mode`）：成员数取
    `sub.channels`（过滤 `removed_at`），宽度带 `MEMBER_MIN..MEMBER_MAX`（2–8）。
    字段残缺 → `members_unknown`（未知不当合格，也不当空池）。

    自动模式（平台真在自动收人）：沿用平台 `preview.matched_count` 与门槛派生期带宽
    `TARGET_MIN..TARGET_MAX`（5–9）。**两条口径不混用**：同一订阅只走一条分支。
    模式不可判定（`unknown`）→ 判不合格：禁据此做写面决策。
    """
    mode = pool_mode(sub)
    if mode == "unknown":
        return False, ["mode_unknown"]
    if mode == "manual":
        ids = manual_member_ids(sub)
        if ids is None:
            return False, ["members_unknown"]
        if not ids:
            return False, ["members_empty:0"]
        if active and len(ids) < MEMBER_MIN:
            return False, [f"members_low:{len(ids)}"]
        if active and len(ids) > MEMBER_MAX:
            return False, [f"members_high:{len(ids)}"]
        return True, []
    matched = observed_matched(sub)
    if matched is None:
        return False, ["matched_missing"]
    if matched < 1:
        return False, [f"matched_empty:{matched}"]
    if active and matched < TARGET_MIN:
        return False, [f"matched_low:{matched}"]
    if active and matched > TARGET_MAX:
        return False, [f"matched_high:{matched}"]
    return True, []


def gate_deviation(live: Gate, want: Gate, *, strong: bool = False) -> tuple[bool, list[str]]:
    """门槛是否偏离到值得写：倍率 3 量子或 5%，地板 300bps（普通 2 量子/200bps）。"""
    ratio_delta = abs(live.max_ratio - want.max_ratio)
    ratio_threshold = max(Decimal("0.0003" if strong else "0.0002"),
                          Decimal("0.05") * max(live.max_ratio, want.max_ratio,
                                                Decimal("0.0001")))
    floor_delta = abs(int(live.min_cache_hit_rate_bps) - int(want.min_cache_hit_rate_bps))
    floor_threshold = 300 if strong else 200
    reasons: list[str] = []
    if ratio_delta >= ratio_threshold:
        reasons.append(f"ratio_delta:{ratio_delta}")
    if floor_delta >= floor_threshold:
        reasons.append(f"floor_delta:{floor_delta}")
    return bool(reasons), reasons
