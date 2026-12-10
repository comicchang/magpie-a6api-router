"""A6API 自管成员池纯函数算法核与策略 B 市场校准（Layer 1 纯计算核）。

正交职责（零网络 I/O、零磁盘 I/O、零 Layer 2/3 依赖、零 CLI 依赖）：
1. 成员身份与池模式统一读面（委托唯一真源 `pool_preview`）；
2. 策略 B（市场校准极严自动捕手 + 自管手动成员）的倍率校准与滞回选择；
3. 成员增量差集规划 `plan_member_ops`（先加后删、10% `replace_gain`、严格门反向保护、池底 ≥2）；
4. 多机并发宽容读回断言 `member_readback_defects`；
5. 价格观测新鲜行筛选 `_fresh_price_rows`（供 Layer 3 `price_sink` 消费）。

也承载请求路径线路证据读取（2026-11-27 从 a6api_pool_gates 迁入，控制正交模块
体量 ≤1200 行的架构守卫；`channel_deny_channels` 语义不变）：channel-health.json
的 deny/events 是 `member_targets` deny_fn 的唯一真源。
"""
from __future__ import annotations

import json
import math
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Iterable

from . import channel_ranker as _cr
from . import pool_preview

MANUAL_MODE = "manual"
AUTO_MODE = "auto"
UNKNOWN_MODE = "unknown"

STRICT_POOL_GATES: dict[str, object] = {
    "auto_pool_enabled": True,
    "min_ratio": "0",
    "max_ratio": str(pool_preview.STRICT_GATE_MAX_RATIO),
    "min_cache_hit_rate_bps": int(pool_preview.STRICT_GATE_MIN_BPS),
}
STRICT_MEMBER_RATIO_FIELD = "realtime_ratio_usd"
STRICT_MEMBER_HIT_FIELD = "cache_hit_rate_bps"

MEMBER_CAPACITY = _cr.DEFAULT_CAPACITY
DEFAULT_REPLACE_GAIN = _cr.DEFAULT_REPLACE_GAIN
PRIORITY_MAX = 100


def assign_member_priorities(
    members: Iterable[int],
    scores: "Mapping[int, float] | None",
    *,
    current: "Mapping[int, int] | None" = None,
    gain: float = 0.10,
) -> dict[int, int]:
    """统一综合分 → 平台 ``user_priority``（0–100，越大越靠前）。

    纯函数：只按 ``(score, channel_id)`` 排序，固定输出 100、90、80……
    （``100 - 10*rank``）。不读 live 优先级做初始序——两台机器持不同 live
    快照时仍得到同一映射，这是多写者同快照收敛的不变量。

    ``current`` / ``gain`` 保留为兼容参数但不参与排序；顺序变化的滞回由
    planner 的成员评分死区与“仅在顺序变化时写”共同承担。
    """
    ids = sorted({int(c) for c in members})
    score = {
        int(cid): float(value)
        for cid, value in (scores or {}).items()
        if isinstance(value, (int, float)) and not isinstance(value, bool)
        and math.isfinite(float(value))
    }
    order = sorted(ids, key=lambda cid: (score.get(cid, math.inf), cid))
    return {
        cid: max(0, PRIORITY_MAX - 10 * idx)
        for idx, cid in enumerate(order)
    }
STATELESS_REPLACE_GAIN = 0.18
SNAPSHOT_STALE_HOURS = 24.0


def _num(value) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _epoch_of(value) -> float | None:
    """行内时间戳 → epoch 秒（数字 / ISO-8601 / 秒级字符串）；解析不了 → None。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return float(text)
        except ValueError:
            pass
        try:
            return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def _member_ids(sub: dict | None) -> "list[int] | None":
    """订阅当前手动池在册成员 id（`removed_at != 0` 历史不计入；身份不可判定 → None）。"""
    if not isinstance(sub, dict):
        return None
    return pool_preview.manual_member_ids(sub)


def _member_defects(sub: dict | None) -> list[str]:
    return pool_preview.manual_member_defects(sub) if isinstance(sub, dict) else ["subscription_invalid"]


CIRCUIT_BLOCKED_STATES = frozenset({"cooling", "open", "half_open"})
DEAD_INEFFECTIVE_REASONS = frozenset({"supplier_unavailable", "user_channel_disabled"})
DEAD_MEMBER_STATES = frozenset({"listing_unavailable", "listing_deleted"})


def is_circuit_blocked(obj: object) -> bool:
    """渠道或成员是否处于平台熔断/冷却拦截态（同时检查 circuit_status 与 cooldown_status）。"""
    if not isinstance(obj, dict):
        return False
    if obj.get("circuit_blocked") is True:
        return True
    for key in ("circuit_status", "cooldown_status"):
        st = obj.get(key)
        if isinstance(st, dict):
            state = str(st.get("state") or "").strip().lower()
            if state in CIRCUIT_BLOCKED_STATES:
                return True
    return False


def _is_dead_member_entry(raw: object) -> bool:
    """在册成员是否已明确失效/不可调度（下架、供应商停用或用户禁用，非临时熔断）。"""
    if not isinstance(raw, dict):
        return False
    if raw.get("route_effective") is True:
        return False
    reason = str(raw.get("ineffective_reason") or "").strip().lower()
    state = str(raw.get("state") or "").strip().lower()
    return reason in DEAD_INEFFECTIVE_REASONS or state in DEAD_MEMBER_STATES


def _dead_member_ids(sub: dict | None) -> list[int]:
    """当前在册但明确失效（下架/禁用）的渠道 id，不计入历史 removed_at != 0。"""
    if _member_ids(sub) is None:
        return []
    return sorted(
        m.channel_id for m in pool_preview.manual_members(sub)
        if _is_dead_member_entry(m.raw)
    )


def _cooling_member_ids(sub: dict | None) -> list[int]:
    """当前在册且 route_effective=True，但处于平台熔断冷却/半开的渠道 id。"""
    if _member_ids(sub) is None:
        return []
    return sorted(
        m.channel_id for m in pool_preview.manual_members(sub)
        if m.route_effective is True and is_circuit_blocked(m.raw)
    )


def _schedulable_member_ids(sub: dict | None) -> "list[int] | None":
    """当前可调度手动池成员 id（`removed_at == 0` 且 `route_effective is True`）。"""
    if _member_ids(sub) is None:
        return None
    return sorted(
        m.channel_id for m in pool_preview.manual_members(sub) if m.route_effective is True
    )


def _historical_member_ids(sub: dict | None) -> list[int]:
    """已移除历史记录（`removed_at != 0`）的 channel_id，只作审计显示。"""
    return sorted(_member_removed_at(sub))


def _member_created_at(sub: dict | None) -> dict[int, float]:
    """在册手动成员的 `created_at` epoch 秒（平台自带，用于无中心多机因果守卫与浸泡窗）。"""
    if not isinstance(sub, dict) or not isinstance(sub.get("channels"), list):
        return {}
    out: dict[int, float] = {}
    for entry in sub["channels"]:
        if not isinstance(entry, dict):
            continue
        rem = entry.get("removed_at")
        if rem not in (None, 0, "0") and not isinstance(rem, bool):
            continue
        cid = entry.get("channel_id")
        if not isinstance(cid, int) or isinstance(cid, bool) or cid <= 0:
            continue
        ts = _epoch_of(entry.get("created_at"))
        if ts is not None and ts > 0:
            out[cid] = max(out.get(cid, 0.0), ts)
    return out


def _member_removed_at(sub: dict | None) -> dict[int, float]:
    """历史已移除条目的最新 `removed_at` epoch 秒（平台自带，用于无中心防旧快照反手加回）。"""
    if not isinstance(sub, dict) or not isinstance(sub.get("channels"), list):
        return {}
    out: dict[int, float] = {}
    for entry in sub["channels"]:
        if not isinstance(entry, dict):
            continue
        rem = entry.get("removed_at")
        if rem in (None, 0, "0") or isinstance(rem, bool):
            continue
        cid = entry.get("channel_id")
        if not isinstance(cid, int) or isinstance(cid, bool) or cid <= 0:
            continue
        ts = _epoch_of(rem)
        if ts is not None and ts > 0:
            out[cid] = max(out.get(cid, 0.0), ts)
    return out


def overlay_live_member_stats(rows: list[dict], subs_by_model: dict[str, list[dict]]) -> list[dict]:
    """用 GET /api/subscriptions 实时返回的成员与 preview 实况覆盖本地快照旧行。

    多机无中心场景下，本机快照可能旧于平台实况；除在册成员的实时价/命中/时延外，
    同时透传 `user_channel_disabled` / `supplier_unavailable` 与 `circuit_status`
    （含 `auto_pool_preview.items` 的熔断态），避免旧快照选中已禁用或熔断冷却渠道。
    """
    if not subs_by_model:
        return rows
    live_by_key: dict[tuple[str, int], dict] = {}
    preview_by_key: dict[tuple[str, int], dict] = {}
    for model, subs in subs_by_model.items():
        if not model or not subs:
            continue
        sub = sorted(subs, key=lambda item: int(item.get("id") or 0))[0]
        for ch in (sub.get("channels") or []):
            if not isinstance(ch, dict):
                continue
            rem = ch.get("removed_at")
            if rem not in (None, 0, "0") and not isinstance(rem, bool):
                continue
            cid = ch.get("channel_id")
            if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
                live_by_key[(str(model), cid)] = ch
        preview = sub.get("auto_pool_preview")
        if isinstance(preview, dict):
            for item in (preview.get("items") or []):
                if not isinstance(item, dict):
                    continue
                cid = item.get("channel_id")
                if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
                    preview_by_key[(str(model), cid)] = item
    if not live_by_key and not preview_by_key:
        return rows
    out: list[dict] = []
    for row in rows:
        if not isinstance(row, dict):
            out.append(row)
            continue
        model = str(row.get("model_name") or "")
        cid = row.get("channel_id")
        live = live_by_key.get((model, cid)) if isinstance(cid, int) else None
        prev = preview_by_key.get((model, cid)) if isinstance(cid, int) else None
        if live is None and prev is None:
            out.append(row)
            continue
        merged = dict(row)
        if live is not None:
            ms = live.get("market_stats") if isinstance(live.get("market_stats"), dict) else {}
            ep = live.get("effective_price") if isinstance(live.get("effective_price"), dict) else {}
            for k in ("input_price_micros", "output_price_micros", "cache_read_price_micros", "cache_write_price_micros"):
                v = ep.get(k)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
                    if k in ("input_price_micros", "output_price_micros") and v == 0:
                        continue
                    merged[k] = int(v)
            for src_k, dst_k in (
                ("realtime_ratio_usd", "realtime_ratio_usd"),
                ("cache_hit_rate_24h", "cache_hit_rate_24h"),
                ("cache_hit_state", "cache_hit_state"),
                ("p50_ttft_ms", "p50_ttft_ms"),
                ("recent_p50_ms", "recent_p50_ms"),
                ("throughput_tps", "throughput_tps"),
                ("recent_success_rate", "recent_success_rate"),
                ("success_rate_24h", "success_rate_24h"),
                ("success_rate_7d", "success_rate_7d"),
                ("sample_count", "sample_count"),
                ("calls_24h", "calls_24h"),
                ("success_buckets", "success_buckets"),
                ("last_failure_code", "last_failure_code"),
                ("last_failure_at", "last_failure_at"),
                ("last_success_at", "last_success_at"),
                ("last_sample_at", "last_sample_at"),
                ("observed_at", "observed_at"),
            ):
                v = ms.get(src_k)
                if v is not None:
                    merged[dst_k] = v
            reason = str(live.get("ineffective_reason") or "").strip().lower()
            state = str(live.get("state") or "").strip().lower()
            if reason == "user_channel_disabled":
                merged["user_channel_disabled"] = True
            elif reason == "supplier_unavailable" or state in DEAD_MEMBER_STATES:
                merged["supplier_channel_disabled"] = True
                merged["listing_availability"] = 0
        # 熔断/冷却态以 live 权威覆盖（显式 None 清除旧快照粘滞冷却），仅当 live 缺失该键时回退 prev。
        if live is not None or prev is not None:
            for key in ("circuit_status", "cooldown_status"):
                if live is not None and key in live:
                    val = live.get(key)
                    if isinstance(val, dict):
                        merged[key] = dict(val)
                    else:
                        merged.pop(key, None)
                elif prev is not None and key in prev:
                    val = prev.get(key)
                    if isinstance(val, dict):
                        merged[key] = dict(val)
                    else:
                        merged.pop(key, None)
            merged.pop("circuit_blocked", None)
            if is_circuit_blocked(merged):
                merged["circuit_blocked"] = True
        out.append(merged)
    return out


def _pool_mode(sub: dict | None) -> str:
    """订阅模式唯一委托出口：`pool_preview.pool_mode(sub)`。"""
    if not isinstance(sub, dict):
        return UNKNOWN_MODE
    try:
        mode = pool_preview.pool_mode(sub)
    except Exception:  # noqa: BLE001 — fail-closed
        return UNKNOWN_MODE
    return mode if mode in (MANUAL_MODE, AUTO_MODE) else UNKNOWN_MODE


def _member_ratio_and_hit(raw: object) -> tuple[float | None, float | None]:
    """提取成员条目的倍率与缓存命中率：兼容顶层字段与平台实回的 `market_stats` 嵌套对象。"""
    if not isinstance(raw, dict):
        return None, None
    ms = raw.get("market_stats") if isinstance(raw.get("market_stats"), dict) else {}
    ratio = _num(raw.get(STRICT_MEMBER_RATIO_FIELD))
    if ratio is None:
        ratio = _num(raw.get("ratio"))
    if ratio is None:
        ratio = _num(ms.get(STRICT_MEMBER_RATIO_FIELD))
    if ratio is None:
        ratio = _num(ms.get("ratio"))
    hit = _num(raw.get(STRICT_MEMBER_HIT_FIELD))
    if hit is None:
        hit = _num(raw.get("cache_hit_rate_24h"))
    if hit is None:
        hit = _num(ms.get(STRICT_MEMBER_HIT_FIELD))
    if hit is None:
        hit = _num(ms.get("cache_hit_rate_24h"))
    return ratio, hit


def _strict_gate_violation(raw: object) -> bool:
    """成员原始条目是否有明确证据不满足默认极严门（无分数时的删前判据）。"""
    ratio, hit = _member_ratio_and_hit(raw)
    if ratio is not None and ratio > float(STRICT_POOL_GATES["max_ratio"]):
        return True
    if hit is not None and hit < int(STRICT_POOL_GATES["min_cache_hit_rate_bps"]):
        return True
    return False


def _satisfies_strict_gate(raw: object, sub_or_switches: object = None) -> bool:
    """成员原始条目是否有明确证据满足当前订阅的严格自动入池门槛（反向保护）。

    当订阅启用 `auto_pool_enabled=True` 且某成员同时满足 `ratio <= max_ratio` 与
    `cache_hit_rate_bps >= min_cache_hit_rate_bps` 时，即使不在本机 `target` 也必须保留，
    否则删除后会被平台自动入池立即拉回形成“对打”。
    """
    if not isinstance(raw, dict):
        return False
    switches = sub_or_switches if isinstance(sub_or_switches, dict) else {}
    if isinstance(switches.get("switches"), dict):
        switches = switches["switches"]
    if switches.get("auto_pool_enabled") is False:
        return False
    max_ratio = _num(switches.get("max_ratio"))
    if max_ratio is None:
        max_ratio = float(STRICT_POOL_GATES["max_ratio"])
    min_bps = _num(switches.get("min_cache_hit_rate_bps"))
    if min_bps is None:
        min_bps = float(STRICT_POOL_GATES["min_cache_hit_rate_bps"])
    ratio, hit = _member_ratio_and_hit(raw)
    if ratio is None or hit is None:
        return False
    return ratio <= max_ratio and hit >= min_bps


def _fmt_ratio(value: float) -> str:
    """倍率格式化为无尾零小数串（6 位精度，与平台 DECIMAL(10,6) 对齐）。"""
    text = f"{float(value):.6f}".rstrip("0").rstrip(".")
    return text or "0"


def calibrate_strict_gate(rows: list[dict], model: str, *,
                          min_cache_hit_bps: int = pool_preview.STRICT_GATE_MIN_BPS,
                          candidate_ratio: float | None = None) -> dict:
    """基于真实市场行校准策略 B 严格自动池的 `max_ratio` 门槛（纯函数，零网络）。

    有 ≥90% 缓存命中合格渠道时，取 `0.85 × 最低合格倍率`（只有比当前最便宜高命中渠道
    再便宜 15% 以上的“超级优质渠道”才自动入池）；无 90% 样本时取 `0.5 × 全场最低倍率`。
    """
    cand_ratio = (float(STRICT_POOL_GATES["max_ratio"])
                  if candidate_ratio is None else float(candidate_ratio))
    model_rows = [r for r in rows if isinstance(r, dict) and r.get("model_name") == model]
    all_ratios: list[float] = []
    qualified_ratios: list[float] = []
    for row in model_rows:
        if row.get("supplier_channel_disabled") or row.get("user_channel_disabled"):
            continue
        if row.get("listing_availability", 1) not in (1, True):
            continue
        ratio = _num(row.get("realtime_ratio_usd"))
        if ratio is None:
            ratio = _num(row.get("ratio"))
        if ratio is None or ratio <= 0:
            continue
        all_ratios.append(ratio)
        hit = _num(row.get("cache_hit_rate_24h"))
        if hit is not None and hit >= float(min_cache_hit_bps):
            qualified_ratios.append(ratio)
    all_ratios.sort()
    qualified_ratios.sort()

    def _pct(vals: list[float], q: float) -> float | None:
        if not vals:
            return None
        idx = min(len(vals) - 1, max(0, int(round((len(vals) - 1) * q))))
        return round(vals[idx], 6)

    min_q = qualified_ratios[0] if qualified_ratios else None
    hits_at_cand = sum(1 for r in qualified_ratios if r <= cand_ratio)
    if min_q is not None:
        rec = round(min_q * 0.85, 6)
        note = (f"{len(qualified_ratios)} 条命中 ≥{min_cache_hit_bps}bps，"
                f"最低倍率 {min_q:.6g}；推荐极严上限 {rec:.6g}（0.85×最低合格价）")
    elif all_ratios:
        rec = round(all_ratios[0] * 0.5, 6)
        note = (f"当前样本无命中 ≥{min_cache_hit_bps}bps 渠道（共 {len(all_ratios)} 条可比价，"
                f"最低倍率 {all_ratios[0]:.6g}）；按 {rec:.6g}（0.5×最低价）设置极严捕手")
    else:
        rec = None
        note = "无有效倍率市场样本"
    return {
        "model": model,
        "total_rows": len(model_rows),
        "ratio_rows": len(all_ratios),
        "qualified_count": len(qualified_ratios),
        "min_cache_hit_bps": int(min_cache_hit_bps),
        "min_ratio": round(min_q, 6) if min_q is not None else None,
        "p10_ratio": _pct(qualified_ratios, 0.10),
        "p25_ratio": _pct(qualified_ratios, 0.25),
        "median_ratio": _pct(qualified_ratios, 0.50),
        "market_min_ratio": round(all_ratios[0], 6) if all_ratios else None,
        "candidate_ratio": cand_ratio,
        "candidate_hits": hits_at_cand,
        "recommended_max_ratio": rec,
        "note": note,
    }


def choose_calibrated_strict_ratio(
    live_sub: dict | None,
    calibration: dict | None,
    *,
    default_ratio: str | None = None,
) -> str:
    """策略 B 目标 `max_ratio` 滞回选择（纯函数，避免市场微小波动触发每小时 PUT config）。

    - 无有效校准值时：若 `live_sub` 已处于策略 B（`bps >= 9000` 且有有效 `max_ratio`），
      保留 `live_sub["max_ratio"]`；否则回退 `default_ratio`（`"0.0001"`）。
    - 有校准值 `rec` 时：
      - 若 `live_sub` 已启用 `bps >= 9000` 且其 `live_ratio` 落在滞回带
        `[rec * 0.70, min_q * 0.95]`（无 `min_q` 时 `[rec * 0.50, rec * 1.50]`）内，
        **保留现值零写 config**；
      - 否则收敛至最新校准值 `rec`（保证严格低于当前市场最低高命中价，防误拉普通渠道）。
    """
    fallback = str(STRICT_POOL_GATES["max_ratio"]) if default_ratio is None else str(default_ratio)
    rec = _num((calibration or {}).get("recommended_max_ratio"))
    min_q = _num((calibration or {}).get("min_ratio"))
    live_ratio = _num((live_sub or {}).get("max_ratio")) if isinstance(live_sub, dict) else None
    live_bps = _num((live_sub or {}).get("min_cache_hit_rate_bps")) if isinstance(live_sub, dict) else None
    in_strict_bps = (
        isinstance(live_sub, dict)
        and live_sub.get("auto_pool_enabled") is True
        and live_bps is not None
        and live_bps >= int(STRICT_POOL_GATES["min_cache_hit_rate_bps"])
    )
    if rec is None or rec <= 0:
        if in_strict_bps and live_ratio is not None and live_ratio > 0:
            return _fmt_ratio(live_ratio)
        return fallback
    if in_strict_bps and live_ratio is not None and live_ratio > 0:
        # 策略 A 订阅（已固定在 ≤0.0001）：常规轮绝不自动放宽，保持零写。
        if live_ratio <= float(pool_preview.STRICT_GATE_MAX_RATIO) + 1e-12:
            return str(live_sub["max_ratio"])
        # 策略 B 订阅（已校准的极严捕手）：在滞回带内保持现值零写，
        # 仅当市场降价（live_ratio > min_q * 0.95）或大幅涨价（live_ratio < rec * 0.50）才重校准。
        low = rec * 0.50
        high = (min_q * 0.95) if (min_q is not None and min_q > 0) else (rec * 1.50)
        if low <= live_ratio <= high:
            return str(live_sub["max_ratio"])
    return _fmt_ratio(rec)


def plan_member_ops(current, target, *,
                    schedulable: "set[int] | None" = None,
                    healthy_schedulable: "set[int] | None" = None,
                    removable: "dict[int, bool] | None" = None,
                    protected: "set[int] | None" = None,
                    hijackers: "set[int] | None" = None,
                    hard_unhealthy: "set[int] | None" = None,
                    evict_bad: "set[int] | None" = None,
                    soft_unhealthy: "set[int] | None" = None,
                    scores: "dict[int, float] | None" = None,
                    created_at: "dict[int, float] | None" = None,
                    removed_at: "dict[int, float] | None" = None,
                    snapshot_ts: float | None = None,
                    target_max: int = _cr.DEFAULT_TARGET_MAX,
                    min_keep: int | None = None,
                    max_add: int = 1, max_remove: int = 1,
                    replace_gain: float = DEFAULT_REPLACE_GAIN,
                    capacity: int | None = None,
                    lazy_pool: bool = False,
                    winner_ok: bool = False,
                    core_threshold: float | None = None,
                    allow_add: bool = True,
                    allow_remove: bool = True,
                    policy_remove: bool = True,
                    dead_members: "set[int] | None" = None) -> dict:
    """成员差集规划（纯函数，不记仇、无状态、Lazy 软滞回防乒乓）。

    面向 3–5 个无中心互不感知参与者：
    - 池宽无硬上限（`capacity=None`）：大量优质同价好渠道可单调并集加入，不因“满池”互相踢人；
    - Lazy Add（`lazy_pool=True`）：当现池已健康且 `price_asc` 首选已接近最优（`winner_ok`），
      仅懒惰补入核心优带（`score <= core_threshold`）成员，边际渠道不频繁写入；
    - Lazy Evict（`lazy_pool=True`）：驱逐明确故障/劫持/显著劣化（`hard_unhealthy` /
      `price_asc_hijacker` / `evict_bad` 含 >1.75× 综合分、>1.45× 裸价且 >1.30× 分、或动态成本渗血），
      以及在目标优带已全部在池（`target_set <= sched`）且超 `worst_kept × (1 + max(gain, 18%))`
      时的池外滞留成员（`outperformed_by_pool`），其余边际成员零写入保留（`lazy_deadband_keep`）；
    - `policy_remove=False`（auto 池）：策略删（评分替换/容量收缩）关闭，证据硬删
      （hijacker/hard_unhealthy/degraded_spread/forced）仍然生效——2026-11-27 会诊决议 A2；
    - 纯因果新鲜度：本机快照早于平台 `created_at`/`removed_at` 时不用旧快照推翻新写，零冷却记仇。
    """
    target_ids = list(dict.fromkeys(int(c) for c in target))
    current_ids = sorted({int(c) for c in current})
    current_set, target_set = set(current_ids), set(target_ids)
    protected_set = {int(c) for c in (protected or ())}
    hijacker_set = {int(c) for c in (hijackers or ())}
    hard_bad_set = {int(c) for c in (hard_unhealthy or ())}
    evict_bad_set = {int(c) for c in (evict_bad or ())}
    soft_bad_set = {int(c) for c in (soft_unhealthy or ())}
    created_map = {int(k): float(v) for k, v in (created_at or {}).items() if _num(v) is not None}
    removed_map = {int(k): float(v) for k, v in (removed_at or {}).items() if _num(v) is not None}
    snap_ts = _num(snapshot_ts)
    keep = pool_preview.MEMBER_MIN if min_keep is None else int(min_keep)
    gain = float(replace_gain)
    holds: list[dict] = []
    known = {int(k): s for k, s in (scores or {}).items() if _num(s) is not None}
    sched_known = {int(c) for c in schedulable} if schedulable is not None else None
    healthy_known = (
        {int(c) for c in healthy_schedulable}
        if healthy_schedulable is not None else sched_known
    )
    soft_depth = min(len(target_ids), 3) if target_ids else keep
    needs_floor = healthy_known is not None and len(healthy_known) < min(keep, soft_depth)
    core_cut = _num(core_threshold)

    cur_scores = [known[cid] for cid in current_ids if cid in known]
    worst_cur = max(cur_scores) if cur_scores else None
    best_cur = min(cur_scores) if cur_scores else None
    pool_full = (
        not lazy_pool
        and capacity is not None
        and healthy_known is not None
        and len(healthy_known) >= int(target_max)
        and worst_cur is not None
        and best_cur is not None
    )

    adds: list[int] = []
    if allow_add and max_add > 0:
        for cid in target_ids:
            if cid in current_set:
                continue
            if len(adds) >= int(max_add):
                break
            rem_ts = removed_map.get(cid)
            if rem_ts is not None and rem_ts > 0 and not needs_floor:
                if snap_ts is not None and rem_ts > snap_ts:
                    holds.append({"channel_id": cid, "reason": "causal_newer_removal"})
                    continue
            if (
                lazy_pool
                and winner_ok
                and not needs_floor
                and healthy_known is not None
                and len(healthy_known) >= soft_depth
                and core_cut is not None
                and cid in known
                and known[cid] > core_cut
            ):
                holds.append({"channel_id": cid, "reason": "lazy_add_winner_ok"})
                continue
            if pool_full and cid in known and not needs_floor:
                cand_s = known[cid]
                if cand_s > worst_cur * (1.0 - gain) and cand_s > best_cur * 0.95:
                    holds.append({"channel_id": cid, "reason": "add_hysteresis_full_pool"})
                    continue
            # 曾被删除的渠道重入必须比现池最差成员好 replace_gain；否则同一渠道会
            # 在 target 边界来回 add/remove（2026-12-01 7473 实证）。首次新增不受
            # 此门限制（替换容差仍由 remove 侧 replace_gain 把关）。
            if (not needs_floor and worst_cur is not None and cid in known
                    and rem_ts is not None and rem_ts > 0
                    and known[cid] > worst_cur * (1.0 - gain)):
                holds.append({"channel_id": cid, "reason": "add_gain_not_met"})
                continue
            adds.append(cid)

    removes: list[int] = []
    pairs: dict[int, "int | None"] = {}
    reasons: dict[int, str] = {}
    dead_set = {int(c) for c in (dead_members or ())}
    sched = {int(c) for c in schedulable} if schedulable is not None else None
    # 明确失效（下架/用户禁用）且不在可调度集中的死成员零代价全量清理：
    # 不占用活成员 max_remove 限速，也不受 min_keep/allow_remove 阻塞。
    dead_prune_ids = (
        sorted(cid for cid in current_ids if cid in dead_set and (sched is None or cid not in sched))
        if dead_set else []
    )
    dead_pruned_set = set(dead_prune_ids)
    for cid in dead_prune_ids:
        removes.append(cid)
        pairs[cid] = None
        reasons[cid] = "dead_member_prune"

    candidates = [cid for cid in current_ids if cid not in target_set and cid not in dead_pruned_set]
    candidates.sort(key=lambda cid: (0 if cid in hijacker_set else 1,
                                     0 if cid in hard_bad_set else 1,
                                     0 if cid in evict_bad_set else 1,
                                     0 if cid in known else 1,
                                     -known.get(cid, 0.0), cid))
    if not allow_remove or max_remove <= 0:
        holds.extend({"channel_id": cid, "reason": "remove_not_allowed"}
                     for cid in candidates)
        return {"adds": adds, "removes": removes, "holds": holds, "pairs": pairs, "reasons": reasons}
    if sched is None:
        holds.extend({"channel_id": cid, "reason": "schedulable_unknown"}
                     for cid in candidates)
        return {"adds": adds, "removes": removes, "holds": holds, "pairs": pairs, "reasons": reasons}
    budget = max(0, len(sched) - keep)
    unused = sorted((cid for cid in adds if cid in known),
                    key=lambda cid: (known[cid], cid))
    kept_scores = [known[cid] for cid in target_ids if cid in known]
    worst_kept = max(kept_scores) if kept_scores else None
    live_removes = 0
    for cid in candidates:
        # 证据硬剔（缓存坍缩/线路 deny/成功率崩/价格劫持）优先于「满足严格门」的反向
        # 保护：严格门只看配置面，不看实测缓存与线路健康；2026-12-01 实证 5565 以
        # 0% 缓存满足严重门被永久保护、每轮 add 失败又跳过删除，坏线路永不退池。
        if cid in protected_set and cid not in (hard_bad_set | hijacker_set | soft_bad_set | evict_bad_set):
            holds.append({"channel_id": cid, "reason": "strict_gate_protected"})
            continue
        if live_removes >= int(max_remove):
            holds.append({"channel_id": cid, "reason": "max_remove"})
            continue
        is_hard_bad = cid in hard_bad_set
        crt_ts = created_map.get(cid)
        if not is_hard_bad and crt_ts is not None and crt_ts > 0:
            if snap_ts is not None and crt_ts > snap_ts:
                holds.append({"channel_id": cid, "reason": "causal_newer_member"})
                continue
        score = known.get(cid)
        forced = removable is not None and removable.get(cid) is True
        is_hijacker = cid in hijacker_set
        is_evict_bad = cid in evict_bad_set
        is_soft_bad = cid in soft_bad_set
        reason = None
        paired = None
        if is_hijacker:
            reason = "price_asc_hijacker"
        elif is_hard_bad:
            reason = "hard_unhealthy"
        elif is_evict_bad:
            reason = "degraded_spread"
        elif is_soft_bad:
            paired = next(iter(unused), None)
            if paired is None:
                holds.append({"channel_id": cid,
                              "reason": "soft_evidence_no_replacement"})
                continue
            reason = "soft_evidence"
        elif lazy_pool:
            # 生产守护模式（lazy_pool=True）下：当目标优带成员已全部在池且满足池底时，
            # 对明显劣于目标最差成员（超过 max(gain, STATELESS_REPLACE_GAIN=18%) 滞回带）的
            # 池外滞留成员仍允许出清，避免 manual 池高价成员永久滞留死区；
            # 目标尚未完全在池或差幅在滞回带内则保持 lazy_deadband_keep 防多机乒乓。
            lazy_margin = max(gain, STATELESS_REPLACE_GAIN)
            if (
                policy_remove
                and score is not None
                and worst_kept is not None
                and bool(target_set)
                and target_set <= sched
                and len(target_set) >= keep
                and score > worst_kept * (1.0 + lazy_margin)
            ):
                reason = "outperformed_by_pool"
            else:
                holds.append({"channel_id": cid, "reason": "lazy_deadband_keep"})
                continue
        elif not forced and not policy_remove:
            # 策略删（评分替换/容量收缩类）关：auto 池只允许证据硬删
            # （hijacker/hard_unhealthy/degraded_spread/forced），防止把需求优化
            # 写成 auto 池的常态删除（2026-11-27 会诊决议 A2）。
            holds.append({"channel_id": cid, "reason": "policy_remove_disabled"})
            continue
        elif score is not None:
            paired = next((c for c in unused
                           if known[c] <= score * (1.0 - gain)), None)
            if paired is not None:
                reason = "replaced_by_better_score"
            elif (capacity is not None and len(sched) > int(capacity)
                  and worst_kept is not None
                  and score > worst_kept * (1.0 + gain)):
                reason = "capacity_shrink"
            elif (worst_kept is not None
                  and score > worst_kept * (1.0 + gain)
                  and len(target_set & sched) >= keep):
                # 目标优带成员已在池且满足池底时，不再让池外更差成员卡在 no_better_candidate 永久滞留。
                reason = "outperformed_by_pool"
            else:
                holds.append({"channel_id": cid,
                              "reason": ("replace_gain_not_met" if unused
                                         else "no_better_candidate")})
                continue
        elif not forced:
            holds.append({"channel_id": cid,
                          "reason": ("strict_gate_not_violated"
                                     if removable is not None else "score_unknown")})
            continue
        if cid in sched:
            if budget <= 0:
                holds.append({"channel_id": cid, "reason": "min_keep"})
                continue
            budget -= 1
        removes.append(cid)
        live_removes += 1
        pairs[cid] = paired
        if paired is not None:
            unused.remove(paired)
        reasons[cid] = reason or "strict_gate_violated"
    return {"adds": adds, "removes": removes, "holds": holds,
            "pairs": pairs, "reasons": reasons}


def member_readback_defects(want_members, sub: dict | None, *,
                            min_schedulable: int | None = None,
                            added: "Iterable[int] | None" = None,
                            removed: "Iterable[int] | None" = None,
                            strict: bool = True) -> list[str]:
    """写后成员读回断言（纯函数）。"""
    got = _member_ids(sub)
    if got is None:
        return ["members_unknown: " + ", ".join(_member_defects(sub) or ["来源不明"])]
    got_set = set(got)
    defects: list[str] = []
    if strict:
        want = sorted({int(c) for c in want_members})
        if want != got:
            defects.append(f"members want={want} got={got}")
    else:
        missing_added = sorted({int(c) for c in (added or ())} - got_set)
        still_present = sorted({int(c) for c in (removed or ())} & got_set)
        if missing_added:
            defects.append(f"added_missing={missing_added} got={got}")
        if still_present:
            defects.append(f"removed_still_present={still_present} got={got}")
    if min_schedulable is not None:
        sched = _schedulable_member_ids(sub) or []
        if len(sched) < int(min_schedulable):
            defects.append(f"schedulable={len(sched)} < {int(min_schedulable)}")
    return defects


def _fresh_price_rows(rows: list[dict], model: str, members: list[int], *,
                      now: float | None = None,
                      ttl_hours: float = SNAPSHOT_STALE_HOURS
                      ) -> tuple[dict[int, dict], list[str]]:
    """成员 → 新鲜市场行 join（OMP 价链输入面；纯函数）。"""
    now_ts = time.time() if now is None else float(now)
    ttl_s = float(ttl_hours) * 3600.0
    wanted = {int(c) for c in members}
    prices: dict[int, dict] = {}
    stamps: dict[int, float] = {}
    for row in rows:
        if not isinstance(row, dict) or row.get("model_name") != model:
            continue
        try:
            cid = int(row.get("channel_id"))
        except (TypeError, ValueError):
            continue
        if cid not in wanted:
            continue
        stamp = _epoch_of(row.get("observed_at"))
        if stamp is None:
            continue
        if now_ts - stamp > ttl_s:
            continue
        if cid in prices and stamps.get(cid, 0.0) >= stamp:
            continue
        prices[cid] = row
        stamps[cid] = stamp
    defects = [f"missing_or_stale_price_row:{cid}" for cid in sorted(wanted)
               if cid not in prices]
    return prices, defects


__all__ = [
    "AUTO_MODE",
    "DEFAULT_REPLACE_GAIN",
    "MANUAL_MODE",
    "MEMBER_CAPACITY",
    "STATELESS_REPLACE_GAIN",
    "SNAPSHOT_STALE_HOURS",
    "STRICT_MEMBER_HIT_FIELD",
    "STRICT_MEMBER_RATIO_FIELD",
    "STRICT_POOL_GATES",
    "UNKNOWN_MODE",
    "_epoch_of",
    "_fmt_ratio",
    "_fresh_price_rows",
    "_historical_member_ids",
    "_member_created_at",
    "_member_defects",
    "_member_ids",
    "_member_ratio_and_hit",
    "_member_removed_at",
    "_num",
    "_pool_mode",
    "_satisfies_strict_gate",
    "_schedulable_member_ids",
    "_strict_gate_violation",
    "calibrate_strict_gate",
    "choose_calibrated_strict_ratio",
    "member_readback_defects",
    "overlay_live_member_stats",
    "plan_member_ops",
    "channel_deny_channels",
    "channel_local_failure_signals",
]


# 请求路径线路证据 → 成员池自动修复接线（2026-11-27 实证缺口，自 a6api_pool_gates
# 迁入控制模块体量）：relay 请求路径把不可用/被拒线路记进 channel-health.json，但慢层
# 成员池从不读它 → 坏线路一直留在订阅池被打（deepseek-v4.1-flash-1017 的 7085/7288 被
# deny 却未被剔除）。这里是 member_targets deny_fn 的唯一真源 → hard_unhealthy →
# remove_member 自动剔除，下个 apply tick 生效。坏/缺文件 → 空集（fail-open，绝不阻
# 断 apply）。
CHANNEL_HEALTH_PATH = Path.home() / ".cache" / "dotai" / "a6api-router" / "channel-health.json"
UNAVAILABLE_CHANNELS_PATH: Path | None = None
UNAVAILABLE_CHANNEL_TTL_S = 6 * 3600


def _unavailable_channels_path(path: Path | None = None) -> Path:
    if path is not None:
        return Path(path)
    if UNAVAILABLE_CHANNELS_PATH is not None:
        return Path(UNAVAILABLE_CHANNELS_PATH)
    override_dir = (os.environ.get("DOTAI_ROUTE_WRITE_STATE_DIR") or "").strip()
    if override_dir:
        return Path(override_dir).expanduser() / "unavailable-channels.json"
    return Path(CHANNEL_HEALTH_PATH).parent / "unavailable-channels.json"
POOL_DENY_EVICT_MIN = 3  # events 明细兜底阈值：与写面 DENY_MIN_FAILURES 单一真源
# （2026-11-27 会诊决议 A8：deny 列表恒进为主路径；events 分支是防手改/旧格式文件的
# 纵深防御，阈值故意同写面——任何 count≥3 已被写面聚合进 deny 列表，此分支可证冗余）
# 运行时示例：7288 deny∈名单（累计 208 次拒绝）但 events=4 —— deny 恒进已覆盖。
CHANNEL_DENY_MAX_AGE_S = 24 * 3600
CHANNEL_LOCAL_SIGNAL_MAX_AGE_S = 6 * 3600


def _load_channel_health_doc(
    path: Path | None = None,
    *,
    max_age_s: float | None = None,
    now: float | None = None,
) -> dict | None:
    """读取 `channel-health.json` 并校验新鲜度（超龄返回 None，防僵尸故障长期滞留）。"""
    target = Path(path) if path is not None else CHANNEL_HEALTH_PATH
    try:
        raw_text = target.read_text(encoding="utf-8")
        data = json.loads(raw_text)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    if max_age_s is not None and max_age_s > 0:
        now_ts = time.time() if now is None else float(now)
        ts = _epoch_of(data.get("generated_at") or data.get("updated_at") or data.get("observed_at"))
        if ts is None:
            try:
                ts = float(target.stat().st_mtime)
            except OSError:
                ts = None
        if ts is not None and (now_ts - ts) > float(max_age_s):
            return None
    return data


def load_unavailable_channels(
    model: str | None,
    *,
    path: Path | None = None,
    now: float | None = None,
) -> set[int]:
    """读取尚未过期的上游 400 `channel_disabled_or_unavailable` 临时排除集合（6h TTL，自动过期）。"""
    if not model:
        return set()
    target = _unavailable_channels_path(path)
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return set()
    if not isinstance(data, dict):
        return set()
    by_model = data.get("models")
    if not isinstance(by_model, dict):
        return set()
    entries = by_model.get(model)
    if not isinstance(entries, dict):
        return set()
    now_ts = time.time() if now is None else float(now)
    out: set[int] = set()
    for raw_cid, raw_exp in entries.items():
        try:
            cid = int(raw_cid)
            exp = float(raw_exp)
        except (TypeError, ValueError):
            continue
        if cid > 0 and exp > now_ts:
            out.add(cid)
    return out


def record_unavailable_channel(
    model: str,
    channel_id: int,
    *,
    ttl_s: float = UNAVAILABLE_CHANNEL_TTL_S,
    path: Path | None = None,
    now: float | None = None,
) -> None:
    """将上游明确返回 `channel_disabled_or_unavailable` 的渠道记入有界 TTL 侧车（自动剪枝过期项）。"""
    if not model or not isinstance(channel_id, int) or isinstance(channel_id, bool) or channel_id <= 0:
        return
    target = _unavailable_channels_path(path)
    now_ts = time.time() if now is None else float(now)
    try:
        existing = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        existing = {}
    models_map = existing.get("models") if isinstance(existing, dict) else {}
    if not isinstance(models_map, dict):
        models_map = {}
    cleaned: dict[str, dict[str, float]] = {}
    for m_key, m_entries in models_map.items():
        if not isinstance(m_key, str) or not isinstance(m_entries, dict):
            continue
        kept = {}
        for k, v in m_entries.items():
            try:
                if int(k) > 0 and float(v) > now_ts:
                    kept[str(int(k))] = float(v)
            except (TypeError, ValueError):
                continue
        if kept:
            cleaned[m_key] = kept
    cleaned.setdefault(model, {})[str(int(channel_id))] = round(now_ts + float(ttl_s), 3)
    payload = json.dumps({"schema_version": 1, "updated_at": round(now_ts, 3), "models": cleaned}, ensure_ascii=False, indent=2) + "\n"
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, target)
    except OSError:
        pass


def channel_deny_channels(model: str | None,
                          path: Path | None = None,
                          *,
                          now: float | None = None,
                          max_age_s: float | None = CHANNEL_DENY_MAX_AGE_S) -> set[int]:
    """请求路径线路证据 → 不可选线路集合。

    口径：`deny.<model>` 列表恒排除；`events` 明细同模型累计 count ≥ POOL_DENY_EVICT_MIN
    也排除；默认读面同时并入未过期的上游 400 `channel_disabled_or_unavailable` 临时排除集合。
    模型名按请求 wire 精确匹配（channel-health 的 key 就是请求 wire）。
    超龄文件（默认 > 24h）忽略，防止定时采集停止后陈旧故障永久锁死渠道。
    """
    if not model:
        return set()
    bad: set[int] = set()
    if path is None:
        bad.update(load_unavailable_channels(model, now=now))
    data = _load_channel_health_doc(path, max_age_s=max_age_s, now=now)
    if data is None:
        return bad
    deny = data.get("deny") or {}
    if isinstance(deny, dict):
        for cid in deny.get(model) or []:
            if isinstance(cid, int) and not isinstance(cid, bool):
                bad.add(cid)
            elif isinstance(cid, str) and cid.isdigit():
                bad.add(int(cid))
    events = data.get("events") or []
    if isinstance(events, list):
        for row in events:
            if not isinstance(row, dict) or row.get("model") != model:
                continue
            count = row.get("count")
            if isinstance(count, int) and not isinstance(count, bool) and count >= POOL_DENY_EVICT_MIN:
                cid = row.get("channel")
                if isinstance(cid, int) and not isinstance(cid, bool):
                    bad.add(cid)
                elif isinstance(cid, str) and cid.isdigit():
                    bad.add(int(cid))
    return bad


LOCAL_FAIL_MIN_SAMPLES = 5
LOCAL_FAIL_MIN_ERRORS = 2
LOCAL_FAIL_WARN_RATE = 0.20
LOCAL_FAIL_SOFT_DENY_RATE = 0.50


def channel_local_failure_signals(
    model: str | None,
    path: Path | None = None,
    *,
    now: float | None = None,
    max_age_s: float | None = CHANNEL_LOCAL_SIGNAL_MAX_AGE_S,
) -> tuple[dict[int, float], set[int]]:
    """从 `channel-health.json`（账号控制台 24h 同窗 ok + events 计数）提炼失败惩罚与软排除。

    返回 `(multipliers, soft_deny)`：
      - 样本 `ok + fail >= 5` 且 `fail >= 2` 且 `fail_rate > 20%` → 有界惩罚 `1.0..3.0`；
      - 样本 `ok + fail >= 5` 且 `fail >= 3` 且 `fail_rate >= 50%` → 加入 `soft_deny`。
    文件缺失/损坏/超龄（默认 > 6h）返回 `({}, set())`（fail-open，不阻断主流程且不污染共享缓存）。
    """
    if not model:
        return {}, set()
    data = _load_channel_health_doc(path, max_age_s=max_age_s, now=now)
    if data is None:
        return {}, set()

    ok_map: dict[int, int] = {}
    ok_section = (data.get("ok") or {}).get(model)
    if isinstance(ok_section, dict):
        for raw_cid, cnt in ok_section.items():
            try:
                cid = int(raw_cid)
                n = int(cnt)
            except (TypeError, ValueError):
                continue
            if cid > 0 and n > 0:
                ok_map[cid] = n

    fail_map: dict[int, int] = {}
    for row in (data.get("events") or []):
        if not isinstance(row, dict) or row.get("model") != model:
            continue
        raw_cid = row.get("channel")
        cnt = row.get("count", 0)
        try:
            cid = int(raw_cid)
            n = int(cnt)
        except (TypeError, ValueError):
            continue
        if cid > 0 and n > 0:
            fail_map[cid] = fail_map.get(cid, 0) + n

    mults: dict[int, float] = {}
    soft_deny: set[int] = set()
    for cid, fails in fail_map.items():
        if fails < LOCAL_FAIL_MIN_ERRORS:
            continue
        total = fails + ok_map.get(cid, 0)
        if total < LOCAL_FAIL_MIN_SAMPLES:
            continue
        fail_rate = fails / total
        if fail_rate > LOCAL_FAIL_WARN_RATE:
            mults[cid] = round(1.0 + min(2.0, fail_rate * 3.0), 4)
        if fails >= 3 and fail_rate >= LOCAL_FAIL_SOFT_DENY_RATE:
            soft_deny.add(cid)
    return mults, soft_deny


#: 证据硬剔理由（plan/apply 共用）：满足严格门也不能阻止这些删除。
EVIDENCE_HARD_REASONS = frozenset({"hard_unhealthy", "price_asc_hijacker", "degraded_spread"})
#: 新增失败轮仍允许执行的硬剔子集（硬坏与低价劫持即使无关 add 失败也必须清理，前提仍守住 min_keep）。
ADD_FAILURE_EVICT_REASONS = frozenset({"hard_unhealthy", "price_asc_hijacker"})
POOL_EVICT_CACHE_HIT_BPS = 3000
POOL_CACHE_EVICT_MIN_SAMPLES = 20
PRICE_ASC_HIJACK_ADMIT_TOL = 1.18
PRICE_ASC_HIJACK_EVICT_TOL = 1.26

COST_BLEED_WINDOW_S = 6 * 3600
COST_BLEED_MIN_CALLS = 20
COST_BLEED_MIN_SHARE = 0.60
COST_BLEED_RAW_SPREAD = 1.12


def load_a6api_charge_rows(state_dir: Path | None = None) -> list[dict]:
    """只读加载本地 billing-guard/charge_snapshot.json 的 a6api 扣费明细行（零远端请求）。"""
    from . import billing_events as _be
    base = _be.state_dir(state_dir)
    path = Path(base) / "charge_snapshot.json"
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    stations = doc.get("stations") if isinstance(doc, dict) else None
    a6 = stations.get("a6api") if isinstance(stations, dict) else None
    rows = a6.get("rows") if isinstance(a6, dict) else None
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


_BLEED_BAD_FAILURE_CODES = frozenset({
    "all_upstreams_failed",
    "upstream_unavailable_retry",
    "upstream_unavailable",
    "upstream_error",
    "upstream_invalid_response",
    "do_request_failed",
    "empty_response",
    "empty_stream_response",
})


def _is_healthy_bleed_peer(row: dict) -> bool:
    """判断市场行是否具备作为成本渗血低价对照基线的健康资质（排除残血/无缓存/禁用/冷却/未恢复故障渠道）。"""
    if row.get("user_channel_disabled") is True or row.get("supplier_channel_disabled") is True:
        return False
    avail = row.get("listing_availability")
    if avail is False or avail == 0:
        return False
    if _cr._is_row_cooling(row) or _cr.is_tail_outage(row) or _is_cache_collapsed(row):
        return False
    sr24 = _num(row.get("success_rate_24h"))
    if sr24 is not None and sr24 < 9000:
        return False
    sr_rec = _num(row.get("recent_success_rate"))
    samples = _num(row.get("sample_count"))
    if sr_rec is not None and (samples is None or samples >= 20) and sr_rec < 8500:
        return False
    failure = str(row.get("last_failure_code") or "").strip()
    if failure in _BLEED_BAD_FAILURE_CODES:
        fail_at = _num(row.get("last_failure_at"))
        ok_at = _num(row.get("last_success_at"))
        if fail_at is None or ok_at is None or fail_at <= 0 or ok_at <= 0 or fail_at >= ok_at:
            return False
    return True


def _row_eff_cost_estimate(row: dict) -> float | None:
    """仅作成本渗血预筛的有效成本估算（防止低裸价低缓存劫持渠借刀误杀高缓存最优主渠）。"""
    try:
        p, _pflags = _cr.prices(row)
        h = _cr.cache_rate(row, [])
        if p is None or h is None:
            return None
        eff = _cr.effective_cost(p, h, _cr.Workload())
        return float(eff) if (eff is not None and math.isfinite(float(eff)) and float(eff) > 0) else None
    except (TypeError, ValueError, KeyError):
        return None


def _normal_raw_anchor(values: Iterable[float], *, promo_gap: float = 3.0) -> float | None:
    """常态挂牌裸价锚点：与 channel_ranker._normal_anchor_index 同口径，仅跳过前排孤立单条极端促销，绝不把尾部 12×–20× 贵渠当锚点。"""
    ordered = sorted(v for v in values if math.isfinite(v) and v > 0)
    n = len(ordered)
    if n == 0:
        return None
    if n < 4:
        return ordered[0]
    nxt = ordered[1]
    if (
        nxt >= ordered[0] * promo_gap
        and ordered[2] < nxt * 2.0
        and ordered[3] < nxt * 2.0
    ):
        return nxt
    return ordered[0]


def _is_consume_charge_type(row_type: object) -> bool:
    """判断扣费明细行 type 是否为消费记录（None 兼容旧格式；2 / 2.0 / '2' 视为消费）。"""
    if row_type is None:
        return True
    if isinstance(row_type, bool):
        return False
    if isinstance(row_type, (int, float)):
        return math.isfinite(float(row_type)) and float(row_type) == 2.0
    text = str(row_type).strip()
    if text == "2":
        return True
    try:
        return float(text) == 2.0
    except ValueError:
        return False


def detect_cost_bleed_channels(
    charge_rows: Iterable[dict],
    live_rows: Iterable[dict],
    subs_by_model: dict[str, list[dict]],
    *,
    now: float | None = None,
    window_s: float = COST_BLEED_WINDOW_S,
    min_calls: int = COST_BLEED_MIN_CALLS,
    min_share: float = COST_BLEED_MIN_SHARE,
    raw_spread: float = COST_BLEED_RAW_SPREAD,
    excluded_peers_by_model: Mapping[str, set[int]] | None = None,
) -> dict[str, set[int]]:
    """动态成本渗血检测（纯函数）：识别被 A6API 粘滞亲和锁死烧钱的偏贵池成员。

    触发条件（全满足才触发，防误伤与乒乓）：
    1. 在滚动 `window_s`（默认 6h）内，该成员承载该模型 ≥`min_calls` 次消费调用（type==2）且占 ≥`min_share`（60%）总费用；
    2. 同一订阅池内存在至少 1 个**未冷却、健康（非无缓存/低成功率/未恢复故障/禁用/本地拒绝）且非极端促销离群**的更便宜同行；
    3. 该成员挂牌裸价 > 该健康常态同行裸价 × `raw_spread`（1.12×），且若两者皆可算有效成本，其有效成本亦高于该同行。
    """
    now_ts = time.time() if now is None else float(now)
    promo_gap = float(getattr(_cr, "DEFAULT_PROMO_GAP", 3.0))
    raw_by_mc: dict[tuple[str, int], float] = {}
    eff_by_mc: dict[tuple[str, int], float] = {}
    healthy_market_raws: dict[str, list[float]] = {}
    healthy_by_mc: dict[tuple[str, int], bool] = {}
    for row in live_rows:
        if not isinstance(row, dict):
            continue
        m = str(row.get("model_name") or "").strip()
        try:
            cid = int(row.get("channel_id"))
        except (TypeError, ValueError):
            continue
        if not m or cid <= 0:
            continue
        ratio = None
        for key in ("realtime_ratio_usd", "ratio"):
            val = _num(row.get(key))
            if val is not None and val > 0:
                ratio = val
                break
        if ratio is None:
            micros = _num(row.get("input_price_micros"))
            if micros is not None and micros > 0:
                ratio = micros / 1_000_000.0
        if ratio is not None and ratio > 0:
            raw_by_mc[(m, cid)] = ratio
            eff_val = _row_eff_cost_estimate(row)
            if eff_val is not None:
                eff_by_mc[(m, cid)] = eff_val
            is_ok = _is_healthy_bleed_peer(row)
            healthy_by_mc[(m, cid)] = is_ok
            if is_ok:
                healthy_market_raws.setdefault(m, []).append(ratio)

    spend_by_model: dict[str, dict[int, tuple[int, float]]] = {}
    for row in charge_rows:
        if not isinstance(row, dict):
            continue
        if not _is_consume_charge_type(row.get("type")):
            continue
        m = str(row.get("model_name") or "").strip()
        if not m:
            continue
        ts = _epoch_of(row.get("created_at"))
        if ts is not None and ts > 1e12:
            ts = ts / 1000.0
        if ts is None or (now_ts - ts) > float(window_s):
            continue
        try:
            cid = int(row.get("channel") or row.get("channel_id") or 0)
        except (TypeError, ValueError):
            continue
        q = _num(row.get("quota"))
        if cid <= 0 or q is None or q <= 0:
            continue
        slot = spend_by_model.setdefault(m, {})
        prev_n, prev_q = slot.get(cid, (0, 0.0))
        slot[cid] = (prev_n + 1, prev_q + q)

    bleed: dict[str, set[int]] = {}
    for model, subs in (subs_by_model or {}).items():
        if not subs:
            continue
        sub = pool_preview.canonical_subscription(subs) or subs[0]
        sched = set(_schedulable_member_ids(sub) or ())
        cooling = set(_cooling_member_ids(sub))
        excluded = set((excluded_peers_by_model or {}).get(model) or ())
        healthy_sched = sched - cooling - excluded
        if not healthy_sched:
            continue
        # 仅把健康且非极端促销离群的池内同行纳入基线池，防止残血 0% 缓存或 0.05× 促销离群误杀正常主渠
        market_anchor = _normal_raw_anchor(healthy_market_raws.get(model) or (), promo_gap=promo_gap)
        promo_floor = (market_anchor / promo_gap) if (market_anchor is not None and market_anchor > 0) else 0.0
        peer_raws = {
            cid: raw_by_mc[(model, cid)]
            for cid in healthy_sched
            if (model, cid) in raw_by_mc
            and healthy_by_mc.get((model, cid), False)
            and raw_by_mc[(model, cid)] >= promo_floor - 1e-12
        }
        if not peer_raws:
            continue
        per_cid = spend_by_model.get(model) or {}
        total_q = sum(q for _, q in per_cid.values())
        if total_q <= 0:
            continue
        # 遍历 6h 窗口内实际发生大额消费的渠道（含刚被驱逐出池的渗血渠），避免驱逐后下一轮失忆复活导致 add/remove 乒乓
        flagged: set[int] = set()
        for cid, (calls, q) in per_cid.items():
            if calls < int(min_calls) or (q / total_q) < float(min_share):
                continue
            ratio = raw_by_mc.get((model, cid))
            if ratio is None or ratio <= 0:
                continue
            cand_eff = eff_by_mc.get((model, cid))
            has_cheaper_peer = any(
                pid != cid
                and ratio > pr * float(raw_spread)
                and (
                    cand_eff is None
                    or (model, pid) not in eff_by_mc
                    or cand_eff > eff_by_mc[(model, pid)]
                )
                for pid, pr in peer_raws.items()
            )
            if has_cheaper_peer:
                flagged.add(cid)
        if flagged:
            bleed[model] = flagged
    return bleed


def _cache_evict_floor_bps(model: str | None) -> int:
    """按模型取缓存坍缩硬剔除地板（routing-policy.json `canonical_floor_bps` 优先，缺省 3000）。"""
    if model:
        floors = _cr.routing_policy.load_cache_floors()
        entry = floors.get(str(model))
        if isinstance(entry, dict):
            ov = entry.get("override_bps")
            raw = entry.get("canonical_floor_bps") if ov is None else ov
            if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
                return int(raw)
    return POOL_EVICT_CACHE_HIT_BPS


def _is_cache_collapsed(row: dict, *, floor_bps: int | None = None) -> bool:
    """缓存命中结构性坍缩（24h 命中率低于模型地板、显式 zero 态或描述自述无缓且缺有效命中）。"""
    state = row.get("cache_hit_state")
    hit = row.get("cache_hit_rate_24h")
    floor = _cache_evict_floor_bps(row.get("model_name")) if floor_bps is None else int(floor_bps)
    samples = row.get("sample_count")
    has_enough_samples = (
        isinstance(samples, (int, float))
        and not isinstance(samples, bool)
        and samples >= POOL_CACHE_EVICT_MIN_SAMPLES
    )
    if state == "zero":
        # 平台显式标 zero（即便 cache_hit_rate_24h 为 None）即确认无缓存：样本充足或描述自述无缓直接剔除
        return has_enough_samples or _cr.no_cache_description(row.get("description"))
    if not isinstance(hit, (int, float)) or isinstance(hit, bool):
        return _cr.no_cache_description(row.get("description"))
    if not has_enough_samples:
        return False
    return hit < floor
