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
from .a6api_pool_ops_channel_health import (
    ADD_FAILURE_EVICT_REASONS,
    CHANNEL_DENY_MAX_AGE_S,
    CHANNEL_HEALTH_PATH,
    CHANNEL_LOCAL_SIGNAL_MAX_AGE_S,
    CIRCUIT_BLOCKED_STATES,
    COST_BLEED_MIN_CALLS,
    COST_BLEED_MIN_SHARE,
    COST_BLEED_RAW_SPREAD,
    COST_BLEED_WINDOW_S,
    DEAD_INEFFECTIVE_REASONS,
    DEAD_MEMBER_STATES,
    EVIDENCE_HARD_REASONS,
    LOCAL_FAIL_MIN_ERRORS,
    LOCAL_FAIL_MIN_SAMPLES,
    LOCAL_FAIL_SOFT_DENY_RATE,
    LOCAL_FAIL_WARN_RATE,
    POOL_CACHE_EVICT_MIN_SAMPLES,
    POOL_DENY_EVICT_MIN,
    POOL_EVICT_CACHE_HIT_BPS,
    PRICE_ASC_HIJACK_ADMIT_TOL,
    PRICE_ASC_HIJACK_EVICT_TOL,
    UNAVAILABLE_CHANNELS_PATH,
    UNAVAILABLE_CHANNEL_TTL_S,
    _BLEED_BAD_FAILURE_CODES,
    _cache_evict_floor_bps,
    _cooling_member_ids,
    _dead_member_ids,
    _epoch_of,
    _historical_member_ids,
    _is_cache_collapsed,
    _is_consume_charge_type,
    _is_dead_member_entry,
    _is_healthy_bleed_peer,
    _load_channel_health_doc,
    _member_created_at,
    _member_defects,
    _member_ids,
    _member_removed_at,
    _normal_raw_anchor,
    _num,
    _row_eff_cost_estimate,
    _schedulable_member_ids,
    _unavailable_channels_path,
    channel_deny_channels,
    channel_local_failure_signals,
    detect_cost_bleed_channels,
    is_circuit_blocked,
    load_a6api_charge_rows,
    load_unavailable_channels,
    record_unavailable_channel,
)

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
STATELESS_REPLACE_GAIN = 0.25
WARM_MEMBER_GRACE_S = 1800.0  # 30 分钟热缓存保护窗：刚入池的健康成员不因边际分差被反复换掉打穿缓存
SNAPSHOT_STALE_HOURS = 24.0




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
            # GET /api/subscriptions 的 market_stats 只返回实时 p50_ttft_ms、不返回 recent_p50_ms；
            # 若保留旧快照的 recent_p50_ms 与新 p50_ttft_ms 跨时刻混比，会制造假 ttft_conflict，
            # 把在册健康成员踢出 latency_gate 基线并误判 pathological_ttft（导致双账号乒乓与高价回落）。
            if ms.get("p50_ttft_ms") is not None and ms.get("recent_p50_ms") is None:
                merged.pop("recent_p50_ms", None)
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
    soft_depth = min(len(target_ids), _cr.DEFAULT_TARGET_MIN) if target_ids else keep
    needs_floor = healthy_known is not None and len(healthy_known) < min(keep, soft_depth)
    # 打破 lazy_add_winner_ok + min_keep 死锁：
    # 当现池有明确待驱逐成员（evict_bad/hard_unhealthy/hijacker）且扣除这些成员后
    # 留存健康成员数 < min(keep, soft_depth) 时，必须允许先补入目标替代成员，
    # 否则 min_keep 拒绝删除、lazy_add_winner_ok 拒绝补入，偏贵坏成员永久滞留（如 glm-5.4 #3568）。
    evictable_in_pool = hard_bad_set | hijacker_set | evict_bad_set
    retained_healthy = (
        healthy_known - evictable_in_pool
        if healthy_known is not None else None
    )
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
    if allow_add:
        for cid in target_ids:
            if cid in current_set:
                continue
            needs_evict_replacement = (
                retained_healthy is not None
                and len(retained_healthy) + len(adds) < min(keep, soft_depth)
            )
            rem_ts = removed_map.get(cid)
            if rem_ts is not None and rem_ts > 0 and not needs_floor and not needs_evict_replacement:
                if snap_ts is not None and rem_ts > snap_ts:
                    holds.append({"channel_id": cid, "reason": "causal_newer_removal"})
                    continue
            if (
                lazy_pool
                and winner_ok
                and not needs_floor
                and not needs_evict_replacement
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
    # 不受 min_keep/allow_remove 阻塞（死成员清理由平台事实驱动）。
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
    if not allow_remove:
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
    for cid in candidates:
        # 证据硬剔（缓存坍缩/线路 deny/成功率崩/价格劫持）优先于「满足严格门」的反向
        # 保护：严格门只看配置面，不看实测缓存与线路健康；2026-12-01 实证 5565 以
        # 0% 缓存满足严重门被永久保护、每轮 add 失败又跳过删除，坏线路永不退池。
        if cid in protected_set and cid not in (hard_bad_set | hijacker_set | soft_bad_set | evict_bad_set):
            holds.append({"channel_id": cid, "reason": "strict_gate_protected"})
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
            # 生产守护模式（lazy_pool=True）下：
            # 1) 刚入池 30 分钟内的健康成员保留热缓存保护窗（防多机快照轻微波动引发连续冷启动）；
            # 2) 当目标优带成员已全部在池且满足池底时，对明显劣于目标最差成员（超过 max(gain, STATELESS_REPLACE_GAIN=25%)）
            #    的池外滞留成员仍允许出清，避免高价成员永久滞留。
            if (
                crt_ts is not None
                and crt_ts > 0
                and snap_ts is not None
                and 0 <= snap_ts - crt_ts < WARM_MEMBER_GRACE_S
            ):
                holds.append({"channel_id": cid, "reason": "warm_cache_grace"})
                continue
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
                # 严重超价/成本劣化成员（evict_bad）绝不因 min_keep=2 滞留池内烧账单：
                # 只要删除后池内仍留存至少 1 条可调度成员，即允许直接驱逐。
                removed_sched = sum(1 for r in removes if r in sched)
                can_evict_to_one = is_evict_bad and (len(sched) - removed_sched - 1) >= 1
                if not can_evict_to_one:
                    holds.append({"channel_id": cid, "reason": "min_keep"})
                    continue
            else:
                budget -= 1
        removes.append(cid)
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


