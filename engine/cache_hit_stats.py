#!/usr/bin/env python3
"""cache_hit_stats — 缓存命中率纯事件归一、天然 miss 过滤、窗口统计与小时桶聚合内核（Layer 1，零文件 IO）。

从 ``cache_hit_rate.py`` 拆离的纯计算模块，负责：
- 过滤/状态枚举常量与 ``CacheConfig`` / ``NormalizedEvent`` / ``Transition`` 数据模型；
- 模型名归一化、usage cache_read 提取、失败重试判定与时间戳/行解析；
- 按 conv 配对与 8 项天然 miss 过滤（``pair_and_filter_events``）；
- 窗口/基线/小时桶统计与置信度判定（``calculate_window_stats*`` / ``calculate_baseline*`` / ``determine_confidence``）。
"""

from __future__ import annotations

from dataclasses import dataclass
import datetime
from datetime import timezone
import hashlib
import json
import math
import re
import sys
from typing import Any, Sequence

# 过滤原因标识（顺序与命名严格符合契约）
FILTER_FIRST = "first"
FILTER_GAP = "gap"
FILTER_REWRITE = "rewrite"
FILTER_PARALLEL = "parallel"
FILTER_RETRY = "retry"
FILTER_ROUTE_SWITCH = "route_switch"
FILTER_SHORT_PROMPT = "short_prompt"
FILTER_INVALID_USAGE = "invalid_usage"

ALL_FILTER_KEYS = (
    FILTER_FIRST,
    FILTER_GAP,
    FILTER_REWRITE,
    FILTER_PARALLEL,
    FILTER_RETRY,
    FILTER_ROUTE_SWITCH,
    FILTER_SHORT_PROMPT,
    FILTER_INVALID_USAGE,
)

# 状态枚举
STATUS_HEALTHY = "healthy"
STATUS_UNKNOWN = "unknown"
STATUS_LOW = "low"
STATUS_INCIDENT = "incident"
STATUS_CHRONIC = "chronic"
STATUS_STALE = "stale"


@dataclass(frozen=True)
class CacheConfig:
    min_prev_prompt_tokens: int = 2000
    max_gap_hours: float = 6.0
    hot_gap_minutes: float = 30.0
    parallel_threshold_seconds: float = 2.0
    rewrite_token_ratio: float = 0.70
    low_ratio: float = 0.50
    incident_ratio: float = 0.60
    chronic_ratio: float = 0.70
    incident_low_rate: float = 0.50
    incident_min_pairs: int = 8
    incident_min_tokens: int = 20000
    incident_min_convs: int = 3
    incident_min_active_hours: int = 2
    incident_min_span_seconds: float = 1800.0
    chronic_low_rate: float = 0.40
    chronic_min_pairs: int = 50
    chronic_min_tokens: int = 100000
    chronic_min_convs: int = 10
    chronic_min_active_hours: int = 6
    chronic_min_active_days: int = 3
    min_coverage: float = 0.50
    baseline_min_pairs: int = 20
    baseline_healthy_ratio: float = 0.80
    baseline_drop_threshold: float = 0.25
    baseline_relative_factor: float = 0.60
    stale_hours: float = 2.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_prev_prompt_tokens": self.min_prev_prompt_tokens,
            "max_gap_hours": self.max_gap_hours,
            "hot_gap_minutes": self.hot_gap_minutes,
            "low_ratio": self.low_ratio,
            "incident_ratio": self.incident_ratio,
            "chronic_ratio": self.chronic_ratio,
            "incident_min_span_seconds": self.incident_min_span_seconds,
            "incident_min_active_hours": self.incident_min_active_hours,
        }


_BASE_MODEL_PREFIXES = ("a6api", "openai", "anthropic", "google", "codex")
_PREFIX_CACHE: dict[str, Any] = {"key": None, "prefixes": frozenset(_BASE_MODEL_PREFIXES)}


def known_model_prefixes(env: Mapping[str, str] | None = None) -> frozenset[str]:
    """Return lowercase provider/station prefixes stripped by `normalize_model()`.

    Merges base prefixes with the current stations overlay (`id`, `aliases`,
    `balance_aliases` keys/values, `internal_stations`, and `extra_model_prefixes`),
    cached by overlay path + mtime_ns + size so hot loops stay O(1).
    """
    from ._compat import load_stations_overlay, resolve_stations_file

    path = resolve_stations_file(env=env)
    stamp: tuple[Any, ...]
    if path is not None and path.is_file():
        try:
            st = path.stat()
            stamp = (str(path), st.st_mtime_ns, st.st_size)
        except OSError:
            stamp = (str(path), None, None)
    else:
        stamp = (None, None, None)
    if env is None and _PREFIX_CACHE["key"] == stamp:
        return _PREFIX_CACHE["prefixes"]
    overlay = load_stations_overlay(env=env)
    prefixes = set(_BASE_MODEL_PREFIXES)
    for st_entry in overlay.get("stations") or ():
        if st_entry.get("id"):
            prefixes.add(str(st_entry["id"]).strip().lower())
        for alias in st_entry.get("aliases") or ():
            prefixes.add(str(alias).strip().lower())
    for k, v in (overlay.get("balance_aliases") or {}).items():
        if k:
            prefixes.add(str(k).strip().lower())
        if v:
            prefixes.add(str(v).strip().lower())
    for sid in overlay.get("internal_stations") or ():
        if sid:
            prefixes.add(str(sid).strip().lower())
    for extra in overlay.get("extra_model_prefixes") or ():
        s = str(extra).strip().lower().strip("/")
        if s:
            prefixes.add(s)
    result = frozenset(p for p in prefixes if p)
    if env is None:
        _PREFIX_CACHE["key"] = stamp
        _PREFIX_CACHE["prefixes"] = result
    return result


def normalize_model(model: str | None, provider: str = "") -> str:
    """归一化模型名：去除 provider 前缀（如 relay/deepseek-v4.1-flash -> deepseek-v4.1-flash）。"""
    if not model:
        return ""
    m = model.strip()
    if provider and m.startswith(f"{provider}/"):
        m = m[len(provider) + 1 :]
    elif "/" in m:
        parts = m.split("/", 1)
        if parts[0].lower() in known_model_prefixes():
            m = parts[1]
    return m


def extract_cache_read(
    usage: list[Any] | None, provider: str, model: str
) -> tuple[int | None, bool]:
    """从 usage 中提取与 provider/model 匹配的最终成功项 cache_read。"""
    if not usage or not isinstance(usage, list):
        return None, False

    target_norm = normalize_model(model, provider)
    matched_cr = None

    for u in usage:
        if not isinstance(u, dict):
            continue
        u_p = u.get("provider")
        u_m = u.get("model")
        if u_p and u_p != provider:
            continue
        if u_m and normalize_model(u_m, provider) != target_norm:
            continue

        raw_cr = u.get("cache_read")
        if raw_cr is not None:
            matched_cr = raw_cr

    if matched_cr is None:
        if len(usage) == 1 and isinstance(usage[0], dict):
            matched_cr = usage[0].get("cache_read")

    if matched_cr is None:
        return None, False

    if isinstance(matched_cr, (int, float)) and not math.isnan(matched_cr):
        val = int(matched_cr)
        if val < 0:
            return None, False
        return val, True

    return None, False


def check_try_failure(status: Any, tries: Any) -> bool:
    """检查是否属于失败重试（status 非成功，或 tries 含有错误/重试）。"""
    if status is not None:
        try:
            st = int(status)
            if st < 200 or st >= 300:
                return True
        except (ValueError, TypeError):
            return True

    if isinstance(tries, list) and tries:
        if len(tries) > 1:
            return True
        for t in tries:
            if isinstance(t, dict):
                t_st = t.get("status")
                if t_st is not None:
                    try:
                        if int(t_st) < 200 or int(t_st) >= 300:
                            return True
                    except (ValueError, TypeError):
                        return True
                if t.get("error") or t.get("fail") or t.get("again"):
                    return True

    return False


@dataclass
class NormalizedEvent:
    time: datetime.datetime
    conv_hash: str
    provider: str
    model: str
    status: int
    prompt_tokens: int
    prompt_turns: int
    cache_read: int | None
    is_usage_valid: bool
    has_try_failure: bool
    event_id: str
    is_parallel_member: bool = False


@dataclass
class Transition:
    conv_hash: str
    provider: str
    model: str
    time: datetime.datetime
    gap_seconds: float
    prev_prompt_tokens: int
    cache_read: int | None
    raw_ratio: float | None
    clamped_ratio: float | None
    is_low: bool
    is_capped: bool
    is_eligible: bool
    filtered_reason: str | None


def parse_timestamp(ts_str: Any) -> datetime.datetime:
    """解析 ISO 时间戳并归一化为 UTC 时区。非法值抛出 ValueError，不回退 now()。"""
    if isinstance(ts_str, datetime.datetime):
        if ts_str.tzinfo is None:
            return ts_str.replace(tzinfo=timezone.utc)
        return ts_str.astimezone(timezone.utc)
    if not isinstance(ts_str, str):
        raise ValueError(f"Invalid timestamp type: {type(ts_str).__name__}")
    s = ts_str.strip()
    if not s:
        raise ValueError("Empty timestamp string")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception as exc:
        raise ValueError(f"Invalid ISO timestamp: {ts_str!r}") from exc


def parse_raw_line(line: str) -> tuple[dict[str, Any] | None, bool]:
    """解析单行 JSON，格式损坏返回 (None, False)。"""
    s = line.strip()
    if not s:
        return None, True
    try:
        return json.loads(s), True
    except Exception:
        return None, False


def normalize_event(data: dict[str, Any]) -> NormalizedEvent | None:
    """将 routing 行字典归一化为内部事件对象。"""
    raw_time = data.get("time")
    if not raw_time:
        return None
    time_dt = parse_timestamp(raw_time)

    conv = str(data.get("conv") or "")
    if not conv:
        return None
    conv_hash = hashlib.sha256(conv.encode("utf-8")).hexdigest()[:16]

    provider = str(data.get("provider") or "").strip()
    raw_model = str(data.get("model") or "").strip()
    model = normalize_model(raw_model, provider)

    status_raw = data.get("status")
    try:
        status = int(status_raw) if status_raw is not None else 200
    except (ValueError, TypeError):
        status = 500

    prompt_data = data.get("prompt")
    prompt_tokens = 0
    prompt_turns = 0
    if isinstance(prompt_data, dict):
        prompt_tokens = int(prompt_data.get("tokens") or 0)
        prompt_turns = int(prompt_data.get("turns") or 0)

    tries = data.get("tries")
    has_try_failure = check_try_failure(status, tries)

    usage = data.get("usage")
    cache_read, is_usage_valid = extract_cache_read(usage, provider, model)

    event_id = str(
        data.get("id")
        or data.get("seq")
        or hashlib.sha256(f"{time_dt}:{conv_hash}:{model}".encode()).hexdigest()[:12]
    )

    return NormalizedEvent(
        time=time_dt,
        conv_hash=conv_hash,
        provider=provider,
        model=model,
        status=status,
        prompt_tokens=prompt_tokens,
        prompt_turns=prompt_turns,
        cache_read=cache_read,
        is_usage_valid=is_usage_valid,
        has_try_failure=has_try_failure,
        event_id=event_id,
    )


def pair_and_filter_events(
    events: list[NormalizedEvent],
    conv_history: dict[str, dict[str, Any]] | None = None,
    config: CacheConfig | None = None,
) -> tuple[list[Transition], dict[str, int], dict[str, dict[str, Any]]]:
    """对事件流按 conv 配对并按天然 miss 规则严格过滤。"""
    if config is None:
        config = CacheConfig()
    if conv_history is None:
        conv_history = {}

    filtered_counts: dict[str, int] = {k: 0 for k in ALL_FILTER_KEYS}
    transitions: list[Transition] = []
    updated_history = dict(conv_history)

    by_conv: dict[str, list[NormalizedEvent]] = {}
    for ev in events:
        by_conv.setdefault(ev.conv_hash, []).append(ev)

    for c_hash, c_events in by_conv.items():
        c_events.sort(key=lambda x: (x.time, x.event_id))

        n_ev = len(c_events)
        for i in range(n_ev - 1):
            dt = (c_events[i + 1].time - c_events[i].time).total_seconds()
            if 0.0 <= dt <= config.parallel_threshold_seconds:
                c_events[i].is_parallel_member = True
                c_events[i + 1].is_parallel_member = True

        for i, ev in enumerate(c_events):
            prev_info: dict[str, Any] | None = None
            if i == 0:
                prev_info = updated_history.get(c_hash)
            else:
                prev_ev = c_events[i - 1]
                prev_info = {
                    "time": prev_ev.time.isoformat(),
                    "provider": prev_ev.provider,
                    "model": prev_ev.model,
                    "prompt_tokens": prev_ev.prompt_tokens,
                    "prompt_turns": prev_ev.prompt_turns,
                    "has_try_failure": prev_ev.has_try_failure,
                    "status": prev_ev.status,
                }

            updated_history[c_hash] = {
                "time": ev.time.isoformat(),
                "provider": ev.provider,
                "model": ev.model,
                "prompt_tokens": ev.prompt_tokens,
                "prompt_turns": ev.prompt_turns,
                "has_try_failure": ev.has_try_failure,
                "status": ev.status,
            }

            if prev_info is None:
                filtered_counts[FILTER_FIRST] += 1
                transitions.append(
                    Transition(
                        conv_hash=c_hash,
                        provider=ev.provider,
                        model=ev.model,
                        time=ev.time,
                        gap_seconds=0.0,
                        prev_prompt_tokens=0,
                        cache_read=ev.cache_read,
                        raw_ratio=None,
                        clamped_ratio=None,
                        is_low=False,
                        is_capped=False,
                        is_eligible=False,
                        filtered_reason=FILTER_FIRST,
                    )
                )
                continue

            prev_time = parse_timestamp(prev_info["time"])
            prev_provider = prev_info["provider"]
            prev_model = prev_info["model"]
            prev_tokens = int(prev_info.get("prompt_tokens") or 0)
            prev_turns = int(prev_info.get("prompt_turns") or 0)
            prev_has_failure = bool(
                prev_info.get("has_try_failure") or prev_info.get("status", 200) != 200
            )
            gap_seconds = (ev.time - prev_time).total_seconds()

            def _emit_filtered(reason: str, *, keep_cache_read: bool = True) -> None:
                filtered_counts[reason] += 1
                transitions.append(
                    Transition(
                        conv_hash=c_hash,
                        provider=ev.provider,
                        model=ev.model,
                        time=ev.time,
                        gap_seconds=gap_seconds,
                        prev_prompt_tokens=prev_tokens,
                        cache_read=ev.cache_read if keep_cache_read else None,
                        raw_ratio=None,
                        clamped_ratio=None,
                        is_low=False,
                        is_capped=False,
                        is_eligible=False,
                        filtered_reason=reason,
                    )
                )

            if ev.provider != prev_provider or ev.model != prev_model:
                _emit_filtered(FILTER_ROUTE_SWITCH)
                continue
            if ev.has_try_failure or ev.status != 200 or prev_has_failure:
                _emit_filtered(FILTER_RETRY)
                continue
            if prev_tokens < config.min_prev_prompt_tokens:
                _emit_filtered(FILTER_SHORT_PROMPT)
                continue
            if gap_seconds <= 0.0 or gap_seconds > config.max_gap_hours * 3600:
                _emit_filtered(FILTER_GAP)
                continue
            if ev.is_parallel_member:
                _emit_filtered(FILTER_PARALLEL)
                continue
            if (
                ev.prompt_tokens < config.rewrite_token_ratio * prev_tokens
                or ev.prompt_turns < prev_turns
            ):
                _emit_filtered(FILTER_REWRITE)
                continue
            if not ev.is_usage_valid or ev.cache_read is None:
                _emit_filtered(FILTER_INVALID_USAGE, keep_cache_read=False)
                continue

            raw_ratio = ev.cache_read / prev_tokens
            is_capped = raw_ratio > 1.0
            clamped_ratio = max(0.0, min(1.0, raw_ratio))
            is_low = clamped_ratio < config.low_ratio

            transitions.append(
                Transition(
                    conv_hash=c_hash,
                    provider=ev.provider,
                    model=ev.model,
                    time=ev.time,
                    gap_seconds=gap_seconds,
                    prev_prompt_tokens=prev_tokens,
                    cache_read=ev.cache_read,
                    raw_ratio=raw_ratio,
                    clamped_ratio=clamped_ratio,
                    is_low=is_low,
                    is_capped=is_capped,
                    is_eligible=True,
                    filtered_reason=None,
                )
            )

    return transitions, filtered_counts, updated_history


def parse_window_duration(win_str: str) -> datetime.timedelta:
    """解析 10min, 10m, 2h, 6h, 24h, 7d 窗口为 timedelta。"""
    s = win_str.strip().lower()
    m = re.match(r"^(\d+)(min|m|h|d)$", s)
    if not m:
        print(
            f"[cache_hit_rate] Warning: unknown window format '{win_str}', fallback to 2h",
            file=sys.stderr,
        )
        return datetime.timedelta(hours=2)
    val = int(m.group(1))
    unit = m.group(2)
    if unit in ("min", "m"):
        return datetime.timedelta(minutes=val)
    if unit == "h":
        return datetime.timedelta(hours=val)
    if unit == "d":
        return datetime.timedelta(days=val)
    return datetime.timedelta(hours=val)


# 北京时区（与 provider_status.today_usd / relay-plugin usage.mjs 同日界口径）
_BJ_TZ = datetime.timezone(datetime.timedelta(hours=8))


def beijing_day_start_utc(dt: datetime.datetime) -> datetime.datetime:
    """dt 所在北京日界的 UTC 瞬间（北京 00:00）；北京日界在 UTC 上整点对齐（16:00Z）。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    local = dt.astimezone(_BJ_TZ)
    midnight_local = local.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight_local.astimezone(timezone.utc)


def resolve_window_duration(win_str: str, ref_time: datetime.datetime) -> datetime.timedelta:
    """解析窗口时长；特殊窗口 'today' = 从北京日界到 ref_time 的动态时长（本日）。"""
    if win_str.strip().lower() == "today":
        return ref_time - beijing_day_start_utc(ref_time)
    return parse_window_duration(win_str)


def calculate_window_stats(
    transitions: list[Transition],
    ref_time: datetime.datetime,
    duration: datetime.timedelta,
    config: CacheConfig,
) -> dict[str, Any]:
    """计算单个时间窗口内的聚合统计量。"""
    win_start = ref_time - duration
    in_win: list[Transition] = [t for t in transitions if win_start <= t.time <= ref_time]

    filtered_counts: dict[str, int] = {k: 0 for k in ALL_FILTER_KEYS}
    gap_buckets = {"0-30m": 0, "30m-6h": 0, ">6h": 0}

    eligible_pairs = 0
    candidate_tokens = 0
    clamped_cache_tokens = 0
    ratios: list[float] = []
    low_pairs = 0
    conv_hashes: set[str] = set()
    active_hours_set: set[str] = set()
    active_days_set: set[str] = set()

    for t in in_win:
        if t.filtered_reason:
            filtered_counts[t.filtered_reason] = filtered_counts.get(t.filtered_reason, 0) + 1
        if t.gap_seconds > 0:
            if t.gap_seconds <= config.hot_gap_minutes * 60:
                gap_buckets["0-30m"] += 1
            elif t.gap_seconds <= config.max_gap_hours * 3600:
                gap_buckets["30m-6h"] += 1
            else:
                gap_buckets[">6h"] += 1

        if t.is_eligible and t.clamped_ratio is not None and t.cache_read is not None:
            eligible_pairs += 1
            candidate_tokens += t.prev_prompt_tokens
            clamped_cache_tokens += min(t.cache_read, t.prev_prompt_tokens)
            ratios.append(t.clamped_ratio)
            if t.is_low:
                low_pairs += 1
            conv_hashes.add(t.conv_hash)
            active_hours_set.add(t.time.strftime("%Y-%m-%d-%H"))
            active_days_set.add(t.time.strftime("%Y-%m-%d"))
    eligible_times = [
        t.time
        for t in in_win
        if t.is_eligible and t.clamped_ratio is not None and t.cache_read is not None
    ]
    if len(eligible_times) >= 2:
        active_span_seconds = max(0.0, (max(eligible_times) - min(eligible_times)).total_seconds())
    else:
        active_span_seconds = 0.0
    total_transitions = eligible_pairs + sum(filtered_counts.values())
    coverage = round(eligible_pairs / total_transitions, 4) if total_transitions > 0 else 0.0

    if eligible_pairs > 0 and candidate_tokens > 0:
        ratio = round(clamped_cache_tokens / candidate_tokens, 4)
        sorted_ratios = sorted(ratios)
        mid = len(sorted_ratios) // 2
        if len(sorted_ratios) % 2 == 1:
            median_ratio = round(sorted_ratios[mid], 4)
        else:
            median_ratio = round((sorted_ratios[mid - 1] + sorted_ratios[mid]) / 2.0, 4)
        low_rate = round(low_pairs / eligible_pairs, 4)
    else:
        ratio = None
        median_ratio = None
        low_rate = None

    return {
        "ratio": ratio,
        "median_ratio": median_ratio,
        "low_rate": low_rate,
        "eligible_pairs": eligible_pairs,
        "candidate_tokens": candidate_tokens,
        "distinct_conversations": len(conv_hashes),
        "active_hours": len(active_hours_set),
        "active_days": len(active_days_set),
        "active_span_seconds": active_span_seconds,
        "coverage": coverage,
        "filtered": filtered_counts,
        "gap_buckets": gap_buckets,
    }


def calculate_baseline(
    transitions: list[Transition],
    ref_time: datetime.datetime,
    config: CacheConfig,
) -> dict[str, Any]:
    """计算健康基线：过去 7 天至 2h 前的数据（或离线全集）。"""
    baseline_start = ref_time - datetime.timedelta(days=7)
    baseline_end = ref_time - datetime.timedelta(hours=2)

    eligible_in_baseline = [
        t
        for t in transitions
        if t.is_eligible and baseline_start <= t.time <= baseline_end and t.cache_read is not None
    ]

    if len(eligible_in_baseline) < config.baseline_min_pairs:
        eligible_in_baseline = [
            t
            for t in transitions
            if t.is_eligible and baseline_start <= t.time <= ref_time and t.cache_read is not None
        ]

    pairs_count = len(eligible_in_baseline)
    if pairs_count == 0:
        return {"ratio": None, "pairs": 0, "healthy": False}

    cand_tok = sum(t.prev_prompt_tokens for t in eligible_in_baseline)
    cache_tok = sum(min(t.cache_read, t.prev_prompt_tokens) for t in eligible_in_baseline)
    base_ratio = round(cache_tok / cand_tok, 4) if cand_tok > 0 else 0.0
    healthy = pairs_count >= config.baseline_min_pairs and base_ratio >= config.baseline_healthy_ratio

    return {
        "ratio": base_ratio,
        "pairs": pairs_count,
        "healthy": healthy,
    }


def update_hourly_buckets(hourly_buckets: dict[str, Any], transitions: list[Transition]) -> None:
    """按 provider/model/hour 聚合 pairs/tokens/cache/low/conv 集合到 state['hourly_buckets']。"""
    for t in transitions:
        if not t.provider or not t.model:
            continue
        g_key = f"{t.provider}:{t.model}"
        hour_dt = t.time.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
        hour_key = hour_dt.strftime("%Y-%m-%dT%H:00:00Z")

        group_buckets = hourly_buckets.setdefault(g_key, {})
        b = group_buckets.setdefault(
            hour_key,
            {
                "hour_key": hour_key,
                "eligible_pairs": 0,
                "candidate_tokens": 0,
                "clamped_cache_tokens": 0,
                "low_pairs": 0,
                "conv_hashes": [],
                "filtered": {k: 0 for k in ALL_FILTER_KEYS},
                "gap_buckets": {"0-30m": 0, "30m-6h": 0, ">6h": 0},
                "ratios": [],
                "min_time": None,
                "max_time": None,
            },
        )

        if t.is_eligible and t.clamped_ratio is not None and t.cache_read is not None:
            b["eligible_pairs"] += 1
            b["candidate_tokens"] += t.prev_prompt_tokens
            b["clamped_cache_tokens"] += min(t.cache_read, t.prev_prompt_tokens)
            if t.is_low:
                b["low_pairs"] += 1
            conv_set = set(b.get("conv_hashes", []))
            conv_set.add(t.conv_hash)
            b["conv_hashes"] = sorted(conv_set)
            if len(b.get("ratios", [])) < 500:
                b.setdefault("ratios", []).append(t.clamped_ratio)
            t_iso = t.time.isoformat()
            if not b.get("min_time") or t_iso < b["min_time"]:
                b["min_time"] = t_iso
            if not b.get("max_time") or t_iso > b["max_time"]:
                b["max_time"] = t_iso

        if t.filtered_reason:
            filt_dict = b.setdefault("filtered", {k: 0 for k in ALL_FILTER_KEYS})
            filt_dict[t.filtered_reason] = filt_dict.get(t.filtered_reason, 0) + 1

        if t.gap_seconds > 0:
            gb = b.setdefault("gap_buckets", {"0-30m": 0, "30m-6h": 0, ">6h": 0})
            if t.gap_seconds <= 30.0 * 60:
                gb["0-30m"] = gb.get("0-30m", 0) + 1
            elif t.gap_seconds <= 6.0 * 3600:
                gb["30m-6h"] = gb.get("30m-6h", 0) + 1
            else:
                gb[">6h"] = gb.get(">6h", 0) + 1


def calculate_window_stats_from_buckets(
    buckets: Sequence[dict[str, Any]],
    ref_time: datetime.datetime,
    duration: datetime.timedelta,
    config: CacheConfig,
) -> dict[str, Any]:
    """从小时桶聚合计算单个时间窗口内的指标。"""
    win_start = ref_time - duration
    matched: list[dict[str, Any]] = []

    for b in buckets:
        h_str = b.get("hour_key", "")
        if not h_str:
            continue
        try:
            b_start = parse_timestamp(h_str)
        except ValueError:
            continue
        b_end = b_start + datetime.timedelta(hours=1)
        if b_end > win_start and b_start < ref_time:
            if b.get("min_time"):
                try:
                    if parse_timestamp(b["min_time"]) > ref_time:
                        continue
                except ValueError:
                    pass
            if b.get("max_time"):
                try:
                    if parse_timestamp(b["max_time"]) < win_start:
                        continue
                except ValueError:
                    pass
            matched.append(b)

    eligible_pairs = sum(b.get("eligible_pairs", 0) for b in matched)
    candidate_tokens = sum(b.get("candidate_tokens", 0) for b in matched)
    clamped_cache_tokens = sum(b.get("clamped_cache_tokens", 0) for b in matched)
    low_pairs = sum(b.get("low_pairs", 0) for b in matched)

    conv_hashes: set[str] = set()
    filtered_counts: dict[str, int] = {k: 0 for k in ALL_FILTER_KEYS}
    gap_buckets: dict[str, int] = {"0-30m": 0, "30m-6h": 0, ">6h": 0}
    ratios: list[float] = []

    active_hours_count = 0
    active_days_set: set[str] = set()
    min_time_str: str | None = None
    max_time_str: str | None = None

    for b in matched:
        conv_hashes.update(b.get("conv_hashes", []))
        b_filt = b.get("filtered", {})
        for k in ALL_FILTER_KEYS:
            filtered_counts[k] += b_filt.get(k, 0)
        b_gap = b.get("gap_buckets", {})
        for k in ("0-30m", "30m-6h", ">6h"):
            gap_buckets[k] += b_gap.get(k, 0)
        ratios.extend(b.get("ratios", []))

        if b.get("eligible_pairs", 0) > 0:
            active_hours_count += 1
            h_key = b.get("hour_key", "")
            if len(h_key) >= 10:
                active_days_set.add(h_key[:10])

            b_min = b.get("min_time")
            if b_min and (min_time_str is None or b_min < min_time_str):
                min_time_str = b_min
            b_max = b.get("max_time")
            if b_max and (max_time_str is None or b_max > max_time_str):
                max_time_str = b_max

    total_transitions = eligible_pairs + sum(filtered_counts.values())
    coverage = round(eligible_pairs / total_transitions, 4) if total_transitions > 0 else 0.0

    if eligible_pairs > 0 and candidate_tokens > 0:
        ratio = round(clamped_cache_tokens / candidate_tokens, 4)
        if ratios:
            sorted_r = sorted(ratios)
            mid = len(sorted_r) // 2
            if len(sorted_r) % 2 == 1:
                median_ratio = round(sorted_r[mid], 4)
            else:
                median_ratio = round((sorted_r[mid - 1] + sorted_r[mid]) / 2.0, 4)
        else:
            median_ratio = ratio
        low_rate = round(low_pairs / eligible_pairs, 4)
    else:
        ratio = None
        median_ratio = None
        low_rate = None

    active_span_seconds = 0.0
    if min_time_str and max_time_str:
        try:
            span = (parse_timestamp(max_time_str) - parse_timestamp(min_time_str)).total_seconds()
            active_span_seconds = max(0.0, span)
        except ValueError:
            pass

    return {
        "ratio": ratio,
        "median_ratio": median_ratio,
        "low_rate": low_rate,
        "eligible_pairs": eligible_pairs,
        "candidate_tokens": candidate_tokens,
        "distinct_conversations": len(conv_hashes),
        "active_hours": active_hours_count,
        "active_days": len(active_days_set),
        "active_span_seconds": active_span_seconds,
        "coverage": coverage,
        "filtered": filtered_counts,
        "gap_buckets": gap_buckets,
    }


def calculate_baseline_from_buckets(
    buckets: Sequence[dict[str, Any]],
    ref_time: datetime.datetime,
    config: CacheConfig,
) -> dict[str, Any]:
    """从小时桶计算健康基线（优先取过去 7d 至 2h 前，样本不足时回退到 7d 全集）。"""
    baseline_start = ref_time - datetime.timedelta(days=7)
    baseline_end = ref_time - datetime.timedelta(hours=2)

    matched: list[dict[str, Any]] = []
    for b in buckets:
        h_str = b.get("hour_key", "")
        if not h_str:
            continue
        try:
            b_start = parse_timestamp(h_str)
        except ValueError:
            continue
        b_end = b_start + datetime.timedelta(hours=1)
        if b_end <= baseline_end and b_end > baseline_start:
            matched.append(b)

    pairs_count = sum(b.get("eligible_pairs", 0) for b in matched)
    if pairs_count < config.baseline_min_pairs:
        matched = []
        for b in buckets:
            h_str = b.get("hour_key", "")
            if not h_str:
                continue
            try:
                b_start = parse_timestamp(h_str)
            except ValueError:
                continue
            b_end = b_start + datetime.timedelta(hours=1)
            if b_end > baseline_start and b_start < ref_time:
                if b.get("min_time"):
                    try:
                        if parse_timestamp(b["min_time"]) > ref_time:
                            continue
                    except ValueError:
                        pass
                if b.get("max_time"):
                    try:
                        if parse_timestamp(b["max_time"]) < baseline_start:
                            continue
                    except ValueError:
                        pass
                matched.append(b)
        pairs_count = sum(b.get("eligible_pairs", 0) for b in matched)

    if pairs_count == 0:
        return {"ratio": None, "pairs": 0, "healthy": False}

    cand_tok = sum(b.get("candidate_tokens", 0) for b in matched)
    cache_tok = sum(b.get("clamped_cache_tokens", 0) for b in matched)
    base_ratio = round(cache_tok / cand_tok, 4) if cand_tok > 0 else 0.0
    healthy = pairs_count >= config.baseline_min_pairs and base_ratio >= config.baseline_healthy_ratio

    return {
        "ratio": base_ratio,
        "pairs": pairs_count,
        "healthy": healthy,
    }


def determine_confidence(eligible_pairs: int, coverage: float, distinct_convs: int) -> str:
    """计算置信度等级：high / medium / low。"""
    if eligible_pairs >= 20 and coverage >= 0.70 and distinct_convs >= 5:
        return "high"
    if eligible_pairs >= 8 and coverage >= 0.50 and distinct_convs >= 2:
        return "medium"
    return "low"
