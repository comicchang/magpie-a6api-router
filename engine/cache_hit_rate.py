#!/usr/bin/env python3
"""cache_hit_rate — magpie 本机 AI 网关缓存命中率分析库。

核心职责：
1. 路由日志增量解析（.jsonl 字节 offset、.jsonl.gz 指纹、半行留存、坏 JSON 隔离）；
2. 事件归一化与按 conv 配对；
3. 天然 miss 过滤（首请求、长间隔、上下文重写、并行请求、失败重试、路由切换、短上下文、无效 usage）；
4. 多窗口统计（2h/6h/24h/7d）与基线对比；
5. 事故型（incident）与慢性型（chronic）判定及防抖；
6. 状态存储（state-v1.json, summary-v1.json, notifications.json）与 0600 私有权限安全。
"""

from __future__ import annotations

import contextlib
import dataclasses
from dataclasses import dataclass, field
import datetime
from datetime import timezone
import fcntl
import glob
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from typing import Any, Iterator, Sequence

# 默认常量与路径
from ._compat import resolve_cache_path

DEFAULT_STATE_DIR = resolve_cache_path("cache-hit-rate")
STATE_FILENAME = "state-v1.json"
SUMMARY_FILENAME = "summary-v1.json"
NOTIFICATIONS_FILENAME = "notifications.json"
LOCK_FILENAME = "cache_hit_rate.lock"

# 纯事件归一、过滤与统计内核已抽离至 Layer 1 模块 cache_hit_stats.py，本模块保留完整 re-export。
from .cache_hit_stats import (
    ALL_FILTER_KEYS,
    FILTER_FIRST,
    FILTER_GAP,
    FILTER_INVALID_USAGE,
    FILTER_PARALLEL,
    FILTER_RETRY,
    FILTER_REWRITE,
    FILTER_ROUTE_SWITCH,
    FILTER_SHORT_PROMPT,
    STATUS_CHRONIC,
    STATUS_HEALTHY,
    STATUS_INCIDENT,
    STATUS_LOW,
    STATUS_STALE,
    STATUS_UNKNOWN,
    CacheConfig,
    NormalizedEvent,
    Transition,
    _BJ_TZ,
    beijing_day_start_utc,
    calculate_baseline,
    calculate_baseline_from_buckets,
    calculate_window_stats,
    calculate_window_stats_from_buckets,
    check_try_failure,
    determine_confidence,
    extract_cache_read,
    normalize_event,
    normalize_model,
    pair_and_filter_events,
    parse_raw_line,
    parse_timestamp,
    parse_window_duration,
    resolve_window_duration,
    update_hourly_buckets,
)


def get_state_path(override: str | None = None) -> Path:
    env_val = os.environ.get("CACHE_HIT_RATE_STATE")
    if override:
        return Path(override).expanduser().resolve()
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (DEFAULT_STATE_DIR / STATE_FILENAME).resolve()


def get_summary_path(override: str | None = None) -> Path:
    env_val = os.environ.get("CACHE_HIT_RATE_SUMMARY")
    if override:
        return Path(override).expanduser().resolve()
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (DEFAULT_STATE_DIR / SUMMARY_FILENAME).resolve()


def get_notifications_path(override: str | None = None) -> Path:
    if override:
        return Path(override).expanduser().resolve()
    return (DEFAULT_STATE_DIR / NOTIFICATIONS_FILENAME).resolve()


def _iso_bounds(values: Sequence[Any]) -> tuple[str | None, str | None]:
    """从 ISO 时间戳列表中取最早/最晚值（按解析后 UTC 时间比较，屏蔽 +00:00 与 Z 写法差异）。"""
    parsed: list[tuple[datetime.datetime, str]] = []
    for raw in values:
        if not isinstance(raw, str) or not raw.strip():
            continue
        try:
            parsed.append((parse_timestamp(raw), raw))
        except ValueError:
            continue
    if not parsed:
        return None, None
    parsed.sort(key=lambda item: item[0])
    return parsed[0][1], parsed[-1][1]


def _group_sort_key(group: dict[str, Any]) -> tuple[int, float, str, str]:
    """按最近使用时间倒序排列（无时间记录的放最后，同刻按 provider/model 稳定排序）。"""
    last_seen = group.get("last_seen")
    if isinstance(last_seen, str) and last_seen.strip():
        try:
            return (0, -parse_timestamp(last_seen).timestamp(), str(group.get("provider") or ""), str(group.get("model") or ""))
        except ValueError:
            pass
    return (1, 0.0, str(group.get("provider") or ""), str(group.get("model") or ""))


class CacheAnalyzer:
    """缓存命中率分析器，集成日志读取、增量游标、状态防抖与报告生成。"""

    def __init__(self, config: CacheConfig | None = None) -> None:
        self.config = config or CacheConfig()

    def read_routing_files(
        self,
        routing_dir: Path,
        state: dict[str, Any],
        is_rolling: bool = True,
        since: datetime.datetime | None = None,
        until: datetime.datetime | None = None,
        now_dt: datetime.datetime | None = None,
    ) -> tuple[list[NormalizedEvent], dict[str, Any], bool]:
        """读取 routing 目录下的日志。
        支持 .jsonl 字节 offset（半行保留）与 .jsonl.gz 指纹跳过。
        返回 (events, source_meta, cursor_advanced)。
        """
        routing_dir = routing_dir.expanduser().resolve()
        if not routing_dir.exists():
            return [], {
                "routing_dir": str(routing_dir),
                "files_read": 0,
                "lines_read": 0,
                "malformed_lines": 0,
                "last_event_at": None,
                "stale": True,
            }, False

        if routing_dir.is_file():
            files = [str(routing_dir)]
        else:
            files = sorted(
                glob.glob(str(routing_dir / "*.jsonl*")),
                key=lambda p: (
                    re.search(r"(\d{4}-\d{2}-\d{2})", os.path.basename(p)).group(1)
                    if re.search(r"(\d{4}-\d{2}-\d{2})", os.path.basename(p))
                    else os.path.basename(p)
                ),
            )

        files_state = state.setdefault("files", {})
        cursor_advanced = False
        all_events: list[NormalizedEvent] = []
        files_read_count = 0
        lines_read_count = 0
        malformed_lines_count = 0

        for fpath_str in files:
            fpath = Path(fpath_str)
            stat = fpath.stat()
            file_key = str(fpath.resolve())
            is_gz = fpath.name.endswith(".gz")

            f_record = files_state.setdefault(file_key, {
                "identity": "",
                "offset": 0,
                "last_line_hash": "",
                "complete": False,
            })

            # 1. 处理 Gzip 文件
            if is_gz:
                fingerprint = f"{stat.st_size}:{stat.st_mtime_ns}"
                if is_rolling and f_record.get("complete") and f_record.get("identity") == fingerprint:
                    continue  # 已完全处理且未改变

                files_read_count += 1
                try:
                    with gzip.open(fpath, "rt", encoding="utf-8", errors="replace") as gz_fp:
                        for line in gz_fp:
                            lines_read_count += 1
                            data, ok = parse_raw_line(line)
                            if not ok:
                                malformed_lines_count += 1
                                continue
                            if data:
                                try:
                                    ev = normalize_event(data)
                                except (ValueError, TypeError):
                                    malformed_lines_count += 1
                                    continue
                                if ev:
                                    if since and ev.time < since:
                                        continue
                                    if until and ev.time > until:
                                        continue
                                    all_events.append(ev)
                    if is_rolling:
                        f_record["complete"] = True
                        f_record["identity"] = fingerprint
                        cursor_advanced = True
                except Exception:
                    malformed_lines_count += 1
                    continue

            # 2. 处理常规 .jsonl 文件
            else:
                last_offset = f_record.get("offset", 0) if is_rolling else 0
                current_identity = f"{stat.st_dev}:{stat.st_ino}"
                last_identity = f_record.get("identity", "")

                # 轮转检测：dev:ino 变化即 offset 归零重读
                if is_rolling and last_identity and last_identity != current_identity:
                    last_offset = 0

                # 截断检测
                if stat.st_size < last_offset:
                    last_offset = 0

                if is_rolling and stat.st_size == last_offset and last_identity == current_identity:
                    continue  # 无新增内容

                files_read_count += 1
                try:
                    with open(fpath, "rb") as bin_fp:
                        bin_fp.seek(last_offset)
                        chunk = bin_fp.read()

                    if not chunk:
                        continue

                    # 找到最后一个换行符，尾部半行留存到下一次
                    last_nl = chunk.rfind(b"\n")
                    if last_nl == -1:
                        # 仅有半行，不推进游标
                        continue

                    valid_chunk = chunk[: last_nl + 1]
                    new_offset = last_offset + last_nl + 1

                    text = valid_chunk.decode("utf-8", errors="replace")
                    lines = text.splitlines()

                    last_valid_line = ""
                    for line in lines:
                        lines_read_count += 1
                        data, ok = parse_raw_line(line)
                        if not ok:
                            malformed_lines_count += 1
                            continue
                        if data:
                            last_valid_line = line
                            try:
                                ev = normalize_event(data)
                            except (ValueError, TypeError):
                                malformed_lines_count += 1
                                continue
                            if ev:
                                if since and ev.time < since:
                                    continue
                                if until and ev.time > until:
                                    continue
                                all_events.append(ev)

                    if is_rolling:
                        f_record["offset"] = new_offset
                        f_record["complete"] = False
                        if last_valid_line:
                            f_record["last_line_hash"] = hashlib.sha256(last_valid_line.encode("utf-8")).hexdigest()[:16]
                        f_record["identity"] = current_identity
                        cursor_advanced = True
                except Exception:
                    malformed_lines_count += 1
                    continue

        last_event_at = None
        if all_events:
            last_dt = max(ev.time for ev in all_events)
            last_event_at = last_dt.isoformat()

        # 检查是否 stale（距离最新事件超过 stale_hours）
        stale = False
        if not last_event_at:
            stale = True
        else:
            latest_time = parse_timestamp(last_event_at)
            if now_dt is not None:
                ref_now = now_dt
            elif until is not None:
                ref_now = until
            elif not is_rolling:
                ref_now = latest_time
            else:
                ref_now = datetime.datetime.now(timezone.utc)

            if (ref_now - latest_time).total_seconds() > self.config.stale_hours * 3600:
                stale = True

        source_meta = {
            "routing_dir": str(routing_dir),
            "files_read": files_read_count,
            "lines_read": lines_read_count,
            "malformed_lines": malformed_lines_count,
            "last_event_at": last_event_at,
            "stale": stale,
        }

        state["_cursor_advanced"] = cursor_advanced
        return all_events, source_meta, cursor_advanced

    def evaluate(
        self,
        events: list[NormalizedEvent],
        source_meta: dict[str, Any],
        state: dict[str, Any],
        mode: str = "full",
        windows: list[str] | None = None,
        provider_filter: str | None = None,
        model_filter: str | None = None,
        now_dt: datetime.datetime | None = None,
        notifications_ledger: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """核心评估逻辑：配对、过滤、窗口指标、基线对比、事故与慢性判定。"""
        if windows is None:
            windows = ["2h", "6h", "24h", "7d"]
        if now_dt is None:
            now_dt = datetime.datetime.now(timezone.utc)
        if notifications_ledger is None:
            notifications_ledger = {"version": 1, "sent": {}}
        else:
            if "version" not in notifications_ledger:
                notifications_ledger["version"] = 1
            if "sent" not in notifications_ledger:
                notifications_ledger["sent"] = {}
            if isinstance(notifications_ledger.get("notifications"), dict):
                for k, v in notifications_ledger["notifications"].items():
                    if k not in notifications_ledger["sent"]:
                        notifications_ledger["sent"][k] = v
                notifications_ledger.pop("notifications", None)

        conv_history = state.setdefault("last_event_by_conv", {})
        alert_state = state.setdefault("alert_state", {})
        hourly_buckets = state.setdefault("hourly_buckets", {})

        # 1. 配对与过滤
        transitions, filtered_counts, updated_conv_history = pair_and_filter_events(
            events, conv_history, self.config
        )
        if mode == "rolling":
            state["last_event_by_conv"] = updated_conv_history
            update_hourly_buckets(hourly_buckets, transitions)

        groups_out: list[dict[str, Any]] = []
        findings: list[dict[str, Any]] = []
        alerts_out: list[dict[str, Any]] = []
        notification_events: list[dict[str, Any]] = []

        # 检查 provider 级别多模型同步下降候选
        provider_incident_candidates: dict[str, list[str]] = {}

        # 第一遍循环：计算每个模型各窗口指标与初步状态
        group_eval_results: list[dict[str, Any]] = []

        group_eval_inputs: list[tuple[str, str, dict[str, Any], dict[str, Any], datetime.datetime, str | None, str | None]] = []
        if mode == "rolling":
            all_groups: set[tuple[str, str]] = set()
            for g_key in hourly_buckets.keys():
                if ":" in g_key:
                    p, m = g_key.split(":", 1)
                    if provider_filter and p != provider_filter:
                        continue
                    if model_filter and m != normalize_model(model_filter, p):
                        continue
                    all_groups.add((p, m))
            for t in transitions:
                if t.provider and t.model:
                    if provider_filter and t.provider != provider_filter:
                        continue
                    if model_filter and t.model != normalize_model(model_filter, t.provider):
                        continue
                    all_groups.add((t.provider, t.model))

            for (provider, model) in sorted(all_groups):
                g_key = f"{provider}:{model}"
                group_buckets = list(hourly_buckets.get(g_key, {}).values())
                ref_time = now_dt
                win_stats: dict[str, Any] = {}
                for w in windows:
                    dur = resolve_window_duration(w, ref_time)
                    win_stats[w] = calculate_window_stats_from_buckets(
                        group_buckets, ref_time, dur, self.config
                    )
                baseline = calculate_baseline_from_buckets(
                    group_buckets, ref_time, self.config
                )
                first_seen, _ = _iso_bounds([b.get("min_time") for b in group_buckets])
                _, last_seen = _iso_bounds([b.get("max_time") for b in group_buckets])
                if last_seen is None:
                    fb_first, fb_last = _iso_bounds([b.get("hour_key") for b in group_buckets])
                    first_seen = first_seen or fb_first
                    last_seen = fb_last
                group_eval_inputs.append((provider, model, win_stats, baseline, ref_time, first_seen, last_seen))
        else:
            by_group: dict[tuple[str, str], list[Transition]] = {}
            for t in transitions:
                p = t.provider
                m = t.model
                if not p or not m:
                    continue
                if provider_filter and p != provider_filter:
                    continue
                if model_filter and m != normalize_model(model_filter, p):
                    continue
                by_group.setdefault((p, m), []).append(t)

            for (provider, model), group_trans in by_group.items():
                group_trans.sort(key=lambda x: x.time)
                latest_t = group_trans[-1].time if group_trans else now_dt
                ref_time = latest_t
                win_stats = {}
                for w in windows:
                    dur = resolve_window_duration(w, ref_time)
                    win_stats[w] = calculate_window_stats(group_trans, ref_time, dur, self.config)
                baseline = calculate_baseline(group_trans, ref_time, self.config)
                elig_times = [t.time.isoformat() for t in group_trans if t.is_eligible]
                all_times = elig_times if elig_times else [t.time.isoformat() for t in group_trans]
                first_seen, last_seen = _iso_bounds(all_times)
                group_eval_inputs.append((provider, model, win_stats, baseline, ref_time, first_seen, last_seen))

        for (provider, model, win_stats, baseline, ref_time, first_seen, last_seen) in group_eval_inputs:
            w2 = win_stats.get("2h", {})
            w7 = win_stats.get("7d", {})

            w2_pairs = w2.get("eligible_pairs", 0)
            w2_tokens = w2.get("candidate_tokens", 0)
            w2_convs = w2.get("distinct_conversations", 0)
            w2_hours = w2.get("active_hours", 0)
            w2_span_seconds = w2.get("active_span_seconds", 0.0)
            w2_ratio = w2.get("ratio")
            w2_low_rate = w2.get("low_rate")
            w2_coverage = w2.get("coverage", 0.0)

            has_incident_activity = (
                w2_hours >= self.config.incident_min_active_hours
                or w2_span_seconds >= self.config.incident_min_span_seconds
            )

            is_incident_candidate = False
            is_chronic_candidate = False

            meets_core_incident = (
                w2_ratio is not None
                and w2_low_rate is not None
                and w2_ratio <= self.config.incident_ratio
                and w2_low_rate >= self.config.incident_low_rate
                and w2_pairs >= self.config.incident_min_pairs
                and w2_tokens >= self.config.incident_min_tokens
                and has_incident_activity
                and w2_coverage >= self.config.min_coverage
            )
            if meets_core_incident:
                if baseline.get("healthy"):
                    base_r = baseline["ratio"]
                    drop = base_r - w2_ratio
                    rel = w2_ratio / base_r if base_r > 0 else 1.0
                    if (
                        drop >= self.config.baseline_drop_threshold
                        or rel <= self.config.baseline_relative_factor
                    ):
                        if w2_convs >= self.config.incident_min_convs:
                            is_incident_candidate = True
                        elif w2_convs >= 2:
                            # 记录为多模型同步候选（若同 provider 有 >=2 个模型满足则升级为 incident）
                            provider_incident_candidates.setdefault(provider, []).append(model)
                else:
                    # 无健康基线：只产出 unknown_low 进 findings、不进 firing alerts
                    findings.append({
                        "kind": "unknown_low",
                        "provider": provider,
                        "model": model,
                        "message": f"{provider}/{model} 近 2h 命中率偏低 ({w2_ratio:.1%})，但基线样本不足或不健康，不触发实时告警",
                        "window": "2h",
                        "ratio": w2_ratio,
                        "baseline_ratio": baseline.get("ratio"),
                        "low_rate": w2_low_rate,
                    })

            # 7d 慢性低命中判定
            w7_pairs = w7.get("eligible_pairs", 0)
            w7_tokens = w7.get("candidate_tokens", 0)
            w7_convs = w7.get("distinct_conversations", 0)
            w7_hours = w7.get("active_hours", 0)
            w7_days = w7.get("active_days", 0)
            w7_ratio = w7.get("ratio")
            w7_low_rate = w7.get("low_rate")
            w7_coverage = w7.get("coverage", 0.0)

            if (
                w7_ratio is not None
                and w7_low_rate is not None
                and w7_ratio <= self.config.chronic_ratio
                and w7_low_rate >= self.config.chronic_low_rate
                and w7_pairs >= self.config.chronic_min_pairs
                and w7_tokens >= self.config.chronic_min_tokens
                and w7_convs >= self.config.chronic_min_convs
                and w7_hours >= self.config.chronic_min_active_hours
                and w7_days >= self.config.chronic_min_active_days
                and w7_coverage >= self.config.min_coverage
            ):
                is_chronic_candidate = True
            if is_incident_candidate and model not in provider_incident_candidates.get(provider, []):
                provider_incident_candidates.setdefault(provider, []).append(model)

            confidence = determine_confidence(w2_pairs, w2_coverage, w2_convs)

            group_eval_results.append({
                "provider": provider,
                "model": model,
                "win_stats": win_stats,
                "baseline": baseline,
                "is_incident_candidate": is_incident_candidate,
                "is_chronic_candidate": is_chronic_candidate,
                "confidence": confidence,
                "ref_time": ref_time,
                "first_seen": first_seen,
                "last_seen": last_seen,
            })

        # 第二遍循环：防抖判定、告警状态迁移与通知生成
        for res in group_eval_results:
            provider = res["provider"]
            model = res["model"]
            win_stats = res["win_stats"]
            baseline = res["baseline"]
            is_incident = res["is_incident_candidate"]
            is_chronic = res["is_chronic_candidate"]
            confidence = res["confidence"]
            ref_time = res["ref_time"]

            alert_id = f"cache:{provider}/{model}:incident"
            al_record = alert_state.setdefault(alert_id, {
                "status": "none",
                "bad_evaluations": 0,
                "good_evaluations": 0,
                "episode_id": "",
                "first_seen": None,
                "last_seen": None,
            })

            w2 = win_stats.get("2h", {})
            w7 = win_stats.get("7d", {})

            group_status = STATUS_HEALTHY
            multi_models = set(provider_incident_candidates.get(provider, []))
            multi_sync = len(multi_models) >= 2
            if not is_incident and multi_sync and model in multi_models:
                is_incident = True
            # 事故处理
            if is_incident:
                al_record["bad_evaluations"] = al_record.get("bad_evaluations", 0) + 1
                al_record["good_evaluations"] = 0
                now_iso = ref_time.isoformat()
                if not al_record.get("first_seen"):
                    al_record["first_seen"] = now_iso
                al_record["last_seen"] = now_iso

                # 触发条件：离线 full 模式、或多模型同步、或连续 2 次有效 sweep
                should_fire = (
                    mode == "full"
                    or multi_sync
                    or al_record["bad_evaluations"] >= 2
                )

                if should_fire:
                    group_status = STATUS_INCIDENT
                    hour_stamp = ref_time.strftime("%Y-%m-%dT%H")
                    episode_id = f"cache:{provider}/{model}:incident:{hour_stamp}"
                    al_record["episode_id"] = episode_id
                    al_record["status"] = "firing"

                    incident_alert = {
                        "id": alert_id,
                        "episode_id": episode_id,
                        "kind": "incident",
                        "state": "firing",
                        "provider": provider,
                        "model": model,
                        "window": "2h",
                        "ratio": w2.get("ratio"),
                        "baseline_ratio": baseline.get("ratio"),
                        "low_rate": w2.get("low_rate"),
                        "eligible_pairs": w2.get("eligible_pairs"),
                        "distinct_conversations": w2.get("distinct_conversations"),
                        "first_seen": al_record["first_seen"],
                        "last_seen": al_record["last_seen"],
                        "confidence": confidence,
                    }
                    alerts_out.append(incident_alert)
                    findings.append({
                        "kind": "incident",
                        "provider": provider,
                        "model": model,
                        "message": (
                            f"缓存命中率预警：{provider}/{model} 近 2h 命中率 {w2.get('ratio', 0):.0%}，"
                            f"基线 {baseline.get('ratio', 0):.0%}，{w2.get('low_rate', 0):.0%} 有效请求低于 50% "
                            f"（n={w2.get('eligible_pairs', 0)}）。疑似渠道/供应商或路由侧异常"
                        ),
                        "window": "2h",
                        "ratio": w2.get("ratio"),
                        "baseline_ratio": baseline.get("ratio"),
                        "low_rate": w2.get("low_rate"),
                    })

                    # 通知事件去重判断
                    if not multi_sync:
                        if episode_id not in notifications_ledger.get("sent", {}):
                            notification_events.append({
                                "id": episode_id,
                                "type": "incident",
                                "provider": provider,
                                "model": model,
                                "message": (
                                    f"缓存命中率预警：{provider}/{model} 近 2h 命中率 {w2.get('ratio', 0):.0%}，"
                                    f"基线 {baseline.get('ratio', 0):.0%}，{w2.get('low_rate', 0):.0%} 有效请求低于 50% "
                                    f"（n={w2.get('eligible_pairs', 0)}）。疑似渠道/供应商或路由侧异常，请打开“中转站”查看。"
                                ),
                                "timestamp": now_iso,
                            })
                            notifications_ledger.setdefault("sent", {})[episode_id] = {
                                "first_sent_at": now_iso,
                                "kind": "incident",
                            }
                else:
                    group_status = STATUS_LOW
                    findings.append({
                        "kind": "incident_pending",
                        "provider": provider,
                        "model": model,
                        "message": f"{provider}/{model} 命中率异常，等待第 2 次 sweep 确认 (当前 bad_eval={al_record['bad_evaluations']})",
                        "window": "2h",
                        "ratio": w2.get("ratio"),
                    })

            elif is_chronic:
                group_status = STATUS_CHRONIC
                day_stamp = ref_time.strftime("%Y-%m-%d")
                episode_id = f"cache:{provider}/{model}:chronic:{day_stamp}"
                chronic_alert = {
                    "id": f"cache:{provider}/{model}:chronic",
                    "episode_id": episode_id,
                    "kind": "chronic",
                    "state": "firing",
                    "provider": provider,
                    "model": model,
                    "window": "7d",
                    "ratio": w7.get("ratio"),
                    "baseline_ratio": baseline.get("ratio"),
                    "low_rate": w7.get("low_rate"),
                    "eligible_pairs": w7.get("eligible_pairs"),
                    "distinct_conversations": w7.get("distinct_conversations"),
                    "first_seen": ref_time.isoformat(),
                    "last_seen": ref_time.isoformat(),
                    "confidence": confidence,
                }
                alerts_out.append(chronic_alert)
                findings.append({
                    "kind": "chronic",
                    "provider": provider,
                    "model": model,
                    "message": (
                        f"缓存命中率偏低：{provider}/{model} 近 7d 命中率 {w7.get('ratio', 0):.0%} "
                        f"（n={w7.get('eligible_pairs', 0)}，已排除首请求、长间隔、重写和重试），持续低于基线。"
                    ),
                    "window": "7d",
                    "ratio": w7.get("ratio"),
                    "baseline_ratio": baseline.get("ratio"),
                    "low_rate": w7.get("low_rate"),
                })
                if episode_id not in notifications_ledger.get("sent", {}):
                    notification_events.append({
                        "id": episode_id,
                        "type": "chronic",
                        "provider": provider,
                        "model": model,
                        "message": (
                            f"缓存命中率偏低：{provider}/{model} 近 7d 命中率 {w7.get('ratio', 0):.0%} "
                            f"（n={w7.get('eligible_pairs', 0)}，已排除首请求、长间隔、重写和重试），持续低于基线。请查看模型明细。"
                        ),
                        "timestamp": ref_time.isoformat(),
                    })
                    notifications_ledger.setdefault("sent", {})[episode_id] = {
                        "first_sent_at": ref_time.isoformat(),
                        "kind": "chronic",
                    }

            else:
                # 检查恢复（若之前处于 firing 状态）
                if al_record.get("status") == "firing":
                    is_healthy_now = (
                        w2.get("ratio") is not None
                        and w2.get("ratio") >= 0.80
                        and (w2.get("low_rate") or 0.0) < 0.20
                    )
                    if is_healthy_now:
                        al_record["good_evaluations"] = al_record.get("good_evaluations", 0) + 1
                        if al_record["good_evaluations"] >= 2 or mode == "full":
                            al_record["status"] = "recovered"
                            group_status = STATUS_HEALTHY
                            rec_id = f"{al_record.get('episode_id', '')}:recovery"
                            alerts_out.append({
                                "id": alert_id,
                                "episode_id": al_record.get("episode_id", ""),
                                "kind": "incident",
                                "state": "recovered",
                                "provider": provider,
                                "model": model,
                                "window": "2h",
                                "ratio": w2.get("ratio"),
                                "baseline_ratio": baseline.get("ratio"),
                                "low_rate": w2.get("low_rate"),
                                "eligible_pairs": w2.get("eligible_pairs"),
                                "distinct_conversations": w2.get("distinct_conversations"),
                                "first_seen": al_record.get("first_seen"),
                                "last_seen": ref_time.isoformat(),
                                "confidence": confidence,
                            })
                            if rec_id not in notifications_ledger.get("sent", {}):
                                notification_events.append({
                                    "id": rec_id,
                                    "type": "recovery",
                                    "provider": provider,
                                    "model": model,
                                    "message": f"缓存命中率恢复：{provider}/{model} 当前 2h 命中率 {w2.get('ratio', 0):.0%}，连续两次检查正常。",
                                    "timestamp": ref_time.isoformat(),
                                })
                                notifications_ledger.setdefault("sent", {})[rec_id] = {
                                    "first_sent_at": ref_time.isoformat(),
                                    "kind": "recovery",
                                }
                    else:
                        al_record["good_evaluations"] = 0
                else:
                    if w2.get("eligible_pairs", 0) < self.config.incident_min_pairs or w2.get("coverage", 0.0) < self.config.min_coverage:
                        group_status = STATUS_UNKNOWN
                    elif source_meta.get("stale"):
                        group_status = STATUS_STALE
                    else:
                        group_status = STATUS_HEALTHY

            # 选择组级概览指标（首选 2h 或当前处于 incident 状态的窗口）
            display_win = w2 if group_status == STATUS_INCIDENT else win_stats.get("24h", w2)
            groups_out.append({
                "provider": provider,
                "model": model,
                "status": group_status,
                "confidence": confidence,
                "windows": win_stats,
                "baseline": baseline,
                "coverage": display_win.get("coverage", 0.0),
                "eligible_pairs": display_win.get("eligible_pairs", 0),
                "candidate_tokens": display_win.get("candidate_tokens", 0),
                "distinct_conversations": display_win.get("distinct_conversations", 0),
                "active_hours": display_win.get("active_hours", 0),
                "active_days": display_win.get("active_days", 0),
                "filtered": display_win.get("filtered", {k: 0 for k in ALL_FILTER_KEYS}),
                "first_seen": res.get("first_seen"),
                "last_seen": res.get("last_seen"),
            })

        groups_out.sort(key=_group_sort_key)

        # 处理多模型同步报警合并通知（同 provider >= 2 模型同时 incident）
        for prov, m_list in provider_incident_candidates.items():
            if len(m_list) >= 2:
                hour_stamp = now_dt.strftime("%Y-%m-%dT%H")
                prov_ev_id = f"cache:{prov}:multi_model_incident:{hour_stamp}"
                if prov_ev_id not in notifications_ledger.get("sent", {}):
                    notification_events.append({
                        "id": prov_ev_id,
                        "type": "provider_incident",
                        "provider": prov,
                        "model": ",".join(sorted(m_list)),
                        "message": (
                            f"缓存命中率预警：{prov} 多个模型（{', '.join(sorted(m_list))}）近 2h 命中率同步下降至 25% 左右，"
                            f"疑似渠道/供应商侧异常，请打开“中转站”查看。"
                        ),
                        "timestamp": now_dt.isoformat(),
                    })
                    notifications_ledger.setdefault("sent", {})[prov_ev_id] = {
                        "first_sent_at": now_dt.isoformat(),
                        "kind": "provider_incident",
                    }

        # 构造 provider_summary 映射
        provider_summary: dict[str, Any] = {}
        for grp in groups_out:
            p = grp["provider"]
            m = grp["model"]
            st = grp["status"]
            r2 = grp["windows"].get("2h", {}).get("ratio")
            r24 = grp["windows"].get("24h", {}).get("ratio")
            r7 = grp["windows"].get("7d", {}).get("ratio")

            p_entry = provider_summary.setdefault(p, {
                "status": st,
                "ratio_2h": r2,
                "ratio_24h": r24,
                "ratio_7d": r7,
                "models": [],
            })
            if m not in p_entry["models"]:
                p_entry["models"].append(m)

            # 状态升级策略：incident > chronic > low > stale > unknown > healthy
            order = [STATUS_HEALTHY, STATUS_UNKNOWN, STATUS_STALE, STATUS_LOW, STATUS_CHRONIC, STATUS_INCIDENT]
            if order.index(st) > order.index(p_entry["status"]):
                p_entry["status"] = st
                if r2 is not None:
                    p_entry["ratio_2h"] = r2
                if r24 is not None:
                    p_entry["ratio_24h"] = r24
                if r7 is not None:
                    p_entry["ratio_7d"] = r7
            else:
                if r2 is not None and p_entry.get("ratio_2h") is None:
                    p_entry["ratio_2h"] = r2
                if r24 is not None and p_entry.get("ratio_24h") is None:
                    p_entry["ratio_24h"] = r24
                if r7 is not None and p_entry.get("ratio_7d") is None:
                    p_entry["ratio_7d"] = r7
        # 计算 exit_hint
        has_firing = any(a.get("state") == "firing" for a in alerts_out)
        exit_hint = 1 if has_firing else 0

        # 汇总 source.filtered（空增量时保留最近各组展示窗口的 filtered 汇总）
        if mode == "rolling" and not events and groups_out:
            total_filtered = {k: 0 for k in ALL_FILTER_KEYS}
            for grp in groups_out:
                for k, v in grp.get("filtered", {}).items():
                    total_filtered[k] = total_filtered.get(k, 0) + v
            source_meta["filtered"] = total_filtered
        else:
            source_meta["filtered"] = filtered_counts
        return {
            "schema_version": 1,
            "tool": "cache_hit_rate",
            "generated_at": now_dt.isoformat(),
            "mode": mode,
            "source": source_meta,
            "config": self.config.to_dict(),
            "provider_summary": provider_summary,
            "groups": groups_out,
            "findings": findings,
            "alerts": alerts_out,
            "notification_events": notification_events,
            "state": {
                "cursor_advanced": bool(state.get("_cursor_advanced", False)),
                "state_version": 1,
            },
            "exit_hint": exit_hint,
        }


@contextlib.contextmanager
def file_lock(lock_path: Path) -> Iterator[None]:
    """跨进程文件排他锁。"""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "a") as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def load_json_safe(path: Path) -> dict[str, Any]:
    """安全读取 JSON 文件；不存在返回空字典，损坏或不可读时向 stderr 告警后返回空字典。"""
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"cache_hit_rate: 忽略不可读/损坏的 JSON 文件 {path}: {exc}", file=sys.stderr)
        return {}


def atomic_write_json(path: Path, data: dict[str, Any], mode_perms: int = 0o600) -> None:
    """原子写入 JSON 文件，应用 0600 私有安全权限。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.chmod(tmp_path, mode_perms)
        os.replace(tmp_path, path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def load_notifications_ledger(path: Path) -> dict[str, Any]:
    """读取 notifications.json，确保根键为 version 与 sent，读兼容旧 notifications 根键并迁移。"""
    if not path.exists():
        return {"version": 1, "sent": {}}
    raw = load_json_safe(path)
    if not isinstance(raw, dict):
        return {"version": 1, "sent": {}}

    version = raw.get("version", 1)
    sent: dict[str, Any] = {}
    if isinstance(raw.get("sent"), dict):
        sent.update(raw["sent"])

    # 兼容旧 notifications 根键并迁移
    if isinstance(raw.get("notifications"), dict):
        for k, v in raw["notifications"].items():
            if k not in sent:
                sent[k] = v

    res = dict(raw)
    res.pop("notifications", None)
    res["version"] = version
    res["sent"] = sent
    return res


def save_notifications_ledger(
    path: Path,
    ledger: dict[str, Any],
    max_days: int = 30,
    now: datetime.datetime | None = None,
) -> None:
    """原子写出 notifications.json，互不抹除对端写入的记录，保留 version 并在 sent 根键下持久化。"""
    if path.exists():
        disk_ledger = load_notifications_ledger(path)
        for k, v in disk_ledger.get("sent", {}).items():
            if k not in ledger.get("sent", {}):
                ledger.setdefault("sent", {})[k] = v
        for k, v in disk_ledger.items():
            if k not in ("sent", "notifications") and k not in ledger:
                ledger[k] = v

    ledger["version"] = ledger.get("version", 1)
    prune_notifications_ledger(ledger, max_days=max_days, now=now)
    atomic_write_json(path, ledger, mode_perms=0o600)


def prune_old_state(state: dict[str, Any], max_conv_days: int = 7, max_bucket_days: int = 30) -> None:
    """淘汰超过 7 天的 conv 历史与 30 天的小时桶，防止状态文件无限膨胀。"""
    conv_hist = state.get("last_event_by_conv", {})
    now = datetime.datetime.now(timezone.utc)
    cutoff = now - datetime.timedelta(days=max_conv_days)

    to_del = []
    for c_hash, info in conv_hist.items():
        t_str = info.get("time")
        if t_str:
            try:
                dt = parse_timestamp(t_str)
                if dt < cutoff:
                    to_del.append(c_hash)
            except ValueError:
                to_del.append(c_hash)
    for c_hash in to_del:
        conv_hist.pop(c_hash, None)

    hourly_buckets = state.get("hourly_buckets", {})
    bucket_cutoff = now - datetime.timedelta(days=max_bucket_days)
    g_to_del = []
    for g_key, b_map in hourly_buckets.items():
        h_to_del = []
        for h_key in b_map.keys():
            try:
                dt = parse_timestamp(h_key)
                if dt < bucket_cutoff:
                    h_to_del.append(h_key)
            except ValueError:
                h_to_del.append(h_key)
        for h_key in h_to_del:
            b_map.pop(h_key, None)
        if not b_map:
            g_to_del.append(g_key)
    for g_key in g_to_del:
        hourly_buckets.pop(g_key, None)


def prune_notifications_ledger(
    ledger: dict[str, Any],
    max_days: int = 30,
    now: datetime.datetime | None = None,
) -> None:
    """淘汰超过 30 天的通知记录；now 取运行锚点（--until 时禁止再用墙钟）。"""
    sent = ledger.get("sent", {})
    now = parse_timestamp(now) if now is not None else datetime.datetime.now(timezone.utc)
    cutoff = now - datetime.timedelta(days=max_days)

    to_del = []
    for k, val in sent.items():
        t_str = val.get("first_sent_at") if isinstance(val, dict) else val
        if t_str:
            try:
                dt = parse_timestamp(t_str)
                if dt < cutoff:
                    to_del.append(k)
            except ValueError:
                to_del.append(k)
    for k in to_del:
        sent.pop(k, None)
