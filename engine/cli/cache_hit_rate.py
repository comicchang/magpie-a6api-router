#!/usr/bin/env python3
"""cache_hit_rate — magpie 本机 AI 网关缓存命中率分析 CLI。

用法示例：
  python3 scripts/cache_hit_rate.py --json --rolling
  python3 scripts/cache_hit_rate.py --json --read-only
  python3 scripts/cache_hit_rate.py --json --full --routing-dir ~/.config/magpie/routing --windows 2h,24h
  python3 scripts/cache_hit_rate.py --table --windows 2h,24h,7d

退出码：
  0: 无 firing 告警（含 healthy / unknown / stale / low 未达标）；
  1: 存在 incident 或 chronic firing 告警；
  2: 参数或配置错误。
"""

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


import contextlib
import argparse
import datetime
from datetime import timezone
import json
import os
from pathlib import Path
import sys
from typing import Any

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

from ..cache_hit_rate import (
    ALL_FILTER_KEYS,
    CacheAnalyzer,
    CacheConfig,
    STATUS_CHRONIC,
    STATUS_HEALTHY,
    STATUS_INCIDENT,
    STATUS_LOW,
    STATUS_STALE,
    STATUS_UNKNOWN,
    atomic_write_json,
    file_lock,
    get_notifications_path,
    get_state_path,
    get_summary_path,
    load_json_safe,
    load_notifications_ledger,
    parse_timestamp,
    prune_old_state,
    save_notifications_ledger,
)


def format_table(summary: dict[str, Any]) -> str:
    """格式化人类可读终端表格。"""
    lines: list[str] = []
    lines.append("=" * 82)
    lines.append("                     Magpie 缓存命中率综合分析报告")
    lines.append("=" * 82)

    src = summary.get("source", {})
    gen_at = summary.get("generated_at", "")
    mode = summary.get("mode", "")
    exit_hint = summary.get("exit_hint", 0)
    overall_status = "INCIDENT/FIRING (exit 1)" if exit_hint == 1 else "OK (exit 0)"

    lines.append(f"生成时间: {gen_at} | 模式: {mode} | 判定: {overall_status}")
    lines.append(
        f"数据来源: {src.get('routing_dir', '')} "
        f"({src.get('files_read', 0)} 文件, {src.get('lines_read', 0):,} 行, "
        f"{src.get('malformed_lines', 0)} 损坏)"
    )
    last_ev = src.get("last_event_at") or "无数据"
    stale_tag = " [STALE 过期]" if src.get("stale") else " [FRESH 新鲜]"
    lines.append(f"最新事件: {last_ev}{stale_tag}")
    lines.append("-" * 82)

    # 1. 告警与发现
    alerts = summary.get("alerts", [])
    findings = summary.get("findings", [])
    notif_events = summary.get("notification_events", [])

    if alerts or findings or notif_events:
        lines.append("[告警与异常发现 (ALERTS & FINDINGS)]")
        for al in alerts:
            st = al.get("state", "").upper()
            kd = al.get("kind", "").upper()
            r_str = f"{al.get('ratio', 0):.1%}" if al.get("ratio") is not None else "N/A"
            b_str = f"{al.get('baseline_ratio', 0):.1%}" if al.get("baseline_ratio") is not None else "N/A"
            lr_str = f"{al.get('low_rate', 0):.1%}" if al.get("low_rate") is not None else "N/A"
            lines.append(
                f"  * [{st}] {kd}: {al.get('provider')}/{al.get('model')} "
                f"({al.get('window')} ratio={r_str}, 基线={b_str}, <50%占比={lr_str}, "
                f"样本={al.get('eligible_pairs')}, convs={al.get('distinct_conversations')})"
            )
        for ev in notif_events:
            lines.append(f"  📢 通知事件: {ev.get('message')}")
        lines.append("-" * 82)

    # 2. 模型明细表
    groups = summary.get("groups", [])
    if groups:
        lines.append(
            f"{'Provider':<11} {'Model':<22} {'2h':<7} {'24h':<7} {'7d':<7} "
            f"{'Baseline':<9} {'<50%Rate':<9} {'Pairs':<6} {'Convs':<6} {'Status'}"
        )
        lines.append("-" * 82)
        for g in groups:
            p = g.get("provider", "")
            m = g.get("model", "")
            wins = g.get("windows", {})
            r2 = wins.get("2h", {}).get("ratio")
            r24 = wins.get("24h", {}).get("ratio")
            r7 = wins.get("7d", {}).get("ratio")
            base = g.get("baseline", {}).get("ratio")
            low_r = g.get("windows", {}).get("2h", {}).get("low_rate")
            if low_r is None:
                low_r = g.get("windows", {}).get("24h", {}).get("low_rate")

            s_2h = f"{r2:.1%}" if r2 is not None else "-"
            s_24h = f"{r24:.1%}" if r24 is not None else "-"
            s_7d = f"{r7:.1%}" if r7 is not None else "-"
            s_base = f"{base:.1%}" if base is not None else "-"
            s_low = f"{low_r:.1%}" if low_r is not None else "-"

            pairs = g.get("eligible_pairs", 0)
            convs = g.get("distinct_conversations", 0)
            status = g.get("status", "")

            # 状态符号修饰
            if status == STATUS_INCIDENT:
                status_disp = "🚨 INCIDENT"
            elif status == STATUS_CHRONIC:
                status_disp = "⚠️ CHRONIC"
            elif status == STATUS_LOW:
                status_disp = "⚡ LOW"
            elif status == STATUS_HEALTHY:
                status_disp = "✅ HEALTHY"
            else:
                status_disp = f"ℹ️ {status.upper()}"

            lines.append(
                f"{p:<11} {m:<22} {s_2h:<7} {s_24h:<7} {s_7d:<7} "
                f"{s_base:<9} {s_low:<9} {pairs:<6} {convs:<6} {status_disp}"
            )
        lines.append("-" * 82)

    # 3. 天然 Miss 过滤原因汇总
    filt = src.get("filtered", {})
    lines.append("[天然 Miss 过滤原因统计 (SOURCE.FILTERED)]")
    lines.append(
        f"首请求: {filt.get('first', 0):,} | 间隔>6h: {filt.get('gap', 0):,} | "
        f"上下文重写: {filt.get('rewrite', 0):,} | 并行组: {filt.get('parallel', 0):,} | "
        f"失败重试: {filt.get('retry', 0):,} | 路由切换: {filt.get('route_switch', 0):,} | "
        f"短Prompt: {filt.get('short_prompt', 0):,} | 无效Usage: {filt.get('invalid_usage', 0):,}"
    )
    lines.append("=" * 82)
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Magpie 本机 AI 网关缓存命中率分析工具（独立模块）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # 输出模式
    out_grp = parser.add_mutually_exclusive_group()
    out_grp.add_argument("--json", action="store_true", default=True, help="输出完整结构化 JSON（默认）")
    out_grp.add_argument("--table", action="store_true", help="输出人类可读终端表格")

    # 运行模式
    mode_grp = parser.add_mutually_exclusive_group()
    mode_grp.add_argument("--rolling", action="store_true", help="增量模式：推进游标、更新状态文件与防抖")
    mode_grp.add_argument("--read-only", action="store_true", help="只读模式：只读最新 summary，不推进游标不改状态")
    mode_grp.add_argument("--full", action="store_true", help="全量分析模式：分析指定日志，不推进 rolling 游标")

    # 路径与时间范围
    parser.add_argument(
        "--routing-dir",
        default=os.path.expanduser("~/.config/magpie/routing"),
        help="Magpie routing 日志目录路径",
    )
    parser.add_argument("--since", help="起始时间过滤（ISO 字符串，如 2026-10-31T00:00:00）")
    parser.add_argument("--until", help="截止时间过滤（ISO 字符串，如 2026-11-01T14:30:00）")
    parser.add_argument("--windows", default="2h,6h,24h,7d", help="待统计窗口列表（逗号分隔）")
    parser.add_argument("--provider", help="按指定 provider 过滤")
    parser.add_argument("--model", help="按指定 model 过滤")

    # 状态文件路径覆盖
    parser.add_argument("--state-path", help="覆盖 state-v1.json 路径")
    parser.add_argument("--summary-path", help="覆盖 summary-v1.json 路径")
    parser.add_argument("--notifications-path", help="覆盖 notifications.json 路径")

    # 阈值配置覆盖
    parser.add_argument("--min-prev-prompt-tokens", type=int, default=2000, help="最小前置 Prompt tokens")
    parser.add_argument("--max-gap-hours", type=float, default=6.0, help="会话最大有效间隔小时数")
    parser.add_argument("--hot-gap-minutes", type=float, default=30.0, help="热点间隔分钟数")
    parser.add_argument("--low-ratio", type=float, default=0.50, help="低命中判定阈值")
    parser.add_argument("--incident-ratio", type=float, default=0.60, help="事故命中率阈值")
    parser.add_argument("--chronic-ratio", type=float, default=0.70, help="慢性低命中率阈值")
    parser.add_argument("--incident-low-rate", type=float, default=0.50, help="事故低命中请求最小占比")
    parser.add_argument("--incident-min-pairs", type=int, default=8, help="事故最小有效样本数")
    parser.add_argument("--incident-min-tokens", type=int, default=20000, help="事故最小 candidate tokens")
    parser.add_argument("--incident-min-convs", type=int, default=3, help="事故最小 conv 数")
    parser.add_argument("--chronic-low-rate", type=float, default=0.40, help="慢性低命中最小占比")
    parser.add_argument("--chronic-min-pairs", type=int, default=50, help="慢性最小有效样本数")
    parser.add_argument("--chronic-min-tokens", type=int, default=100000, help="慢性最小 candidate tokens")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return 2 if exc.code != 0 else 0

    # 确定运行模式
    if args.read_only:
        mode = "read-only"
    elif args.rolling:
        mode = "rolling"
    else:
        mode = "full"

    # 解析窗口列表
    windows = [w.strip() for w in args.windows.split(",") if w.strip()]
    if not windows:
        windows = ["2h", "6h", "24h", "7d"]

    # 解析时间范围
    try:
        since_dt = parse_timestamp(args.since) if args.since else None
        until_dt = parse_timestamp(args.until) if args.until else None
    except ValueError as exc:
        print(f"Error parsing timestamp: {exc}", file=sys.stderr)
        return 2
    state_path = get_state_path(args.state_path)
    summary_path = get_summary_path(args.summary_path)
    notif_path = get_notifications_path(args.notifications_path)
    lock_path = state_path.parent / "cache_hit_rate.lock"

    # 1. 只读模式快速分支：仅当请求窗口全部被存储 summary 覆盖时直接复用
    if mode == "read-only":
        if summary_path.exists():
            summary_data = load_json_safe(summary_path)
            if summary_data and summary_data.get("schema_version") == 1:
                groups = summary_data.get("groups") or []
                covered_windows: set[str] = set()
                for g in groups:
                    g_windows = g.get("windows")
                    if isinstance(g_windows, dict):
                        covered_windows.update(g_windows.keys())
                # 若请求的所有窗口均已被存储 summary 覆盖（或 summary 包含 groups 且请求窗口在其并集子集中）
                # 注意：当 groups 为空（即无历史 group 聚合）时，summary 顶层也无 windows，走重算
                if covered_windows and set(windows).issubset(covered_windows):
                    if args.table:
                        print(format_table(summary_data))
                    else:
                        print(json.dumps(summary_data, ensure_ascii=False, indent=2))
                    return summary_data.get("exit_hint", 0)
    # 2. 构造配置
    config = CacheConfig(
        min_prev_prompt_tokens=args.min_prev_prompt_tokens,
        max_gap_hours=args.max_gap_hours,
        hot_gap_minutes=args.hot_gap_minutes,
        low_ratio=args.low_ratio,
        incident_ratio=args.incident_ratio,
        chronic_ratio=args.chronic_ratio,
        incident_low_rate=args.incident_low_rate,
        incident_min_pairs=args.incident_min_pairs,
        incident_min_tokens=args.incident_min_tokens,
        incident_min_convs=args.incident_min_convs,
        chronic_low_rate=args.chronic_low_rate,
        chronic_min_pairs=args.chronic_min_pairs,
        chronic_min_tokens=args.chronic_min_tokens,
    )

    analyzer = CacheAnalyzer(config=config)
    routing_dir = Path(args.routing_dir).expanduser()

    # 3. 执行核心逻辑（加文件排他锁保护状态与 summary 一致性）
    lock_cm = (
        file_lock(lock_path)
        if (mode in ("rolling", "full") and not args.read_only)
        else contextlib.nullcontext()
    )

    with lock_cm:
        state = load_json_safe(state_path) if state_path.exists() else {}
        notif_ledger = load_notifications_ledger(notif_path)
        now_dt = until_dt or datetime.datetime.now(timezone.utc)

        # 读取日志文件
        events, source_meta, cursor_advanced = analyzer.read_routing_files(
            routing_dir=routing_dir,
            state=state,
            is_rolling=(mode == "rolling"),
            since=since_dt,
            until=until_dt,
            now_dt=now_dt,
        )

        now_dt = until_dt or datetime.datetime.now(timezone.utc)

        # 评估
        summary = analyzer.evaluate(
            events=events,
            source_meta=source_meta,
            state=state,
            mode=mode,
            windows=windows,
            provider_filter=args.provider,
            model_filter=args.model,
            now_dt=now_dt,
            notifications_ledger=notif_ledger,
        )

        # 在 rolling 模式下持久化状态与通知账本
        if mode == "rolling":
            prune_old_state(state)
            state.pop("_cursor_advanced", None)
            atomic_write_json(state_path, state, mode_perms=0o600)
            atomic_write_json(summary_path, summary, mode_perms=0o600)
            save_notifications_ledger(notif_path, notif_ledger, now=now_dt)
        elif mode == "full" and not args.read_only:
            # full 模式更新 summary 供 station-hub 等只读客户端使用
            atomic_write_json(summary_path, summary, mode_perms=0o600)
    # 4. 输出
    if args.table:
        print(format_table(summary))
    else:
        print(json.dumps(summary, ensure_ascii=False, indent=2))

    return summary.get("exit_hint", 0)


if __name__ == "__main__":
    sys.exit(main())
