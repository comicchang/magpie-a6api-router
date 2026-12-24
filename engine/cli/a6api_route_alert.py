#!/usr/bin/env python3
"""路由错误的**即时调查**（错误发生那一刻由 relay 触发，不是定时探针）。

触发链：
  1. relay 在路由失败时写 `route-alerts.jsonl`（站/模型/wire/状态/原因/request_id），
     并立刻 spawn 本脚本（fire-and-forget，不阻塞请求路径）。
  2. 本脚本对**该事件**做定向调查，零额外付费探针：
     - A6API 平台日志归因：`GET /api/log/self?request_ids=` → 真实渠道/错误类型；
     - 站余额读数：401/402/403/429 时读该站余额面（只读 GET），判断是否欠费；
     - 分类：`channel_attributed` / `station_balance` / `rate_limit` /
       `transport_or_upstream` / `unattributed` / `pending_log`（平台日志尚未可见）。
  3. 结论追加 `route-alert-investigations.jsonl`，供健康检查与人工排障读取。

刻意的边界：
- 不发 1-token 探针、不改平台（`--fix` 属于人工 `route_pin.py doctor`）；
- 平台日志有秒级延迟：默认最多等 `--wait-s` 秒重试归因，仍未可见记 `pending_log`，
  由后续 `route-log-health`/`route-quarantine` 的窗口归因兜底；
- 凭据只从环境变量读，绝不打印/落盘。

CLI：
  python3 scripts/a6api_route_alert.py --alert-file PATH --alert-id ID [--json]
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


import argparse
import json
import os
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

from .. import route_alerts  # noqa: E402
from ._route_alert_ops import (  # noqa: E402,F401
    ANOMALY_REASONS,
    ATTRIBUTE_DELAY_S,
    BALANCE_EXHAUSTED_USD,
    BURST_ELIGIBLE_REASONS,
    BURST_ELIGIBLE_STATUS,
    BURST_MIN_ERRORS,
    BURST_SKIP_CLASSIFICATIONS,
    BURST_WINDOW_S,
    CACHE_DROP_MAX_HIT,
    CACHE_DROP_MIN_PROMPT,
    CACHE_DROP_MIN_SAMPLES,
    DEEPSEEK_OFFICIAL_PEAK_HOURS_UTC,
    DEEPSEEK_PEAK_MAX_RATIO,
    DEFAULT_DRAIN_MAX_JOBS,
    DEFERRED_DRAIN_MIN_AGE_S,
    EVICT_COOLDOWN_S,
    INVESTIGATIONS_MAX_BYTES,
    MAX_SYNC_OPT_PER_DRAIN,
    MULTI_CHANNEL_CIRCUIT_MIN_ERRORS,
    MULTI_CHANNEL_MIN_REMAINING_WIDTH,
    MULTI_CHANNEL_NOTIFY_COOLDOWN_S,
    OFFLINE_SIGNATURES,
    PASSIVE_SCAN_WINDOW_S,
    PRICE_SPIKE_EFFECTIVE_FLOOR_USD_MP,
    PRICE_SPIKE_EFFECTIVE_MIN_ROWS,
    PRICE_SPIKE_EFFECTIVE_RATIO,
    PRICE_SPIKE_LISTED_BLACKLIST_RATIO,
    PRICE_SPIKE_LISTED_MIN_ROWS,
    PRICE_SPIKE_LISTED_RATIO,
    PRICE_SPIKE_P25_EXEMPT_FACTOR,
    PRICE_SPIKE_WINDOW_S,
    QUOTA_PER_USD_CHARGE,
    REMEDIATION_STATE_NAME,
    REPO_ROOT,
    SLOW_CHARGE_MIN_SAMPLES,
    SLOW_MIN_OUT_TOKENS,
    SLOW_MIN_SAMPLES,
    SLOW_STAGED_TTFT_RATIO,
    SLOW_TPS_MAX_PROMPT_TOKENS,
    SLOW_TPS_THRESHOLD,
    SLOW_TTFT_THRESHOLD_MS,
    STATUS_BALANCE,
    SYNC_OPT_CHARGE_FRESH_S,
    SYNC_OPT_CHARGE_WINDOW_S,
    SYNC_OPT_COOLDOWN_S,
    SYNC_OPT_REFRESH_STALE_S,
    TEMP_BLACKLIST_STRIKE_WINDOW_S,
    is_deepseek_official_peak_hour,
    is_deepseek_peak_model,
    TEMP_BLACKLIST_TTL_S,
    TEMP_BLACKLIST_TTL_TIERS_S,
    USAGE_TAIL_MAX_BYTES,
    _append_investigation_row,
    _bound_jsonl_file,
    _can_safely_blacklist_channel,
    _default_channels_path,
    _eligible_snapshot_channel_ids,
    _evict_channel_from_pool,
    _find_alert,
    _find_repo_root,
    _guarded_peer_soft_excluded_ids,
    _host_tag,
    _load_channels_snapshot,
    _local_soft_excluded_ids,
    _model_snapshot_age_s,
    _notify_multi_channel,
    _notify_telegram_burst,
    _num,
    _peer_soft_excluded_ids,
    _read_remediation_state,
    _refresh_model_charge_snapshot,
    _remediation_state_path,
    _resolve_apply_accounts,
    _run_route_pin_cmd,
    _select_multi_channel_circuit_evictions,
    _status_of,
    _sync_opt_cooldown_s,
    _sync_optimize_model,
    _text,
    _valid_channel_id,
    _write_remediation_state,
)
from ._route_alert_passive import (  # noqa: E402,F401
    _other_dict,
    _snapshot_model_baselines,
    _tail_jsonl,
    scan_passive_anomalies,
)
from ._route_alert_remediation import (  # noqa: E402,F401
    _attribution,
    _balance,
    _classify,
    _collect_burst_samples,
    _evaluate_burst_remediation,
    _is_burst_eligible_alert,
    _is_missing_creds_error,
    _is_offline_or_pool_empty_alert,
    _resolve_batch,
)

if str(REPO_ROOT) not in sys.path:  # 允许 `python3 scripts/a6api_route_alert.py`
    sys.path.insert(0, str(REPO_ROOT))


def investigate(alert: "dict[str, Any]", *, state_dir: str | Path | None = None,
                wait_s: float = 4.0, balance: bool = True,
                remediate: bool = True,
                unavailable_path: str | Path | None = None,
                channels_path: str | Path | None = None,
                now: float | None = None,
                investigator: str = "relay_alert") -> "dict[str, Any]":
    """对单条告警做定向调查并落一行结论（幂等：同一 alert_id 重复调用会再写一行）。"""
    started = time.time()
    attribution = _attribution(alert, wait_s=wait_s)
    balance_doc = _balance(alert, enabled=balance)
    stamp = now if now is not None else started
    classification = _classify(alert, attribution, balance_doc)
    root = route_alerts.state_dir(state_dir)
    remediation = (
        _evaluate_burst_remediation(
            alert,
            attribution,
            classification,
            root=root,
            now=stamp,
            unavailable_path=Path(unavailable_path) if unavailable_path is not None else None,
            channels_path=Path(channels_path) if channels_path is not None else None,
            investigator=investigator,
        )
        if remediate
        else None
    )
    row = {
        "alert_id": _text(alert.get("alert_id")),
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(stamp)),
        "alert_ts": alert.get("ts"),
        "station": alert.get("station"),
        "provider": alert.get("provider"),
        "model": alert.get("model"),
        "wire": alert.get("wire"),
        "status": alert.get("status"),
        "reason": alert.get("reason"),
        "request_id": alert.get("request_id"),
        "local_request_uuid": alert.get("local_request_uuid"),
        "classification": classification,
        "attribution": attribution,
        "balance": balance_doc,
        "duration_ms": int((time.time() - started) * 1000),
        "investigator": investigator,
    }
    if remediation is not None:
        row["remediation"] = remediation
    path = route_alerts.investigations_path(state_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    _bound_jsonl_file(path)
    return row


def drain(*, state_dir: str | Path | None = None, max_jobs: int = DEFAULT_DRAIN_MAX_JOBS,
          min_age_s: float = 90.0, wait_s: float = 2.0, balance: bool = True,
          now: float | None = None, passive_scan: bool = True,
          usage_jsonl: str | Path | None = None,
          charge_snapshot: str | Path | None = None,
          channels_path: str | Path | None = None,
          verdicts_path: str | Path | None = None,
          unavailable_path: str | Path | None = None) -> "dict[str, Any]":
    """兜底消费待调查告警 + 4 维旁路异常扫描并立即触发单模型同步优化（宿主 60s 节拍调用）。

    只处理「已有即时 spawn 机会但仍然没有结论」的事件：`min_age_s` 默认 90s；
    同时以纯本地文件读取（零网络、零探针）扫描近窗掉缓存/速度慢/涨价信号，命中即执行
    单模型增量刷新 + 多账号 `apply`（受每模型 5min 冷却与每轮最多 2 模型上限保护）。
    """
    root = route_alerts.state_dir(state_dir)
    alerts = route_alerts.read_jsonl(route_alerts.alerts_path(root))
    investigations = route_alerts.read_jsonl(route_alerts.investigations_path(root))
    stamp = now if now is not None else time.time()
    pending = route_alerts.pending_alerts(
        alerts, investigations, now=stamp, grace_s=min_age_s,
        deferred_grace_s=DEFERRED_DRAIN_MIN_AGE_S,
    )
    pending.sort(key=lambda row: route_alerts.alert_ts(row) or 0)
    processed = 0
    for alert in pending[:max(0, max_jobs)]:
        # 二次检查：并发写者可能刚好落完结论。
        done = route_alerts.investigated_ids(
            route_alerts.read_jsonl(route_alerts.investigations_path(root)))
        if str(alert.get("alert_id")) in done:
            continue
        investigate(
            alert, state_dir=root, wait_s=wait_s, balance=balance,
            unavailable_path=unavailable_path, channels_path=channels_path, now=stamp,
            investigator="drain",
        )
        processed += 1

    anomalies: list[dict[str, Any]] = []
    sync_optimizations: list[dict[str, Any]] = []
    if passive_scan:
        anomalies = scan_passive_anomalies(
            root=root,
            now=stamp,
            usage_jsonl=Path(usage_jsonl) if usage_jsonl is not None else None,
            charge_snapshot=Path(charge_snapshot) if charge_snapshot is not None else None,
            channels_path=Path(channels_path) if channels_path is not None else None,
            verdicts_path=Path(verdicts_path) if verdicts_path is not None else None,
        )
        if anomalies:
            by_model: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for item in anomalies:
                m = _text(item.get("model"))
                if m:
                    by_model[m].append(item)
            rem_state = _read_remediation_state(root)
            state_dirty = False
            unavail = Path(unavailable_path) if unavailable_path is not None else None
            attempted = 0
            for model, items in by_model.items():
                # 极端涨价（≥2× 快照标价）先临时拉黑再刷新换池（生产态严格受剩余池宽护栏保护）
                ch_path_obj = Path(channels_path) if channels_path is not None else None
                for item in items:
                    if item.get("blacklist") and _valid_channel_id(item.get("channel_id")):
                        item_cid = int(item["channel_id"])
                        ps_key = f"price_spike_bl:{model}:{item_cid}"
                        cur_sample_ts = _num(item.get("latest_ts"))
                        prev_sample_ts = float(rem_state.get(ps_key, 0.0) or 0.0)
                        # 仅当出现晚于上次已处置账单的新样本时才再次封禁/升级，避免 30 分钟回看窗把同一批旧涨价反复重判
                        if cur_sample_ts is not None and cur_sample_ts > 0 and prev_sample_ts > 0 and cur_sample_ts <= prev_sample_ts:
                            continue
                        can_bl, _bl_guard = _can_safely_blacklist_channel(
                            model, item_cid, channels_path=ch_path_obj, unavailable_path=unavail, now=stamp,
                        )
                        if not can_bl:
                            continue
                        try:
                            from .. import a6api_pool_ops_channel_health as _ch_health
                            _ch_health.record_tiered_unavailable_channel(
                                model,
                                item_cid,
                                tiers=TEMP_BLACKLIST_TTL_TIERS_S,
                                strike_window_s=TEMP_BLACKLIST_STRIKE_WINDOW_S,
                                path=unavail,
                                now=stamp,
                                reason=str(item.get("kind") or "price_spike"),
                                errors=int(item.get("samples") or 1),
                            )
                            rem_state[ps_key] = float(cur_sample_ts) if (cur_sample_ts is not None and cur_sample_ts > 0) else float(stamp)
                            state_dirty = True
                        except Exception:  # noqa: BLE001
                            pass
                if attempted >= MAX_SYNC_OPT_PER_DRAIN:
                    break
                kinds = "+".join(dict.fromkeys(str(i.get("kind") or "anomaly") for i in items))
                opt_res = _sync_optimize_model(
                    model,
                    reason=f"bypass_{kinds}",
                    root=root,
                    now=stamp,
                    force_refresh=True,
                    rem_state=rem_state,
                    channels_path=Path(channels_path) if channels_path is not None else None,
                )
                sync_optimizations.append(opt_res)
                if opt_res.get("reason") not in ("cooldown", "apply_disabled"):
                    attempted += 1
                    state_dirty = True
                    _append_investigation_row(root, {
                        "alert_id": None,
                        "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(stamp)),
                        "station": "a6api",
                        "model": model,
                        "classification": f"bypass_{kinds}",
                        "anomalies": items,
                        "remediation": {"action": "bypass_sync_optimized", "sync_optimize": opt_res},
                        "investigator": "bypass_anomaly_guard",
                    })
            if state_dirty:
                _write_remediation_state(root, rem_state, now=stamp)

    remaining = route_alerts.pending_alerts(
        route_alerts.read_jsonl(route_alerts.alerts_path(root)),
        route_alerts.read_jsonl(route_alerts.investigations_path(root)),
        now=stamp, grace_s=min_age_s,
        deferred_grace_s=DEFERRED_DRAIN_MIN_AGE_S,
    )
    oldest = max((stamp - (route_alerts.alert_ts(row) or stamp) for row in remaining), default=0.0)
    return {
        "processed": processed,
        "pending": len(remaining),
        "oldest_pending_s": int(oldest),
        "total_alerts": len(alerts),
        "passive_anomalies": len(anomalies),
        "sync_optimizations": sync_optimizations,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="路由错误即时调查与旁路异常同步优化（事件触发，零付费探针）")
    ap.add_argument("--alert-file", default=None,
                    help=f"告警账本（默认 <state>/{route_alerts.ALERTS_NAME}）")
    ap.add_argument("--alert-id", default=None, help="调查指定告警；缺省取最后一行")
    ap.add_argument("--state-dir", default=None, help="覆盖状态目录（默认 billing-guard 同源）")
    ap.add_argument("--wait-s", type=float, default=4.0,
                    help="平台日志可见性重试上限（秒，默认 4；0 = 只查一次）")
    ap.add_argument("--no-balance", action="store_true", help="跳过余额读数")
    ap.add_argument("--json", action="store_true", help="输出调查结论 JSON")
    ap.add_argument("--drain", action="store_true",
                    help="兜底消费待调查事件并扫描本地 4 维异常（宿主 60s 节拍）")
    ap.add_argument("--no-passive-scan", action="store_true",
                    help="drain 模式跳过本地 usage/账单旁路异常扫描")
    ap.add_argument("--sync-optimize-model", default=None,
                    help="直接对指定模型执行一轮单模型增量刷新 + 多账号同步优化")
    ap.add_argument("--reason", default="manual_sync_optimize",
                    help="配合 --sync-optimize-model 使用的触发原因")
    ap.add_argument("--force-refresh", action="store_true",
                    help="配合 --sync-optimize-model 强制单模型增量刷新市场快照")
    ap.add_argument("--max-jobs", type=int, default=DEFAULT_DRAIN_MAX_JOBS,
                    help=f"drain 单轮最多调查几个（默认 {DEFAULT_DRAIN_MAX_JOBS}）")
    ap.add_argument("--min-age-s", type=float, default=90.0,
                    help="drain 只处理已等过即时 spawn 的告警（秒，默认 90）")
    args = ap.parse_args(argv)

    if args.sync_optimize_model:
        root = route_alerts.state_dir(args.state_dir)
        res = _sync_optimize_model(
            args.sync_optimize_model,
            reason=args.reason,
            root=root,
            now=time.time(),
            force_refresh=bool(args.force_refresh),
        )
        if args.json:
            print(json.dumps(res, ensure_ascii=False))
        else:
            print(f"[sync-opt] model={res.get('model')} ok={res.get('ok')} "
                  f"refresh={res.get('refresh_reason')} reason={res.get('reason')}")
        return 0 if res.get("ok") or res.get("reason") in ("cooldown", "apply_disabled") else 1

    if args.drain:
        result = drain(state_dir=args.state_dir, max_jobs=args.max_jobs,
                       min_age_s=args.min_age_s, wait_s=args.wait_s,
                       balance=not args.no_balance,
                       passive_scan=not args.no_passive_scan)
        if args.json:
            print(json.dumps(result, ensure_ascii=False))
        else:
            print(f"[drain] processed={result['processed']} pending={result['pending']} "
                  f"oldest={result['oldest_pending_s']}s anomalies={result['passive_anomalies']} "
                  f"sync_opts={len(result['sync_optimizations'])}")
        return 0

    path = Path(args.alert_file) if args.alert_file else route_alerts.alerts_path(args.state_dir)
    alert = _find_alert(path, args.alert_id)
    if alert is None:
        print(f"[alert] 未找到告警：{path} id={args.alert_id}", file=sys.stderr)
        return 2
    row = investigate(alert, state_dir=args.state_dir, wait_s=args.wait_s,
                      balance=not args.no_balance)
    if args.json:
        print(json.dumps(row, ensure_ascii=False, indent=2))
    else:
        print(f"[alert] {row['classification']} station={row['station']} model={row['model']} "
              f"status={row['status']} attribution={row['attribution'].get('state')} "
              f"balance={row['balance'].get('state')} ({row['duration_ms']}ms)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
