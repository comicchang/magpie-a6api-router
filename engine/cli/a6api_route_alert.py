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
from pathlib import Path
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
if str(REPO_ROOT) not in sys.path:  # 允许 `python3 scripts/a6api_route_alert.py`
    sys.path.insert(0, str(REPO_ROOT))

from .. import route_alerts  # noqa: E402

STATUS_BALANCE = {401, 402, 403, 429}
ATTRIBUTE_DELAY_S = 2.0
BALANCE_EXHAUSTED_USD = 0.5  # 余额读数低于此值视为「欠费」而非凭证问题
INVESTIGATIONS_MAX_BYTES = 2 << 20  # 2 MiB 上限，超限保留最新 1 MiB 完整行
DEFAULT_DRAIN_MAX_JOBS = 10  # 60s 节拍单轮最多消费条数（防风暴后积压数小时）


def _bound_jsonl_file(path: Path, max_bytes: int = INVESTIGATIONS_MAX_BYTES) -> bool:
    """超过 max_bytes 时按行边界裁剪保留最新一半（原子替换，0600，绝不影响主流程）。"""
    try:
        if path.stat().st_size <= max_bytes:
            return False
        data = path.read_bytes()
        keep = max_bytes >> 1
        tail = data[-keep:] if len(data) > keep else data
        nl = tail.find(b"\n")
        if nl >= 0:
            tail = tail[nl + 1:]
        tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
        tmp.write_bytes(tail)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        return True
    except OSError:
        return False


def _text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def _status_of(alert: "dict[str, Any]") -> int | None:
    raw = alert.get("status")
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        return int(raw.strip())
    return None


def _attribution(alert: "dict[str, Any]", *, wait_s: float) -> "dict[str, Any]":
    """A6API request_id → 渠道归因。日志可见性有秒级延迟，按 wait_s 有界重试。"""
    request_id = _text(alert.get("request_id"))
    station = _text(alert.get("station"))
    if station != "a6api":
        return {"state": "skipped", "reason": "non_a6api"}
    if not request_id:
        # 本地关联 UUID 不能查平台日志；缺上游 request_id 只能记未归因（不是 pending）。
        return {"state": "skipped", "reason": "no_upstream_request_id"}
    try:
        from . import a6api_route_pin as rp
        from .a6api_quarantine import resolve_channels
        DEFAULT_BASE = rp.DEFAULT_BASE
    except Exception as exc:  # noqa: BLE001 — 依赖不可用也是「未归因」，不中断调查
        return {"state": "error", "reason": f"import: {type(exc).__name__}"}
    console_token = ""
    try:
        # 优先遵守单测对 rp.require_credentials 的 monkeypatch；生产默认走多账号 ConsoleAuth，
        # 避免 Bearer 令牌被误塞进 Cookie session 导致全部 401。
        if rp.require_credentials is not rp._DEFAULT_REQUIRE_CREDENTIALS:
            sess, uid = rp.require_credentials()
        else:
            auth = rp._http_mod.require_account_credentials()
            sess = auth.session
            uid = auth.uid
            console_token = auth.token if auth.mode == "bearer" else ""
    except LookupError as exc:
        return {"state": "error", "reason": str(exc)[:200]}
    deadline = time.time() + max(0.0, wait_s)
    last_error: str | None = None
    while True:
        try:
            if console_token:
                found = resolve_channels([request_id], base=DEFAULT_BASE, sess=sess, uid=uid,
                                         console_token=console_token)
            else:
                found = resolve_channels([request_id], base=DEFAULT_BASE, sess=sess, uid=uid)
        except Exception as exc:  # noqa: BLE001 — 平台 4xx/5xx 照实记录
            last_error = f"{type(exc).__name__}: {str(exc)[:160]}"
            found = {}
        if found:
            row = found.get(request_id) or {}
            return {"state": "attributed", "channel_id": row.get("channel_id"),
                    "model_name": row.get("model_name"), "type": row.get("type")}
        if time.time() >= deadline:
            break
        time.sleep(ATTRIBUTE_DELAY_S)
    return {"state": "pending", "reason": last_error or "platform_log_not_visible"}


def _balance(alert: "dict[str, Any]", *, enabled: bool) -> "dict[str, Any]":
    """站余额读数（只读 GET）：只对余额类状态码发，其它状态记 skipped。"""
    station = _text(alert.get("station"))
    status = _status_of(alert)
    if not enabled:
        return {"state": "skipped", "reason": "disabled"}
    if station is None or status not in STATUS_BALANCE:
        return {"state": "skipped", "reason": "not_balance_status"}
    if station == "a6api":
        # A6API 的钱包余额在控制台（`/api/user/self.quota`），不是 sk- key 的用量面。
        try:
            from .a6api_spend_watch import (DEFAULT_BASE, AuthRequired,
                                                   fetch_balance, require_credentials)
        except Exception as exc:  # noqa: BLE001
            return {"state": "error", "reason": f"import: {type(exc).__name__}"}
        try:
            sess, uid = require_credentials()
            balance_usd = fetch_balance(DEFAULT_BASE, sess, uid)
        except AuthRequired:
            return {"state": "error", "reason": "NO_CONSOLE_CREDS"}
        except Exception as exc:  # noqa: BLE001 — 读数失败照实记录，不伪造 0
            return {"state": "error", "reason": f"{type(exc).__name__}: {str(exc)[:160]}"}
        return {"state": "read",
                "rows": [{"key_env": "console", "ok": True, "error": None,
                          "balance_usd": balance_usd}]}
    try:
        from ..station_adapters import STATIONS, fetch_billing
    except Exception as exc:  # noqa: BLE001
        return {"state": "error", "reason": f"import: {type(exc).__name__}"}
    if station not in STATIONS:
        return {"state": "skipped", "reason": "unregistered_station"}
    try:
        snaps = fetch_billing(station, api_key="")
    except Exception as exc:  # noqa: BLE001
        return {"state": "error", "reason": f"{type(exc).__name__}: {str(exc)[:160]}"}
    rows = [{"key_env": s.key_env, "ok": s.ok, "error": s.error,
             "total_usage": s.total_usage, "hard_limit_usd": s.hard_limit_usd}
            for s in snaps]
    return {"state": "read", "rows": rows}


def _classify(alert: "dict[str, Any]", attribution: "dict[str, Any]",
              balance: "dict[str, Any]") -> str:
    """分类优先级：池耗尽 → 状态码族（429/余额族/传输）→ 归因态。

    状态码族先于归因：5xx 的渠道归属仍写进 `attribution`，但分类必须说清
    「这是传输/上游故障」；平台日志未可见也不能把 599 改说成 pending。
    """
    status = _status_of(alert)
    reason = _text(alert.get("reason"))
    if reason in ("route_unavailable", "route_continuation_unavailable"):
        return "pool_exhausted"
    if status == 429:
        detail = " ".join(str(alert.get(k) or "") for k in ("detail", "message"))
        body = (detail + " " + (reason or "")).lower()
        # 熔断/保护层拒绝（2026-11-27 会诊决议 A5：巡检统计面区分 circuit 与普通限流）
        if any(m in body for m in ("billing_circuit", "circuit_open",
                                   "guard_blocked:circuit", "账单防护熔断",
                                   "unverified_release", "未验证释放")):
            return "circuit_open"
        return "rate_limit"
    if status in (401, 402, 403):
        rows = [r for r in (balance.get("rows") or []) if isinstance(r, dict)]
        exhausted = False
        for row in rows:
            if row.get("ok") is not True:
                continue
            balance_usd = row.get("balance_usd")
            if isinstance(balance_usd, (int, float)) and not isinstance(balance_usd, bool):
                if balance_usd <= BALANCE_EXHAUSTED_USD:
                    exhausted = True
        return "station_balance" if exhausted else "auth_or_balance"
    if status is None or status == 599 or status >= 500:
        return "transport_or_upstream"
    if attribution.get("state") == "attributed":
        return "channel_attributed"
    if attribution.get("state") == "pending":
        return "pending_log"
    if attribution.get("state") == "error":
        return "attribution_error"
    if reason == "stream_mid_failure":
        return "stream_mid_failure"
    return "unattributed"


def investigate(alert: "dict[str, Any]", *, state_dir: str | Path | None = None,
                wait_s: float = 4.0, balance: bool = True,
                now: float | None = None) -> "dict[str, Any]":
    """对单条告警做定向调查并落一行结论（幂等：同一 alert_id 重复调用会再写一行）。"""
    started = time.time()
    attribution = _attribution(alert, wait_s=wait_s)
    balance_doc = _balance(alert, enabled=balance)
    stamp = now if now is not None else started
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
        "classification": _classify(alert, attribution, balance_doc),
        "attribution": attribution,
        "balance": balance_doc,
        "duration_ms": int((time.time() - started) * 1000),
        "investigator": "relay_alert",
    }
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


def _find_alert(path: Path, alert_id: str | None) -> "dict[str, Any] | None":
    rows = route_alerts.read_jsonl(path)
    if alert_id is None:
        return rows[-1] if rows else None
    for row in reversed(rows):
        if row.get("alert_id") == alert_id:
            return row
    return None


def drain(*, state_dir: str | Path | None = None, max_jobs: int = DEFAULT_DRAIN_MAX_JOBS,
          min_age_s: float = 90.0, wait_s: float = 2.0, balance: bool = True,
          now: float | None = None) -> "dict[str, Any]":
    """兜底消费待调查告警（宿主 60s 节拍调用）。

    只处理「已有即时 spawn 机会但仍然没有结论」的事件：`min_age_s` 默认 90s
    （即时 spawn 的冷启动 + 调查本身通常 <10s；超时/被杀/容量受限的才落这里）。
    同一 alert_id 已有结论即跳过（幂等）；每轮最多 `max_jobs` 个，保持紧急路径有容量。
    """
    root = route_alerts.state_dir(state_dir)
    alerts = route_alerts.read_jsonl(route_alerts.alerts_path(root))
    investigations = route_alerts.read_jsonl(route_alerts.investigations_path(root))
    stamp = now if now is not None else time.time()
    pending = route_alerts.pending_alerts(alerts, investigations, now=stamp, grace_s=min_age_s)
    pending.sort(key=lambda row: route_alerts.alert_ts(row) or 0)
    processed = 0
    for alert in pending[:max(0, max_jobs)]:
        # 二次检查：并发写者可能刚好落完结论。
        done = route_alerts.investigated_ids(
            route_alerts.read_jsonl(route_alerts.investigations_path(root)))
        if str(alert.get("alert_id")) in done:
            continue
        investigate(alert, state_dir=root, wait_s=wait_s, balance=balance, now=stamp)
        processed += 1
    remaining = route_alerts.pending_alerts(
        route_alerts.read_jsonl(route_alerts.alerts_path(root)),
        route_alerts.read_jsonl(route_alerts.investigations_path(root)),
        now=stamp, grace_s=min_age_s)
    oldest = max((stamp - (route_alerts.alert_ts(row) or stamp) for row in remaining), default=0.0)
    return {"processed": processed, "pending": len(remaining),
            "oldest_pending_s": int(oldest), "total_alerts": len(alerts)}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="路由错误即时调查（事件触发，零付费探针）")
    ap.add_argument("--alert-file", default=None,
                    help=f"告警账本（默认 <state>/{route_alerts.ALERTS_NAME}）")
    ap.add_argument("--alert-id", default=None, help="调查指定告警；缺省取最后一行")
    ap.add_argument("--state-dir", default=None, help="覆盖状态目录（默认 billing-guard 同源）")
    ap.add_argument("--wait-s", type=float, default=4.0,
                    help="平台日志可见性重试上限（秒，默认 4；0 = 只查一次）")
    ap.add_argument("--no-balance", action="store_true", help="跳过余额读数")
    ap.add_argument("--json", action="store_true", help="输出调查结论 JSON")
    ap.add_argument("--drain", action="store_true",
                    help="兜底消费待调查事件（宿主 60s 节拍）；不指定 --alert-id")
    ap.add_argument("--max-jobs", type=int, default=DEFAULT_DRAIN_MAX_JOBS,
                    help=f"drain 单轮最多调查几个（默认 {DEFAULT_DRAIN_MAX_JOBS}）")
    ap.add_argument("--min-age-s", type=float, default=90.0,
                    help="drain 只处理已等过即时 spawn 的告警（秒，默认 90）")
    args = ap.parse_args(argv)

    if args.drain:
        result = drain(state_dir=args.state_dir, max_jobs=args.max_jobs,
                       min_age_s=args.min_age_s, wait_s=args.wait_s,
                       balance=not args.no_balance)
        if args.json:
            print(json.dumps(result, ensure_ascii=False))
        else:
            print(f"[drain] processed={result['processed']} pending={result['pending']} "
                  f"oldest={result['oldest_pending_s']}s")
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
