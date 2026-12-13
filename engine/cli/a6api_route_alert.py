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
import socket
import subprocess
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
DEFERRED_DRAIN_MIN_AGE_S = 3.0  # relay 未 spawn（deferred=True）的告警只需等平台日志可见即消费

# 旁路频繁报错自动归因与单/多渠道分流处置参数（不熔断、不拦截请求）
BURST_WINDOW_S = 300.0  # 5 分钟突发统计窗口
BURST_MIN_ERRORS = 3  # 同模型窗口内至少 3 次可归因报错才触发处置
TEMP_BLACKLIST_TTL_S = 30 * 60  # 单渠道临时拉黑 TTL（30 分钟，过期自动释放）
EVICT_COOLDOWN_S = 180.0  # 同 (model, channel) 触发 route_pin 除名最小间隔（3 分钟）
MULTI_CHANNEL_NOTIFY_COOLDOWN_S = 900.0  # 同模型多渠道透传提醒最小间隔（15 分钟）
REMEDIATION_STATE_NAME = "route-alert-remediation-state.json"
BURST_ELIGIBLE_STATUS = {400, 408, 429}
BURST_ELIGIBLE_REASONS = {"stream_mid_failure", "a6api_error_burst"}
BURST_SKIP_CLASSIFICATIONS = {"circuit_open", "station_balance", "auth_or_balance", "pool_exhausted"}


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


def _resolve_batch(request_ids: list[str]) -> tuple[dict[str, dict[str, Any]], str | None]:
    """批量调用 A6API `/api/log/self?request_ids=` 归因，返回 `(found, error_reason)`。"""
    ids = [rid for rid in dict.fromkeys(r.strip() for r in request_ids if isinstance(r, str) and r.strip())]
    if not ids:
        return {}, None
    try:
        from . import a6api_route_pin as rp
        from .a6api_quarantine import resolve_channels
        DEFAULT_BASE = rp.DEFAULT_BASE
    except Exception as exc:  # noqa: BLE001 — 依赖不可用照实记录，不中断调查
        return {}, f"import: {type(exc).__name__}"
    console_token = ""
    try:
        # 优先遵守单测对 rp.require_credentials 的 monkeypatch；生产默认走多账号 ConsoleAuth，
        # 避免 Bearer 令牌被误塞进 Cookie session 导致全部 401。
        if rp.require_credentials is not rp._DEFAULT_REQUIRE_CREDENTIALS:
            sess, uid = rp.require_credentials()
        else:
            auth = rp._http_mod.require_account_credentials()
            sess = auth.token
            uid = auth.uid
            console_token = auth.token
    except LookupError as exc:
        return {}, str(exc)[:200]
    try:
        if console_token:
            found = resolve_channels(ids, base=DEFAULT_BASE, sess=sess, uid=uid,
                                     console_token=console_token)
        else:
            found = resolve_channels(ids, base=DEFAULT_BASE, sess=sess, uid=uid)
        return (found if isinstance(found, dict) else {}), None
    except Exception as exc:  # noqa: BLE001 — 平台 4xx/5xx 照实记录
        return {}, f"{type(exc).__name__}: {str(exc)[:160]}"


def _attribution(alert: "dict[str, Any]", *, wait_s: float) -> "dict[str, Any]":
    """A6API request_id → 渠道归因。日志可见性有秒级延迟，按 wait_s 有界重试。"""
    request_id = _text(alert.get("request_id"))
    station = _text(alert.get("station"))
    if station != "a6api":
        return {"state": "skipped", "reason": "non_a6api"}
    if not request_id:
        # 本地关联 UUID 不能查平台日志；缺上游 request_id 只能记未归因（不是 pending）。
        return {"state": "skipped", "reason": "no_upstream_request_id"}
    deadline = time.time() + max(0.0, wait_s)
    last_error: str | None = None
    while True:
        found, err = _resolve_batch([request_id])
        if err:
            if err.startswith("import:") or "缺凭据" in err or "A6API_CONSOLE" in err:
                return {"state": "error", "reason": err}
            last_error = err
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


def _is_burst_eligible_alert(alert: "dict[str, Any]", classification: str | None = None) -> bool:
    if _text(alert.get("station")) != "a6api" or not _text(alert.get("model")):
        return False
    if classification in BURST_SKIP_CLASSIFICATIONS:
        return False
    status = _status_of(alert)
    reason = _text(alert.get("reason")) or ""
    if status in (401, 402, 403):
        return False
    if reason in BURST_ELIGIBLE_REASONS:
        return True
    if status is not None and (status in BURST_ELIGIBLE_STATUS or status >= 500):
        return True
    return False


def _valid_channel_id(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        cid = int(value)
    except (TypeError, ValueError):
        return None
    return cid if cid > 0 else None


def _remediation_state_path(state_dir: Path) -> Path:
    return state_dir / REMEDIATION_STATE_NAME


def _read_remediation_state(state_dir: Path) -> dict[str, float]:
    path = _remediation_state_path(state_dir)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, float] = {}
    for k, v in raw.items():
        if isinstance(k, str) and isinstance(v, (int, float)) and not isinstance(v, bool):
            out[k] = float(v)
    return out


def _write_remediation_state(state_dir: Path, state: dict[str, float], *, now: float) -> None:
    pruned = {k: round(v, 3) for k, v in state.items() if now - v <= 24 * 3600}
    path = _remediation_state_path(state_dir)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
        tmp.write_text(json.dumps(pruned, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except OSError:
        pass


def _evict_channel_from_pool(model: str) -> tuple[bool, str]:
    """触发单模型 `a6api_route_pin.py apply` 立即将临时拉黑渠道移出订阅池并补健康渠道。"""
    script = REPO_ROOT / "scripts" / "a6api_route_pin.py"
    if not script.is_file():
        return False, "route_pin_script_missing"
    try:
        proc = subprocess.run(
            [sys.executable, str(script), "apply", "--models", model,
             "--max-add", "1", "--max-remove", "1"],
            capture_output=True,
            text=True,
            timeout=90,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f"exec_error:{type(exc).__name__}"
    if proc.returncode == 0:
        return True, "applied"
    detail = (proc.stderr or proc.stdout or "").strip().splitlines()
    tail = detail[-1][:120] if detail else ""
    return False, f"exit_{proc.returncode}:{tail}" if tail else f"exit_{proc.returncode}"


def _host_tag() -> str:
    try:
        name = socket.gethostname().strip()
        return name.split(".")[0] if name else "gateway"
    except OSError:
        return "gateway"


def _notify_multi_channel(model: str, channel_counts: dict[int, int], total_errors: int) -> bool:
    """多渠道同时报错时投递桌面提醒，不拉黑、不熔断、由用户人工排查。"""
    ordered = sorted(channel_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ch_summary = ", ".join(f"#{cid}×{cnt}" for cid, cnt in ordered[:5])
    if len(ordered) > 5:
        ch_summary += f" 等{len(ordered)}个渠道"
    title = "A6API 多渠道频繁报错（已透传）"
    message = f"{model} 近5分钟 {total_errors} 次报错涉及 {len(ordered)} 个渠道（{ch_summary}），未自动拉黑，请人工排查"
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    try:
        from .._host_bridge import notify_mac as _mac_notify
        return bool(_mac_notify(title, message, url=url, group=f"a6api-multi-err-{model}"))
    except Exception:  # noqa: BLE001 — 通知失败不得中断主调查链
        return False


def _notify_telegram_burst(
    *,
    kind: str,
    model: str,
    total_errors: int,
    channel_counts: dict[int, int],
    evict_reason: str = "",
) -> bool:
    """高频报错时投递 Telegram 提醒（单渠道已自动拉黑 / 多渠道透传待人工排查）。"""
    host = _host_tag()
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    if kind == "single_channel":
        cid = next(iter(channel_counts))
        ttl_min = max(1, int(round(TEMP_BLACKLIST_TTL_S / 60)))
        title = f"[A6API 单渠道高频报错] {model}"
        message = (
            f"节点: {host}\n"
            f"近5分钟 {total_errors} 次报错均来自渠道 #{cid}，已临时拉黑 {ttl_min} 分钟"
            f"（移出订阅池: {evict_reason or 'skipped'}）"
        )
    else:
        ordered = sorted(channel_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        ch_summary = ", ".join(f"#{cid}×{cnt}" for cid, cnt in ordered[:5])
        if len(ordered) > 5:
            ch_summary += f" 等{len(ordered)}个渠道"
        title = f"[A6API 多渠道高频报错] {model}"
        message = (
            f"节点: {host}\n"
            f"近5分钟 {total_errors} 次报错涉及 {len(ordered)} 个渠道（{ch_summary}），"
            "已原样透传未拉黑，请人工排查"
        )
    try:
        from .._host_bridge import notify_telegram as _tg_notify
        return bool(_tg_notify(title, message, url=url))
    except Exception:  # noqa: BLE001 — 通知失败不得中断主调查链
        return False


def _collect_burst_samples(
    alert: "dict[str, Any]",
    attribution: "dict[str, Any]",
    *,
    root: Path,
    now: float,
    window_s: float = BURST_WINDOW_S,
) -> tuple[list[str], dict[str, int]]:
    """汇总 5 分钟窗口内同模型 A6API 报错的去重 `request_id` 与已知 `request_id -> channel_id`。"""
    model = _text(alert.get("model")) or ""
    rids: list[str] = []
    seen_rids: set[str] = set()

    def _add_rid(raw: object) -> None:
        rid = _text(raw)
        if rid and rid not in seen_rids:
            seen_rids.add(rid)
            rids.append(rid)

    # 1. 来自历史告警账本（含 coalesced 行，收齐 60s 冷却期内同波次报错）
    for row in route_alerts.read_jsonl(route_alerts.alerts_path(root)):
        if _text(row.get("station")) != "a6api" or _text(row.get("model")) != model:
            continue
        if not _is_burst_eligible_alert(row):
            continue
        ts = route_alerts.alert_ts(row)
        if ts is None or now - ts > window_s or ts - now > 60:
            continue
        burst_list = row.get("burst_request_ids")
        if isinstance(burst_list, list):
            for item in burst_list:
                _add_rid(item)
        _add_rid(row.get("request_id"))

    # 2. 当前告警自带的突发列表与 request_id
    cur_burst = alert.get("burst_request_ids")
    if isinstance(cur_burst, list):
        for item in cur_burst:
            _add_rid(item)
    _add_rid(alert.get("request_id"))

    # 3. 复用窗口内已有调查归因，避免重复请求平台
    known: dict[str, int] = {}
    for inv in route_alerts.read_jsonl(route_alerts.investigations_path(root)):
        if _text(inv.get("station")) != "a6api" or _text(inv.get("model")) != model:
            continue
        ts = route_alerts.alert_ts({"ts": inv.get("alert_ts") or inv.get("ts")})
        if ts is None or now - ts > window_s or ts - now > 60:
            continue
        inv_rid = _text(inv.get("request_id"))
        inv_attr = inv.get("attribution") if isinstance(inv.get("attribution"), dict) else {}
        cid = _valid_channel_id(inv_attr.get("channel_id"))
        if inv_rid and cid is not None:
            known[inv_rid] = cid
        rem = inv.get("remediation") if isinstance(inv.get("remediation"), dict) else {}
        cached_map = rem.get("resolved_channels")
        if isinstance(cached_map, dict):
            for k_rid, v_cid in cached_map.items():
                rid_clean = _text(k_rid)
                cid_clean = _valid_channel_id(v_cid)
                if rid_clean and cid_clean is not None:
                    known[rid_clean] = cid_clean

    cur_rid = _text(alert.get("request_id"))
    cur_cid = _valid_channel_id(attribution.get("channel_id")) if attribution.get("state") == "attributed" else None
    if cur_rid and cur_cid is not None:
        known[cur_rid] = cur_cid

    return rids, known


def _evaluate_burst_remediation(
    alert: "dict[str, Any]",
    attribution: "dict[str, Any]",
    classification: str,
    *,
    root: Path,
    now: float,
    unavailable_path: Path | None = None,
) -> "dict[str, Any] | None":
    """旁路频繁报错归因分流：单渠道固定报错 → 临时拉黑并移出池；多渠道报错 → 透传不拉黑并通知。"""
    if not _is_burst_eligible_alert(alert, classification):
        return None
    model = _text(alert.get("model")) or ""
    all_rids, known = _collect_burst_samples(alert, attribution, root=root, now=now)
    if len(all_rids) < BURST_MIN_ERRORS:
        return None

    unresolved = [rid for rid in all_rids if rid not in known]
    if unresolved:
        found, err = _resolve_batch(unresolved)
        for rid, info in found.items():
            if not isinstance(info, dict):
                continue
            cid = _valid_channel_id(info.get("channel_id"))
            if cid is not None:
                known[rid] = cid
        if err and not known:
            return {"action": "observe_only", "reason": f"resolve_error:{err}", "total_requests": len(all_rids)}

    resolved_in_window: dict[str, int] = {rid: known[rid] for rid in all_rids if rid in known}
    channel_counts: dict[int, int] = {}
    for cid in resolved_in_window.values():
        channel_counts[cid] = channel_counts.get(cid, 0) + 1
    total_attributed = sum(channel_counts.values())

    if total_attributed < BURST_MIN_ERRORS:
        return {
            "action": "observe_only",
            "reason": "insufficient_attributed",
            "total_requests": len(all_rids),
            "attributed": total_attributed,
            "channels": {str(k): v for k, v in sorted(channel_counts.items())},
            "resolved_channels": resolved_in_window,
        }

    rem_state = _read_remediation_state(root)

    # 分支 1：仅唯一 1 个渠道报错 → 说明是该渠道问题，临时拉黑并立刻移出订阅池
    if len(channel_counts) == 1:
        bad_cid = next(iter(channel_counts))
        try:
            from .. import a6api_pool_ops_channel_health as _ch_health
            _ch_health.record_unavailable_channel(
                model, bad_cid, ttl_s=TEMP_BLACKLIST_TTL_S, path=unavailable_path, now=now,
            )
            blacklisted = True
        except Exception as exc:  # noqa: BLE001 — 写入失败照实记录
            return {
                "action": "blacklist_error",
                "model": model,
                "channel_id": bad_cid,
                "error_count": total_attributed,
                "reason": f"{type(exc).__name__}: {str(exc)[:160]}",
                "resolved_channels": resolved_in_window,
            }

        evict_key = f"evict:{model}:{bad_cid}"
        last_evict = rem_state.get(evict_key, 0.0)
        evicted = False
        evict_reason = "skipped"
        state_dirty = False
        if os.environ.get("DOTAI_A6_ROUTE_APPLY") == "0":
            evict_reason = "apply_disabled"
        elif last_evict > 0 and 0 <= now - last_evict < EVICT_COOLDOWN_S:
            evict_reason = "cooldown"
        else:
            evicted, evict_reason = _evict_channel_from_pool(model)
            if evicted:
                rem_state[evict_key] = now
                state_dirty = True

        tg_key = f"tg_single:{model}:{bad_cid}"
        last_tg = rem_state.get(tg_key, 0.0)
        tg_notified = False
        tg_reason = "cooldown"
        if not (last_tg > 0 and 0 <= now - last_tg < MULTI_CHANNEL_NOTIFY_COOLDOWN_S):
            tg_notified = _notify_telegram_burst(
                kind="single_channel",
                model=model,
                total_errors=total_attributed,
                channel_counts=channel_counts,
                evict_reason=evict_reason,
            )
            if tg_notified:
                tg_reason = "sent"
                rem_state[tg_key] = now
                state_dirty = True
            else:
                tg_reason = "delivery_failed"
        if state_dirty:
            _write_remediation_state(root, rem_state, now=now)

        return {
            "action": "single_channel_blacklisted",
            "model": model,
            "channel_id": bad_cid,
            "error_count": total_attributed,
            "ttl_s": int(TEMP_BLACKLIST_TTL_S),
            "blacklisted": blacklisted,
            "evicted": evicted,
            "evict_reason": evict_reason,
            "telegram_notified": tg_notified,
            "telegram_reason": tg_reason,
            "resolved_channels": resolved_in_window,
        }

    # 分支 2：多个渠道同时报错 → 说明有其他问题，不做拉黑/熔断，原样透传并通知用户（桌面 + Telegram）
    state_dirty = False
    notify_key = f"notify:{model}"
    last_notify = rem_state.get(notify_key, 0.0)
    mac_notified = False
    notify_reason = "cooldown"
    if not (last_notify > 0 and 0 <= now - last_notify < MULTI_CHANNEL_NOTIFY_COOLDOWN_S):
        mac_notified = _notify_multi_channel(model, channel_counts, total_attributed)
        if mac_notified:
            notify_reason = "sent"
            rem_state[notify_key] = now
            state_dirty = True
        else:
            notify_reason = "delivery_failed"

    tg_key = f"tg_multi:{model}"
    last_tg = rem_state.get(tg_key, 0.0)
    tg_notified = False
    tg_reason = "cooldown"
    if not (last_tg > 0 and 0 <= now - last_tg < MULTI_CHANNEL_NOTIFY_COOLDOWN_S):
        tg_notified = _notify_telegram_burst(
            kind="multi_channel",
            model=model,
            total_errors=total_attributed,
            channel_counts=channel_counts,
        )
        if tg_notified:
            tg_reason = "sent"
            rem_state[tg_key] = now
            state_dirty = True
        else:
            tg_reason = "delivery_failed"

    if state_dirty:
        _write_remediation_state(root, rem_state, now=now)

    return {
        "action": "multi_channel_passthrough",
        "model": model,
        "channels": {str(k): v for k, v in sorted(channel_counts.items())},
        "error_count": total_attributed,
        "notified": mac_notified or tg_notified,
        "mac_notified": mac_notified,
        "notify_reason": notify_reason,
        "telegram_notified": tg_notified,
        "telegram_reason": tg_reason,
        "resolved_channels": resolved_in_window,
    }


def investigate(alert: "dict[str, Any]", *, state_dir: str | Path | None = None,
                wait_s: float = 4.0, balance: bool = True,
                remediate: bool = True,
                unavailable_path: str | Path | None = None,
                now: float | None = None) -> "dict[str, Any]":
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
        "investigator": "relay_alert",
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
        investigate(alert, state_dir=root, wait_s=wait_s, balance=balance, now=stamp)
        processed += 1
    remaining = route_alerts.pending_alerts(
        route_alerts.read_jsonl(route_alerts.alerts_path(root)),
        route_alerts.read_jsonl(route_alerts.investigations_path(root)),
        now=stamp, grace_s=min_age_s,
        deferred_grace_s=DEFERRED_DRAIN_MIN_AGE_S,
    )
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
