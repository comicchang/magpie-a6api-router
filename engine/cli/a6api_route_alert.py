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
import math
import os
import socket
import statistics
import subprocess
import sys
import time
from collections import defaultdict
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

# 旁路异常检测与即时同步优化参数（宽度缩到 2 后需快速兜底，零付费探针、零请求阻塞）
BURST_WINDOW_S = 300.0  # 5 分钟突发统计窗口
BURST_MIN_ERRORS = 2  # 宽度=2 精简池：窗口内 2 次报错即失冗余，立即触发归因与同步优化
MULTI_CHANNEL_CIRCUIT_MIN_ERRORS = 3  # 多渠道突发风控门槛：单渠道 5 分钟窗口内累计 ≥3 次报错触发临时移出池子
MULTI_CHANNEL_MIN_REMAINING_WIDTH = 2  # 多渠道风控剩余池宽下限：移出后该模型至少保留 2 条可用候选渠道
TEMP_BLACKLIST_TTL_TIERS_S: tuple[int, ...] = (5 * 60, 10 * 60, 30 * 60)  # 分级递进封禁 TTL：5 分钟 → 10 分钟 → 30 分钟
TEMP_BLACKLIST_STRIKE_WINDOW_S = 2 * 3600.0  # 2 小时无再犯自动重置回 5 分钟档
TEMP_BLACKLIST_TTL_S = TEMP_BLACKLIST_TTL_TIERS_S[-1]  # 兼容上限常量（30 分钟）
EVICT_COOLDOWN_S = 180.0  # 同 (model, channel) 触发 route_pin 除名最小间隔（3 分钟）
SYNC_OPT_COOLDOWN_S = 300.0  # 同模型旁路同步优化最小间隔（5 分钟防抖，可用环境变量覆盖）
SYNC_OPT_REFRESH_STALE_S = 180.0  # 触发同步优化时，若该模型快照超 3 分钟则先单模型增量刷新
SYNC_OPT_CHARGE_FRESH_S = 90.0  # 单模型近 2h 账单快照增量刷新最小间隔（避免重复拉 /api/log/self）
SYNC_OPT_CHARGE_WINDOW_S = 2 * 3600.0  # 同步优化前拉取单模型近 2h 实结行供 recent_perf 实时识别劣化渠道
MAX_SYNC_OPT_PER_DRAIN = 2  # 单次 60s drain 最多执行 2 个模型的同步优化（保超时预算）
MULTI_CHANNEL_NOTIFY_COOLDOWN_S = 900.0  # 同模型多渠道透传提醒最小间隔（15 分钟）
REMEDIATION_STATE_NAME = "route-alert-remediation-state.json"
BURST_ELIGIBLE_STATUS = {400, 404, 408, 429}
BURST_ELIGIBLE_REASONS = {
    "stream_mid_failure",
    "a6api_error_burst",
    "a6api_slow_response",
    "a6api_cache_drop",
    "a6api_price_spike",
    "channel_offline",
}
ANOMALY_REASONS = {"a6api_slow_response", "a6api_cache_drop", "a6api_price_spike"}
OFFLINE_SIGNATURES = (
    "smart_route_no_active_candidates",
    "no_active_candidates",
    "no available channel",
    "no channel",
    "无可用渠道",
    "未指定供应商",
    "没有活跃候选",
    "订阅池中没有可进入路由的活跃商家",
    "channel_disabled",
    "model not found",
    "no upstream",
    "channel offline",
)
BURST_SKIP_CLASSIFICATIONS = {"circuit_open", "station_balance", "auth_or_balance"}

# 被动旁路扫描阈值（消费本地 usage.jsonl / cache-alerts.jsonl / charge_snapshot.json / verdicts.json）
PASSIVE_SCAN_WINDOW_S = 600.0  # 10 分钟实时流量/缓存告警回看窗
PRICE_SPIKE_WINDOW_S = 1800.0  # 30 分钟实结账单/裁决涨价回看窗
USAGE_TAIL_MAX_BYTES = 4 << 20  # usage.jsonl 尾部有界读上限（4 MiB，<20ms）
SLOW_TTFT_THRESHOLD_MS = 20_000.0  # 中位首字 ≥20s 判速度慢（与 a6api_recent_perf.SLOW_ABS_MS 对齐）
SLOW_TPS_THRESHOLD = 12.0  # 中位有效吞吐 <12 tps 判速度慢（与 a6api_recent_perf.SLOW_ABS_TPS 对齐）
SLOW_MIN_SAMPLES = 3
SLOW_MIN_OUT_TOKENS = 50
SLOW_TPS_MAX_PROMPT_TOKENS = 120_000  # 超大上下文预填充（>120k）不拿端到端 out/ms 误判渠道流式吐字慢
SLOW_STAGED_TTFT_RATIO = 0.85  # relay SSE 暂存（a6apiStageSse）在工具调用轮会把 ttft_ms 记成接近总耗时 ms，须过滤
SLOW_CHARGE_MIN_SAMPLES = 5  # charge_snapshot.json 真实上游 frt/tps 慢速检测最小样本数
CACHE_DROP_MIN_PROMPT = 20_000  # 大 prompt 才评缓存命中（过滤短请求噪声）
CACHE_DROP_MAX_HIT = 0.30  # 实测缓存命中率 <30% 判掉缓存
CACHE_DROP_MIN_SAMPLES = 4
PRICE_SPIKE_LISTED_RATIO = 1.45  # 实结渠道挂牌价 ≥ 快照价 1.45× 判涨价
PRICE_SPIKE_LISTED_BLACKLIST_RATIO = 2.00  # 实结挂牌价翻倍（≥2×）直接临时拉黑渠道
PRICE_SPIKE_LISTED_MIN_ROWS = 2
PRICE_SPIKE_EFFECTIVE_RATIO = 2.20  # 模型实结 $/Mp ≥ 锚(p25) 2.2× 且达绝对底线判涨价/高耗
PRICE_SPIKE_EFFECTIVE_FLOOR_USD_MP = 0.004
PRICE_SPIKE_EFFECTIVE_MIN_ROWS = 4
QUOTA_PER_USD_CHARGE = 500_000.0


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
            res_attr: dict[str, Any] = {
                "state": "attributed",
                "channel_id": row.get("channel_id"),
                "model_name": row.get("model_name"),
                "type": row.get("type"),
            }
            attempts = row.get("attempted_channel_ids")
            if isinstance(attempts, list):
                clean_attempts = [c for c in (_valid_channel_id(x) for x in attempts) if c is not None]
                if clean_attempts:
                    res_attr["attempted_channel_ids"] = clean_attempts
            return res_attr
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
    if reason in ANOMALY_REASONS:
        return reason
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


def _is_offline_or_pool_empty_alert(alert: "dict[str, Any]", classification: str | None = None) -> bool:
    """判定告警是否表示渠道下线 / 订阅池无可用候选（宽度=2 时单次命中即应立刻同步优化）。"""
    if _text(alert.get("station")) != "a6api" or not _text(alert.get("model")):
        return False
    if classification == "pool_exhausted":
        return True
    reason = (_text(alert.get("reason")) or "").lower()
    if reason in ("route_unavailable", "route_continuation_unavailable", "channel_offline"):
        return True
    detail = " ".join(str(alert.get(k) or "") for k in ("detail", "message", "reason")).lower()
    if any(sig in detail for sig in OFFLINE_SIGNATURES):
        return True
    return False


def _sync_opt_cooldown_s() -> float:
    from .._compat import env_get

    raw = env_get("MAGPIE_A6_SYNC_OPT_COOLDOWN_S", "DOTAI_A6_SYNC_OPT_COOLDOWN_S")
    if raw:
        try:
            val = float(raw)
            if val >= 0:
                return val
        except ValueError:
            pass
    return SYNC_OPT_COOLDOWN_S


def _default_channels_path() -> Path:
    try:
        from . import a6api_route_pin as rp
        return Path(rp.DEFAULT_CHANNELS)
    except Exception:  # noqa: BLE001
        from .._compat import resolve_state_path

        return resolve_state_path("pricing-evidence", "a6api.channels.json")


def _load_channels_snapshot(channels_path: Path | None = None) -> list[dict[str, Any]]:
    path = channels_path if channels_path is not None else _default_channels_path()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    return [row for row in raw if isinstance(row, dict)] if isinstance(raw, list) else []


def _model_snapshot_age_s(model: str, *, channels_path: Path | None = None, now: float | None = None) -> float | None:
    """读取 `a6api.channels.json` 中该模型最新行的 `observed_at` 年龄（秒）；缺失返回 None。"""
    stamp = time.time() if now is None else float(now)
    newest: float | None = None
    for row in _load_channels_snapshot(channels_path):
        if row.get("model_name") != model:
            continue
        ts = route_alerts._ts(row.get("observed_at"))
        if ts is not None and (newest is None or ts > newest):
            newest = ts
    if newest is None:
        return None
    return max(0.0, stamp - newest)


def _eligible_snapshot_channel_ids(
    model: str,
    *,
    channels_path: Path | None = None,
    include_peer_measured: bool = True,
    now: float | None = None,
) -> set[int]:
    """从 `a6api.channels.json` 提取该模型真正可进池的健康候选集合（含他机实测缓存坍缩与 rank_candidates 同源过滤）。"""
    from .. import peer_sync as _peer_sync

    mh = None
    if include_peer_measured:
        local_rep: dict[str, Any] | None = None
        try:
            from .. import a6api_measured_hits as _mh_mod
            rep = _mh_mod.load_measured_hits([model], now=now)
            if isinstance(rep, dict) and isinstance(rep.get("hits"), dict):
                local_rep = rep
        except Exception:  # noqa: BLE001
            local_rep = None
        p_hits: dict[str, dict[int, float]] = {}
        try:
            raw_p = _peer_sync.peer_measured_hits([model], now=now)
            if isinstance(raw_p, dict) and isinstance(raw_p.get(model), dict):
                p_hits = {model: dict(raw_p[model])}
        except Exception:  # noqa: BLE001
            p_hits = {}
        if local_rep is not None:
            merged = dict(local_rep)
            hits_copy = {m: dict(cmap) for m, cmap in local_rep["hits"].items() if isinstance(cmap, dict)}
            if model in p_hits:
                dst = hits_copy.setdefault(model, {})
                for cid, val in p_hits[model].items():
                    dst.setdefault(cid, val)
            merged["hits"] = hits_copy
            mh = merged
        elif p_hits:
            mh = {"hits": p_hits, "missing": {}, "groups": [], "skipped": {}, "min_events": 1}
    return _peer_sync.eligible_channel_ids_from_rows(
        _load_channels_snapshot(channels_path), model, measured_hit=mh,
    )


def _local_soft_excluded_ids(model: str, *, now: float) -> set[int]:
    """汇聚本机新鲜软排除集合（soft_deny / slow_denied / overcharge_denied）。"""
    out: set[int] = set()
    try:
        from .. import a6api_pool_ops_channel_health as _ch_health
        _, l_soft = _ch_health.channel_local_failure_signals(model, now=now, include_peer=False)
        out.update(l_soft)
    except Exception:  # noqa: BLE001
        pass
    try:
        from .. import a6api_recent_perf as _rp
        perf = _rp.load_recent_perf(now=now)
        out.update(_rp.slow_channels_for(perf, model))
    except Exception:  # noqa: BLE001
        pass
    try:
        from . import a6api_route_pin as _rpin
        over_map = _rpin.overcharge_denied_by_model([model])
        out.update(over_map.get(model) or set())
    except Exception:  # noqa: BLE001
        pass
    return out


def _guarded_peer_soft_excluded_ids(
    model: str,
    *,
    eligible_ids: set[int],
    already_excluded: set[int],
    now: float,
) -> set[int]:
    """按与 `resolve_peer_guarded_exclusions` 完全同源的优先级（overcharge → slow → soft）做池宽护栏合入他机软排除。"""
    if not eligible_ids:
        return set()
    budget = set(already_excluded)
    accepted: set[int] = set()
    try:
        from .. import peer_sync as _peer_sync
        _, _, p_soft = _peer_sync.peer_channel_health(model, now=now)
        p_slow, p_over, _ = _peer_sync.peer_recent_perf(model, now=now)
        for peer_set, weight in ((p_over, 4), (p_slow, 3), (p_soft, 2)):
            if not peer_set:
                continue
            picked = _peer_sync.select_pool_safe_peer_denies(
                {cid: {"expires_at": 0.0, "errors": weight} for cid in peer_set},
                eligible_ids=eligible_ids,
                local_denied=budget,
            )
            accepted |= picked
            budget |= picked
    except Exception:  # noqa: BLE001
        pass
    return accepted


def _peer_soft_excluded_ids(
    model: str,
    *,
    now: float,
    eligible_ids: set[int] | None = None,
    already_excluded: set[int] | None = None,
) -> set[int]:
    """汇聚本机软排除 + 经池宽护栏筛选的他机软排除，供生产态池宽预算与防回声共用。"""
    local_soft = _local_soft_excluded_ids(model, now=now)
    if eligible_ids is None:
        return local_soft
    base = set(already_excluded or ()) | local_soft
    return local_soft | _guarded_peer_soft_excluded_ids(
        model, eligible_ids=eligible_ids, already_excluded=base, now=now,
    )


def _can_safely_blacklist_channel(
    model: str,
    cid: int,
    *,
    channels_path: Path | None,
    unavailable_path: Path | None,
    now: float,
    min_remaining_width: int = MULTI_CHANNEL_MIN_REMAINING_WIDTH,
) -> tuple[bool, str | None]:
    """生产态（`unavailable_path is None`）单渠道写临时拉黑前的统一池宽护栏（空快照 fail-closed + 剩余 ≥ 2）。"""
    if unavailable_path is not None:
        return True, None
    from .. import a6api_pool_ops_channel_health as _ch_health

    local_unavail = _ch_health.load_unavailable_channels(model, path=None, now=now, include_peer=False)
    if cid in local_unavail:
        return True, None
    eligible_ids = _eligible_snapshot_channel_ids(
        model, channels_path=channels_path, include_peer_measured=True, now=now,
    )
    if not eligible_ids:
        return False, "snapshot_unavailable"
    local_soft = _local_soft_excluded_ids(model, now=now)
    effective_deny = _ch_health.channel_deny_channels(
        model, now=now, eligible_ids=eligible_ids, extra_excluded=local_soft,
    )
    peer_soft = _guarded_peer_soft_excluded_ids(
        model, eligible_ids=eligible_ids, already_excluded=effective_deny | local_soft, now=now,
    )
    soft_excl = local_soft | peer_soft
    all_unavail = _ch_health.load_unavailable_channels(model, path=None, now=now, include_peer=True)
    # 若该渠道已在对端拉黑且本机已生效（经硬风控采纳或本机/对端软排除覆盖），绝不回声复播
    effective_all = effective_deny | soft_excl
    if cid in ((all_unavail - local_unavail) & effective_all):
        return False, "peer_already_blacklisted"
    remaining = set(eligible_ids) - effective_all
    if cid in remaining and len(remaining) - 1 < min_remaining_width:
        return False, "min_pool_width_reached"
    if cid not in remaining and len(remaining) < min_remaining_width:
        return False, "min_pool_width_reached"
    return True, None


def _select_multi_channel_circuit_evictions(
    model: str,
    channel_counts: dict[int, int],
    *,
    channels_path: Path | None = None,
    unavailable_path: Path | None = None,
    now: float,
    min_errors: int = MULTI_CHANNEL_CIRCUIT_MIN_ERRORS,
    min_remaining_width: int = MULTI_CHANNEL_MIN_REMAINING_WIDTH,
) -> dict[str, Any]:
    """多渠道突发风控筛选：单渠道达熔断次数后临时移出池子，并严格守住剩余可用池宽下限。

    - 未达 `min_errors` 的偶发报错渠道不拉黑；
    - 市场快照无该模型可用候选（无法确认剩余池宽）时 fail-closed 不盲目拉黑；
    - 按窗口内报错次数降序（重灾优先）逐个移出，一旦继续移出会令剩余可用候选 < `min_remaining_width` 立即止步。
    """
    tripped = sorted(
        ((cid, cnt) for cid, cnt in channel_counts.items() if cnt >= min_errors),
        key=lambda kv: (-kv[1], kv[0]),
    )
    if not tripped:
        return {
            "to_blacklist": [],
            "already_blacklisted": [],
            "skipped_for_pool_width": [],
            "remaining_candidates": None,
            "guard_reason": None,
        }

    from .. import a6api_pool_ops_channel_health as _ch_health

    # 严格区分本机拉黑与他机拉黑：绝不把他机条目当本机 already_blacklisted 复播续命（防无限 TTL 回声环）
    local_unavail = _ch_health.load_unavailable_channels(
        model, path=unavailable_path, now=now, include_peer=False,
    )
    all_unavail = _ch_health.load_unavailable_channels(
        model, path=unavailable_path, now=now, include_peer=(unavailable_path is None),
    )
    eligible_ids = _eligible_snapshot_channel_ids(
        model, channels_path=channels_path, include_peer_measured=(unavailable_path is None), now=now,
    )
    if not eligible_ids:
        return {
            "to_blacklist": [],
            "already_blacklisted": [cid for cid, _ in tripped if cid in local_unavail],
            "peer_already_blacklisted": [],
            "skipped_for_pool_width": [cid for cid, _ in tripped if cid not in local_unavail],
            "remaining_candidates": 0,
            "guard_reason": "snapshot_unavailable",
        }
    if unavailable_path is not None:
        effective_deny = set(local_unavail)
        soft_excl: set[int] = set()
    else:
        local_soft = _local_soft_excluded_ids(model, now=now)
        effective_deny = _ch_health.channel_deny_channels(
            model, now=now, eligible_ids=eligible_ids, extra_excluded=local_soft,
        )
        soft_excl = local_soft | _guarded_peer_soft_excluded_ids(
            model, eligible_ids=eligible_ids, already_excluded=effective_deny | local_soft, now=now,
        )
    # 仅将已被本机实际排除（经池宽护栏采纳或软排除覆盖）的对端拉黑计入 peer_only_unavail，
    # 既不把未采纳条目误报为已生效，也不在 unavailable 与 soft_excl 重叠时回声复播
    already_denied = effective_deny | soft_excl
    peer_only_unavail = (all_unavail - local_unavail) & already_denied

    remaining = set(eligible_ids) - already_denied
    to_blacklist: list[int] = []
    already_blacklisted: list[int] = []
    peer_already_blacklisted: list[int] = []
    skipped_for_width: list[int] = []

    for cid, _cnt in tripped:
        if cid in local_unavail:
            already_blacklisted.append(cid)
            continue
        if cid in peer_only_unavail:
            # 已被他机风控并在本机生效，无需复播回声，直接跳过写入
            peer_already_blacklisted.append(cid)
            continue
        if cid in remaining:
            if len(remaining) - 1 >= min_remaining_width:
                remaining.remove(cid)
                to_blacklist.append(cid)
            else:
                skipped_for_width.append(cid)
        else:
            # 渠道在快照中已下架/禁用或已在 channel_deny 中，写临时 TTL 不削减 remaining 池宽
            if len(remaining) >= min_remaining_width:
                to_blacklist.append(cid)
            else:
                skipped_for_width.append(cid)

    return {
        "to_blacklist": to_blacklist,
        "already_blacklisted": already_blacklisted,
        "peer_already_blacklisted": peer_already_blacklisted,
        "skipped_for_pool_width": skipped_for_width,
        "remaining_candidates": len(remaining),
        "guard_reason": "min_pool_width_reached" if skipped_for_width else None,
    }


def _resolve_apply_accounts() -> list[str | None]:
    """解析需同步优化的启用 A6API 账号列表；无多账号配置时回退 `[None]`（单账号默认）。"""
    try:
        from .. import a6api_accounts as _accounts
        if not _accounts.has_multi_account_config():
            # 若 plugin-auth.json 存在多个启用且具控制台凭据的账号，也同步覆盖
            accts = _accounts.load_accounts()
        else:
            accts = _accounts.load_accounts()
        ids = [a.id for a in accts if a.enabled and a.has_console_auth]
        return ids if ids else [None]
    except Exception:  # noqa: BLE001
        return [None]


def _run_route_pin_cmd(args: list[str], *, timeout_s: int = 90) -> tuple[bool, str]:
    script = REPO_ROOT / "scripts" / "a6api_route_pin.py"
    if not script.is_file():
        return False, "route_pin_script_missing"
    try:
        proc = subprocess.run(
            [sys.executable, str(script), *args],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f"exec_error:{type(exc).__name__}"
    if proc.returncode == 0:
        return True, "ok"
    combined = f"{proc.stderr or ''}\n{proc.stdout or ''}"
    if "apply_busy" in combined:
        return False, "apply_busy"
    lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
    tail = lines[-1][:120] if lines else ""
    return False, f"exit_{proc.returncode}:{tail}" if tail else f"exit_{proc.returncode}"


def _refresh_model_charge_snapshot(
    model: str,
    *,
    root: Path,
    now: float,
    window_s: float = SYNC_OPT_CHARGE_WINDOW_S,
) -> tuple[bool, str]:
    """轻量刷新单模型近 2h 实结账单行并原子合并进 `charge_snapshot.json`（只读 GET，零付费探针）。

    使 `apply` 内的 `a6api_recent_perf` 立即看到刚发生的 60s 慢渠道 / 掉缓存渠道，无需等 15min 周期 `spend-watch`。
    """
    cs_path = root / "charge_snapshot.json"
    try:
        if cs_path.is_file() and 0 <= now - cs_path.stat().st_mtime < SYNC_OPT_CHARGE_FRESH_S:
            return False, "fresh_skip"
    except OSError:
        pass
    try:
        from .. import a6api_accounts as _accounts, a6api_scope as _scope
        from . import a6api_route_pin as rp
        accts = [a for a in _accounts.load_accounts() if a.enabled and a.has_console_auth]
        if not accts:
            return False, "no_console_auth"
        since_ts = int(max(0.0, now - window_s))
        fresh_rows: list[dict[str, Any]] = []
        for acct in accts:
            try:
                rows, _ = _scope.fetch_model_rows_many(
                    rp.DEFAULT_BASE,
                    acct.console_api_key,
                    acct.console_uid,
                    [model],
                    since_ts=since_ts,
                    console_token=acct.console_api_key,
                )
                if isinstance(rows, list):
                    fresh_rows.extend(r for r in rows if isinstance(r, dict))
            except Exception:  # noqa: BLE001 — 单账号拉取失败不阻断其它账号与主流程
                continue
        if not fresh_rows:
            return False, "no_rows"
        existing_doc: dict[str, Any] = {}
        try:
            loaded = json.loads(cs_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing_doc = loaded
        except (OSError, ValueError):
            existing_doc = {}
        stations = existing_doc.get("stations")
        if not isinstance(stations, dict):
            stations = {}
            existing_doc["stations"] = stations
        a6 = stations.get("a6api")
        if not isinstance(a6, dict):
            a6 = {"rows": []}
            stations["a6api"] = a6
        old_rows = a6.get("rows") if isinstance(a6.get("rows"), list) else []
        # 保留其它模型的历史行与本模型窗口外旧行；用最新拉到的本模型近 2h 行替换同窗口数据
        kept_rows: list[dict[str, Any]] = []
        for r in old_rows:
            if not isinstance(r, dict):
                continue
            r_model = _text(r.get("model_name") or r.get("model"))
            r_ts = _num(r.get("created_at"))
            if r_ts is not None and r_ts > 1e12:
                r_ts /= 1000.0
            if r_model == model and r_ts is not None and r_ts >= since_ts:
                continue
            kept_rows.append(r)
        a6["rows"] = kept_rows + fresh_rows
        a6["imported_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(now))
        existing_doc.setdefault("schema_version", 1)
        cs_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = cs_path.with_name(f".{cs_path.name}.tmp.{os.getpid()}")
        tmp.write_text(json.dumps(existing_doc, ensure_ascii=False), encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, cs_path)
        return True, f"merged:{len(fresh_rows)}"
    except Exception as exc:  # noqa: BLE001 — 刷新失败绝不阻断主优化链
        return False, f"error:{type(exc).__name__}"


def _sync_optimize_model(
    model: str,
    *,
    reason: str,
    root: Path,
    now: float,
    force_refresh: bool = False,
    rem_state: dict[str, float] | None = None,
    channels_path: Path | None = None,
) -> "dict[str, Any]":
    """单模型即时同步优化：按需单模型增量刷新快照 → 多账号串行 `apply --allow-create --models <m>`。

    防风暴：同模型 `SYNC_OPT_COOLDOWN_S`（默认 5 分钟）冷却；遇 `apply_busy` 不消耗满冷却。
    """
    model = (model or "").strip()
    if not model:
        return {"ok": False, "reason": "missing_model"}
    from .._compat import env_get

    if env_get("MAGPIE_A6_ROUTE_APPLY", "DOTAI_A6_ROUTE_APPLY") == "0":
        return {"ok": False, "model": model, "reason": "apply_disabled"}

    own_state = rem_state is None
    state = _read_remediation_state(root) if own_state else rem_state
    opt_key = f"sync_opt:{model}"
    cooldown_s = _sync_opt_cooldown_s()
    last_opt = state.get(opt_key, 0.0)
    try:
        from .. import peer_sync as _peer_sync
        last_opt = max(last_opt, _peer_sync.peer_remediation_stamp(opt_key, now=now))
    except Exception:  # noqa: BLE001
        pass
    if last_opt > 0 and 0 <= now - last_opt < cooldown_s:
        return {
            "ok": False,
            "model": model,
            "reason": "cooldown",
            "cooldown_remaining_s": int(round(cooldown_s - (now - last_opt))),
        }

    # Step 1：按需单模型增量刷新市场快照（~2-4s，增量合并绝不清空其它模型）
    refreshed = False
    refresh_reason = "fresh_skip"
    age_s = None if force_refresh else _model_snapshot_age_s(model, channels_path=channels_path, now=now)
    if force_refresh or age_s is None or age_s >= SYNC_OPT_REFRESH_STALE_S:
        ok_ref, ref_detail = _run_route_pin_cmd(["refresh-channels", "--models", model], timeout_s=75)
        refreshed = ok_ref
        refresh_reason = "refreshed" if ok_ref else f"refresh_failed:{ref_detail}"

    # Step 1.5：异常涉及慢速/掉缓存/涨价时，顺带轻量拉取该模型近 2h 实结行合并进 charge_snapshot.json，
    # 让接下来的 apply -> a6api_recent_perf 立刻看见刚劣化的渠道并自动剔除（无需等待 15min spend-watch）。
    charge_refreshed = False
    charge_refresh_reason = "skipped"
    if any(k in (reason or "") for k in ("slow", "cache", "price", "bypass")):
        charge_refreshed, charge_refresh_reason = _refresh_model_charge_snapshot(
            model, root=root, now=now,
        )

    # Step 2：对全部启用且具控制台凭据的账号串行执行单模型 apply（避免 _ApplyLock 冲突）
    accounts = _resolve_apply_accounts()
    account_results: dict[str, str] = {}
    any_ok = False
    all_busy = True
    for acct in accounts:
        cmd_args = ["apply", "--allow-create", "--models", model]
        if acct:
            cmd_args += ["--account", acct]
        ok_apply, detail = _run_route_pin_cmd(cmd_args, timeout_s=120)
        label = acct or "default"
        account_results[label] = "applied" if ok_apply else detail
        if ok_apply:
            any_ok = True
            all_busy = False
        elif detail != "apply_busy":
            all_busy = False

    if any_ok:
        state[opt_key] = now
        if own_state:
            _write_remediation_state(root, state, now=now)
        try:
            from .. import peer_sync as _peer_sync
            _peer_sync.publish_remediation_stamp(opt_key, stamp=now, now=now)
        except Exception:  # noqa: BLE001
            pass

    summary = ",".join(f"{k}={v}" for k, v in account_results.items())
    return {
        "ok": any_ok,
        "model": model,
        "trigger_reason": reason,
        "reason": "applied" if any_ok else (summary or "apply_failed"),
        "refreshed": refreshed,
        "refresh_reason": refresh_reason,
        "charge_refreshed": charge_refreshed,
        "charge_refresh_reason": charge_refresh_reason,
        "accounts": account_results,
    }


def _evict_channel_from_pool(model: str) -> tuple[bool, str]:
    """触发单模型刷新 + 多账号 `a6api_route_pin.py apply --allow-create` 立即替换异常渠道。"""
    ref_ok, _ = _run_route_pin_cmd(["refresh-channels", "--models", model], timeout_s=75)
    accounts = _resolve_apply_accounts()
    any_ok = False
    details: list[str] = []
    for acct in accounts:
        cmd_args = ["apply", "--allow-create", "--models", model]
        if acct:
            cmd_args += ["--account", acct]
        ok, msg = _run_route_pin_cmd(cmd_args, timeout_s=120)
        if ok:
            any_ok = True
        details.append(f"{acct or 'default'}:{'applied' if ok else msg}")
    if any_ok:
        suffix = "+refreshed" if ref_ok else ""
        return True, f"applied{suffix}" if len(accounts) == 1 else f"applied{suffix}({','.join(details)})"
    return False, ",".join(details) if details else "apply_failed"


def _host_tag() -> str:
    try:
        name = socket.gethostname().strip()
        return name.split(".")[0] if name else "gateway"
    except OSError:
        return "gateway"


def _notify_multi_channel(
    model: str,
    channel_counts: dict[int, int],
    total_errors: int,
    *,
    blacklisted_channels: list[int] | None = None,
    skipped_for_pool_width: list[int] | None = None,
    remaining_candidates: int | None = None,
    channel_ttl_s: dict[int, float] | None = None,
) -> bool:
    """多渠道同时报错时投递桌面提醒（若有达阈值渠道已按池宽保护临时移出池子，一并说明分级 TTL）。"""
    ordered = sorted(channel_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ch_summary = ", ".join(f"#{cid}×{cnt}" for cid, cnt in ordered[:5])
    if len(ordered) > 5:
        ch_summary += f" 等{len(ordered)}个渠道"
    if blacklisted_channels:
        ttl_map = channel_ttl_s or {}
        ev_str = ", ".join(
            f"#{cid}({max(1, int(round(float(ttl_map.get(cid, TEMP_BLACKLIST_TTL_TIERS_S[0])) / 60)))}m)"
            for cid in blacklisted_channels
        )
        title = "A6API 多渠道频繁报错（已风控移出）"
        extra = ""
        if skipped_for_pool_width:
            sk_str = ", ".join(f"#{cid}" for cid in skipped_for_pool_width)
            extra = f"；因池宽下限保留 {sk_str}"
        rem_str = f"，剩余可用候选 {remaining_candidates} 个" if remaining_candidates is not None else ""
        message = (
            f"{model} 近5分钟 {total_errors} 次报错（{ch_summary}），"
            f"已临时移出 {ev_str}（{rem_str.lstrip('，')}{extra}）"
        )
    else:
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
    blacklisted_channels: list[int] | None = None,
    skipped_for_pool_width: list[int] | None = None,
    remaining_candidates: int | None = None,
    ttl_s: float | None = None,
    channel_ttl_s: dict[int, float] | None = None,
) -> bool:
    """高频报错时投递 Telegram 提醒（单渠道/多渠道分级风控移出 或 多渠道透传待人工排查）。"""
    host = _host_tag()
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    if kind == "single_channel":
        cid = next(iter(channel_counts))
        eff_ttl = float(ttl_s) if ttl_s is not None else float(TEMP_BLACKLIST_TTL_TIERS_S[0])
        ttl_min = max(1, int(round(eff_ttl / 60)))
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
        if blacklisted_channels:
            ttl_map = channel_ttl_s or {}
            ev_str = ", ".join(
                f"#{cid}({max(1, int(round(float(ttl_map.get(cid, TEMP_BLACKLIST_TTL_TIERS_S[0])) / 60)))}m)"
                for cid in blacklisted_channels
            )
            rem_str = f"，剩余可用候选 {remaining_candidates} 个" if remaining_candidates is not None else ""
            skip_str = (
                f"\n池宽保护保留: {', '.join(f'#{cid}' for cid in skipped_for_pool_width)}"
                if skipped_for_pool_width
                else ""
            )
            message = (
                f"节点: {host}\n"
                f"近5分钟 {total_errors} 次报错涉及 {len(ordered)} 个渠道（{ch_summary}）\n"
                f"已风控临时移出 {ev_str}（换池: {evict_reason or 'skipped'}{rem_str}）"
                f"{skip_str}"
            )
        else:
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


def _is_missing_creds_error(attribution: "dict[str, Any]") -> bool:
    if attribution.get("state") != "error":
        return False
    reason = str(attribution.get("reason") or "")
    return "缺凭据" in reason or "A6API_CONSOLE" in reason


def _evaluate_burst_remediation(
    alert: "dict[str, Any]",
    attribution: "dict[str, Any]",
    classification: str,
    *,
    root: Path,
    now: float,
    unavailable_path: Path | None = None,
    channels_path: Path | None = None,
    investigator: str = "relay_alert",
) -> "dict[str, Any] | None":
    """旁路异常归因与即时同步优化：
    - 渠道下线/池空（单次命中）→ 立即单模型刷新 + 多账号同步优化；
    - 单渠道报错/慢速/掉缓存/涨价突发（≥2 次）→ 临时拉黑该渠道 + 立即同步优化；
    - 多渠道突发（≥2 次）→ 单渠道累计 ≥3 次报错时，在守住剩余可用池宽下限（≥2）的前提下临时移出池子并立即换池；
      未达熔断门槛或触及池宽下限则仅触发同步优化补入健康渠道并照常提醒。
    """
    model = _text(alert.get("model")) or ""
    if _text(alert.get("station")) != "a6api" or not model:
        return None
    if classification in BURST_SKIP_CLASSIFICATIONS:
        return None
    if investigator == "relay_alert" and _is_missing_creds_error(attribution):
        return {
            "action": "deferred_to_drain",
            "model": model,
            "reason": "missing_console_credentials",
        }

    rem_state = _read_remediation_state(root)

    # 分支 0：硬下线 / 订阅池无活跃候选 → 宽度=2 零冗余场景，单次命中立即触发同步优化
    if _is_offline_or_pool_empty_alert(alert, classification):
        bad_cid = (
            _valid_channel_id(attribution.get("channel_id"))
            if attribution.get("state") == "attributed"
            else None
        )
        blacklisted = False
        applied_ttl_s: float = float(TEMP_BLACKLIST_TTL_TIERS_S[0])
        applied_tier: int = 0
        if bad_cid is not None:
            can_bl, _bl_guard = _can_safely_blacklist_channel(
                model, bad_cid, channels_path=channels_path, unavailable_path=unavailable_path, now=now,
            )
            if can_bl:
                try:
                    from .. import a6api_pool_ops_channel_health as _ch_health
                    applied_ttl_s, applied_tier = _ch_health.record_tiered_unavailable_channel(
                        model, bad_cid, tiers=TEMP_BLACKLIST_TTL_TIERS_S,
                        strike_window_s=TEMP_BLACKLIST_STRIKE_WINDOW_S,
                        path=unavailable_path, now=now,
                        reason="channel_offline", errors=1,
                    )
                    blacklisted = True
                except Exception:  # noqa: BLE001
                    blacklisted = False
        sync_res = _sync_optimize_model(
            model,
            reason="channel_offline_or_pool_empty",
            root=root,
            now=now,
            force_refresh=True,
            rem_state=rem_state,
            channels_path=channels_path,
        )
        _write_remediation_state(root, rem_state, now=now)
        return {
            "action": "offline_sync_optimized",
            "model": model,
            "channel_id": bad_cid,
            "blacklisted": blacklisted,
            "ttl_s": int(applied_ttl_s) if blacklisted else 0,
            "blacklist_tier": applied_tier,
            "sync_optimize": sync_res,
        }

    if not _is_burst_eligible_alert(alert, classification):
        return None

    alert_reason = _text(alert.get("reason")) or ""
    is_perf_anomaly = alert_reason in ANOMALY_REASONS
    all_rids, known = _collect_burst_samples(alert, attribution, root=root, now=now)
    # 统计 5 分钟窗口内同模型合格告警条数（覆盖无 request_id 的传输层 502/599/流中断）
    window_alert_count = 1
    for row in route_alerts.read_jsonl(route_alerts.alerts_path(root)):
        if _text(row.get("station")) != "a6api" or _text(row.get("model")) != model:
            continue
        if _text(row.get("alert_id")) == _text(alert.get("alert_id")):
            continue
        if not _is_burst_eligible_alert(row):
            continue
        ts = route_alerts.alert_ts(row)
        if ts is not None and 0 <= now - ts <= BURST_WINDOW_S:
            window_alert_count += 1

    min_hits = 1 if is_perf_anomaly else BURST_MIN_ERRORS
    if len(all_rids) < min_hits and window_alert_count < min_hits:
        return None

    multi_attempts: dict[str, list[int]] = {}
    cur_rid_multi = _text(alert.get("request_id"))
    if cur_rid_multi and attribution.get("state") == "attributed":
        raw_cur_attempts = attribution.get("attempted_channel_ids")
        if isinstance(raw_cur_attempts, list):
            clean_cur = [c for c in (_valid_channel_id(x) for x in raw_cur_attempts) if c is not None]
            if len(clean_cur) > 1:
                multi_attempts[cur_rid_multi] = clean_cur

    unresolved = [rid for rid in all_rids if rid not in known and rid not in multi_attempts]
    if unresolved:
        found, err = _resolve_batch(unresolved)
        for rid, info in found.items():
            if not isinstance(info, dict):
                continue
            cid = _valid_channel_id(info.get("channel_id"))
            if cid is not None:
                known[rid] = cid
                continue
            raw_atts = info.get("attempted_channel_ids")
            if isinstance(raw_atts, list):
                clean_atts = [c for c in (_valid_channel_id(x) for x in raw_atts) if c is not None]
                if len(clean_atts) == 1:
                    known[rid] = clean_atts[0]
                elif len(clean_atts) > 1:
                    multi_attempts[rid] = clean_atts
        if err and not known and not multi_attempts and not is_perf_anomaly and window_alert_count < BURST_MIN_ERRORS:
            return {"action": "observe_only", "reason": f"resolve_error:{err}", "total_requests": len(all_rids)}

    resolved_in_window: dict[str, int] = {rid: known[rid] for rid in all_rids if rid in known}
    channel_counts: dict[int, int] = {}
    for cid in resolved_in_window.values():
        channel_counts[cid] = channel_counts.get(cid, 0) + 1
    for rid in all_rids:
        if rid in resolved_in_window:
            continue
        for cid in multi_attempts.get(rid) or ():
            channel_counts[cid] = channel_counts.get(cid, 0) + 1
    total_attributed = sum(channel_counts.values())

    # 即使日志尚未归因到具体 channel_id（如传输超时/无 request_id/慢速/掉缓存），
    # 只要达到突发门槛就立刻执行一轮单模型同步优化，不干等归因。
    if total_attributed < BURST_MIN_ERRORS:
        sync_reason = alert_reason if is_perf_anomaly else "unattributed_error_burst"
        sync_res = _sync_optimize_model(
            model,
            reason=sync_reason,
            root=root,
            now=now,
            force_refresh=True,
            rem_state=rem_state,
            channels_path=channels_path,
        )
        _write_remediation_state(root, rem_state, now=now)
        return {
            "action": "anomaly_sync_optimized" if is_perf_anomaly else "unattributed_burst_sync_optimized",
            "model": model,
            "reason": sync_reason,
            "total_requests": len(all_rids),
            "window_alerts": window_alert_count,
            "attributed": total_attributed,
            "channels": {str(k): v for k, v in sorted(channel_counts.items())},
            "resolved_channels": resolved_in_window,
            "sync_optimize": sync_res,
        }

    # 分支 1：仅唯一 1 个渠道异常 → 检查他机去重与剩余池宽护栏（≥2）后临时拉黑并立刻单模型刷新 + 多账号同步优化
    if len(channel_counts) == 1:
        bad_cid = next(iter(channel_counts))
        from .. import a6api_pool_ops_channel_health as _ch_health

        local_unavail = _ch_health.load_unavailable_channels(
            model, path=unavailable_path, now=now, include_peer=False,
        )
        all_unavail = _ch_health.load_unavailable_channels(
            model, path=unavailable_path, now=now, include_peer=(unavailable_path is None),
        )
        eligible_ids = _eligible_snapshot_channel_ids(
            model, channels_path=channels_path, include_peer_measured=(unavailable_path is None), now=now,
        )
        # 生产路径（unavailable_path is None）或显式指定 channels_path 时强制空快照 fail-closed；
        # 仅保留无快照隔离单测（unavailable_path!=None 且 channels_path=None，不触碰生产/peer 分片）兼容
        require_snapshot = (channels_path is not None) or (unavailable_path is None)
        if not eligible_ids and require_snapshot:
            sync_res = _sync_optimize_model(
                model,
                reason=alert_reason or "single_channel_snapshot_unavailable",
                root=root,
                now=now,
                force_refresh=True,
                rem_state=rem_state,
                channels_path=channels_path,
            )
            if sync_res.get("ok"):
                _write_remediation_state(root, rem_state, now=now)
            return {
                "action": "single_channel_pool_width_guarded",
                "model": model,
                "channel_id": bad_cid,
                "error_count": total_attributed,
                "blacklisted": False,
                "remaining_candidates": 0,
                "pool_width_guard_reason": "snapshot_unavailable",
                "sync_optimize": sync_res,
                "resolved_channels": resolved_in_window,
            }
        peer_already_blocked = False
        if eligible_ids:
            if unavailable_path is not None:
                effective_deny = set(local_unavail)
                soft_excl = set()
            else:
                local_soft = _local_soft_excluded_ids(model, now=now)
                effective_deny = _ch_health.channel_deny_channels(
                    model, now=now, eligible_ids=eligible_ids, extra_excluded=local_soft,
                )
                soft_excl = local_soft | _guarded_peer_soft_excluded_ids(
                    model, eligible_ids=eligible_ids, already_excluded=effective_deny | local_soft, now=now,
                )
            # 已被本机池宽护栏采纳或已被软排除覆盖的对端拉黑均视作已生效（杜绝未采纳绕过护栏与重叠回声续命）
            already_denied = effective_deny | soft_excl
            peer_already_blocked = bad_cid in ((all_unavail - local_unavail) & already_denied)
            remaining = set(eligible_ids) - already_denied
            if not peer_already_blocked and bad_cid not in local_unavail and (
                (bad_cid in remaining and len(remaining) - 1 < MULTI_CHANNEL_MIN_REMAINING_WIDTH)
                or (bad_cid not in remaining and len(remaining) < MULTI_CHANNEL_MIN_REMAINING_WIDTH)
            ):
                sync_res = _sync_optimize_model(
                    model,
                    reason=alert_reason or "single_channel_pool_width_guarded",
                    root=root,
                    now=now,
                    force_refresh=True,
                    rem_state=rem_state,
                    channels_path=channels_path,
                )
                if sync_res.get("ok"):
                    _write_remediation_state(root, rem_state, now=now)
                return {
                    "action": "single_channel_pool_width_guarded",
                    "model": model,
                    "channel_id": bad_cid,
                    "error_count": total_attributed,
                    "blacklisted": False,
                    "remaining_candidates": len(remaining),
                    "pool_width_guard_reason": "min_pool_width_reached",
                    "sync_optimize": sync_res,
                    "resolved_channels": resolved_in_window,
                }

        blacklisted = False
        applied_ttl_s: float = float(TEMP_BLACKLIST_TTL_TIERS_S[0])
        applied_tier: int = 0
        if not peer_already_blocked:
            try:
                applied_ttl_s, applied_tier = _ch_health.record_tiered_unavailable_channel(
                    model, bad_cid, tiers=TEMP_BLACKLIST_TTL_TIERS_S,
                    strike_window_s=TEMP_BLACKLIST_STRIKE_WINDOW_S,
                    path=unavailable_path, now=now,
                    reason=alert_reason or "single_channel_burst", errors=total_attributed,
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
        if unavailable_path is None:
            try:
                from .. import peer_sync as _peer_sync
                last_evict = max(last_evict, _peer_sync.peer_remediation_stamp(evict_key, now=now))
            except Exception:  # noqa: BLE001
                pass
        evicted = False
        evict_reason = "skipped"
        state_dirty = False
        from .._compat import env_get

        if env_get("MAGPIE_A6_ROUTE_APPLY", "DOTAI_A6_ROUTE_APPLY") == "0":
            evict_reason = "apply_disabled"
        elif last_evict > 0 and 0 <= now - last_evict < EVICT_COOLDOWN_S:
            evict_reason = "cooldown"
        else:
            evicted, evict_reason = _evict_channel_from_pool(model)
            if evicted:
                rem_state[evict_key] = now
                rem_state[f"sync_opt:{model}"] = now
                state_dirty = True
                if unavailable_path is None:
                    try:
                        from .. import peer_sync as _peer_sync
                        _peer_sync.publish_remediation_stamps(
                            {evict_key: now, f"sync_opt:{model}": now}, now=now,
                        )
                    except Exception:  # noqa: BLE001
                        pass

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
                ttl_s=applied_ttl_s,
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
            "ttl_s": int(applied_ttl_s),
            "blacklist_tier": applied_tier,
            "blacklisted": blacklisted,
            "evicted": evicted,
            "evict_reason": evict_reason,
            "telegram_notified": tg_notified,
            "telegram_reason": tg_reason,
            "resolved_channels": resolved_in_window,
        }

    # 分支 2：多个渠道同时异常 → 单渠道达熔断门槛（≥3 次）且满足剩余池宽下限（≥2）时分级递进风控移出并立即换池；
    # 其余情况保留非破坏性同步优化并照常提醒用户
    state_dirty = False
    circuit_plan = _select_multi_channel_circuit_evictions(
        model,
        channel_counts,
        channels_path=channels_path,
        unavailable_path=unavailable_path,
        now=now,
    )
    to_blacklist: list[int] = list(circuit_plan["to_blacklist"])
    already_blacklisted: list[int] = list(circuit_plan["already_blacklisted"])
    peer_already_blacklisted: list[int] = list(circuit_plan.get("peer_already_blacklisted") or [])
    skipped_for_width: list[int] = list(circuit_plan["skipped_for_pool_width"])
    remaining_candidates = circuit_plan["remaining_candidates"]
    guard_reason = circuit_plan["guard_reason"]

    blacklisted_channels: list[int] = []
    refreshed_channels: list[int] = []
    channel_ttl_s: dict[int, float] = {}
    channel_tiers: dict[int, int] = {}
    if to_blacklist or already_blacklisted:
        from .. import a6api_pool_ops_channel_health as _ch_health

        for cid in to_blacklist:
            try:
                c_ttl, c_tier = _ch_health.record_tiered_unavailable_channel(
                    model, cid, tiers=TEMP_BLACKLIST_TTL_TIERS_S,
                    strike_window_s=TEMP_BLACKLIST_STRIKE_WINDOW_S,
                    path=unavailable_path, now=now,
                    reason="multi_channel_circuit", errors=int(channel_counts.get(cid, 0)),
                )
                blacklisted_channels.append(cid)
                channel_ttl_s[cid] = c_ttl
                channel_tiers[cid] = c_tier
            except Exception as exc:  # noqa: BLE001 — 单条写入失败不阻断其余渠道，但显式记录
                print(
                    f"[route-alert] WARN 写入临时黑名单失败 ({model}/#{cid}): {type(exc).__name__}: {exc}",
                    file=sys.stderr,
                )
                continue
        for cid in already_blacklisted:
            try:
                c_ttl, c_tier = _ch_health.record_tiered_unavailable_channel(
                    model, cid, tiers=TEMP_BLACKLIST_TTL_TIERS_S,
                    strike_window_s=TEMP_BLACKLIST_STRIKE_WINDOW_S,
                    path=unavailable_path, now=now,
                    reason="multi_channel_circuit", errors=int(channel_counts.get(cid, 0)),
                )
                refreshed_channels.append(cid)
                channel_ttl_s[cid] = c_ttl
                channel_tiers[cid] = c_tier
            except Exception as exc:  # noqa: BLE001 — 单条刷新失败不阻断其余渠道，但显式记录
                print(
                    f"[route-alert] WARN 刷新临时黑名单失败 ({model}/#{cid}): {type(exc).__name__}: {exc}",
                    file=sys.stderr,
                )
                continue

    active_quarantined = blacklisted_channels + refreshed_channels
    evicted = False
    evict_reason = "skipped"
    sync_res: dict[str, Any] | None = None
    if active_quarantined:
        from .._compat import env_get

        due_cids = []
        for cid in active_quarantined:
            ev_key = f"evict:{model}:{cid}"
            last_ev = rem_state.get(ev_key, 0.0)
            if unavailable_path is None:
                try:
                    from .. import peer_sync as _peer_sync
                    last_ev = max(last_ev, _peer_sync.peer_remediation_stamp(ev_key, now=now))
                except Exception:  # noqa: BLE001
                    pass
            if not (last_ev > 0 and 0 <= now - last_ev < EVICT_COOLDOWN_S):
                due_cids.append(cid)
        if env_get("MAGPIE_A6_ROUTE_APPLY", "DOTAI_A6_ROUTE_APPLY") == "0":
            evict_reason = "apply_disabled"
        elif not due_cids:
            evict_reason = "cooldown"
        else:
            evicted, evict_reason = _evict_channel_from_pool(model)
            if evicted:
                for cid in due_cids:
                    rem_state[f"evict:{model}:{cid}"] = now
                rem_state[f"sync_opt:{model}"] = now
                state_dirty = True
                if unavailable_path is None:
                    try:
                        from .. import peer_sync as _peer_sync
                        batch = {f"evict:{model}:{cid}": now for cid in due_cids}
                        batch[f"sync_opt:{model}"] = now
                        _peer_sync.publish_remediation_stamps(batch, now=now)
                    except Exception:  # noqa: BLE001
                        pass
    else:
        sync_res = _sync_optimize_model(
            model,
            reason=alert_reason if is_perf_anomaly else "multi_channel_error_burst",
            root=root,
            now=now,
            force_refresh=True,
            rem_state=rem_state,
            channels_path=channels_path,
        )
        if sync_res.get("ok"):
            state_dirty = True

    notify_key = f"notify:{model}"
    last_notify = rem_state.get(notify_key, 0.0)
    mac_notified = False
    notify_reason = "cooldown"
    if not (last_notify > 0 and 0 <= now - last_notify < MULTI_CHANNEL_NOTIFY_COOLDOWN_S):
        mac_notified = _notify_multi_channel(
            model,
            channel_counts,
            total_attributed,
            blacklisted_channels=blacklisted_channels or None,
            skipped_for_pool_width=skipped_for_width or None,
            remaining_candidates=remaining_candidates,
            channel_ttl_s=channel_ttl_s or None,
        )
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
            evict_reason=evict_reason if active_quarantined else "",
            blacklisted_channels=blacklisted_channels or None,
            skipped_for_pool_width=skipped_for_width or None,
            remaining_candidates=remaining_candidates,
            channel_ttl_s=channel_ttl_s or None,
        )
        if tg_notified:
            tg_reason = "sent"
            rem_state[tg_key] = now
            state_dirty = True
        else:
            tg_reason = "delivery_failed"

    if state_dirty:
        _write_remediation_state(root, rem_state, now=now)

    if active_quarantined:
        max_ttl = max(channel_ttl_s.values()) if channel_ttl_s else float(TEMP_BLACKLIST_TTL_TIERS_S[0])
        return {
            "action": "multi_channel_circuit_evicted",
            "model": model,
            "channels": {str(k): v for k, v in sorted(channel_counts.items())},
            "error_count": total_attributed,
            "ttl_s": int(max_ttl),
            "channel_ttl_s": {str(k): int(v) for k, v in sorted(channel_ttl_s.items())},
            "channel_tiers": {str(k): int(v) for k, v in sorted(channel_tiers.items())},
            "blacklisted_channels": blacklisted_channels,
            "already_blacklisted_channels": refreshed_channels,
            "skipped_for_pool_width": skipped_for_width,
            "remaining_candidates": remaining_candidates,
            "pool_width_guard_reason": guard_reason,
            "evicted": evicted,
            "evict_reason": evict_reason,
            "notified": mac_notified or tg_notified,
            "mac_notified": mac_notified,
            "notify_reason": notify_reason,
            "telegram_notified": tg_notified,
            "telegram_reason": tg_reason,
            "resolved_channels": resolved_in_window,
        }

    result: dict[str, Any] = {
        "action": "multi_channel_sync_optimized" if (sync_res and sync_res.get("ok")) else "multi_channel_passthrough",
        "model": model,
        "channels": {str(k): v for k, v in sorted(channel_counts.items())},
        "error_count": total_attributed,
        "sync_optimize": sync_res,
        "notified": mac_notified or tg_notified,
        "mac_notified": mac_notified,
        "notify_reason": notify_reason,
        "telegram_notified": tg_notified,
        "telegram_reason": tg_reason,
        "resolved_channels": resolved_in_window,
    }
    if skipped_for_width or guard_reason is not None:
        result["skipped_for_pool_width"] = skipped_for_width
        result["remaining_candidates"] = remaining_candidates
        result["pool_width_guard_reason"] = guard_reason
    if peer_already_blacklisted:
        result["peer_already_blacklisted"] = peer_already_blacklisted
    return result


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


def _find_alert(path: Path, alert_id: str | None) -> "dict[str, Any] | None":
    rows = route_alerts.read_jsonl(path)
    if alert_id is None:
        return rows[-1] if rows else None
    for row in reversed(rows):
        if row.get("alert_id") == alert_id:
            return row
    return None


def _num(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    f = float(value)
    return f if math.isfinite(f) else None


def _tail_jsonl(path: Path, *, max_bytes: int = USAGE_TAIL_MAX_BYTES) -> list[dict[str, Any]]:
    """有界读取 JSONL 尾部（默认 4 MiB，丢弃首条截断残行，坏行静默跳过）。"""
    try:
        size = path.stat().st_size
    except OSError:
        return []
    if size <= 0:
        return []
    try:
        with path.open("rb") as handle:
            truncated = size > max_bytes
            if truncated:
                handle.seek(size - max_bytes)
            raw = handle.read()
    except OSError:
        return []
    if truncated:
        nl = raw.find(b"\n")
        if nl < 0:
            return []
        raw = raw[nl + 1:]
    out: list[dict[str, Any]] = []
    for line in raw.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except ValueError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _other_dict(row: dict[str, Any]) -> dict[str, Any]:
    raw = row.get("other")
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return raw if isinstance(raw, dict) else {}


def _snapshot_model_baselines(
    channels_rows: list[dict[str, Any]],
) -> tuple[dict[tuple[str, int], float], dict[str, float], set[str]]:
    """从 `a6api.channels.json` 提取：
    - `listed_input[(model, cid)]`: 渠道快照标价 `input_price_micros`
    - `anchor_p25[model]`: 模型有效成本 p25 锚（USD/Mp）
    - `cached_models`: 快照中存在缓存能力的模型集合
    """
    listed_input: dict[tuple[str, int], float] = {}
    eff_costs_by_model: dict[str, list[float]] = defaultdict(list)
    cached_models: set[str] = set()
    for row in channels_rows:
        model = _text(row.get("model_name"))
        if not model:
            continue
        cid = _valid_channel_id(row.get("channel_id") or row.get("id"))
        inp = _num(row.get("input_price_micros"))
        if cid is not None and inp is not None and inp > 0:
            prev = listed_input.get((model, cid))
            if prev is None or inp < prev:
                listed_input[(model, cid)] = inp
        hit = _num(row.get("cache_hit_rate"))
        if hit is not None and hit > 1.0:
            hit = hit / 100.0
        if (hit is not None and hit >= 0.25) or (_num(row.get("cache_read_price_micros")) or 0) > 0:
            cached_models.add(model)
        if inp is not None and inp > 0:
            cache_read = _num(row.get("cache_read_price_micros"))
            eff_hit = min(max(hit or 0.0, 0.0), 0.95)
            if cache_read is not None and cache_read >= 0 and eff_hit > 0:
                eff_micros = inp * (1.0 - eff_hit) + cache_read * eff_hit
            else:
                eff_micros = inp * (1.0 - eff_hit * 0.7)
            eff_costs_by_model[model].append(eff_micros / 1_000_000.0)
    anchor_p25: dict[str, float] = {}
    for model, vals in eff_costs_by_model.items():
        if not vals:
            continue
        vals.sort()
        idx = min(len(vals) - 1, max(0, int(len(vals) * 0.25)))
        anchor_p25[model] = vals[idx]
    return listed_input, anchor_p25, cached_models


def scan_passive_anomalies(
    *,
    root: Path,
    now: float,
    usage_jsonl: Path | None = None,
    charge_snapshot: Path | None = None,
    channels_path: Path | None = None,
    verdicts_path: Path | None = None,
) -> list[dict[str, Any]]:
    """纯本地旁路 4 维异常扫描（零网络、零付费探针）：
    1. 掉缓存（`cache-alerts.jsonl` + `usage.jsonl` 近 10min 大 prompt 命中率 <30%）；
    2. 速度慢（`usage.jsonl` 近 10min 中位 TTFT ≥20s 或中位有效吞吐 <12 tps）；
    3. 涨价（`charge_snapshot.json` 渠道实结标价 ≥1.45× 快照价 / 模型实结 $/Mp ≥2.2× p25 锚 / `verdicts.json` 新近超收裁决）。
    """
    anomalies: list[dict[str, Any]] = []
    channels_rows = _load_channels_snapshot(channels_path)
    listed_input, anchor_p25, cached_models = _snapshot_model_baselines(channels_rows)

    # 1. cache_breaker 告警账本（cache-alerts.jsonl）
    for row in route_alerts.read_jsonl(route_alerts.cache_alerts_path(root)):
        provider = (_text(row.get("provider")) or "").lower()
        if provider != "a6api":
            continue
        kind = _text(row.get("kind")) or ""
        if kind not in ("incident_opened", "incident_reclosed"):
            continue
        ts = route_alerts.alert_ts(row)
        if ts is None or now - ts > PASSIVE_SCAN_WINDOW_S or ts - now > 60:
            continue
        model = _text(row.get("model"))
        if model:
            anomalies.append({
                "kind": "cache_drop",
                "source": "cache_breaker",
                "model": model,
                "detail": f"{kind}:{row.get('reason') or ''}",
            })

    # 2. 本地 usage.jsonl 尾部扫描（速度慢 + 掉缓存）
    if usage_jsonl is None:
        try:
            from .. import a6api_scope
            usage_path = a6api_scope.default_magpie_usage_jsonl()
        except Exception:  # noqa: BLE001
            usage_path = Path.home() / ".config" / "magpie" / "usage.jsonl"
    else:
        usage_path = Path(usage_jsonl)

    try:
        from .. import a6api_scope as _scope
        parse_ts = _scope._parse_usage_ts
        extract_model = _scope._extract_a6api_model
    except Exception:  # noqa: BLE001
        parse_ts = None
        extract_model = None

    if parse_ts is not None and extract_model is not None and usage_path.is_file():
        ttft_by_model: dict[str, list[float]] = defaultdict(list)
        tps_by_model: dict[str, list[float]] = defaultdict(list)
        cache_stats: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])  # [cache_read, prompt_total, count, any_cache_field]
        for row in _tail_jsonl(usage_path):
            ts = parse_ts(row)
            if ts is None or now - ts > PASSIVE_SCAN_WINDOW_S or ts - now > 60:
                continue
            model = extract_model(row)
            if not model:
                continue
            status = _status_of(row)
            if status is not None and (status < 200 or status >= 300):
                continue
            in_tok = _num(row.get("in")) or 0.0
            cr_raw = _num(row.get("cache_read"))
            cw_tok = _num(row.get("cache_write")) or 0.0
            cr_tok = cr_raw if (cr_raw is not None and cr_raw >= 0) else 0.0
            prompt_total = in_tok + cr_tok + cw_tok
            ms = _num(row.get("ms"))
            ttft = _num(row.get("ttft_ms"))
            first_reasoning = _num(row.get("first_reasoning_ms"))
            # 真实首字时间优先取 min(ttft_ms, first_reasoning_ms)；
            # 若 ttft_ms 几乎等于整请求耗时 ms（≥85% 且 >15s），属 relay a6apiStageSse 暂存工具调用/思考帧直至收尾，不是上游首字慢。
            eff_ttft: float | None = None
            if first_reasoning is not None and first_reasoning > 0:
                eff_ttft = min(ttft, first_reasoning) if (ttft is not None and ttft > 0) else first_reasoning
            elif ttft is not None and ttft > 0:
                eff_ttft = ttft
            staged_buffered = (
                ttft is not None
                and ms is not None
                and ms > 15_000
                and ttft >= ms * SLOW_STAGED_TTFT_RATIO
            )
            if eff_ttft is not None and not staged_buffered:
                ttft_by_model[model].append(eff_ttft)
            out_tok = _num(row.get("out"))
            # 超大上下文（>120k）或暂存缓冲轮的端到端 ms 含长预填充/思考时间，不误判为低 TPS；
            # 常规上下文用扣除首字后的生成耗时（或整耗时）评估真实流式吞吐。
            if (
                not staged_buffered
                and prompt_total <= SLOW_TPS_MAX_PROMPT_TOKENS
                and out_tok is not None
                and out_tok >= SLOW_MIN_OUT_TOKENS
                and ms is not None
                and ms > 0
            ):
                gen_ms = (ms - eff_ttft) if (eff_ttft is not None and ms - eff_ttft >= 1000) else ms
                tps_by_model[model].append(out_tok / (gen_ms / 1000.0))
            if prompt_total >= CACHE_DROP_MIN_PROMPT:
                st = cache_stats[model]
                st[0] += cr_tok
                st[1] += prompt_total
                st[2] += 1.0
                if cr_raw is not None:
                    st[3] = 1.0

        for model in sorted(set(ttft_by_model) | set(tps_by_model)):
            ttfts = ttft_by_model.get(model) or []
            tpss = tps_by_model.get(model) or []
            med_ttft = statistics.median(ttfts) if len(ttfts) >= SLOW_MIN_SAMPLES else None
            med_tps = statistics.median(tpss) if len(tpss) >= SLOW_MIN_SAMPLES else None
            if (med_ttft is not None and med_ttft >= SLOW_TTFT_THRESHOLD_MS) or (
                med_tps is not None and med_tps < SLOW_TPS_THRESHOLD
            ):
                anomalies.append({
                    "kind": "slow_speed",
                    "source": "usage_jsonl",
                    "model": model,
                    "median_ttft_ms": round(med_ttft, 1) if med_ttft is not None else None,
                    "median_tps": round(med_tps, 2) if med_tps is not None else None,
                    "samples": max(len(ttfts), len(tpss)),
                })

        for model, st in sorted(cache_stats.items()):
            cr_sum, prompt_sum, cnt, any_field = st
            if cnt < CACHE_DROP_MIN_SAMPLES or prompt_sum <= 0:
                continue
            if not any_field and model not in cached_models:
                continue
            hit_rate = cr_sum / prompt_sum
            if hit_rate < CACHE_DROP_MAX_HIT:
                anomalies.append({
                    "kind": "cache_drop",
                    "source": "usage_jsonl",
                    "model": model,
                    "hit_rate": round(hit_rate, 4),
                    "samples": int(cnt),
                })

    # 3. 账单实结涨价检测（charge_snapshot.json）
    cs_path = Path(charge_snapshot) if charge_snapshot is not None else (root / "charge_snapshot.json")
    if cs_path.is_file():
        try:
            snap = json.loads(cs_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            snap = None
        stations = snap.get("stations") if isinstance(snap, dict) else None
        a6 = stations.get("a6api") if isinstance(stations, dict) else None
        rows = a6.get("rows") if isinstance(a6, dict) else None
        if isinstance(rows, list):
            billed_by_ch: dict[tuple[str, int], list[float]] = defaultdict(list)
            billed_latest_ts: dict[tuple[str, int], float] = {}
            eff_by_model: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])  # [quota, prompt, count]
            cs_frt_by_model: dict[str, list[float]] = defaultdict(list)
            cs_tps_by_model: dict[str, list[float]] = defaultdict(list)
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if row.get("type") not in (2, "2", None):
                    continue
                ts = _num(row.get("created_at"))
                if ts is None:
                    continue
                if ts > 1e12:
                    ts /= 1000.0
                if now - ts > PRICE_SPIKE_WINDOW_S or ts - now > 60:
                    continue
                model = _text(row.get("model_name") or row.get("model"))
                if not model:
                    continue
                other = _other_dict(row)
                cid = _valid_channel_id(
                    row.get("channel") or row.get("channel_id")
                    or other.get("actual_channel_id") or other.get("channel_id")
                )
                billed_inp = _num(other.get("marketplace_price_input_micros"))
                if cid is not None and billed_inp is not None and billed_inp > 0:
                    billed_by_ch[(model, cid)].append(billed_inp)
                    if ts > billed_latest_ts.get((model, cid), 0.0):
                        billed_latest_ts[(model, cid)] = ts
                quota = _num(row.get("quota"))
                ptok = _num(row.get("prompt_tokens"))
                if quota is not None and quota > 0 and ptok is not None and ptok >= 10_000:
                    agg = eff_by_model[model]
                    agg[0] += quota
                    agg[1] += ptok
                    agg[2] += 1.0
                # 权威上游首字与吞吐（不受 relay SSE 暂存缓冲影响）
                frt_val = _num(other.get("frt")) or _num(other.get("upstream_header_ms"))
                if frt_val is not None and frt_val > 0:
                    cs_frt_by_model[model].append(frt_val)
                comp_tok = _num(row.get("completion_tokens"))
                use_s = _num(row.get("use_time"))
                if comp_tok is not None and comp_tok >= SLOW_MIN_OUT_TOKENS and use_s is not None and use_s > 0:
                    cs_tps_by_model[model].append(comp_tok / use_s)

            for model in sorted(set(cs_frt_by_model) | set(cs_tps_by_model)):
                frts = cs_frt_by_model.get(model) or []
                tpss = cs_tps_by_model.get(model) or []
                med_frt = statistics.median(frts) if len(frts) >= SLOW_CHARGE_MIN_SAMPLES else None
                med_tps = statistics.median(tpss) if len(tpss) >= SLOW_CHARGE_MIN_SAMPLES else None
                if (med_frt is not None and med_frt >= SLOW_TTFT_THRESHOLD_MS) or (
                    med_tps is not None and med_tps < SLOW_TPS_THRESHOLD
                ):
                    anomalies.append({
                        "kind": "slow_speed",
                        "source": "charge_snapshot",
                        "model": model,
                        "median_ttft_ms": round(med_frt, 1) if med_frt is not None else None,
                        "median_tps": round(med_tps, 2) if med_tps is not None else None,
                        "samples": max(len(frts), len(tpss)),
                    })

            for (model, cid), prices in sorted(billed_by_ch.items()):
                if len(prices) < PRICE_SPIKE_LISTED_MIN_ROWS:
                    continue
                snap_price = listed_input.get((model, cid))
                if not snap_price or snap_price <= 0:
                    continue
                med_billed = statistics.median(prices)
                ratio = med_billed / snap_price
                if ratio >= PRICE_SPIKE_LISTED_RATIO:
                    anomalies.append({
                        "kind": "price_spike",
                        "source": "charge_snapshot_listed",
                        "model": model,
                        "channel_id": cid,
                        "ratio": round(ratio, 2),
                        "billed_micros": round(med_billed, 1),
                        "snapshot_micros": round(snap_price, 1),
                        "samples": len(prices),
                        "latest_ts": round(billed_latest_ts.get((model, cid), 0.0), 3),
                        "blacklist": ratio >= PRICE_SPIKE_LISTED_BLACKLIST_RATIO,
                    })

            for model, agg in sorted(eff_by_model.items()):
                q_sum, p_sum, cnt = agg
                if cnt < PRICE_SPIKE_EFFECTIVE_MIN_ROWS or p_sum <= 0:
                    continue
                anchor = anchor_p25.get(model)
                if not anchor or anchor <= 0:
                    continue
                real_usd_per_mp = (q_sum / QUOTA_PER_USD_CHARGE) / (p_sum / 1_000_000.0)
                ratio = real_usd_per_mp / anchor
                if ratio >= PRICE_SPIKE_EFFECTIVE_RATIO and real_usd_per_mp >= PRICE_SPIKE_EFFECTIVE_FLOOR_USD_MP:
                    anomalies.append({
                        "kind": "price_spike",
                        "source": "charge_snapshot_effective",
                        "model": model,
                        "real_usd_per_mp": round(real_usd_per_mp, 5),
                        "anchor_p25": round(anchor, 5),
                        "ratio": round(ratio, 2),
                        "samples": int(cnt),
                    })

    # 4. billing-guard 新近超收/钓鱼裁决（verdicts.json）
    v_path = Path(verdicts_path) if verdicts_path is not None else (root / "verdicts.json")
    if v_path.is_file():
        try:
            vdoc = json.loads(v_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            vdoc = None
        ch_map = vdoc.get("channels") if isinstance(vdoc, dict) else None
        if isinstance(ch_map, dict):
            for key, entry in ch_map.items():
                if not isinstance(entry, dict):
                    continue
                ts = route_alerts._ts(entry.get("updated_at") or entry.get("ts") or entry.get("first_seen_at"))
                if ts is None or now - ts > PRICE_SPIKE_WINDOW_S or ts - now > 60:
                    continue
                reason_blob = " ".join(
                    str(entry.get(k) or "") for k in ("reason", "verdict", "kind", "status")
                ).lower()
                if not any(tok in reason_blob for tok in ("overcharge", "price_spike", "bait", "price_ratio", "markup")):
                    continue
                model = _text(entry.get("model") or entry.get("model_name"))
                cid = _valid_channel_id(entry.get("channel_id"))
                if not model and isinstance(key, str) and ":" in key:
                    parts = key.split(":")
                    if len(parts) >= 2 and parts[0].lower() == "a6api":
                        model = _text(parts[1])
                if model:
                    anomalies.append({
                        "kind": "price_spike",
                        "source": "billing_verdict",
                        "model": model,
                        "channel_id": cid,
                        "detail": reason_blob[:120],
                    })

    return anomalies


def _append_investigation_row(root: Path, row: "dict[str, Any]") -> None:
    path = route_alerts.investigations_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    _bound_jsonl_file(path)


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
