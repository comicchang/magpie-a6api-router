"""Alert attribution, classification, and burst remediation state machine for ``a6api_route_alert``."""
from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any

from .. import route_alerts
from ._route_alert_ops import (
    ALERT_MIN_BLACKLIST_TTL_S,
    ANOMALY_REASONS,
    ATTRIBUTE_DELAY_S,
    BALANCE_EXHAUSTED_USD,
    BURST_ELIGIBLE_REASONS,
    BURST_ELIGIBLE_STATUS,
    BURST_MIN_ERRORS,
    BURST_SKIP_CLASSIFICATIONS,
    BURST_WINDOW_S,
    EVICT_COOLDOWN_S,
    MULTI_CHANNEL_MIN_REMAINING_WIDTH,
    MULTI_CHANNEL_NOTIFY_COOLDOWN_S,
    OFFLINE_SIGNATURES,
    STATUS_BALANCE,
    TEMP_BLACKLIST_STRIKE_WINDOW_S,
    TEMP_BLACKLIST_TTL_TIERS_S,
    _can_safely_blacklist_channel,
    _eligible_snapshot_channel_ids,
    _evict_channel_from_pool,
    _facade_attr,
    _guarded_peer_soft_excluded_ids,
    _local_soft_excluded_ids,
    _notify_multi_channel,
    _notify_telegram_burst,
    _route_alert_tg_verbose,
    _read_remediation_state,
    _select_multi_channel_circuit_evictions,
    _status_of,
    _sync_optimize_model,
    _text,
    _valid_channel_id,
    _write_remediation_state,
)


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
    resolve_fn = _facade_attr("_resolve_batch", _resolve_batch)
    deadline = time.time() + max(0.0, wait_s)
    last_error: str | None = None
    while True:
        found, err = resolve_fn([request_id])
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

    read_state = _facade_attr("_read_remediation_state", _read_remediation_state)
    write_state = _facade_attr("_write_remediation_state", _write_remediation_state)
    can_bl_fn = _facade_attr("_can_safely_blacklist_channel", _can_safely_blacklist_channel)
    sync_opt_fn = _facade_attr("_sync_optimize_model", _sync_optimize_model)
    collect_fn = _facade_attr("_collect_burst_samples", _collect_burst_samples)
    resolve_fn = _facade_attr("_resolve_batch", _resolve_batch)
    eligible_fn = _facade_attr("_eligible_snapshot_channel_ids", _eligible_snapshot_channel_ids)
    local_soft_fn = _facade_attr("_local_soft_excluded_ids", _local_soft_excluded_ids)
    peer_soft_fn = _facade_attr("_guarded_peer_soft_excluded_ids", _guarded_peer_soft_excluded_ids)
    evict_fn = _facade_attr("_evict_channel_from_pool", _evict_channel_from_pool)
    select_multi_fn = _facade_attr("_select_multi_channel_circuit_evictions", _select_multi_channel_circuit_evictions)
    notify_mac_fn = _facade_attr("_notify_multi_channel", _notify_multi_channel)
    notify_tg_fn = _facade_attr("_notify_telegram_burst", _notify_telegram_burst)

    rem_state = read_state(root)

    # 分支 0：硬下线 / 订阅池无活跃候选 / 固定商家冷却中 → 单供应商精简池零冗余场景，
    # 单次命中立即临时封禁故障渠道（只要快照仍有 ≥1 条健康替代即放行，不卡 min_width=2）+ 秒级紧急换池。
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
            can_bl, _bl_guard = can_bl_fn(
                model, bad_cid, channels_path=channels_path, unavailable_path=unavailable_path, now=now,
            )
            if not can_bl and _bl_guard == "min_pool_width_reached":
                # 确认是硬下线/池空时，只要移出后仍保留 ≥1 条可用候选即允许立即临时拉黑换路（5 分钟档自动恢复）
                elig_now = eligible_fn(
                    model, channels_path=channels_path, include_peer_measured=(unavailable_path is None), now=now,
                )
                if len(set(elig_now) - {bad_cid}) >= 1:
                    can_bl = True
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
        sync_res = sync_opt_fn(
            model,
            reason="channel_offline_or_pool_empty",
            root=root,
            now=now,
            force_refresh=True,
            rem_state=rem_state,
            channels_path=channels_path,
        )
        write_state(root, rem_state, now=now)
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
    all_rids, known = collect_fn(alert, attribution, root=root, now=now)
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
        found, err = resolve_fn(unresolved)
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
        sync_res = sync_opt_fn(
            model,
            reason=sync_reason,
            root=root,
            now=now,
            force_refresh=True,
            rem_state=rem_state,
            channels_path=channels_path,
        )
        write_state(root, rem_state, now=now)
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
        eligible_ids = eligible_fn(
            model, channels_path=channels_path, include_peer_measured=(unavailable_path is None), now=now,
        )
        # 生产路径（unavailable_path is None）或显式指定 channels_path 时强制空快照 fail-closed；
        # 仅保留无快照隔离单测（unavailable_path!=None 且 channels_path=None，不触碰生产/peer 分片）兼容
        require_snapshot = (channels_path is not None) or (unavailable_path is None)
        if not eligible_ids and require_snapshot:
            sync_res = sync_opt_fn(
                model,
                reason=alert_reason or "single_channel_snapshot_unavailable",
                root=root,
                now=now,
                force_refresh=True,
                rem_state=rem_state,
                channels_path=channels_path,
            )
            if sync_res.get("ok"):
                write_state(root, rem_state, now=now)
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
                local_soft = local_soft_fn(model, now=now)
                effective_deny = _ch_health.channel_deny_channels(
                    model, now=now, eligible_ids=eligible_ids, extra_excluded=local_soft,
                )
                soft_excl = local_soft | peer_soft_fn(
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
                sync_res = sync_opt_fn(
                    model,
                    reason=alert_reason or "single_channel_pool_width_guarded",
                    root=root,
                    now=now,
                    force_refresh=True,
                    rem_state=rem_state,
                    channels_path=channels_path,
                )
                if sync_res.get("ok"):
                    write_state(root, rem_state, now=now)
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
            evicted, evict_reason = evict_fn(model)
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
        tg_notified = False
        # 单渠道自动拉黑换池属于系统自愈 debug 日志，默认仅落盘不推 Telegram；
        # 仅显式开启 MAGPIE_A6_ROUTE_ALERT_TG_VERBOSE=1 且拉黑达 ≥30m 时才推送。
        if not _facade_attr("_route_alert_tg_verbose", _route_alert_tg_verbose)():
            tg_reason = "debug_log_only"
        elif not blacklisted or applied_ttl_s < ALERT_MIN_BLACKLIST_TTL_S:
            tg_reason = "below_alert_ttl"
        else:
            last_tg = rem_state.get(tg_key, 0.0)
            if unavailable_path is None:
                try:
                    from .. import peer_sync as _peer_sync
                    last_tg = max(
                        last_tg,
                        _peer_sync.peer_notify_stamp(
                            tg_key, now=now, max_age_s=MULTI_CHANNEL_NOTIFY_COOLDOWN_S,
                        ),
                    )
                except Exception:  # noqa: BLE001
                    pass
            tg_reason = "cooldown"
            if not (last_tg > 0 and 0 <= now - last_tg < MULTI_CHANNEL_NOTIFY_COOLDOWN_S):
                tg_notified = notify_tg_fn(
                    kind="single_channel",
                    model=model,
                    total_errors=total_attributed,
                    channel_counts=channel_counts,
                    evict_reason=evict_reason,
                    ttl_s=applied_ttl_s,
                    alert_reason=alert_reason,
                )
                if tg_notified:
                    tg_reason = "sent"
                    rem_state[tg_key] = now
                    state_dirty = True
                    if unavailable_path is None:
                        try:
                            from .. import peer_sync as _peer_sync
                            _peer_sync.publish_notify_stamp(tg_key, stamp=now, now=now)
                        except Exception:  # noqa: BLE001
                            pass
                else:
                    tg_reason = "delivery_failed"
        if state_dirty:
            write_state(root, rem_state, now=now)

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
    circuit_plan = select_multi_fn(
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
            evicted, evict_reason = evict_fn(model)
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
        sync_res = sync_opt_fn(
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
        mac_notified = notify_mac_fn(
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
    # 多渠道自动风控移出换池属于系统自愈 debug 日志，默认仅落盘不推 Telegram；
    # 仅显式开启 MAGPIE_A6_ROUTE_ALERT_TG_VERBOSE=1 且有渠道新进 ≥30m 拉黑时才推送。
    alertable_30m = [
        cid for cid in blacklisted_channels
        if float(channel_ttl_s.get(cid, 0.0)) >= ALERT_MIN_BLACKLIST_TTL_S
    ]
    tg_notified = False
    if not _facade_attr("_route_alert_tg_verbose", _route_alert_tg_verbose)():
        tg_reason = "debug_log_only"
    elif not alertable_30m:
        tg_reason = "below_alert_ttl"
    else:
        last_tg = rem_state.get(tg_key, 0.0)
        if unavailable_path is None:
            try:
                from .. import peer_sync as _peer_sync
                last_tg = max(
                    last_tg,
                    _peer_sync.peer_notify_stamp(
                        tg_key, now=now, max_age_s=MULTI_CHANNEL_NOTIFY_COOLDOWN_S,
                    ),
                )
            except Exception:  # noqa: BLE001
                pass
        tg_reason = "cooldown"
        if not (last_tg > 0 and 0 <= now - last_tg < MULTI_CHANNEL_NOTIFY_COOLDOWN_S):
            tg_notified = notify_tg_fn(
                kind="multi_channel",
                model=model,
                total_errors=total_attributed,
                channel_counts=channel_counts,
                evict_reason=evict_reason if active_quarantined else "",
                blacklisted_channels=alertable_30m,
                skipped_for_pool_width=skipped_for_width or None,
                remaining_candidates=remaining_candidates,
                channel_ttl_s=channel_ttl_s or None,
                alert_reason=alert_reason,
            )
            if tg_notified:
                tg_reason = "sent"
                rem_state[tg_key] = now
                state_dirty = True
                if unavailable_path is None:
                    try:
                        from .. import peer_sync as _peer_sync
                        _peer_sync.publish_notify_stamp(tg_key, stamp=now, now=now)
                    except Exception:  # noqa: BLE001
                        pass
            else:
                tg_reason = "delivery_failed"

    if state_dirty:
        write_state(root, rem_state, now=now)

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
