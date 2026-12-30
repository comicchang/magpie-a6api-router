#!/usr/bin/env python3
"""跨站（A6API vs 9key）只读缓存加权比价 + 单写主节点 9key 洁净池自愈 + 低余额告警 CLI。

设计边界（极简、单真源、fail-closed）：
- Magpie `groups` 顺序唯一真源为 `profiles/magpie/providers.json` + `setup.py`（本工具绝不旁路改写 `providers.json`）；
- 默认只读实时比价并落盘快照 `cross-station-rank.json`；
- `--sync-9key-pools` 仅对 9key 站内池执行最小幂等自愈（受 `MAGPIE_A6_ROUTE_APPLY` 全局急停、`A6API_POOL_WRITER_HOST` 单写主节点与显式 `NINEKEY_TOKEN_ID` 绑定保护）。
"""
from __future__ import annotations

import argparse
import datetime
import json
import math
import os
import socket
import tempfile
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Mapping

from .. import a6api_http, a8key_adapter, billing_adapter, billing_events, cross_station_ranker, find_optional_repo_root
from .._compat import env_get, resolve_cache_path

DEFAULT_PROVIDERS_REL = Path("profiles/magpie/providers.json")
STATE_FILENAME = "cross-station-rank.json"
ALERT_STATE_FILENAME = "9key-low-balance-alert.json"
LOW_BALANCE_ALERT_COOLDOWN_S = 12 * 3600
BALANCE_SNAPSHOT_TTL_S = 2 * 3600


def _http_get_json(url: str, timeout: float = 20.0) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": a6api_http.UA},
    )
    with a6api_http.open_url(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def fetch_a6api_fx(base: str) -> tuple[float, bool]:
    """返回 `(fx_cny_per_usd, verified)`；仅采信显式成功响应中的 `payment_fx_rate_cny_per_usd`。"""
    try:
        payload = _http_get_json(f"{base.rstrip('/')}/api/status")
        if not isinstance(payload, dict) or payload.get("success") is False:
            return cross_station_ranker.DEFAULT_FX_CNY_PER_USD, False
        data = payload.get("data") or {}
        raw = data.get("payment_fx_rate_cny_per_usd") if isinstance(data, dict) else None
        if raw is not None and not isinstance(raw, bool):
            val = float(raw)
            if math.isfinite(val) and val > 0:
                return val, True
    except Exception:  # noqa: BLE001
        pass
    return cross_station_ranker.DEFAULT_FX_CNY_PER_USD, False


def fetch_a6api_public_rows(
    base: str,
    model: str,
    now_ts: float,
    *,
    page_size: int = 100,
    max_pages: int | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """分页拉取 A6API 公共市场渠道并归一化缺省计价字段，返回 `(rows, truncated)`。"""
    q = urllib.parse.quote(model, safe="")
    target_lower = model.strip().lower()
    out: list[dict[str, Any]] = []
    seen_cids: set[tuple[int, object]] = set()
    seen_raw = 0
    truncated = False
    page = 1
    while True:
        url = (
            f"{base.rstrip('/')}/api/marketplace/public/channels/search"
            f"?page={page}&page_size={page_size}&sort=price_asc&model={q}&include_user_disabled=false"
        )
        payload = _http_get_json(url)
        if not isinstance(payload, dict) or payload.get("success") is False:
            raise ValueError(f"A6API public search 业务失败: model={model}")
        data = payload.get("data") or {}
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise ValueError(f"A6API public search 响应 items 非列表: model={model}")
        total = data.get("total") if isinstance(data, dict) else None
        has_total = isinstance(total, int) and not isinstance(total, bool) and total >= 0
        if not items:
            if has_total and seen_raw < total:
                truncated = True
            break
        page_new = 0
        seen_raw += len(items)
        for item in items:
            if not isinstance(item, dict):
                raise ValueError(f"A6API public search 含非对象元素: {type(item).__name__}")
            raw_m = str(item.get("model_name") or "").strip()
            if not raw_m or raw_m.lower() != target_lower:
                continue
            cid = item.get("channel_id")
            if isinstance(cid, int) and not isinstance(cid, bool):
                k = (cid, item.get("listing_id"))
                if k in seen_cids:
                    continue
                seen_cids.add(k)
            page_new += 1
            row = dict(item)
            row["model_name"] = model
            row.setdefault("observed_at", now_ts)
            row.setdefault("pricing_currency", "USD")
            row.setdefault("pricing_unit", "per_1m_tokens")
            row.setdefault("charge_type", "per_token")
            out.append(row)
        if has_total and seen_raw >= total:
            break
        if not has_total and len(items) < page_size:
            break
        if page_new == 0 and seen_raw >= (total if has_total else 0):
            break
        if max_pages is not None and page >= max(1, int(max_pages)):
            truncated = True
            break
        page += 1
    return out, truncated


def _load_fresh_station_balance(station_id: str, now_ts: float) -> tuple[float | None, bool]:
    """从 billing-guard `balance_snapshot.json` 读取新鲜站级余额（≤2h TTL）。"""
    try:
        snap_path = billing_events.state_dir() / billing_events.BALANCE_SNAPSHOT_FILENAME
        if not snap_path.is_file():
            return None, False
        doc = json.loads(snap_path.read_text(encoding="utf-8"))
        stations = doc.get("stations") if isinstance(doc, dict) else None
        entry = stations.get(station_id) if isinstance(stations, dict) else None
        if not isinstance(entry, dict):
            return None, False
        raw_usd = entry.get("balance_usd")
        if isinstance(raw_usd, bool) or not isinstance(raw_usd, (int, float)):
            return None, False
        usd_f = float(raw_usd)
        if not math.isfinite(usd_f):
            return None, False
        imported_at = entry.get("imported_at")
        if not isinstance(imported_at, str) or not imported_at.strip():
            return None, False
        dt = datetime.datetime.fromisoformat(imported_at.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        age = now_ts - dt.timestamp()
        if age < -300 or age > BALANCE_SNAPSHOT_TTL_S:
            return None, False
        return usd_f, True
    except Exception:  # noqa: BLE001
        return None, False


def _state_path(override: str | None = None) -> Path:
    return Path(override).expanduser() if override else resolve_cache_path("a6api-router", STATE_FILENAME)


def _load_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except (OSError, ValueError):
        return {}


def _atomic_write_json(path: Path, payload: Mapping[str, Any], *, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _resolve_providers_path(explicit: str | None) -> Path | None:
    if explicit:
        return Path(explicit).expanduser()
    repo = find_optional_repo_root()
    if repo is not None:
        cand = repo / DEFAULT_PROVIDERS_REL
        if cand.is_file():
            return cand
    return None


def _is_global_write_enabled() -> tuple[bool, str]:
    if str(env_get("MAGPIE_A6_ROUTE_APPLY", "DOTAI_A6_ROUTE_APPLY") or "1").strip().lower() in ("0", "false", "no", "off"):
        return False, "MAGPIE_A6_ROUTE_APPLY=0"
    return True, "enabled"


def _is_pool_writer_host() -> tuple[bool, str]:
    """单写主节点门控（fail-closed）：FQDN 须精确匹配完整主机名，仅配置短名时才匹配本机短名。"""
    ok_global, reason_global = _is_global_write_enabled()
    if not ok_global:
        return False, reason_global
    want = (os.environ.get("A6API_POOL_WRITER_HOST") or "").strip().lower()
    if not want:
        return False, "writer_host_unset"
    local_full = socket.gethostname().strip().lower()
    local_short = local_full.split(".", 1)[0]
    if not local_full or not local_short:
        return False, "local_hostname_empty"
    if "." in want:
        if want.startswith(".") or not want.split(".", 1)[0]:
            return False, f"invalid_writer_host({want})"
        if local_full == want:
            return True, f"writer_host={local_full}"
        return False, f"non_writer_host({local_full}!={want})"
    if local_short == want:
        return True, f"writer_host={local_short}"
    return False, f"non_writer_host({local_short}!={want})"


def _maybe_notify_low_balance(
    balance_usd: float | None,
    *,
    threshold_usd: float,
    now_ts: float,
    prev_state: Mapping[str, Any],
    warnings: list[str],
) -> tuple[bool, int]:
    """9key 低余额一次性 Telegram 告警（12h 冷却，余额恢复后清零冷却，支持 TELEGRAM_RELAY_PROXY）。"""
    prev_alert_ts = int(prev_state.get("low_balance_alert_at") or 0)
    if balance_usd is None:
        return False, prev_alert_ts
    if balance_usd >= threshold_usd:
        return False, 0
    if prev_alert_ts and (now_ts - prev_alert_ts) < LOW_BALANCE_ALERT_COOLDOWN_S:
        return False, prev_alert_ts
    relay_url = (os.environ.get("TELEGRAM_RELAY_URL") or "").strip().rstrip("/")
    if not relay_url:
        return False, prev_alert_ts
    payload: dict[str, Any] = {
        "text": (
            f"[9key] 低余额提醒：当前余额 ${balance_usd:.2f} < 阈值 ${threshold_usd:.2f}，"
            "耗尽后付费路由将自动回落备选站。"
        ),
    }
    chat_id = (os.environ.get("TELEGRAM_RELAY_CHAT_ID") or "").strip()
    if chat_id:
        payload["chat_id"] = chat_id
    thread_id_raw = (os.environ.get("TELEGRAM_RELAY_THREAD_ID") or "").strip()
    if thread_id_raw.isascii() and thread_id_raw.isdigit() and int(thread_id_raw) > 0:
        payload["thread_id"] = thread_id_raw
    endpoint = relay_url if relay_url.endswith("/v1/send") else f"{relay_url}/v1/send"
    try:
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json", "User-Agent": a6api_http.UA},
            method="POST",
        )
        proxy_url = (os.environ.get("TELEGRAM_RELAY_PROXY") or "").strip()
        ctx = (
            urllib.request.build_opener(urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url})).open(req, timeout=10)
            if proxy_url
            else urllib.request.urlopen(req, timeout=10)
        )
        with ctx as resp:
            raw = resp.read().decode("utf-8", "replace")
            if 200 <= int(resp.status) < 300:
                try:
                    body = json.loads(raw)
                except ValueError:
                    warnings.append(f"low_balance_alert_non_json: {raw[:120]!r}")
                    return False, prev_alert_ts
                if isinstance(body, dict) and body.get("ok") is True:
                    return True, int(now_ts)
                warnings.append(f"low_balance_alert_rejected: {raw[:120]}")
                return False, prev_alert_ts
            warnings.append(f"low_balance_alert_http_{resp.status}")
    except Exception as exc:  # noqa: BLE001
        warnings.append(f"low_balance_alert_failed: {exc}")
    return False, prev_alert_ts


def _station_query_model(group: Mapping[str, Any], station_id: str) -> str:
    gid = str(group.get("id") or "").strip()
    prefix = f"{station_id.lower()}/"
    for ref in group.get("members") or []:
        s = str(ref or "").strip()
        if s.lower().startswith(prefix):
            return s.split("/", 1)[1]
    return gid


def _group_has_station(group: Mapping[str, Any], station_id: str) -> bool:
    prefix = f"{station_id.lower()}/"
    return any(str(ref or "").strip().lower().startswith(prefix) for ref in (group.get("members") or []))


def _ensure_safe_switches(
    writer: a8key_adapter.A8KeyPoolWriter,
    model: str,
    live_view: Mapping[str, Any],
    *,
    want_fb: str,
    allow_tighten: bool,
    errors: list[str],
) -> bool:
    """将池开关收敛至 `(price_asc, auto_pool=False, ratio=0, fallback_mode=want_fb)`，遇 CAS 冲突重读一次保底开 smart。"""
    sw = live_view.get("switches") or {}
    min_r = a8key_adapter._parse_float(sw.get("min_ratio"))
    max_r = a8key_adapter._parse_float(sw.get("max_ratio"))
    need_write = (
        sw.get("auto_pool_enabled") is not False
        or sw.get("fallback_mode") != want_fb
        or sw.get("sort_strategy") != "price_asc"
        or sw.get("ratio_currency") != "USD"
        or (min_r is None or abs(min_r) > 1e-9)
        or (max_r is None or abs(max_r) > 1e-9)
        or sw.get("min_cache_hit_rate_bps") is not None
    )
    if not allow_tighten and sw.get("fallback_mode") in ("smart", "all"):
        return True
    if not need_write:
        return True

    cfg = {
        "sort_strategy": "price_asc",
        "auto_pool_enabled": False,
        "ratio_currency": "USD",
        "min_ratio": 0,
        "max_ratio": 0,
        "min_cache_hit_rate_bps": None,
        "fallback_mode": want_fb,
    }
    try:
        rb = writer.write_config(
            model,
            switches=cfg,
            expected_config_version=live_view["config_version"],
            require_min_effective_channels=2 if want_fb == "none" else None,
        )
        if not rb.ok:
            errors.append(f"config: {rb.error}")
            return False
        return True
    except billing_adapter.ConfigVersionConflict as exc:
        errors.append(f"config_version_conflict: {exc}")
        try:
            fresh = writer.read_pool(model)
            if (fresh.get("switches") or {}).get("fallback_mode") == "none":
                rb_retry = writer.write_config(
                    model,
                    switches={**cfg, "fallback_mode": "smart"},
                    expected_config_version=fresh["config_version"],
                )
                if not rb_retry.ok:
                    errors.append(f"conflict_safety_fallback_failed: {rb_retry.error}")
        except Exception as retry_exc:  # noqa: BLE001
            errors.append(f"conflict_safety_fallback_failed: {retry_exc}")
        return False


def _member_pair(member: Mapping[str, Any]) -> tuple[int, int | None]:
    cid = int(member["channel_id"])
    lid = member.get("listing_id")
    lid_i = int(lid) if (isinstance(lid, int) and not isinstance(lid, bool)) else None
    return cid, lid_i


def sync_9key_pool(
    writer: a8key_adapter.A8KeyPoolWriter,
    *,
    model: str,
    target_ids: list[int],
    target_listings: Mapping[int, int],
    market_error: str | None,
    market_truncated: bool,
) -> dict[str, Any]:
    """极简幂等 fail-closed 9key 站内池同步：按 `(channel_id, listing_id)` 精确对齐、每删前复核幸存、distinct>=2 才关兜底、TOCTOU 重开 smart。"""
    res: dict[str, Any] = {
        "model": model,
        "before": [],
        "offline": [],
        "target": list(target_ids),
        "added": [],
        "removed": [],
        "ok": True,
        "errors": [],
    }
    if market_error:
        res["ok"] = False
        res["errors"].append(f"market_fetch_error: {market_error}")
        return res
    if market_truncated:
        res["ok"] = False
        res["errors"].append("market_truncated: refuse pool mutation")
        return res

    try:
        live = writer.read_pool(model)
    except Exception as exc:  # noqa: BLE001
        res["ok"] = False
        res["errors"].append(f"initial_read_pool: {exc}")
        return res

    live_members = list(live.get("members") or [])
    cur_ids = sorted({int(m["channel_id"]) for m in live_members})
    cur_pairs = {_member_pair(m) for m in live_members}
    healthy_cids = {int(m["channel_id"]) for m in live_members if m.get("route_effective", False)}
    offline_ids = {int(m["channel_id"]) for m in live_members} - healthy_cids
    res["before"] = cur_ids
    res["offline"] = sorted(offline_ids)

    desired_pairs: list[tuple[int, int]] = []
    for cid in target_ids:
        if cid in offline_ids:
            continue
        lid = target_listings.get(cid)
        if lid is None:
            res["ok"] = False
            res["errors"].append(f"missing listing_id for #{cid}")
            continue
        pair = (int(cid), int(lid))
        if pair not in desired_pairs:
            desired_pairs.append(pair)

    desired_cids = [cid for cid, _ in desired_pairs]
    skip_mutations = (not desired_pairs) or (not res["ok"])
    if not desired_pairs:
        res["ok"] = False
        res["errors"].append("no_healthy_target: keeping existing pool and ensuring smart fallback")
        desired_cids = list(cur_ids)
    res["target"] = desired_cids

    if not skip_mutations:
        for cid, lid in desired_pairs:
            if (cid, lid) in cur_pairs:
                continue
            rb = writer.add_member(model, cid, listing_id=lid)
            if not rb.ok:
                res["ok"] = False
                res["errors"].append(f"add #{cid}(lid={lid}): {rb.error}")
            else:
                res["added"].append(cid)

        if res["ok"]:
            desired_pair_set = set(desired_pairs)
            min_req = 2 if len({c for c, _ in desired_pairs}) >= 2 else 1
            try:
                live_mid = writer.read_pool(model)
            except Exception as exc:  # noqa: BLE001
                res["ok"] = False
                res["errors"].append(f"mid_read_pool: {exc}")
                live_mid = None
            if live_mid is not None:
                to_remove = [
                    _member_pair(m)
                    for m in (live_mid.get("members") or [])
                    if not (_member_pair(m) in desired_pair_set and bool(m.get("route_effective", False)))
                ]
                # 单目标渠道收缩保护：若删除后仅剩 <2 条渠道且当前 fallback_mode=="none"，必须先打开 "smart" 再删备援；
                # 切开失败则跳过全部删除，绝不留下单点无兜底窗口。
                if to_remove and min_req < 2 and (live_mid.get("switches") or {}).get("fallback_mode") == "none":
                    if not _ensure_safe_switches(
                        writer, model, live_mid, want_fb="smart", allow_tighten=False, errors=res["errors"]
                    ):
                        res["ok"] = False
                        to_remove = []
                for rem_cid, rem_lid in to_remove:
                    # 必须携带显式合法 listing_id，绝不传 None 让适配器按 channel_id 误删健康新挂牌；
                    # 幸存健康目标与 fallback_mode 由 remove_member 在紧邻 DELETE 的同一次读回中原子复核。
                    if rem_lid is None:
                        res["ok"] = False
                        res["errors"].append(f"refuse_remove #{rem_cid}: missing explicit listing_id")
                        break
                    rb = writer.remove_member(
                        model,
                        rem_cid,
                        listing_id=rem_lid,
                        require_surviving_pairs=desired_pair_set,
                        require_min_surviving=min_req,
                    )
                    if rb.ok:
                        res["removed"].append(rem_cid)
                    else:
                        res["ok"] = False
                        res["errors"].append(f"remove #{rem_cid}(lid={rem_lid}): {rb.error}")
                        break

    tightened_to_none = False
    try:
        live_after = writer.read_pool(model)
        eff_distinct = {
            int(m["channel_id"])
            for m in (live_after.get("members") or [])
            if m.get("route_effective", False)
            and (skip_mutations or _member_pair(m) in set(desired_pairs))
        }
        want_fb = "none" if (res["ok"] and len(eff_distinct) >= 2) else "smart"
        tightened_to_none = want_fb == "none"
        if not _ensure_safe_switches(
            writer, model, live_after, want_fb=want_fb, allow_tighten=res["ok"], errors=res["errors"]
        ):
            res["ok"] = False

        live_final = writer.read_pool(model)
        final_members = list(live_final.get("members") or [])
        final_sw = live_final.get("switches") or {}
        desired_pair_set_final = set(desired_pairs)
        after_eff_distinct = sorted({
            int(m["channel_id"]) for m in final_members
            if m.get("route_effective", False)
            and (skip_mutations or _member_pair(m) in desired_pair_set_final)
        })
        after_all_pairs = {_member_pair(m) for m in final_members}
        after_eff_pairs = {_member_pair(m) for m in final_members if m.get("route_effective", False)}
        final_fb = final_sw.get("fallback_mode")

        # TOCTOU 防护：若写后终态有效目标 distinct 渠道数掉至 <2 且仍处于 fallback_mode="none"，立即补开 "smart" 并复读。
        if len(after_eff_distinct) < 2 and final_fb == "none":
            res["ok"] = False
            res["errors"].append(f"toctou_reopen_smart: after_effective={after_eff_distinct}")
            _ensure_safe_switches(
                writer, model, live_final, want_fb="smart", allow_tighten=False, errors=res["errors"]
            )
            live_final = writer.read_pool(model)
            final_members = list(live_final.get("members") or [])
            final_sw = live_final.get("switches") or {}
            after_eff_distinct = sorted({
                int(m["channel_id"]) for m in final_members
                if m.get("route_effective", False)
                and (skip_mutations or _member_pair(m) in desired_pair_set_final)
            })
            after_all_pairs = {_member_pair(m) for m in final_members}
            after_eff_pairs = {_member_pair(m) for m in final_members if m.get("route_effective", False)}
            final_fb = final_sw.get("fallback_mode")
            if len(after_eff_distinct) < 2 and final_fb == "none":
                res["safety_uncertain"] = True
                res["errors"].append("CRITICAL:toctou_reopen_smart_unconfirmed")

        res["after"] = sorted({int(m["channel_id"]) for m in final_members})
        res["after_effective"] = after_eff_distinct
        res["fallback_mode"] = final_fb
        # 终态全量验收：成员对集合须与目标完全一致、全部目标可路由，且全部 7 项受管开关须符合预期。
        if res["ok"] and not skip_mutations:
            if after_all_pairs != desired_pair_set_final or after_eff_pairs != desired_pair_set_final:
                res["ok"] = False
                res["errors"].append(
                    f"final_readback_member_drift: all={sorted(after_all_pairs)} eff={sorted(after_eff_pairs)} want={sorted(desired_pair_set_final)}"
                )
            f_min_r = a8key_adapter._parse_float(final_sw.get("min_ratio"))
            f_max_r = a8key_adapter._parse_float(final_sw.get("max_ratio"))
            sw_drift: list[str] = []
            if final_sw.get("sort_strategy") != "price_asc":
                sw_drift.append(f"sort_strategy={final_sw.get('sort_strategy')!r}")
            if final_sw.get("auto_pool_enabled") is not False:
                sw_drift.append(f"auto_pool_enabled={final_sw.get('auto_pool_enabled')!r}")
            if final_sw.get("ratio_currency") != "USD":
                sw_drift.append(f"ratio_currency={final_sw.get('ratio_currency')!r}")
            if f_min_r is None or abs(f_min_r) > 1e-9:
                sw_drift.append(f"min_ratio={final_sw.get('min_ratio')!r}")
            if f_max_r is None or abs(f_max_r) > 1e-9:
                sw_drift.append(f"max_ratio={final_sw.get('max_ratio')!r}")
            if final_sw.get("min_cache_hit_rate_bps") is not None:
                sw_drift.append(f"min_cache_hit_rate_bps={final_sw.get('min_cache_hit_rate_bps')!r}")
            if final_fb != want_fb:
                sw_drift.append(f"fallback_mode={final_fb!r}!={want_fb!r}")
            if sw_drift:
                res["ok"] = False
                res["errors"].append(f"final_readback_switch_drift: {', '.join(sw_drift)}")
    except Exception as exc:  # noqa: BLE001
        res["ok"] = False
        res["errors"].append(f"readback: {exc}")
        if tightened_to_none:
            recovered = False
            try:
                recovery = writer.read_pool(model)
                fb_rec = (recovery.get("switches") or {}).get("fallback_mode")
                if fb_rec in ("smart", "all"):
                    recovered = True
                elif fb_rec == "none":
                    recovered = _ensure_safe_switches(
                        writer, model, recovery, want_fb="smart", allow_tighten=False, errors=res["errors"]
                    )
            except Exception as rec_exc:  # noqa: BLE001
                res["errors"].append(f"readback_recovery_failed: {rec_exc}")
            if not recovered:
                res["safety_uncertain"] = True
                res["errors"].append("CRITICAL:fallback_none_recovery_unconfirmed")

    return res


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="跨站（A6API vs 9key）只读缓存加权比价与单写主节点 9key 洁净池自愈"
    )
    parser.add_argument("--providers", help="providers.json 路径（默认自动定位仓库 profiles/magpie/providers.json）")
    parser.add_argument("--models", help="逗号分隔的模型列表（不传则读取 providers.json 的全部 groups）")
    parser.add_argument("--a6api-base", default=a6api_http.default_base_url())
    parser.add_argument("--a8key-base", default=a8key_adapter.default_a8key_base_url())
    parser.add_argument("--hysteresis", type=float, default=cross_station_ranker.DEFAULT_HYSTERESIS_PCT)
    parser.add_argument("--state-file", help="只读比价快照落盘路径")
    parser.add_argument("--sync-9key-pools", action="store_true", help="同步/自愈 9key 站内洁净池（先加后删 + 读回断言）")
    parser.add_argument("--writer-only", action="store_true", help="仅在 A6API_POOL_WRITER_HOST 且 MAGPIE_A6_ROUTE_APPLY!=0 时执行 9key 写面与告警")
    parser.add_argument("--low-balance-usd", type=float, default=cross_station_ranker.DEFAULT_LOW_BALANCE_ALERT_USD, help="9key 低余额告警阈值（USD，默认 0.50）")
    parser.add_argument("--json", action="store_true", dest="as_json", help="输出 JSON")
    args = parser.parse_args(argv)

    providers_path = _resolve_providers_path(args.providers)
    providers_doc: dict[str, Any] = {}
    if providers_path is not None and providers_path.is_file():
        providers_doc = json.loads(providers_path.read_text(encoding="utf-8"))

    doc_groups: dict[str, dict[str, Any]] = {
        str(g["id"]).strip(): g
        for g in (providers_doc.get("groups") or [])
        if isinstance(g, dict) and g.get("id")
    }
    groups: list[dict[str, Any]] = []
    if args.models:
        for raw_m in args.models.split(","):
            mid = raw_m.strip()
            if mid:
                groups.append(doc_groups.get(mid, {"id": mid, "members": [f"a6api/{mid}", f"9key/{mid}"]}))
    else:
        groups.extend(doc_groups.values())

    if not groups:
        if args.as_json:
            print(json.dumps({"status": "error", "errors": ["no_groups_or_models"], "warnings": []}, ensure_ascii=False))
        else:
            print("Error: 未找到可评估的 group 或 --models")
        return 2

    now_ts = time.time()
    errors: list[str] = []
    warnings: list[str] = []

    ninekey_console_token = a8key_adapter.default_a8key_console_token()
    ninekey_model_token = a8key_adapter.default_a8key_model_token()
    ninekey_explicit_tid: int | None = None
    ninekey_token_id_invalid = False
    try:
        ninekey_explicit_tid = a8key_adapter.default_a8key_token_id()
    except ValueError as exc:
        ninekey_token_id_invalid = True
        errors.append(f"invalid_token_id: {exc}")
    ninekey_client = a8key_adapter.A8KeyClient(args.a8key_base, console_token=ninekey_console_token)

    a6_fx, a6_fx_verified = fetch_a6api_fx(args.a6api_base)
    if not a6_fx_verified:
        warnings.append("a6api_fx_fetch_failed")
    a6_balance_usd, a6_balance_known = _load_fresh_station_balance("a6api", now_ts)

    k9_balance_usd: float | None = None
    k9_balance_known = False
    if ninekey_console_token:
        try:
            k9_balance_usd = ninekey_client.fetch_balance().usd
            k9_balance_known = True
        except Exception as exc:  # noqa: BLE001
            warnings.append(f"9key_balance_fetch_failed: {exc}")

    k9_fx = cross_station_ranker.DEFAULT_FX_CNY_PER_USD
    k9_fx_verified = False
    try:
        st = ninekey_client.fetch_status()
        if st.payment_fx_cny_per_usd and st.payment_fx_cny_per_usd > 0:
            k9_fx = st.payment_fx_cny_per_usd
            k9_fx_verified = True
        else:
            warnings.append("9key_fx_missing")
    except Exception as exc:  # noqa: BLE001
        warnings.append(f"9key_status_fetch_failed: {exc}")

    try:
        ninekey_client.fetch_models()
    except Exception as exc:  # noqa: BLE001
        warnings.append(f"9key_models_fetch_failed: {exc}")

    def _eval_group(g: dict[str, Any]) -> dict[str, Any]:
        gid = str(g["id"])
        a6_model = _station_query_model(g, "a6api")
        k9_model = _station_query_model(g, "9key")
        a6_err = k9_err = None
        a6_trunc = k9_trunc = False
        try:
            a6_rows, a6_trunc = fetch_a6api_public_rows(args.a6api_base, a6_model, now_ts)
        except Exception as exc:  # noqa: BLE001
            a6_rows, a6_err = [], str(exc)
        try:
            k9_rows, k9_trunc = ninekey_client.fetch_market_channels_paginated(
                k9_model, anonymous=True, canonical_model=k9_model, observed_at=now_ts
            )
        except Exception as exc:  # noqa: BLE001
            k9_rows, k9_err = [], str(exc)

        summaries = {
            "a6api": cross_station_ranker.evaluate_station_rows(
                "a6api", a6_rows, a6_model,
                fx_cny_per_usd=a6_fx, fx_verified=a6_fx_verified, now_ts=now_ts,
                clear_a6_id_lists=False, balance_usd=a6_balance_usd,
                balance_known=a6_balance_known, market_truncated=a6_trunc,
            ),
            "9key": cross_station_ranker.evaluate_station_rows(
                "9key", k9_rows, k9_model,
                fx_cny_per_usd=k9_fx, fx_verified=k9_fx_verified, now_ts=now_ts,
                clear_a6_id_lists=True, balance_usd=k9_balance_usd,
                balance_known=k9_balance_known, market_truncated=k9_trunc,
            ),
        }
        cmp_res = cross_station_ranker.compare_group_stations(
            gid, g.get("members") or [], summaries, hysteresis_pct=args.hysteresis
        )
        return {"group": g, "comparison": cmp_res, "a6_err": a6_err, "k9_err": k9_err, "a6_trunc": a6_trunc, "k9_trunc": k9_trunc}

    with ThreadPoolExecutor(max_workers=min(6, len(groups))) as pool:
        eval_items = list(pool.map(_eval_group, groups))

    fetch_failures = 0
    for item in eval_items:
        gid = item["comparison"].group_id
        if item["a6_err"]:
            fetch_failures += 1
            warnings.append(f"a6api_market_error({gid}): {item['a6_err']}")
        if item["k9_err"]:
            fetch_failures += 1
            warnings.append(f"9key_market_error({gid}): {item['k9_err']}")
        if item["a6_trunc"]:
            warnings.append(f"a6api_market_truncated({gid})")
        if item["k9_trunc"]:
            warnings.append(f"9key_market_truncated({gid})")
    if fetch_failures >= 2 * len(groups):
        errors.append("all_market_fetches_failed")

    state_file = _state_path(args.state_file)
    state_collides = False
    try:
        resolved_state = state_file.resolve()
        if state_file.name.lower() == "providers.json" or resolved_state.name.lower() == "providers.json":
            state_collides = True
            errors.append("state_file_collides_with_providers: refuse writing state to providers.json")
        elif providers_path is not None:
            resolved_prov = providers_path.resolve()
            same = resolved_state == resolved_prov
            if not same and state_file.exists() and providers_path.exists():
                same = state_file.samefile(providers_path)
            if same:
                state_collides = True
                errors.append("state_file_collides_with_providers: refuse overwriting providers.json")
    except OSError as exc:
        state_collides = True
        errors.append(f"state_file_check_failed: {exc}")
    alert_state_file = resolve_cache_path("a6api-router", ALERT_STATE_FILENAME)
    prev_alert_state = _load_state(alert_state_file)

    # 单写主节点与急停强制统一门控：低余额告警冷却独立存盘，由写主节点独占更新（绝不被只读快照覆写）。
    can_write_host, writer_reason = _is_pool_writer_host()
    if args.sync_9key_pools and can_write_host and not state_collides:
        low_bal_sent, low_bal_at = _maybe_notify_low_balance(
            k9_balance_usd, threshold_usd=args.low_balance_usd, now_ts=now_ts, prev_state=prev_alert_state, warnings=warnings
        )
        if low_bal_at != int(prev_alert_state.get("low_balance_alert_at") or 0):
            try:
                _atomic_write_json(alert_state_file, {"low_balance_alert_at": low_bal_at}, mode=0o600)
            except OSError as exc:
                warnings.append(f"alert_state_write_failed: {exc}")
    else:
        low_bal_sent, low_bal_at = False, int(prev_alert_state.get("low_balance_alert_at") or 0)

    snapshot = {
        "generated_at": int(now_ts),
        "fx": {"a6api": a6_fx, "9key": k9_fx},
        "fx_verified": {"a6api": a6_fx_verified, "9key": k9_fx_verified},
        "balance_usd": {"a6api": a6_balance_usd, "9key": k9_balance_usd},
        "balance_known": {"a6api": a6_balance_known, "9key": k9_balance_known},
        "hysteresis_pct": args.hysteresis,
        "low_balance_alert_at": low_bal_at,
        "low_balance_alert_sent": low_bal_sent,
        "comparisons": [item["comparison"].to_dict() for item in eval_items],
    }
    if not state_collides:
        try:
            _atomic_write_json(state_file, snapshot, mode=0o600)
        except OSError as exc:
            warnings.append(f"state_write_failed: {exc}")

    pool_sync_results: list[dict[str, Any]] = []
    pool_sync_skipped: str | None = None
    if args.sync_9key_pools:
        if not can_write_host:
            pool_sync_skipped = writer_reason
            if writer_reason == "writer_host_unset":
                warnings.append("pool_sync_skipped:writer_host_unset")
        elif ninekey_token_id_invalid:
            pool_sync_skipped = "invalid_token_id"
        elif not ninekey_console_token:
            if args.writer_only:
                pool_sync_skipped = "no_console_token"
            else:
                errors.append("sync_9key_pools: missing NINEKEY_CONSOLE_TOKEN / A8KEY_CONSOLE_TOKEN")
        elif ninekey_explicit_tid is None and not ninekey_model_token:
            errors.append("sync_9key_pools: missing NINEKEY_TOKEN_ID / NINEKEY_API_KEY")
        else:
            writer = a8key_adapter.A8KeyPoolWriter(
                ninekey_client, token_id=ninekey_explicit_tid, model_token=ninekey_model_token
            )
            for item in eval_items:
                g = item["group"]
                if not _group_has_station(g, "9key"):
                    continue
                k9_s = item["comparison"].summaries.get("9key")
                k9_model = k9_s.model if k9_s else _station_query_model(g, "9key")
                entry_res = sync_9key_pool(
                    writer,
                    model=k9_model,
                    target_ids=list(k9_s.pool_target) if k9_s else [],
                    target_listings=dict(k9_s.target_listings) if k9_s else {},
                    market_error=item["k9_err"],
                    market_truncated=bool(item["k9_trunc"]),
                )
                pool_sync_results.append(entry_res)
                if not entry_res["ok"]:
                    errors.append(f"pool_sync({entry_res['model']}): {'; '.join(entry_res['errors'])}")

    status = "error" if errors else ("findings" if warnings else "ok")
    exit_code = 2 if errors else (1 if warnings else 0)

    if args.as_json:
        print(json.dumps({
            **snapshot,
            "status": status,
            "errors": errors,
            "warnings": warnings,
            "pool_sync": pool_sync_results,
            "pool_sync_skipped": pool_sync_skipped,
        }, ensure_ascii=False, indent=2))
        return exit_code

    print(
        f"FX (CNY/USD): a6api={a6_fx:.4f}{'' if a6_fx_verified else '(fallback)'}  "
        f"9key={k9_fx:.4f}{'' if k9_fx_verified else '(fallback)'}  hysteresis={args.hysteresis * 100:.0f}%"
    )
    print(f"{'Group':22s} | {'A6(CNY/req)':12s} | {'9K(CNY/req)':12s} | {'A6/9K 遥测':10s} | {'9K目标池':16s} | {'只读建议'}")
    print("-" * 112)
    for item in eval_items:
        c = item["comparison"]
        a6 = c.summaries.get("a6api")
        k9 = c.summaries.get("9key")
        s6 = f"¥{a6.pool_cost_cny:.5f}" if (a6 and a6.pool_cost_cny is not None) else "N/A"
        s9 = f"¥{k9.pool_cost_cny:.5f}" if (k9 and k9.pool_cost_cny is not None) else "N/A"
        t6 = "OK" if (a6 and a6.has_verified_telemetry) else "NONE"
        t9 = "OK" if (k9 and k9.has_verified_telemetry) else "NONE"
        pool9 = ",".join(str(x) for x in (k9.pool_target if k9 else ())) or "-"
        sav = f" ({c.savings_pct:+.1f}%)" if c.savings_pct is not None else ""
        print(f"{c.group_id:22s} | {s6:12s} | {s9:12s} | {t6 + '/' + t9:10s} | {pool9:16s} | {c.recommendation}{sav}")
    if pool_sync_results:
        print("\n9key 站内洁净池同步结果:")
        for r in pool_sync_results:
            st_lbl = "OK" if r["ok"] else "ERR"
            print(
                f"  [{st_lbl}] {r['model']:25s} {r.get('before', [])} -> {r.get('after', r.get('target', []))} "
                f"(+{r.get('added', [])} -{r.get('removed', [])} fb={r.get('fallback_mode', '?')})"
                + (f" err={r['errors']}" if r.get("errors") else "")
            )
    if warnings:
        print(f"\nWarnings ({len(warnings)}): {warnings}")
    if errors:
        print(f"\nErrors ({len(errors)}): {errors}")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
