#!/usr/bin/env python3
"""跨站（A6API vs 9key/a8key）市场比价与 Magpie `group/<model>` 自动优先级规划 CLI。

用法：
  python3 scripts/cross_station_groups.py                         # 只读实时比价 + 规划预览
  python3 scripts/cross_station_groups.py --json                  # JSON 结构化输出
  python3 scripts/cross_station_groups.py --models gpt-6.2-sol    # 指定模型对比
  python3 scripts/cross_station_groups.py --apply                 # 按滞回门与连胜确认更新 providers.json
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import tempfile
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from .. import a6api_http, a8key_adapter, cross_station_ranker, find_optional_repo_root
from .._compat import env_get, resolve_cache_path

DEFAULT_PROVIDERS_REL = Path("profiles/magpie/providers.json")
STATE_FILENAME = "cross-station-rank.json"
LOW_BALANCE_ALERT_COOLDOWN_S = 12 * 3600


def _http_get_json(url: str, timeout: float = 20.0) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": a6api_http.UA},
    )
    with a6api_http.open_url(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def fetch_a6api_fx(base: str) -> float:
    try:
        data = (_http_get_json(f"{base.rstrip('/')}/api/status").get("data")) or {}
        raw = data.get("payment_fx_rate_cny_per_usd") or data.get("price")
        if raw is not None:
            val = float(raw)
            if val > 0:
                return val
    except Exception:  # noqa: BLE001
        pass
    return cross_station_ranker.DEFAULT_FX_CNY_PER_USD


def fetch_a6api_public_rows(base: str, model: str, now_ts: float) -> list[dict[str, Any]]:
    q = urllib.parse.quote(model, safe="")
    url = (
        f"{base.rstrip('/')}/api/marketplace/public/channels/search"
        f"?page=1&page_size=100&sort=price_asc&model={q}&token_id=0&include_user_disabled=false"
    )
    payload = _http_get_json(url)
    items = ((payload.get("data") or {}).get("items")) or []
    out: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict):
            row = dict(item)
            row.setdefault("observed_at", now_ts)
            out.append(row)
    return out


def _state_path(override: str | None = None) -> Path:
    if override:
        return Path(override).expanduser()
    return resolve_cache_path("a6api-router", STATE_FILENAME)


def _load_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {"streaks": {}}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {"streaks": {}}
    except (OSError, ValueError):
        return {"streaks": {}}


def _atomic_write_json(path: Path, payload: dict[str, Any], *, mode: int = 0o600) -> None:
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


def _is_pool_writer_host() -> tuple[bool, str]:
    """与 a6api_maintenance 单写主节点口径对齐：A6API_POOL_WRITER_HOST 未设或匹配本机短主机名才放行写面。"""
    if str(env_get("MAGPIE_A6_ROUTE_APPLY", "DOTAI_A6_ROUTE_APPLY") or "1").strip().lower() in ("0", "false", "no", "off"):
        return False, "MAGPIE_A6_ROUTE_APPLY=0"
    want = (os.environ.get("A6API_POOL_WRITER_HOST") or "").strip().lower()
    if not want:
        return True, "no_writer_pin"
    local_full = socket.gethostname().strip().lower()
    local_short = local_full.split(".", 1)[0]
    want_short = want.split(".", 1)[0]
    if local_full == want or local_short == want_short:
        return True, f"writer_host={local_short}"
    return False, f"non_writer_host({local_short}!={want_short})"


def _resolve_runtime_providers_path() -> Path | None:
    """定位本机运行态 `providers.json`（只改运行态，不脏 Git 模板）。"""
    repo = find_optional_repo_root()
    candidates = [
        Path.home() / ".config" / "magpie" / "providers.json",
    ]
    if repo is not None:
        candidates.append(repo / "magpie" / "config" / "providers.json")
    for cand in candidates:
        try:
            real = cand.resolve(strict=True)
            if real.is_file():
                # 严禁误写仓库模板文件
                if repo is not None and real == (repo / DEFAULT_PROVIDERS_REL).resolve():
                    continue
                return real
        except OSError:
            continue
    return None


def _maybe_notify_low_balance(
    balance_usd: float | None,
    *,
    threshold_usd: float,
    now_ts: float,
    prev_state: dict[str, Any],
) -> tuple[bool, int]:
    """9key 低余额一次性 Telegram 告警（12h 冷却，复用 Topic 1525；未配置 relay 则静默跳过）。"""
    prev_alert_ts = int(prev_state.get("low_balance_alert_at") or 0)
    if balance_usd is None or balance_usd >= threshold_usd:
        return False, prev_alert_ts
    if prev_alert_ts and (now_ts - prev_alert_ts) < LOW_BALANCE_ALERT_COOLDOWN_S:
        return False, prev_alert_ts
    relay_url = (os.environ.get("TELEGRAM_RELAY_URL") or "").strip().rstrip("/")
    if not relay_url:
        return False, prev_alert_ts
    thread_id_raw = (os.environ.get("TELEGRAM_RELAY_THREAD_ID") or "1525").strip()
    payload: dict[str, Any] = {
        "text": (
            f"[9key] 低余额提醒：当前余额 ${balance_usd:.2f} < 阈值 ${threshold_usd:.2f}，"
            "耗尽后 group/gpt-6.2-sol 将自动回落 A6API。"
        ),
    }
    chat_id = (os.environ.get("TELEGRAM_RELAY_CHAT_ID") or "").strip()
    if chat_id:
        payload["chat_id"] = chat_id
    if thread_id_raw.isdigit():
        payload["message_thread_id"] = int(thread_id_raw)
    try:
        req = urllib.request.Request(
            f"{relay_url}/v1/send",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json", "User-Agent": a6api_http.UA},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if 200 <= int(resp.status) < 300:
                return True, int(now_ts)
    except Exception:  # noqa: BLE001
        pass
    return False, prev_alert_ts


def _group_query_model(group: dict[str, Any]) -> str:
    gid = str(group.get("id") or "").strip()
    members = group.get("members") or []
    for ref in members:
        if str(ref).startswith("a6api/"):
            return str(ref).split("/", 1)[1]
    return gid


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="跨站（A6API vs 9key）按统一优化算法比价并规划 Magpie group 优先级"
    )
    parser.add_argument("--providers", help="providers.json 路径（默认自动定位仓库 profiles/magpie/providers.json）")
    parser.add_argument("--models", help="逗号分隔的模型列表（不传则自动读取 providers.json 的全部 groups）")
    parser.add_argument("--a6api-base", default=a6api_http.default_base_url())
    parser.add_argument("--a8key-base", default=a8key_adapter.default_a8key_base_url())
    parser.add_argument("--hysteresis", type=float, default=cross_station_ranker.DEFAULT_HYSTERESIS_PCT)
    parser.add_argument("--min-wins", type=int, default=2, help="连续胜出轮次确认门槛（默认 2）")
    parser.add_argument("--state-file", help="连胜与快照落盘路径")
    parser.add_argument("--sync-9key-pools", action="store_true", help="同步/自愈 9key 站内最优窄池（剔除离线渠道 + 先加后删 + 读回断言）")
    parser.add_argument("--writer-only", action="store_true", help="仅在 A6API_POOL_WRITER_HOST 且 MAGPIE_A6_ROUTE_APPLY!=0 时执行 9key 站内池写面")
    parser.add_argument("--apply-runtime-groups", action="store_true", help="将达门槛的 group 换序热写回运行态 providers.json（不脏 Git 模板）")
    parser.add_argument("--low-balance-usd", type=float, default=cross_station_ranker.DEFAULT_LOW_BALANCE_ALERT_USD, help="9key 低余额告警阈值（USD，默认 0.50）")
    parser.add_argument("--apply", action="store_true", help="将变更写回模板 providers.json（默认只读预览）")
    parser.add_argument("--json", action="store_true", dest="as_json", help="输出 JSON")
    args = parser.parse_args(argv)

    providers_path = _resolve_providers_path(args.providers)
    providers_doc: dict[str, Any] = {}
    if providers_path is not None and providers_path.is_file():
        providers_doc = json.loads(providers_path.read_text(encoding="utf-8"))

    groups: list[dict[str, Any]] = []
    if args.models:
        for raw_m in args.models.split(","):
            mid = raw_m.strip()
            if mid:
                groups.append({"id": mid, "members": [f"a6api/{mid}", f"9key/{mid}"]})
    else:
        for g in providers_doc.get("groups") or []:
            if isinstance(g, dict) and g.get("id"):
                groups.append(g)

    if not groups:
        raise SystemExit("未找到可评估的 group 或 --models")

    now_ts = time.time()
    k9_console_tok = a8key_adapter.default_a8key_console_token()
    k9_client = a8key_adapter.A8KeyClient(args.a8key_base, console_token=k9_console_tok)
    a6_fx = fetch_a6api_fx(args.a6api_base)
    k9_balance_usd: float | None = None
    k9_measured_hits: dict[str, float] = {}
    if k9_console_tok:
        try:
            k9_balance_usd = k9_client.fetch_balance().usd
        except Exception:  # noqa: BLE001
            k9_balance_usd = None
        try:
            recent_logs, _ = k9_client.fetch_logs(int(now_ts) - 86400, page_size=100, max_pages=5)
            k9_measured_hits = cross_station_ranker.compute_measured_hits_from_a8key_logs(recent_logs)
        except Exception:  # noqa: BLE001
            k9_measured_hits = {}
    try:
        k9_status = k9_client.fetch_status()
        k9_fx = k9_status.payment_fx_cny_per_usd or cross_station_ranker.DEFAULT_FX_CNY_PER_USD
    except Exception:  # noqa: BLE001
        k9_fx = cross_station_ranker.DEFAULT_FX_CNY_PER_USD
    try:
        k9_client.fetch_models()
    except Exception:  # noqa: BLE001
        pass

    state_file = _state_path(args.state_file)
    prev_state = _load_state(state_file)
    prev_streaks = prev_state.get("streaks") if isinstance(prev_state.get("streaks"), dict) else {}

    k9_rows_by_model: dict[str, list[dict[str, Any]]] = {}

    def _eval_group(g: dict[str, Any]) -> cross_station_ranker.GroupOrderPlan:
        gid = str(g["id"])
        model = _group_query_model(g)
        try:
            a6_rows = fetch_a6api_public_rows(args.a6api_base, model, now_ts)
        except Exception:  # noqa: BLE001
            a6_rows = []
        try:
            k9_rows = k9_client.fetch_market_channels(
                model,
                anonymous=True,
                canonical_model=model,
                observed_at=now_ts,
            )
        except Exception:  # noqa: BLE001
            k9_rows = []
        k9_rows_by_model[gid] = k9_rows

        scores = {
            "a6api": cross_station_ranker.evaluate_station_rows(
                "a6api", a6_rows, model, fx_cny_per_usd=a6_fx, now_ts=now_ts, clear_a6_id_lists=False,
            ),
            "9key": cross_station_ranker.evaluate_station_rows(
                "9key",
                k9_rows,
                model,
                fx_cny_per_usd=k9_fx,
                now_ts=now_ts,
                clear_a6_id_lists=True,
                measured_hit=k9_measured_hits.get(model.lower()),
                balance_usd=k9_balance_usd,
            ),
        }
        return cross_station_ranker.plan_group_order(
            gid,
            g.get("members") or [],
            scores,
            hysteresis_pct=args.hysteresis,
            min_consecutive_wins=args.min_wins,
            prev_streak=prev_streaks.get(gid) if isinstance(prev_streaks.get(gid), dict) else None,
            require_telemetry=True,
        )

    with ThreadPoolExecutor(max_workers=min(6, len(groups))) as pool:
        plans = list(pool.map(_eval_group, groups))

    new_streaks: dict[str, Any] = {}
    for p in plans:
        if p.streak_count > 0 and p.recommended_station:
            new_streaks[p.group_id] = {
                "winner": p.recommended_station,
                "count": p.streak_count,
                "updated_at": int(now_ts),
            }

    low_bal_sent, low_bal_at = _maybe_notify_low_balance(
        k9_balance_usd,
        threshold_usd=args.low_balance_usd,
        now_ts=now_ts,
        prev_state=prev_state,
    )

    snapshot = {
        "generated_at": int(now_ts),
        "fx": {"a6api": a6_fx, "9key": k9_fx},
        "balance_usd": {"9key": k9_balance_usd},
        "measured_hits_9key": k9_measured_hits,
        "hysteresis_pct": args.hysteresis,
        "min_consecutive_wins": args.min_wins,
        "low_balance_alert_at": low_bal_at,
        "low_balance_alert_sent": low_bal_sent,
        "streaks": new_streaks,
        "plans": [p.to_dict() for p in plans],
    }
    try:
        _atomic_write_json(state_file, snapshot, mode=0o600)
    except OSError:
        pass

    pool_sync_results: list[dict[str, Any]] = []
    pool_sync_skipped: str | None = None
    if args.sync_9key_pools:
        can_write, writer_reason = _is_pool_writer_host() if args.writer_only else (True, "forced")
        if not k9_console_tok:
            if args.writer_only:
                pool_sync_skipped = "no_console_token"
            else:
                raise SystemExit("--sync-9key-pools 需要 NINEKEY_CONSOLE_TOKEN / A8KEY_CONSOLE_TOKEN")
        elif not can_write:
            pool_sync_skipped = writer_reason
        else:
            writer = a8key_adapter.A8KeyPoolWriter(k9_client)
            for p in plans:
                k9_sc = p.station_scores.get("9key")
                if not k9_sc or not k9_sc.narrow_pool_target:
                    continue
                model = k9_sc.model
                rows = k9_rows_by_model.get(p.group_id) or []
                by_cid = {int(r["channel_id"]): r for r in rows if r.get("channel_id") is not None}
                try:
                    live = writer.read_pool(model)
                    cur_ids = [int(m["channel_id"]) for m in live["members"]]
                    offline_ids = {int(m["channel_id"]) for m in live["members"] if not m.get("route_effective", True)}
                except Exception:  # noqa: BLE001
                    live = None
                    cur_ids = []
                    offline_ids = set()

                # 若既有成员离线（available=False），从候选里剔除它并重算目标窄池，避免把坏渠留着
                if offline_ids:
                    healthy_rows = [r for r in rows if int(r.get("channel_id") or -1) not in offline_ids]
                    if healthy_rows:
                        re_sc = cross_station_ranker.evaluate_station_rows(
                            "9key",
                            healthy_rows,
                            model,
                            fx_cny_per_usd=k9_fx,
                            now_ts=now_ts,
                            clear_a6_id_lists=True,
                            measured_hit=k9_measured_hits.get(model.lower()),
                            balance_usd=k9_balance_usd,
                        )
                        target_ids = list(re_sc.narrow_pool_target) or list(k9_sc.narrow_pool_target)
                    else:
                        target_ids = list(k9_sc.narrow_pool_target)
                else:
                    target_ids = list(k9_sc.narrow_pool_target)

                adds = [cid for cid in target_ids if cid not in cur_ids]
                rems = [cid for cid in cur_ids if (cid not in target_ids) or (cid in offline_ids)]
                entry_res: dict[str, Any] = {
                    "model": model,
                    "before": cur_ids,
                    "offline": sorted(offline_ids),
                    "target": target_ids,
                    "added": [],
                    "removed": [],
                    "ok": True,
                    "errors": [],
                }
                for cid in adds:
                    row = by_cid.get(cid)
                    if not row or row.get("listing_id") is None:
                        entry_res["ok"] = False
                        entry_res["errors"].append(f"missing listing_id for #{cid}")
                        continue
                    rb = writer.add_member(model, cid, listing_id=int(row["listing_id"]))
                    if rb.ok:
                        entry_res["added"].append(cid)
                    else:
                        entry_res["ok"] = False
                        entry_res["errors"].append(f"add #{cid}: {rb.error}")
                if entry_res["ok"]:
                    for cid in rems:
                        rb = writer.remove_member(model, cid)
                        if rb.ok:
                            entry_res["removed"].append(cid)
                        else:
                            entry_res["ok"] = False
                            entry_res["errors"].append(f"remove #{cid}: {rb.error}")
                try:
                    live_after = writer.read_pool(model)
                    want_fb = "none" if len(live_after["members"]) >= 2 else "smart"
                    if (
                        live_after["switches"].get("auto_pool_enabled") is not False
                        or live_after["switches"].get("fallback_mode") != want_fb
                        or live_after["switches"].get("sort_strategy") != "price_asc"
                    ):
                        rb_cfg = writer.write_config(
                            model,
                            switches={
                                "sort_strategy": "price_asc",
                                "auto_pool_enabled": False,
                                "min_ratio": 0,
                                "max_ratio": 0,
                                "min_cache_hit_rate_bps": None,
                                "fallback_mode": want_fb,
                            },
                            expected_config_version=live_after["config_version"],
                        )
                        if not rb_cfg.ok:
                            entry_res["ok"] = False
                            entry_res["errors"].append(f"config: {rb_cfg.error}")
                    entry_res["after"] = sorted(int(m["channel_id"]) for m in writer.read_pool(model)["members"])
                    entry_res["fallback_mode"] = want_fb
                except Exception as exc:  # noqa: BLE001
                    entry_res["ok"] = False
                    entry_res["errors"].append(f"readback: {exc}")
                pool_sync_results.append(entry_res)

    runtime_applied: list[dict[str, Any]] = []
    if args.apply_runtime_groups:
        rt_path = _resolve_runtime_providers_path()
        if rt_path is not None and rt_path.is_file():
            try:
                rt_doc = json.loads(rt_path.read_text(encoding="utf-8"))
                rt_updated, runtime_applied = cross_station_ranker.apply_group_plans_to_providers_doc(rt_doc, plans)
                if runtime_applied:
                    _atomic_write_json(rt_path, rt_updated, mode=0o600)
            except (OSError, ValueError):
                pass

    applied_changes: list[dict[str, Any]] = []
    if args.apply:
        if providers_path is None or not providers_path.is_file():
            raise SystemExit("--apply 需要可写的 providers.json 路径")
        updated_doc, applied_changes = cross_station_ranker.apply_group_plans_to_providers_doc(
            providers_doc, plans
        )
        if applied_changes:
            _atomic_write_json(providers_path, updated_doc, mode=0o644)

    if args.as_json:
        print(json.dumps({
            **snapshot,
            "applied": applied_changes,
            "runtime_applied": runtime_applied,
            "pool_sync": pool_sync_results,
            "pool_sync_skipped": pool_sync_skipped,
        }, ensure_ascii=False, indent=2))
        return 0

    print(f"FX (CNY/USD): a6api={a6_fx:.4f}  9key={k9_fx:.4f}  hysteresis={args.hysteresis * 100:.0f}%  min_wins={args.min_wins}")
    print(f"{'Group':22s} | {'A6(CNY/req)':12s} | {'9K(CNY/req)':12s} | {'A6/9K 遥测':10s} | {'9K窄池':10s} | {'决策'}")
    print("-" * 108)
    for p in plans:
        a6 = p.station_scores.get("a6api")
        k9 = p.station_scores.get("9key")
        s6 = f"¥{a6.pool_score_cny:.5f}" if (a6 and a6.pool_score_cny is not None) else "N/A"
        s9 = f"¥{k9.pool_score_cny:.5f}" if (k9 and k9.pool_score_cny is not None) else "N/A"
        t6 = "OK" if (a6 and a6.has_verified_telemetry) else "NONE"
        t9 = "OK" if (k9 and k9.has_verified_telemetry) else "NONE"
        narrow9 = ",".join(str(x) for x in (k9.narrow_pool_target if k9 else ())) or "-"
        sav = f" ({p.savings_pct:+.1f}%)" if p.savings_pct is not None else ""
        print(f"{p.group_id:22s} | {s6:12s} | {s9:12s} | {t6 + '/' + t9:10s} | {narrow9:10s} | {p.reason}{sav}")
    if pool_sync_results:
        print("\n9key 站内窄池同步结果:")
        for r in pool_sync_results:
            st = "OK" if r["ok"] else "ERR"
            print(
                f"  [{st}] {r['model']:25s} {r['before']} -> {r.get('after', r['target'])} "
                f"(+{r['added']} -{r['removed']} fb={r.get('fallback_mode', '?')})"
                + (f" err={r['errors']}" if r["errors"] else "")
            )
    if applied_changes:
        print(f"\n已更新 {providers_path}: {len(applied_changes)} 个 group")
    elif args.apply:
        print("\n--apply: 无满足切换门槛的变更（零写）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
