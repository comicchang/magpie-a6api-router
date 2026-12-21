#!/usr/bin/env python3
"""a6api_log_health — A6API 调用日志里的失败证据 → 渠道健康黑名单（事后归因）。

用户 2026-11-21 裁定：不做冒烟探针，改为**事后抓取 A6API 请求历史**，把反复失败的
上游渠道拉黑，再让路由池只用健康渠道。

数据源：控制台 `GET /api/log/self?type=5`（错误日志）。每条带 `model_name` 与
`channel`（0 = 未选到渠道，即池空/无活跃候选）。按 (model, channel) 聚合窗口内失败
次数，超过阈值写入黑名单；channel=0 单独记 `no_channel`，供 doctor 判池空。

输出（非跟踪运行态，0600 原子写）：
  ~/.cache/magpie/a6api-router/channel-health.json
  {"schema":1,"generated_at":...,"window_pages":N,"deny":{model:[ch,...]},
   "no_channel":{model:n},"events":[{"model","channel","count"}]}

退出码：0 无失败证据；1 有失败证据（findings 语义）；2 参数/凭据/接口错误。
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
import tempfile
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
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from . import a6api_route_pin as rp  # noqa: E402
from .. import load_engine_module as _load_engine_module  # noqa: E402

a6api_http = _load_engine_module("a6api_http")
_DEFAULT_RP_REQUIRE_CREDENTIALS = rp.require_credentials

from .._compat import env_get, resolve_cache_path

_STATE_OVERRIDE = env_get("MAGPIE_A6_ROUTER_STATE_DIR", "DOTAI_A6_ROUTER_STATE_DIR")
STATE_DIR = Path(_STATE_OVERRIDE).expanduser() if _STATE_OVERRIDE else resolve_cache_path("a6api-router")
HEALTH_PATH = STATE_DIR / "channel-health.json"
DENY_MIN_FAILURES = _load_engine_module(
    "a6api_pool_ops").POOL_DENY_EVICT_MIN  # 单一真源（决议 A8）：读面/写面共享 3
DEFAULT_PAGES = 5
# 实测慢渠道聚合口径（消费日志 other.frt）：单渠道窗口内 ≥2 次首字 ≥35s 且自身中位 ≥30s
# （若同模型观测样本 ≥4，还须 ≥2.5×同模型观测中位），避免偶发长 prompt 误杀快渠道。
SLOW_FRT_THRESHOLD_MS = 35_000
SLOW_MEDIAN_FLOOR_MS = 30_000
SLOW_MIN_SAMPLES = 2
SLOW_REL_MULT = 2.5


import statistics as _statistics
import time as _time


def fetch_logs(log_type: int, pages: int, size: int = 100, *,
               window_hours: int = 24, page_size: int = 100) -> list[dict]:
    """控制台日志（type=5 错误 / type=2 消费成功）逐页拉取；分页空即停。

    只取窗口内（默认 24h）的行：无时间界的「最近 N 页」可能兑进几天前的旧账，
    把早已恢复的渠道永久拉黑（2026-11-21 复核）。支持 Cookie 与 Bearer 双态账号。
    """
    if rp.require_credentials is not _DEFAULT_RP_REQUIRE_CREDENTIALS:
        sess, uid = rp.require_credentials()
        ctok = ""
    else:
        auth = a6api_http.require_account_credentials()
        sess, uid, ctok = "", auth.uid or "", auth.token or ""
    base = rp.DEFAULT_BASE
    since = int(_time.time() - max(1, int(window_hours)) * 3600)
    out: list[dict] = []
    # 与 `a6api_scope.fetch_model_rows` 同一查询契约：分页键是 `page_size`（平台对
    # `size` 会无视/回落默认），少取页会让重复失败渠道漏检（2026-11-21 复核 P1）。
    for page in range(1, pages + 1):
        url = (
            f"{base}/api/log/self?p={page}&page_size={page_size}&type={log_type}"
            f"&start_timestamp={since}"
        )
        payload = (
            a6api_http._get(url, "", uid, console_token=ctok)
            if (ctok and not sess)
            else rp._get(url, sess, uid)
        )
        items = (payload.get("data") or {}).get("items") or []
        if not isinstance(items, list) or not items:
            break
        out.extend(items)
        if len(items) < page_size:
            break
    return out


def aggregate(rows: list[dict], ok_rows: list[dict] | None = None,
              deny_min: int = DENY_MIN_FAILURES) -> dict:
    counts: dict[tuple[str, int], int] = {}
    no_channel: dict[str, int] = {}
    for row in rows:
        model = str(row.get("model_name") or "").strip()
        if not model:
            continue
        try:
            channel = int(row.get("channel") or 0)
        except (TypeError, ValueError):
            channel = 0
        if channel <= 0:
            no_channel[model] = no_channel.get(model, 0) + 1
            continue
        counts[(model, channel)] = counts.get((model, channel), 0) + 1
    deny: dict[str, list[int]] = {}
    events = []
    for (model, channel), count in sorted(counts.items(), key=lambda kv: -kv[1]):
        events.append({"model": model, "channel": channel, "count": count})
        if count >= deny_min:
            deny.setdefault(model, []).append(channel)
    ok: dict[str, dict[int, int]] = {}
    frts_by_model: dict[str, list[int]] = {}
    frts_by_mc: dict[tuple[str, int], list[int]] = {}
    for row in ok_rows or ():
        model = str(row.get("model_name") or "").strip()
        try:
            channel = int(row.get("channel") or 0)
        except (TypeError, ValueError):
            channel = 0
        if not model or channel <= 0:
            continue
        ok.setdefault(model, {})
        ok[model][channel] = ok[model].get(channel, 0) + 1
        other = a6api_http.parse_other(row)
        frt = other.get("frt")
        if isinstance(frt, (int, float)) and not isinstance(frt, bool) and frt > 0:
            frt_i = int(frt)
            frts_by_model.setdefault(model, []).append(frt_i)
            frts_by_mc.setdefault((model, channel), []).append(frt_i)
    slow: dict[str, dict[str, dict[str, int]]] = {}
    for (model, channel), vals in sorted(frts_by_mc.items()):
        slow_hits = [v for v in vals if v >= SLOW_FRT_THRESHOLD_MS]
        if len(slow_hits) < SLOW_MIN_SAMPLES:
            continue
        p50 = int(round(_statistics.median(vals)))
        if p50 < SLOW_MEDIAN_FLOOR_MS:
            continue
        model_vals = frts_by_model.get(model) or []
        if len(model_vals) >= 4:
            model_med = float(_statistics.median(model_vals))
            if model_med > 0 and p50 < SLOW_REL_MULT * model_med:
                continue
        slow.setdefault(model, {})[str(channel)] = {
            "count": len(slow_hits),
            "samples": len(vals),
            "p50_frt_ms": p50,
            "max_frt_ms": max(vals),
        }
    return {"deny": {k: sorted(v) for k, v in deny.items()},
            "no_channel": dict(sorted(no_channel.items(), key=lambda kv: -kv[1])),
            "ok": {m: dict(sorted(ch.items(), key=lambda kv: -kv[1])) for m, ch in ok.items()},
            "slow": slow,
            "events": events}


def write_health(doc: dict) -> Path:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=STATE_DIR, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False, indent=1)
        os.chmod(tmp, 0o600)
        os.replace(tmp, HEALTH_PATH)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return HEALTH_PATH


def load_health(path: Path | None = None, *, max_age_s: float | None = None) -> dict:
    """健康档读取；`max_age_s` 给定时超过该年龄视为无证据（巡检停摆不得永久拉黑）。"""
    p = path or HEALTH_PATH
    empty = {"deny": {}, "no_channel": {}, "events": []}
    if not p.is_file():
        return empty
    if max_age_s is not None:
        try:
            age = _time.time() - p.stat().st_mtime
        except OSError:
            return empty
        if age > float(max_age_s):
            return empty
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return empty


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--window-hours", type=int, default=24)
    ap.add_argument("--pages", type=int, default=DEFAULT_PAGES)
    ap.add_argument("--deny-min", type=int, default=DENY_MIN_FAILURES)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    try:
        rows = fetch_logs(5, max(1, args.pages), window_hours=args.window_hours)
        ok_rows = fetch_logs(2, max(1, args.pages), window_hours=args.window_hours)
    except LookupError as exc:
        print(f"a6api_log_health: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001 — 接口/网络错误显式报出，不静默
        print(f"a6api_log_health: 日志拉取失败 {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    agg = aggregate(rows, ok_rows, deny_min=max(1, args.deny_min))
    doc = {"schema": 1, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
           "window_pages": args.pages, **agg}
    path = write_health(doc)
    if args.json:
        print(json.dumps(doc, ensure_ascii=False))
    else:
        print(f"a6api 错误日志 {len(rows)} 条 / 成功日志 {len(ok_rows)} 条；"
              f"黑名单模型 {len(doc['deny'])} 个；"
              f"池空(model,channel=0) {len(doc['no_channel'])} 个 → {path}")
        for model, chans in list(doc["deny"].items())[:10]:
            print(f"  deny {model}: {chans}")
    return 1 if (doc["deny"] or doc["no_channel"]) else 0


if __name__ == "__main__":
    sys.exit(main())
