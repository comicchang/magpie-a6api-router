#!/usr/bin/env python3
"""a6api_replay — 离线重放 a6api_spend_watch.evaluate() 以校准告警阈值。

读 /api/log/self 原样 schema 的 fixture JSON（行数组），按 created_at 升序逐行喂给
summarize()+evaluate()，模拟 watcher 每小时轮询：对每个整点时刻截断到该时刻的行集，
算 hour/day 累计，输出每个轮询点的告警集合与首次触警时间。

用法：
    python3 scripts/a6api_replay.py --rows /tmp/a6api-2026-11-13-incident-rows.json
    python3 scripts/a6api_replay.py --rows ... --start 18:00 --incident-start 18:22

市场面（cache_hit_rate_24h / input_price_micros / recent_success_rate）不在账面行里，
用 --market-file 指定（JSON: {model: [{channel_id, cache_hit_rate_24h, ...}]}）；
不指定时按 2026-11-13 事故的实测值合成 gemini-3.8-flash 市场行（见 MARKET_FALLBACK）。

余额不随重放推进（fixture 无逐行余额），--balance 传入固定值（默认 5.0，不触发
balance 告警；balance/debt 的真实触发由 fixture 内 debt 行驱动）。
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
import datetime
import json
import sys
from pathlib import Path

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

from .a6api_spend_watch import (  # noqa: E402
    DEFAULT_THRESHOLDS,
    alert_keys,
    evaluate,
    summarize,
)

TZ = datetime.timezone(datetime.timedelta(hours=8))

# 2026-11-13 事故实测的 gemini-3.8-flash 市场面（marketplace/channels/search 快照口径）：
# 5 个事故渠道 24h 命中 29-46%；健康渠道 #5133 命中 66.5%、输入价 23880；
# 低量渠道 #6337 输入价 9000。仅用于重放分支③/drift/cache 判据。
MARKET_FALLBACK = {
    "gemini-3.8-flash": [
        {"channel_id": 6992, "cache_hit_rate_24h": 4583, "recent_success_rate": 9900, "input_price_micros": 36000},
        {"channel_id": 6286, "cache_hit_rate_24h": 5700, "recent_success_rate": 9900, "input_price_micros": 24000},
        {"channel_id": 4504, "cache_hit_rate_24h": 0, "recent_success_rate": 9900, "input_price_micros": 30960},
        {"channel_id": 5361, "cache_hit_rate_24h": 0, "recent_success_rate": 9900, "input_price_micros": 21312},
        {"channel_id": 6350, "cache_hit_rate_24h": 2900, "recent_success_rate": 9900, "input_price_micros": 22500},
        {"channel_id": 5133, "cache_hit_rate_24h": 6650, "recent_success_rate": 9900, "input_price_micros": 23880},
        {"channel_id": 6337, "cache_hit_rate_24h": 4400, "recent_success_rate": 9900, "input_price_micros": 9000},
    ],
}


def parse_hhmm(s: str, day: datetime.datetime) -> datetime.datetime:
    hh, mm = s.split(":")
    return day.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A6API spend_watch 离线重放（阈值校准）")
    parser.add_argument("--rows", required=True, help="fixture JSON 路径（/api/log/self 行数组）")
    parser.add_argument("--market-file", help="市场面 JSON（默认合成 2026-11-13 事故快照）")
    parser.add_argument("--thresholds", help="阈值 JSON 覆盖（合并进 DEFAULT_THRESHOLDS）")
    parser.add_argument("--incident-start", default="18:22", help="事故起点 HH:MM（默认 18:22，gemini 首个低命中渠道大流量）")
    parser.add_argument("--balance", type=float, default=5.0, help="重放期固定余额（默认 5.0 不触发 balance）")
    args = parser.parse_args(argv)

    rows = json.loads(Path(args.rows).read_text(encoding="utf-8"))
    rows.sort(key=lambda r: int(r.get("created_at") or 0))
    if not rows:
        print("fixture 为空", file=sys.stderr)
        return 2

    market_by_model = MARKET_FALLBACK
    if args.market_file:
        market_by_model = json.loads(Path(args.market_file).read_text(encoding="utf-8"))
    thresholds = dict(DEFAULT_THRESHOLDS)
    if args.thresholds:
        thresholds.update(json.loads(Path(args.thresholds).read_text(encoding="utf-8")))

    first_ts = int(rows[0]["created_at"])
    last_ts = int(rows[-1]["created_at"])
    day0 = datetime.datetime.fromtimestamp(first_ts, TZ)
    day_start_ts = int(day0.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    incident_start = parse_hhmm(args.incident_start, day0)
    incident_ts = int(incident_start.timestamp())

    print(f"fixture: {len(rows)} 行  {day0:%Y-%m-%d %H:%M} → {datetime.datetime.fromtimestamp(last_ts, TZ):%H:%M}（TZ+8）")
    print(f"事故起点: {incident_start:%H:%M}  阈值: {json.dumps({k: thresholds[k] for k in ('hourly_budget', 'daily_budget', 'max_model_share', 'mix_min_charge')}, ensure_ascii=False)}")
    print()

    first_fire: dict[str, tuple[datetime.datetime, dict]] = {}
    collapse_channels: dict[str, datetime.datetime] = {}
    guard_models: dict[str, datetime.datetime] = {}

    # 逐整点轮询（第一个轮询点 = 首行整点 + 1h）
    t = int(day0.replace(minute=0, second=0, microsecond=0).timestamp()) + 3600
    while t <= last_ts + 3600:
        now = datetime.datetime.fromtimestamp(t, TZ)
        cut = [r for r in rows if int(r.get("created_at") or 0) <= t]
        if not cut:
            t += 3600
            continue
        summary = summarize(cut, t, day_start_ts)
        # 校准看的是**检出**：单轮 P1 上限只是通知噪声闸，折叠会让分档首次触警时刻失真。
        alerts = evaluate(summary, args.balance, market_by_model, thresholds, rows=cut,
                          apply_p1_cap=False)
        kinds = sorted({a["kind"] for a in alerts})
        new_keys = [k for k in alert_keys(alerts) if k not in first_fire]
        if alerts:
            line = f"{now:%H:%M}  [{'/'.join(kinds)}]  {len(alerts)} 条"
            if new_keys:
                line += "  新: " + ", ".join(new_keys)
            print(line)
        for a in alerts:
            key = str(a.get("key") or a["kind"])
            if key not in first_fire:
                first_fire[key] = (now, a)
            if a["kind"] == "collapse" and key not in collapse_channels:
                collapse_channels[key] = now
            if a["kind"] == "guard" and key not in guard_models:
                guard_models[key] = now
        t += 3600

    print()
    print("== 首触警时刻（按告警 key）==")
    for key, (at, a) in sorted(first_fire.items(), key=lambda kv: kv[1][0]):
        delta = int((at - incident_start).total_seconds() // 60)
        sign = "+" if delta >= 0 else "-"
        print(f"  {at:%H:%M} ({sign}{abs(delta)}min vs 事故起点)  {key}  {a['msg'][:80]}")

    fired = first_fire.get("collapse:")
    print()
    print("== collapse 触警渠道 ==")
    for key, at in sorted(collapse_channels.items(), key=lambda kv: kv[1]):
        print(f"  {at:%H:%M}  {key}")
    if not collapse_channels:
        print("  （无）")
    print()
    print("== guard 触警模型 ==")
    for key, at in sorted(guard_models.items(), key=lambda kv: kv[1]):
        print(f"  {at:%H:%M}  {key}")
    if not guard_models:
        print("  （无——fixture type5 无价格保护签名行）")

    # 硬验收摘要：事故起点 +1h 内必须触警
    deadline = incident_start + datetime.timedelta(hours=1)
    within = [(k, at) for k, (at, _a) in first_fire.items() if at <= deadline]
    print()
    print("== 硬验收（起点+1h 内触警）==")
    if within:
        first = min(within, key=lambda kv: kv[1])
        print(f"  PASS：{first[0]} 于 {first[1]:%H:%M} 触警（距起点 {int((first[1]-incident_start).total_seconds()//60)} 分钟）")
    else:
        print("  FAIL：起点+1h 内无任何触警")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
