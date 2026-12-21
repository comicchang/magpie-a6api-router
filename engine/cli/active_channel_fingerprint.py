#!/usr/bin/env python3
"""活跃渠道可疑指纹旁路探测与周期巡检 CLI。

用法：
  python3 scripts/active_channel_fingerprint.py          # 旁路检查所有在用可疑渠道（7天冷却门控）
  python3 scripts/active_channel_fingerprint.py --check  # 只读检查，列出哪些在用渠道满足条件、何时需测
  python3 scripts/active_channel_fingerprint.py --force  # 忽略 7 天冷却，强制全量探针一次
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

from .._host_bridge import get_yaml_compat as _get_yaml_compat

yaml = _get_yaml_compat()
from ..channel_fingerprint import (
    PROBES,
    DEFAULT_LEDGER_PATH,
    is_suspicious,
    should_probe_channel,
    load_fingerprint_ledger,
    save_fingerprint_ledger,
    execute_probe,
    notify_anomaly,
)


def load_active_channels(repo_root: Path) -> list[dict]:
    """从 models.yml 提取当前活跃配置的渠道及其价格与命中率信息。"""
    models_path = repo_root / "profiles" / "omp" / "models.yml"
    if not models_path.is_file():
        return []
    doc = yaml.safe_load(models_path.read_text(encoding="utf-8"))
    providers = doc.get("providers") or {}
    active = []

    # 1. 扫描 A6API 配置中的重点渠道（凭据仅取自宿主注入的环境变量 / a6api_accounts env）
    a6_prov = providers.get("A6API") or {}
    base_url = a6_prov.get("baseUrl") or "https://cf.a6api.net/v1"
    key_val = os.environ.get("A6API_API_KEY") or ""
    if not key_val:
        raw_key = str(a6_prov.get("apiKey") or "").strip()
        if raw_key and "${" not in raw_key and not raw_key.startswith("__"):
            key_val = raw_key

    for m in a6_prov.get("models") or []:
        mid = m.get("id", "")
        cost = m.get("cost") or {}
        price_in = float(cost.get("input") or 0.0)
        # 命中率与渠道信息优先从模型配置中读取
        # 例如 deepseek-v4.1-flash-1017 (channel 6932, hit 89.98%)
        # gpt-6.1-sol (channel 5079, hit 94.7%)
        # glm-5.3 (channel 5557, hit 86.8%)
        claimed_hit = 0.0
        channel_id = ""
        if "1017" in mid:
            claimed_hit = 89.98
            channel_id = "6932"
        elif "sol" in mid:
            claimed_hit = 94.7
            channel_id = "5079"
        elif "glm-5.3" in mid and "flash" not in mid:
            claimed_hit = 86.8
            channel_id = "5557"
        elif "terra" in mid:
            claimed_hit = 75.0
            channel_id = "1110"
        elif "grok-4.7" in mid:
            claimed_hit = 64.7
            channel_id = "6056"

        active.append({
            "key": f"A6API#{channel_id or mid}",
            "provider": "A6API",
            "model": mid,
            "channel_id": channel_id,
            "base_url": base_url,
            "api_key": key_val,
            "price_in": price_in,
            "claimed_hit": claimed_hit,
        })

    return active


def run_fingerprint_check(repo_root: Path, force: bool = False, read_only: bool = False, quiet: bool = False) -> int:
    channels = load_active_channels(repo_root)
    ledger = load_fingerprint_ledger()
    ledger_records = ledger.get("channels", {})
    now = time.time()
    tested_count = 0
    anomalies = []

    if not quiet:
        print(f"=== 活跃渠道指纹检查（共扫描 {len(channels)} 个在用渠道）===")

    for ch in channels:
        ch_key = ch["key"]
        susp = is_suspicious(ch["claimed_hit"], ch["price_in"])
        record = ledger_records.get(ch_key, {})
        needs_probe = force or (susp and should_probe_channel(record, now))

        last_str = "从未"
        if record.get("last_tested_at"):
            days_ago = (now - record["last_tested_at"]) / 86400
            last_str = f"{days_ago:.1f} 天前 ({record.get('status', 'unknown')})"

        if not quiet:
            flag_str = "【可疑: 高命中+低价】" if susp else "【正常】"
            action_str = "需测" if needs_probe else "免测/冷却中"
            print(f"  {ch_key:<16} {ch['model']:<25} 命中:{ch['claimed_hit']:<5.1f}% 入价:${ch['price_in']:<7.4f} {flag_str} 上次:{last_str} 动作:{action_str}")

        if read_only or not needs_probe:
            continue

        # 执行探针
        if not ch.get("api_key") or "${" in ch["api_key"]:
            if not quiet:
                print(f"    ↪ 跳过 {ch_key}: 未配置 API Key")
            continue

        if not quiet:
            print(f"    ▶ 启动旁路指纹测试: {ch_key} ({ch['model']})...")

        tested_count += 1
        has_anomaly = False
        has_transport_error = False
        probe_results = {}

        for p in PROBES:
            status_code, msg = execute_probe(ch["base_url"], ch["api_key"], ch["model"], p)
            probe_results[p["id"]] = {"status": status_code, "message": msg}
            if status_code == "anomaly":
                has_anomaly = True
                if not quiet:
                    print(f"      ✗ 探针 {p['id']} 确诊逻辑异常: {msg}")
            elif status_code == "transport_error":
                has_transport_error = True
                if not quiet:
                    print(f"      ↪ 探针 {p['id']} 网络抖动/超时 (非模型异常，不报警): {msg}")
            else:
                if not quiet:
                    print(f"      ✓ 探针 {p['id']} 通过")

        final_status = "anomaly" if has_anomaly else ("transport_error" if has_transport_error else "pass")
        record_update = {
            "model": ch["model"],
            "channel_id": ch["channel_id"],
            "last_tested_at": now,
            "status": final_status,
            "probes": probe_results,
        }
        ledger_records[ch_key] = record_update

        # 仅当确诊发生模型逻辑推导错误（掉包/降智）时才记录异常并弹窗报警！网络超时绝不报警！
        if has_anomaly:
            fail_details = "; ".join(f"{k}: {v['message']}" for k, v in probe_results.items() if v["status"] == "anomaly")
            anomalies.append((ch_key, ch["model"], fail_details))
            notify_anomaly(ch_key, ch["model"], fail_details, target_url="http://127.0.0.1:3481/")
    if not read_only:
        ledger["channels"] = ledger_records
        ledger["updated_at"] = now
        save_fingerprint_ledger(ledger)

    if not quiet:
        print(f"\n检查完成：执行探针 {tested_count} 渠道，发现异常 {len(anomalies)} 个。")
        if anomalies:
            for k, m, d in anomalies:
                print(f"  ⚠ 告警渠道: {k} ({m}) -> {d}")

    return 1 if anomalies else 0

def run_lazy_check(repo_root: Path, target_provider: str, target_model: str) -> int:
    """Lazy 模式：仅在发生对话时对该模型执行旁路指纹校验（带 7 天冷却门控）。"""
    channels = load_active_channels(repo_root)
    matching = [
        ch for ch in channels
        if ch["provider"].lower() == target_provider.lower()
        and (ch["model"].lower() == target_model.lower() or target_model.lower() in ch["model"].lower() or ch["model"].lower() in target_model.lower())
    ]
    if not matching:
        return 0

    ledger = load_fingerprint_ledger()
    ledger_records = ledger.get("channels", {})
    now = time.time()
    anomalies = []

    for ch in matching:
        ch_key = ch["key"]
        if not is_suspicious(ch["claimed_hit"], ch["price_in"]):
            continue
        record = ledger_records.get(ch_key, {})
        if not should_probe_channel(record, now):
            continue
        if not ch.get("api_key") or "${" in ch["api_key"]:
            continue

        has_anomaly = False
        has_transport_error = False
        probe_results = {}

        for p in PROBES:
            status_code, msg = execute_probe(ch["base_url"], ch["api_key"], ch["model"], p)
            probe_results[p["id"]] = {"status": status_code, "message": msg}
            if status_code == "anomaly":
                has_anomaly = True
            elif status_code == "transport_error":
                has_transport_error = True

        final_status = "anomaly" if has_anomaly else ("transport_error" if has_transport_error else "pass")
        record_update = {
            "model": ch["model"],
            "channel_id": ch["channel_id"],
            "last_tested_at": now,
            "status": final_status,
            "probes": probe_results,
        }
        ledger_records[ch_key] = record_update

        if has_anomaly:
            fail_details = "; ".join(f"{k}: {v['message']}" for k, v in probe_results.items() if v["status"] == "anomaly")
            anomalies.append((ch_key, ch["model"], fail_details))
            notify_anomaly(ch_key, ch["model"], fail_details, target_url="http://127.0.0.1:3481/")

    ledger["channels"] = ledger_records
    ledger["updated_at"] = now
    save_fingerprint_ledger(ledger)
    return 1 if anomalies else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="活跃渠道可疑指纹旁路巡检")
    parser.add_argument("--check", action="store_true", help="只读模式，仅列出检查计划，不发请求")
    parser.add_argument("--force", action="store_true", help="强制执行探针，忽略 7 天冷却时间")
    parser.add_argument("--quiet", action="store_true", help="静默模式（供后台周期旁路调用）")
    parser.add_argument("--lazy", nargs=2, metavar=("PROVIDER", "MODEL"), help="Lazy 旁路触发：指定供应商与模型")
    args = parser.parse_args()

    if args.lazy:
        return run_lazy_check(REPO_ROOT, args.lazy[0], args.lazy[1])
    return run_fingerprint_check(REPO_ROOT, force=args.force, read_only=args.check, quiet=args.quiet)


if __name__ == "__main__":
    sys.exit(main())
