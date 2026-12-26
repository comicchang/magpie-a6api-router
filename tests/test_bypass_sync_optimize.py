"""4 维旁路异常检测（下线/报错、涨价、掉缓存、速度慢）→ 单模型即时同步优化测试。"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
if str(PLUGIN_ROOT) not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT))

from engine import a6api_pool_ops_channel_health as ch_health
from engine import route_alerts
from engine.cli import a6api_route_alert as ra


def _iso(ts: float) -> str:
    import datetime as _dt
    return _dt.datetime.fromtimestamp(ts, tz=_dt.timezone.utc).isoformat()


def _write_channels_snapshot(path: Path, rows: list[dict]) -> None:
    path.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")


def test_offline_single_hit_triggers_immediate_sync_optimize(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """宽度=2 精简池：单次渠道下线 / 池无活跃候选即立即刷新该模型快照并跨账号 apply。"""
    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default", "comicchang"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({rids[0]: {"channel_id": 5887, "model_name": "glm-5.4", "type": 5}}, None))

    now = 1_780_000_000.0
    unavail = tmp_path / "unavailable.json"
    alert = {
        "alert_id": "a-offline-1",
        "ts": _iso(now - 2),
        "station": "a6api",
        "provider": "a6api",
        "model": "glm-5.4",
        "wire": "glm-5.4",
        "status": 503,
        "reason": "upstream_status",
        "detail": "smart_route_no_active_candidates: 订阅池中没有可进入路由的活跃商家",
        "request_id": "req-off-1",
    }
    row = ra.investigate(alert, state_dir=tmp_path, wait_s=0, balance=False, unavailable_path=unavail, now=now)
    rem = row["remediation"]
    assert rem["action"] == "offline_sync_optimized"
    assert rem["blacklisted"] is True
    assert rem["sync_optimize"]["ok"] is True
    assert calls == [
        ["refresh-channels", "--models", "glm-5.4"],
        ["apply", "--allow-create", "--demand-window", "0", "--models", "glm-5.4", "--account", "default"],
        ["apply", "--allow-create", "--demand-window", "0", "--models", "glm-5.4", "--account", "comicchang"],
    ]
    assert 5887 in ch_health.load_unavailable_channels("glm-5.4", path=unavail, now=now)


def test_width2_two_errors_single_and_multi_channel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """2 次报错即触发处置：单渠道拉黑+换池；多渠道不拉黑但仍同步优化；冷却期内防风暴。"""
    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default", "comicchang"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: True)

    now = 1_780_010_000.0
    unavail = tmp_path / "unavailable.json"

    # Case 1: 单渠道 2 次 502 → 拉黑 + 同步优化
    monkeypatch.setattr(
        ra,
        "_resolve_batch",
        lambda rids: ({r: {"channel_id": 6295, "model_name": "deepseek-v4.1-flash-1214", "type": 5} for r in rids}, None),
    )
    alert1 = {
        "alert_id": "a-err-1",
        "ts": _iso(now - 5),
        "station": "a6api",
        "provider": "a6api",
        "model": "deepseek-v4.1-flash-1214",
        "status": 502,
        "reason": "upstream_status",
        "request_id": "rid-e2",
        "burst_request_ids": ["rid-e1", "rid-e2"],
    }
    res1 = ra.investigate(alert1, state_dir=tmp_path, wait_s=0, balance=False, unavailable_path=unavail, now=now)
    assert res1["remediation"]["action"] == "single_channel_blacklisted"
    assert res1["remediation"]["channel_id"] == 6295
    assert res1["remediation"]["evicted"] is True
    assert 6295 in ch_health.load_unavailable_channels("deepseek-v4.1-flash-1214", path=unavail, now=now)
    assert calls[0] == ["refresh-channels", "--models", "deepseek-v4.1-flash-1214"]
    assert len(calls) == 3

    # Case 2: 多渠道同时 2 次报错（另一模型）→ 不拉黑，但触发同步优化
    calls.clear()
    mapping = {
        "rid-m1": {"channel_id": 1111, "model_name": "kimi-k3.1-pro", "type": 5},
        "rid-m2": {"channel_id": 2222, "model_name": "kimi-k3.1-pro", "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: mapping[r] for r in rids if r in mapping}, None))
    alert2 = {
        "alert_id": "a-err-2",
        "ts": _iso(now - 2),
        "station": "a6api",
        "provider": "a6api",
        "model": "kimi-k3.1-pro",
        "status": 502,
        "reason": "upstream_status",
        "request_id": "rid-m2",
        "burst_request_ids": ["rid-m1", "rid-m2"],
    }
    res2 = ra.investigate(alert2, state_dir=tmp_path, wait_s=0, balance=False, unavailable_path=unavail, now=now)
    assert res2["remediation"]["action"] == "multi_channel_sync_optimized"
    assert res2["remediation"]["sync_optimize"]["ok"] is True
    assert not ch_health.load_unavailable_channels("kimi-k3.1-pro", path=unavail, now=now)
    assert len(calls) == 3

    # Case 3: 冷却期内再次触发 → 不重复执行 apply（防风暴）
    calls.clear()
    alert3 = dict(alert2, alert_id="a-err-3", ts=_iso(now + 20))
    res3 = ra.investigate(alert3, state_dir=tmp_path, wait_s=0, balance=False, unavailable_path=unavail, now=now + 20)
    assert res3["remediation"]["sync_optimize"]["reason"] == "cooldown"
    assert calls == []


def test_realtime_slow_and_cache_drop_alerts_attribute_and_evict(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """relay 实时上报的 a6api_slow_response / a6api_cache_drop：可归因单渠道即拉黑并换池，未归因也照样同步优化。"""
    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)

    now = 1_780_020_000.0
    unavail = tmp_path / "unavailable.json"

    # 单渠道慢响应 → 拉黑该渠道并刷新换池
    monkeypatch.setattr(
        ra,
        "_resolve_batch",
        lambda rids: ({r: {"channel_id": 6892, "model_name": "deepseek-v4.1-flash-1214", "type": 2} for r in rids}, None),
    )
    slow_alert = {
        "alert_id": "a-slow-1",
        "ts": _iso(now - 1),
        "station": "a6api",
        "provider": "a6api",
        "model": "deepseek-v4.1-flash-1214",
        "status": 200,
        "reason": "a6api_slow_response",
        "request_id": "rid-s2",
        "burst_request_ids": ["rid-s1", "rid-s2"],
        "detail": "ttft_ms=28500 eff_tps=6.2",
    }
    r_slow = ra.investigate(slow_alert, state_dir=tmp_path, wait_s=0, balance=False, unavailable_path=unavail, now=now)
    assert r_slow["remediation"]["action"] == "single_channel_blacklisted"
    assert r_slow["remediation"]["channel_id"] == 6892
    assert 6892 in ch_health.load_unavailable_channels("deepseek-v4.1-flash-1214", path=unavail, now=now)

    # 掉缓存且平台日志暂未可见 → 依然立即触发同步优化
    calls.clear()
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({}, None))
    cache_alert = {
        "alert_id": "a-cache-1",
        "ts": _iso(now - 1),
        "station": "a6api",
        "provider": "a6api",
        "model": "glm-5.4",
        "status": 200,
        "reason": "a6api_cache_drop",
        "request_id": "rid-c3",
        "burst_request_ids": ["rid-c1", "rid-c2", "rid-c3"],
        "detail": "prompt=50000 cache=2000 hit=4.0%",
    }
    r_cache = ra.investigate(cache_alert, state_dir=tmp_path, wait_s=0, balance=False, unavailable_path=unavail, now=now)
    assert r_cache["classification"] == "a6api_cache_drop"
    assert r_cache["remediation"]["action"] == "anomaly_sync_optimized"
    assert r_cache["remediation"]["sync_optimize"]["ok"] is True
    assert calls == [
        ["refresh-channels", "--models", "glm-5.4"],
        ["apply", "--allow-create", "--demand-window", "0", "--models", "glm-5.4", "--account", "default"],
    ]


def test_single_supplier_cooling_offline_bypasses_5min_cooldown_and_recovers_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """单供应商精简池遇「固定商家冷却中」：即使距上次优化仅 30 秒（<5min 常规冷却），也走 20s 紧急恢复并允许移出故障渠。"""
    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({rids[0]: {"channel_id": 6139, "model_name": "glm-5.4", "type": 5}}, None))

    now = 1_780_050_000.0
    unavail = tmp_path / "unavailable.json"
    channels = tmp_path / "channels.json"
    channels.write_text(json.dumps([
        {"model_name": "glm-5.4", "channel_id": 6139, "listing_availability": 1, "success_rate_24h": 9800, "recent_success_rate": 9800, "sample_count": 100, "observed_at": now},
        {"model_name": "glm-5.4", "channel_id": 7986, "listing_availability": 1, "success_rate_24h": 9800, "recent_success_rate": 9800, "sample_count": 100, "observed_at": now},
    ]), encoding="utf-8")
    # 模拟 30 秒前刚做过常规优化（<300s 常规冷却，但 >20s 紧急恢复防抖）
    ra._write_remediation_state(tmp_path, {"sync_opt:glm-5.4": now - 30.0}, now=now)

    alert = {
        "alert_id": "a-cooling-1",
        "ts": _iso(now - 1),
        "station": "a6api",
        "provider": "a6api",
        "model": "glm-5.4",
        "status": 503,
        "reason": "channel_offline",
        "detail": "固定商家冷却中，本次不会请求上游",
        "request_id": "req-cool-1",
    }
    row = ra.investigate(
        alert, state_dir=tmp_path, wait_s=0, balance=False,
        unavailable_path=unavail, channels_path=channels, now=now,
    )
    rem = row["remediation"]
    assert rem["action"] == "offline_sync_optimized"
    assert rem["blacklisted"] is True
    assert rem["sync_optimize"]["ok"] is True
    assert 6139 in ch_health.load_unavailable_channels("glm-5.4", path=unavail, now=now)
    assert any("--demand-window" in c and "0" in c for c in calls)


def test_passive_scan_detects_slow_cache_drop_and_price_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """drain() 被动旁路扫描覆盖：usage.jsonl 速度慢/掉缓存 + charge_snapshot 标价变动（触发重优化且不拉黑）。"""
    now = 1_780_030_000.0
    channels_path = tmp_path / "a6api.channels.json"
    _write_channels_snapshot(
        channels_path,
        [
            {
                "model_name": "deepseek-v4.1-flash-1214",
                "channel_id": 5887,
                "input_price_micros": 1000,
                "cache_read_price_micros": 200,
                "cache_hit_rate": 0.80,
                "observed_at": _iso(now - 600),
            },
            {
                "model_name": "glm-5.4",
                "channel_id": 3568,
                "input_price_micros": 2000,
                "cache_read_price_micros": 400,
                "cache_hit_rate": 0.85,
                "observed_at": _iso(now - 600),
            },
        ],
    )

    # 1. usage.jsonl：glm-5.4 真实流式速度极慢（ttft 48s / 68s 总耗时，非暂存缓冲）+ 掉缓存（hit 10%）；
    #    gpt-6.2-sol 模拟 relay a6apiStageSse 暂存工具调用轮（ttft≈ms=85s, prompt=300k）绝不误报慢速！
    usage_path = tmp_path / "usage.jsonl"
    usage_rows = [
        {"t": now - 120, "provider": "a6api", "model": "glm-5.4", "status": 200, "ttft_ms": 48000, "ms": 68000, "in": 45000, "cache_read": 5000, "out": 100},
        {"t": now - 90, "provider": "a6api", "model": "glm-5.4", "status": 200, "ttft_ms": 52000, "ms": 74000, "in": 46000, "cache_read": 4000, "out": 120},
        {"t": now - 60, "provider": "a6api", "model": "glm-5.4", "status": 200, "ttft_ms": 46000, "ms": 66000, "in": 44000, "cache_read": 6000, "out": 110},
        {"t": now - 30, "provider": "a6api", "model": "glm-5.4", "status": 200, "ttft_ms": 50000, "ms": 70000, "in": 47000, "cache_read": 3000, "out": 100},
        # relay 暂存工具调用轮 + 300k 超大上下文：不应误报 slow_speed
        {"t": now - 100, "provider": "a6api", "model": "gpt-6.2-sol", "status": 200, "ttft_ms": 85000, "ms": 85200, "first_reasoning_ms": 85000, "in": 100000, "cache_read": 200000, "out": 200},
        {"t": now - 80, "provider": "a6api", "model": "gpt-6.2-sol", "status": 200, "ttft_ms": 92000, "ms": 92150, "first_reasoning_ms": 92000, "in": 100000, "cache_read": 200000, "out": 220},
        {"t": now - 60, "provider": "a6api", "model": "gpt-6.2-sol", "status": 200, "ttft_ms": 78000, "ms": 78100, "first_reasoning_ms": 78000, "in": 100000, "cache_read": 200000, "out": 180},
        {"t": now - 40, "provider": "a6api", "model": "gpt-6.2-sol", "status": 200, "ttft_ms": 30000, "ms": 30050, "first_reasoning_ms": 90, "in": 2000, "cache_read": 100000, "out": 80},
    ]
    usage_path.write_text("\n".join(json.dumps(r) for r in usage_rows) + "\n", encoding="utf-8")

    # 2. charge_snapshot.json：#5887 实结挂牌价从 1000 变至 2500（触发重刷新优化，绝不拉黑）
    cs_path = tmp_path / "charge_snapshot.json"
    cs_doc = {
        "schema_version": 1,
        "stations": {
            "a6api": {
                "rows": [
                    {
                        "type": 2,
                        "created_at": now - 180,
                        "model_name": "deepseek-v4.1-flash-1214",
                        "channel": 5887,
                        "prompt_tokens": 50000,
                        "quota": 200,
                        "other": json.dumps({"marketplace_price_input_micros": 2500}),
                    },
                    {
                        "type": 2,
                        "created_at": now - 120,
                        "model_name": "deepseek-v4.1-flash-1214",
                        "channel": 5887,
                        "prompt_tokens": 50000,
                        "quota": 210,
                        "other": json.dumps({"marketplace_price_input_micros": 2600}),
                    },
                ]
            }
        },
    }
    cs_path.write_text(json.dumps(cs_doc), encoding="utf-8")

    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])

    unavail = tmp_path / "unavailable.json"
    out = ra.drain(
        state_dir=tmp_path,
        now=now,
        usage_jsonl=usage_path,
        charge_snapshot=cs_path,
        channels_path=channels_path,
        unavailable_path=unavail,
    )
    assert out["passive_anomalies"] >= 3
    opt_models = {item["model"] for item in out["sync_optimizations"] if item.get("ok")}
    assert opt_models == {"glm-5.4", "deepseek-v4.1-flash-1214"}
    assert "gpt-6.2-sol" not in opt_models
    # 标价变动绝不拉黑渠道（由 channel_ranker 按最新价重排）
    assert ch_health.load_unavailable_channels("deepseek-v4.1-flash-1214", path=unavail, now=now) == set()

    # 下一拍（60s 后）命中去重水印/冷却，不再重复触发也不重复刷日志
    calls.clear()
    out2 = ra.drain(
        state_dir=tmp_path,
        now=now + 60,
        usage_jsonl=usage_path,
        charge_snapshot=cs_path,
        channels_path=channels_path,
        unavailable_path=unavail,
    )
    assert calls == []
    assert all(item.get("reason") == "cooldown" for item in out2["sync_optimizations"])


def test_apply_busy_does_not_burn_cooldown_and_kill_switch_respected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """遇 apply_busy 不消耗 5 分钟冷却；MAGPIE_A6_ROUTE_APPLY=0 立即停写。"""
    now = 1_780_040_000.0
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok") if args[0] == "refresh-channels" else (False, "apply_busy"))
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)

    res_busy = ra._sync_optimize_model("glm-5.4", reason="test_busy", root=tmp_path, now=now, force_refresh=True)
    assert res_busy["ok"] is False
    assert "apply_busy" in res_busy["reason"]

    # 紧接着重试应当允许执行（未被冷却锁死）
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    res_retry = ra._sync_optimize_model("glm-5.4", reason="test_retry", root=tmp_path, now=now + 10, force_refresh=True)
    assert res_retry["ok"] is True

    # 急停开关生效
    monkeypatch.setenv("MAGPIE_A6_ROUTE_APPLY", "0")
    res_off = ra._sync_optimize_model("kimi-k3.1-pro", reason="test_off", root=tmp_path, now=now + 20, force_refresh=True)
    assert res_off["ok"] is False
    assert res_off["reason"] == "apply_disabled"


def test_sync_optimize_refreshes_single_model_charge_snapshot_for_perf_anomalies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """慢速/掉缓存/涨价触发同步优化时，自动单模型增量刷新 charge_snapshot.json 且保留其它模型历史行。"""
    now = 1_780_050_000.0
    cs_path = tmp_path / "charge_snapshot.json"
    cs_path.write_text(
        json.dumps({
            "schema_version": 1,
            "stations": {
                "a6api": {
                    "rows": [
                        {"type": 2, "model_name": "glm-5.4", "channel": 3568, "created_at": now - 100},
                        {"type": 2, "model_name": "deepseek-v4.1-flash-1214", "channel": 5244, "created_at": now - 100},
                    ]
                }
            },
        }),
        encoding="utf-8",
    )
    # 令文件 mtime 老于 SYNC_OPT_CHARGE_FRESH_S，允许刷新
    import os
    os.utime(cs_path, (now - 300, now - 300))

    from engine import a6api_accounts as acc, a6api_scope as scope
    fake_acct = acc.A6ApiAccount(id="default", label="default", console_api_key="tok", console_uid="1", enabled=True)
    monkeypatch.setattr(acc, "load_accounts", lambda: (fake_acct,))
    monkeypatch.setattr(
        scope,
        "fetch_model_rows_many",
        lambda base, key, uid, models, since_ts=0, console_token="": (
            [{"type": 2, "model_name": models[0], "channel": 7947, "created_at": now - 30}],
            {},
        ),
    )

    ok, reason = ra._refresh_model_charge_snapshot("deepseek-v4.1-flash-1214", root=tmp_path, now=now)
    assert ok is True
    assert reason == "merged:1"
    merged_rows = json.loads(cs_path.read_text(encoding="utf-8"))["stations"]["a6api"]["rows"]
    models_and_cids = {(r["model_name"], r["channel"]) for r in merged_rows}
    # 其它模型 glm-5.4 原样保留；deepseek-v4.1-flash-1214 近 2h 行更新为最新拉取结果
    assert ("glm-5.4", 3568) in models_and_cids
    assert ("deepseek-v4.1-flash-1214", 7947) in models_and_cids
    assert ("deepseek-v4.1-flash-1214", 5244) not in models_and_cids
