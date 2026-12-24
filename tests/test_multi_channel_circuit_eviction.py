"""多渠道突发熔断风控与剩余池宽保护回归测试。"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from engine import a6api_pool_ops_channel_health as ch_health
from engine.cli import a6api_route_alert as ra


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S+0800", time.localtime(ts))


def _write_channels_snapshot(path: Path, model: str, rows: list[dict]) -> None:
    payload = [{"model_name": model, "listing_availability": 1, **row} for row in rows]
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_multi_channel_burst_evicts_tripped_channels_and_spares_subthreshold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """多渠道突发中仅达熔断阈值（≥3）的渠道被临时移出池子，偶发渠道（<3）保留。"""
    model = "deepseek-v4.1-flash-1214"
    now = 1_797_865_000.0
    unavail = tmp_path / "unavailable.json"
    channels = tmp_path / "a6api.channels.json"
    _write_channels_snapshot(
        channels,
        model,
        [{"channel_id": cid} for cid in (7986, 7896, 7947, 5243, 5244, 6001)],
    )

    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default", "comicchang"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: True)

    mapping = {
        **{f"rid-a{i}": {"channel_id": 7986, "model_name": model, "type": 5} for i in range(5)},
        **{f"rid-b{i}": {"channel_id": 7896, "model_name": model, "type": 5} for i in range(3)},
        "rid-c0": {"channel_id": 7947, "model_name": model, "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: mapping[r] for r in rids if r in mapping}, None))

    alert = {
        "alert_id": "a-multi-trip-1",
        "ts": _iso(now - 3),
        "station": "a6api",
        "provider": "a6api",
        "model": model,
        "status": 400,
        "reason": "stream_mid_failure",
        "request_id": "rid-a4",
        "burst_request_ids": list(mapping.keys()),
    }
    res = ra.investigate(
        alert,
        state_dir=tmp_path,
        wait_s=0,
        balance=False,
        unavailable_path=unavail,
        channels_path=channels,
        now=now,
        investigator="drain",
    )
    rem = res["remediation"]
    assert rem["action"] == "multi_channel_circuit_evicted"
    assert rem["blacklisted_channels"] == [7986, 7896]
    assert rem["skipped_for_pool_width"] == []
    assert rem["remaining_candidates"] == 4
    assert rem["evicted"] is True
    assert ch_health.load_unavailable_channels(model, path=unavail, now=now) == {7986, 7896}
    assert calls[0] == ["refresh-channels", "--models", model]
    assert len(calls) == 3  # refresh + 2 accounts apply


def test_multi_channel_circuit_respects_min_remaining_pool_width(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """剩余可用候选池宽逼近下限（2）时只移出重灾渠道，禁止把池宽打穿。"""
    model = "narrow-model"
    now = 1_797_865_500.0
    unavail = tmp_path / "unavailable.json"
    channels = tmp_path / "a6api.channels.json"
    # 快照共 5 行，但 2 行已禁用/下架，实际可用候选仅 3 条（7986, 7896, 5243）
    _write_channels_snapshot(
        channels,
        model,
        [
            {"channel_id": 7986},
            {"channel_id": 7896},
            {"channel_id": 5243},
            {"channel_id": 9001, "supplier_channel_disabled": True},
            {"channel_id": 9002, "listing_availability": 0},
        ],
    )

    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: True)

    mapping = {
        **{f"rid-hi-{i}": {"channel_id": 7986, "model_name": model, "type": 5} for i in range(8)},
        **{f"rid-lo-{i}": {"channel_id": 7896, "model_name": model, "type": 5} for i in range(4)},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: mapping[r] for r in rids if r in mapping}, None))

    alert = {
        "alert_id": "a-width-guard-1",
        "ts": _iso(now - 2),
        "station": "a6api",
        "provider": "a6api",
        "model": model,
        "status": 400,
        "reason": "stream_mid_failure",
        "request_id": "rid-hi-7",
        "burst_request_ids": list(mapping.keys()),
    }
    res = ra.investigate(
        alert,
        state_dir=tmp_path,
        wait_s=0,
        balance=False,
        unavailable_path=unavail,
        channels_path=channels,
        now=now,
        investigator="drain",
    )
    rem = res["remediation"]
    assert rem["action"] == "multi_channel_circuit_evicted"
    # 7986（8 次）优先被移出；若再移出 7896 会只剩 1 条，故必须保留
    assert rem["blacklisted_channels"] == [7986]
    assert rem["skipped_for_pool_width"] == [7896]
    assert rem["remaining_candidates"] == 2
    assert rem["pool_width_guard_reason"] == "min_pool_width_reached"
    assert ch_health.load_unavailable_channels(model, path=unavail, now=now) == {7986}


def test_multi_channel_circuit_fails_closed_when_snapshot_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """市场快照缺失该模型候选（无法核验池宽）时 fail-closed 不拉黑，仅走非破坏同步优化。"""
    model = "unknown-snapshot-model"
    now = 1_797_866_000.0
    unavail = tmp_path / "unavailable.json"
    channels = tmp_path / "empty.channels.json"
    channels.write_text("[]", encoding="utf-8")

    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: True)

    mapping = {
        **{f"rid-x-{i}": {"channel_id": 1001, "model_name": model, "type": 5} for i in range(4)},
        **{f"rid-y-{i}": {"channel_id": 1002, "model_name": model, "type": 5} for i in range(4)},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: mapping[r] for r in rids if r in mapping}, None))

    alert = {
        "alert_id": "a-missing-snap-1",
        "ts": _iso(now - 2),
        "station": "a6api",
        "provider": "a6api",
        "model": model,
        "status": 502,
        "reason": "upstream_status",
        "request_id": "rid-x-3",
        "burst_request_ids": list(mapping.keys()),
    }
    res = ra.investigate(
        alert,
        state_dir=tmp_path,
        wait_s=0,
        balance=False,
        unavailable_path=unavail,
        channels_path=channels,
        now=now,
        investigator="drain",
    )
    rem = res["remediation"]
    assert rem["action"] == "multi_channel_sync_optimized"
    assert rem["skipped_for_pool_width"] == [1001, 1002]
    assert rem["pool_width_guard_reason"] == "snapshot_unavailable"
    assert ch_health.load_unavailable_channels(model, path=unavail, now=now) == set()


def test_failed_sync_optimize_does_not_poison_cooldown_for_drain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """无控制台凭据导致的 apply exit_2 失败不得消耗 5 分钟冷却，避免阻断持凭据的 drain。"""
    now = 1_797_866_500.0
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(
        ra,
        "_run_route_pin_cmd",
        lambda args, timeout_s=90: (False, "exit_2:a6api_route_pin apply: exit 2"),
    )
    res_fail = ra._sync_optimize_model("deepseek-v4.1-flash-1214", reason="test_nocred", root=tmp_path, now=now, force_refresh=True)
    assert res_fail["ok"] is False

    # 30 秒后持凭据进程重试应立即允许执行，而非命中 cooldown
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    res_ok = ra._sync_optimize_model("deepseek-v4.1-flash-1214", reason="test_drain", root=tmp_path, now=now + 30, force_refresh=True)
    assert res_ok["ok"] is True
    assert res_ok["reason"] == "applied"


def test_tiered_blacklist_ttl_escalates_on_repeat_offense_and_resets_after_quiet_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """分级递进封禁：首犯 5m → 封禁期内不误升级 → 解禁后再犯升 10m → 再犯升 30m 封顶 → 静默 >2h 重置回 5m。"""
    model = "deepseek-v4.1-flash-1214"
    unavail = tmp_path / "unavailable.json"
    t0 = 1_797_920_000.0

    # 1. 首次触发：1 档 5 分钟（300s）
    ttl1, tier1 = ch_health.record_tiered_unavailable_channel(
        model, 7986, path=unavail, now=t0, reason="multi_channel_circuit", errors=4,
    )
    assert (ttl1, tier1) == (300.0, 1)
    assert 7986 in ch_health.load_unavailable_channels(model, path=unavail, now=t0 + 290)
    assert 7986 not in ch_health.load_unavailable_channels(model, path=unavail, now=t0 + 305)

    # 2. 同一次仍在封禁期内（t0+30 < t0+300）重复告警：不误升级、不滑动延寿原到期时间
    exp_before = json.loads(unavail.read_text(encoding="utf-8"))["models"][model]["7986"]
    ttl_mid, tier_mid = ch_health.record_tiered_unavailable_channel(
        model, 7986, path=unavail, now=t0 + 30, reason="multi_channel_circuit", errors=5,
    )
    assert (ttl_mid, tier_mid) == (300.0, 1)
    assert json.loads(unavail.read_text(encoding="utf-8"))["models"][model]["7986"] == exp_before

    # 3. 5 分钟解禁回池后再次故障（t1 = t0 + 400）：升至 2 档 10 分钟（600s）
    t1 = t0 + 400
    ttl2, tier2 = ch_health.record_tiered_unavailable_channel(
        model, 7986, path=unavail, now=t1, reason="multi_channel_circuit", errors=4,
    )
    assert (ttl2, tier2) == (600.0, 2)
    assert 7986 in ch_health.load_unavailable_channels(model, path=unavail, now=t1 + 590)
    assert 7986 not in ch_health.load_unavailable_channels(model, path=unavail, now=t1 + 605)

    # 4. 10 分钟解禁回池后第 3 次故障（t2 = t1 + 700）：升至 3 档 30 分钟（1800s）
    t2 = t1 + 700
    ttl3, tier3 = ch_health.record_tiered_unavailable_channel(
        model, 7986, path=unavail, now=t2, reason="multi_channel_circuit", errors=6,
    )
    assert (ttl3, tier3) == (1800.0, 3)
    assert 7986 in ch_health.load_unavailable_channels(model, path=unavail, now=t2 + 1790)

    # 5. 第 4 次再犯（t3 = t2 + 1900）：保持 30 分钟封顶
    t3 = t2 + 1900
    ttl4, tier4 = ch_health.record_tiered_unavailable_channel(
        model, 7986, path=unavail, now=t3, reason="multi_channel_circuit", errors=6,
    )
    assert (ttl4, tier4) == (1800.0, 3)

    # 6. 上次封禁结束后安静超过 2 小时（t4 = t3 + 1800 + 7205）：重置回 1 档 5 分钟
    t4 = t3 + 1800 + 7205
    ttl_reset, tier_reset = ch_health.record_tiered_unavailable_channel(
        model, 7986, path=unavail, now=t4, reason="multi_channel_circuit", errors=3,
    )
    assert (ttl_reset, tier_reset) == (300.0, 1)

    # 7. 端到端通过 investigate 触发多渠道熔断，首轮返回 ttl_s=300 与 channel_tiers={"7986": 1}
    channels = tmp_path / "a6api.channels.json"
    _write_channels_snapshot(channels, model, [{"channel_id": cid} for cid in (7986, 7896, 5243, 5244)])
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: True)
    mapping = {
        **{f"r-a-{i}": {"channel_id": 7896, "model_name": model, "type": 5} for i in range(4)},
        "r-b-0": {"channel_id": 5243, "model_name": model, "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: mapping[r] for r in rids if r in mapping}, None))
    alert = {
        "alert_id": "a-tier-1",
        "ts": _iso(t4 + 10),
        "station": "a6api",
        "provider": "a6api",
        "model": model,
        "status": 400,
        "reason": "stream_mid_failure",
        "request_id": "r-a-3",
        "burst_request_ids": list(mapping.keys()),
    }
    res = ra.investigate(
        alert, state_dir=tmp_path, wait_s=0, balance=False,
        unavailable_path=unavail, channels_path=channels, now=t4 + 12, investigator="drain",
    )
    rem = res["remediation"]
    assert rem["action"] == "multi_channel_circuit_evicted"
    assert rem["ttl_s"] == 300
    assert rem["channel_tiers"] == {"7896": 1}


def test_drain_price_change_triggers_reopt_without_blacklisting_and_dedups_stale_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """drain() 标价变动仅驱动一次刷新重排、永不拉黑渠道，且按账单时间戳去重不重复空转。"""
    model = "deepseek-v4.1-flash-1214"
    t0 = 1_797_930_000.0
    unavail = tmp_path / "unavail.json"
    channels = tmp_path / "a6api.channels.json"
    channels.write_text(
        json.dumps([
            {"model_name": model, "channel_id": 7986, "listing_availability": 1, "input_price_micros": 1000, "observed_at": _iso(t0 - 60)},
        ]),
        encoding="utf-8",
    )
    cs_path = tmp_path / "charge_snapshot.json"

    def _write_cs(row_ts: float) -> None:
        cs_path.write_text(
            json.dumps({
                "schema_version": 1,
                "stations": {
                    "a6api": {
                        "rows": [
                            {"type": 2, "created_at": row_ts - 10, "model_name": model, "channel": 7986, "prompt_tokens": 50000, "quota": 200, "other": json.dumps({"marketplace_price_input_micros": 2500})},
                            {"type": 2, "created_at": row_ts, "model_name": model, "channel": 7986, "prompt_tokens": 50000, "quota": 210, "other": json.dumps({"marketplace_price_input_micros": 2600})},
                        ]
                    }
                },
            }),
            encoding="utf-8",
        )

    calls: list[list[str]] = []
    monkeypatch.delenv("MAGPIE_A6_ROUTE_APPLY", raising=False)
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (calls.append(list(args)), (True, "ok"))[1])

    _write_cs(t0 - 30)
    out1 = ra.drain(state_dir=tmp_path, now=t0, charge_snapshot=cs_path, channels_path=channels, unavailable_path=unavail)
    assert any(item.get("ok") and item.get("model") == model for item in out1["sync_optimizations"])
    assert any(c[0] == "refresh-channels" for c in calls)
    assert any(c[0] == "apply" for c in calls)
    assert ch_health.load_unavailable_channels(model, path=unavail, now=t0) == set()
    assert not unavail.exists()

    # 60s 后与 360s 后（即使超过 5m 冷却）：同一批旧账单（t0-30）不得重复触发刷新重排，也不拉黑
    calls.clear()
    out2 = ra.drain(state_dir=tmp_path, now=t0 + 60, charge_snapshot=cs_path, channels_path=channels, unavailable_path=unavail)
    out3 = ra.drain(state_dir=tmp_path, now=t0 + 360, charge_snapshot=cs_path, channels_path=channels, unavailable_path=unavail)
    assert calls == []
    assert out2["sync_optimizations"] == []
    assert out3["sync_optimizations"] == []
    assert ch_health.load_unavailable_channels(model, path=unavail, now=t0 + 360) == set()

    # 420s 时出现更新时间戳的调价账单（t0+400）：再次触发一次刷新重排，仍不拉黑
    _write_cs(t0 + 400)
    out4 = ra.drain(state_dir=tmp_path, now=t0 + 420, charge_snapshot=cs_path, channels_path=channels, unavailable_path=unavail)
    assert any(item.get("ok") and item.get("model") == model for item in out4["sync_optimizations"])
    assert any(c[0] == "refresh-channels" for c in calls)
    assert ch_health.load_unavailable_channels(model, path=unavail, now=t0 + 420) == set()


