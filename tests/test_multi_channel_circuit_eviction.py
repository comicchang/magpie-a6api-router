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
