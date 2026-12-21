"""回归测试：A6API type=5 smart_route_attempts 渠道归因解析 & relay 缺凭据交接给 drain。"""
from __future__ import annotations

import datetime as _dt
import json
import sys
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
if str(PLUGIN_ROOT) not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT))

from engine import a6api_pool_ops_channel_health as ch_health
from engine import a6api_recent_perf as recent_perf
from engine import billing_event_norm as ben
from engine import route_alerts
from engine.cli import a6api_quarantine as aq
from engine.cli import a6api_route_alert as ra


def _iso(ts: float) -> str:
    return _dt.datetime.fromtimestamp(ts, tz=_dt.timezone.utc).isoformat()


def test_billing_event_norm_extracts_smart_route_attempts() -> None:
    single_row = {
        "id": 10,
        "request_id": "rid-single",
        "type": 5,
        "channel": 0,
        "model_name": "deepseek-v4.1-flash-1214",
        "quota": 0,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "created_at": 1797781525,
        "content": "请求失败，请查看错误码和 Request ID。",
        "other": json.dumps({
            "smart_route_attempts": [
                {"channel_id": 7950, "status_code": 502, "error_code": "upstream_error"},
            ]
        }),
    }
    ev_single = ben.normalize_charge_event(single_row, station_id="a6api", event_id="ev-1")
    assert ev_single["channel_id"] == 7950
    assert ev_single["evidence_ref"]["failure"] is True
    assert ev_single["evidence_ref"]["attempted_channel_ids"] == [7950]

    multi_row = dict(
        single_row,
        id=11,
        request_id="rid-multi",
        other=json.dumps({
            "smart_route_attempts": [
                {"channel_id": 7950, "status_code": 502},
                {"channel_id": 7947, "status_code": 502},
                {"channel_id": 7950, "status_code": 502},
            ]
        }),
    )
    ev_multi = ben.normalize_charge_event(multi_row, station_id="a6api", event_id="ev-2")
    assert ev_multi["channel_id"] is None
    assert ev_multi["evidence_ref"]["attempted_channel_ids"] == [7950, 7947]

    actual_row = dict(
        single_row,
        id=12,
        type=2,
        quota=14,
        other=json.dumps({"actual_channel_id": 7947}),
    )
    ev_actual = ben.normalize_charge_event(actual_row, station_id="a6api", event_id="ev-3")
    assert ev_actual["channel_id"] == 7947


def test_recent_perf_and_quarantine_extract_smart_route_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    single = {
        "request_id": "rid-s1",
        "channel": 0,
        "channel_name": "",
        "model_name": "deepseek-v4.1-flash-1214",
        "type": 5,
        "other": json.dumps({"smart_route_attempts": [{"channel_id": 7950}]}),
    }
    multi = {
        "request_id": "rid-m1",
        "channel": 0,
        "channel_name": "",
        "model_name": "deepseek-v4.1-flash-1214",
        "type": 5,
        "other": json.dumps({"smart_route_attempts": [{"channel_id": 7950}, {"channel_id": 7947}]}),
    }
    assert recent_perf._channel_id(single) == 7950
    assert recent_perf._channel_id(multi) is None

    assert aq._extract_row_channel_id(single) == 7950
    assert aq._extract_row_attempted_channel_ids(single) == [7950]
    assert aq._extract_row_channel_id(multi) is None
    assert aq._extract_row_attempted_channel_ids(multi) == [7950, 7947]

    monkeypatch.setattr(aq, "_request", lambda *a, **kw: {"data": {"items": [single, multi]}})
    resolved = aq.resolve_channels(["rid-s1", "rid-m1"], base="https://example.test", sess="tok", uid="1")
    assert resolved["rid-s1"]["channel_id"] == 7950
    assert resolved["rid-s1"]["attempted_channel_ids"] == [7950]
    assert resolved["rid-m1"]["channel_id"] is None
    assert resolved["rid-m1"]["attempted_channel_ids"] == [7950, 7947]


def test_relay_missing_creds_hands_off_to_drain_without_looping(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now = 1_797_780_000.0
    alert = {
        "alert_id": "alert-cf-1",
        "ts": _iso(now - 10),
        "station": "a6api",
        "provider": "a6api",
        "model": "deepseek-v4.1-flash-1214",
        "wire": "deepseek-v4.1-flash-1214",
        "status": 200,
        "reason": "stream_mid_failure",
        "request_id": "rid-cf-1",
        "burst_request_ids": ["rid-cf-0", "rid-cf-1"],
    }
    alerts_file = route_alerts.alerts_path(tmp_path)
    alerts_file.write_text(json.dumps(alert) + "\n", encoding="utf-8")

    # 1. relay 即时调查无 console 凭据：落 deferred_to_drain，不调 route_pin，且不永久占掉 pending 席位
    route_pin_calls: list[list[str]] = []
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (route_pin_calls.append(list(args)), (True, "ok"))[1])
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({}, "缺凭据（账号 'default'）：环境变量 A6API_CONSOLE_TOKEN, A6API_CONSOLE_UID 未设置或为空"))

    relay_row = ra.investigate(alert, state_dir=tmp_path, wait_s=0, balance=False, now=now)
    assert relay_row["investigator"] == "relay_alert"
    assert relay_row["classification"] == "attribution_error"
    assert relay_row["remediation"]["action"] == "deferred_to_drain"
    assert route_pin_calls == []

    # 3 秒后 pending_alerts 仍应包含该告警（等待持凭据的 drain 接手）
    invs = route_alerts.read_jsonl(route_alerts.investigations_path(tmp_path))
    pending = route_alerts.pending_alerts(
        [alert], invs, now=now, grace_s=90.0, deferred_grace_s=ra.DEFERRED_DRAIN_MIN_AGE_S
    )
    assert [p["alert_id"] for p in pending] == ["alert-cf-1"]

    # 2. A6API Router drain 持凭据接手：多渠道双拒 [7950, 7947] → 归类 channel_attributed + 走多渠道分支不误杀单渠道
    unavail = tmp_path / "unavailable.json"
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: True)
    monkeypatch.setattr(
        ra,
        "_resolve_batch",
        lambda rids: (
            {
                r: {
                    "channel_id": None,
                    "attempted_channel_ids": [7950, 7947],
                    "model_name": "deepseek-v4.1-flash-1214",
                    "type": 5,
                }
                for r in rids
            },
            None,
        ),
    )
    drain_res = ra.drain(
        state_dir=tmp_path, wait_s=0, balance=False, passive_scan=False,
        unavailable_path=unavail, now=now + 5,
    )
    assert drain_res["processed"] == 1
    assert drain_res["pending"] == 0

    invs_after = route_alerts.read_jsonl(route_alerts.investigations_path(tmp_path))
    drain_row = invs_after[-1]
    assert drain_row["investigator"] == "drain"
    assert drain_row["classification"] == "channel_attributed"
    assert drain_row["attribution"]["attempted_channel_ids"] == [7950, 7947]
    assert drain_row["remediation"]["action"] == "multi_channel_sync_optimized"
    assert not ch_health.load_unavailable_channels("deepseek-v4.1-flash-1214", path=unavail, now=now + 5)


def test_drain_missing_creds_terminates_without_infinite_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now = 1_797_780_100.0
    alert = {
        "alert_id": "alert-drain-nocred",
        "ts": _iso(now - 20),
        "station": "a6api",
        "provider": "a6api",
        "model": "deepseek-v4.1-flash-1214",
        "status": 200,
        "reason": "stream_mid_failure",
        "request_id": "rid-nc-1",
        "deferred": True,
    }
    route_alerts.alerts_path(tmp_path).write_text(json.dumps(alert) + "\n", encoding="utf-8")
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({}, "缺凭据（账号 'default'）：A6API_CONSOLE_TOKEN"))
    res1 = ra.drain(state_dir=tmp_path, wait_s=0, balance=False, passive_scan=False, now=now)
    assert res1["processed"] == 1
    assert res1["pending"] == 0
    res2 = ra.drain(state_dir=tmp_path, wait_s=0, balance=False, passive_scan=False, now=now + 60)
    assert res2["processed"] == 0
