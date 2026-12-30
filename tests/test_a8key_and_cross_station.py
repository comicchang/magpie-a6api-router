"""Tests for a8key (9key) protocol adapter and cross-station group ranker."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
if str(PLUGIN_ROOT) not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT))

from engine import a8key_adapter, billing_adapter, cross_station_ranker  # noqa: E402


def _make_market_row(
    *,
    cid: int,
    lid: int,
    sid: int,
    model: str = "gpt-6.2-sol",
    in_micros: int = 10000,
    out_micros: int = 50000,
    cr_micros: int = 500,
    cw_micros: int = 12500,
    hit_bps: int | None = 8800,
    ttft_ms: int | None = 4500,
    tps: float | None = 45.0,
    succ_bps: int = 9920,
    calls_24h: int = 500,
    circuit_state: str = "",
) -> dict:
    return {
        "listing_id": lid,
        "channel_id": cid,
        "supplier_id": sid,
        "model_name": model,
        "charge_type": "per_token",
        "pricing_unit": "per_1m_tokens",
        "input_price_micros": in_micros,
        "output_price_micros": out_micros,
        "cache_read_price_micros": cr_micros,
        "cache_write_price_micros": cw_micros,
        "per_request_price_micros": 0,
        "peak_follow": False,
        "cache_hit_rate_24h": hit_bps,
        "success_rate_24h": succ_bps,
        "success_rate_7d": succ_bps,
        "recent_success_rate": succ_bps,
        "p50_ttft_ms": ttft_ms,
        "ttft_samples": 120 if ttft_ms is not None else 0,
        "throughput_tps": tps,
        "calls_24h": calls_24h,
        "last_success_at": 1798620000,
        "circuit_state": circuit_state,
        "user_channel_disabled": False,
        "description": "stable line",
    }


def test_a8key_client_auth_envelope_balance_and_model_casing() -> None:
    seen_calls: list[tuple[str, str, dict]] = []

    def fake_requester(method, url, headers, body):
        seen_calls.append((method, url, dict(headers)))
        if url.endswith("/api/status"):
            return 200, json.dumps({
                "success": True,
                "data": {
                    "api_base_url_v1": "https://api.example.test/v1",
                    "system_name": "DemoA8K",
                    "options": {"PaymentFxRateCNY": "6.7459", "QuotaPerUnit": "1000000"},
                },
            }), {}
        if url.endswith("/api/market/models"):
            return 200, json.dumps({
                "success": True,
                "data": [{"model_name": "MiniMax-M4", "listing_count": 55}],
            }), {}
        if "/api/market/channels/search" in url:
            assert "model=MiniMax-M4" in url
            assert "Authorization" not in headers
            return 200, json.dumps({
                "success": True,
                "data": {"items": [_make_market_row(cid=101, lid=9001, sid=20, model="MiniMax-M4", circuit_state="open")]},
            }), {}
        if url.endswith("/api/user/self"):
            assert headers.get("Authorization") == "Bearer uat_demo_token"
            assert "New-Api-User" not in headers
            return 200, json.dumps({"success": True, "data": {"balance": 1_250_000}}), {}
        if "/api/console/tokens" in url:
            return 200, json.dumps({
                "success": True,
                "data": {
                    "total": 2,
                    "items": [
                        {"id": 11, "name": "Free Key", "kind": "free", "status": 1, "key_last4": "aaaa"},
                        {"id": 22, "name": "Paid Key", "kind": "normal", "status": 1, "key_last4": "9999"},
                    ],
                },
            }), {}
        return 404, json.dumps({"success": False, "message": "not found"}), {}

    client = a8key_adapter.A8KeyClient(
        "https://9key.example",
        console_token="uat_demo_token",
        requester=fake_requester,
    )
    st = client.fetch_status()
    assert st.payment_fx_cny_per_usd == pytest.approx(6.7459)
    assert st.quota_per_unit == pytest.approx(1_000_000.0)

    assert client.resolve_model_name("minimax-m4") == "MiniMax-M4"
    rows = client.fetch_market_channels("minimax-m4", anonymous=True, canonical_model="minimax-m4")
    assert len(rows) == 1
    assert rows[0]["model_name"] == "minimax-m4"
    assert rows[0]["platform_model_name"] == "MiniMax-M4"
    assert rows[0]["pricing_currency"] == "USD"
    assert rows[0]["circuit_blocked"] is True

    bal = client.fetch_balance()
    assert bal.usd == pytest.approx(1.25)
    assert bal.source == "a8key.user.balance"

    # Must skip kind == "free" and pick the paid token
    assert client.find_token_id() == 22


def test_a8key_http200_success_false_and_version_conflict() -> None:
    def conflict_requester(method, url, headers, body):
        if "conflict200" in url:
            return 200, json.dumps({
                "success": False,
                "message": "version mismatch",
                "data": {"code": "config_version_conflict"},
            }), {}
        return 200, json.dumps({
            "success": False,
            "message": "rate limited",
            "data": {"code": "access_token_rate_limit_reached"},
        }), {"Retry-After": "12"}

    client = a8key_adapter.A8KeyClient("https://9key.example", console_token="uat_x", requester=conflict_requester)
    with pytest.raises(billing_adapter.ConfigVersionConflict):
        client._request("PUT", "/api/market/subscriptions/1/conflict200", body={})

    with pytest.raises(billing_adapter.ManualPoolApiError) as exc:
        client._request("GET", "/api/user/self")
    assert exc.value.code == "access_token_rate_limit_reached"
    assert exc.value.retry_after_s == pytest.approx(12.0)


def test_a8key_pool_writer_crud_and_readback() -> None:
    state = {
        "version": 3,
        "members": [{"channel_id": 500, "listing_id": 8500, "priority": 0, "route_effective": True}],
        "fallback_mode": "smart",
        "pins": [{"token_id": 22, "model_name": "gpt-6.2-sol", "channel_id": 500}],
    }

    def fake_requester(method, url, headers, body):
        if method == "GET" and url.endswith("/api/market/models"):
            return 200, json.dumps({"success": True, "data": [{"model_name": "gpt-6.2-sol"}]}), {}
        if method == "GET" and "/api/market/subscriptions?" in url:
            return 200, json.dumps({"success": True, "data": [{"id": 77, "model_name": "gpt-6.2-sol"}]}), {}
        if method == "GET" and url.endswith("/api/market/subscriptions/77"):
            return 200, json.dumps({
                "success": True,
                "data": {
                    "id": 77,
                    "token_id": 22,
                    "model_name": "gpt-6.2-sol",
                    "config_version": state["version"],
                    "sort_strategy": "price_asc",
                    "auto_pool_enabled": False,
                    "min_ratio": "",
                    "max_ratio": "",
                    "ratio_currency": "USD",
                    "min_cache_hit_rate_bps": None,
                    "fallback_mode": state["fallback_mode"],
                    "channels": list(state["members"]),
                },
            }), {}
        if method == "PUT" and url.endswith("/api/market/subscriptions/77/config"):
            assert body["expected_config_version"] == state["version"]
            state["version"] += 1
            state["fallback_mode"] = body["fallback_mode"]
            return 200, json.dumps({"success": True, "data": {"config_version": state["version"]}}), {}
        if method == "POST" and url.endswith("/api/market/subscriptions/members"):
            assert body == {"token_id": 22, "listing_id": 8600}
            state["members"].append({"channel_id": 600, "listing_id": 8600, "priority": 0, "route_effective": True})
            return 200, json.dumps({"success": True, "data": {}}), {}
        if method == "DELETE" and "/api/market/subscriptions/members?" in url:
            assert "token_id=22" in url and "listing_id=8500" in url
            state["members"] = [m for m in state["members"] if m["listing_id"] != 8500]
            return 200, json.dumps({"success": True, "data": {}}), {}
        if method == "GET" and "/api/market/pins?" in url:
            return 200, json.dumps({"success": True, "data": list(state["pins"])}), {}
        if method == "POST" and url.endswith("/api/market/unpin"):
            state["pins"] = [p for p in state["pins"] if p["model_name"] != body["model_name"]]
            return 200, json.dumps({"success": True, "data": {}}), {}
        return 404, json.dumps({"success": False, "message": f"unexpected {method} {url}"}), {}

    client = a8key_adapter.A8KeyClient("https://9key.example", console_token="uat_demo", requester=fake_requester)
    writer = a8key_adapter.A8KeyPoolWriter(client, token_id=22)
    assert isinstance(writer, billing_adapter.ManualPoolProtocol)

    rb_cfg = writer.write_config("gpt-6.2-sol", switches={"fallback_enabled": False}, expected_config_version=3)
    assert rb_cfg.ok is True
    assert rb_cfg.observed["config_version"] == 4
    assert rb_cfg.observed["switches"]["fallback_mode"] == "none"

    rb_add = writer.add_member("gpt-6.2-sol", 600, listing_id=8600)
    assert rb_add.ok is True
    assert rb_add.observed["members"] == [500, 600]

    rb_rem = writer.remove_member("gpt-6.2-sol", 500)
    assert rb_rem.ok is True
    assert rb_rem.observed["members"] == [600]

    rb_unpin = writer.unpin({"token_id": 22, "model_name": "gpt-6.2-sol"})
    assert rb_unpin.ok is True
    assert writer.audit_pins(model="gpt-6.2-sol") == []

    with pytest.raises(ValueError):
        client.disable_channel(500, reason="bad")


def test_cross_station_ranker_tiers_telemetry_gate_and_hysteresis() -> None:
    now_ts = 1798622000.0
    a6_rows = [
        a8key_adapter.normalize_market_row(
            _make_market_row(cid=1, lid=101, sid=10, in_micros=15000, out_micros=75000, cr_micros=750, hit_bps=8600),
            observed_at=now_ts,
        ),
        a8key_adapter.normalize_market_row(
            _make_market_row(cid=2, lid=102, sid=11, in_micros=15500, out_micros=77500, cr_micros=775, hit_bps=8500),
            observed_at=now_ts,
        ),
    ]
    k9_cheap_verified = [
        a8key_adapter.normalize_market_row(
            _make_market_row(cid=51, lid=501, sid=20, in_micros=9800, out_micros=49000, cr_micros=490, hit_bps=8900),
            observed_at=now_ts,
        ),
        a8key_adapter.normalize_market_row(
            _make_market_row(cid=52, lid=502, sid=21, in_micros=10000, out_micros=50000, cr_micros=500, hit_bps=8800),
            observed_at=now_ts,
        ),
        a8key_adapter.normalize_market_row(
            _make_market_row(cid=53, lid=503, sid=22, in_micros=10200, out_micros=51000, cr_micros=510, hit_bps=8800),
            observed_at=now_ts,
        ),
    ]
    k9_cheap_unverified = [
        a8key_adapter.normalize_market_row(
            _make_market_row(cid=61, lid=601, sid=30, in_micros=2000, out_micros=10000, cr_micros=100, cw_micros=2500, hit_bps=None, ttft_ms=None, tps=None),
            observed_at=now_ts,
        ),
    ]

    sc_a6 = cross_station_ranker.evaluate_station_rows("a6api", a6_rows, "gpt-6.2-sol", fx_cny_per_usd=6.67, now_ts=now_ts)
    sc_k9 = cross_station_ranker.evaluate_station_rows("9key", k9_cheap_verified, "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True)
    sc_k9_unver = cross_station_ranker.evaluate_station_rows("9key", k9_cheap_unverified, "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True)

    assert sc_a6.has_verified_telemetry is True
    assert sc_k9.has_verified_telemetry is True
    assert sc_k9_unver.has_verified_telemetry is False
    assert len(sc_k9.narrow_pool_target) <= 2

    members = ["a6apifree/gpt-6.2-sol", "9keyfree/gpt-6.2-sol", "workbuddy/gpt-6.2-sol", "a6api/gpt-6.2-sol", "9key/gpt-6.2-sol"]

    # 1. Unverified challenger must be blocked even if cheaper
    plan_blocked = cross_station_ranker.plan_group_order(
        "gpt-6.2-sol",
        members,
        {"a6api": sc_a6, "9key": sc_k9_unver},
        hysteresis_pct=0.15,
        min_consecutive_wins=1,
        require_telemetry=True,
    )
    assert plan_blocked.changed is False
    assert plan_blocked.telemetry_blocked is True
    assert plan_blocked.planned_members == tuple(members)

    # 2. Verified challenger with min_consecutive_wins=2 holds on round 1, promotes on round 2
    plan_r1 = cross_station_ranker.plan_group_order(
        "gpt-6.2-sol",
        members,
        {"a6api": sc_a6, "9key": sc_k9},
        hysteresis_pct=0.15,
        min_consecutive_wins=2,
    )
    assert plan_r1.changed is False
    assert plan_r1.streak_count == 1

    plan_r2 = cross_station_ranker.plan_group_order(
        "gpt-6.2-sol",
        members,
        {"a6api": sc_a6, "9key": sc_k9},
        hysteresis_pct=0.15,
        min_consecutive_wins=2,
        prev_streak={"winner": "9key", "count": 1},
    )
    assert plan_r2.changed is True
    # Tier order free -> subscription -> paid_relay strictly preserved!
    assert plan_r2.planned_members == (
        "a6apifree/gpt-6.2-sol",
        "9keyfree/gpt-6.2-sol",
        "workbuddy/gpt-6.2-sol",
        "9key/gpt-6.2-sol",
        "a6api/gpt-6.2-sol",
    )

    # 3. Low balance blocks promotion of an unfunded station even when verified & cheaper
    sc_k9_empty = cross_station_ranker.StationModelScore(**{
        **sc_k9.to_dict(),
        "balance_usd": 0.0,
    })
    plan_empty = cross_station_ranker.plan_group_order(
        "gpt-6.2-sol",
        members,
        {"a6api": sc_a6, "9key": sc_k9_empty},
        hysteresis_pct=0.15,
        min_consecutive_wins=1,
    )
    assert plan_empty.changed is False
    assert "low_balance" in plan_empty.reason

    # 4. Hysteresis deadband blocks tiny savings (< 15%)
    sc_k9_close = cross_station_ranker.StationModelScore(**{
        **sc_a6.to_dict(),
        "station_id": "9key",
        "pool_score_cny": sc_a6.pool_score_cny * 0.92,
    })
    plan_close = cross_station_ranker.plan_group_order(
        "gpt-6.2-sol",
        members,
        {"a6api": sc_a6, "9key": sc_k9_close},
        hysteresis_pct=0.15,
        min_consecutive_wins=1,
    )
    assert plan_close.changed is False
    assert "within_hysteresis" in plan_close.reason

    # 4. apply_group_plans_to_providers_doc updates only changed groups
    doc = {"providers": [], "groups": [{"id": "gpt-6.2-sol", "members": list(members)}]}
    updated, changes = cross_station_ranker.apply_group_plans_to_providers_doc(doc, [plan_r2])
    assert len(changes) == 1
    assert updated["groups"][0]["members"] == list(plan_r2.planned_members)


def test_distill_tag_is_rejected_by_channel_ranker() -> None:
    now_ts = 1798622000.0
    distill_row = a8key_adapter.normalize_market_row(
        {
            **_make_market_row(cid=5699, lid=18051, sid=2505, in_micros=9800, out_micros=49000, cr_micros=490, hit_bps=8980),
            "tags": ["distill"],
            "smart_routing_labels": ["cheap", "distill", "stable"],
        },
        observed_at=now_ts,
    )
    clean_row = a8key_adapter.normalize_market_row(
        {
            **_make_market_row(cid=5698, lid=20086, sid=2504, in_micros=10000, out_micros=50000, cr_micros=500, hit_bps=8810),
            "tags": ["pro"],
            "smart_routing_labels": ["cheap", "stable"],
        },
        observed_at=now_ts,
    )
    sc = cross_station_ranker.evaluate_station_rows(
        "9key", [distill_row, clean_row], "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True
    )
    assert sc.eligible_count == 1
    assert sc.top_channel_ids == (5698,)
    assert sc.narrow_pool_target == (5698,)


def test_narrow_pool_keeps_two_clean_members_and_measured_hit_and_incumbent_demote() -> None:
    now_ts = 1798622000.0
    # #5698 fast + #5547 slightly slower (1.42x score, within 1.60x narrow backup spread)
    r1 = a8key_adapter.normalize_market_row(
        _make_market_row(cid=5698, lid=20086, sid=2504, in_micros=10000, out_micros=50000, cr_micros=500, hit_bps=8810, ttft_ms=5300, tps=30.0),
        observed_at=now_ts,
    )
    r2 = a8key_adapter.normalize_market_row(
        _make_market_row(cid=5547, lid=17183, sid=2440, in_micros=10100, out_micros=50500, cr_micros=505, hit_bps=7740, ttft_ms=12900, tps=21.0),
        observed_at=now_ts,
    )
    sc_9k = cross_station_ranker.evaluate_station_rows(
        "9key", [r1, r2], "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True
    )
    assert sc_9k.narrow_pool_target == (5698, 5547)

    # Measured hits from /api/console/logs unlock hit=None channels
    logs = [
        {"type": 2, "model_name": "glm-5.4", "prompt_tokens": 25000, "cache_read_tokens": 22000}
        for _ in range(5)
    ]
    mh = cross_station_ranker.compute_measured_hits_from_a8key_logs(logs)
    assert mh["glm-5.4"] == pytest.approx(0.88)
    r_null = a8key_adapter.normalize_market_row(
        _make_market_row(cid=700, lid=7000, sid=90, model="glm-5.4", in_micros=27000, out_micros=84900, cr_micros=5010, hit_bps=None, ttft_ms=None, tps=None),
        observed_at=now_ts,
    )
    sc_unlocked = cross_station_ranker.evaluate_station_rows(
        "9key", [r_null], "glm-5.4", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True, measured_hit=mh["glm-5.4"]
    )
    assert sc_unlocked.has_verified_telemetry is True
    assert sc_unlocked.avg_hit_pct == pytest.approx(88.0)

    # Incumbent with $0.00 balance is immediately demoted behind funded backup
    sc_a6_funded = cross_station_ranker.StationModelScore(**{**sc_9k.to_dict(), "station_id": "a6api", "pool_score_cny": sc_9k.pool_score_cny * 1.4, "balance_usd": 10.0})
    sc_9k_empty = cross_station_ranker.StationModelScore(**{**sc_9k.to_dict(), "balance_usd": 0.0})
    plan_demote = cross_station_ranker.plan_group_order(
        "gpt-6.2-sol",
        ["a6apifree/gpt-6.2-sol", "9keyfree/gpt-6.2-sol", "9key/gpt-6.2-sol", "a6api/gpt-6.2-sol"],
        {"9key": sc_9k_empty, "a6api": sc_a6_funded},
    )
    assert plan_demote.changed is True
    assert "demote:low_balance_incumbent" in plan_demote.reason
    assert plan_demote.planned_members == (
        "a6apifree/gpt-6.2-sol",
        "9keyfree/gpt-6.2-sol",
        "a6api/gpt-6.2-sol",
        "9key/gpt-6.2-sol",
    )
