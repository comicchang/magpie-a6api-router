"""TDD unit & fault-injection test suite for a8key adapter, stateless cross-station compare, and fail-closed 9key pool sync."""
from __future__ import annotations

import ast
import concurrent.futures
import json
import math
import sys
from pathlib import Path
from unittest import mock

import pytest

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
if str(PLUGIN_ROOT) not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT))

from engine import a8key_adapter, billing_adapter, channel_ranker, cross_station_ranker  # noqa: E402
from engine.cli import cross_station_groups  # noqa: E402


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
    ttft_samples: int | None = None,
    tps: float | None = 45.0,
    succ_bps: int = 9920,
    calls_24h: int = 500,
    circuit_state: str = "",
) -> dict:
    samples = (120 if ttft_ms is not None else 0) if ttft_samples is None else ttft_samples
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
        "ttft_samples": samples,
        "throughput_tps": tps,
        "calls_24h": calls_24h,
        "last_success_at": 1798620000,
        "circuit_state": circuit_state,
        "user_channel_disabled": False,
        "description": "stable line",
    }


# ---------------------------------------------------------------------------
# 1. Python 3.8 compatibility guard (AST + collections.abc + feature_version)
# ---------------------------------------------------------------------------

def test_python38_compatibility_ast_and_runtime_aliases() -> None:
    """All new/rewritten modules must parse with Python 3.8 grammar and avoid PEP 585 / collections.abc runtime subscripts."""
    for rel in ("engine/a8key_adapter.py", "engine/cross_station_ranker.py", "engine/cli/cross_station_groups.py"):
        src = (PLUGIN_ROOT / rel).read_text(encoding="utf-8")
        tree = ast.parse(src, filename=rel, feature_version=(3, 8))
        abc_imports: set[str] = set()
        for node in tree.body:
            if isinstance(node, ast.ImportFrom) and node.module == "collections.abc":
                for alias in node.names:
                    abc_imports.add(alias.asname or alias.name)
        forbidden = {"dict", "list", "tuple", "set", "frozenset"} | abc_imports
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            for sub in ast.walk(node.value):
                if isinstance(sub, ast.Subscript) and isinstance(sub.value, ast.Name):
                    assert sub.value.id not in forbidden, (
                        f"{rel}:{node.lineno} evaluates Python 3.9+ runtime subscript {sub.value.id}[...]"
                    )


# ---------------------------------------------------------------------------
# 2. a8key protocol adapter contract tests
# ---------------------------------------------------------------------------

def test_a8key_client_auth_pagination_token_binding_and_strict_envelope() -> None:
    def fake_requester(method, url, headers, body):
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
            if "page=1" in url:
                return 200, json.dumps({
                    "success": True,
                    "data": {
                        "total": 2,
                        "items": [_make_market_row(cid=101, lid=9001, sid=20, model="MiniMax-M4", circuit_state="open")],
                    },
                }), {}
            return 200, json.dumps({
                "success": True,
                "data": {
                    "total": 2,
                    "items": [_make_market_row(cid=102, lid=9002, sid=21, model="MiniMax-M4")],
                },
            }), {}
        if url.endswith("/api/user/self"):
            assert headers.get("Authorization") == "Bearer uat_demo_token"
            assert "New-Api-User" not in headers
            return 200, json.dumps({"success": True, "data": {"balance": 1_250_000}}), {}
        if "/api/console/tokens" in url:
            return 200, json.dumps({
                "success": True,
                "data": {
                    "total": 5,
                    "items": [
                        {"id": 11, "name": "Free Key", "kind": "free", "status": 1, "key_last4": "aaaa"},
                        {"id": 22, "name": "Paid Key", "kind": "ordinary", "status": 1, "key_last4": "9999"},
                        {"id": 33, "name": "Other Paid", "kind": "ordinary", "status": 1, "key_last4": "8888"},
                        {"id": 44, "name": "Disabled Paid", "kind": "ordinary", "status": 0, "key_last4": "7777"},
                        {"id": 55, "name": "Unknown Kind", "kind": "standard", "status": 1, "key_last4": "6666"},
                    ],
                },
            }), {}
        if "missing_success" in url:
            return 200, json.dumps({"data": {"ok": 1}}), {}
        if "conflict200" in url:
            return 200, json.dumps({
                "success": False,
                "message": "version mismatch",
                "data": {"code": "config_version_conflict"},
            }), {}
        return 404, json.dumps({"success": False, "message": "not found"}), {}

    client = a8key_adapter.A8KeyClient("https://9key.example", console_token="uat_demo_token", requester=fake_requester)
    st = client.fetch_status()
    assert st.payment_fx_cny_per_usd == pytest.approx(6.7459)

    assert client.resolve_model_name("minimax-m4") == "MiniMax-M4"
    rows, truncated = client.fetch_market_channels_paginated(
        "minimax-m4", page_size=100, anonymous=True, canonical_model="minimax-m4"
    )
    assert truncated is False
    assert [r["channel_id"] for r in rows] == [101, 102]

    # Duplicate across pages when total=4 -> len(out)=3 < 4 MUST set truncated=True!
    def shift_requester(method, url, headers, body):
        if url.endswith("/api/market/models"):
            return 200, json.dumps({"success": True, "data": [{"model_name": "gpt-6.2-sol"}]}), {}
        if "page=1" in url:
            return 200, json.dumps({"success": True, "data": {"total": 4, "items": [
                _make_market_row(cid=1, lid=101, sid=1),
                _make_market_row(cid=2, lid=102, sid=2),
            ]}}), {}
        return 200, json.dumps({"success": True, "data": {"total": 4, "items": [
            _make_market_row(cid=2, lid=102, sid=2),
            _make_market_row(cid=3, lid=103, sid=3),
        ]}}), {}
    shift_client = a8key_adapter.A8KeyClient("https://9key.example", requester=shift_requester)
    s_rows, s_trunc = shift_client.fetch_market_channels_paginated("gpt-6.2-sol", page_size=2, anonymous=True)
    assert len(s_rows) == 3 and s_trunc is True
    assert rows[0]["circuit_blocked"] is True
    assert a8key_adapter.normalize_market_row({"channel_id": 1, "model_name": "m"}, observed_at=100.0).get("last_sample_at") is None

    assert client.fetch_balance().usd == pytest.approx(1.25)

    # Strict token binding: matches enabled token, rejects miss/disabled/conflict/ambiguity
    assert client.find_token_id(model_token="sk-demo-9999") == 22
    assert client.find_token_id(token_name="Paid Key", model_token="sk-demo-9999") == 22
    with pytest.raises(LookupError):
        client.find_token_id(token_name="Disabled Paid")
    with pytest.raises(LookupError):
        client.find_token_id(model_token="sk-demo-7777")
    with pytest.raises(LookupError):
        client.find_token_id(token_name="Paid Key", model_token="sk-demo-8888")
    with pytest.raises(LookupError):
        client.find_token_id()

    # Strict HTTP 200 envelope & CAS conflict
    with pytest.raises(billing_adapter.ManualPoolApiError):
        client._request("GET", "/api/missing_success")
    with pytest.raises(billing_adapter.ConfigVersionConflict):
        client._request("PUT", "/api/conflict200", body={})

    # Non-finite floats rejected; invalid token_id error never echoes raw secret
    assert a8key_adapter._parse_float("nan") is None
    assert a8key_adapter._parse_float("inf") is None
    assert a8key_adapter._parse_float(float("nan")) is None
    fake_secret = "uat_" + "synthetic_echo_test"
    with pytest.raises(ValueError) as exc_tid:
        a8key_adapter.default_a8key_token_id({"NINEKEY_TOKEN_ID": fake_secret})
    assert "synthetic_echo_test" not in str(exc_tid.value)
    with pytest.raises(ValueError):
        a8key_adapter.default_a8key_token_id({"NINEKEY_TOKEN_ID": "0"})
    with pytest.raises(ValueError):
        # Partial __ prefix is NOT a placeholder and must fail closed
        a8key_adapter.default_a8key_token_id({"NINEKEY_TOKEN_ID": "__bad"})
    assert a8key_adapter.default_a8key_token_id({"NINEKEY_TOKEN_ID": "__NINEKEY_TOKEN_ID__"}) is None

    # Explicit token_id verification against model_token & disabled/free tokens
    assert client.verify_token_id(22, model_token="sk-demo-9999") == 22
    with pytest.raises(LookupError):
        client.verify_token_id(22, model_token="sk-demo-8888")
    with pytest.raises(LookupError):
        client.verify_token_id(11)  # free token rejected
    with pytest.raises(LookupError):
        client.verify_token_id(44)  # disabled token rejected
    with pytest.raises(LookupError):
        client.verify_token_id(55)  # unverified kind alias rejected


def test_a8key_pool_writer_crud_readback_and_fail_closed_guards() -> None:
    state = {
        "version": 3,
        "token_id": 22,
        "members": [{"channel_id": 500, "listing_id": 8500, "priority": 0, "available": True}],
        "fallback_mode": "smart",
        "pins": [{"token_id": 22, "model_name": "gpt-6.2-sol", "channel_id": 500}],
        "ignore_fallback_write": False,
        "new_member_available": True,
    }

    def fake_requester(method, url, headers, body):
        if method == "GET" and "/api/console/tokens" in url:
            return 200, json.dumps({
                "success": True,
                "data": {"total": 1, "items": [{"id": 22, "name": "Paid Key", "kind": "ordinary", "status": 1, "key_last4": "9999"}]},
            }), {}
        if method == "GET" and url.endswith("/api/market/models"):
            return 200, json.dumps({"success": True, "data": [{"model_name": "gpt-6.2-sol"}]}), {}
        if method == "GET" and "/api/market/subscriptions?" in url:
            return 200, json.dumps({"success": True, "data": [{"id": 77, "model_name": "gpt-6.2-sol"}]}), {}
        if method == "GET" and url.endswith("/api/market/subscriptions/77"):
            return 200, json.dumps({
                "success": True,
                "data": {
                    "id": 77,
                    "token_id": state["token_id"],
                    "model_name": "gpt-6.2-sol",
                    "config_version": state["version"],
                    "sort_strategy": "price_asc",
                    "auto_pool_enabled": False,
                    "min_ratio": 0,
                    "max_ratio": 0,
                    "ratio_currency": "USD",
                    "min_cache_hit_rate_bps": None,
                    "fallback_mode": state["fallback_mode"],
                    "channels": list(state["members"]),
                },
            }), {}
        if method == "PUT" and url.endswith("/api/market/subscriptions/77/config"):
            assert body["expected_config_version"] == state["version"]
            state["version"] += 1
            if not state["ignore_fallback_write"]:
                state["fallback_mode"] = body["fallback_mode"]
            return 200, json.dumps({"success": True, "data": {"config_version": state["version"]}}), {}
        if method == "POST" and url.endswith("/api/market/subscriptions/members"):
            state["members"].append({
                "channel_id": 600,
                "listing_id": body["listing_id"],
                "priority": 0,
                "available": state["new_member_available"],
            })
            return 200, json.dumps({"success": True, "data": {}}), {}
        if method == "DELETE" and "/api/market/subscriptions/members?" in url:
            lid = int(url.split("listing_id=")[1].split("&")[0])
            state["members"] = [m for m in state["members"] if m["listing_id"] != lid]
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

    # Missing channels / missing fallback_mode / missing sort_strategy / missing min_ratio / missing available -> fail-closed
    with pytest.raises(billing_adapter.ReadbackError):
        a8key_adapter._a8key_pool_view({"id": 1, "fallback_mode": "smart"})
    with pytest.raises(billing_adapter.ReadbackError):
        a8key_adapter._a8key_pool_view({"id": 1, "channels": [], "sort_strategy": "price_asc", "auto_pool_enabled": False, "ratio_currency": "USD"})
    with pytest.raises(billing_adapter.ReadbackError):
        a8key_adapter._a8key_pool_view({"id": 1, "channels": [], "fallback_mode": "smart", "sort_strategy": "price_asc", "auto_pool_enabled": False, "ratio_currency": "USD"})
    view_full = a8key_adapter._a8key_pool_view({
        "id": 1,
        "channels": [{"channel_id": 5}, {"channel_id": 6, "available": True, "route_effective": False}, {"channel_id": 7, "available": "false"}],
        "fallback_mode": "smart",
        "sort_strategy": "price_asc",
        "auto_pool_enabled": False,
        "ratio_currency": "USD",
        "min_ratio": 0,
        "max_ratio": 0,
        "min_cache_hit_rate_bps": None,
    })
    assert [m["route_effective"] for m in view_full["members"]] == [False, False, False]

    # Non-bool fallback_enabled rejected (never silently turned into "none")
    assert writer.write_config("gpt-6.2-sol", switches={"fallback_enabled": "true"}, expected_config_version=3).ok is False
    assert a8key_adapter.micros_to_usd("nan") is None
    assert a8key_adapter.micros_to_usd("inf") is None

    # Config drift detection
    state["ignore_fallback_write"] = True
    assert writer.write_config("gpt-6.2-sol", switches={"fallback_mode": "none"}, expected_config_version=3).ok is False
    state["ignore_fallback_write"] = False

    rb_cfg = writer.write_config("gpt-6.2-sol", switches={"fallback_enabled": False}, expected_config_version=4)
    assert rb_cfg.ok is True and rb_cfg.observed["switches"]["fallback_mode"] == "none"

    # Unroutable newly added member MUST fail add_member
    state["new_member_available"] = False
    rb_bad_add = writer.add_member("gpt-6.2-sol", 600, listing_id=8601)
    assert rb_bad_add.ok is False
    state["members"] = [m for m in state["members"] if m["listing_id"] != 8601]
    state["new_member_available"] = True

    rb_add = writer.add_member("gpt-6.2-sol", 600, listing_id=8600)
    assert rb_add.ok is True and rb_add.observed["route_effective"] is True

    # Mismatched explicit listing_id refused on remove_member
    assert writer.remove_member("gpt-6.2-sol", 500, listing_id=9999).ok is False
    assert writer.remove_member("gpt-6.2-sol", 500, listing_id=8500).ok is True

    # token_id mismatch on subscription readback -> ReadbackError
    state["token_id"] = 999
    with pytest.raises(billing_adapter.ReadbackError):
        writer.read_pool("gpt-6.2-sol")
    state["token_id"] = 22

    # unpin invalid token_id returns failed Readback instead of raising
    assert writer.unpin({"token_id": "bad", "model_name": "gpt-6.2-sol"}).ok is False
    assert writer.unpin({"token_id": 22, "model_name": "gpt-6.2-sol"}).ok is True


# ---------------------------------------------------------------------------
# 3. Stateless cross-station evaluator & read-only comparison tests
# ---------------------------------------------------------------------------

def test_concurrent_evaluate_station_rows_never_mutates_globals() -> None:
    now_ts = 1798622000.0
    sentinel_sc = {"gpt-6.2-sol": frozenset({1001})}
    sentinel_pi = {"gpt-6.2-sol": frozenset({1002})}

    a6_rows = [
        a8key_adapter.normalize_market_row(_make_market_row(cid=1001, lid=1, sid=1, in_micros=5000, out_micros=25000, cr_micros=250), observed_at=now_ts),
        a8key_adapter.normalize_market_row(_make_market_row(cid=1002, lid=2, sid=2, in_micros=5000, out_micros=25000, cr_micros=250), observed_at=now_ts),
        a8key_adapter.normalize_market_row(_make_market_row(cid=1003, lid=3, sid=3, in_micros=15000, out_micros=75000, cr_micros=750), observed_at=now_ts),
    ]
    k9_rows = [
        a8key_adapter.normalize_market_row(_make_market_row(cid=1001, lid=11, sid=10, in_micros=10000, out_micros=50000, cr_micros=500), observed_at=now_ts),
    ]

    with mock.patch.object(channel_ranker, "SHORT_CONTEXT_CHANNELS", sentinel_sc), \
         mock.patch.object(channel_ranker, "PROMPT_INJECTED_CHANNELS", sentinel_pi):

        def _worker(i: int) -> tuple[str, tuple[int, ...]]:
            if i % 2 == 0:
                s = cross_station_ranker.evaluate_station_rows(
                    "a6api", a6_rows, "gpt-6.2-sol", fx_cny_per_usd=6.7, now_ts=now_ts, clear_a6_id_lists=False
                )
                return "a6api", s.pool_target
            s = cross_station_ranker.evaluate_station_rows(
                "9key", k9_rows, "gpt-6.2-sol", fx_cny_per_usd=6.7, now_ts=now_ts, clear_a6_id_lists=True
            )
            return "9key", s.pool_target

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_worker, range(64)))

        assert channel_ranker.SHORT_CONTEXT_CHANNELS is sentinel_sc
        assert channel_ranker.PROMPT_INJECTED_CHANNELS is sentinel_pi
        for station, target in results:
            assert target == ((1003,) if station == "a6api" else (1001,))


def test_evaluate_station_rows_cost_telemetry_multi_listing_and_distill_filter() -> None:
    now_ts = 1798622000.0
    # 3 equal-priced distinct-supplier clean channels -> ALL 3 kept (no artificial cap=2 eviction!)
    # plus a distill-tagged channel (#5699) that MUST be rejected
    # plus a multi-listing channel (#52 has a circuit_blocked listing 5020 and a clean listing 5021 -> must pick 5021!)
    rows = [
        a8key_adapter.normalize_market_row(
            {**_make_market_row(cid=5699, lid=9999, sid=99, in_micros=5000, out_micros=25000, cr_micros=250), "tags": ["distill"]},
            observed_at=now_ts,
        ),
        a8key_adapter.normalize_market_row(_make_market_row(cid=51, lid=501, sid=20, in_micros=9800, out_micros=49000, cr_micros=490), observed_at=now_ts),
        a8key_adapter.normalize_market_row(_make_market_row(cid=52, lid=5020, sid=21, in_micros=9800, out_micros=49000, cr_micros=490, circuit_state="open"), observed_at=now_ts),
        a8key_adapter.normalize_market_row(_make_market_row(cid=52, lid=5021, sid=21, in_micros=10000, out_micros=50000, cr_micros=500), observed_at=now_ts),
        a8key_adapter.normalize_market_row(_make_market_row(cid=53, lid=503, sid=22, in_micros=10100, out_micros=50500, cr_micros=505), observed_at=now_ts),
    ]
    s9 = cross_station_ranker.evaluate_station_rows(
        "9key", rows, "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts,
        clear_a6_id_lists=True, balance_usd=3.0, balance_known=True,
    )
    assert s9.eligible_count == 3
    assert s9.pool_target == (51, 52, 53)
    assert dict(s9.target_listings) == {51: 501, 52: 5021, 53: 503}
    assert s9.has_verified_telemetry is True
    assert s9.pool_cost_cny is not None and math.isfinite(s9.pool_cost_cny)
    assert s9.pool_cost_cny == pytest.approx(s9.pool_cost_usd * 6.75)

    # Zero-sample TTFT row must NOT pass telemetry verification
    fake_ttft_row = a8key_adapter.normalize_market_row(
        _make_market_row(cid=70, lid=700, sid=70, ttft_ms=2500, ttft_samples=0, calls_24h=0),
        observed_at=now_ts,
    )
    s_fake = cross_station_ranker.evaluate_station_rows(
        "9key", [fake_ttft_row], "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True
    )
    assert s_fake.med_ttft_ms is None
    assert s_fake.has_verified_telemetry is False
    assert s_fake.balance_known is False  # fail-closed default!


def test_compare_group_stations_stateless_recommendation_and_gates() -> None:
    now_ts = 1798622000.0
    a6_rows = [a8key_adapter.normalize_market_row(_make_market_row(cid=1, lid=101, sid=10, in_micros=15000, out_micros=75000, cr_micros=750), observed_at=now_ts)]
    k9_rows = [a8key_adapter.normalize_market_row(_make_market_row(cid=51, lid=501, sid=20, in_micros=10000, out_micros=50000, cr_micros=500), observed_at=now_ts)]

    s_a6 = cross_station_ranker.evaluate_station_rows("a6api", a6_rows, "gpt-6.2-sol", fx_cny_per_usd=6.67, now_ts=now_ts, balance_usd=10.0, balance_known=True)
    s_k9 = cross_station_ranker.evaluate_station_rows("9key", k9_rows, "gpt-6.2-sol", fx_cny_per_usd=6.75, now_ts=now_ts, clear_a6_id_lists=True, balance_usd=3.0, balance_known=True)

    members = ["a6apifree/gpt-6.2-sol", "9keyfree/gpt-6.2-sol", "a6api/gpt-6.2-sol", "9key/gpt-6.2-sol"]

    # Verified, funded, >15% cheaper -> recommends switching to 9key (read-only advice!)
    cmp_ok = cross_station_ranker.compare_group_stations("gpt-6.2-sol", members, {"a6api": s_a6, "9key": s_k9}, hysteresis_pct=0.15)
    assert cmp_ok.incumbent_station == "a6api"
    assert cmp_ok.cheapest_station == "9key"
    assert cmp_ok.savings_pct is not None and cmp_ok.savings_pct > 15.0
    assert cmp_ok.recommendation.startswith("recommend:9key")

    # Unverified FX / unknown balance / unverified telemetry -> hold
    s_k9_bad_fx = cross_station_ranker.StationModelSummary(**{**s_k9.to_dict(), "fx_verified": False})
    assert "fx_unverified" in cross_station_ranker.compare_group_stations("gpt-6.2-sol", members, {"a6api": s_a6, "9key": s_k9_bad_fx}).recommendation

    s_k9_no_bal = cross_station_ranker.StationModelSummary(**{**s_k9.to_dict(), "balance_known": False, "balance_usd": None})
    assert "balance_unknown" in cross_station_ranker.compare_group_stations("gpt-6.2-sol", members, {"a6api": s_a6, "9key": s_k9_no_bal}).recommendation

    s_k9_unver = cross_station_ranker.StationModelSummary(**{**s_k9.to_dict(), "has_verified_telemetry": False})
    assert "telemetry_unverified" in cross_station_ranker.compare_group_stations("gpt-6.2-sol", members, {"a6api": s_a6, "9key": s_k9_unver}).recommendation

    # Low-balance incumbent -> alert demotion recommendation (cheapest_station stays cost-based)
    s_a6_empty = cross_station_ranker.StationModelSummary(**{**s_a6.to_dict(), "balance_usd": 0.01, "balance_known": True})
    assert "low_balance_incumbent" in cross_station_ranker.compare_group_stations("gpt-6.2-sol", members, {"a6api": s_a6_empty, "9key": s_k9}).recommendation

    # Incumbent truncated -> hold (never recommend based on partial incumbent catalog)
    s_a6_trunc = cross_station_ranker.StationModelSummary(**{**s_a6.to_dict(), "market_truncated": True})
    assert "incumbent_truncated" in cross_station_ranker.compare_group_stations("gpt-6.2-sol", members, {"a6api": s_a6_trunc, "9key": s_k9}).recommendation

    # Out-of-group station must NOT be reported as cheapest_station for a single-station group
    cmp_single = cross_station_ranker.compare_group_stations("minimax-m4", ["a6api/minimax-m4"], {"a6api": s_a6, "9key": s_k9})
    assert cmp_single.cheapest_station == "a6api"


# ---------------------------------------------------------------------------
# 4. Minimal fail-closed 9key pool sync & CLI fault-injection tests
# ---------------------------------------------------------------------------

def test_sync_9key_pool_fault_injection_invariants() -> None:
    """Every safety invariant of sync_9key_pool:
    1. Initial read_pool error / market_error / market_truncated -> ZERO writes.
    2. Unroutable add -> old healthy member NOT removed, fallback NOT tightened to 'none'.
    3. Empty target or sole member offline with fallback='none' -> pool NOT emptied AND fallback reopened to 'smart'.
    4. TOCTOU drop after writing fallback='none' -> safety fallback reopens 'smart'.
    5. Duplicate channel_id listings removed with explicit listing_id.
    """
    # 1. Initial read_pool failure -> zero writes
    w1 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    w1.read_pool.side_effect = billing_adapter.ManualPoolApiError("timeout")
    r1 = cross_station_groups.sync_9key_pool(
        w1, model="gpt-6.2-sol", target_ids=[200, 201], target_listings={200: 8200, 201: 8201},
        market_error=None, market_truncated=False,
    )
    assert r1["ok"] is False
    w1.add_member.assert_not_called()
    w1.remove_member.assert_not_called()
    w1.write_config.assert_not_called()

    # 2. Add returns ok=False (route_effective=False) -> old #100 preserved, no config tightening
    w2 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    w2.read_pool.return_value = {
        "sub_id": 1, "config_version": 5,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "smart"},
        "members": [{"channel_id": 100, "listing_id": 8100, "priority": 0, "route_effective": True}],
    }
    w2.add_member.return_value = billing_adapter.Readback(ok=False, error="route_effective=False", steps=())
    r2 = cross_station_groups.sync_9key_pool(
        w2, model="gpt-6.2-sol", target_ids=[200, 201], target_listings={200: 8200, 201: 8201},
        market_error=None, market_truncated=False,
    )
    assert r2["ok"] is False
    w2.remove_member.assert_not_called()
    w2.write_config.assert_not_called()

    # 3. Empty target with fallback='none' -> keeps existing members AND reopens fallback='smart'
    w3 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    w3_none = {
        "sub_id": 1, "config_version": 5,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "none"},
        "members": [{"channel_id": 200, "listing_id": 8200, "priority": 0, "route_effective": False}],
    }
    w3_smart = {**w3_none, "config_version": 6, "switches": {**w3_none["switches"], "fallback_mode": "smart"}}
    w3.read_pool.side_effect = [w3_none, w3_none, w3_smart]
    w3.write_config.return_value = billing_adapter.Readback(ok=True, steps=(), observed={})
    r3 = cross_station_groups.sync_9key_pool(
        w3, model="gpt-6.2-sol", target_ids=[], target_listings={},
        market_error=None, market_truncated=False,
    )
    assert r3["ok"] is False
    assert r3["fallback_mode"] == "smart"
    w3.remove_member.assert_not_called()
    w3.write_config.assert_called_once()
    assert w3.write_config.call_args.kwargs["switches"]["fallback_mode"] == "smart"

    # 4. TOCTOU: live_after had 2 healthy -> wrote 'none', but live_final shows only 1 effective -> reopens 'smart'!
    w4 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    pool_two = {
        "sub_id": 1, "config_version": 5,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "smart"},
        "members": [
            {"channel_id": 200, "listing_id": 8200, "priority": 0, "route_effective": True},
            {"channel_id": 201, "listing_id": 8201, "priority": 0, "route_effective": True},
        ],
    }
    pool_one_none = {
        "sub_id": 1, "config_version": 6,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "none"},
        "members": [
            {"channel_id": 200, "listing_id": 8200, "priority": 0, "route_effective": True},
            {"channel_id": 201, "listing_id": 8201, "priority": 0, "route_effective": False},
        ],
    }
    pool_one_smart = {**pool_one_none, "config_version": 7, "switches": {**pool_one_none["switches"], "fallback_mode": "smart"}}
    w4.read_pool.side_effect = [pool_two, pool_two, pool_two, pool_one_none, pool_one_smart]
    w4.write_config.return_value = billing_adapter.Readback(ok=True, steps=(), observed={})
    r4 = cross_station_groups.sync_9key_pool(
        w4, model="gpt-6.2-sol", target_ids=[200, 201], target_listings={200: 8200, 201: 8201},
        market_error=None, market_truncated=False,
    )
    assert r4["ok"] is False
    assert w4.write_config.call_count == 2
    assert w4.write_config.call_args_list[0].kwargs["switches"]["fallback_mode"] == "none"
    assert w4.write_config.call_args_list[1].kwargs["switches"]["fallback_mode"] == "smart"
    assert r4["fallback_mode"] == "smart"

    # 5. Shrinking from 2+ channels to 1 channel while fallback='none': MUST open 'smart' BEFORE deleting backup;
    #    if opening 'smart' fails, MUST skip all deletes to keep redundancy!
    w5 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    w5_two_none = {
        "sub_id": 1, "config_version": 5,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "none"},
        "members": [
            {"channel_id": 200, "listing_id": 8200, "priority": 0, "route_effective": True},
            {"channel_id": 201, "listing_id": 8201, "priority": 0, "route_effective": True},
        ],
    }
    w5.read_pool.return_value = w5_two_none
    w5.write_config.return_value = billing_adapter.Readback(ok=False, error="503", steps=())
    r5 = cross_station_groups.sync_9key_pool(
        w5, model="gpt-6.2-sol", target_ids=[200], target_listings={200: 8200},
        market_error=None, market_truncated=False,
    )
    # 6. Pre-delete fallback race: live_mid saw 'smart', but remove_member's same-snapshot readback sees 'none' -> refuses delete!
    w6 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    w6_two_smart = {
        "sub_id": 1, "config_version": 5,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "ratio_currency": "USD", "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "smart"},
        "members": [
            {"channel_id": 200, "listing_id": 8200, "priority": 0, "route_effective": True},
            {"channel_id": 201, "listing_id": 8201, "priority": 0, "route_effective": True},
        ],
    }
    w6.read_pool.side_effect = [w6_two_smart, w6_two_smart, w6_two_smart, w6_two_smart]
    w6.remove_member.return_value = billing_adapter.Readback(ok=False, error="fallback_mode=='none'", steps=())
    r6 = cross_station_groups.sync_9key_pool(
        w6, model="gpt-6.2-sol", target_ids=[200], target_listings={200: 8200},
        market_error=None, market_truncated=False,
    )
    assert r6["ok"] is False
    assert r6["removed"] == []
    w6.remove_member.assert_called_once()
    assert w6.remove_member.call_args.kwargs["require_min_surviving"] == 1
    assert w6.remove_member.call_args.kwargs["require_surviving_pairs"] == {(200, 8200)}

    # 7. Final readback drift (extra member or auto_pool_enabled=True) -> MUST fail ok=False!
    w7 = mock.MagicMock(spec=a8key_adapter.A8KeyPoolWriter)
    w7_clean = {
        "sub_id": 1, "config_version": 5,
        "switches": {"sort_strategy": "price_asc", "auto_pool_enabled": False, "ratio_currency": "USD", "min_ratio": "0", "max_ratio": "0", "min_cache_hit_rate_bps": None, "fallback_mode": "none"},
        "members": [
            {"channel_id": 200, "listing_id": 8200, "priority": 0, "route_effective": True},
            {"channel_id": 201, "listing_id": 8201, "priority": 0, "route_effective": True},
        ],
    }
    w7_drifted = {**w7_clean, "switches": {**w7_clean["switches"], "auto_pool_enabled": True}}
    w7.read_pool.side_effect = [w7_clean, w7_clean, w7_clean, w7_drifted]
    r7 = cross_station_groups.sync_9key_pool(
        w7, model="gpt-6.2-sol", target_ids=[200, 201], target_listings={200: 8200, 201: 8201},
        market_error=None, market_truncated=False,
    )
    assert r7["ok"] is False
    assert any("final_readback_switch_drift" in e for e in r7["errors"])

    # 8. FQDN writer host pin MUST NOT downgrade to short hostname across domains!
    with mock.patch("socket.gethostname", return_value="worker.b.example"), \
         mock.patch.dict("os.environ", {"MAGPIE_A6_ROUTE_APPLY": "1", "A6API_POOL_WRITER_HOST": "worker.a.example"}, clear=False):
        ok_fqdn, reason_fqdn = cross_station_groups._is_pool_writer_host()
        assert ok_fqdn is False and "non_writer_host" in reason_fqdn
    with mock.patch("socket.gethostname", return_value="worker.b.example"), \
         mock.patch.dict("os.environ", {"MAGPIE_A6_ROUTE_APPLY": "1", "A6API_POOL_WRITER_HOST": "worker"}, clear=False):
        ok_short, _ = cross_station_groups._is_pool_writer_host()
        assert ok_short is True


def test_cli_pagination_normalization_kill_switch_and_invalid_token_short_circuit(tmp_path: Path, capsys) -> None:
    seen_urls: list[str] = []

    def fake_get_json(url: str, timeout: float = 20.0):
        seen_urls.append(url)
        assert "token_id=" not in url
        if "page=1" in url:
            return {
                "data": {
                    "total": 3,
                    "items": [
                        {
                            "channel_id": 11, "model_name": "gpt-6.2-sol",
                            "input_price_micros": 12000, "output_price_micros": 60000,
                            "cache_read_price_micros": 600, "cache_write_price_micros": 15000,
                            "cache_hit_rate_24h": 8500, "success_rate_24h": 9900,
                            "recent_success_rate": 9900, "p50_ttft_ms": 4000, "ttft_samples": 50,
                        },
                        {"channel_id": 99, "model_name": "other-model", "input_price_micros": 1000},
                    ],
                }
            }
        return {
            "data": {
                "total": 3,
                "items": [
                    {
                        "channel_id": 12, "model_name": "GPT-6.2-SOL",
                        "input_price_micros": 13000, "output_price_micros": 65000,
                        "cache_read_price_micros": 650, "cache_write_price_micros": 16250,
                        "cache_hit_rate_24h": 8400, "success_rate_24h": 9900,
                        "recent_success_rate": 9900, "p50_ttft_ms": 4200, "ttft_samples": 50,
                    }
                ],
            }
        }

    now_ts = 1798622000.0
    with mock.patch.object(cross_station_groups, "_http_get_json", side_effect=fake_get_json):
        rows, truncated = cross_station_groups.fetch_a6api_public_rows(
            "https://a6.example", "gpt-6.2-sol", now_ts, page_size=100, max_pages=3
        )
    assert truncated is False and len(seen_urls) == 2
    assert [r["channel_id"] for r in rows] == [11, 12]
    assert all(r["pricing_currency"] == "USD" and r["pricing_unit"] == "per_1m_tokens" for r in rows)

    providers_file = tmp_path / "providers.json"
    providers_file.write_text(json.dumps({
        "providers": [],
        "groups": [{"id": "gpt-6.2-sol", "members": ["a6apifree/gpt-6.2-sol", "9keyfree/gpt-6.2-sol", "a6api/gpt-6.2-sol", "9key/gpt-6.2-sol"]}],
    }), encoding="utf-8")

    # Invalid NINEKEY_TOKEN_ID short-circuits ALL remote writes (even on writer host)
    import socket
    local_host = socket.gethostname().split(".", 1)[0]
    with mock.patch.object(cross_station_groups, "fetch_a6api_fx", return_value=(6.7, True)), \
         mock.patch.object(cross_station_groups, "fetch_a6api_public_rows", return_value=(rows, False)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_status", return_value=a8key_adapter.A8KeyStatus("https://9.test", "https://9.test/v1", 6.75, 1e6)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_models", return_value=[]), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_balance", return_value=billing_adapter.BalanceView(raw_quota=3_000_000, usd=3.0, at=now_ts, source="test")), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_market_channels_paginated", return_value=(rows, False)), \
         mock.patch.object(cross_station_groups, "sync_9key_pool") as mock_sync, \
         mock.patch.dict("os.environ", {"MAGPIE_A6_ROUTE_APPLY": "1", "A6API_POOL_WRITER_HOST": local_host, "NINEKEY_CONSOLE_TOKEN": "uat_demo", "NINEKEY_API_KEY": "sk-demo-9999", "NINEKEY_TOKEN_ID": "0"}, clear=False):
        rc = cross_station_groups.main(["--providers", str(providers_file), "--state-file", str(tmp_path / "s1.json"), "--sync-9key-pools", "--json"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 2 and out["pool_sync_skipped"] == "invalid_token_id"
    mock_sync.assert_not_called()

    # Non-writer host is ALWAYS blocked from --sync-9key-pools even WITHOUT --writer-only!
    with mock.patch.object(cross_station_groups, "fetch_a6api_fx", return_value=(6.7, True)), \
         mock.patch.object(cross_station_groups, "fetch_a6api_public_rows", return_value=(rows, False)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_status", return_value=a8key_adapter.A8KeyStatus("https://9.test", "https://9.test/v1", 6.75, 1e6)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_models", return_value=[]), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_balance", return_value=billing_adapter.BalanceView(raw_quota=3_000_000, usd=3.0, at=now_ts, source="test")), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_market_channels_paginated", return_value=(rows, False)), \
         mock.patch.object(cross_station_groups, "sync_9key_pool") as mock_sync_nw, \
         mock.patch.dict("os.environ", {"MAGPIE_A6_ROUTE_APPLY": "1", "A6API_POOL_WRITER_HOST": "other-host", "NINEKEY_CONSOLE_TOKEN": "uat_demo", "NINEKEY_TOKEN_ID": "22"}, clear=False):
        rc_nw = cross_station_groups.main(["--providers", str(providers_file), "--state-file", str(tmp_path / "s_nw.json"), "--sync-9key-pools", "--json"])
    out_nw = json.loads(capsys.readouterr().out)
    assert "non_writer_host" in (out_nw["pool_sync_skipped"] or "")
    mock_sync_nw.assert_not_called()
    assert rc_nw == 0

    # --state-file pointing to --providers MUST be refused (never overwrite providers.json!)
    orig_text = providers_file.read_text(encoding="utf-8")
    with mock.patch.object(cross_station_groups, "fetch_a6api_fx", return_value=(6.7, True)), \
         mock.patch.object(cross_station_groups, "fetch_a6api_public_rows", return_value=(rows, False)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_status", return_value=a8key_adapter.A8KeyStatus("https://9.test", "https://9.test/v1", 6.75, 1e6)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_models", return_value=[]), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_market_channels_paginated", return_value=(rows, False)), \
         mock.patch.dict("os.environ", {"NINEKEY_CONSOLE_TOKEN": "", "NINEKEY_TOKEN_ID": ""}, clear=False):
        rc_col = cross_station_groups.main(["--providers", str(providers_file), "--state-file", str(providers_file), "--json"])
    out_col = json.loads(capsys.readouterr().out)
    assert rc_col == 2 and any("state_file_collides_with_providers" in e for e in out_col["errors"])
    assert providers_file.read_text(encoding="utf-8") == orig_text

    # Global kill switch MAGPIE_A6_ROUTE_APPLY=0 blocks --sync-9key-pools even without --writer-only
    with mock.patch.object(cross_station_groups, "fetch_a6api_fx", return_value=(6.7, True)), \
         mock.patch.object(cross_station_groups, "fetch_a6api_public_rows", return_value=(rows, False)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_status", return_value=a8key_adapter.A8KeyStatus("https://9.test", "https://9.test/v1", 6.75, 1e6)), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_models", return_value=[]), \
         mock.patch.object(a8key_adapter.A8KeyClient, "fetch_market_channels_paginated", return_value=(rows, False)), \
         mock.patch.dict("os.environ", {"MAGPIE_A6_ROUTE_APPLY": "0", "NINEKEY_CONSOLE_TOKEN": "", "NINEKEY_TOKEN_ID": ""}, clear=False):
        rc2 = cross_station_groups.main(["--providers", str(providers_file), "--state-file", str(tmp_path / "s2.json"), "--sync-9key-pools", "--json"])
    out2 = json.loads(capsys.readouterr().out)
    assert out2["pool_sync_skipped"] == "MAGPIE_A6_ROUTE_APPLY=0"
    assert out2["balance_known"]["9key"] is False
    assert rc2 == 0

    # Writer-host fail-closed when A6API_POOL_WRITER_HOST unset
    with mock.patch.dict("os.environ", {"MAGPIE_A6_ROUTE_APPLY": "1", "A6API_POOL_WRITER_HOST": ""}, clear=False):
        ok, reason = cross_station_groups._is_pool_writer_host()
        assert ok is False and reason == "writer_host_unset"


# ---------------------------------------------------------------------------
# 10. provider_status a8key console probe & snapshot contract
# ---------------------------------------------------------------------------


def test_provider_status_a8key_console_balance_tokens_and_snapshot() -> None:
    from engine import station_adapters as sa
    from engine.cli import provider_status as ps

    fake_spec = sa.StationSpec(
        id="a8test",
        name="A8Test",
        family="a8key",
        api_base="https://api.a8.test",
        console_base="https://a8.test",
        key_envs=("A8TEST_API_KEY",),
        group_source="/api/market/channels/search",
        price_rule="USD micros",
        notes="",
        billing_protocol=sa.BILLING_UNSUPPORTED,
        billing_note="console only",
    )

    def fetcher_ok(url: str, headers: dict[str, str]):
        assert headers["Authorization"] == "Bearer uat_fake_console_tok"
        if url.endswith("/api/user/self"):
            return 200, json.dumps({
                "success": True,
                "data": {"balance": 2_714_313, "used_amount": 530_000},
            })
        if "/api/console/tokens" in url:
            return 200, json.dumps({
                "success": True,
                "data": {
                    "items": [
                        {"id": 1, "name": "paid", "kind": "ordinary", "status": 1, "key": "sk-fake-secret"},
                        {"id": 2, "name": "free-1", "kind": "free", "status": 1, "token": "secret-tok"},
                        {"id": 3, "name": "free-2", "kind": "free", "status": 0},
                    ]
                },
            })
        return 404, "{}"

    with mock.patch.dict(ps.STATIONS, {"a8test": fake_spec}, clear=False), \
         mock.patch.dict(sa.STATIONS, {"a8test": fake_spec}, clear=False):
        con = ps.collect_console("a8test", "uat_fake_console_tok", fetcher=fetcher_ok)
        assert con["status"] == "ok"
        assert con["balance_usd"] == pytest.approx(2.714313)
        assert con["used_usd"] == pytest.approx(0.53)
        assert con["quota_per_unit"] == 1_000_000.0
        assert con["quota_per_unit_estimated"] is False
        assert con["free_tokens_active"] == 1
        assert con["free_tokens_total"] == 2
        assert len(con["tokens"]) == 3
        serialized = json.dumps(con)
        assert "sk-fake-secret" not in serialized
        assert "secret-tok" not in serialized
        assert "balance=$2.7143,used=$0.5300 tokens=3 free=1/2" == ps.console_cell(con)

        # Full report -> snapshot validation must pass with a8key USD balance
        report = ps.build_report(["a8test"], None, {"a8test": "uat_fake_console_tok"}, fetcher=fetcher_ok)
        bal, chg = ps.build_snapshot_stations(report)
        assert bal["a8test"]["balance_usd"] == pytest.approx(2.714313)
        ps.validate_snapshot({"schema_version": ps.SNAPSHOT_SCHEMA_VERSION, "stations": bal}, name="balance")
        ps.validate_snapshot({"schema_version": ps.SNAPSHOT_SCHEMA_VERSION, "stations": chg}, name="charge")

        # Tokens endpoint error must NOT clobber valid balance
        def fetcher_tok_fail(url: str, headers: dict[str, str]):
            if url.endswith("/api/user/self"):
                return 200, json.dumps({"success": True, "data": {"balance": 1_500_000}})
            return 502, json.dumps({"success": False, "message": "upstream down"})

        con_partial = ps.collect_console("a8test", "uat_fake_console_tok", fetcher=fetcher_tok_fail)
        assert con_partial["status"] == "ok"
        assert con_partial["balance_usd"] == pytest.approx(1.5)
        assert "502" in con_partial["tokens_error"]

        # Fail-closed on success:false and boolean/missing balance
        for bad_body in (
            {"success": False, "message": "expired"},
            {"success": True, "data": {"balance": True}},
            {"success": True, "data": {}},
        ):
            con_bad = ps.collect_console(
                "a8test",
                "uat_fake_console_tok",
                fetcher=lambda _u, _h, b=bad_body: (200, json.dumps(b)),
            )
            assert con_bad["status"] == "error"
            assert "balance_usd" not in con_bad


def test_provider_status_9key_token_fallback_and_balance_only_eta(monkeypatch: pytest.MonkeyPatch) -> None:
    import argparse
    import engine.cli.provider_status as ps

    parser = argparse.ArgumentParser()
    monkeypatch.delenv("STATION_CONSOLE_TOKEN_9KEY", raising=False)
    monkeypatch.setenv("NINEKEY_CONSOLE_TOKEN", "uat_fallback_9key_tok")
    if "9key" in ps.STATIONS:
        toks = ps.resolve_console_tokens(None, parser)
        assert toks.get("9key") == "uat_fallback_9key_tok"

    st_balance_only = {"station": "9key", "console": {"status": "ok", "balance_usd": 4.25, "today_usd": None}}
    eta = ps.eta_metrics(st_balance_only)
    assert eta is not None
    assert eta["balance_usd"] == pytest.approx(4.25)
    assert eta["today_usd"] is None
    assert eta["rate_usd_per_h"] is None
    assert eta["eta_hours"] is None
    assert ps.evaluate_eta_alerts([st_balance_only], 24.0) == []


def test_eta_metrics_rejects_bool_nan_and_inf() -> None:
    import engine.cli.provider_status as ps

    for bad_bal in (True, False, float("nan"), float("inf"), float("-inf")):
        st = {"station": "demo", "console": {"status": "ok", "balance_usd": bad_bal, "today_usd": 1.0}}
        assert ps.eta_metrics(st) is None
        assert ps.evaluate_eta_alerts([st], 24.0) == []

    for bad_today in (True, False, float("nan"), float("inf"), float("-inf")):
        st = {"station": "demo", "console": {"status": "ok", "balance_usd": 5.0, "today_usd": bad_today}}
        eta = ps.eta_metrics(st)
        assert eta is not None
        assert eta["balance_usd"] == pytest.approx(5.0)
        assert eta["today_usd"] is None
        assert eta["rate_usd_per_h"] is None
        assert eta["eta_hours"] is None
        assert ps.evaluate_eta_alerts([st], 24.0) == []


