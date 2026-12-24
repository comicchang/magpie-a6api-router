"""Behavior regression tests for multi-node single-writer, peak price_spike exemption,
transient cooling eligibility, exhausted account hibernation, spend-watch copy, and
settled_coverage bounds.
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from engine import a6api_accounts as accounts  # noqa: E402
from engine import a6api_pool_gates_evidence as pge  # noqa: E402
from engine import a6api_pool_writer as pw  # noqa: E402
from engine import a6api_score_cache as score_cache  # noqa: E402
from engine import channel_ranker as cr  # noqa: E402
from engine.cli import a6api_billing_guard as bg  # noqa: E402
from engine.cli import a6api_route_alert as ra  # noqa: E402
from engine.cli import a6api_route_pin as rp  # noqa: E402
from engine.cli import a6api_spend_watch as sw  # noqa: E402
from engine.cli import a6api_status as st  # noqa: E402
from engine.cli import a6api_test_guard as tg  # noqa: E402


# ---- 1. Single-writer election, peer_sync integration & directory hygiene ---

def _write_peer(path: Path, payload: dict, mtime: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    os.utime(path, (mtime, mtime))


def test_peer_dir_hygiene_ignores_conflicts_tmp_and_stale(tmp_path: Path) -> None:
    now = 1_800_000_000.0
    peers = tmp_path / "peers"
    _write_peer(peers / "node-primary.json", {"host": "node-primary", "updated_at": now - 60}, now - 60)
    _write_peer(
        peers / "node-primary.sync-conflict-20261224-010203-ABCDEFG.json",
        {"host": "node-primary", "updated_at": now - 5},
        now - 5,
    )
    _write_peer(peers / ".node-primary.json.tmp", {"host": "node-primary", "updated_at": now}, now)
    _write_peer(peers / "node-primary.tmp.json", {"host": "node-primary", "updated_at": now}, now)
    _write_peer(
        peers / "node-old.json",
        {"host": "node-old", "updated_at": now - (pw.PEER_STALE_DROP_S + 300)},
        now - (pw.PEER_STALE_DROP_S + 300),
    )

    shards = pw.load_peer_shards(peers, now=now)
    assert [s["name"] for s in shards] == ["node-primary"]


def test_pool_writer_reuses_peer_sync_dir_and_host_id(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now = 1_800_000_000.0
    sync_root = tmp_path / "a6api-sync"
    _write_peer(
        sync_root / "peers" / "node-primary.json",
        {"host": "node-primary", "updated_at": now - 45},
        now - 45,
    )
    monkeypatch.delenv("A6API_PEERS_DIR", raising=False)
    monkeypatch.delenv("A6API_SYNC_DIR", raising=False)
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_root))
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-secondary")
    monkeypatch.setenv("A6API_POOL_WRITER_HOST", "node-primary")

    assert pw.resolve_peers_dir() == sync_root / "peers"
    dec = pw.pool_writer_decision(now=now)
    assert dec["allowed"] is False
    assert dec["role"] == "standby"
    assert dec["local_host"] == "node-secondary"
    assert dec["primary_host"] == "node-primary"


def test_pool_writer_election_and_failover(tmp_path: Path) -> None:
    now = 1_800_000_000.0
    peers = tmp_path / "peers"
    primary_host = "node-primary.example.invalid"
    secondary_host = "node-secondary.example.invalid"

    # Unconfigured -> single-node compatible write enabled
    unconf = pw.pool_writer_decision(env={}, local_host=secondary_host, peers_dir=peers, now=now)
    assert unconf["allowed"] is True
    assert unconf["role"] == "unconfigured"

    env = {"A6API_POOL_WRITER_HOST": primary_host, "A6API_PEERS_DIR": str(peers)}

    # Primary host always writes
    prim = pw.pool_writer_decision(env=env, local_host=primary_host, now=now)
    assert prim["allowed"] is True
    assert prim["role"] == "primary"

    # Fresh primary shard -> secondary skips writes
    _write_peer(peers / "node-primary.json", {"host": "node-primary", "updated_at": now - 120}, now - 120)
    standby = pw.pool_writer_decision(env=env, local_host=secondary_host, now=now)
    assert standby["allowed"] is False
    assert standby["role"] == "standby"

    # Stale primary shard beyond TTL -> secondary takes over (fail-open HA)
    stale_ts = now - (pw.DEFAULT_WRITER_LEASE_TTL_S + 60)
    _write_peer(peers / "node-primary.json", {"host": "node-primary", "updated_at": stale_ts}, stale_ts)
    # Conflict file with fresh timestamp must NOT block failover!
    _write_peer(
        peers / "node-primary.sync-conflict-20261224-020000-XYZ.json",
        {"host": "node-primary", "updated_at": now - 10},
        now - 10,
    )
    takeover = pw.pool_writer_decision(env=env, local_host=secondary_host, now=now)
    assert takeover["allowed"] is True
    assert takeover["role"] == "takeover"
    assert takeover["reason"] == "primary_writer_stale"

    # Missing primary shard -> fail-open takeover
    (peers / "node-primary.json").unlink()
    missing = pw.pool_writer_decision(env=env, local_host=secondary_host, now=now)
    assert missing["allowed"] is True
    assert missing["role"] == "takeover"
    assert missing["reason"] == "primary_writer_missing"


def test_cmd_apply_skips_cleanly_on_standby(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    now = 1_800_000_000.0
    sync_root = tmp_path / "sync"
    _write_peer(sync_root / "peers" / "node-primary.json", {"host": "node-primary", "updated_at": now - 10}, now - 10)
    monkeypatch.setenv("A6API_POOL_WRITER_HOST", "node-primary")
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_root))
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-secondary")
    monkeypatch.setattr(pw.time, "time", lambda: now)
    called = False

    def _boom(*_a, **_kw):
        nonlocal called
        called = True
        raise AssertionError("_cmd_apply_locked must not be called on standby")

    monkeypatch.setattr(rp, "_cmd_apply_locked", _boom)
    rc = rp.cmd_apply(argparse.Namespace(read_only=False))
    assert rc == 0
    assert called is False
    assert "standby_skip" in capsys.readouterr().err


# ---- 2. Realtime peak/off-peak pricing & zero-exemption price_spike --------

def test_price_spike_uses_realtime_peak_pricing_without_exemption(tmp_path: Path) -> None:
    """严格按原生峰谷价计算期望价（零直接豁免）：
    1. peak_follow=True 峰时按 2× 峰价计费 → ratio=1.00，不误报；
    2. peak_follow=True 峰时在峰价基础上再涨 1.5× → 报 price_spike（blacklist=False）；
    3. peak_follow=True 峰时在峰价基础上再涨 2.0× → 报 price_spike + blacklist=True；
    4. peak_follow=True 谷时仍收峰价 → 报 price_spike + blacklist=True；
    5. 平价渠道（peak_follow=None）峰时翻倍 → 报 price_spike + blacklist=True。
    """
    from engine import peak_pricing

    peak_ts = datetime.datetime(2026, 12, 24, 2, 30, tzinfo=datetime.timezone.utc).timestamp()   # 10:30 CST (peak)
    peak_next_switch = datetime.datetime(2026, 12, 24, 4, 0, tzinfo=datetime.timezone.utc).timestamp()  # 12:00 CST
    offpeak_ts = datetime.datetime(2026, 12, 24, 5, 0, tzinfo=datetime.timezone.utc).timestamp()  # 13:00 CST (off-peak)

    def _pk_row(cid: int, *, base_in: int = 3750, peak_follow=True) -> dict:
        if peak_follow:
            return {
                "model_name": "deepseek-v4.1-flash-1214",
                "channel_id": cid,
                "input_price_micros": base_in,
                "output_price_micros": base_in * 4,
                "cache_read_price_micros": base_in // 50,
                "cache_write_price_micros": 0,
                "cache_hit_rate": 85,
                "success_rate_24h": 9900,
                "observed_at": peak_ts - 600,
                "peak_follow": True,
                "peak_active": True,
                "peak_multiplier_bps": 20000,
                "peak_effective_input_price_micros": base_in * 2,
                "peak_effective_output_price_micros": base_in * 8,
                "peak_effective_cache_read_price_micros": (base_in // 50) * 2,
                "peak_next_switch_at": peak_next_switch,
            }
        return {
            "model_name": "deepseek-v4.1-flash-1214",
            "channel_id": cid,
            "input_price_micros": base_in,
            "output_price_micros": base_in * 4,
            "cache_read_price_micros": base_in // 50,
            "cache_write_price_micros": 0,
            "cache_hit_rate": 85,
            "success_rate_24h": 9900,
            "observed_at": peak_ts - 600,
            "peak_follow": None,
            "peak_active": None,
            "peak_multiplier_bps": None,
            "peak_effective_input_price_micros": None,
            "peak_next_switch_at": None,
        }

    channels_path = tmp_path / "a6api.channels.json"
    channels_path.write_text(
        json.dumps([
            _pk_row(7894, base_in=3750, peak_follow=True),   # case 1: peak 2x fair
            _pk_row(7895, base_in=3750, peak_follow=True),   # case 2: peak 1.5x over peak (11250)
            _pk_row(7896, base_in=3750, peak_follow=True),   # case 3: peak 2.0x over peak (15000)
            _pk_row(7897, base_in=3750, peak_follow=True),   # case 4: off-peak charged peak (7500)
            _pk_row(7972, base_in=10000, peak_follow=None),  # case 5: flat channel doubled in peak (20000)
        ]),
        encoding="utf-8",
    )

    def _charge_row(cid: int, ts: float, billed: int) -> dict:
        return {
            "type": 2,
            "created_at": ts,
            "model_name": "deepseek-v4.1-flash-1214",
            "channel": cid,
            "prompt_tokens": 20000,
            "quota": 100,
            "other": {"marketplace_price_input_micros": billed},
        }

    # Cases 1, 2, 3, 5 during peak window
    cs_peak = tmp_path / "charge_peak.json"
    cs_peak.write_text(
        json.dumps({
            "stations": {
                "a6api": {
                    "rows": [
                        _charge_row(7894, peak_ts - 120, 7500),
                        _charge_row(7894, peak_ts - 60, 7500),
                        _charge_row(7895, peak_ts - 120, 11250),
                        _charge_row(7895, peak_ts - 60, 11250),
                        _charge_row(7896, peak_ts - 120, 15000),
                        _charge_row(7896, peak_ts - 60, 15000),
                        _charge_row(7972, peak_ts - 120, 20000),
                        _charge_row(7972, peak_ts - 60, 20000),
                    ]
                }
            }
        }),
        encoding="utf-8",
    )
    peak_anomalies = ra.scan_passive_anomalies(
        root=tmp_path,
        now=peak_ts,
        usage_jsonl=tmp_path / "missing-usage.jsonl",
        charge_snapshot=cs_peak,
        channels_path=channels_path,
    )
    listed_peak = {
        a["channel_id"]: a
        for a in peak_anomalies
        if a.get("kind") == "price_spike" and a.get("source") == "charge_snapshot_listed"
    }
    assert 7894 not in listed_peak
    assert listed_peak[7895]["blacklist"] is False
    assert listed_peak[7895]["ratio"] == pytest.approx(1.5, abs=0.01)
    assert listed_peak[7896]["blacklist"] is True
    assert listed_peak[7896]["ratio"] == pytest.approx(2.0, abs=0.01)
    assert listed_peak[7896]["latest_ts"] == pytest.approx(peak_ts - 60)
    assert listed_peak[7972]["blacklist"] is True
    assert listed_peak[7972]["ratio"] == pytest.approx(2.0, abs=0.01)

    # Case 4: off-peak billed at peak price (7500 vs expected 3750) -> price_spike + blacklist=True
    cs_off = tmp_path / "charge_offpeak.json"
    cs_off.write_text(
        json.dumps({
            "stations": {
                "a6api": {
                    "rows": [
                        _charge_row(7897, offpeak_ts - 120, 7500),
                        _charge_row(7897, offpeak_ts - 60, 7500),
                    ]
                }
            }
        }),
        encoding="utf-8",
    )
    off_anomalies = ra.scan_passive_anomalies(
        root=tmp_path,
        now=offpeak_ts,
        usage_jsonl=tmp_path / "missing-usage.jsonl",
        charge_snapshot=cs_off,
        channels_path=channels_path,
    )
    listed_off = {
        a["channel_id"]: a
        for a in off_anomalies
        if a.get("kind") == "price_spike" and a.get("source") == "charge_snapshot_listed"
    }
    assert listed_off[7897]["blacklist"] is True
    assert listed_off[7897]["ratio"] == pytest.approx(2.0, abs=0.01)

    # Verify flat channel never gets 2x multiplied in helper
    flat_row = _pk_row(7972, base_in=10000, peak_follow=None)
    assert peak_pricing.realtime_price_micros(flat_row, "input", at_ts=peak_ts) == 10000.0
    assert peak_pricing.realtime_multiplier(flat_row, at_ts=peak_ts) == 1.0


def test_channel_ranker_flips_order_by_realtime_peak_price() -> None:
    """case 6: peak_follow（base 6000 / peak 12000）在谷时优于平价（10000），在峰时劣于平价（10000）。"""
    peak_ts = datetime.datetime(2026, 12, 24, 2, 30, tzinfo=datetime.timezone.utc).timestamp()
    next_sw = datetime.datetime(2026, 12, 24, 4, 0, tzinfo=datetime.timezone.utc).timestamp()
    offpeak_ts = datetime.datetime(2026, 12, 24, 5, 0, tzinfo=datetime.timezone.utc).timestamp()

    common = {
        "model_name": "deepseek-v4.1-flash-1214",
        "pricing_currency": "USD",
        "pricing_unit": "per_1m_tokens",
        "charge_type": "per_token",
        "cache_hit_state": "rate",
        "cache_hit_rate_24h": 8500,
        "sample_count": 100,
        "calls_24h": 50000,
        "success_rate_24h": 9950,
        "recent_success_rate": 9950,
        "p50_ttft_ms": 3000,
        "listing_availability": 1,
        "observed_at": peak_ts - 600,
    }
    peak_follow_ch = {
        **common,
        "channel_id": 7894,
        "supplier_id": 7894,
        "input_price_micros": 6000,
        "output_price_micros": 24000,
        "cache_read_price_micros": 120,
        "cache_write_price_micros": 0,
        "realtime_ratio_usd": 0.08,
        "peak_follow": True,
        "peak_active": True,
        "peak_multiplier_bps": 20000,
        "peak_effective_input_price_micros": 12000,
        "peak_effective_output_price_micros": 48000,
        "peak_effective_cache_read_price_micros": 240,
        "peak_next_switch_at": next_sw,
    }
    flat_ch = {
        **common,
        "channel_id": 7972,
        "supplier_id": 7972,
        "input_price_micros": 10000,
        "output_price_micros": 40000,
        "cache_read_price_micros": 200,
        "cache_write_price_micros": 0,
        "realtime_ratio_usd": 0.06667,
        "peak_follow": None,
        "peak_active": None,
        "peak_multiplier_bps": None,
        "peak_effective_input_price_micros": None,
        "peak_next_switch_at": None,
    }

    ranked_offpeak = [c.channel_id for c in cr.rank_candidates([peak_follow_ch, flat_ch], baseline=None, now=offpeak_ts)]
    ranked_peak = [c.channel_id for c in cr.rank_candidates([peak_follow_ch, flat_ch], baseline=None, now=peak_ts)]
    assert ranked_offpeak == [7894, 7972]
    assert ranked_peak == [7972, 7894]
    assert score_cache.SCHEMA_VERSION >= 6
    fp_peak = score_cache.snapshot_fingerprint([peak_follow_ch, flat_ch], peak_ctx={"now": peak_ts})
    fp_offpeak = score_cache.snapshot_fingerprint([peak_follow_ch, flat_ch], peak_ctx={"now": offpeak_ts})
    assert fp_peak != fp_offpeak


# ---- 3. Transient cooling & ultra_hit_cheap_quartile eligibility -----------

def test_transient_cooling_and_isolated_blip_stay_eligible_but_outages_do_not() -> None:
    def _row(cid: int, *, sr24: int, rsr: int, rem_s: int, fail_code: str = "upstream_error", tail_zero: bool = False) -> dict:
        buckets = (
            [{"sample_count": 10, "success_count": 0, "success_rate": 0}] * 2
            if tail_zero
            else [{"sample_count": 10, "success_count": 10, "success_rate": 10000}] * 2
        )
        return {
            "model_name": "glm-5.4",
            "channel_id": cid,
            "supplier_id": cid,
            "pricing_currency": "USD",
            "pricing_unit": "per_1m_tokens",
            "charge_type": "per_token",
            "input_price_micros": 20000,
            "output_price_micros": 60000,
            "cache_read_price_micros": 4000,
            "cache_write_price_micros": 0,
            "realtime_ratio_usd": 0.02,
            "cache_hit_state": "rate",
            "cache_hit_rate_24h": 9000,
            "sample_count": 100,
            "calls_24h": 20000,
            "success_rate_24h": sr24,
            "recent_success_rate": rsr,
            "p50_ttft_ms": 2000,
            "listing_availability": 1,
            "last_failure_code": fail_code,
            "last_failure_at": 1000,
            "last_success_at": 950,
            "cooldown_status": {"state": "cooling", "remaining_seconds": rem_s},
            "success_buckets": buckets,
        }

    transient = _row(1, sr24=9980, rsr=9600, rem_s=180)
    prolonged = _row(2, sr24=9980, rsr=9600, rem_s=900)
    collapsed = _row(3, sr24=9950, rsr=5000, rem_s=120)
    outage = _row(4, sr24=9950, rsr=9000, rem_s=120, tail_zero=True)

    assert pge._row_pool_healthy(transient) is True
    assert pge._row_pool_healthy(prolonged) is False
    assert pge._row_pool_healthy(collapsed) is False
    assert pge._row_pool_healthy(outage) is False

    ranked = {c.channel_id: c for c in cr.rank_candidates([transient, prolonged, collapsed, outage], baseline=None)}
    assert ranked[1].eligible is True
    assert "transient_cooling" in ranked[1].unknown
    assert ranked[2].eligible is False and "circuit_blocked" in ranked[2].reasons
    assert ranked[3].eligible is False and "circuit_blocked" in ranked[3].reasons
    assert ranked[4].eligible is False and "circuit_blocked" in ranked[4].reasons
    assert score_cache.SCHEMA_VERSION >= 5


def test_status_ultra_hit_cheap_quartile_is_warning_not_ineligible(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(st._measured_hits, "load_measured_hits", lambda: None)
    monkeypatch.setattr(st._recent_perf, "load_recent_perf", lambda: {})
    monkeypatch.setattr(st, "_verdicts_snapshot", lambda: {})
    rows = []
    for cid, inp, hit in (
        (7972, 41900, 9029),
        (228, 84000, 8808),
        (6384, 153000, 8300),
        (6388, 153000, 8200),
    ):
        rows.append({
            "model_name": "glm-5.3",
            "channel_id": cid,
            "supplier_id": cid,
            "pricing_currency": "USD",
            "pricing_unit": "per_1m_tokens",
            "charge_type": "per_token",
            "input_price_micros": inp,
            "output_price_micros": inp * 3,
            "cache_read_price_micros": inp // 5,
            "cache_write_price_micros": 0,
            "realtime_ratio_usd": inp / 1_000_000.0,
            "cache_hit_state": "rate",
            "cache_hit_rate_24h": hit,
            "sample_count": 100,
            "calls_24h": 50000,
            "success_rate_24h": 9900,
            "recent_success_rate": 10000,
            "p50_ttft_ms": 3000,
            "listing_availability": 1,
        })
    monkeypatch.setattr(st, "_market_items", lambda *_a, **_kw: (rows, None))
    monkeypatch.setattr(st, "_local_channel_rows", lambda: [])
    market = st.market_face("https://example.invalid", "sess", "tok", "1", 1)
    entry_7972 = next(r for r in market["byModel"]["glm-5.3"]["channels"] if r["channel"] == 7972)
    assert entry_7972["eligible"] is True
    assert "ultra_hit_cheap_quartile" in entry_7972["reasons"]


# ---- 4. Exhausted account hibernation, spend-watch copy, settled_coverage ---

def test_test_guard_hibernates_depleted_account_and_skips_env_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("A6API_ACCOUNTS", "default,backup")
    monkeypatch.setenv("A6API_ACCOUNT_DEFAULT_MODEL_TOKEN", "sk-test-def")
    monkeypatch.setenv("A6API_ACCOUNT_BACKUP_MODEL_TOKEN", "sk-test-bak")
    monkeypatch.setenv("A6API_ACCOUNT_BACKUP_DISABLED", "1")
    monkeypatch.setenv("MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "1")
    state_file = tmp_path / "accounts-state.json"
    accounts.save_account_state(
        {
            "schema_version": 1,
            "active_account": "default",
            "accounts": {
                "default": {
                    "status": "cooldown",
                    "reason": "test_guard.http_403_prededuct",
                    "cooldown_until": 100,
                    "fail_count": 2,
                    "last_balance_usd": 0.0,
                },
                "backup": {
                    "status": "cooldown",
                    "reason": "test_guard.http_403_prededuct",
                    "cooldown_until": 100,
                    "fail_count": 10,
                    "last_balance_usd": 0.0,
                },
            },
        },
        state_file,
    )
    probed: list[str] = []

    def _probe(aid: str, base: str = ""):
        probed.append(aid)
        return (False, 0.0, "余额 $0.0000 < $0.01")

    res = tg.run_test_guard(state_file, retry_s=300, now=200, probe=_probe)
    assert probed == ["default"]
    st_after = accounts.load_account_state(state_file)
    default_entry = st_after["accounts"]["default"]
    assert default_entry["status"] == "exhausted"
    assert default_entry["cooldown_until"] >= 200 + tg.EXHAUSTED_RETRY_BACKOFF_S
    assert any("休眠" in a["msg"] for a in res["alerts"])


def test_spend_watch_drift_message_references_pool_prices() -> None:
    summary = {
        "total": 1.0,
        "reqs": 20,
        "debt_rows": [],
        "hour_charge": 0.0,
        "day_charge": 1.0,
        "day_reqs": 20,
        "by_model": {
            "glm-5.4": {
                "reqs": 20,
                "charge": 1.0,
                "billed_input_micros": 100_000,
                "channels": {1: 20},
            }
        },
        "failure_rows": [],
    }
    market_by_model = {
        "glm-5.4": [
            {
                "channel_id": 2,
                "input_price_micros": 20_000,
                "recent_success_rate": 9900,
                "cache_hit_rate_24h": 9000,
            }
        ]
    }
    alerts = sw.evaluate(summary, 50.0, market_by_model, dict(sw.DEFAULT_THRESHOLDS))
    drift = next(a for a in alerts if a["kind"] == "drift")
    assert "pool-prices.json" in drift["msg"]
    assert "models.yml" not in drift["msg"]


def test_settled_coverage_clamps_cross_host_ratio_and_exposes_raw() -> None:
    counts = {"route_requests": 100, "charge_rows": 2993}
    assert bg.settled_coverage(counts) == 1.0
    assert bg.settled_coverage_raw(counts) == pytest.approx(29.93)
