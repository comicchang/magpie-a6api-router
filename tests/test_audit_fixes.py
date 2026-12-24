"""Behavior regression tests for multi-node single-writer, realtime peak price_change re-opt,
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


# ---- 2. Realtime peak/off-peak pricing & non-blacklisting price_change -----

def test_price_change_uses_realtime_peak_pricing_without_blacklisting(tmp_path: Path) -> None:
    """标价变动检测按原生峰谷实时价计算，永不拉黑，只发 price_change 驱动重刷新优化：
    1. peak_follow=True 峰时按 2× 峰价计费（或容差内） → 不触发 price_change；
    2. peak_follow=True 峰时涨价（11250）或降价（5000） → 触发 price_change 且不含 blacklist；
    3. peak_follow=True 谷时仍收峰价（7500 vs 3750） → 触发 price_change 且不含 blacklist；
    4. 平价渠道（peak_follow=None）峰时调价 → 触发 price_change 且不含 blacklist。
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
            _pk_row(7894, base_in=3750, peak_follow=True),   # case 1: peak 2x fair (7500)
            _pk_row(7895, base_in=3750, peak_follow=True),   # case 2a: peak hike (11250)
            _pk_row(7896, base_in=3750, peak_follow=True),   # case 2b: peak drop (5000)
            _pk_row(7897, base_in=3750, peak_follow=True),   # case 3: off-peak charged peak (7500)
            _pk_row(7972, base_in=10000, peak_follow=None),  # case 4: flat channel changed in peak (20000)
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

    # Cases 1, 2a, 2b, 4 during peak window
    cs_peak = tmp_path / "charge_peak.json"
    cs_peak.write_text(
        json.dumps({
            "stations": {
                "a6api": {
                    "rows": [
                        _charge_row(7894, peak_ts - 120, 7500),
                        _charge_row(7894, peak_ts - 60, 7600),   # within rounding tolerance -> no trigger
                        _charge_row(7895, peak_ts - 120, 11250),
                        _charge_row(7895, peak_ts - 60, 11250),
                        _charge_row(7896, peak_ts - 120, 5000),
                        _charge_row(7896, peak_ts - 60, 5000),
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
        if a.get("kind") == "price_change" and a.get("source") == "charge_snapshot_listed"
    }
    assert 7894 not in listed_peak
    assert set(listed_peak) == {7895, 7896, 7972}
    assert all("blacklist" not in item for item in listed_peak.values())
    assert listed_peak[7895]["ratio"] > 1.0
    assert listed_peak[7896]["ratio"] < 1.0
    assert listed_peak[7896]["latest_ts"] == pytest.approx(peak_ts - 60)

    # Case 3: off-peak billed at peak price (7500 vs expected 3750) -> price_change, no blacklist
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
        if a.get("kind") == "price_change" and a.get("source") == "charge_snapshot_listed"
    }
    assert 7897 in listed_off
    assert "blacklist" not in listed_off[7897]
    assert listed_off[7897]["ratio"] > 1.0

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
    assert score_cache.SCHEMA_VERSION >= 7
    fp_peak = score_cache.snapshot_fingerprint([peak_follow_ch, flat_ch], peak_ctx={"now": peak_ts})
    fp_offpeak = score_cache.snapshot_fingerprint([peak_follow_ch, flat_ch], peak_ctx={"now": offpeak_ts})
    assert fp_peak != fp_offpeak


def test_real_wire_offpeak_snapshot_crossing_into_peak_does_not_invert_flat_vs_peak_follow() -> None:
    """真实平台 wire 形状回归（A6API 对平价渠道省略全部 peak_* 键，谷时快照的 peak_effective_* 等于基础价）：
    1. 13:58 CST（谷时）采集快照：#7947 peak_follow=True（base=4500, peak_active 缺失, peak_effective=4500, next_switch=14:00），
       #6780 平价渠道（base=7500, 无任何 peak_* 键）。
    2. 14:05 CST（跨入峰时）打分：#7947 必须翻倍至 9000（绝不沿用谷时的 peak_effective=4500），
       #6780 必须保持 7500（绝不被旧启发式翻倍至 15000），因此峰时 #6780 必须排在 #7947 前面！
    3. 13:59 CST（仍在谷时）打分：#7947 保持 4500，#6780 保持 7500，因此谷时 #7947 排在 #6780 前面！
    4. 14:06 CST（峰时）采集快照，18:05 CST（跨入谷时）打分：#6780 仍保持 7500（绝不减半至 3750），#7947 回落 4500 并反超！
    """
    from engine import peak_pricing

    obs_offpeak = datetime.datetime(2026, 12, 24, 5, 58, tzinfo=datetime.timezone.utc).timestamp()   # 13:58 CST
    switch_to_peak = datetime.datetime(2026, 12, 24, 6, 0, tzinfo=datetime.timezone.utc).timestamp()  # 14:00 CST
    in_peak = datetime.datetime(2026, 12, 24, 6, 5, tzinfo=datetime.timezone.utc).timestamp()         # 14:05 CST
    still_offpeak = datetime.datetime(2026, 12, 24, 5, 59, tzinfo=datetime.timezone.utc).timestamp()  # 13:59 CST
    switch_to_off = datetime.datetime(2026, 12, 24, 10, 0, tzinfo=datetime.timezone.utc).timestamp()  # 18:00 CST
    after_peak = datetime.datetime(2026, 12, 24, 10, 5, tzinfo=datetime.timezone.utc).timestamp()     # 18:05 CST

    base_common = {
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
        "observed_at": obs_offpeak,
    }
    # 真实谷时采集的 peak_follow 渠道：无 peak_active，peak_effective_* 存的是谷时生效价 4500
    ch_pk_offsnap = {
        **base_common,
        "channel_id": 7947,
        "supplier_id": 7947,
        "input_price_micros": 4500,
        "output_price_micros": 18000,
        "cache_read_price_micros": 90,
        "cache_write_price_micros": 0,
        "realtime_ratio_usd": 0.03,
        "peak_follow": True,
        "peak_multiplier_bps": 20000,
        "peak_effective_input_price_micros": 4500,
        "peak_effective_output_price_micros": 18000,
        "peak_effective_cache_read_price_micros": 90,
        "peak_next_switch_at": switch_to_peak,
    }
    # 真实平价渠道：完全省略全部 peak_* 键
    ch_flat_omitted = {
        **base_common,
        "channel_id": 6780,
        "supplier_id": 6780,
        "input_price_micros": 7500,
        "output_price_micros": 30000,
        "cache_read_price_micros": 150,
        "cache_write_price_micros": 0,
        "realtime_ratio_usd": 0.05,
    }

    assert peak_pricing.realtime_price_micros(ch_pk_offsnap, "input", at_ts=still_offpeak) == 4500.0
    assert peak_pricing.realtime_price_micros(ch_pk_offsnap, "input", at_ts=in_peak) == 9000.0
    assert peak_pricing.realtime_price_micros(ch_flat_omitted, "input", at_ts=in_peak) == 7500.0

    r_off = cr.rank_candidates([ch_pk_offsnap, ch_flat_omitted], baseline=None, now=still_offpeak)
    r_pk = cr.rank_candidates([ch_pk_offsnap, ch_flat_omitted], baseline=None, now=in_peak)
    assert [c.channel_id for c in r_off] == [7947, 6780]
    assert [c.channel_id for c in r_pk] == [6780, 7947]
    # 平价渠道 #6780 峰谷有效成本完全不变（不被误乘 2×）
    flat_off_cost = next(c.eff_cost for c in r_off if c.channel_id == 6780)
    flat_pk_cost = next(c.eff_cost for c in r_pk if c.channel_id == 6780)
    assert flat_pk_cost == pytest.approx(flat_off_cost, rel=1e-6)
    # 峰谷渠道 #7947 跨入峰时有效成本精确翻倍
    pk_off_cost = next(c.eff_cost for c in r_off if c.channel_id == 7947)
    pk_pk_cost = next(c.eff_cost for c in r_pk if c.channel_id == 7947)
    assert pk_pk_cost == pytest.approx(pk_off_cost * 2.0, rel=1e-6)

    # 反向切换：峰时采集快照跨入 18:05 CST 谷时，平价不减半、峰谷渠道回落 4500 反超
    ch_pk_peaksnap = {
        **ch_pk_offsnap,
        "observed_at": in_peak,
        "peak_active": True,
        "peak_effective_input_price_micros": 9000,
        "peak_effective_output_price_micros": 36000,
        "peak_effective_cache_read_price_micros": 180,
        "peak_next_switch_at": switch_to_off,
    }
    ch_flat_peaksnap = {**ch_flat_omitted, "observed_at": in_peak}
    r_after = cr.rank_candidates([ch_pk_peaksnap, ch_flat_peaksnap], baseline=None, now=after_peak)
    assert [c.channel_id for c in r_after] == [7947, 6780]
    flat_after_cost = next(c.eff_cost for c in r_after if c.channel_id == 6780)
    assert flat_after_cost == pytest.approx(flat_off_cost, rel=1e-6)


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


# ---- 6. Peer-synced periodic cold-pool optimization (anti-churn) -----------

def test_cold_models_due_uses_cluster_sync_and_staggers_oldest_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """跨机同步冷池定期优化：
    1. 本机或他机分片在间隔内写过 `last_applied_at` 或 `last_cold_opt_at` 的冷模型跳过（切主不抖动）；
    2. 到期冷模型按最久未优化优先排序，并受单轮错峰上限 `limit` 约束；
    3. 活跃模型绝不占冷池名额；未来异常时钟被拒信。
    """
    from engine import peer_sync

    now = 1_798_100_000.0
    interval = peer_sync.COLD_OPT_INTERVAL_S
    monkeypatch.setenv("MAGPIE_PEER_SYNC_DIR", str(tmp_path))
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-standby")

    # Peer primary recently optimized m_peer_fresh (last_cold_opt_at) and m_peer_applied (last_applied_at),
    # and optimized m_stale_old 8h ago.
    peers_dir = tmp_path / "peers"
    peers_dir.mkdir(parents=True, exist_ok=True)
    (peers_dir / "node-primary.json").write_text(
        json.dumps({
            "schema_version": peer_sync.SCHEMA_VERSION,
            "host": "node-primary",
            "updated_at": now - 60,
            "algo_version": peer_sync.ALGO_VERSION,
            "pool_meta": {
                "m_peer_fresh": {"scopes": {"default": {"last_cold_opt_at": now - 600}}},
                "m_peer_applied": {"scopes": {"default": {"last_applied_at": now - 1200}}},
                "m_stale_old": {"scopes": {"default": {"last_cold_opt_at": now - interval - 7200}}},
                "m_future_bogus": {"scopes": {"default": {"last_cold_opt_at": now + 99999}}},
            },
        }),
        encoding="utf-8",
    )

    # Local shard also published m_local_fresh recently.
    peer_sync.publish_pool_meta(
        {"m_local_fresh": {"last_cold_opt_at": now - 300}},
        account_id="default",
        now=now,
        sync_dir=tmp_path,
    )

    all_models = [
        "m_active",
        "m_peer_fresh",
        "m_peer_applied",
        "m_local_fresh",
        "m_stale_old",
        "m_never_seen",
        "m_future_bogus",
    ]
    due_cap2 = peer_sync.cold_models_due(
        all_models,
        active_models=["m_active"],
        account_id="default",
        interval_s=interval,
        limit=2,
        now=now,
        sync_dir=tmp_path,
    )
    # Never-seen & future-bogus (treated as 0.0) come before m_stale_old; capped at 2
    assert due_cap2 == ["m_future_bogus", "m_never_seen"]

    due_all = peer_sync.cold_models_due(
        all_models,
        active_models=["m_active"],
        account_id="default",
        interval_s=interval,
        limit=10,
        now=now,
        sync_dir=tmp_path,
    )
    assert due_all == ["m_future_bogus", "m_never_seen", "m_stale_old"]
    assert "m_active" not in due_all
    assert "m_peer_fresh" not in due_all
    assert "m_peer_applied" not in due_all
    assert "m_local_fresh" not in due_all

    # After stamping m_stale_old as cold-checked, it disappears immediately cluster-wide
    peer_sync.publish_pool_meta(
        {"m_stale_old": {"last_cold_opt_at": now}},
        account_id="default",
        now=now,
        sync_dir=tmp_path,
    )
    assert "m_stale_old" not in peer_sync.cold_models_due(
        all_models,
        active_models=["m_active"],
        account_id="default",
        interval_s=interval,
        limit=10,
        now=now + 60,
        sync_dir=tmp_path,
    )
