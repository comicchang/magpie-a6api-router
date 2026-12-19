"""Regression tests for description filters, pool strategy, HTTP fallback, and scope dedup."""
from __future__ import annotations

import sys
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from engine import a6api_http as http_mod  # noqa: E402
from engine import a6api_pool_gates as gates  # noqa: E402
from engine import a6api_pool_ops as ops  # noqa: E402
from engine import a6api_scope as scope  # noqa: E402
from engine import channel_ranker as cr  # noqa: E402


def _make_row(
    cid: int,
    *,
    model: str = "deepseek-v4.1-flash-1214",
    inp: int = 4500,
    hit: int = 8500,
    sr24: int = 9900,
    sr_rec: int = 9900,
    ttft: int = 5000,
    c24: int = 100_000,
    sup: int | None = None,
    desc: str = "官方直连，稳定高速",
) -> dict:
    return {
        "model_name": model,
        "channel_id": cid,
        "supplier_id": cid if sup is None else sup,
        "pricing_currency": "USD",
        "pricing_unit": "per_1m_tokens",
        "charge_type": "per_token",
        "input_price_micros": inp,
        "output_price_micros": inp * 4,
        "cache_read_price_micros": max(1, inp // 50),
        "cache_write_price_micros": inp,
        "realtime_ratio_usd": inp / 150_000.0,
        "cache_hit_state": "rate" if hit > 0 else "zero",
        "cache_hit_rate_24h": hit,
        "sample_count": 100,
        "calls_24h": c24,
        "success_rate_24h": sr24,
        "recent_success_rate": sr_rec,
        "success_rate_7d": sr24,
        "p50_ttft_ms": ttft,
        "recent_p50_ms": ttft,
        "listing_availability": 1,
        "description": desc,
    }


def test_prompt_inject_description_positives_and_negations() -> None:
    positives = [
        "焚诀不降智，低价稳定 固定焚诀注入",
        "不降智稳定，固定注入",
        "不降智 高缓 自带sub反代注入4500左右 免费开了 fast",
        "99%不降智，稳定，高速，有注入约 5K token 隐藏提示词，介意勿用",
        "Red_Cyber-网络安全学习-7000多注入",
        "智谱 Coding Plan / cbcn / 阿里云混池，号池自带不超过200t微量注入，不保缓存",
        "👑良心wb官渠，主打低价稳定，预有官方提示词，自测使用🔥",
        "🌟wb官方渠道，预官方提示词，低价、高速",
        "DeepSeek V4.1 Flash 弱审核版：提示词实现，约去除70-80%限制，每次附带约6.4k tokens提示词",
        "Stabil | Keine Fähigkeitsminderung | Prompt-Injektion unterstützt",
        "Stable performance, no capability degradation, custom system prompt injection supported",
        "Stable without capability degradation, supports burn-formula injection",
        "WB proxy, quality: medium, caching: no, speed: medium, injection: low",
        "蒸馏专用渠道 不定时下架 有注入",
        "不降智焚决-plus、已开fast、稳定、80-95缓",
    ]
    for desc in positives:
        assert cr.prompt_inject_description(desc), f"expected prompt_inject match: {desc!r}"

    negatives = [
        "非焚诀,原生不降智,立住规矩不烧心💗",
        "⭐官key 保真 高并发 个人90+缓存，不要看单渠道会被拉低，无注入提示词",
        "官方直连，0注入，禁止破限、提示词注入",
        "caching: yes, injection: none",
        "no prompt injection, high cache",
        "高速稳定直连",
    ]
    for desc in negatives:
        assert not cr.prompt_inject_description(desc), f"false positive prompt_inject: {desc!r}"


def test_bait_description_degraded_and_negations() -> None:
    positives = [
        "智力workbuddy级，微降智，速度稍慢",
        "workbuddy智力速度稍慢有缓存",
        "5x混合号池默认降智随用随测",
        "稳定team号池可能降智，随用随测",
        "偶尔降智，不保智商",
        "蒸馏版小模型",
        "真实自部署abliterated模型，无审查，高缓",
        "Model Uncensored",
        "GLM-5.3 Flash 弱审核版(提示词实现,约解除70-80%限制,非官方原版)",
        "伪key",
        "自动路由到官方最新模型",
        "首字很高，t/s也很慢",
        "WB proxy, quality: medium, caching: no, speed: medium, injection: low",
    ]
    for desc in positives:
        assert cr.bait_description(desc), f"expected bait match: {desc!r}"

    negatives = [
        "99%不降智，高缓存，自动轮训，降智踢号！~#Prism lq",
        "随用随测,降智请评论,立即整改",
        "6009 二号池 ... 降智检共用同种方法",
        "不掺假降智，长期稳定，让您用的安心、放心。",
        "官方直连一手渠道，100%原版不降智不掺假",
        "免费fast，不降智，80缓存，稳定，不破甲，禁止蒸馏",
        "model Distill VIp and VIP",
        "满血b300自部署，高速，优质，保真，可过kvv，可蒸馏",
        "一般不降智 用前自测",
    ]
    for desc in negatives:
        assert not cr.bait_description(desc), f"false positive bait: {desc!r}"


def test_no_cache_and_unstable_cache_descriptions() -> None:
    for desc in (
        "👍超低价 高稳定 高并发 没有缓存 介意勿用",
        "🐟全天稳定 极速首字 没缓存 但快",
        "聚合渠道-没缓",
        "号池自带不超过200t微量注入，不保缓存",
        "caching: no, speed: medium, injection: low",
    ):
        assert cr.no_cache_description(desc), f"expected no_cache match: {desc!r}"

    # Mocking competitors' no-cache channels must NOT be misclassified as no-cache
    assert not cr.no_cache_description(
        "😍🥵适合夜间挂机，高缓，首字尾字优秀，晚上安逸，是否挤前排低价无缓非常烧心?晚上安心挂这个吧"
    )

    clean = _make_row(100, desc="高缓存 低延迟 高并发")
    repairing = _make_row(101, desc="deepseek绝绝绝不烧心，有缓存，缓存尽力维持修复中~")
    ranked = cr.rank_candidates([repairing, clean], baseline=None)
    assert [c.channel_id for c in ranked] == [100, 101]
    assert ranked[1].eligible is True
    assert ranked[1].score > ranked[0].score * 1.10


def test_rank_pin_candidates_excludes_degraded_and_injected() -> None:
    rows = [
        _make_row(7269, model="gpt-6.2-sol", inp=11300, hit=9160, desc="稳定team号池可能降智，随用随测"),
        _make_row(286, model="gpt-6.2-sol", inp=11300, hit=8000, desc="焚诀不降智，低价稳定 固定焚诀注入"),
        _make_row(2757, model="gpt-6.2-sol", inp=14500, hit=8275, desc="高并发"),
        _make_row(3016, model="gpt-6.2-sol", inp=14500, hit=8110, desc="高效稳定"),
    ]
    res = gates.rank_pin_candidates(rows, "gpt-6.2-sol")
    assert set(res["pins"]) == {2757, 3016}
    excl = {e["channel_id"]: e["why"] for e in res["excluded"]}
    assert excl[7269] == "bait_or_cross_model_description"
    assert excl[286] == "prompt_injected_description"


def test_member_target_preserves_lower_eff_cost_over_raw_spread_but_blocks_hard_overprice() -> None:
    # 1214 scenario: #7600 (1.50x raw, 93.5% hit -> lower eff_cost) must stay ahead of #5244 (1.33x raw, 67.3% hit -> higher eff_cost)
    rows_1214 = [
        _make_row(7894, inp=4500, hit=8471),
        _make_row(7896, inp=4500, hit=8500),
        _make_row(7600, inp=6750, hit=9350),
        _make_row(5244, inp=6000, hit=6731),
    ]
    mt_1214 = gates.member_target("deepseek-v4.1-flash-1214", rows_1214)
    assert 7600 in mt_1214["members"], f"expected #7600 kept in {mt_1214['members']}"
    assert 5244 not in mt_1214["members"]

    # glm-5.4 scenario: #3568 at 1.86x raw ($0.078 vs $0.042) must still be excluded & marked evict_bad
    rows_glm = [
        _make_row(7896, model="glm-5.4", inp=42000, hit=9230),
        _make_row(7894, model="glm-5.4", inp=42000, hit=9308),
        _make_row(3568, model="glm-5.4", inp=77970, hit=7524),
    ]
    mt_glm = gates.member_target("glm-5.4", rows_glm)
    assert mt_glm["members"] == [7894, 7896] or set(mt_glm["members"]) == {7894, 7896}
    assert 3568 in mt_glm["evict_bad"]


def test_plan_member_ops_breaks_lazy_add_winner_ok_min_keep_deadlock() -> None:
    # glm-5.4 live deadlock: current=[3568 (evict_bad), 7896 (winner)], target=[7896, 7894]
    # winner_ok=True and score[7894] > core_threshold used to hold 7894 while min_keep held 3568 forever.
    res = ops.plan_member_ops(
        current=[3568, 7896],
        target=[7896, 7894],
        schedulable={3568, 7896},
        healthy_schedulable={3568, 7896},
        evict_bad={3568},
        scores={7896: 0.00312, 7894: 0.00370, 3568: 0.00444},
        min_keep=2,
        lazy_pool=True,
        winner_ok=True,
        core_threshold=0.00312 * 1.15,
    )
    assert 7894 in res["adds"], f"deadlock! expected 7894 added, got {res}"


def test_clone_request_for_url_strips_stale_host_header() -> None:
    req = urllib.request.Request(
        "https://cf.a6api.net/api/subscriptions",
        headers={"Host": "cf.a6api.net", "Authorization": "Bearer tok", "New-Api-User": "123"},
        method="GET",
    )
    cloned = http_mod._clone_request_for_url(req, "https://api.a6api.vip/api/subscriptions")
    header_keys_lower = {k.lower() for k, _ in cloned.header_items()}
    assert "host" not in header_keys_lower
    assert cloned.get_header("Authorization") == "Bearer tok"
    assert cloned.get_header("New-api-user") == "123"


def test_fetch_model_rows_many_preserves_distinct_models_with_colliding_local_ids(monkeypatch) -> None:
    def fake_fetch(base, sess, uid, model, since_ts, *, page_size=100, max_pages=20, console_token=""):
        if model == "deepseek-v4.1-flash-1017":
            return ([{"id": 1, "model_name": model, "type": 2, "created_at": 200, "request_id": "req-1017-a"}], False)
        return ([{"id": 1, "model_name": model, "type": 2, "created_at": 199, "request_id": "req-1214-a"}], False)

    monkeypatch.setattr(scope, "fetch_model_rows", fake_fetch)
    rows, trunc = scope.fetch_model_rows_many(
        "https://cf.a6api.net", "tok", "1",
        ["deepseek-v4.1-flash-1017", "deepseek-v4.1-flash-1214", "deepseek-v4.1-flash-1214"],
        100,
        workers=1,
    )
    assert trunc == []
    models_seen = [r["model_name"] for r in rows]
    assert models_seen == ["deepseek-v4.1-flash-1017", "deepseek-v4.1-flash-1214"]


def test_overlay_live_member_stats_clears_stale_recent_p50_ms_to_avoid_fake_conflict() -> None:
    snap_row = _make_row(7894, inp=4500, hit=8471, ttft=9601)
    snap_row["recent_p50_ms"] = 7356
    subs_by_model = {
        "deepseek-v4.1-flash-1214": [{
            "id": 1,
            "channels": [{
                "channel_id": 7894,
                "state": "active",
                "market_stats": {
                    "p50_ttft_ms": 13311,
                    "recent_success_rate": 10000,
                },
            }],
        }],
    }
    overlaid = ops.overlay_live_member_stats([snap_row], subs_by_model)
    assert overlaid[0]["p50_ttft_ms"] == 13311
    assert "recent_p50_ms" not in overlaid[0]
    from engine import latency_gate
    assert latency_gate.quality_conflict(overlaid[0]) is False


def test_speed_and_tps_weights_demote_slow_buffered_and_exclude_sub_15_tps() -> None:
    from engine import a6api_recent_perf as rperf, latency_gate

    # 1. Two-sided ttft_factor & tps_factor
    assert latency_gate.ttft_factor(2500, 5000) < 1.0
    assert latency_gate.ttft_factor(15000, 5000) >= 2.5
    assert latency_gate.tps_factor(160.0, 80.0, reliable=True) < 1.0
    assert latency_gate.tps_factor(8.0, 80.0, reliable=True) >= 3.0

    # 2. body_slow now catches <15 tps even when sigma is wide (normal z-gate used to be unreachable)
    base = {"median_ms": 5000.0, "sigma_ms": 1500.0, "tps_reliable": True, "tps_median": 80.0, "tps_sigma": 25.0}
    assert latency_gate.verdict(5000, 9.0, base) == "body_slow"
    assert latency_gate.verdict(5000, 60.0, base) is None

    # 3. Fast streaming channel (#7600: $0.00675, 6.9s, 70 tps) beats slow buffered channel (#7894: $0.0045, 16s, no tps)
    #    and sub-10 tps channel (#9999) is disqualified as pathological_tps
    rows = []
    for i in range(10):
        r = _make_row(900 + i, inp=6700, hit=8500, ttft=5000)
        r["throughput_tps"] = 85.0
        r["last_sample_at"] = 1000
        r["observed_at"] = 1000
        rows.append(r)
    buffered_slow = _make_row(7894, inp=4500, hit=8500, ttft=9500)
    buffered_slow["throughput_tps"] = None
    buffered_slow["last_sample_at"] = 1000
    buffered_slow["observed_at"] = 1000
    fast_stream = _make_row(7600, inp=6750, hit=9150, ttft=4000)
    fast_stream["throughput_tps"] = 90.0
    fast_stream["last_sample_at"] = 1000
    fast_stream["observed_at"] = 1000
    crawling = _make_row(9999, inp=4500, hit=9000, ttft=5000)
    crawling["throughput_tps"] = 8.0
    crawling["last_sample_at"] = 1000
    crawling["observed_at"] = 1000

    ranked = cr.rank_candidates(rows + [buffered_slow, fast_stream, crawling], baseline=None)
    by_id = {c.channel_id: c for c in ranked}
    assert not by_id[9999].eligible and "pathological_tps" in by_id[9999].reasons
    assert by_id[7600].eligible and by_id[7894].eligible
    assert by_id[7600].score < by_id[7894].score

    # 4. recent_perf detects real <12 tps and >=20s frt from charge rows
    now = 10_000.0
    charge_rows = []
    for k in range(10):
        charge_rows.append({
            "type": 2, "model_name": "deepseek-v4.1-flash-1214", "channel": 100,
            "created_at": now - 60 * k, "completion_tokens": 600, "use_time": 10.0,
            "other": {"frt": 4000},
        })
        charge_rows.append({
            "type": 2, "model_name": "deepseek-v4.1-flash-1214", "channel": 200,
            "created_at": now - 60 * k, "completion_tokens": 120, "use_time": 15.0,
            "other": {"frt": 14000},
        })
    ev = rperf.recent_perf_from_rows(charge_rows, now=now)
    assert 200 in rperf.slow_channels_for(ev, "deepseek-v4.1-flash-1214")
    assert 100 not in rperf.slow_channels_for(ev, "deepseek-v4.1-flash-1214")
    mults = rperf.multipliers_for(ev, "deepseek-v4.1-flash-1214")
    assert mults[200] > 1.5


def test_lean_pool_shrinks_to_width_2_and_penalizes_low_cache_warning() -> None:
    # Only 2 strong candidates + 3 mediocre/expensive/low-cache ones -> must shrink to width 2, not pad to 3+
    rows = [
        _make_row(101, inp=6000, hit=8800, ttft=4000, desc="高缓存 稳定"),
        _make_row(102, inp=6500, hit=8600, ttft=4200, desc="高缓存 稳定"),
        _make_row(103, inp=10800, hit=6950, ttft=2400, desc="低缓请注意"),
        _make_row(104, inp=15000, hit=6100, ttft=3000, desc="Channel ID 104"),
        _make_row(105, inp=18000, hit=8000, ttft=4500, desc="大厂贵渠"),
    ]
    for r in rows:
        r["throughput_tps"] = 90.0
        r["last_sample_at"] = 1000
        r["observed_at"] = 1000
    mt = gates.member_target("deepseek-v4.1-flash-1214", rows)
    assert mt["members"] == [101, 102], f"expected lean width-2 pool [101, 102], got {mt['members']}"
    assert cr.low_cache_description("低缓请注意") is True


def test_two_piece_ttft_recent_cache_drop_and_warm_member_grace() -> None:
    from engine import a6api_pool_ops as pool_ops, a6api_recent_perf as rperf, latency_gate

    # 1. Two-piece ttft_factor: protects 9.4s high-cache cheap channel while crushing 15s-20s slow channel
    assert latency_gate.ttft_factor(9395, 6600) < 1.25
    assert latency_gate.ttft_factor(20000, 6600) >= 2.7

    # 2. recent_perf detects 5-sample sudden cache drop (<30% hit) when healthy cached peer exists
    now = 20_000.0
    rows = []
    for k in range(5):
        rows.append({
            "type": 2, "model_name": "deepseek-v4.1-flash-1214", "channel": 7947,
            "created_at": now - 60 * k, "prompt_tokens": 50000, "completion_tokens": 100, "use_time": 3.0,
            "other": {"frt": 4800, "cache_tokens": 40000},
        })
        rows.append({
            "type": 2, "model_name": "deepseek-v4.1-flash-1214", "channel": 5244,
            "created_at": now - 60 * k, "prompt_tokens": 50000, "completion_tokens": 100, "use_time": 4.0,
            "other": {"frt": 5200, "cache_tokens": 8000},
        })
    ev = rperf.recent_perf_from_rows(rows, now=now)
    assert 5244 in rperf.slow_channels_for(ev, "deepseek-v4.1-flash-1214")
    assert 7947 not in rperf.slow_channels_for(ev, "deepseek-v4.1-flash-1214")
    assert rperf.multipliers_for(ev, "deepseek-v4.1-flash-1214")[5244] >= 1.7

    # 3. warm_cache_grace holds a healthy member added <30m ago from marginal lazy_pool churn,
    #    while still immediately evicting evict_bad members
    snap_ts = 1_780_000_000.0
    plan_warm = pool_ops.plan_member_ops(
        current=[100, 101, 200],
        target=[100, 101],
        schedulable={100, 101, 200},
        scores={100: 1.0, 101: 1.05, 200: 1.40},
        created_at={100: snap_ts - 7200, 101: snap_ts - 7200, 200: snap_ts - 600},
        snapshot_ts=snap_ts,
        lazy_pool=True,
        policy_remove=True,
        min_keep=2,
    )
    assert plan_warm["removes"] == []
    assert any(h["channel_id"] == 200 and h["reason"] == "warm_cache_grace" for h in plan_warm["holds"])

    plan_bad = pool_ops.plan_member_ops(
        current=[100, 101, 200],
        target=[100, 101],
        schedulable={100, 101, 200},
        evict_bad={200},
        scores={100: 1.0, 101: 1.05, 200: 1.40},
        created_at={100: snap_ts - 7200, 101: snap_ts - 7200, 200: snap_ts - 600},
        snapshot_ts=snap_ts,
        lazy_pool=True,
        policy_remove=True,
        min_keep=2,
    )
    assert plan_bad["removes"] == [200]

    # 4. measured_hit_evidence exponential time decay: recent cache collapse dominates 12h-old high hit
    import datetime as _dt
    from engine import a6api_measured_hits as mh

    now_ts = 1_780_050_000.0
    events = []
    # 12 hours ago: 20 events at 90% hit
    for i in range(20):
        events.append({
            "station_id": "a6api",
            "channel_id": 5244,
            "model": "deepseek-v4.1-flash-1214",
            "occurred_at": _dt.datetime.fromtimestamp(now_ts - 12 * 3600 - i, tz=_dt.timezone.utc).isoformat(),
            "evidence_ref": {"usage_protocol": "openai"},
            "usage": {"prompt": 50000, "cache_read": 45000},
            "event_id": f"old-{i}",
        })
    # 10 minutes ago: 10 events at 20% hit
    for i in range(10):
        events.append({
            "station_id": "a6api",
            "channel_id": 5244,
            "model": "deepseek-v4.1-flash-1214",
            "occurred_at": _dt.datetime.fromtimestamp(now_ts - 600 - i, tz=_dt.timezone.utc).isoformat(),
            "evidence_ref": {"usage_protocol": "openai"},
            "usage": {"prompt": 50000, "cache_read": 10000},
            "event_id": f"new-{i}",
        })
    decayed = mh.measured_hit_evidence(events, now=now_ts, min_events=20)
    # Unweighted would be (20*0.9 + 10*0.2)/30 = 66.7%; with 3h half-life recent collapse dominates (<32%)
    assert decayed["hits"]["deepseek-v4.1-flash-1214"][5244] < 0.35

    # 5. Single-channel 100s slow channel (kimi #7583-like) must NOT self-normalize to multiplier=1.0
    solo_slow_rows = [
        {
            "type": 2, "model_name": "kimi-k3.1-pro", "channel": 7583,
            "created_at": now - 60 * k, "prompt_tokens": 50000, "completion_tokens": 200, "use_time": 110.0,
            "other": {"frt": 100000},
        }
        for k in range(6)
    ]
    ev_solo = rperf.recent_perf_from_rows(solo_slow_rows, now=now)
    assert 7583 in rperf.slow_channels_for(ev_solo, "kimi-k3.1-pro")
    assert rperf.multipliers_for(ev_solo, "kimi-k3.1-pro")[7583] >= 2.0

    # 6. Even 2 remaining samples of >=60s extreme slow channel prevent bounce-back re-admission
    ev_two = rperf.recent_perf_from_rows(solo_slow_rows[:2], now=now)
    assert 7583 in rperf.slow_channels_for(ev_two, "kimi-k3.1-pro")
    assert rperf.multipliers_for(ev_two, "kimi-k3.1-pro")[7583] >= 2.0
    assert cr.low_cache_description("高缓存 稳定") is False



