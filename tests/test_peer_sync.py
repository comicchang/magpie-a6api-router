"""多机 Dropbox 分片同步（engine/peer_sync.py）全链路回归与对抗集成测试。"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from engine import a6api_pool_ops_channel_health as ch_health
from engine import a6api_write_state as ws
from engine import peer_sync as ps
from engine.cli import a6api_route_alert as ra
from engine.cli import a6api_route_pin as rp


def _market_row(model: str, cid: int, *, ratio: float = 0.006, observed_at: float = 1_797_900_000.0) -> dict:
    return {
        "model_name": model,
        "channel_id": cid,
        "supplier_id": cid,
        "listing_availability": 1,
        "supplier_channel_disabled": False,
        "user_channel_disabled": False,
        "observed_at": observed_at,
        "ratio": ratio,
        "realtime_ratio_usd": ratio,
        "pricing_currency": "USD",
        "pricing_unit": "per_1m_tokens",
        "charge_type": "per_token",
        "input_price_micros": 600_000,
        "output_price_micros": 1_200_000,
        "cache_read_price_micros": 60_000,
        "cache_hit_rate_24h": 9200,
        "cache_hit_state": "rate",
        "p50_ttft_ms": 900,
        "success_rate_24h": 9900,
        "recent_success_rate": 9900,
        "sample_count": 200,
        "calls_24h": 500,
    }


def test_narrow_pool_cross_host_denies_never_empty_member_targets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-1 端到端：3 渠道窄池三机各报 1 坏渠，经 member_targets 合并仍守住剩余池宽 ≥2 不打空。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_900_000.0
    model = "narrow-ds"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # Host B 报 7896（50 次），Host C 报 5243（5 次）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(model, 7896, expires_at=now + 1800, reason="multi_channel_circuit", errors=50, now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-c")
    ps.publish_unavailable(model, 5243, expires_at=now + 1800, reason="multi_channel_circuit", errors=5, now=now)

    # Host A 本机已拉黑 7986
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    local_unavail = tmp_path / "host-a-unavail.json"
    local_health = tmp_path / "host-a-health.json"
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", local_unavail)
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", local_health)
    ch_health.record_unavailable_channel(model, 7986, ttl_s=1800, path=local_unavail, now=now)

    # 场景 1：仅 3 条渠道 {7986, 7896, 5243}，Host A 本机剩 2 条 → 必须拒绝再吸纳他机拉黑
    rows3 = [_market_row(model, cid, observed_at=now - 10) for cid in (7986, 7896, 5243)]
    frame = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    t3 = rp.member_targets(rows3, [model], use_score_cache=False, peer_frame=frame)[model]
    assert set(t3["members"]) == {7896, 5243}

    # 场景 2：4 条渠道 {7986, 7896, 5243, 5244} → 只能再吸纳报错更重的 7896，保留 {5243, 5244}（宽度=2）
    rows4 = [_market_row(model, cid, observed_at=now - 10) for cid in (7986, 7896, 5243, 5244)]
    t4 = rp.member_targets(rows4, [model], use_score_cache=False, peer_frame=frame)[model]
    assert set(t4["members"]) == {5243, 5244}
    assert 7896 in set(t4["hard_unhealthy"])
    assert 5243 not in set(t4["hard_unhealthy"])

    # 场景 3：无可用候选快照时 fail-closed 返回空集，绝不盲目吸纳他机否定集合
    assert ps.select_pool_safe_peer_denies({7896: {"expires_at": now + 1800, "errors": 50}}, eligible_ids=set(), local_denied=set()) == set()


def test_route_pin_write_gate_peer_retry_after_scoped_and_emergency_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-2 & P0-6 端到端：经 a6api_route_pin.record_write/write_gate 真实路径共享 429、按账号隔离且不冻结 emergency 救池。"""
    sync_dir = tmp_path / "a6api-sync"
    state_a = tmp_path / "state-a"
    state_b = tmp_path / "state-b"
    now = 1_797_901_000.0
    model = "deepseek-v4.1-flash-1214"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # Host A 走真实 rp.record_write（内部显式传 _apply_state_dir()）命中 429
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setenv("MAGPIE_ROUTE_WRITE_STATE_DIR", str(state_a))
    monkeypatch.setattr(rp, "_apply_state_dir", lambda: state_a)
    rp.record_write(model, now=now, ok=False, status=429, retry_after_s=240, account_id="default")

    # Host B 走真实 rp.write_gate（隔离本机 state_b）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    monkeypatch.setenv("MAGPIE_ROUTE_WRITE_STATE_DIR", str(state_b))
    monkeypatch.setattr(rp, "_apply_state_dir", lambda: state_b)

    # 同账号 default 被拦截
    ok_def, reason_def = rp.write_gate(model, now=now + 10, account_id="default")
    assert ok_def is False
    assert "peer_retry_after(host-a)" in reason_def

    # emergency=True（--seed-empty 救空池）不得被他机退避冻结
    ok_emg, _ = rp.write_gate(model, now=now + 10, emergency=True, account_id="default")
    assert ok_emg is True

    # 另一账号 comicchang 严格隔离，不受 default 的 429 影响
    ok_other, _ = rp.write_gate(model, now=now + 10, account_id="comicchang")
    assert ok_other is True

    # 常规 ok 写成功（无历史 retry_after）不刷分片；解除后清除退避
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setenv("MAGPIE_ROUTE_WRITE_STATE_DIR", str(state_a))
    monkeypatch.setattr(rp, "_apply_state_dir", lambda: state_a)
    rp.record_write(model, now=now + 20, ok=True, account_id="default")

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    monkeypatch.setenv("MAGPIE_ROUTE_WRITE_STATE_DIR", str(state_b))
    monkeypatch.setattr(rp, "_apply_state_dir", lambda: state_b)
    ok_after, _ = rp.write_gate(model, now=now + 25, account_id="default")
    assert ok_after is True


def test_route_alert_does_not_echo_peer_quarantined_channels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-4 端到端：他机已风控的渠道不会被本机 route_alert 当成本机条目复播续命（杜绝 TTL 无限回声环）。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_902_000.0
    model = "deepseek-v4.1-flash-1214"
    channels = tmp_path / "a6api.channels.json"
    channels.write_text(
        json.dumps([_market_row(model, cid, observed_at=now - 10) for cid in (7986, 7896, 5243, 5244)]),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # Host A 已把 7986 写入 peer 分片
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_unavailable(model, 7986, expires_at=now + 1200, reason="multi_channel_circuit", errors=40, now=now)

    # Host B 收到 7986×5 + 7896×4 突发（本机 unavail 为空）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "host-b-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "host-b-health.json")

    plan = ra._select_multi_channel_circuit_evictions(
        model,
        {7986: 5, 7896: 4},
        channels_path=channels,
        unavailable_path=None,
        now=now + 30,
    )
    # 7986 归类为 peer_already_blacklisted（不进 already_blacklisted / to_blacklist，绝不复播续命）
    assert plan["peer_already_blacklisted"] == [7986]
    assert plan["already_blacklisted"] == []
    # 剩余池宽：{7896, 5243, 5244} 共 3 条，剔除 7896 后仍剩 2 条 → 仅新拉黑 7896
    assert plan["to_blacklist"] == [7896]
    assert plan["remaining_candidates"] == 2


def test_publish_evidence_preserves_source_ts_and_avoids_churn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-5：publish_evidence 携带真实源时间戳，内容不变零写盘，且陈旧本机证据不会被洗白成 0 秒龄。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_903_000.0
    stale_src_ts = now - 7 * 3600.0  # 7h 前的陈旧 channel-health
    model = "deepseek-v4.1-flash-1214"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")

    wrote1 = ps.publish_evidence(
        channel_health={"deny": {model: [7656]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=stale_src_ts,
        recent_perf={"slow_denied": {model: [6892]}, "overcharge_denied": {}, "multipliers": {}},
        recent_perf_ts=now - 60.0,
        now=now,
    )
    assert wrote1 is True

    # 30 秒后相同证据再次调用 → 必须零写盘（False），避免 Dropbox 抖动
    wrote2 = ps.publish_evidence(
        channel_health={"deny": {model: [7656]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=stale_src_ts,
        recent_perf={"slow_denied": {model: [6892]}, "overcharge_denied": {}, "multipliers": {}},
        recent_perf_ts=now - 60.0,
        now=now + 30.0,
    )
    assert wrote2 is False

    # Host B 读取：7h 前的 channel_health（>6h）自动失效不洗白；1min 前的 recent_perf 生效
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    p_deny, _, _ = ps.peer_channel_health(model, now=now + 30.0)
    assert p_deny == set()
    p_slow, _, _ = ps.peer_recent_perf(model, now=now + 30.0)
    assert p_slow == {6892}


def test_secret_value_scrubbing_snapshot_whitelist_and_min_observed_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-2 & P1-4：快照采用 min(observed_at) 判新鲜度、公开字段白名单防泄漏、值级脱敏且不误删 prompt_tokens。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_904_000.0
    model = "deepseek-v4.1-flash-1214"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")

    # 1. 值级脱敏 + prompt_tokens 不被误删
    ps.publish_pool_meta(
        {
            model: {
                "decision": "err Bearer abcdefgh12345678 sk-secret1234567890",
                "members": [5243],
                "api_key": "sk-drop-key",
            }
        },
        now=now,
    )
    shard_text = (sync_dir / "peers" / "host-a.json").read_text(encoding="utf-8")
    assert "abcdefgh12345678" not in shard_text
    assert "sk-secret1234567890" not in shard_text
    assert "sk-drop-key" not in shard_text
    assert ps._strip_secrets({"prompt_tokens": 1200, "token": "hide"}) == {"prompt_tokens": 1200}

    # 2. 快照公开字段白名单（保留公开 description 供诱饵/注入检测且脱敏，剔除私有字段）+ min(observed_at)
    mixed_peer_rows = [
        {
            **_market_row(model, 5243, observed_at=now - 10),
            "description": "正常渠道 Bearer secret12345678",
            "console_uid": "999",
            "realtime_ratio_unavailable": False,
            "authenticity_guaranteed": True,
            "supplier_name": "official-s1",
            "supplier_nickname": "s1",
        },
        _market_row(model, 5244, observed_at=now - 5000),  # 拖低 min(observed_at)
    ]
    assert ps.publish_channels_snapshot(mixed_peer_rows, models_fetched=[model]) is True
    saved_snap = json.loads((sync_dir / "snapshots" / "channels.host-a.json").read_text(encoding="utf-8"))
    assert all("console_uid" not in r for r in saved_snap)
    first_row = next(r for r in saved_snap if r["channel_id"] == 5243)
    assert "secret12345678" not in (first_row.get("description") or "")
    assert "正常渠道" in (first_row.get("description") or "")
    assert first_row["authenticity_guaranteed"] is True
    assert first_row["supplier_name"] == "official-s1"
    assert first_row["realtime_ratio_unavailable"] is False

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    # Host B 完整快照为 now - 600（min=now-600 > Host A 的 min=now-5000），不得被 Host A 残旧组合覆盖
    local_rows = [_market_row(model, 6001, observed_at=now - 600)]
    merged, adopted = ps.merge_fresher_peer_channels(local_rows, now=now)
    assert adopted == {}
    assert [r["channel_id"] for r in merged] == [6001]


def test_algo_manifest_version_gate_mode_and_measured_hits_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-7 & P0-8：算法摘要与默认告警模式（非静默只读）、实测缓存命中率跨机合并与集群摘要。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_905_000.0
    model = "deepseek-v4.1-flash-1214"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    manifest = ps.algo_manifest()
    assert manifest["algo_version"] == ps.ALGO_VERSION
    assert len(manifest["algo_digest"]) == 12
    monkeypatch.delenv("MAGPIE_A6_PEER_VERSION_GATE", raising=False)
    assert ps.version_gate_enforces_readonly() is False
    monkeypatch.setenv("MAGPIE_A6_PEER_VERSION_GATE", "readonly")
    assert ps.version_gate_enforces_readonly() is True

    # Host A 发布实测命中率与池中位价
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_evidence(measured_hits={"hits": {model: {5243: 0.91, 5244: 0.88}}}, measured_hits_ts=now - 30, now=now)
    ps.publish_pool_meta({model: {"members": [5243, 5244], "median_ratio": 0.006, "last_applied_at": now - 20}}, now=now)

    # Host B 合并实测命中率（本机已有 5243 优先保留本机值，缺失的 5244 从 Host A 补齐）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    frame = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    merged_mh = rp.merge_peer_measured_hits({"hits": {model: {5243: 0.95}}, "missing": {}}, [model], peer_frame=frame)
    assert merged_mh["hits"][model][5243] == pytest.approx(0.95)
    assert merged_mh["hits"][model][5244] == pytest.approx(0.88)

    # 同步冲突副本彻底忽略
    (sync_dir / "peers" / "host-a.sync-conflict-20261221.json").write_text(
        json.dumps({"host": "rogue", "algo_version": 99, "updated_at": now}),
        encoding="utf-8",
    )
    summary = ps.cluster_summary(now=now, sync_dir=sync_dir)
    assert summary["enabled"] is True
    assert summary["higher_version_peer"] is None
    assert summary["peer_pool_prices_count"] == 1


def test_peer_recent_apply_scoped_and_ignores_zero_write_observations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0-3 & P1-2：仅写 members/decision（未写 last_applied_at）不会触发他机 peer_recent_apply，且按账号隔离。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_906_000.0
    model = "deepseek-v4.1-flash-1214"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # Host A 仅上报观察成员（模拟 writes==0 轮次，不写 last_applied_at）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_pool_meta(
        {model: {"members": [5243, 5244], "decision": "fixed_pool", "median_ratio": 0.006}},
        account_id="default",
        now=now,
    )

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    assert ps.peer_recent_apply(model, account_id="default", now=now + 10) is None
    # 但 peer_pool_prices 依然可读到最新观察成员与中位价（P2-4 剪枝保护）
    prices = ps.peer_pool_prices(account_id="default", now=now + 10)
    assert prices[model]["members"] == [5243, 5244]
    assert prices[model]["median_ratio"] == pytest.approx(0.006)

    # Host A 真实写入 default 后，仅 default 命中 5min 防抖，comicchang 不受影响
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_pool_meta(
        {model: {"members": [5243, 5244], "last_applied_at": now + 20, "decision": "drift"}},
        account_id="default",
        now=now + 20,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    hit_def = ps.peer_recent_apply(model, account_id="default", now=now + 40)
    assert hit_def is not None and hit_def["host"] == "host-a"
    assert ps.peer_recent_apply(model, account_id="comicchang", now=now + 40) is None

    # 业务字段不变时重复 publish_pool_meta 必须零写盘（防 observed_at 抖动）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ps.publish_pool_meta(
        {model: {"members": [5243, 5244], "last_applied_at": now + 20, "decision": "drift"}},
        account_id="default",
        now=now + 50,
    ) is False


def test_statistically_dead_channels_do_not_inflate_peer_pool_width_and_apply_exec_has_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 2 P0-1 & P0-2 回归：统计学已死渠道不虚增可用池宽；a6api_apply_exec 正确导入 Path。"""
    from engine import a6api_apply_exec as ae

    assert ae.Path is Path

    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_907_000.0
    model = "narrow-mixed"
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # Host B 报 A(7986) 与 B(7896) 不可用
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(model, 7986, expires_at=now + 1800, reason="multi_channel_circuit", errors=20, now=now)
    ps.publish_unavailable(model, 7896, expires_at=now + 1800, reason="multi_channel_circuit", errors=10, now=now)

    # Host A 快照：A(7986), B(7896) 健康，但 C(9001), D(9002) 成功率仅 10%（虽未下架但 _row_pool_healthy 拒之门外）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "a-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "a-health.json")
    dead_c = {**_market_row(model, 9001, observed_at=now - 10), "success_rate_24h": 1000, "recent_success_rate": 1000}
    dead_d = {**_market_row(model, 9002, observed_at=now - 10), "success_rate_24h": 1000, "recent_success_rate": 1000}
    rows = [
        _market_row(model, 7986, observed_at=now - 10),
        _market_row(model, 7896, observed_at=now - 10),
        dead_c,
        dead_d,
    ]
    # 真实可用池宽仅为 {7986, 7896}（宽度=2），他机风控不得把 {7986, 7896} 打穿
    assert ps.eligible_channel_ids_from_rows(rows, model) == {7986, 7896}
    frame = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    target = rp.member_targets(rows, [model], use_score_cache=False, peer_frame=frame)[model]
    assert set(target["members"]) == {7986, 7896}


def test_round4_p0_regressions_scoped_evidence_bait_desc_route_alert_and_peer_soft_width(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 4 全套 P0 回归：单模型增量证据不清空它模、诱饵描述跨机一致、route_alert 池宽同源、他机软剔保宽≥2。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_908_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：单模型 scoped_models 增量发布，绝不清空 model-a / model-b 证据
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_evidence(
        channel_health={"deny": {"model-a": [101], "model-b": [202]}, "soft_deny": {}, "penalties": {}},
        recent_perf={"slow_denied": {"model-a": [103]}, "overcharge_denied": {}, "multipliers": {}},
        measured_hits={"hits": {"model-a": {104: 0.92}}},
        scoped_models=["model-a", "model-b"],
        now=now,
    )
    ps.publish_evidence(
        channel_health={"deny": {}, "soft_deny": {}, "penalties": {}},
        recent_perf={"slow_denied": {}, "overcharge_denied": {}, "multipliers": {}},
        measured_hits={"hits": {"model-c": {304: 0.88}}},
        scoped_models=["model-c"],
        now=now + 10,
    )
    doc = json.loads((sync_dir / "peers" / "host-a.json").read_text(encoding="utf-8"))
    assert doc["channel_health"]["deny"] == {"model-a": [101], "model-b": [202]}
    assert doc["recent_perf"]["slow_denied"] == {"model-a": [103]}
    assert doc["measured_hits"]["hits"] == {"model-a": {"104": 0.92}, "model-c": {"304": 0.88}}

    # 2. P0-2：快照保留公开 description，他机采纳后诱饵渠道 7001 仍被精准剔除
    m_bait = "bait-model"
    bait_rows = [
        {**_market_row(m_bait, 7001, ratio=0.004, observed_at=now - 5), "description": "报错自动切换其他模型 非满血"},
        _market_row(m_bait, 7002, ratio=0.006, observed_at=now - 5),
        _market_row(m_bait, 7003, ratio=0.006, observed_at=now - 5),
    ]
    assert ps.publish_channels_snapshot(bait_rows, models_fetched=[m_bait]) is True
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "b-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "b-health.json")
    adopted_rows, adopted_map = ps.merge_fresher_peer_channels([], models=[m_bait], now=now)
    assert adopted_map == {m_bait: "host-a"}
    t_bait = rp.member_targets(adopted_rows, [m_bait], use_score_cache=False)[m_bait]
    assert 7001 not in t_bait["members"]
    assert set(t_bait["members"]) == {7002, 7003}

    # 3. P0-3 + P1-1：route_alert._eligible_snapshot_channel_ids 剔除已死/缓存坍缩/诱饵渠道，绝不拉黑仅剩的 2 条健康渠道
    m_ra = "ra-narrow"
    snap_ra = tmp_path / "ra.channels.json"
    snap_ra.write_text(
        json.dumps([
            _market_row(m_ra, 1001, observed_at=now - 5),
            _market_row(m_ra, 1002, observed_at=now - 5),
            {**_market_row(m_ra, 9001, observed_at=now - 5), "success_rate_24h": 1000, "recent_success_rate": 1000},
            {**_market_row(m_ra, 9002, observed_at=now - 5), "cache_hit_rate_24h": 500, "sample_count": 200},
            {**_market_row(m_ra, 9003, observed_at=now - 5), "description": "非满血 报错自动切换其他模型"},
        ]),
        encoding="utf-8",
    )
    assert ra._eligible_snapshot_channel_ids(m_ra, channels_path=snap_ra) == {1001, 1002}
    plan = ra._select_multi_channel_circuit_evictions(
        m_ra, {1001: 10, 1002: 8}, channels_path=snap_ra, unavailable_path=tmp_path / "ra-unavail.json", now=now,
    )
    assert plan["to_blacklist"] == []
    assert plan["skipped_for_pool_width"] == [1001, 1002]
    assert plan["remaining_candidates"] == 2

    # 4. P0-4：3 渠道窄池，Host A 报 2001 慢、Host B 报 2002 慢 → Host C 软剔后仍保池宽 ≥2
    m_soft = "narrow-soft"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_evidence(
        recent_perf={"slow_denied": {m_soft: [2001]}, "overcharge_denied": {}, "multipliers": {}},
        recent_perf_ts=now - 10,
        scoped_models=[m_soft],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_evidence(
        recent_perf={"slow_denied": {m_soft: [2002]}, "overcharge_denied": {}, "multipliers": {}},
        recent_perf_ts=now - 10,
        scoped_models=[m_soft],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-c")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "c-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "c-health.json")
    soft_rows = [_market_row(m_soft, cid, observed_at=now - 5) for cid in (2001, 2002, 2003)]
    frame_c = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    elig_c = {m_soft: ps.eligible_channel_ids_from_rows(soft_rows, m_soft)}
    slow_c = rp.slow_denied_by_model(
        [m_soft], evidence={"models": {}}, peer_frame=frame_c, eligible_ids_by_model=elig_c,
    )
    assert len(slow_c[m_soft]) == 1  # 最多只能采纳 1 条，保剩余池宽 ≥2
    t_soft = rp.member_targets(
        soft_rows, [m_soft], use_score_cache=False, slow_denied_by_model=slow_c, peer_frame=frame_c,
    )[m_soft]
    assert len(t_soft["members"]) == 2


def test_round6_p0_regressions_rank_candidates_unified_budget_model_ts_dropbox_conflict_and_single_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 6 全套 P0/P1 回归：rank_candidates 同源、硬软统一预算、逐模型时间戳、Dropbox 冲突副本与单渠护栏。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_909_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：病态慢（60s TTFT）与无价渠道不得计入池宽，防止他机风控把 2 条健康渠道清空或全置病态渠
    m_p1 = "rank-elig-model"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(m_p1, 1001, expires_at=now + 1800, reason="multi_channel_circuit", errors=20, now=now)
    ps.publish_unavailable(m_p1, 1002, expires_at=now + 1800, reason="multi_channel_circuit", errors=10, now=now)

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "r6-a-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "r6-a-health.json")
    rows_unpriced = [
        _market_row(m_p1, 1001, observed_at=now - 5),
        _market_row(m_p1, 1002, observed_at=now - 5),
        {**_market_row(m_p1, 9001, observed_at=now - 5), "ratio": 0, "realtime_ratio_usd": 0, "input_price_micros": None, "output_price_micros": None, "cache_read_price_micros": None},
        {**_market_row(m_p1, 9002, observed_at=now - 5), "p50_ttft_ms": 60_000},
    ]
    assert ps.eligible_channel_ids_from_rows(rows_unpriced, m_p1) == {1001, 1002}
    frame = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    t_p1 = rp.member_targets(rows_unpriced, [m_p1], use_score_cache=False, peer_frame=frame)[m_p1]
    assert {1001, 1002}.issubset(set(t_p1["members"]))
    assert 1001 not in set(t_p1["hard_unhealthy"]) and 1002 not in set(t_p1["hard_unhealthy"])

    # 2. P0-2：本机 overcharge={1003} + 他机 unavailable={1001} 在 3 渠窄池走统一预算，严守池宽 ≥2
    m_p2 = "unified-budget"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(m_p2, 1001, expires_at=now + 1800, reason="single_channel_burst", errors=10, now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    rows_p2 = [_market_row(m_p2, cid, observed_at=now - 5) for cid in (1001, 1002, 1003)]
    frame_p2 = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    fake_verdicts = {
        "channels": {
            f"{m_p2}:1003": {
                "state": "overcharge",
                "evidence": {
                    "price_ratio": 5.0,
                    "cmp_reqs": 10,
                    "cmp_eff_micros": 3000,
                    "listed_input_micros": 1000,
                    "cmp_drift_frames": [1, 2],
                },
            }
        }
    }
    hard_d, over_d, slow_d, soft_d = rp.resolve_peer_guarded_exclusions(
        rows_p2, [m_p2], perf_evidence={"models": {}}, verdicts=fake_verdicts, peer_frame=frame_p2,
    )
    assert 1001 not in hard_d[m_p2]  # 因本机已软排除 1003（剩 2 条），他机硬拉黑 1001 必须让路保池宽≥2
    t_p2 = rp.member_targets(
        rows_p2, [m_p2], use_score_cache=False,
        overcharge_denied_by_model=over_d, slow_denied_by_model=slow_d,
        hard_denied_by_model=hard_d, soft_denied_by_model=soft_d, peer_frame=frame_p2,
    )[m_p2]
    assert set(t_p2["members"]) == {1001, 1002}

    # 3. P0-3 & P1-1：单模型更新绝不复活他模 8h 前过期证据；缺失时间戳永不回退 doc 心跳
    stale_ts = now - 8 * 3600.0
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_evidence(
        channel_health={"deny": {"model-old": [555]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=stale_ts,
        recent_perf={"slow_denied": {"model-old": [666]}, "overcharge_denied": {}, "multipliers": {}},
        recent_perf_ts=stale_ts,
        measured_hits={"hits": {"model-old": {777: 0.11}}},
        measured_hits_ts=stale_ts,
        scoped_models=["model-old"],
        now=now - 10,
    )
    ps.publish_evidence(
        channel_health={"deny": {"model-new": [888]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=now,
        recent_perf={"slow_denied": {}, "overcharge_denied": {}, "multipliers": {}},
        recent_perf_ts=now,
        measured_hits={"hits": {"model-new": {889: 0.91}}},
        measured_hits_ts=now,
        scoped_models=["model-new"],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ps.peer_channel_health("model-old", now=now)[0] == set()
    assert ps.peer_recent_perf("model-old", now=now)[0] == set()
    assert ps.peer_measured_hits(["model-old"], now=now) == {}
    assert ps.peer_channel_health("model-new", now=now)[0] == {888}

    # P1-1：updated_at=0 不得回退 doc.updated_at 心跳
    (sync_dir / "peers" / "host-zero.json").write_text(
        json.dumps({
            "host": "host-zero",
            "algo_version": ps.ALGO_VERSION,
            "updated_at": now,
            "channel_health": {"updated_at": 0, "deny": {"m-h": [444]}},
        }),
        encoding="utf-8",
    )
    assert ps.peer_channel_health("m-h", now=now)[0] == set()

    # 4. P0-4：Dropbox 中英文冲突副本全部忽略
    (sync_dir / "peers" / "host-b (alice's conflicted copy 2026-12-21).json").write_text(
        json.dumps({"host": "host-b", "algo_version": 99, "updated_at": now, "unavailable": {m_p1: {"9999": {"expires_at": now + 999, "errors": 99}}}}),
        encoding="utf-8",
    )
    (sync_dir / "peers" / "host-b (alice的冲突副本 2026-12-21).json").write_text(
        json.dumps({"host": "host-b", "algo_version": 99, "updated_at": now, "unavailable": {m_p1: {"9998": {"expires_at": now + 999, "errors": 99}}}}),
        encoding="utf-8",
    )
    assert ps.higher_version_peer(now=now) is None
    assert 9999 not in ps.peer_unavailable_channels(m_p1, now=now)
    assert 9998 not in ps.peer_unavailable_channels(m_p1, now=now)

    # 5. P0-5：单渠道突发分支在 2 渠窄池不拉黑，且不复播他机已拉黑条目
    m_sb = "single-narrow"
    snap_sb = tmp_path / "sb.channels.json"
    snap_sb.write_text(json.dumps([_market_row(m_sb, 1001, observed_at=now - 5), _market_row(m_sb, 1002, observed_at=now - 5)]), encoding="utf-8")
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: {"channel_id": 1001, "model_name": m_sb, "type": 5} for r in rids}, None))
    alert_sb = {
        "alert_id": "a-sb-1", "ts": "2026-12-21T23:50:00+0800",
        "station": "a6api", "provider": "a6api", "model": m_sb,
        "status": 502, "reason": "upstream_status",
        "request_id": "rid-sb-2", "burst_request_ids": ["rid-sb-1", "rid-sb-2"],
    }
    res_sb = ra.investigate(alert_sb, state_dir=tmp_path, wait_s=0, balance=False, channels_path=snap_sb, now=now)
    assert res_sb["remediation"]["action"] == "single_channel_pool_width_guarded"
    assert res_sb["remediation"]["blacklisted"] is False

    # 6. P1-2 / P1-3 / P1-4：decision 去秒数零变不刷盘、peer_pool_prices 取 max 时间、retry_after 写侧截断 600s
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ps.publish_pool_meta({m_p2: {"decision": "peer_recent_apply:host-b(10s)", "retry_after_until": now + 999999}}, now=now) is True
    assert ps.publish_pool_meta({m_p2: {"decision": "peer_recent_apply:host-b(40s)"}}, now=now + 30) is False
    saved_a = json.loads((sync_dir / "peers" / "host-a.json").read_text(encoding="utf-8"))
    assert saved_a["pool_meta"][m_p2]["scopes"]["default"]["retry_after_until"] <= now + ps.PEER_RETRY_AFTER_MAX_S + 1
    assert saved_a["pool_meta"][m_p2]["scopes"]["default"]["decision"] == "peer_recent_apply:host-b"


def test_round7_p0_regressions_single_burst_empty_snap_peer_deny_and_measured_hit_collapse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 7 P0-A/P0-B/P1-1/P1-2 回归：单渠空快照 fail-closed、计入他机 deny、measured_hit 坍缩护栏与 v1→v2 不洗白。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_910_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-A1：空快照单渠道突发必须 fail-closed（不拉黑）
    m_empty = "empty-snap-single"
    empty_snap = tmp_path / "empty.channels.json"
    empty_snap.write_text("[]", encoding="utf-8")
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "r7-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "r7-health.json")
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: True)
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: {"channel_id": 1001, "model_name": m_empty, "type": 5} for r in rids}, None))
    alert_e = {
        "alert_id": "a-r7-empty", "ts": "2026-12-21T23:55:00+0800",
        "station": "a6api", "provider": "a6api", "model": m_empty,
        "status": 502, "reason": "upstream_status",
        "request_id": "rid-r7-2", "burst_request_ids": ["rid-r7-1", "rid-r7-2"],
    }
    res_e = ra.investigate(alert_e, state_dir=tmp_path, wait_s=0, balance=False, channels_path=empty_snap, now=now)
    assert res_e["remediation"]["action"] == "single_channel_pool_width_guarded"
    assert res_e["remediation"]["pool_width_guard_reason"] == "snapshot_unavailable"
    assert res_e["remediation"]["blacklisted"] is False

    # 2. P0-A2：3 渠窄池，他机 channel_health.deny={1002}（仅剩 2 条）→ 本机单渠突发 1001 必须受池宽保护不拉黑
    m_3ch = "single-3ch-peer-deny"
    snap_3ch = tmp_path / "3ch.channels.json"
    snap_3ch.write_text(json.dumps([_market_row(m_3ch, c, observed_at=now - 5) for c in (1001, 1002, 1003)]), encoding="utf-8")
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_evidence(
        channel_health={"deny": {m_3ch: [1002]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=now - 10,
        scoped_models=[m_3ch],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: {"channel_id": 1001, "model_name": m_3ch, "type": 5} for r in rids}, None))
    alert_3 = dict(alert_e, alert_id="a-r7-3ch", model=m_3ch)
    res_3 = ra.investigate(alert_3, state_dir=tmp_path, wait_s=0, balance=False, channels_path=snap_3ch, now=now)
    assert res_3["remediation"]["action"] == "single_channel_pool_width_guarded"
    assert res_3["remediation"]["blacklisted"] is False

    # 3. P0-B：measured_hit 实测缓存坍缩渠道（9001/9002 仅 5% 命中）不得虚增池宽，健康主渠 1001/1002 不得被他机风控拉黑
    m_mh = "measured-collapse-model"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(m_mh, 1001, expires_at=now + 1800, reason="multi_channel_circuit", errors=20, now=now)
    ps.publish_unavailable(m_mh, 1002, expires_at=now + 1800, reason="multi_channel_circuit", errors=10, now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    rows_mh = [_market_row(m_mh, c, observed_at=now - 5) for c in (1001, 1002, 9001, 9002)]
    measured = {"hits": {m_mh: {9001: 0.05, 9002: 0.05}}, "missing": {}, "groups": [], "min_events": 1}
    assert ps.eligible_channel_ids_from_rows(rows_mh, m_mh, measured_hit=measured) == {1001, 1002}
    frame_mh = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    t_mh = rp.member_targets(rows_mh, [m_mh], use_score_cache=False, measured_hit=measured, peer_frame=frame_mh)[m_mh]
    assert set(t_mh["members"]) == {1001, 1002}
    assert 1001 not in set(t_mh["hard_unhealthy"]) and 1002 not in set(t_mh["hard_unhealthy"])

    # 4. P1-2：v1 分片（仅节级 updated_at = 8h 前）在全量 apply 迁移到 v2 时不得洗白陈旧 deny
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-v1")
    (sync_dir / "peers" / "host-v1.json").write_text(
        json.dumps({
            "schema_version": 1,
            "host": "host-v1",
            "algo_version": ps.ALGO_VERSION,
            "updated_at": now - 60,
            "channel_health": {"updated_at": now - 8 * 3600.0, "deny": {"m-mig": [555]}, "soft_deny": {}, "penalties": {}},
        }),
        encoding="utf-8",
    )
    ps.publish_evidence(
        channel_health={"deny": {"m-mig": [555]}, "soft_deny": {}, "penalties": {}},
        scoped_models=["m-mig"],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ps.peer_channel_health("m-mig", now=now)[0] == set()


def test_round9_p0_and_p1_regressions_full_baseline_ra_measured_decay_v1_ghost_and_conflicts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 9 全套 P0/P1 回归：全量基线同源、route_alert 实测坍缩与软排护栏、衰减防抖、v1 幽灵清理与严白名单。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_911_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：3 条健康渠 (500/550/1300ms) + 6 条低成功率渠 (500ms)，全量 baseline 判 1003 为 pathological_ttft，
    #    eligible_channel_ids_from_rows 必须同步剔除 1003（只剩 2 条），拒绝他机拉黑 1001
    m_base = "baseline-drift"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(m_base, 1001, expires_at=now + 1800, reason="single_channel_burst", errors=10, now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "r9-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "r9-health.json")
    rows_base = [
        {**_market_row(m_base, 1001, observed_at=now - 5), "p50_ttft_ms": 500, "last_sample_at": now - 10},
        {**_market_row(m_base, 1002, observed_at=now - 5), "p50_ttft_ms": 550, "last_sample_at": now - 10},
        {**_market_row(m_base, 1003, observed_at=now - 5), "p50_ttft_ms": 1300, "last_sample_at": now - 10},
        *[
            {**_market_row(m_base, 9100 + i, observed_at=now - 5), "p50_ttft_ms": 500 + i, "success_rate_24h": 1000, "recent_success_rate": 1000, "last_sample_at": now - 10}
            for i in range(6)
        ],
    ]
    assert ps.eligible_channel_ids_from_rows(rows_base, m_base) == {1001, 1002}
    frame_b = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    t_b = rp.member_targets(rows_base, [m_base], use_score_cache=False, peer_frame=frame_b)[m_base]
    assert set(t_b["members"]) == {1001, 1002}

    # 2. P0-2：route_alert 叠加他机 measured_hits 坍缩 + 他机 soft_deny/slow_denied，绝不拉黑仅剩 2 条健康渠
    m_ra2 = "ra-peer-mh-soft"
    snap_ra2 = tmp_path / "ra2.channels.json"
    snap_ra2.write_text(json.dumps([_market_row(m_ra2, c, observed_at=now - 5) for c in (1001, 1002, 9001, 9002)]), encoding="utf-8")
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_evidence(
        measured_hits={"hits": {m_ra2: {9001: 0.05, 9002: 0.05}}},
        measured_hits_ts=now - 10,
        scoped_models=[m_ra2],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ra._eligible_snapshot_channel_ids(m_ra2, channels_path=snap_ra2, include_peer_measured=True, now=now) == {1001, 1002}
    plan_ra2 = ra._select_multi_channel_circuit_evictions(
        m_ra2, {1001: 10, 1002: 8}, channels_path=snap_ra2, unavailable_path=None, now=now,
    )
    assert plan_ra2["to_blacklist"] == []

    # 3. P0-3：measured_hits 指数衰减微变 (<0.02) 不写盘、不刷新 model_ts
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    w1 = ps.publish_evidence(
        measured_hits={"hits": {"m-dec": {101: 0.5001}}},
        measured_hits_ts=now - 100,
        scoped_models=["m-dec"],
        now=now,
    )
    w2 = ps.publish_evidence(
        measured_hits={"hits": {"m-dec": {101: 0.5049}}},
        measured_hits_ts=now,
        scoped_models=["m-dec"],
        now=now + 30,
    )
    assert w1 is True
    assert w2 is False

    # 4. P1-1：v1→v2 非 default 账号写入时清除顶层幽灵键，不泄漏给 default
    (sync_dir / "peers" / "host-ghost.json").write_text(
        json.dumps({
            "schema_version": 1,
            "host": "host-ghost",
            "algo_version": ps.ALGO_VERSION,
            "updated_at": now - 10,
            "pool_meta": {"m-g": {"last_applied_at": now - 10, "retry_after_until": now + 200, "scopes": {"acct_12345678": {"members": [1]}}}},
        }),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ps.peer_retry_after("m-g", account_id="default", now=now) is None
    assert ps.peer_recent_apply("m-g", account_id="default", now=now) is None

    # 5. P1-2 & P1-3 & P1-4：全角括号/无空格冲突副本全部拒收、扩展密钥脱敏、残片快照不盖完整快照
    for bad_name in (
        "host-b（alice的冲突副本）.json",
        "host-b.conflicted_copy_20261221.json",
        "host-b-冲突副本-20261221.json",
    ):
        assert ps._is_ignored_filename(bad_name) is True
    scrubbed = ps._strip_secrets({
        "user_id": "u1",
        "access-token": "t1",
        "note": "api_key: supersecret123456 Basic dXNlcjpwYXNzMTIz sk_live_1234567890abcdef AIzaSyD-1234567890abcdefghijklmnop",
    })
    assert "user_id" not in scrubbed and "access-token" not in scrubbed
    for secret_tok in ("supersecret123456", "dXNlcjpwYXNzMTIz", "sk_live_1234567890abcdef", "AIzaSyD-1234567890abcdefghijklmnop"):
        assert secret_tok not in scrubbed["note"]

    # P1-4：他机 1 行新残片快照不得覆盖本机 10 行完整快照
    m_comp = "complete-model"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_channels_snapshot([_market_row(m_comp, 9999, observed_at=now - 5)], models_fetched=[m_comp])
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    local_10 = [_market_row(m_comp, 2000 + i, observed_at=now - 300) for i in range(10)]
    merged_10, adopted_10 = ps.merge_fresher_peer_channels(local_10, models=[m_comp], now=now)
    assert adopted_10 == {}
    assert len(merged_10) == 10
    fresh_m, _ = ps.fresh_peer_models([m_comp], local_counts={m_comp: 10}, now=now)
    assert fresh_m == set()


def test_round11_p0_and_p1_regressions_measured_latest_ts_mixed_unpriced_and_corrupt_scopes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 11 P0-1/P0-2/P1-2 回归：measured_hits 逐模型真实事件时间戳不洗白、全死定价+无价残片 fail-closed、损坏 scopes 不崩溃。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_912_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：m_stale 在 5h 前有事件（0.85 → 衰减至 0.82 跨过 0.02），m_active 刚更新 → m_stale 的 model_ts 必须锁定在 5h 前
    old_ts = now - 5 * 3600.0
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ps.publish_evidence(
        measured_hits={"hits": {"m_stale": {10: 0.85}, "m_active": {20: 0.90}}},
        measured_hits_model_ts={"m_stale": old_ts, "m_active": old_ts},
        scoped_models=["m_stale", "m_active"],
        now=old_ts,
    )
    ps.publish_evidence(
        measured_hits={"hits": {"m_stale": {10: 0.82}, "m_active": {20: 0.95}}},
        measured_hits_model_ts={"m_stale": old_ts, "m_active": now},
        scoped_models=["m_stale", "m_active"],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    # 再过 2h（距 m_stale 真实事件已 7h > 6h），m_stale 必须过期消失，绝不能被洗白复活
    assert "m_stale" not in ps.peer_measured_hits(["m_stale", "m_active"], now=now + 2 * 3600.0)
    assert "m_active" in ps.peer_measured_hits(["m_stale", "m_active"], now=now + 2 * 3600.0)

    # 2. P0-2：混合快照中定价行已全部禁用，仅剩 2 条无价垃圾行 → has_pricing_schema 在 evidence_rows 判 True，fail-closed 返回空集
    m_mix = "dead-priced-plus-unpriced"
    rows_mix = [
        {**_market_row(m_mix, 1, observed_at=now - 5), "supplier_channel_disabled": True},
        {"model_name": m_mix, "channel_id": 2, "listing_availability": 1},
        {"model_name": m_mix, "channel_id": 3, "listing_availability": 1},
    ]
    assert ps.eligible_channel_ids_from_rows(rows_mix, m_mix) == set()

    # 3. P1-2：损坏的 non-dict `scopes`（list）不崩溃，可自愈覆写
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-corrupt")
    (sync_dir / "peers").mkdir(parents=True, exist_ok=True)
    (sync_dir / "peers" / "host-corrupt.json").write_text(
        json.dumps({"host": "host-corrupt", "pool_meta": {"m-c": {"scopes": ["corrupted"]}}}),
        encoding="utf-8",
    )
    assert ps.publish_pool_meta({"m-c": {"members": [5243]}}, now=now) is True


def test_round13_p0_and_p1_regressions_baseline_poison_corrupt_local_secrets_and_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 13 P0-1/P0-2/P1-1~P1-6 + Round 12 P2-1 全量回归。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_913_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：20 条便宜死/禁用慢渠道不得污染 model_baseline 让 20s 病态慢渠道 cid=3 虚增进合格池宽
    m_bp = "baseline-poison"
    rows_bp = [
        {**_market_row(m_bp, 100 + i, ratio=0.10 + i * 0.002, observed_at=now - 5), "p50_ttft_ms": 1000, "sample_count": 50, "last_sample_at": now - 10}
        for i in range(8)
    ]
    rows_bp.append(
        {**_market_row(m_bp, 3, ratio=0.10, observed_at=now - 5), "p50_ttft_ms": 20_000, "sample_count": 50, "last_sample_at": now - 10}
    )
    for j in range(20):
        rows_bp.append(
            {
                **_market_row(m_bp, 500 + j, ratio=0.01, observed_at=now - 5),
                "supplier_channel_disabled": True,
                "p50_ttft_ms": 18_000,
                "sample_count": 50,
                "last_sample_at": now - 10,
            }
        )
    elig_bp = ps.eligible_channel_ids_from_rows(rows_bp, m_bp)
    assert 3 not in elig_bp
    assert all((100 + i) in elig_bp for i in range(8))

    # 2. P0-2：损坏非 UTF-8 本机分片与 non-float measured_hits 值均可无崩溃覆写自愈
    bad_utf8 = tmp_path / "bad-local.json"
    bad_utf8.write_bytes(b"\xff\xfe\x00\x01corrupted")
    assert ps._atomic_write_json(bad_utf8, {"ok": True}) is True
    assert json.loads(bad_utf8.read_text(encoding="utf-8")) == {"ok": True}

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    (sync_dir / "peers").mkdir(parents=True, exist_ok=True)
    (sync_dir / "peers" / "host-a.json").write_text(
        json.dumps({"host": "host-a", "measured_hits": {"hits": {"m-bad": {"1": "not-a-float"}}}}),
        encoding="utf-8",
    )
    assert ps.publish_evidence(
        measured_hits={"hits": {"m-bad": {1: 0.75}}},
        measured_hits_model_ts={"m-bad": now},
        scoped_models=["m-bad"],
        now=now,
    ) is True

    # 3. P1-1：新增敏感键与自由文本凭据/邮箱均必须脱敏
    scrubbed = ps._strip_secrets({
        "access_key": "AK_PLAIN_1234567890",
        "raw_account": "alice@example.com",
        "description": "secret=my_super_secret_12345 refresh_token=rt_abcdef123456 cookie=session_xyz789012 Authorization: customtoken12345 passwd=supersecret123",
    })
    assert "access_key" not in scrubbed and "raw_account" not in scrubbed
    for leaked in ("my_super_secret_12345", "rt_abcdef123456", "session_xyz789012", "customtoken12345", "supersecret123"):
        assert leaked not in scrubbed["description"]

    # 4. P1-3：verdicts.json 与 charge_snapshot.json 分离时间戳 + 持续坏渠道随 channel_health_ts 续期
    old_t = now - 7 * 3600.0
    ps.publish_evidence(
        channel_health={"deny": {"m-persist": [11]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=old_t,
        recent_perf={"slow_denied": {"m-split": [21]}, "overcharge_denied": {"m-split": [22]}, "multipliers": {}},
        recent_perf_ts=now - 3 * 3600.0,  # charge_snapshot > 2h（已过期）
        overcharge_ts=now - 60.0,  # verdicts.json 刚更新（新鲜）
        scoped_models=["m-persist", "m-split"],
        now=now - 60.0,
    )
    # 持续坏渠道在 channel-health.json 真正重新生成到 now 时应续期写盘
    assert ps.publish_evidence(
        channel_health={"deny": {"m-persist": [11]}, "soft_deny": {}, "penalties": {}},
        channel_health_ts=now,
        scoped_models=["m-persist"],
        now=now,
    ) is True
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    assert ps.peer_channel_health("m-persist", now=now)[0] == {11}
    p_slow, p_over, _ = ps.peer_recent_perf("m-split", now=now)
    assert p_slow == set() and p_over == {22}

    # 5. P1-5：Branch 2 仅将通过池宽护栏实际生效的对端拉黑计入 peer_already_blacklisted
    m_p5 = "peer-unavail-width"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(m_p5, 1, expires_at=now + 1800, reason="burst", errors=5, now=now)
    ps.publish_unavailable(m_p5, 2, expires_at=now + 1800, reason="burst", errors=4, now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "r13-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "r13-health.json")
    snap_p5 = tmp_path / "p5.channels.json"
    snap_p5.write_text(json.dumps([_market_row(m_p5, c, observed_at=now - 5) for c in (1, 2, 3)]), encoding="utf-8")
    plan_p5 = ra._select_multi_channel_circuit_evictions(
        m_p5, {1: 5, 2: 4}, channels_path=snap_p5, unavailable_path=None, now=now,
    )
    assert plan_p5["peer_already_blacklisted"] == [1]
    assert plan_p5["skipped_for_pool_width"] == [2]

    # 6. P1-6：peer_pool_prices 严格按 account_scope 隔离，不向 acctB 泄露 acctA 的 median_ratio
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_pool_meta({"m-acct": {"members": [1, 2], "median_ratio": 0.123}}, account_id="acctA", now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert "m-acct" in ps.peer_pool_prices(account_id="acctA", now=now)
    assert "m-acct" not in ps.peer_pool_prices(account_id="acctB", now=now)

    # 7. P2-2/P2-3：拒绝 channels..json / host.tmp.json 与异名冒名顶替分片
    (sync_dir / "snapshots").mkdir(parents=True, exist_ok=True)
    (sync_dir / "snapshots" / "channels..json").write_text(json.dumps([_market_row("m-x", 1, observed_at=now)]), encoding="utf-8")
    (sync_dir / "snapshots" / "channels.peer.tmp.json").write_text(json.dumps([_market_row("m-x", 2, observed_at=now)]), encoding="utf-8")
    assert ps._iter_peer_snapshots(sync_dir=sync_dir) == []
    (sync_dir / "peers" / "evil-spoof.json").write_text(
        json.dumps({"host": "host-b", "algo_version": 99, "updated_at": now + 10}), encoding="utf-8",
    )
    assert all(d.get("algo_version") != 99 for d in ps.iter_peer_docs(now=now, sync_dir=sync_dir))

    # 8. Round 12 P2-1：channel_id==0 的事件不得抬高同模型 cid>0 的 latest_ts
    import datetime as _dt
    from engine import a6api_measured_hits as mh_mod
    iso_old = _dt.datetime.fromtimestamp(now - 18000, tz=_dt.timezone.utc).isoformat()
    iso_now = _dt.datetime.fromtimestamp(now - 1, tz=_dt.timezone.utc).isoformat()
    obs = [
        {"occurred_at": iso_old, "station_id": "a6api", "model": "m-zero", "channel_id": 10, "evidence_ref": {"usage_protocol": "openai"}, "usage": {"prompt": 5000, "cache_read": 4000}},
        {"occurred_at": iso_old, "station_id": "a6api", "model": "m-zero", "channel_id": 10, "evidence_ref": {"usage_protocol": "openai"}, "usage": {"prompt": 5000, "cache_read": 4000}},
        {"occurred_at": iso_old, "station_id": "a6api", "model": "m-zero", "channel_id": 10, "evidence_ref": {"usage_protocol": "openai"}, "usage": {"prompt": 5000, "cache_read": 4000}},
        {"occurred_at": iso_now, "station_id": "a6api", "model": "m-zero", "channel_id": 0, "evidence_ref": {"usage_protocol": "openai"}, "usage": {"prompt": 5000, "cache_read": 2500}},
        {"occurred_at": iso_now, "station_id": "a6api", "model": "m-zero", "channel_id": 0, "evidence_ref": {"usage_protocol": "openai"}, "usage": {"prompt": 5000, "cache_read": 2500}},
        {"occurred_at": iso_now, "station_id": "a6api", "model": "m-zero", "channel_id": 0, "evidence_ref": {"usage_protocol": "openai"}, "usage": {"prompt": 5000, "cache_read": 2500}},
    ]
    rep = mh_mod.measured_hit_evidence(obs, models=["m-zero"], now=now, min_events=3, protocol="openai")
    assert rep["latest_ts"]["m-zero"] == pytest.approx(now - 18000, abs=1.0)


def test_round15_p0_and_p1_regressions_bait_poison_corrupt_schema_echo_overcharge_and_nan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 15 P0-1~P0-4 + P1-1~P1-6 全量对抗回归。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_914_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：20 条便宜未禁用 bait/prompt_inject/cache_collapsed/35s 慢渠不得污染延迟基线把 20s 慢渠 cid=3 放进 eligible
    m_bait = "bait-baseline-poison"
    rows_b = [
        {**_market_row(m_bait, 100 + i, ratio=0.10 + i * 0.002, observed_at=now - 5), "p50_ttft_ms": 1000, "sample_count": 50, "last_sample_at": now - 10}
        for i in range(8)
    ]
    rows_b.append(
        {**_market_row(m_bait, 3, ratio=0.10, observed_at=now - 5), "p50_ttft_ms": 20_000, "sample_count": 50, "last_sample_at": now - 10}
    )
    for j in range(20):
        rows_b.append(
            {
                **_market_row(m_bait, 600 + j, ratio=0.01, observed_at=now - 5),
                "description": "焚诀注入 防封提示词",
                "p50_ttft_ms": 18_000,
                "sample_count": 50,
                "last_sample_at": now - 10,
            }
        )
    assert 3 not in ps.eligible_channel_ids_from_rows(rows_b, m_bait)

    # 2. P0-2：对端与本机分片内字段类型损坏（list/int）绝不抛 AttributeError/TypeError
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    (sync_dir / "peers").mkdir(parents=True, exist_ok=True)
    (sync_dir / "peers" / "host-bad.json").write_text(
        json.dumps({
            "host": "host-bad",
            "algo_version": ps.ALGO_VERSION,
            "updated_at": now,
            "channel_health": {"model_ts": {"m-c": now}, "deny": ["oops"], "soft_deny": {"m-c": 123}, "penalties": ["bad"]},
            "recent_perf": {"model_ts": {"m-c": now}, "overcharge_model_ts": {"m-c": now}, "slow_denied": ["oops"], "overcharge_denied": {"m-c": 456}, "multipliers": 789},
            "pool_meta": 42,
        }),
        encoding="utf-8",
    )
    assert ps.peer_channel_health("m-c", now=now) == (set(), {}, set())
    assert ps.peer_recent_perf("m-c", now=now) == (set(), set(), {})
    assert ps.peer_retry_after("m-c", now=now) is None
    assert ps.peer_recent_apply("m-c", now=now) is None
    assert ps.cluster_summary(now=now)["enabled"] is True
    frame_bad = ps.load_peer_frame(now=now, sync_dir=sync_dir)
    rp.resolve_peer_guarded_exclusions(
        [_market_row("m-c", 1, observed_at=now - 5), _market_row("m-c", 2, observed_at=now - 5)],
        ["m-c"], perf_evidence={"models": {}}, verdicts={}, peer_frame=frame_bad,
    )
    (sync_dir / "peers" / "host-a.json").write_text(
        json.dumps({"host": "host-a", "channel_health": {"deny": ["oops"]}, "recent_perf": {"slow_denied": ["oops"]}}),
        encoding="utf-8",
    )
    assert ps.publish_evidence(
        channel_health={"deny": {"m-c": [1]}, "soft_deny": {}, "penalties": {}},
        recent_perf={"slow_denied": {"m-c": [2]}, "overcharge_denied": {}, "multipliers": {}},
        scoped_models=["m-c"],
        now=now,
    ) is True

    # 3. P0-3：对端 unavailable={1} 与 soft_deny={1} 重叠时，Branch 1/2 与 _can_safely_blacklist_channel 绝不回声复播
    m_echo = "echo-soft-unavail"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_unavailable(m_echo, 1, expires_at=now + 1800, reason="burst", errors=5, now=now)
    ps.publish_evidence(
        channel_health={"deny": {}, "soft_deny": {m_echo: [1]}, "penalties": {}},
        channel_health_ts=now,
        scoped_models=[m_echo],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "r15-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "r15-health.json")
    snap_echo = tmp_path / "echo.channels.json"
    snap_echo.write_text(json.dumps([_market_row(m_echo, c, observed_at=now - 5) for c in (1, 2, 3)]), encoding="utf-8")
    plan_echo = ra._select_multi_channel_circuit_evictions(
        m_echo, {1: 5}, channels_path=snap_echo, unavailable_path=None, now=now,
    )
    assert plan_echo["to_blacklist"] == []
    assert plan_echo["peer_already_blacklisted"] == [1]
    assert ra._can_safely_blacklist_channel(m_echo, 1, channels_path=snap_echo, unavailable_path=None, now=now) == (False, "peer_already_blacklisted")

    # 4. P0-4：overcharge_denied 绝不借壳 recent_perf_ts 或 model_ts 洗白
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_evidence(
        recent_perf={"slow_denied": {"m-ov": [10]}, "overcharge_denied": {"m-ov": [20]}, "multipliers": {}},
        recent_perf_ts=now - 5 * 3600.0,
        overcharge_ts=now - 5 * 3600.0,
        scoped_models=["m-ov"],
        now=now - 5 * 3600.0,
    )
    ps.publish_evidence(
        recent_perf={"slow_denied": {"m-ov": [10]}, "overcharge_denied": {"m-ov": [20]}, "multipliers": {}},
        recent_perf_ts=now,
        overcharge_ts=None,
        scoped_models=["m-ov"],
        now=now,
    )
    (sync_dir / "peers" / "host-borrow.json").write_text(
        json.dumps({
            "host": "host-borrow", "algo_version": ps.ALGO_VERSION, "updated_at": now,
            "recent_perf": {"model_ts": {"m-ov2": now}, "overcharge_model_ts": {}, "overcharge_denied": {"m-ov2": [22]}},
        }),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert ps.peer_recent_perf("m-ov", now=now)[1] == set()
    assert ps.peer_recent_perf("m-ov2", now=now)[1] == set()

    # 5. P1-2 & P1-3：NaN 拒写（绝不落盘非法 JSON NaN）；键名密钥/邮箱 + user_id/owner_id/auth/gho_/xoxb- 均脱敏
    assert ps.publish_unavailable("m-nan", 1, expires_at=float("nan"), now=now) is False
    scrubbed = ps._strip_secrets({
        "alice@example.com": "v1",
        "sk-1234567890abcdef": "v2",
        "note": "user_id=1234567 owner_id=7654321 auth=mysecret123 gho_1234567890abcdefghij xoxb-123456-abcdef",
    })
    assert "alice@example.com" not in scrubbed and "sk-1234567890abcdef" not in scrubbed
    for tok in ("1234567", "7654321", "mysecret123", "gho_1234567890abcdefghij", "xoxb-123456-abcdef"):
        assert tok not in scrubbed["note"]

    # 6. P1-4：低流量小渠道（p50 >= 200 时 10 calls 小渠）不虚增 eligible 池宽
    m_vol = "low-vol-model"
    rows_vol = [
        {**_market_row(m_vol, 1001, observed_at=now - 5), "calls_24h": 10000},
        {**_market_row(m_vol, 1002, observed_at=now - 5), "calls_24h": 10000},
        {**_market_row(m_vol, 1003, observed_at=now - 5), "calls_24h": 5000},
        {**_market_row(m_vol, 9001, observed_at=now - 5), "calls_24h": 10},
        {**_market_row(m_vol, 9002, observed_at=now - 5), "calls_24h": 10},
    ]
    assert ps.eligible_channel_ids_from_rows(rows_vol, m_vol) == {1001, 1002, 1003}

    # 7. P1-5 & P1-6 & Round 14 P2-2：scopes.observed_at 保活、仅 retry_after 空壳不入 peer_pool_prices、快照规范排序零重写
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_pool_meta({"m-retry-only": {"retry_after_until": now + 120}}, account_id="acctR", now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert "m-retry-only" not in ps.peer_pool_prices(account_id="acctR", now=now)

    snap_rows = [_market_row("m-sort", 20, observed_at=now - 5), _market_row("m-sort", 10, observed_at=now - 5)]
    assert ps.publish_channels_snapshot(snap_rows, models_fetched=["m-sort"]) is True
    assert ps.publish_channels_snapshot(list(reversed(snap_rows)), models_fetched=["m-sort"]) is False


def test_round17_p0_and_p1_regressions_missing_rate_tuple_secrets_nan_obs_and_guarded_soft(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Round 17 P0-1/P0-2 + P1-1~P1-5 + P2-2/6 + Round 16 P2 全量回归。"""
    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_915_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. P0-1：route_alert._eligible_snapshot_channel_ids 保留本机 missing_rate >= 0.5 坍缩剔除，严守 3 渠池不误拉黑
    m_miss = "missing-rate-collapse"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "r17-unavail.json")
    monkeypatch.setattr(ch_health, "CHANNEL_HEALTH_PATH", tmp_path / "r17-health.json")
    snap_miss = tmp_path / "miss.channels.json"
    snap_miss.write_text(json.dumps([_market_row(m_miss, c, observed_at=now - 5) for c in (1, 2, 3)]), encoding="utf-8")
    from engine import a6api_measured_hits as mh_mod
    monkeypatch.setattr(
        mh_mod,
        "load_measured_hits",
        lambda models=None, **kw: {
            "hits": {m_miss: {3: 0.35}},
            "missing": {m_miss: {3: 0.80}},
            "groups": [{"model": m_miss, "channel_id": 3, "events": 30}],
            "skipped": {},
            "min_events": 20,
        },
    )
    assert ra._eligible_snapshot_channel_ids(m_miss, channels_path=snap_miss, include_peer_measured=True, now=now) == {1, 2}
    assert ra._can_safely_blacklist_channel(m_miss, 1, channels_path=snap_miss, unavailable_path=None, now=now) == (False, "min_pool_width_reached")

    # 2. P0-2 & Round 16 P2：_strip_secrets 递归清洗 tuple 中的密钥与 NaN（不崩 _atomic_write_json），且不误杀 task-worker-123456
    dirty = {"note": ("sk-abcdefghijklmnop", float("nan")), "task-worker-123456": "ok"}
    cleaned = ps._strip_secrets(dirty)
    assert cleaned["note"] == ["<redacted>", None]
    assert cleaned["task-worker-123456"] == "ok"
    out_p = tmp_path / "tuple-safe.json"
    assert ps._atomic_write_json(out_p, dirty) is True
    assert json.loads(out_p.read_text(encoding="utf-8"))["note"] == ["<redacted>", None]

    # 3. P1-2：仅含 realtime_ratio_usd 的残缺定价快照走 rank_candidates 严格 fail-closed；avg_ttft_ms_24h >= 30s 剔除
    m_min = "min-pricing-schema"
    rows_min = [
        {"model_name": m_min, "channel_id": 1, "listing_availability": 1, "realtime_ratio_usd": 0.1, "success_rate_24h": 9900, "recent_success_rate": 9900},
        {"model_name": m_min, "channel_id": 2, "listing_availability": 1, "realtime_ratio_usd": 0.1, "success_rate_24h": 9900, "recent_success_rate": 9900},
        {"model_name": m_min, "channel_id": 3, "listing_availability": 1, "realtime_ratio_usd": None, "success_rate_24h": 9900, "recent_success_rate": 9900},
    ]
    assert 3 not in ps.eligible_channel_ids_from_rows(rows_min, m_min)
    rows_avg_slow = [
        _market_row(m_min, 1, observed_at=now - 5),
        _market_row(m_min, 2, observed_at=now - 5),
        {k: v for k, v in _market_row(m_min, 4, observed_at=now - 5).items() if k != "p50_ttft_ms"} | {"avg_ttft_ms_24h": 45_000},
    ]
    assert ps.eligible_channel_ids_from_rows(rows_avg_slow, m_min) == {1, 2}

    # 4. P1-3：单台噪点节点报 soft_deny={1,2} 在 3 渠池仅采纳 1 条，与 resolve_peer_guarded_exclusions 同源
    m_soft = "guarded-soft-alert"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_evidence(
        channel_health={"deny": {}, "soft_deny": {m_soft: [1, 2]}, "penalties": {}},
        channel_health_ts=now,
        scoped_models=[m_soft],
        now=now,
    )
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    assert len(ra._peer_soft_excluded_ids(m_soft, now=now, eligible_ids={1, 2, 3}, already_excluded=set())) == 1

    # 5. P1-4：本机快照含 observed_at="nan" 时 _row_observed_ts 返回 0.0，允许采纳新鲜对端快照
    assert ps._row_observed_ts({"observed_at": "nan"}) == 0.0
    assert ps._row_observed_ts({"observed_at": "inf"}) == 0.0
    m_nan_obs = "nan-obs-model"
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_channels_snapshot([_market_row(m_nan_obs, 99, observed_at=now - 5)], models_fetched=[m_nan_obs])
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    merged_obs, adopted_obs = ps.merge_fresher_peer_channels(
        [{**_market_row(m_nan_obs, 1), "observed_at": "nan"}], models=[m_nan_obs], now=now,
    )
    assert m_nan_obs in adopted_obs and merged_obs[0]["channel_id"] == 99

    # 6. P1-5：缺 overcharge_model_ts 但含 model_ts 的旧分片不得跨轨借用 slow_denied 时间戳
    (sync_dir / "peers" / "host-v1mix.json").write_text(
        json.dumps({
            "host": "host-v1mix", "algo_version": 1, "updated_at": now,
            "recent_perf": {"model_ts": {"m-v1mix": now}, "overcharge_denied": {"m-v1mix": [77]}},
        }),
        encoding="utf-8",
    )
    assert ps.peer_recent_perf("m-v1mix", now=now)[1] == set()

    # 7. P2-2 & P2-6：含 conflict 的主机名自动清洗不被自忽略；损坏本地 write_state 不绕过 peer_retry_after
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "mac-sync-conflict")
    assert not ps._is_ignored_filename(f"{ps.host_id()}.json")
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-b")
    ps.publish_pool_meta({"m-wg": {"retry_after_until": now + 120}}, now=now)
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")
    ws_dir = tmp_path / "ws-corrupt"
    ws_dir.mkdir(parents=True, exist_ok=True)
    (ws_dir / "route_write_state.json").write_text(json.dumps({"m-wg": ["corrupt"]}), encoding="utf-8")
    ok_wg, reason_wg = ws.write_gate("m-wg", now=now, state_dir=ws_dir, sync_peer=True)
    assert ok_wg is False and reason_wg.startswith("peer_retry_after(")


def test_service_home_fallback_and_round19_hardening(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """service-home 真实家目录回退 + Round 19 四项硬化（3 段 JWT/a6_token、缺 host 拒收、含点快照拒收、0 哨兵 ttft 兜底）。"""
    # 1. Magpie headless 覆写 HOME=service-home（无 Dropbox）时，回退 OS 账号真实家目录的 Dropbox/Config/a6api-sync
    fake_service_home = tmp_path / "service-home"
    fake_service_home.mkdir()
    fake_real_home = tmp_path / "real-home"
    (fake_real_home / "Dropbox" / "Config").mkdir(parents=True)
    monkeypatch.delenv("MAGPIE_A6_PEER_SYNC_DIR", raising=False)
    monkeypatch.delenv("DOTAI_A6_PEER_SYNC_DIR", raising=False)
    monkeypatch.delenv("MAGPIE_A6_PEER_SYNC", raising=False)
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setenv("HOME", str(fake_service_home))
    monkeypatch.setattr(ps, "_real_user_home", lambda: fake_real_home)
    assert ps.peer_sync_dir() == fake_real_home / "Dropbox" / "Config" / "a6api-sync"

    sync_dir = tmp_path / "a6api-sync"
    now = 1_797_916_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "host-a")

    # 2. 3 段 JWT 尾段签名与 a6_token=... 完整脱敏
    jwt3 = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
    scrubbed = ps._strip_secrets({"note": f"{jwt3} a6_token=secret123456", "a6_account": "raw-acct"})
    assert "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c" not in scrubbed["note"]
    assert "secret123456" not in scrubbed["note"]
    assert "a6_account" not in scrubbed

    # 3. 缺失或空 host 的散落 JSON 拒收；含 '.' 的备份快照拒收
    (sync_dir / "peers").mkdir(parents=True, exist_ok=True)
    (sync_dir / "peers" / "impostor.json").write_text(json.dumps({"algo_version": 2, "updated_at": now}), encoding="utf-8")
    (sync_dir / "peers" / "empty-host.json").write_text(json.dumps({"host": "", "algo_version": 2, "updated_at": now}), encoding="utf-8")
    assert ps.iter_peer_docs(now=now, sync_dir=sync_dir) == []

    (sync_dir / "snapshots").mkdir(parents=True, exist_ok=True)
    (sync_dir / "snapshots" / "channels.node1.bak.json").write_text(
        json.dumps([_market_row("m-bak", 1, observed_at=now - 5)]), encoding="utf-8",
    )
    assert ps._iter_peer_snapshots(sync_dir=sync_dir) == []

    # 4. p50_ttft_ms=0 / recent_p50_ms=0 哨兵不屏蔽 avg_ttft_ms_24h >= 30_000 剔除
    m_z = "zero-sentinel-ttft"
    rows_z = [
        _market_row(m_z, 1, observed_at=now - 5),
        _market_row(m_z, 2, observed_at=now - 5),
        {**_market_row(m_z, 3, observed_at=now - 5), "p50_ttft_ms": 0, "recent_p50_ms": 0, "avg_ttft_ms_24h": 45_000},
    ]
    assert ps.eligible_channel_ids_from_rows(rows_z, m_z) == {1, 2}

    # 5. PYTEST_CURRENT_TEST 存在时跨进程锁落入测试目录 root/.peer-sync.lock，绝不污染宿主机 ~/.cache/a6api-router/
    monkeypatch.setenv("PYTEST_CURRENT_TEST", "test_lock_isolation")
    lock_root = tmp_path / "lock-isolated-sync"
    assert ps.publish_unavailable("m-lock", 1, expires_at=now + 600, now=now, sync_dir=lock_root) is True
    assert (lock_root / ".peer-sync.lock").is_file()


def test_peer_notify_stamps_cross_node_dedup_and_secret_safe_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """跨机通知邮戳：单调递增、过期清理、未来时钟拒信、敏感词键名哈希防静默丢键。"""
    sync_dir = tmp_path / "notify-sync"
    now = 1_798_000_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-mac")
    assert ps.publish_notify_stamp("billing_p0:default:runway:p0", stamp=now, now=now) is True
    # 含 _FORBIDDEN_KEY_FRAGMENTS（如 session / api_key）的告警键自动哈希，不被 _strip_secrets 静默丢弃
    sensitive_key = "spend:session_limit_exceeded"
    assert ps.publish_notify_stamp(sensitive_key, stamp=now, now=now) is True
    # 旧时间戳不得倒退新时间戳
    ps.publish_notify_stamp("billing_p0:default:runway:p0", stamp=now - 500, now=now + 10)

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-mini")
    assert ps.peer_notify_stamp("billing_p0:default:runway:p0", now=now + 1800, max_age_s=3600) == now
    assert ps.peer_notify_stamp(sensitive_key, now=now + 1800, max_age_s=3600) == now
    # 超过 max_age_s 视作过期
    assert ps.peer_notify_stamp("billing_p0:default:runway:p0", now=now + 4000, max_age_s=3600) == 0.0
    # 异常未来时间戳被拒信
    (sync_dir / "peers" / "node-future.json").write_text(
        json.dumps({
            "host": "node-future",
            "algo_version": ps.ALGO_VERSION,
            "updated_at": now,
            "notify_stamps": {"billing_p0:default:runway:p0": now + 9999},
        }),
        encoding="utf-8",
    )
    assert ps.peer_notify_stamp("billing_p0:default:runway:p0", now=now + 4000, max_age_s=3600) == 0.0


def test_billing_alert_notifications_preserves_cooldown_across_idle_ticks_and_peers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """billing-guard P0 通知：60s 空轮不清空冷却、跨机同账号同 key 去重、升级 critical 与不同账号不互抑。"""
    from engine.cli import a6api_maintenance as maint

    sync_dir = tmp_path / "billing-notify-sync"
    now = 1_798_010_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. Node A 11:32 发出 runway:p0（带 [default] 前缀）
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "OA-MIANYIN-MAC")
    state_a: dict = {}
    keys_a: list[str] = []
    alert_p0_mac = {
        "stage": "billing-guard",
        "severity": "P0",
        "key": "runway:p0",
        "account": "default",
        "msg": "[default] 余额 $0.9857 / 24h 烧 $3.9497 → runway 5.99h",
    }
    notifs_a = maint.billing_alert_notifications(
        state_a, [alert_p0_mac], now, billing_guard_ran_ok=True, sync_keys_out=keys_a,
    )
    assert len(notifs_a) == 1
    assert keys_a == ["billing_p0:default:runway"]
    assert ps.publish_notify_stamps({keys_a[0]: now}, now=now) is True

    # 2. 60 秒后仅跑 route-alerts（billing_guard_ran_ok=False），绝不清空 state_a 冷却
    assert maint.billing_alert_notifications(state_a, [], now + 60, billing_guard_ran_ok=False) == []
    assert "billing_p0:default:runway" in state_a[maint.BILLING_ALERT_NOTIFY_KEY]

    # 3. 40 分钟后 Node A 再跑 billing-guard，仍在 7200s 冷却内 → 静默；但同机不同账号 [backup] 同 key 不冲突
    alert_backup_same_node = {
        "stage": "billing-guard",
        "severity": "P0",
        "key": "runway:p0",
        "account": "backup",
        "msg": "[backup] 余额 $0.50 / 24h 烧 $3.00 → runway 4.00h",
    }
    notifs_a2 = maint.billing_alert_notifications(
        state_a, [alert_p0_mac, alert_backup_same_node], now + 2400, billing_guard_ran_ok=True,
    )
    assert len(notifs_a2) == 1
    assert "[backup]" in notifs_a2[0][1]

    # 4. 31 分钟后 Node B（cc-mac-mini，无 [default] 前缀）跑出同 key runway:p0 → 经 peer_sync 去重静默
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "cc-mac-mini")
    state_b: dict = {}
    alert_p0_mini = {
        "stage": "billing-guard",
        "severity": "P0",
        "key": "runway:p0",
        "msg": "余额 $0.4432 / 24h 烧 $4.2160 → runway 2.52h",
    }
    assert maint.billing_alert_notifications(
        state_b, [alert_p0_mini], now + 1860, billing_guard_ran_ok=True,
    ) == []

    # 5. runway:critical 与 runway:p0 归入同一 runway 冷却族（不跨节点连发），但另一账号 [backup] 仍立即通知；
    #    同轮多个到期账号合并为 1 条消息；spend-watch 刚发过 balance P0 时反向 12h 抑制。
    alert_crit = {
        "stage": "billing-guard",
        "severity": "P0",
        "key": "runway:critical",
        "msg": "余额 $0.10 / 24h 烧 $4.20 → runway 0.57h",
    }
    alert_backup = {
        "stage": "billing-guard",
        "severity": "P0",
        "key": "runway:p0",
        "msg": "[backup] 余额 $0.50 / 24h 烧 $3.00 → runway 4.00h",
    }
    notifs_esc = maint.billing_alert_notifications(
        state_b, [alert_p0_mini, alert_crit, alert_backup], now + 2000, billing_guard_ran_ok=True,
    )
    assert len(notifs_esc) == 1
    assert "[backup]" in notifs_esc[0][1]

    # 5b. 余额瞬时缺失（runway:unknown）绝不清空已有 runway 冷却
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "OA-MIANYIN-MAC")
    alert_unknown = {
        "stage": "billing-guard",
        "severity": "P2",
        "key": "runway:unknown",
        "account": "default",
        "msg": "[default] runway 不可算",
    }
    assert maint.billing_alert_notifications(
        state_a, [alert_unknown], now + 3000, billing_guard_ran_ok=True,
    ) == []
    assert "billing_p0:default:runway" in state_a[maint.BILLING_ALERT_NOTIFY_KEY]

    # 5c. 超过 2h 但未满 12h 仍在冷却内；同轮多账号合并为单条通知
    assert maint.billing_alert_notifications(
        state_a, [alert_p0_mac], now + 8000, billing_guard_ran_ok=True,
    ) == []
    state_merge: dict = {}
    merge_keys: list[str] = []
    merged = maint.billing_alert_notifications(
        state_merge,
        [
            {"stage": "billing-guard", "severity": "P0", "key": "runway:p0", "account": "acct1", "msg": "[acct1] low"},
            {"stage": "billing-guard", "severity": "P0", "key": "runway:p0", "account": "acct2", "msg": "[acct2] low"},
        ],
        now + 50000,
        billing_guard_ran_ok=True,
        sync_peer=False,
        sync_keys_out=merge_keys,
    )
    assert len(merged) == 1
    assert "[acct1] low" in merged[0][1] and "[acct2] low" in merged[0][1]
    assert len(merge_keys) == 2

    # 5d. spend-watch 已发 spend:balance 时，billing-guard runway P0 反向 12h 静默
    assert ps.publish_notify_stamps({"spend:balance": now + 60000}, now=now + 60000) is True
    assert maint.billing_alert_notifications(
        {}, [alert_p0_mac], now + 60120, billing_guard_ran_ok=True,
    ) == []

    # 6. billing-guard 真实跑完且条件明确恢复（无 runway:unknown）后重置本机冷却
    assert maint.billing_alert_notifications(state_a, [], now + 4000, billing_guard_ran_ok=True) == []
    assert state_a[maint.BILLING_ALERT_NOTIFY_KEY] == {}


def test_route_alert_and_prompt_inject_telegram_dedup_across_peers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """单/多渠道高频报错 Telegram 与 prompt-inject 通知跨机去重；投递失败不发布邮戳。"""
    from engine.cli import a6api_maintenance as maint

    sync_dir = tmp_path / "alert-tg-sync"
    now = 1_798_020_000.0
    monkeypatch.setenv("MAGPIE_A6_PEER_SYNC_DIR", str(sync_dir))

    # 1. prompt-inject 跨机去重
    stages = {
        "route-prompt-inject": {
            "summary": {
                "mode": "apply",
                "blocked": 1,
                "blocked_items": [{"model": "glm-5.3", "channel_id": 7972, "prompt_tokens": 9999}],
            }
        }
    }
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-a")
    pi_keys: list[str] = []
    assert len(maint.prompt_inject_notifications(stages, now_ts=now, sync_keys_out=pi_keys)) == 1
    assert pi_keys == ["prompt_inject:glm-5.3:7972"]
    ps.publish_notify_stamps({pi_keys[0]: now}, now=now)

    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-b")
    assert maint.prompt_inject_notifications(stages, now_ts=now + 120) == []

    # 2. route_alert 多渠道 Telegram 跨机去重（且投递失败不抑制他机）
    model = "deepseek-v4.1-flash-1214"
    snap = tmp_path / "tg-dedup.channels.json"
    snap.write_text(
        json.dumps([_market_row(model, cid, observed_at=now - 5) for cid in (7947, 6469, 6735, 5243, 5244)]),
        encoding="utf-8",
    )
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "tg-unavail.json")
    monkeypatch.setattr(ra, "_resolve_apply_accounts", lambda: ["default"])
    monkeypatch.setattr(ra, "_run_route_pin_cmd", lambda args, timeout_s=90: (True, "ok"))
    monkeypatch.setattr(ra, "_sync_optimize_model", lambda *a, **kw: {"ok": False})
    monkeypatch.setattr(ra, "_notify_multi_channel", lambda *a, **kw: False)
    # 2a. 默认将渠道自动风控视为 debug 日志，不推 Telegram；显式开启 VERBOSE 时才走 >=30m 门槛与跨机去重
    monkeypatch.delenv("MAGPIE_A6_ROUTE_ALERT_TG_VERBOSE", raising=False)
    monkeypatch.delenv("DOTAI_A6_ROUTE_ALERT_TG_VERBOSE", raising=False)
    unavail_quiet = tmp_path / "tg-unavail-quiet.json"
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", unavail_quiet)
    ch_health.record_tiered_unavailable_channel(
        model, 7947, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_quiet, now=now - 2400,
    )
    ch_health.record_tiered_unavailable_channel(
        model, 7947, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_quiet, now=now - 1200,
    )
    rid_quiet = {
        "rid-q1": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-q2": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-q3": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-q4": {"channel_id": 6469, "model_name": model, "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: rid_quiet[r] for r in rids if r in rid_quiet}, None))
    alert_quiet = {
        "alert_id": "a-tg-quiet-30m", "ts": "2026-12-23T10:41:00+0800",
        "station": "a6api", "provider": "a6api", "model": model,
        "status": 500, "reason": "upstream_status",
        "request_id": "rid-q4", "burst_request_ids": list(rid_quiet.keys()),
    }
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-a")
    sent_calls: list[dict] = []
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: (sent_calls.append(kw) or True))
    res_quiet = ra.investigate(
        alert_quiet, state_dir=tmp_path / "root-quiet", wait_s=0, balance=False, channels_path=snap, now=now,
    )
    assert res_quiet["remediation"]["telegram_notified"] is False
    assert res_quiet["remediation"]["telegram_reason"] == "debug_log_only"
    assert sent_calls == []

    # 开启调试模式 VERBOSE=1 后验证 >=30m 门槛、投递失败回滚与跨机去重
    monkeypatch.setenv("MAGPIE_A6_ROUTE_ALERT_TG_VERBOSE", "1")
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", tmp_path / "tg-unavail-sub.json")
    rid_sub = {
        "rid-1": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-2": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-3": {"channel_id": 6469, "model_name": model, "type": 5},
        "rid-4": {"channel_id": 6735, "model_name": model, "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: rid_sub[r] for r in rids if r in rid_sub}, None))
    alert_sub = {
        "alert_id": "a-tg-sub", "ts": "2026-12-23T10:41:00+0800",
        "station": "a6api", "provider": "a6api", "model": model,
        "status": 500, "reason": "upstream_status",
        "request_id": "rid-4", "burst_request_ids": list(rid_sub.keys()),
    }
    res_sub = ra.investigate(
        alert_sub, state_dir=tmp_path / "root-sub", wait_s=0, balance=False, channels_path=snap, now=now,
    )
    assert res_sub["remediation"]["telegram_notified"] is False
    assert res_sub["remediation"]["telegram_reason"] == "below_alert_ttl"
    assert sent_calls == []

    # 2b. 渠道 #7947 累计 2 次短拉黑过期后第 3 次命中 → 升级 30m (1800s) 拉黑才触发 Telegram，并验证跨机去重与失败回滚
    unavail_path = tmp_path / "tg-unavail.json"
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", unavail_path)
    ch_health.record_tiered_unavailable_channel(
        model, 7947, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_path, now=now - 2400,
    )
    ch_health.record_tiered_unavailable_channel(
        model, 7947, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_path, now=now - 1200,
    )
    rid_map = {
        "rid-a1": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-a2": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-a3": {"channel_id": 7947, "model_name": model, "type": 5},
        "rid-a4": {"channel_id": 6469, "model_name": model, "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: rid_map[r] for r in rids if r in rid_map}, None))
    alert_multi = {
        "alert_id": "a-tg-multi-30m", "ts": "2026-12-23T10:41:00+0800",
        "station": "a6api", "provider": "a6api", "model": model,
        "status": 500, "reason": "upstream_status",
        "request_id": "rid-a4", "burst_request_ids": list(rid_map.keys()),
    }

    # 先模拟 Node A 投递失败 → 不写 peer notify_stamps
    monkeypatch.setattr(ra, "_notify_telegram_burst", lambda **kw: False)
    res_fail = ra.investigate(
        alert_multi, state_dir=tmp_path / "root-a", wait_s=0, balance=False, channels_path=snap, now=now,
    )
    assert res_fail["remediation"]["telegram_reason"] == "delivery_failed"
    assert ps.peer_notify_stamp(f"tg_multi:{model}", now=now + 10, include_self=True) == 0.0

    # 模拟 Node A 下一轮（独立黑名单文件含 2 次历史 strike）新进入 30m 拉黑并投递成功
    unavail_a2 = tmp_path / "tg-unavail-a2.json"
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", unavail_a2)
    ch_health.record_tiered_unavailable_channel(
        model, 7947, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_a2, now=now - 2400,
    )
    ch_health.record_tiered_unavailable_channel(
        model, 7947, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_a2, now=now - 1200,
    )

    def _ok_tg(**kw):
        sent_calls.append(kw)
        return True

    monkeypatch.setattr(ra, "_notify_telegram_burst", _ok_tg)
    res_ok = ra.investigate(
        alert_multi, state_dir=tmp_path / "root-a2", wait_s=0, balance=False, channels_path=snap, now=now + 30,
    )
    assert res_ok["remediation"]["telegram_notified"] is True
    assert len(sent_calls) == 1

    # Node B 1 分钟后遇同模型另一渠道 #6469 升级 30m → 读到 Node A 的 tg_multi 邮戳直接 cooldown 抑制
    unavail_b = tmp_path / "tg-unavail-b.json"
    monkeypatch.setattr(ch_health, "UNAVAILABLE_CHANNELS_PATH", unavail_b)
    ch_health.record_tiered_unavailable_channel(
        model, 6469, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_b, now=now - 2400,
    )
    ch_health.record_tiered_unavailable_channel(
        model, 6469, tiers=ra.TEMP_BLACKLIST_TTL_TIERS_S,
        strike_window_s=ra.TEMP_BLACKLIST_STRIKE_WINDOW_S, path=unavail_b, now=now - 1200,
    )
    rid_map_b = {
        "rid-b1": {"channel_id": 6469, "model_name": model, "type": 5},
        "rid-b2": {"channel_id": 6469, "model_name": model, "type": 5},
        "rid-b3": {"channel_id": 6469, "model_name": model, "type": 5},
        "rid-b4": {"channel_id": 6735, "model_name": model, "type": 5},
    }
    monkeypatch.setattr(ra, "_resolve_batch", lambda rids: ({r: rid_map_b[r] for r in rids if r in rid_map_b}, None))
    alert_multi_b = {
        "alert_id": "a-tg-multi-30m-b", "ts": "2026-12-23T10:42:30+0800",
        "station": "a6api", "provider": "a6api", "model": model,
        "status": 500, "reason": "upstream_status",
        "request_id": "rid-b4", "burst_request_ids": list(rid_map_b.keys()),
    }
    monkeypatch.setenv("MAGPIE_A6_PEER_HOST", "node-b")
    res_b = ra.investigate(
        alert_multi_b, state_dir=tmp_path / "root-b", wait_s=0, balance=False, channels_path=snap, now=now + 90,
    )
    assert res_b["remediation"]["telegram_notified"] is False
    assert res_b["remediation"]["telegram_reason"] == "cooldown"
    assert len(sent_calls) == 1


def test_host_bridge_notify_telegram_does_not_double_dedup_when_delegating_to_host(monkeypatch):
    """委托宿主 scripts.notify_telegram 时绝不先调 /v1/dedup/check，避免 mutating check-and-set 自吞告警。"""
    import types
    import urllib.request
    from engine import _host_bridge as hb

    http_calls: list[str] = []

    def _boom_urlopen(req, *args, **kwargs):
        url = req.full_url if hasattr(req, "full_url") else str(req)
        http_calls.append(url)
        raise AssertionError(f"unexpected direct HTTP call before host delegation: {url}")

    host_calls: list[tuple[str, str, str]] = []
    fake_host = types.SimpleNamespace(
        notify=lambda title, message, url="", timeout=8.0: (host_calls.append((title, message, url)) or True)
    )
    monkeypatch.setenv("TELEGRAM_RELAY_URL", "http://relay.example.invalid:8877")
    monkeypatch.setattr(urllib.request, "urlopen", _boom_urlopen)
    monkeypatch.setattr(hb, "_try_import", lambda name: fake_host if name == "scripts.notify_telegram" else None)

    assert hb.notify_telegram("title", "body", url="https://cf.a6api.net/") is True
    assert http_calls == []
    assert host_calls == [("title", "body", "https://cf.a6api.net/")]


def test_update_net_fail_state_ignores_non_core_stages_and_enforces_cooldown() -> None:
    """边缘阶段 peak-profile 超时不触发整站断网告警；核心阶段全失败才累加且受 6h 冷却约束。"""
    from engine.cli import a6api_maintenance as maint

    now = 1_798_180_000.0
    st: dict = {}

    # 1. 仅 peak-profile 连续 3 次网络超时 → 绝不触发断网告警
    peak_err = {"peak-profile": {"status": "error", "error": "TimeoutError: The read operation timed out"}}
    for i in range(4):
        net_st, alerts, notifs = maint.update_net_fail_state(st, peak_err, now + i * 60)
        st[maint.NET_STATE_KEY] = net_st
        assert alerts == []
        assert notifs == []
        assert net_st["fail_streak"] == 0

    # 2. 同轮核心阶段部分成功、部分超时 → 不判双域名断联
    partial = {
        "spend-watch": {"status": "ok"},
        "route-plan": {"status": "error", "error": "TimeoutError: timed out"},
    }
    net_st, alerts, notifs = maint.update_net_fail_state(st, partial, now + 300)
    st[maint.NET_STATE_KEY] = net_st
    assert net_st["fail_streak"] == 0 and notifs == []

    # 3. 全部执行的核心阶段连续 3 次网络失败 → 触发 1 次通知
    all_err = {
        "spend-watch": {"status": "error", "error": "TimeoutError: timed out"},
        "route-plan": {"status": "error", "error": "Connection reset by peer"},
    }
    got_notifs = []
    for i in range(3):
        net_st, alerts, notifs = maint.update_net_fail_state(st, all_err, now + 600 + i * 60)
        st[maint.NET_STATE_KEY] = net_st
        got_notifs.extend(notifs)
    assert len(got_notifs) == 1

    # 4. 短暂恢复 1 次后再连续 3 次全失败（仍在 6h 冷却内）→ 不重复通知
    net_st, _, _ = maint.update_net_fail_state(st, {"spend-watch": {"status": "ok"}}, now + 1000)
    st[maint.NET_STATE_KEY] = net_st
    assert net_st["fail_streak"] == 0
    for i in range(3):
        net_st, alerts, notifs = maint.update_net_fail_state(st, all_err, now + 1200 + i * 60)
        st[maint.NET_STATE_KEY] = net_st
        assert notifs == []

    # 5. 超过 6h 冷却后再连续失败 → 允许再次通知
    net_st, _, _ = maint.update_net_fail_state(st, {"spend-watch": {"status": "ok"}}, now + 23000)
    st[maint.NET_STATE_KEY] = net_st
    got_after = []
    for i in range(3):
        net_st, _, notifs = maint.update_net_fail_state(st, all_err, now + 23100 + i * 60)
        st[maint.NET_STATE_KEY] = net_st
        got_after.extend(notifs)
    assert len(got_after) == 1













