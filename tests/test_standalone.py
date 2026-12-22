"""Standalone packaging smoke tests.

These tests never touch a real A6API account, Magpie config, or the network.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) in sys.path:
    sys.path.remove(str(REPO))
sys.path.insert(0, str(REPO))

from scripts.libs import a6api_accounts as accounts  # noqa: E402
from scripts.libs import a6api_scope as scope  # noqa: E402
from scripts.libs import routing_policy  # noqa: E402
from scripts.libs import channel_ranker as cr  # noqa: E402


def _run(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    full_env = {
        **os.environ,
        "PYTHONPATH": str(REPO),
        "MAGPIE_A6API_DISABLE_PLUGIN_AUTH": "1",
        "MAGPIE_BILLING_STATE_DIR": str(REPO / ".pytest-state"),
        **(env or {}),
    }
    return subprocess.run(
        [sys.executable, *args],
        cwd=REPO,
        env=full_env,
        text=True,
        capture_output=True,
        timeout=60,
    )


def test_plugin_root_and_workspace_marker() -> None:
    from scripts.routing._plugin_engine import REPO_ROOT

    assert REPO_ROOT == REPO
    assert (REPO / "package.json").is_file()
    assert (REPO / "profiles" / "components.json").is_file()


def test_scope_reads_a6api_models_env(monkeypatch) -> None:
    monkeypatch.setenv("A6API_MODELS", "model-a, model-b,model-a")
    assert scope.our_models() == ["model-a", "model-b"]


def test_routing_policy_default_is_safe(monkeypatch) -> None:
    # 嵌套在宿主仓库内时默认探测会命中宿主策略文件；独立部署契约 = 插件仓根策略。
    monkeypatch.setenv("A6API_ROUTING_POLICY", str(REPO / "routing-policy.json"))
    policy = routing_policy.load_routing_policy()
    assert policy["short_context_channels"] == {}
    assert policy["cache_floors"]["*"]["canonical_floor_bps"] == 3000


def test_accounts_are_isolated_and_masked() -> None:
    env = {
        "A6API_ACCOUNTS": "primary,backup",
        "A6API_ACCOUNT_PRIMARY_MODEL_TOKEN": "sk-example-primary",
        "A6API_ACCOUNT_PRIMARY_CONSOLE_API_KEY": "console-primary",
        "A6API_ACCOUNT_PRIMARY_CONSOLE_UID": "10001",
        "A6API_ACCOUNT_BACKUP_MODEL_TOKEN": "sk-example-backup",
        "A6API_ACCOUNT_BACKUP_CONSOLE_API_KEY": "console-backup",
        "A6API_ACCOUNT_BACKUP_CONSOLE_UID": "10002",
    }
    loaded = accounts.load_accounts(env=env)
    assert [a.id for a in loaded] == ["primary", "backup"]
    assert loaded[0].model_token == "sk-example-primary"
    assert loaded[1].model_token == "sk-example-backup"
    summary = loaded[0].masked_summary()
    assert "sk-example-primary" not in json.dumps(summary)
    assert "console-primary" not in json.dumps(summary)


def test_maintenance_only_ships_present_stages(monkeypatch) -> None:
    # 嵌套在宿主仓库内时向上探测会命中宿主根（scripts/setup.py），
    # 独立部署契约 = 插件仓根（MAGPIE_WORKSPACE）→ 宿主专属阶段被裁剪。
    monkeypatch.setenv("MAGPIE_WORKSPACE", str(REPO))
    import scripts.a6api_maintenance as maintenance

    names = [stage["name"] for stage in maintenance.STAGES]
    assert "billing-guard" in names
    assert "route-members" in names
    assert "a6api-status" in names
    assert "pricing-drift" not in names
    assert "station-models" not in names
    for stage in maintenance.STAGES:
        assert (REPO / stage["script"]).is_file(), stage


def test_per_account_usage_cards_stay_isolated(tmp_path) -> None:
    import scripts.a6api_status as status

    default_doc = {"accountId": "default", "wallet": {"balanceUsd": 0.05}, "account": {"tokens": [{"name": "t"}]}}
    backup_doc = {"accountId": "backup", "wallet": {"balanceUsd": 12.34}, "account": {"tokens": [{"name": "t"}]}}
    path, _ = status.write_usage_snapshot(default_doc, [], snapshot_dir_override=tmp_path, account_id="default")
    status.write_usage_snapshot(backup_doc, [], snapshot_dir_override=tmp_path, account_id="backup")
    snaps = json.loads(path.read_text(encoding="utf-8"))["snapshots"]
    assert snaps["a6api"]["payload"]["balance"] == "$0.05"
    assert snaps["a6api#default"]["payload"]["balance"] == "$0.05"
    assert snaps["a6api#backup"]["payload"]["balance"] == "$12.34"


def test_routing_deviation_and_pool_best(monkeypatch) -> None:
    import scripts.a6api_status as status

    monkeypatch.setenv("A6API_API_KEY", "sk-test")
    monkeypatch.setenv("A6API_CONSOLE_TOKEN", "tok")
    monkeypatch.setenv("A6API_CONSOLE_UID", "1")
    monkeypatch.setenv("MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "1")
    monkeypatch.setattr(status, "_local_channel_rows", lambda: [])

    def fake(url: str, token=None, uid=None, cookie=None, timeout=15):
        if "/api/pricing" in url:
            return {"data": [{"model_name": "model-a"}]}
        if "/api/token/" in url:
            return {"data": {"items": [{"id": 7, "name": "auto", "status": 1}]}}
        if "/api/user/self" in url:
            return {"data": {"quota": 2_000_000, "used_quota": 0}}
        if "/api/marketplace/channels/search" in url:
            return {"data": {"items": [
                {"model_name": "model-a", "channel_id": 100, "input_price_micros": 10_000,
                 "output_price_micros": 40_000, "cache_read_price_micros": 1_000,
                 "cache_hit_rate_24h": 9000, "recent_success_rate": 9900, "p50_ttft_ms": 1000},
                {"model_name": "model-a", "channel_id": 200, "input_price_micros": 5_000,
                 "output_price_micros": 20_000, "cache_read_price_micros": 1_000,
                 "cache_hit_rate_24h": 9000, "recent_success_rate": 9900, "p50_ttft_ms": 1000},
                {"model_name": "model-a", "channel_id": 300, "input_price_micros": 9_000,
                 "output_price_micros": 36_000, "cache_read_price_micros": 1_000,
                 "cache_hit_rate_24h": 9000, "recent_success_rate": 9900, "p50_ttft_ms": 1000},
                {"model_name": "model-a", "channel_id": 400, "input_price_micros": 8_000,
                 "output_price_micros": 32_000, "cache_read_price_micros": 1_000,
                 "cache_hit_rate_24h": 9000, "recent_success_rate": 9900, "p50_ttft_ms": 1000},
            ]}}
        if "/api/subscriptions" in url:
            return {"data": {"items": [{
                "id": 1, "model_name": "model-a", "auto_pool_enabled": False,
                "max_ratio": "0.1", "min_cache_hit_rate_bps": 3000,
                "channels": [{"channel_id": 100, "removed_at": 0}],
            }]}}
        if "/api/log/self" in url:
            return {"data": {"items": []}}
        raise AssertionError(url)

    monkeypatch.setattr(status, "_get_json", fake)
    doc = status.build("https://x", pages=1)
    market = doc["market"]["byModel"]["model-a"]
    assert market["count"] == 4
    route = doc["routing"]["byModel"]["model-a"]
    assert route["mode"] == "manual"
    assert route["poolBestChannel"] == 100
    assert route["deviation"] is not None and route["deviation"] > 1
    assert route["verdict"] == "deviated"


def test_routing_contract_is_exact(monkeypatch) -> None:
    import scripts.a6api_status as status

    monkeypatch.setenv("MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "1")

    def fake(url: str, token=None, uid=None, cookie=None, timeout=15):
        if "/api/subscriptions" in url:
            return {"data": {"items": [{
                "id": 1, "model_name": "model-a", "auto_pool_enabled": False,
                "max_ratio": "0.1", "min_cache_hit_rate_bps": 3000,
                "channels": [{"channel_id": 100, "removed_at": 0}],
            }]}}
        raise AssertionError(url)

    monkeypatch.setattr(status, "_get_json", fake)
    # Scores are injected: the pool best (ch 100) costs twice the market best (ch 200).
    market = {"byModel": {"model-a": {
        "scores": {"100": {"s": 2.0, "e": True}, "200": {"s": 1.0, "e": True}},
        "best": {"channel": 200, "score": 1.0},
    }}}
    face = status.routing_face(
        "https://x", "sess", None, "1", None, market, {"tokens": [{"id": 7}]},
    )
    route = face["byModel"]["model-a"]
    assert route["poolBestChannel"] == 100
    assert route["optimalChannel"] == 200
    assert route["deviation"] == 2.0
    assert route["gapPct"] == 100.0
    assert route["replacementGainPct"] == 50.0
    assert route["verdict"] == "deviated"


def test_routing_merges_subscriptions_across_tokens(tmp_path, monkeypatch) -> None:
    import scripts.a6api_status as status

    # Keep local usage out of the build: it must not perturb routing evidence.
    monkeypatch.setenv("MAGPIE_USAGE_PATH", str(tmp_path / "usage.jsonl"))
    monkeypatch.setenv("A6API_API_KEY", "sk-test")
    monkeypatch.setenv("A6API_CONSOLE_TOKEN", "tok")
    monkeypatch.setenv("A6API_CONSOLE_UID", "1")
    monkeypatch.setenv("MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "1")
    monkeypatch.setattr(status, "_local_channel_rows", lambda: [])

    def fake(url: str, token=None, uid=None, cookie=None, timeout=15):
        if "/api/pricing" in url:
            return {"data": [{"model_name": "model-a"}, {"model_name": "model-b"}]}
        if "/api/token/" in url:
            return {"data": {"items": [
                {"id": 1, "name": "a", "status": 1},
                {"id": 2, "name": "b", "status": 1},
            ]}}
        if "/api/user/self" in url:
            return {"data": {"quota": 2_000_000, "used_quota": 0}}
        if "/api/marketplace/channels/search" in url:
            rows = []
            for model in ("model-a", "model-b"):
                rows.append({
                    "model_name": model, "channel_id": 100,
                    "input_price_micros": 10_000, "output_price_micros": 40_000,
                    "cache_read_price_micros": 1_000, "cache_hit_rate_24h": 9000,
                    "recent_success_rate": 9900, "p50_ttft_ms": 1000,
                })
            return {"data": {"items": rows}}
        if "/api/subscriptions" in url:
            token_id = url.rsplit("token_id=", 1)[-1]
            model, sub_id = ("model-a", 11) if token_id == "1" else ("model-b", 12)
            return {"data": {"items": [{
                "id": sub_id, "model_name": model, "auto_pool_enabled": False,
                "max_ratio": "0.1", "min_cache_hit_rate_bps": 3000,
                "channels": [{"channel_id": 100, "removed_at": 0}],
            }]}}
        if "/api/log/self" in url:
            return {"data": {"items": []}}
        raise AssertionError(url)

    monkeypatch.setattr(status, "_get_json", fake)
    routing = status.build("https://x", pages=1)["routing"]
    assert set(routing["byModel"]) == {"model-a", "model-b"}
    assert routing["tokenIds"] == [1, 2]
    assert routing["tokenCounts"] == {"1": 1, "2": 1}


def test_usage_face_prefers_local_cache_reads(tmp_path, monkeypatch) -> None:
    import scripts.a6api_status as status

    usage = tmp_path / "usage.jsonl"
    now = 1_800_000_000
    usage.write_text(json.dumps({
        "t": "2027-01-15T08:00:00+00:00", "provider": "a6api", "model": "model-a",
        "in": 100, "out": 10, "cache_read": 900, "ttft_ms": 1200, "status": 200,
    }) + "\n", encoding="utf-8")
    monkeypatch.setenv("MAGPIE_USAGE_PATH", str(usage))
    face = status.usage_face([], now=now)
    model = face["windows"]["6h"]["models"]["model-a"]
    assert model["cacheHitPct"] == 90.0
    assert model["ttftP50"] == 1200


def test_implausible_listing_price_is_not_eligible() -> None:
    row = {
        "model_name": "demo", "channel_id": 6563, "p50_ttft_ms": 1000,
        "sample_count": 100, "last_sample_at": 1_800_000_000, "observed_at": 1_800_000_000,
        "pricing_currency": "USD", "pricing_unit": "per_1m_tokens", "charge_type": "per_token",
        "input_price_micros": 1, "output_price_micros": 4,
        "cache_read_price_micros": 0, "cache_write_price_micros": 0,
        "cache_hit_rate_24h": 8000, "cache_hit_state": "rate",
        "recent_success_rate": 9600, "b24": [{"s": 1000, "k": 960}],
        "supplier_id": "demo",
    }
    ranked = cr.rank_candidates([row], baseline={"median_ms": 4000, "sigma_ms": 1000,
                                                  "tps_median": 50, "tps_reliable": False})
    assert not ranked[0].eligible
    assert "implausible_price" in ranked[0].reasons


def test_market_overcharge_is_soft_denied(monkeypatch) -> None:
    import scripts.a6api_status as status

    row = {
        "model_name": "model-a", "channel_id": 1, "supplier_nickname": "x",
        "input_price_micros": 1000, "output_price_micros": 4000,
        "cache_read_price_micros": 100, "cache_hit_rate_24h": 8000,
        "recent_success_rate": 9900, "p50_ttft_ms": 1000, "sample_count": 100,
    }
    monkeypatch.setattr(status, "_market_items", lambda *a, **k: ([row], None))
    monkeypatch.setattr(status, "_local_channel_rows", lambda: [])
    monkeypatch.setattr(status, "_verdicts_snapshot", lambda: {"channels": {"model-a:1": {
        "evidence": {"price_ratio": 4, "cmp_reqs": 2, "cmp_eff_micros": 100,
                     "listed_input_micros": 10, "cmp_drift_frames": [1]},
    }}})
    doc = status.market_face("https://x", "s", "t", "u", 1)
    channel = doc["byModel"]["model-a"]["channels"][0]
    assert channel["eligible"] is False
    assert "overcharge_soft_deny" in channel["reasons"]


def test_market_zero_samples_are_unknown(monkeypatch) -> None:
    import scripts.a6api_status as status

    row = {
        "model_name": "model-a", "channel_id": 1, "supplier_nickname": "x",
        "input_price_micros": 1000, "output_price_micros": 4000,
        "cache_read_price_micros": 100, "cache_hit_rate_24h": 0,
        "recent_success_rate": 0, "p50_ttft_ms": 0, "sample_count": 0,
    }
    monkeypatch.setattr(status, "_market_items", lambda *a, **k: ([row], None))
    monkeypatch.setattr(status, "_local_channel_rows", lambda: [])
    doc = status.market_face("https://x", "s", "t", "u", 1)
    channel = doc["byModel"]["model-a"]["channels"][0]
    assert channel["hit24"] is None
    assert channel["succ"] is None
    assert channel["ttft"] is None
    assert channel["sampleCount"] == 0


def test_routing_pool_best_ignores_ineligible_members(monkeypatch) -> None:
    import scripts.a6api_status as status

    account = {"tokens": [{"id": 7}]}
    market = {"byModel": {"model-a": {
        "scores": {"101": {"s": 2.0, "e": True}, "102": {"s": 1.0, "e": False}},
        "best": {"channel": 101, "score": 2.0},
    }}}

    def fake_subs(base, sess, token, uid, token_id):
        return [{"id": 3, "model_name": "model-a", "channels": [
            {"channel_id": 101, "removed_at": None},
            {"channel_id": 102, "removed_at": None},
        ]}]

    monkeypatch.setattr(status, "_subscriptions", fake_subs)
    route = status.routing_face("https://x", "c", None, "u", None, market, account)["byModel"]["model-a"]
    assert route["poolBestChannel"] == 101
    assert route["deviation"] == 1.0
    assert route["verdict"] == "optimal"
    assert route["health"] == "partial"
    assert any("members_ineligible" in reason for reason in route["healthReasons"])


def test_usage_window_cost_coverage_and_last_channel(tmp_path, monkeypatch) -> None:
    import scripts.a6api_status as status

    usage = tmp_path / "usage.jsonl"
    usage.write_text("", encoding="utf-8")
    monkeypatch.setenv("MAGPIE_USAGE_PATH", str(usage))
    now = 1_800_000_000

    def charge(ts: int, channel: int, quota: int) -> dict:
        return {"type": 2, "created_at": ts, "model_name": "model-a", "channel": channel, "quota": quota}

    recent = [charge(now - 600, 100, 500_000), charge(now - 120, 200, 250_000)]
    old = charge(now - 7 * 3600, 300, 900_000)

    face = status.usage_face([*recent, old], now=now)
    window = face["windows"]["6h"]
    assert window["costUsd"] == 1.5  # old row is outside 6h: 1.0 + 0.5, not 3.3
    assert window["coverageFrom"] == now - 600
    model = window["models"]["model-a"]
    assert model["lastChannel"] == 200
    assert model["lastAt"] == now - 120

    truncated = status.usage_face(recent, now=now)
    assert truncated["windows"]["6h"]["costPartial"] is True
    assert face["windows"]["6h"]["costPartial"] is False


def test_cli_help_entrypoints() -> None:
    for script in (
        "scripts/a6api_status.py",
        "scripts/a6api_accounts.py",
        "scripts/a6api_maintenance.py",
        "scripts/a6api_route_pin.py",
    ):
        result = _run(script, "--help")
        assert result.returncode == 0, (script, result.stderr[-400:])
        assert "usage:" in result.stdout.lower()


def test_tracked_binary_allowlist() -> None:
    allowed_roots = {".png": ("docs/assets/",)}
    for path in REPO.rglob("*"):
        if not path.is_file() or ".git" in path.parts or ".pytest_cache" in path.parts:
            continue
        if path.suffix not in allowed_roots:
            continue
        rel = path.relative_to(REPO).as_posix()
        assert any(rel.startswith(root) for root in allowed_roots[path.suffix]), f"unexpected binary: {rel}"


def test_no_personal_identifiers_or_real_keys_in_tracked_sources() -> None:
    # The public repository owner appears in clone URLs; private identifiers do not.
    forbidden = ("oo" + "xx", "433" + "52", "china" + "zp", "/Users" + "/", "192.168" + ".")
    real_key = re.compile(r"sk-[A-Za-z0-9]{20,}")
    checked_suffixes = {".py", ".mjs", ".js", ".json", ".md", ".yml", ".yaml", ".html", ".css", ".svg"}
    for path in REPO.rglob("*"):
        if not path.is_file() or ".git" in path.parts or "node_modules" in path.parts:
            continue
        if path.suffix not in checked_suffixes:
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for token in forbidden:
            assert token not in text, f"{path.relative_to(REPO)} contains {token!r}"
        match = real_key.search(text)
        assert match is None, f"{path.relative_to(REPO)} looks like it contains a real API key"


def test_pool_only_channel_reason_cannot_open_model_breaker() -> None:
    from scripts.libs import billing_guard as bg

    for reason in ("cache_collapse", "honest_expensive"):
        action = {
            "kind": "breaker", "scope": "model", "station_id": "a6api",
            "provider_id": "A6API", "model": "model-a",
            "reason": reason, "evidence_refs": ["model-a:100"],
            "evidence_cursor": "1",
        }
        try:
            bg.validate_action(action)
        except bg.ActionInvalid as exc:
            assert "channel_scoped_reason_not_executable" in str(exc)
        else:
            raise AssertionError(f"{reason} opened a model breaker")


def test_channel_cache_model_circuit_is_released_by_scope_correction(tmp_path) -> None:
    from scripts import a6api_billing_guard as ag

    circuits = tmp_path / "circuits.json"
    circuits.write_text(json.dumps({
        "schema_version": 2, "revision": 19,
        "entries": [
            {"scope": "model", "station_id": "a6api", "provider_id": "A6API",
             "model": "model-a", "state": "open", "reason": "cache_collapse"},
            {"scope": "model", "station_id": "a6api", "provider_id": "A6API",
             "model": "model-b", "state": "open", "reason": "debt_402_watch"},
            {"scope": "model", "station_id": "a6api", "provider_id": "A6API",
             "model": "model-d", "state": "open", "reason": "honest_expensive"},
            {"scope": "model", "station_id": "other", "provider_id": "Other",
             "model": "model-c", "state": "open", "reason": "cache_collapse"},
        ],
    }), encoding="utf-8")
    out = ag.release_channel_scoped_model_circuits(
        circuits, now=1_812_600_000.0, local_open=True)
    assert out["changed"] is True
    entries = json.loads(circuits.read_text(encoding="utf-8"))["entries"]
    assert entries[0]["state"] == "released"
    assert entries[0]["released_by"] == "scope_correction"
    assert entries[1]["state"] == "open"
    assert entries[2]["state"] == "released"
    assert entries[2]["released_by"] == "scope_correction"
    assert entries[3]["state"] == "open"


def test_rank_uses_peak_current_price_during_deepseek_peak_hours() -> None:
    """评分用打分时刻当前价：逐渠道峰谷画像区分翻倍渠与平价渠，不误淘汰合格渠道且不重复乘 ×2。"""
    import datetime
    ranker = cr
    # UTC 09:00 = 北京 17:00（高峰），UTC 10:00 = 北京 18:00（低谷），UTC 05:00 = 北京 13:00（低谷）
    obs_offpeak = datetime.datetime(2026, 12, 16, 5, 0, tzinfo=datetime.timezone.utc).timestamp()
    score_peak = datetime.datetime(2026, 12, 16, 9, 30, tzinfo=datetime.timezone.utc).timestamp()
    score_offpeak = datetime.datetime(2026, 12, 16, 10, 30, tzinfo=datetime.timezone.utc).timestamp()
    assert ranker.peak_multiplier(score_peak, "deepseek-v4.1-flash-1214") == 2.0
    assert ranker.peak_multiplier(score_offpeak, "deepseek-v4.1-flash-1214") == 1.0
    assert ranker.peak_multiplier(score_peak, "glm-5.3-flash") == 1.0

    def _row(cid: int, in_micros: int, obs_ts: float) -> dict:
        return {
            "model_name": "deepseek-v4.1-flash-1214",
            "channel_id": cid,
            "pricing_currency": "USD",
            "pricing_unit": "per_1m_tokens",
            "charge_type": "per_token",
            "input_price_micros": in_micros,
            "output_price_micros": in_micros * 4,
            "cache_read_price_micros": max(1, in_micros // 50),
            "cache_write_price_micros": in_micros,
            "cache_hit_rate_24h": 0.85,
            "observed_at": obs_ts,
            "description": "test",
            "sample_count": 100,
        }

    # 1. 无画像兜底：跨谷→峰边界价 ×2，且渠道仍保持 eligible=True（不误标淘汰）
    r_base = _row(3869, 4500, obs_offpeak)
    off = ranker.rank_candidates([r_base], baseline=None, now=score_offpeak, price_max_age_s=86400)
    pk = ranker.rank_candidates([r_base], baseline=None, now=score_peak, price_max_age_s=86400)
    assert off[0].eligible is True and pk[0].eligible is True
    assert off[0].score < pk[0].score
    assert pk[0].peak_factor == 2.0

    # 2. 不重复乘：若快照本身已采自峰时（17h），在峰时打分不再额外 ×2（peak_factor=1.0）
    r_obs_peak = _row(3869, 9000, score_peak)
    pk_same = ranker.rank_candidates([r_obs_peak], baseline=None, now=score_peak, price_max_age_s=86400)
    assert pk_same[0].eligible is True
    assert pk_same[0].peak_factor == 1.0

    # 3. 逐渠道峰谷画像：#6772 峰时翻倍（6700→13400），#7693 全天平价（10000）
    #    低谷(18h) #6772 胜出；高峰(17h) #7693 反超 #6772
    profile = {
        "models": {
            "deepseek-v4.1-flash-1214": {
                "channels": {
                    "6772": {"base_micros": 6700, "hours": {"13": {"multiplier": 1.0}, "17": {"multiplier": 2.0}, "18": {"multiplier": 1.0}}},
                    "7693": {"base_micros": 10000, "hours": {"13": {"multiplier": 1.0}, "17": {"multiplier": 1.0}, "18": {"multiplier": 1.0}}},
                }
            }
        }
    }
    rows = [_row(6772, 6700, obs_offpeak), _row(7693, 10000, obs_offpeak)]
    ranked_off = ranker.rank_candidates(rows, baseline=None, now=score_offpeak, peak_profile=profile)
    ranked_peak = ranker.rank_candidates(rows, baseline=None, now=score_peak, peak_profile=profile)
    assert all(c.eligible for c in ranked_off) and all(c.eligible for c in ranked_peak)
    assert ranked_off[0].channel_id == 6772
    assert ranked_peak[0].channel_id == 7693
    by_id_peak = {c.channel_id: c for c in ranked_peak}
    assert by_id_peak[6772].peak_factor == 2.0
    assert by_id_peak[7693].peak_factor == 1.0
