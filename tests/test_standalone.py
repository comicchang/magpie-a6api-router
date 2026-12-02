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
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from scripts.libs import a6api_accounts as accounts  # noqa: E402
from scripts.libs import a6api_scope as scope  # noqa: E402
from scripts.libs import routing_policy  # noqa: E402


def _run(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    full_env = {
        **os.environ,
        "PYTHONPATH": str(REPO),
        "DOTAI_A6API_DISABLE_PLUGIN_AUTH": "1",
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


def test_routing_policy_default_is_safe() -> None:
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


def test_maintenance_only_ships_present_stages() -> None:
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
    monkeypatch.setenv("A6API_CONSOLE_SESSION", "sess")
    monkeypatch.setenv("A6API_CONSOLE_UID", "1")
    monkeypatch.setenv("DOTAI_A6API_DISABLE_PLUGIN_AUTH", "1")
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
    assert route["optimalChannel"] == 200
    assert route["deviation"] is not None and route["deviation"] > 1
    assert route["replacementGainPct"] is not None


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
