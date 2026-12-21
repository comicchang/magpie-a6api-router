"""Backward-compatibility regression tests (DOTAI_* envs, locations, paths, stations overlay)."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from engine import _compat  # noqa: E402
from engine import a6api_accounts as accounts  # noqa: E402
from engine import a6api_scope as scope  # noqa: E402
from engine import billing_events  # noqa: E402
from engine import find_optional_repo_root  # noqa: E402
from engine import station_adapters as sa  # noqa: E402
from scripts.libs import env_names  # noqa: E402
from scripts.libs import role_routes  # noqa: E402
from scripts.libs import setup_env  # noqa: E402


def test_env_get_prefers_primary_and_falls_back() -> None:
    assert _compat.env_get("MAGPIE_FOO", "DOTAI_FOO", env={"DOTAI_FOO": "old"}) == "old"
    assert _compat.env_get(
        "MAGPIE_FOO", "DOTAI_FOO", env={"MAGPIE_FOO": "new", "DOTAI_FOO": "old"}
    ) == "new"
    assert _compat.env_get(
        "MAGPIE_FOO", "DOTAI_FOO", env={"MAGPIE_FOO": "   ", "DOTAI_FOO": "old"}
    ) == "old"
    assert _compat.env_get("MAGPIE_FOO", "DOTAI_FOO", default="d", env={}) == "d"


def test_workspace_root_accepts_legacy_dotai_repo(monkeypatch, tmp_path) -> None:
    ws = tmp_path / "ws"
    (ws / "profiles").mkdir(parents=True)
    (ws / "profiles" / "components.json").write_text("{}\n", encoding="utf-8")
    monkeypatch.delenv("MAGPIE_WORKSPACE", raising=False)
    monkeypatch.setenv("DOTAI_REPO", str(ws))
    assert find_optional_repo_root(tmp_path) == ws.resolve()

    other = tmp_path / "other"
    (other / "profiles").mkdir(parents=True)
    (other / "profiles" / "components.json").write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("MAGPIE_WORKSPACE", str(other))
    assert find_optional_repo_root(tmp_path) == other.resolve()


def test_location_aliases_env_names_and_role_routes(tmp_path) -> None:
    assert env_names.env_location("work") == "primary"
    assert env_names.env_location("work-offline-gui") == "primary"
    assert env_names.env_location("work[RelayA]-offline-gui") == "primary"
    assert env_names.env_provider_override("work[RelayA]-offline-gui") == "RelayA"
    assert env_names.parse_env("work[RelayA]-offline-gui").without_provider == "primary-offline-gui"
    assert env_names.env_location("worklite") == "secondary"
    assert env_names.env_location("worklite-online-nogui") == "secondary"
    assert env_names.env_location("wfh") == "remote"
    assert env_names.env_location("wfh-online-devtools") == "remote"
    assert env_names.env_location("home") == "home"
    assert env_names.env_location("primary-offline-gui") == "primary"
    assert env_names.env_location("secondary") == "secondary"
    assert env_names.env_location("remote") == "remote"

    # offline allowed for both canonical `primary` and legacy `work`
    env_names.reject_offline_env("primary-offline-gui")
    env_names.reject_offline_env("work-offline-gui")
    with pytest.raises(SystemExit) as exc:
        env_names.reject_offline_env("wfh-offline-gui")
    assert exc.value.code == 2

    # role_routes accepts legacy location alias
    roles_dir = tmp_path / "profiles" / "omp"
    roles_dir.mkdir(parents=True)
    (roles_dir / "roles.yml").write_text(
        "common:\n"
        "  modelRoles.default: MP/a6api/demo-model\n"
        "envs:\n"
        "  primary:\n"
        "    modelRoles.task: MP/a6api/primary-task\n",
        encoding="utf-8",
    )
    assert role_routes.load_role_routes(tmp_path, "work")["modelRoles.task"] == "MP/a6api/primary-task"
    assert role_routes.load_role_routes(tmp_path, "primary")["modelRoles.task"] == "MP/a6api/primary-task"

    # route_catalog._scenario_env normalizes both new and legacy env names
    from engine import route_catalog as rc

    assert rc._scenario_env("work-online-gui") == "primary"
    assert rc._scenario_env("worklite-offline-gui") == "secondary"
    assert rc._scenario_env("wfh-online-nogui") == "remote"
    assert rc._scenario_env("home") == "home"
    assert rc._scenario_env("primary-offline-gui") == "primary"


def test_state_and_cache_dir_backward_compat(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))

    # Explicit env precedence: MAGPIE_* > DOTAI_* > BILLING_GUARD_STATE_DIR
    assert _compat.default_state_dir({"DOTAI_STATE_DIR": str(tmp_path / "old-s")}) == tmp_path / "old-s"
    assert _compat.default_state_dir(
        {"MAGPIE_STATE_DIR": str(tmp_path / "new-s"), "DOTAI_STATE_DIR": str(tmp_path / "old-s")}
    ) == tmp_path / "new-s"
    assert _compat.resolve_billing_state_dir(
        env={"DOTAI_BILLING_STATE_DIR": str(tmp_path / "old-b"), "BILLING_GUARD_STATE_DIR": str(tmp_path / "bg")}
    ) == tmp_path / "old-b"
    assert _compat.resolve_billing_state_dir(
        env={
            "MAGPIE_BILLING_STATE_DIR": str(tmp_path / "new-b"),
            "DOTAI_BILLING_STATE_DIR": str(tmp_path / "old-b"),
        }
    ) == tmp_path / "new-b"

    # Legacy auto-fallback when new dir absent (even if ~/.cache/magpie exists for host without markers)
    legacy_state = tmp_path / ".local" / "share" / "dotai" / "billing-guard"
    legacy_state.mkdir(parents=True)
    legacy_cache = tmp_path / ".cache" / "dotai" / "a6api-router"
    legacy_cache.mkdir(parents=True)
    (tmp_path / ".cache" / "magpie").mkdir(parents=True)

    assert _compat.default_state_dir({}) == tmp_path / ".local" / "share" / "dotai"
    assert _compat.default_cache_dir({}) == tmp_path / ".cache" / "dotai"
    assert _compat.resolve_state_path("billing-guard", env={}) == legacy_state
    assert _compat.resolve_cache_path("a6api-router", env={}) == legacy_cache

    # Once new subpath exists, it wins over legacy
    new_router = tmp_path / ".cache" / "magpie" / "a6api-router"
    new_router.mkdir(parents=True)
    assert _compat.resolve_cache_path("a6api-router", env={}) == new_router
    assert _compat.default_cache_dir({}) == tmp_path / ".cache" / "magpie"

    # kill_switch_candidates checks both roots when no explicit cache env set
    cands = _compat.kill_switch_candidates("a6api-maintenance.disabled", env={})
    assert cands == (
        tmp_path / ".cache" / "magpie" / "a6api-maintenance.disabled",
        tmp_path / ".cache" / "dotai" / "a6api-maintenance.disabled",
    )
    assert _compat.kill_switch_candidates(
        "a6api-maintenance.disabled", env={"DOTAI_CACHE_DIR": str(tmp_path / "c")}
    ) == (tmp_path / "c" / "a6api-maintenance.disabled",)


def test_accounts_and_scope_legacy_env_fallbacks(monkeypatch, tmp_path) -> None:
    auth_old = tmp_path / "old-auth.json"
    auth_new = tmp_path / "new-auth.json"
    assert accounts.default_plugin_auth_path({"DOTAI_A6API_PLUGIN_AUTH_FILE": str(auth_old)}) == auth_old
    assert accounts.default_plugin_auth_path(
        {"MAGPIE_A6API_PLUGIN_AUTH_FILE": str(auth_new), "DOTAI_A6API_PLUGIN_AUTH_FILE": str(auth_old)}
    ) == auth_new

    state_old = tmp_path / "old-state.json"
    assert accounts.default_state_path({"DOTAI_A6API_ACCOUNTS_STATE_FILE": str(state_old)}) == state_old

    monkeypatch.delenv("MAGPIE_USAGE_JSONL", raising=False)
    monkeypatch.delenv("MAGPIE_MAGPIE_USAGE_JSONL", raising=False)
    monkeypatch.setenv("DOTAI_MAGPIE_USAGE_JSONL", str(tmp_path / "legacy-usage.jsonl"))
    assert scope.default_magpie_usage_jsonl() == tmp_path / "legacy-usage.jsonl"

    monkeypatch.setenv("MAGPIE_USAGE_JSONL", str(tmp_path / "new-usage.jsonl"))
    assert scope.default_magpie_usage_jsonl() == tmp_path / "new-usage.jsonl"

    monkeypatch.delenv("MAGPIE_BILLING_STATE_DIR", raising=False)
    monkeypatch.setenv("DOTAI_BILLING_STATE_DIR", str(tmp_path / "legacy-billing"))
    assert billing_events.state_dir() == tmp_path / "legacy-billing"


def test_setup_env_legacy_fallback(monkeypatch, tmp_path) -> None:
    new_dir = tmp_path / "magpie"
    aigw_dir = tmp_path / "aigateway"
    old_dir = tmp_path / "dotai"
    old_dir.mkdir(parents=True)
    legacy_file = old_dir / "setup-env.json"
    legacy_file.write_text(json.dumps({"env": "work"}), encoding="utf-8")
    monkeypatch.delenv("MAGPIE_SETUP_ENV_PATH", raising=False)
    monkeypatch.delenv("DOTAI_SETUP_ENV_PATH", raising=False)
    monkeypatch.setattr(setup_env, "RECORD_DIR", new_dir)
    monkeypatch.setattr(setup_env, "MAGPIE_RECORD_PATH", new_dir / "setup-env.json")
    monkeypatch.setattr(setup_env, "AIGW_RECORD_PATH", aigw_dir / "setup-env.json")
    monkeypatch.setattr(setup_env, "RECORD_PATH", legacy_file)
    monkeypatch.setattr(setup_env, "LEGACY_RECORD_DIR", old_dir)
    monkeypatch.setattr(setup_env, "LEGACY_RECORD_PATH", legacy_file)
    assert setup_env.last_setup_env() == "work"

    # AIGW_RECORD_PATH takes precedence over RECORD_PATH (dotai legacy)
    aigw_dir.mkdir(parents=True)
    aigw_file = aigw_dir / "setup-env.json"
    aigw_file.write_text(json.dumps({"env": "home"}), encoding="utf-8")
    assert setup_env.last_setup_env() == "home"

    # MAGPIE_RECORD_PATH takes precedence over AIGW_RECORD_PATH
    new_dir.mkdir(parents=True)
    magpie_file = new_dir / "setup-env.json"
    magpie_file.write_text(json.dumps({"env": "primary"}), encoding="utf-8")
    assert setup_env.last_setup_env() == "primary"

    # Explicit env override wins over all files
    explicit = tmp_path / "explicit.json"
    explicit.write_text(json.dumps({"env": "remote"}), encoding="utf-8")
    monkeypatch.setenv("DOTAI_SETUP_ENV_PATH", str(explicit))
    assert setup_env.last_setup_env() == "remote"

    # _host_bridge standalone fallback also respects magpie > aigateway > dotai
    from engine import _host_bridge as hb

    monkeypatch.delenv("MAGPIE_SETUP_ENV_PATH", raising=False)
    monkeypatch.delenv("DOTAI_SETUP_ENV_PATH", raising=False)
    monkeypatch.delenv("MAGPIE_STATE_DIR", raising=False)
    monkeypatch.delenv("DOTAI_STATE_DIR", raising=False)
    monkeypatch.setattr(hb, "get_setup_env", lambda: None)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    hb_aigw = tmp_path / ".local" / "share" / "aigateway" / "setup-env.json"
    hb_dotai = tmp_path / ".local" / "share" / "dotai" / "setup-env.json"
    hb_magpie = tmp_path / ".local" / "share" / "magpie" / "setup-env.json"
    hb_dotai.parent.mkdir(parents=True, exist_ok=True)
    hb_dotai.write_text(json.dumps({"env": "work"}), encoding="utf-8")
    assert hb.last_setup_env() == "work"
    hb_aigw.parent.mkdir(parents=True, exist_ok=True)
    hb_aigw.write_text(json.dumps({"env": "home"}), encoding="utf-8")
    assert hb.last_setup_env() == "home"
    hb_magpie.parent.mkdir(parents=True, exist_ok=True)
    hb_magpie.write_text(json.dumps({"env": "primary"}), encoding="utf-8")
    assert hb.last_setup_env() == "primary"


def test_stations_overlay_object_array_and_empty_defaults(monkeypatch, tmp_path) -> None:
    # Missing file -> safe empty default
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    monkeypatch.delenv("MAGPIE_STATIONS_FILE", raising=False)
    monkeypatch.delenv("DOTAI_STATIONS_FILE", raising=False)
    monkeypatch.delenv("MAGPIE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
    empty = _compat.load_stations_overlay({})
    assert empty["stations"] == []
    assert empty["internal_stations"] == frozenset()

    # Corrupt file -> safe empty default
    bad = tmp_path / "bad.json"
    bad.write_text("{not-json", encoding="utf-8")
    assert _compat.load_stations_overlay({"MAGPIE_STATIONS_FILE": str(bad)})["stations"] == []

    # Legacy bare array format
    arr_file = tmp_path / "arr.json"
    arr_file.write_text(
        json.dumps([{"id": "demo-a", "name": "Demo A", "api_base": "https://a.example"}]),
        encoding="utf-8",
    )
    arr_loaded = _compat.load_stations_overlay({"DOTAI_STATIONS_FILE": str(arr_file)})
    assert [s["id"] for s in arr_loaded["stations"]] == ["demo-a"]

    # Auto-detect ~/.config/magpie/stations.json with full schema
    cfg_dir = tmp_path / ".config" / "magpie"
    cfg_dir.mkdir(parents=True)
    overlay_file = cfg_dir / "stations.json"
    overlay_file.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "default_fx_rmb_per_usd": 6.72,
                "private_model_prefix": "corp/",
                "scenario_priority": {
                    "work": ["corp-gw", "a6api", "relay-one"],
                    "home": ["corp-remote", "a6api", "relay-one"],
                },
                "balance_aliases": {"relay-1": "relay-one"},
                "stations": [
                    {
                        "id": "relay-one",
                        "name": "Relay One",
                        "family": "newapi",
                        "api_base": "https://relay-one.example",
                        "api_key_env": "RELAY_ONE_PRIMARY_KEY",
                        "key_envs": ["RELAY_ONE_SECONDARY_KEY"],
                        "usage_key_envs": ["RELAY_ONE_USAGE_KEY"],
                        "recharge_k": 0.1,
                        "aliases": ["relay-1"],
                        "domain": "relay",
                    },
                    {
                        "id": "corp-gw",
                        "name": "Corp Gateway",
                        "family": "private",
                        "api_base": "http://corp.local",
                        "key_envs": ["CORP_API_KEY"],
                        "billing_protocol": "unsupported",
                        "rmb_per_usd": 7.18,
                        "aliases": ["corp-remote"],
                        "internal": True,
                        "no_price_optimization": True,
                        "no_bill": True,
                        "private_model_prefix": "corp/",
                        "domain": "corp",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    loaded = _compat.load_stations_overlay({})
    assert loaded["path"] == str(overlay_file)
    assert loaded["scenario_priority"]["primary"] == ("corp-gw", "a6api", "relay-one")
    assert loaded["scenario_priority"]["home"] == ("corp-remote", "a6api", "relay-one")
    assert loaded["internal_stations"] == frozenset({"corp-gw", "corp-remote"})
    assert loaded["no_price_optimization_stations"] == frozenset({"corp-gw", "corp-remote"})
    assert loaded["private_model_prefix"] == "corp/"
    assert loaded["balance_aliases"]["relay-1"] == "relay-one"
    # P0-1: internal stations must NEVER be auto-merged into balance_aliases
    assert "corp-remote" not in loaded["balance_aliases"]
    assert loaded["provider_domains"]["corp-gw"] == "corp"
    assert loaded["provider_domains"]["corp-remote"] == "corp"

    relay_one = next(s for s in loaded["stations"] if s["id"] == "relay-one")
    assert relay_one["key_envs"] == ("RELAY_ONE_PRIMARY_KEY", "RELAY_ONE_SECONDARY_KEY")
    assert relay_one["usage_key_envs"] == ("RELAY_ONE_USAGE_KEY",)

    # Verify station_adapters consumes the overlay on reload
    orig_stations = dict(sa.STATIONS)
    orig_rk = dict(sa._RECHARGE_K)
    orig_fx = dict(sa._STATION_FX_RMB_PER_USD)
    orig_default_fx = sa._FX_RMB_PER_USD
    try:
        sa.reload_stations()
        assert "relay-one" in sa.STATIONS
        assert sa.STATIONS["corp-gw"].internal is True
        assert abs(sa.station_face_to_usd("relay-one", 67.2) - 1.0) < 1e-9
        assert abs(sa.station_face_to_usd("corp-gw", 7.18) - 1.0) < 1e-9
    finally:
        sa.STATIONS.clear()
        sa.STATIONS.update(orig_stations)
        sa._RECHARGE_K.clear()
        sa._RECHARGE_K.update(orig_rk)
        sa._STATION_FX_RMB_PER_USD.clear()
        sa._STATION_FX_RMB_PER_USD.update(orig_fx)
        sa._FX_RMB_PER_USD = orig_default_fx


def test_stations_example_matches_schema_contract() -> None:
    schema = json.loads((REPO / "docs" / "stations.schema.json").read_text(encoding="utf-8"))
    example = json.loads((REPO / "stations.example.json").read_text(encoding="utf-8"))
    obj_schema = schema["oneOf"][1]
    allowed_top = set(obj_schema["properties"].keys()) | {"$schema"}
    assert set(example.keys()).issubset(allowed_top)
    assert example["schema_version"] == 1
    station_schema = schema["$defs"]["station"]
    allowed_station = set(station_schema["properties"].keys())
    allowed_protocols = set(station_schema["properties"]["billing_protocol"]["enum"])
    for st in example["stations"]:
        assert "id" in st and st["id"]
        assert set(st.keys()).issubset(allowed_station)
        if "billing_protocol" in st:
            assert st["billing_protocol"] in allowed_protocols


def test_p0_1_internal_and_preserve_uid_excluded_from_balance_alias_reversal(monkeypatch, tmp_path) -> None:
    from engine.cli import a6api_billing_guard as bg

    overlay = tmp_path / "stations.json"
    overlay.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "balance_aliases": {
                    "relay-a-alias": "relay-a",
                    "corp-alias": "corp-main",
                },
                "preserve_uid_stations": ["corp-solo"],
                "internal_stations": ["corp-ext"],
                "private_domain_stations": ["corp-ext"],
                "no_price_optimization_stations": ["corp-ext"],
                "stations": [
                    {
                        "id": "relay-a",
                        "aliases": ["relay-a-alt"],
                        "api_base": "https://relay-a.example",
                    },
                    {
                        "id": "corp-main",
                        "aliases": ["corp-remote"],
                        "internal": True,
                        "api_base": "http://corp.local",
                    },
                    {
                        "id": "corp-solo",
                        "aliases": ["corp-solo-alt"],
                        "preserve_uid": True,
                        "api_base": "http://corp-solo.local",
                    },
                    {
                        "id": "cross-ref",
                        "aliases": ["corp-remote", "corp-solo-alt", "ok-alias"],
                        "api_base": "https://cross.example",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    loaded = _compat.load_stations_overlay({"MAGPIE_STATIONS_FILE": str(overlay)})
    assert loaded["balance_aliases"]["relay-a-alt"] == "relay-a"
    assert loaded["balance_aliases"]["ok-alias"] == "cross-ref"
    assert "corp-remote" not in loaded["balance_aliases"]
    assert "corp-solo-alt" not in loaded["balance_aliases"]
    assert "corp-solo" in loaded["preserve_uid_stations"]
    assert "corp-ext" in loaded["internal_stations"]
    assert "corp-ext" in loaded["private_stations"]
    assert "corp-ext" in loaded["no_price_optimization_stations"]

    rev = bg._build_console_to_route_aliases(
        loaded["balance_aliases"],
        loaded["internal_stations"] | loaded["preserve_uid_stations"],
    )
    assert rev["relay-a"] == "relay-a-alt" or rev["relay-a"] == "relay-a-alias"
    assert "corp-main" not in rev
    assert "corp-alias" not in rev.values()


def test_p0_5_default_token_name_and_model_token_passthrough(monkeypatch) -> None:
    import types

    from engine import a6api_apply_exec
    from engine import a6api_http
    from engine.cli import a6api_route_pin as rp

    monkeypatch.delenv("MAGPIE_DEFAULT_TOKEN_NAME", raising=False)
    monkeypatch.delenv("DOTAI_DEFAULT_TOKEN_NAME", raising=False)
    monkeypatch.delenv("A6API_DEFAULT_TOKEN_NAME", raising=False)
    assert accounts.default_token_name({}) == "dotai"
    assert accounts.default_token_name({"DOTAI_DEFAULT_TOKEN_NAME": "legacy-tok"}) == "legacy-tok"
    assert accounts.default_token_name({"MAGPIE_DEFAULT_TOKEN_NAME": "mp-tok", "DOTAI_DEFAULT_TOKEN_NAME": "legacy-tok"}) == "mp-tok"
    assert accounts.default_token_name({"A6API_DEFAULT_TOKEN_NAME": "a6-tok", "MAGPIE_DEFAULT_TOKEN_NAME": "mp-tok"}) == "a6-tok"
    assert a6api_http.DEFAULT_TOKEN_NAME == "dotai"
    assert accounts.DEFAULT_TOKEN_NAME == "dotai"
    assert rp.DEFAULT_TOKEN_NAME == "dotai"

    # find_token_id matches sole enabled token even when token_name is "dotai"
    tid = a6api_http.find_token_id(
        "https://a6.example",
        "sess",
        "1",
        "dotai",
        getter=lambda url, s, u: {"data": {"items": [{"id": 9, "name": "auto", "status": 1}]}},
    )
    assert tid == 9

    # run_apply_locked forwards auth.model_token to rp.find_token_id
    seen: dict[str, object] = {}

    fake_auth = types.SimpleNamespace(
        token="sess", uid="1", token_name="dotai", model_token="sk-my-model-token"
    )
    fake_rp = types.SimpleNamespace(
        DEFAULT_TOKEN_NAME="dotai",
        resolve_account_auth=lambda _arg: fake_auth,
        resolve_token_name=lambda _args, _auth: "dotai",
        resolve_models=lambda _args: [],
        find_token_id=lambda base, sess, uid, name, **kw: (seen.update(kw) or 42),
        fetch_subscriptions=lambda *a, **kw: [],
    )
    args = types.SimpleNamespace(base="https://a6.example", account=None, active_only=False, seed_empty=True, read_only=False)
    rc = a6api_apply_exec.run_apply_locked(fake_rp, args, write_lock_held=True)
    assert rc == 0
    assert seen["model_token"] == "sk-my-model-token"


def test_p1_1_placeholder_model_tokens() -> None:
    assert "magpie-managed-a6api" in accounts.PLACEHOLDER_MODEL_TOKENS
    assert "dotai-managed-a6api" in accounts.PLACEHOLDER_MODEL_TOKENS


def test_p1_3_cache_hit_stats_dynamic_overlay_prefixes(monkeypatch, tmp_path) -> None:
    from engine import cache_hit_stats as chs

    overlay = tmp_path / "stations.json"
    overlay.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "balance_aliases": {"gw-alias": "gw-console"},
                "extra_model_prefixes": ["custom-prefix/"],
                "stations": [
                    {"id": "my-relay", "aliases": ["my-relay-v2"], "api_base": "https://r.example"},
                    {"id": "corp-gw", "internal": True, "api_base": "http://corp.local"},
                ],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_STATIONS_FILE", str(overlay))
    assert chs.normalize_model("my-relay/deepseek-v4.1-flash") == "deepseek-v4.1-flash"
    assert chs.normalize_model("my-relay-v2/glm-5.3") == "glm-5.3"
    assert chs.normalize_model("gw-alias/gpt-6.1-sol") == "gpt-6.1-sol"
    assert chs.normalize_model("gw-console/gpt-6.1-terra") == "gpt-6.1-terra"
    assert chs.normalize_model("corp-gw/internal-model") == "internal-model"
    assert chs.normalize_model("custom-prefix/foo-bar") == "foo-bar"
    assert chs.normalize_model("unknown-vendor/foo-bar") == "unknown-vendor/foo-bar"


def test_p1_4_route_catalog_overlay_archive_and_local_pricing_drifts(monkeypatch, tmp_path) -> None:
    from engine import route_catalog as rc

    pricing_rel = "docs/demo-pricing.json"
    pricing_file = tmp_path / pricing_rel
    pricing_file.parent.mkdir(parents=True)
    pricing_file.write_text(
        json.dumps(
            {
                "data": [
                    {
                        "provider": "acme",
                        "name": "model-x",
                        "prices": {
                            "metrics": ["input_token", "output_token", "cache_token"],
                            "data": [[7.18, 14.36, 0.718]],
                        },
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    overlay = tmp_path / "stations.json"
    overlay.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "archive_files": {
                    "acme-gw": [pricing_rel, True, "rmb_per_million"],
                },
                "local_pricing_drifts": [
                    {
                        "station_id": "acme-gw",
                        "label": "acme-gw",
                        "pricing_file": pricing_rel,
                        "rmb_per_usd": 7.18,
                    }
                ],
                "stations": [{"id": "acme-gw", "internal": True}],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_STATIONS_FILE", str(overlay))
    models_doc = {
        "providers": {
            "acme-gw": {
                "models": [
                    {
                        "id": "acme/model-x",
                        "cost": {"input": 2.0, "output": 2.0, "cacheRead": 0.1},
                    }
                ]
            }
        }
    }
    notes: list[str] = []
    drifts = rc._drift(models_doc, [], tmp_path, notes)
    assert len(drifts) == 1
    assert drifts[0]["station_id"] == "acme-gw"
    assert drifts[0]["field"] == "input"
    assert drifts[0]["registered_micros"] == 2_000_000
    assert drifts[0]["evidence_micros"] == 1_000_000
    assert drifts[0]["evidence"] == pricing_rel
    assert _compat.load_stations_overlay()["archive_files"]["acme-gw"] == (
        pricing_rel,
        True,
        "rmb_per_million",
    )


def test_p1_5_channel_ranker_extra_target_models_and_dynamic_title(monkeypatch, tmp_path) -> None:
    from engine import channel_ranker as cr

    overlay = tmp_path / "stations.json"
    overlay.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "extra_target_models": ["extra-model-a"],
                "stations": [],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_STATIONS_FILE", str(overlay))
    monkeypatch.setenv("MAGPIE_EXTRA_TARGET_MODELS", "extra-model-b, extra-model-a")
    models = cr.load_target_models()
    assert "extra-model-a" in models
    assert "extra-model-b" in models
    assert models.count("extra-model-a") == 1

    # Verify markdown title dynamically uses len(TARGET_MODELS)
    src = tmp_path / "channels.json"
    src.write_text("[]", encoding="utf-8")
    monkeypatch.setattr(cr, "TARGET_MODELS", ("m1",))
    rows = [
        {
            "model_name": "m1",
            "channel_id": 101,
            "pricing_currency": "USD",
            "pricing_unit": "per_1m_tokens",
            "charge_type": "per_token",
            "input_price_micros": 1000,
            "output_price_micros": 2000,
            "cache_read_price_micros": 100,
            "cache_write_price_micros": 1000,
            "cache_hit_rate_24h": 9000,
            "recent_success_rate": 9900,
            "p50_ttft_ms": 500,
            "throughput_tps": 50.0,
            "request_count_24h": 100,
        }
    ]
    md = cr.recommendation_markdown(rows, src)
    assert md.startswith("## A6API 1 模型渠道推荐（UNVERIFIED）")


def test_p1_6_runtime_dual_dir_kill_switch(monkeypatch, tmp_path) -> None:
    from engine.cli import a6api_maintenance as maint
    from engine.cli import a6api_spend_watch as sw
    from engine.cli import a6api_test_guard as tg
    from engine.cli import a6api_billing_guard as bg

    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    monkeypatch.delenv("MAGPIE_CACHE_DIR", raising=False)
    monkeypatch.delenv("DOTAI_CACHE_DIR", raising=False)

    # Touch kill switch in legacy ~/.cache/dotai at runtime after import
    dotai_cache = tmp_path / ".cache" / "dotai"
    dotai_cache.mkdir(parents=True)
    ks_maint = dotai_cache / "a6api-maintenance.disabled"
    ks_maint.write_text("", encoding="utf-8")
    active, reason = maint.kill_switch_active()
    assert active is True and str(ks_maint) in str(reason)

    # Touch kill switch in ~/.cache/magpie at runtime after import
    magpie_cache = tmp_path / ".cache" / "magpie"
    magpie_cache.mkdir(parents=True)
    ks_sw = magpie_cache / "a6api-spend-watch.disabled"
    ks_sw.write_text("", encoding="utf-8")
    assert sw.main(["--json"]) == 0

    ks_tg = dotai_cache / "test-guard.disabled"
    ks_tg.write_text("", encoding="utf-8")
    assert tg.main(["--json"]) == 0

    ks_bg = dotai_cache / "billing-guard.disabled"
    ks_bg.write_text("", encoding="utf-8")
    res = bg._run_cycle(
        base="https://cf.a6api.net",
        offline=True,
        state_dir=tmp_path / "bg_state",
        routing_dir=tmp_path / "bg_routing",
        replay=[],
        isolated=True,
    )
    assert res["killed"] is True


def test_p1_7_compat_aliases_and_preserve_uid(monkeypatch, tmp_path) -> None:
    from engine import price_sink as ps
    from engine import route_catalog as rc
    from scripts.libs import magpie_projection as mp

    assert ps.DotaiPriceSink is ps.MagpiePriceSink
    assert rc.INTERNAL_PRIVATE_STATIONS == rc.PRIVATE_DOMAIN_STATIONS
    assert rc.PRIVATE_WIRE_PREFIX == rc.PRIVATE_MODEL_PREFIX

    overlay = tmp_path / "stations.json"
    overlay.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "preserve_uid_stations": ["internal-home"],
                "stations": [
                    {"id": "internal-home", "internal": True},
                    {"id": "relay-x", "aliases": ["relay-x-plus"]},
                ],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("MAGPIE_STATIONS_FILE", str(overlay))
    assert mp._operator_uid("internal-home") == "internal-home"
    assert mp._operator_uid("relay-x-plus") == "relay"
