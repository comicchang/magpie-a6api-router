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
    old_dir = tmp_path / "dotai"
    old_dir.mkdir(parents=True)
    legacy_file = old_dir / "setup-env.json"
    legacy_file.write_text(json.dumps({"env": "work"}), encoding="utf-8")
    monkeypatch.setattr(setup_env, "RECORD_DIR", new_dir)
    monkeypatch.setattr(setup_env, "RECORD_PATH", new_dir / "setup-env.json")
    monkeypatch.setattr(setup_env, "LEGACY_RECORD_DIR", old_dir)
    monkeypatch.setattr(setup_env, "LEGACY_RECORD_PATH", legacy_file)
    assert setup_env.last_setup_env() == "work"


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
    assert loaded["balance_aliases"]["corp-remote"] == "corp-gw"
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
