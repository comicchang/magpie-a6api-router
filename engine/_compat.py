"""Shared backward-compatibility helpers for env names, paths, locations, and stations overlay.

Zero external dependencies, zero hardcoded private provider names or URLs.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Mapping

LOCATION_ALIASES: dict[str, str] = {
    "work": "primary",
    "worklite": "secondary",
    "wfh": "remote",
    "home": "home",
}

CANONICAL_LOCATIONS: tuple[str, ...] = ("secondary", "primary", "home", "remote")

_CACHE_MARKERS: tuple[str, ...] = (
    "a6api-router",
    "a6api-maintenance",
    "a6api-sched",
    "a6api-peak",
    "a6api-spend-watch",
    "billing-guard",
    "cache-hit-rate",
    "channel_fingerprints.json",
    "a6api-maintenance.disabled",
    "billing-guard.disabled",
    "billing-guard.executors-on",
    "billing-protection.disabled",
)

_DEFAULT_FX_RMB_PER_USD = 6.72


def env_get(
    primary: str,
    *fallbacks: str,
    default: str = "",
    env: Mapping[str, str] | None = None,
) -> str:
    """Return the first non-empty stripped value among `primary` and `fallbacks`."""
    source = os.environ if env is None else env
    for name in (primary, *fallbacks):
        raw = source.get(name)
        if raw is None:
            continue
        text = str(raw).strip()
        if text != "":
            return text
    return default


def canonical_location(name: object) -> str:
    """Map legacy location names (work/worklite/wfh/home) to canonical names."""
    text = str(name or "").strip().lower()
    return LOCATION_ALIASES.get(text, text)


def _new_state_root() -> Path:
    return Path.home() / ".local" / "share" / "magpie"


def _legacy_state_root() -> Path:
    return Path.home() / ".local" / "share" / "dotai"


def _new_cache_root() -> Path:
    return Path.home() / ".cache" / "magpie"


def _legacy_cache_root() -> Path:
    return Path.home() / ".cache" / "dotai"


def _cache_root_has_markers(root: Path) -> bool:
    if not root.is_dir():
        return False
    return any((root / marker).exists() for marker in _CACHE_MARKERS)


def default_state_dir(env: Mapping[str, str] | None = None) -> Path:
    """Resolve shared state root: MAGPIE_STATE_DIR > DOTAI_STATE_DIR > existing new > existing legacy > new."""
    explicit = env_get("MAGPIE_STATE_DIR", "DOTAI_STATE_DIR", env=env)
    if explicit:
        return Path(explicit).expanduser()
    new_root = _new_state_root()
    if new_root.exists():
        return new_root
    legacy_root = _legacy_state_root()
    if legacy_root.exists():
        return legacy_root
    return new_root


def default_cache_dir(env: Mapping[str, str] | None = None) -> Path:
    """Resolve shared cache root: MAGPIE_CACHE_DIR > DOTAI_CACHE_DIR > populated new > existing legacy > new.

    Note: `~/.cache/magpie` may exist for the Magpie host itself without containing router caches,
    so we only treat it as populated when at least one router/billing marker entry is present.
    """
    explicit = env_get("MAGPIE_CACHE_DIR", "DOTAI_CACHE_DIR", env=env)
    if explicit:
        return Path(explicit).expanduser()
    new_root = _new_cache_root()
    if _cache_root_has_markers(new_root):
        return new_root
    legacy_root = _legacy_cache_root()
    if legacy_root.exists():
        return legacy_root
    return new_root


def resolve_state_path(*parts: str, env: Mapping[str, str] | None = None) -> Path:
    """Resolve a subpath under the state root, preferring existing new over existing legacy."""
    explicit = env_get("MAGPIE_STATE_DIR", "DOTAI_STATE_DIR", env=env)
    if explicit:
        return Path(explicit).expanduser().joinpath(*parts)
    new_path = _new_state_root().joinpath(*parts)
    if new_path.exists():
        return new_path
    legacy_path = _legacy_state_root().joinpath(*parts)
    if legacy_path.exists():
        return legacy_path
    return new_path


def resolve_cache_path(*parts: str, env: Mapping[str, str] | None = None) -> Path:
    """Resolve a subpath under the cache root, preferring existing new over existing legacy."""
    explicit = env_get("MAGPIE_CACHE_DIR", "DOTAI_CACHE_DIR", env=env)
    if explicit:
        return Path(explicit).expanduser().joinpath(*parts)
    new_path = _new_cache_root().joinpath(*parts)
    if new_path.exists():
        return new_path
    legacy_path = _legacy_cache_root().joinpath(*parts)
    if legacy_path.exists():
        return legacy_path
    return new_path


def resolve_billing_state_dir(
    override: str | Path | None = None,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Resolve billing-guard state directory with full backward compatibility."""
    if override is not None:
        text = str(override).strip()
        if text:
            return Path(text).expanduser()
    explicit = env_get(
        "MAGPIE_BILLING_STATE_DIR",
        "DOTAI_BILLING_STATE_DIR",
        "BILLING_GUARD_STATE_DIR",
        env=env,
    )
    if explicit:
        return Path(explicit).expanduser()
    return resolve_state_path("billing-guard", env=env)


def kill_switch_candidates(filename: str, env: Mapping[str, str] | None = None) -> tuple[Path, ...]:
    """Return candidate paths to inspect for a cache-root kill switch file."""
    explicit = env_get("MAGPIE_CACHE_DIR", "DOTAI_CACHE_DIR", env=env)
    if explicit:
        return (Path(explicit).expanduser() / filename,)
    return (_new_cache_root() / filename, _legacy_cache_root() / filename)


def resolve_stations_file(env: Mapping[str, str] | None = None) -> Path | None:
    """Locate the stations overlay JSON file.

    Priority:
      1. `MAGPIE_STATIONS_FILE`
      2. `DOTAI_STATIONS_FILE`
      3. `$MAGPIE_CONFIG_DIR/stations.json` (if present)
      4. `$XDG_CONFIG_HOME/magpie/stations.json` (if XDG_CONFIG_HOME is absolute and file present)
      5. `~/.config/magpie/stations.json` (if present)
    """
    source = os.environ if env is None else env
    explicit = env_get("MAGPIE_STATIONS_FILE", "DOTAI_STATIONS_FILE", env=source)
    if explicit:
        return Path(explicit).expanduser()
    cfg_dir = (source.get("MAGPIE_CONFIG_DIR") or "").strip()
    if cfg_dir:
        candidate = Path(cfg_dir).expanduser() / "stations.json"
        if candidate.is_file():
            return candidate
    xdg = (source.get("XDG_CONFIG_HOME") or "").strip()
    if xdg:
        xdg_path = Path(xdg).expanduser()
        if xdg_path.is_absolute():
            candidate = xdg_path / "magpie" / "stations.json"
            if candidate.is_file():
                return candidate
    default_candidate = Path.home() / ".config" / "magpie" / "stations.json"
    if default_candidate.is_file():
        return default_candidate
    return None


def _empty_overlay() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "path": None,
        "default_fx_rmb_per_usd": _DEFAULT_FX_RMB_PER_USD,
        "private_model_prefix": "",
        "scenario_priority": {},
        "balance_aliases": {},
        "provider_domains": {},
        "internal_stations": frozenset(),
        "no_price_optimization_stations": frozenset(),
        "private_stations": frozenset(),
        "preserve_uid_stations": frozenset(),
        "extra_model_prefixes": (),
        "extra_target_models": (),
        "archive_files": {},
        "local_pricing_drifts": (),
        "recharge_k": {},
        "rmb_per_usd": {},
        "stations": [],
    }


def _normalize_station_entry(item: dict[str, Any], default_fx: float) -> dict[str, Any] | None:
    raw_id = item.get("id")
    if not raw_id:
        return None
    sid = str(raw_id).strip().lower()
    if not sid:
        return None
    key_envs: list[str] = []
    single_key = item.get("api_key_env")
    if isinstance(single_key, str) and single_key.strip():
        key_envs.append(single_key.strip())
    for k in item.get("key_envs") or ():
        s = str(k).strip()
        if s and s not in key_envs:
            key_envs.append(s)
    usage_key_envs: list[str] = []
    for k in item.get("usage_key_envs") or ():
        s = str(k).strip()
        if s and s not in usage_key_envs:
            usage_key_envs.append(s)
    aliases: list[str] = []
    for a in item.get("aliases") or ():
        s = str(a).strip().lower()
        if s and s != sid and s not in aliases:
            aliases.append(s)
    try:
        recharge_k = float(item["recharge_k"]) if item.get("recharge_k") is not None else 1.0
    except (TypeError, ValueError):
        recharge_k = 1.0
    try:
        rmb_per_usd = float(item["rmb_per_usd"]) if item.get("rmb_per_usd") is not None else default_fx
    except (TypeError, ValueError):
        rmb_per_usd = default_fx
    internal = bool(item.get("internal", False))
    preserve_uid = bool(item.get("preserve_uid", False))
    no_price_opt = bool(item.get("no_price_optimization", internal))
    no_bill = bool(item.get("no_bill", False))
    private_prefix = str(item.get("private_model_prefix") or "").strip().lower()
    domain = str(item.get("domain") or "").strip().lower()
    api_base = str(item.get("api_base") or item.get("base_url") or "").strip()
    console_base = str(item.get("console_base") or api_base).strip()
    return {
        "id": sid,
        "name": str(item.get("name") or sid),
        "family": str(item.get("family") or item.get("kind") or "newapi").strip().lower(),
        "api_base": api_base,
        "console_base": console_base,
        "balance_url": str(item.get("balance_url") or "").strip(),
        "key_envs": tuple(key_envs),
        "usage_key_envs": tuple(usage_key_envs),
        "group_source": str(item.get("group_source") or ""),
        "price_rule": str(item.get("price_rule") or ""),
        "notes": str(item.get("notes") or ""),
        "billing_protocol": str(item.get("billing_protocol") or "newapi_billing").strip(),
        "billing_note": str(item.get("billing_note") or ""),
        "recharge_k": recharge_k,
        "rmb_per_usd": rmb_per_usd,
        "aliases": tuple(aliases),
        "internal": internal,
        "preserve_uid": preserve_uid,
        "no_price_optimization": no_price_opt,
        "no_bill": no_bill,
        "private_model_prefix": private_prefix,
        "domain": domain,
    }


def load_stations_overlay(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Load and normalize the stations overlay JSON file (object or legacy bare array)."""
    path = resolve_stations_file(env=env)
    if path is None:
        return _empty_overlay()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return _empty_overlay()

    out = _empty_overlay()
    out["path"] = str(path)

    if isinstance(raw, list):
        raw_stations = raw
        meta: dict[str, Any] = {}
    elif isinstance(raw, dict):
        raw_stations = raw.get("stations") if isinstance(raw.get("stations"), list) else []
        meta = raw
    else:
        return _empty_overlay()

    try:
        schema_ver = int(meta.get("schema_version", 1))
    except (TypeError, ValueError):
        schema_ver = 1
    out["schema_version"] = schema_ver

    try:
        default_fx = float(meta.get("default_fx_rmb_per_usd", _DEFAULT_FX_RMB_PER_USD))
    except (TypeError, ValueError):
        default_fx = _DEFAULT_FX_RMB_PER_USD
    out["default_fx_rmb_per_usd"] = default_fx

    top_private_prefix = str(meta.get("private_model_prefix") or "").strip().lower()
    out["private_model_prefix"] = top_private_prefix

    scenario_priority: dict[str, tuple[str, ...]] = {}
    raw_sp = meta.get("scenario_priority")
    if isinstance(raw_sp, dict):
        for env_key, order in raw_sp.items():
            if not isinstance(order, (list, tuple)):
                continue
            canon = canonical_location(env_key)
            cleaned = tuple(str(x).strip() for x in order if str(x).strip())
            if canon and cleaned:
                scenario_priority[canon] = cleaned
    out["scenario_priority"] = scenario_priority

    balance_aliases: dict[str, str] = {}
    raw_aliases = meta.get("balance_aliases")
    if isinstance(raw_aliases, dict):
        for k, v in raw_aliases.items():
            ks, vs = str(k).strip().lower(), str(v).strip().lower()
            if ks and vs:
                balance_aliases[ks] = vs

    provider_domains: dict[str, str] = {}
    raw_domains = meta.get("provider_domains")
    if isinstance(raw_domains, dict):
        for k, v in raw_domains.items():
            ks, vs = str(k).strip().lower(), str(v).strip().lower()
            if ks and vs:
                provider_domains[ks] = vs

    internal_set: set[str] = set()
    raw_internal = meta.get("internal_stations")
    if isinstance(raw_internal, (list, tuple)):
        for entry in raw_internal:
            s = str(entry).strip().lower()
            if s:
                internal_set.add(s)

    no_price_opt_set: set[str] = set(internal_set)
    raw_no_price_opt = meta.get("no_price_optimization_stations")
    if isinstance(raw_no_price_opt, (list, tuple)):
        for entry in raw_no_price_opt:
            s = str(entry).strip().lower()
            if s:
                no_price_opt_set.add(s)

    private_set: set[str] = set(internal_set)
    raw_private = meta.get("private_domain_stations")
    if isinstance(raw_private, (list, tuple)):
        for entry in raw_private:
            s = str(entry).strip().lower()
            if s:
                private_set.add(s)

    preserve_uid_set: set[str] = set()
    raw_preserve_uid = meta.get("preserve_uid_stations")
    if isinstance(raw_preserve_uid, (list, tuple)):
        for entry in raw_preserve_uid:
            s = str(entry).strip().lower()
            if s:
                preserve_uid_set.add(s)

    recharge_k_map: dict[str, float] = {}
    rmb_per_usd_map: dict[str, float] = {}
    stations: list[dict[str, Any]] = []
    alias_candidates: list[tuple[str, str]] = []

    for item in raw_stations:
        if not isinstance(item, dict):
            continue
        norm = _normalize_station_entry(item, default_fx)
        if norm is None:
            continue
        stations.append(norm)
        sid = norm["id"]
        recharge_k_map[sid] = norm["recharge_k"]
        rmb_per_usd_map[sid] = norm["rmb_per_usd"]
        if norm["internal"]:
            internal_set.add(sid)
            for alias in norm["aliases"]:
                internal_set.add(alias)
        if norm["preserve_uid"]:
            preserve_uid_set.add(sid)
            for alias in norm["aliases"]:
                preserve_uid_set.add(alias)
        if norm["no_price_optimization"] or norm["internal"]:
            no_price_opt_set.add(sid)
            for alias in norm["aliases"]:
                no_price_opt_set.add(alias)
        if norm["internal"] or norm["private_model_prefix"]:
            private_set.add(sid)
            for alias in norm["aliases"]:
                private_set.add(alias)
            if not out["private_model_prefix"] and norm["private_model_prefix"]:
                out["private_model_prefix"] = norm["private_model_prefix"]
        # Only non-internal, non-preserve_uid stations auto-merge aliases into balance_aliases
        # so independent internal stations are never folded onto another station by reverse lookup.
        if not norm["internal"] and not norm["preserve_uid"]:
            for alias in norm["aliases"]:
                alias_candidates.append((alias, sid))
        if norm["domain"]:
            provider_domains.setdefault(sid, norm["domain"])
            for alias in norm["aliases"]:
                provider_domains.setdefault(alias, norm["domain"])

    protected_stations = internal_set | preserve_uid_set
    for alias, sid in alias_candidates:
        if alias in protected_stations or sid in protected_stations:
            continue
        balance_aliases.setdefault(alias, sid)

    extra_model_prefixes: list[str] = []
    raw_prefixes = meta.get("extra_model_prefixes")
    if isinstance(raw_prefixes, (list, tuple)):
        for p in raw_prefixes:
            s = str(p).strip().lower().strip("/")
            if s and s not in extra_model_prefixes:
                extra_model_prefixes.append(s)

    extra_target_models: list[str] = []
    raw_models = meta.get("extra_target_models")
    if isinstance(raw_models, (list, tuple)):
        for m in raw_models:
            s = str(m).strip()
            if s and s not in extra_target_models:
                extra_target_models.append(s)

    archive_files: dict[str, tuple[str, bool, str]] = {}
    raw_archives = meta.get("archive_files")
    if isinstance(raw_archives, dict):
        for k, v in raw_archives.items():
            key = str(k).strip()
            if not key:
                continue
            if isinstance(v, str) and v.strip():
                archive_files[key] = (v.strip(), False, "external_archive")
            elif isinstance(v, (list, tuple)) and len(v) >= 1 and str(v[0]).strip():
                rel = str(v[0]).strip()
                comp = bool(v[1]) if len(v) >= 2 else False
                basis = str(v[2]).strip() if len(v) >= 3 and str(v[2]).strip() else "external_archive"
                archive_files[key] = (rel, comp, basis)
            elif isinstance(v, dict):
                rel = str(v.get("archive") or v.get("path") or "").strip()
                if rel:
                    comp = bool(v.get("comparable", False))
                    basis = str(v.get("basis") or "external_archive").strip()
                    archive_files[key] = (rel, comp, basis)

    local_pricing_drifts: list[dict[str, Any]] = []
    raw_drifts = meta.get("local_pricing_drifts")
    if isinstance(raw_drifts, (list, tuple)):
        for d in raw_drifts:
            if not isinstance(d, dict):
                continue
            station_id = str(d.get("station_id") or "").strip().lower()
            pricing_file = str(d.get("pricing_file") or "").strip()
            if not station_id or not pricing_file:
                continue
            label = str(d.get("label") or station_id).strip().lower()
            try:
                fx = float(d["rmb_per_usd"]) if d.get("rmb_per_usd") is not None else default_fx
            except (TypeError, ValueError):
                fx = default_fx
            if fx <= 0:
                continue
            local_pricing_drifts.append(
                {
                    "station_id": station_id,
                    "label": label,
                    "pricing_file": pricing_file,
                    "rmb_per_usd": fx,
                }
            )

    out["stations"] = stations
    out["balance_aliases"] = balance_aliases
    out["provider_domains"] = provider_domains
    out["internal_stations"] = frozenset(internal_set)
    out["no_price_optimization_stations"] = frozenset(no_price_opt_set)
    out["private_stations"] = frozenset(private_set)
    out["preserve_uid_stations"] = frozenset(preserve_uid_set)
    out["extra_model_prefixes"] = tuple(extra_model_prefixes)
    out["extra_target_models"] = tuple(extra_target_models)
    out["archive_files"] = archive_files
    out["local_pricing_drifts"] = tuple(local_pricing_drifts)
    out["recharge_k"] = recharge_k_map
    out["rmb_per_usd"] = rmb_per_usd_map
    return out
