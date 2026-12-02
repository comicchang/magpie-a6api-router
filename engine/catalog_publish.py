#!/usr/bin/env python3
"""catalog_publish — 候选路由快照的原子发布、节流单调读取、新鲜度判定与清单报告（从 route_catalog 拆分）。

职责：
- 快照契约常量与落点解析（``snapshot_path`` / ``ROUTE_FIELDS`` / ``CLASSES``）；
- 同目录 flock + tmp/fsync/rename 原子递增发布（``publish_catalog`` / ``_publish_locked``）；
- 读方节流与单调 revision 校验 + 条目级证据新鲜度判定（``evidence_freshness`` / ``usable_routes`` / ``load_snapshot``）；
- 清单报告渲染（``report_from_catalog``）。
"""

from __future__ import annotations

import datetime
import json
import os
from pathlib import Path
import tempfile

from scripts.libs.billing_events import state_dir as ledger_state_dir
from scripts.libs.cache_hit_rate import file_lock

SCHEMA_VERSION = 1
SNAPSHOT_NAME = "route-candidates.json"
SNAPSHOT_ENV = "DOTAI_ROUTE_CANDIDATES_PATH"
PUBLISH_LOCK_NAME = "route-candidates.lock"

TARIFF_TTL_S = 86_400.0  # 价目证据 24h
BALANCE_TTL_S = 7_200.0  # 余额证据 2h
QUALITY_TTL_S = 7_200.0  # 质量证据 2h
READ_MIN_INTERVAL_S = 5.0  # 读方节流：≤1 次/5s

CLASS_SELECTABLE = "selectable"
CLASS_OBSERVABLE = "observable_only"
CLASS_UNAVAILABLE = "unavailable"
CLASSES = (CLASS_SELECTABLE, CLASS_OBSERVABLE, CLASS_UNAVAILABLE)

BILLING_METERED = "metered"
BILLING_SUBSCRIPTION = "subscription"
CONTROL_ENDPOINT = "endpoint"
CONTROL_OPAQUE = "opaque_pool"

ROUTE_FIELDS = (
    "route_id",
    "station_id",
    "provider_id",
    "canonical_model",
    "pool_model",
    "wire",
    "protocol",
    "privacy_domain",
    "billing_kind",
    "control",
    "attempt_bound",
    "capabilities",
    "freshness",
    "quality",
    "tariff",
    "quota",
    "exclusion_reasons",
    "evidence_gaps",
    "classification",
    "score",
    "account_alias",
    "cache_domain",
)


def _parse_ts(value) -> float | None:
    """ISO8601 / epoch 秒 / 毫秒 → epoch 秒；不可解析 → None（不猜时间）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num / 1000.0 if num > 1e12 else num
    try:
        return datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _iso(ts) -> str | None:
    if ts is None:
        return None
    return (
        datetime.datetime.fromtimestamp(float(ts), datetime.timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def snapshot_path(state_dir=None, path=None) -> Path:
    """快照落点：显式 path > env `DOTAI_ROUTE_CANDIDATES_PATH` > 预算账本 state dir。"""
    if path:
        return Path(path).expanduser()
    override = (os.environ.get(SNAPSHOT_ENV) or "").strip()
    if override:
        return Path(override).expanduser()
    return Path(ledger_state_dir(state_dir)) / SNAPSHOT_NAME


def _load_json(path) -> object:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, ValueError):
        return None


# ---------------------------------------------------------------- 发布（原子 / 递增）


def _previous_revision(target: Path) -> tuple[int | None, str | None]:
    if not target.exists():
        return 0, None
    doc = _load_json(target)
    if not isinstance(doc, dict):
        return None, "previous_unreadable"
    revision = doc.get("revision")
    if isinstance(revision, bool) or not isinstance(revision, int):
        return None, "previous_revision_invalid"
    return revision, None


def _memory_revision(catalog) -> int:
    """调用方**内存里**持有的 revision（快照文档原样回灌发布时当单调下界）。"""
    value = (catalog or {}).get("revision") if isinstance(catalog, dict) else None
    return value if (isinstance(value, int) and not isinstance(value, bool) and value > 0) else 0


def publish_catalog(
    catalog: dict,
    *,
    state_dir=None,
    path=None,
    now=None,
    reset_revision: bool = False,
    allow_revision_drop: bool = False,
) -> dict:
    """原子发布快照：同目录 flock + tmp/rename，revision 严格递增、绝不回退。"""
    target = snapshot_path(state_dir, path)
    routes = [r for r in (catalog or {}).get("routes") or [] if isinstance(r, dict)]
    ids = [str(r.get("route_id")) for r in routes]
    duplicates = sorted({rid for rid in ids if ids.count(rid) > 1})
    if duplicates:
        return {
            "status": "aborted",
            "reason": "duplicate_route_id",
            "duplicates": duplicates,
            "path": str(target),
        }
    for route in routes:
        missing = [f for f in ROUTE_FIELDS if f not in route]
        extra = sorted(set(route) - set(ROUTE_FIELDS))
        if missing or extra:
            return {
                "status": "aborted",
                "reason": "route_fields_invalid",
                "route_id": route.get("route_id"),
                "missing": missing,
                "extra": extra,
                "path": str(target),
            }
    memory = _memory_revision(catalog)
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        with file_lock(target.parent / PUBLISH_LOCK_NAME):
            return _publish_locked(
                target,
                routes,
                now=now,
                memory=memory,
                reset_revision=reset_revision,
                allow_revision_drop=allow_revision_drop,
            )
    except OSError as exc:
        return {
            "status": "error",
            "reason": "lock_unavailable",
            "detail": "{0}: {1}".format(type(exc).__name__, exc),
            "path": str(target),
        }


def _publish_locked(
    target: Path,
    routes: list[dict],
    *,
    now,
    memory: int,
    reset_revision: bool,
    allow_revision_drop: bool,
) -> dict:
    """临界区：锁内重读 previous → 定 revision → tmp+fsync+rename。调用方必须已持锁。"""
    previous, problem = _previous_revision(target)
    drop = False
    if reset_revision:
        revision = 1
        accepted = max(previous, memory) if previous is not None else 0
        if revision < accepted:
            if not allow_revision_drop:
                result = {
                    "status": "aborted",
                    "reason": "revision_drop_unconfirmed",
                    "previous_revision": previous,
                    "requested_revision": revision,
                    "path": str(target),
                }
                if memory:
                    result["memory_revision"] = memory
                return result
            drop = True
    else:
        if previous is None:
            return {
                "status": "aborted",
                "reason": problem or "previous_unreadable",
                "path": str(target),
            }
        revision = max(previous, memory) + 1
    body = {
        "schema_version": SCHEMA_VERSION,
        "revision": revision,
        "generated_at": _iso(now if now is not None else datetime.datetime.now().timestamp()),
        "routes": routes,
    }
    tmp_name = None
    try:
        handle, tmp_name = tempfile.mkstemp(prefix=".route-candidates-", dir=str(target.parent))
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            json.dump(body, stream, ensure_ascii=False, indent=1, sort_keys=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, target)
        tmp_name = None
    except OSError as exc:
        return {
            "status": "error",
            "reason": "write_failed",
            "detail": "{0}: {1}".format(type(exc).__name__, exc),
            "path": str(target),
        }
    finally:
        if tmp_name and os.path.exists(tmp_name):
            os.unlink(tmp_name)
    result = {
        "status": "published",
        "revision": revision,
        "routes": len(routes),
        "path": str(target),
        "revision_drop": drop,
    }
    if previous is None and memory:
        result["memory_revision"] = memory
    if drop:
        result.update({"reason": "revision_drop_confirmed", "previous_revision": previous})
        if memory:
            result["memory_revision"] = memory
    return result


# ---------------------------------------------------------------- 读取（节流 / 递增）

_READ_STATE: dict[str, dict] = {}


def evidence_freshness(route: dict, *, now=None) -> dict:
    """条目级证据新鲜度（独立判定，绝不与快照年龄混为一谈）。"""
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    freshness = route.get("freshness") if isinstance(route.get("freshness"), dict) else {}

    def _fresh(key, ttl):
        at = _parse_ts(freshness.get(key))
        return bool(at is not None and (now_ts - at) <= ttl)

    return {
        "tariff": _fresh("tariff_at", TARIFF_TTL_S),
        "quality": _fresh("quality_at", QUALITY_TTL_S),
        "cache": _fresh("cache_at", TARIFF_TTL_S),
        "balance": (
            None
            if route.get("billing_kind") == BILLING_SUBSCRIPTION
            else _fresh("balance_at", BALANCE_TTL_S)
        ),
    }


def usable_routes(snapshot: dict, *, now=None) -> list[dict]:
    """可用路由：`selectable` ∧ 该条目证据还新鲜（按量路还须价目新鲜；缓存不作门槛）。"""
    out = []
    for route in (snapshot or {}).get("routes") or ():
        if not isinstance(route, dict) or route.get("classification") != CLASS_SELECTABLE:
            continue
        fresh = evidence_freshness(route, now=now)
        if not fresh["quality"]:
            continue
        if route.get("billing_kind") != BILLING_SUBSCRIPTION and not fresh["tariff"]:
            continue
        if fresh.get("balance") is False:
            continue
        out.append(route)
    return out


def _snapshot_problem(doc) -> str | None:
    """快照契约校验（接受集与 relay 侧 `createCandidateReader` 同一套）。"""
    if not isinstance(doc, dict):
        return "schema_invalid"
    version = doc.get("schema_version")
    if isinstance(version, bool) or not isinstance(version, int) or version != SCHEMA_VERSION:
        return "schema_invalid"
    revision = doc.get("revision")
    if isinstance(revision, bool) or not isinstance(revision, int):
        return "revision_invalid"
    routes = doc.get("routes")
    if not isinstance(routes, list):
        return "schema_invalid"
    seen: set[str] = set()
    for route in routes:
        if not isinstance(route, dict):
            return "route_invalid"
        rid = route.get("route_id")
        if not isinstance(rid, str) or rid == "":
            return "route_id_invalid"
        if rid in seen:
            return "duplicate_route_id"
        seen.add(rid)
    return None


def _throttled_result(state: dict, *, now: float) -> dict:
    """节流窗内不碰盘，但**证据过期照判**。"""
    result = dict(state["result"])
    accepted = state.get("snapshot")
    if isinstance(accepted, dict):
        result.update({"status": "throttled", "reason": "read_throttled"})
        routes = usable_routes(accepted, now=now)
        result["routes"] = routes
        if not routes:
            result.update(
                {"status": "expired", "snapshot": None, "reason": "expired_within_throttle"}
            )
    return result


def load_snapshot(
    *, path=None, state_dir=None, now=None, min_interval_s: float = READ_MIN_INTERVAL_S
) -> dict:
    """读方入口：≤1 次/`min_interval_s`、只接受递增 revision、条目级过期独立判定。"""
    target = snapshot_path(state_dir, path)
    key = str(target)
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    state = _READ_STATE.get(key)
    if state is not None and (now_ts - float(state["read_at"])) < float(min_interval_s):
        return _throttled_result(state, now=now_ts)

    def _remember(result: dict, *, accept: dict | None = None) -> dict:
        slot = {
            "read_at": now_ts,
            "result": result,
            "revision": accept.get("revision")
            if accept is not None
            else (state or {}).get("revision"),
            "snapshot": accept if accept is not None else (state or {}).get("snapshot"),
        }
        _READ_STATE[key] = slot
        return result

    def _fallback(status: str, reason: str) -> dict:
        previous = (state or {}).get("snapshot")
        routes = usable_routes(previous, now=now_ts) if isinstance(previous, dict) else []
        if isinstance(previous, dict) and routes:
            return _remember(
                {
                    "status": status,
                    "snapshot": previous,
                    "revision": previous.get("revision"),
                    "routes": routes,
                    "reason": reason,
                    "read_at": _iso(now_ts),
                }
            )
        empty_status = (
            "expired"
            if previous is not None
            else "missing"
            if reason == "no_snapshot"
            else "invalid"
        )
        return _remember(
            {
                "status": empty_status,
                "snapshot": None,
                "revision": None,
                "routes": [],
                "reason": reason,
                "read_at": _iso(now_ts),
            }
        )

    doc = _load_json(target)
    if doc is None:
        if not target.exists():
            return _fallback("missing", "no_snapshot")
        return _fallback("invalid", "unreadable")
    if not isinstance(doc, dict):
        return _fallback("invalid", "schema_invalid")
    problem = _snapshot_problem(doc)
    if problem is not None:
        return _fallback("invalid", problem)
    revision = int(doc["revision"])
    accepted = (state or {}).get("revision")
    if accepted is not None and revision <= int(accepted):
        return _fallback("stale_revision", "revision_not_increasing")
    routes = usable_routes(doc, now=now_ts)
    if not routes:
        _READ_STATE[key] = {
            "read_at": now_ts,
            "revision": revision,
            "snapshot": None,
            "result": {
                "status": "expired",
                "snapshot": None,
                "revision": revision,
                "routes": [],
                "reason": "evidence_expired",
                "read_at": _iso(now_ts),
            },
        }
        return dict(_READ_STATE[key]["result"])
    return _remember(
        {
            "status": "ok",
            "snapshot": doc,
            "revision": revision,
            "routes": routes,
            "reason": None,
            "read_at": _iso(now_ts),
        },
        accept=doc,
    )


# ---------------------------------------------------------------- 清单报告


def _inventory_entry(route: dict) -> dict:
    tariff = route["tariff"]
    caps = route["capabilities"]
    return {
        "station_id": route["station_id"],
        "provider_id": route["provider_id"],
        "model": route["canonical_model"],
        "pool_model": route.get("pool_model") or route["canonical_model"],
        "wire": route["wire"],
        "billing_kind": route["billing_kind"],
        "control": route["control"],
        "attempt_bound": route.get("attempt_bound"),
        "classification": route["classification"],
        "exclusion_reasons": list(route["exclusion_reasons"]),
        "evidence_gaps": list(route.get("evidence_gaps") or []),
        "score": route.get("score"),
        "account_alias": route.get("account_alias"),
        "cache_domain": route.get("cache_domain"),
        "freshness": dict(route.get("freshness") or {}),
        "tariff": {
            "input": tariff["input"],
            "output": tariff["output"],
            "cache_read": tariff["cache_read"],
            "cache_write": tariff["cache_write"],
            "peak_multiplier_max": tariff["peak_multiplier_max"],
            "tier_note": tariff["tier_note"],
            "source": tariff["source"],
            "observed_at": tariff["observed_at"],
        },
        "capabilities": {
            "context_window": caps["context_window"],
            "max_output": caps["max_output"],
        },
    }


def report_from_catalog(catalog: dict, *, snapshot: dict | None = None) -> dict:
    """清单报告：覆盖每个已配置付费 provider / 订阅（即使被排除）+ 覆盖/漂移/A6API。"""
    routes = [r for r in (catalog or {}).get("routes") or [] if isinstance(r, dict)]
    inputs = (catalog or {}).get("inputs") or {}
    a6api = {k: dict(v) for k, v in ((catalog or {}).get("a6api") or {}).items()}
    for model, diag in a6api.items():
        diag["local_selectable"] = sum(
            1
            for r in routes
            if (r.get("pool_model") or r["canonical_model"]) == model
            and r["classification"] == CLASS_SELECTABLE
        )
        diag["recommended_width"] = len(diag.get("recommended") or [])
        diag["platform_width"] = (
            len(diag.get("platform_eligible") or [])
            if diag.get("platform_eligible") is not None
            else None
        )
    inventory = [_inventory_entry(route) for route in routes]
    for extra in (catalog or {}).get("inventory_only") or ():
        inventory.append(
            {
                "station_id": extra.get("station_id"),
                "provider_id": extra.get("provider_id"),
                "model": None,
                "wire": None,
                "billing_kind": extra.get("billing_kind"),
                "control": extra.get("control"),
                "classification": CLASS_OBSERVABLE,
                "exclusion_reasons": [extra.get("reason") or "no_model_entitlement_evidence"],
                "tariff": {
                    "input": None,
                    "output": None,
                    "cache_read": None,
                    "cache_write": None,
                    "peak_multiplier_max": None,
                    "tier_note": None,
                    "source": extra.get("evidence"),
                    "observed_at": None,
                },
                "capabilities": {"context_window": None, "max_output": None},
            }
        )
    inventory.sort(
        key=lambda e: (
            str(e["classification"]),
            str(e["station_id"]),
            str(e["provider_id"]),
            str(e["model"] or ""),
        )
    )
    return {
        "generated_at": (catalog or {}).get("generated_at"),
        "snapshot": snapshot,
        "counts": {name: sum(1 for r in routes if r["classification"] == name) for name in CLASSES},
        "pools": (catalog or {}).get("pools") or [],
        "inventory": inventory,
        "coverage": inputs.get("coverage") or {},
        "drift": inputs.get("drift") or [],
        "drift_archive": inputs.get("drift_archive") or [],
        "a6api": a6api,
        "notes": inputs.get("notes") or [],
    }
