#!/usr/bin/env python3
"""a6api_route_pin — A6API 智能池路由 reconcile 门面与 CLI 入口。

已按职责拆分为三个零循环依赖的同级子模块（均经显式 ``rp`` 门面调用以保持
monkeypatch 透明）：
- ``_route_pin_config``：缓存门槛、漂移/读回比对、override、desired_config、优先级与模型范围。
- ``_route_pin_targeting``：排除预算、peer 证据合并、member_targets、熔断巡检与 reconcile_plan。
- ``_route_pin_commands``：报表格式化、plan/apply/doctor 命令执行与 argparse/main 分发。

API 面（主 base https://cf.a6api.net；认证 = Bearer <A6API_CONSOLE_TOKEN> +
New-Api-User: <A6API_CONSOLE_UID>）：
  GET    /api/subscriptions?p=1&page_size=100&token_id=<id>&model_names=<m>
  GET    /api/subscriptions/{id} | POST /api/subscriptions | PUT /api/subscriptions/{id}/config
  PATCH  /api/subscriptions/{sub_id}/channels | DELETE /api/subscriptions/{sub_id}/channels/{channel_id}
  GET    /api/token/?p=1&page_size=100 | GET /api/marketplace/channels/search?...

退出码契约：0 成功 / 1 存在失败或 findings（apply/doctor） / 2 顶部参数/配置/凭据错。
"""

from __future__ import annotations

if not __package__:
    import importlib as _importlib
    import sys as _sys
    from pathlib import Path as _BootstrapPath
    _plugin_root = str(_BootstrapPath(__file__).resolve().parents[2])
    if _plugin_root not in _sys.path:
        _sys.path.insert(0, _plugin_root)
    _importlib.import_module("engine.cli")
    __package__ = "engine.cli"


import argparse
import contextlib
import copy
import os
import sys
from pathlib import Path
from typing import Any

try:
    from .. import find_repo_root as _find_repo_root
except ImportError:
    def _find_repo_root(start: str | Path | None = None) -> Path:
        cur = Path(start or __file__).resolve()
        cur = cur.parent if cur.is_file() else cur
        for cand in (cur, *cur.parents):
            if (cand / "profiles" / "components.json").is_file():
                return cand
        raise FileNotFoundError(f"未找到仓库根目录（缺少 profiles/components.json），起点: {cur}")

REPO_ROOT = _find_repo_root(__file__)
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from .. import a6api_scope, cache_hit_rate, latency_gate, pool_preview  # noqa: E402
from .._compat import env_get, resolve_billing_state_dir, resolve_cache_path, resolve_state_path  # noqa: E402
from .._host_bridge import yaml_safe_load as yaml_load  # noqa: E402
from .. import load_engine_module as _load_engine_module  # noqa: E402
from ..channel_ranker import (  # noqa: E402
    DEFAULT_CAPACITY as MEMBER_CAPACITY, DEFAULT_REPLACE_GAIN, SHORT_CONTEXT_CHANNELS,
    Workload, cache_rate, effective_cost, load_channels, number, overcharge_channels,
    prices, quantile, rank_candidates, rank_channels, select_pool, short_context_excluded,
)
from . import _route_pin_commands as _commands_mod  # noqa: E402
from . import _route_pin_config as _config_mod  # noqa: E402
from . import _route_pin_targeting as _targeting_mod  # noqa: E402

_SELF = sys.modules[__name__]
_http_mod = _load_engine_module("a6api_http")
_accounts_mod = _load_engine_module("a6api_accounts")
_score_cache_mod = _load_engine_module("a6api_score_cache")
_policy_mod = _load_engine_module("routing_policy")
_write_state_mod = _load_engine_module("a6api_write_state")
_pool_ops_mod = _load_engine_module("a6api_pool_ops")
_price_sink_mod = _load_engine_module("price_sink")
_measured_mod = _load_engine_module("a6api_measured_hits")
_migration_mod = _load_engine_module("a6api_migration")
_refresh_mod = _load_engine_module("a6api_channel_refresh")
_apply_exec_mod = _load_engine_module("a6api_apply_exec")
_gates_mod = _load_engine_module("a6api_pool_gates")
_recent_perf_mod = _load_engine_module("a6api_recent_perf")

# ---- Re-exports from orthogonal engine modules（零破坏向后兼容门面） ----
ApiError = _http_mod.ApiError
TOKEN_PAGE_SIZE = _http_mod.TOKEN_PAGE_SIZE
TOKEN_MAX_PAGES = _http_mod.TOKEN_MAX_PAGES

# 当前命令作用域的账号上下文（进程内跨 worker 线程可见；由 _account_context 维护并还原）。
_ACTIVE_ACCOUNT_ID: str | None = None
_ACTIVE_CONSOLE_TOKEN: str = ""
_ACTIVE_MODEL_TOKEN: str = ""


def _default_require_credentials() -> tuple[str, str]:
    auth = _http_mod.require_account_credentials(_ACTIVE_ACCOUNT_ID)
    return auth.token, auth.uid


_DEFAULT_REQUIRE_CREDENTIALS = _default_require_credentials
require_credentials = _DEFAULT_REQUIRE_CREDENTIALS


def resolve_account_auth(account_id: str | None = None):
    """解析控制台认证（优先遵守单测对 `rp.require_credentials` 的 monkeypatch）。"""
    if require_credentials is not _DEFAULT_REQUIRE_CREDENTIALS:
        tok, uid = require_credentials()
        return _http_mod.ConsoleAuth(
            mode="bearer", token=tok, uid=uid,
            account_id=account_id or _accounts_mod.DEFAULT_ACCOUNT_ID,
            token_name=DEFAULT_TOKEN_NAME,
        )
    return _http_mod.require_account_credentials(account_id)


def resolve_token_name(args: argparse.Namespace, auth) -> str:
    """未显式覆盖 `--token-name` 时，采用该账号自定义的 `token_name`。"""
    raw = getattr(args, "token_name", DEFAULT_TOKEN_NAME) or DEFAULT_TOKEN_NAME
    acct_token = getattr(auth, "token_name", "") or ""
    return acct_token if raw == DEFAULT_TOKEN_NAME and acct_token and acct_token != DEFAULT_TOKEN_NAME else raw


@contextlib.contextmanager
def _account_context(auth):
    """在命令执行期间绑定当前账号 id、Bearer 凭据与推理密钥指纹，结束自动还原。"""
    global _ACTIVE_ACCOUNT_ID, _ACTIVE_CONSOLE_TOKEN, _ACTIVE_MODEL_TOKEN
    prev_aid, prev_tok, prev_mtok = _ACTIVE_ACCOUNT_ID, _ACTIVE_CONSOLE_TOKEN, _ACTIVE_MODEL_TOKEN
    _ACTIVE_ACCOUNT_ID = getattr(auth, "account_id", None)
    _ACTIVE_CONSOLE_TOKEN = getattr(auth, "token", "") or "" if getattr(auth, "mode", "") == "bearer" else ""
    _ACTIVE_MODEL_TOKEN = getattr(auth, "model_token", "") or ""
    try:
        yield auth
    finally:
        _ACTIVE_ACCOUNT_ID, _ACTIVE_CONSOLE_TOKEN, _ACTIVE_MODEL_TOKEN = prev_aid, prev_tok, prev_mtok


def _effective_account_id(account_id: str | None = None) -> str | None:
    return account_id if account_id is not None else _ACTIVE_ACCOUNT_ID


ROUTE_APPLY_LOG = _write_state_mod.ROUTE_APPLY_LOG
ROUTE_WRITE_WARN_STALE_S = _write_state_mod.ROUTE_WRITE_WARN_STALE_S
ROUTE_WRITE_STATE_FILE = _write_state_mod.ROUTE_WRITE_STATE_FILE
WRITE_FREEZE_BACKOFF_S = _write_state_mod.WRITE_FREEZE_BACKOFF_S
RETRY_AFTER_DEFAULT_S = _write_state_mod.RETRY_AFTER_DEFAULT_S
_DECISION_LOG_LOCK = _write_state_mod._DECISION_LOG_LOCK
_WRITE_STATE_LOCK = _write_state_mod._WRITE_STATE_LOCK
_apply_state_dir = _write_state_mod._apply_state_dir
_write_state_path = _write_state_mod._write_state_path
_beijing_day = _write_state_mod._beijing_day
_failure_status = _write_state_mod._failure_status
_ApplyLock = _write_state_mod._ApplyLock


def load_write_state(state_dir: "Path | None" = None, account_id: str | None = None) -> dict:
    return _write_state_mod.load_write_state(
        state_dir if state_dir is not None else _apply_state_dir(), account_id=_effective_account_id(account_id),
    )


def save_write_state(doc: dict, state_dir: "Path | None" = None, account_id: str | None = None) -> None:
    _write_state_mod.save_write_state(
        doc, state_dir if state_dir is not None else _apply_state_dir(), account_id=_effective_account_id(account_id),
    )


def record_write(
    model: str, *, now: float | None = None, ok: bool = True, kind: str = "member",
    state_dir: "Path | None" = None, status: int | None = None,
    retry_after_s: float | None = None, account_id: str | None = None,
) -> None:
    _write_state_mod.record_write(
        model, now=now, ok=ok, kind=kind,
        state_dir=state_dir if state_dir is not None else _apply_state_dir(),
        status=status, retry_after_s=retry_after_s,
        account_id=_effective_account_id(account_id), sync_peer=(state_dir is None),
    )


def write_gate(
    model: str, *, now: float | None = None, emergency: bool = False,
    state_dir: "Path | None" = None, account_id: str | None = None,
) -> tuple[bool, str]:
    return _write_state_mod.write_gate(
        model, now=now, emergency=emergency,
        state_dir=state_dir if state_dir is not None else _apply_state_dir(),
        account_id=_effective_account_id(account_id), sync_peer=(state_dir is None),
    )


def _log_decision(
    model: str, decision: str, *, writes: int, note: str | None = None,
    state_dir: "Path | None" = None, gate_digest: str | None = None,
    tolerated: "list[str] | None" = None, error: "str | None" = None,
    channel_id: "int | None" = None, status: "int | None" = None,
) -> None:
    _write_state_mod._log_decision(
        model, decision, writes=writes, note=note,
        state_dir=state_dir if state_dir is not None else _apply_state_dir(),
        gate_digest=gate_digest, tolerated=tolerated, error=error, channel_id=channel_id, status=status,
    )


class _WriteLock(_write_state_mod._WriteLock):
    def __init__(self, state_dir: Path | None = None):
        super().__init__(state_dir=state_dir if state_dir is not None else _apply_state_dir())


_epoch_of = _pool_ops_mod._epoch_of
_member_ids = _pool_ops_mod._member_ids
_member_defects = _pool_ops_mod._member_defects
_schedulable_member_ids = _pool_ops_mod._schedulable_member_ids
_historical_member_ids = _pool_ops_mod._historical_member_ids
_pool_mode = _pool_ops_mod._pool_mode
_strict_gate_violation = _pool_ops_mod._strict_gate_violation
_satisfies_strict_gate = _pool_ops_mod._satisfies_strict_gate
calibrate_strict_gate = _pool_ops_mod.calibrate_strict_gate
choose_calibrated_strict_ratio = _pool_ops_mod.choose_calibrated_strict_ratio
plan_member_ops = _pool_ops_mod.plan_member_ops
member_readback_defects = _pool_ops_mod.member_readback_defects
_fresh_price_rows = _pool_ops_mod._fresh_price_rows
record_pool_prices = _price_sink_mod.record_pool_prices
sync_omp_pool_prices = _price_sink_mod.sync_omp_pool_prices

build_pin_audit_report = _migration_mod.build_pin_audit_report
_save_migration_snapshot = _migration_mod._save_migration_snapshot

_measured_hit = _measured_mod._measured_hit
_event_text = _measured_mod._event_text
_event_tokens = _measured_mod._event_tokens
_event_ts = _measured_mod._event_ts
measured_hit_evidence = _measured_mod.measured_hit_evidence
load_measured_hits = _measured_mod.load_measured_hits

# ---- 常量与单一声明表 ----
UA = "curl/8.7.1"
DEFAULT_BASE = (os.environ.get("A6API_BASE_URL") or "").strip().rstrip("/") or "https://cf.a6api.net"
DEFAULT_TOKEN_NAME = env_get("MAGPIE_DEFAULT_TOKEN_NAME", "DOTAI_DEFAULT_TOKEN_NAME") or "dotai"
MODELS_YML = REPO_ROOT / "profiles" / "omp" / "models.yml"
TRACKED_CHANNELS = REPO_ROOT / "data" / "pricing-evidence" / "a6api.channels.json"
LOCAL_CHANNELS = resolve_state_path("pricing-evidence", "a6api.channels.json")
DEFAULT_CHANNELS = LOCAL_CHANNELS
PROVIDER = "A6API"


def _read_channels_path(path: str | Path) -> Path:
    """默认本地缓存缺失时回退仓库快照；显式其它路径保持原语义。"""
    candidate = Path(path)
    if not candidate.exists() and candidate.name == DEFAULT_CHANNELS.name and candidate.parent == DEFAULT_CHANNELS.parent:
        return TRACKED_CHANNELS
    return candidate


MIN_SNAPSHOT_ROWS = 1000
SNAPSHOT_STALE_HOURS = _pool_ops_mod.SNAPSHOT_STALE_HOURS
PAGES_PER_MODEL = 2
PRICE_CAP_RATIO = 5.0
PRICE_ANCHOR_QUANTILE = 0.25
MARKET_FETCH_WORKERS = 4
DEFAULT_WORKLOAD = Workload()
MEASURED_HIT_STATION = "a6api"
MEASURED_HIT_PROTOCOL = "openai"
MEASURED_HIT_WINDOW_S = 24 * 3600
MEASURED_HIT_MIN_EVENTS = 20

CACHE_FLOOR_CANONICAL_BPS = int((_policy_mod.load_cache_floors().get("*") or {}).get("canonical_floor_bps") or 3000)
CACHE_FLOOR_ALERT_BPS = int((_policy_mod.load_cache_floors().get("*") or {}).get("alert_floor_bps") or 5000)
CACHE_FLOORS: dict[str, dict] = _policy_mod.load_cache_floors()
CACHE_FLOOR_KEYS = ("canonical_floor_bps", "override_bps", "alert_floor_bps")

DESIRED_CONFIG = {
    "token_id": None, "model_name": None, "sort_strategy": "price_asc", "auto_pool_enabled": True,
    "min_ratio": "0", "max_ratio": "0.1", "ratio_currency": "USD",
    "min_cache_hit_rate_bps": CACHE_FLOOR_CANONICAL_BPS, "fallback_enabled": True,
}
CONFIG_FIELDS = _http_mod.CONFIG_FIELDS
SCOPE_POOL_FIELDS = ("sort_strategy", "min_cache_hit_rate_bps", "max_ratio")
FINDING_POOL_FIELD = "pool_field_missing"
FINDING_MEMBER_UNKNOWN = "member_unknown"
FINDINGS_STATUS = "findings"
ACTIONABLE_OPS = ("create", "update_config", "add_member", "remove_member")

MANUAL_MODE, AUTO_MODE, UNKNOWN_MODE = "manual", "auto", "unknown"
POOL_MODES = (MANUAL_MODE, AUTO_MODE, UNKNOWN_MODE)
STRICT_POOL_GATES = _pool_ops_mod.STRICT_POOL_GATES
STRICT_SWITCH_FIELDS = ("auto_pool_enabled", "min_ratio", "max_ratio", "min_cache_hit_rate_bps")
STRICT_MEMBER_RATIO_FIELD = "realtime_ratio_usd"
STRICT_MEMBER_HIT_FIELD = "cache_hit_rate_bps"
MAX_RATIO_FLOOR = 0.0001
MAX_RATIO_CEILING = 0.5
ROUTE_FLOOR_QUANTUM_BPS = 100
ROUTE_RATIO_QUANTUM = "0.0001"
POOL_TARGET_MIN = _gates_mod.POOL_TARGET_MIN
POOL_TARGET_MAX = _gates_mod.POOL_TARGET_MAX
POOL_OUTLIER_RATIO = 0.2
POOL_MIN_SUCCESS_RATE_BPS = 9000
POOL_BAD_FAILURE_CODES = frozenset({
    "all_upstreams_failed", "upstream_unavailable_retry", "upstream_unavailable", "upstream_error",
    "upstream_invalid_response", "do_request_failed", "empty_response", "empty_stream_response",
})
LOG_HEALTH_DENY_TTL_S = 36 * 3600
POOL_COST_TIE_TOL = 0.01
MIN_SUCCESS_RATE = 9000
SUGGEST_TOPK = 4
DEFAULT_PEAK_PROFILE = resolve_cache_path("a6api-peak", "peak-profiles.json")
DEFAULT_MODEL_CONFIG_OVERRIDES: dict[str, dict] = _policy_mod.load_model_config_overrides()
MODEL_CONFIG_OVERRIDES: dict[str, dict] = copy.deepcopy(DEFAULT_MODEL_CONFIG_OVERRIDES)
GUARD_VERDICTS_PATH = resolve_cache_path("billing-guard", "verdicts.json")
DENY_STATES = ("blacklist", "hold")
SINK_STATES = ("downgrade",)
BILLING_GUARD_DIR = resolve_billing_state_dir()
CIRCUIT_OPEN_ALERT_AFTER_S = 3600
PSEUDO_MODEL_NAMES = frozenset({"auto"})
DEMAND_WINDOW_DEFAULT = 30 * 60
DEFAULT_APPLY_WORKERS = 4
MAX_APPLY_WORKERS = 8
POOL_ERROR_SIGNATURES = (
    "insufficient", "未指定供应商", "无可用渠道", "no available", "no channel",
    "invalid_key", "no upstream", "model not found", "当前分组",
    "smart_route_no_active_candidates", "没有活跃候选", "订阅池中没有可进入路由的活跃商家",
)
LAZY_TOLERANCE: dict[str, dict] = {
    "max_ratio": {"dir": "lower_is_stricter", "abs": 0.0002, "rel": 0.05, "quantum": float(ROUTE_RATIO_QUANTUM)},
    "min_ratio": {"dir": "higher_is_stricter", "abs": 0.0002, "rel": 0.05, "quantum": float(ROUTE_RATIO_QUANTUM)},
    "min_cache_hit_rate_bps": {"dir": "higher_is_stricter", "quantum": float(ROUTE_FLOOR_QUANTUM_BPS)},
}

# ---- HTTP 门面（保留 monkeypatch 入口） ----


def _request(method: str, url: str, sess: str, uid: str, body: dict | None = None, timeout: int = 45, *, console_token: str = "") -> dict:
    return _http_mod._request(method, url, console_token or sess or _ACTIVE_CONSOLE_TOKEN, uid, body=body, timeout=timeout)


def _get(url: str, sess: str, uid: str) -> dict:
    return _request("GET", url, sess, uid)


def find_token_id(base: str, sess: str, uid: str, token_name: str, *, model_token: str = "") -> int:
    return _http_mod.find_token_id(base, sess, uid, token_name, getter=_get, model_token=model_token or _ACTIVE_MODEL_TOKEN)


def fetch_subscriptions(base: str, sess: str, uid: str, token_id: int) -> list[dict]:
    return _http_mod.fetch_subscriptions(base, sess, uid, token_id, getter=_get)


def fetch_subscription(base: str, sess: str, uid: str, sub_id: int) -> dict:
    return _http_mod.fetch_subscription(base, sess, uid, sub_id, getter=_get)


# ---- _route_pin_config 兼容门面 ----
_num = _config_mod._num
_fmt_gate_value = _config_mod._fmt_gate_value
_gate_digest = _config_mod._gate_digest
member_priority_scores = _config_mod.member_priority_scores
_priority_drift = _config_mod._priority_drift

def cache_floor_row(model: str, table: "dict | None" = None) -> dict:
    return _config_mod.cache_floor_row(_SELF, model, table)
def cache_effective_floor_bps(model: str, table: "dict | None" = None) -> int:
    return _config_mod.cache_effective_floor_bps(_SELF, model, table)
def cache_alert_bps(model: str, table: "dict | None" = None) -> int:
    return _config_mod.cache_alert_bps(_SELF, model, table)
def validate_cache_floors(table: "dict | None" = None) -> None:
    return _config_mod.validate_cache_floors(_SELF, table)
def _lazy_same(field: str, want, got) -> bool:
    return _config_mod._lazy_same(_SELF, field, want, got)
def _config_drift(live: dict, desired: dict) -> list[tuple[str, object, object]]:
    return _config_mod._config_drift(_SELF, live, desired)
def _readback_same(field: str, want, got) -> bool:
    return _config_mod._readback_same(_SELF, field, want, got)
def _quantize(field: str, value: float) -> float:
    return _config_mod._quantize(_SELF, field, value)
def _readback_drift(live: dict, desired: dict) -> list[tuple[str, object, object]]:
    return _config_mod._readback_drift(_SELF, live, desired)
def _readback_tolerated(live: dict, desired: dict) -> list[str]:
    return _config_mod._readback_tolerated(_SELF, live, desired)
def _effective_pool_bounds(model: str) -> tuple[float, float]:
    return _config_mod._effective_pool_bounds(_SELF, model)
def actionable_drift(entry: dict) -> bool:
    return _config_mod.actionable_drift(_SELF, entry)
def writes_needed(entry: dict) -> bool:
    return _config_mod.writes_needed(_SELF, entry)
def validate_config_overrides(overrides: dict[str, dict] | None = None) -> None:
    return _config_mod.validate_config_overrides(_SELF, overrides)
def model_overrides(model: str) -> dict:
    return _config_mod.model_overrides(_SELF, model)
def desired_config(model: str, token_id: int, *, live_sub: dict | None = None) -> dict:
    return _config_mod.desired_config(_SELF, model, token_id, live_sub=live_sub)
def manual_desired_config(model: str, sub: dict, *, use_priorities: bool) -> dict:
    return _config_mod.manual_desired_config(_SELF, model, sub, use_priorities=use_priorities)
def load_model_ids(path: "Path | None" = None, provider: "str | None" = None) -> list[str]:
    return _config_mod.load_model_ids(_SELF, path, provider)
def scope_models() -> list[str]:
    return _config_mod.scope_models(_SELF)
def resolve_models(args: argparse.Namespace) -> list[str]:
    return _config_mod.resolve_models(_SELF, args)

# ---- _gates_mod / 池门兼容门面 ----
GATE_DERIVED_FIELDS = _gates_mod.GATE_DERIVED_FIELDS
evidence_age_s = _gates_mod.evidence_age_s
snapshot_age_hours = _gates_mod.snapshot_age_hours
_candidate_ratio = _gates_mod._candidate_ratio
_row_ratio_evidence = _gates_mod._row_ratio_evidence
ratio_evidence = _gates_mod.ratio_evidence
_ratio_ceiling = _gates_mod._ratio_ceiling
_num_or_none = _gates_mod._num_or_none
_ttft_key = _gates_mod._ttft_key
_derive_recovery_gates = _gates_mod._derive_recovery_gates
_market_effective_cost = _gates_mod._market_effective_cost
price_anchor = _gates_mod.price_anchor
_page_bound = _gates_mod._page_bound
_peak_ctx = _gates_mod._peak_ctx
_peak_worst_factor = _gates_mod._peak_worst_factor
peak_multiplier = _gates_mod.peak_multiplier
_low_success_exclusion = _gates_mod._low_success_exclusion
_gate_pass = _gates_mod._gate_pass
_fmt_denylist = _gates_mod._fmt_denylist

def _channel_deny_for(model: str) -> set[int]:
    try:
        from . import a6api_log_health as _lh
        doc = _lh.load_health(max_age_s=LOG_HEALTH_DENY_TTL_S)
        return {int(x) for x in (doc.get("deny") or {}).get(model) or ()}
    except Exception:  # noqa: BLE001
        return set()

def _row_pool_healthy(row: dict, deny: set[int] | frozenset[int] = frozenset()) -> bool:
    return _gates_mod._row_pool_healthy(row, deny)
def load_denylist(path: "str | Path | None" = None) -> dict:
    return _gates_mod.load_denylist(GUARD_VERDICTS_PATH if path is None else path)
def gates_evidence_stale(rows: list[dict], *, now: float | None = None, ttl_hours: float | None = None) -> tuple[bool, str]:
    return _gates_mod.gates_evidence_stale(rows, now=now, ttl_hours=SNAPSHOT_STALE_HOURS if ttl_hours is None else ttl_hours)
def model_evidence_notes(rows: list[dict], models: list[str], *, now: float | None = None, ttl_hours: float | None = None) -> dict[str, str]:
    return _gates_mod.model_evidence_notes(rows, models, now=now, ttl_hours=SNAPSHOT_STALE_HOURS if ttl_hours is None else ttl_hours)
def _workload(value: "Workload | None" = None) -> Workload:
    return DEFAULT_WORKLOAD if value is None else value
def ratio_ceiling_overflow(evidence, ceiling: float | None = None) -> dict | None:
    return _gates_mod.ratio_ceiling_overflow(evidence, ceiling=MAX_RATIO_CEILING if ceiling is None else ceiling)
def derive_max_ratio(evidence, *, ceiling: float | None = None, floor: float | None = None) -> str:
    return _gates_mod.derive_max_ratio(evidence, ceiling=MAX_RATIO_CEILING if ceiling is None else ceiling, floor=MAX_RATIO_FLOOR if floor is None else floor)
def derive_pool_gates(
    rows: list[dict], model: str, *, target_min: int = POOL_TARGET_MIN, target_max: int = POOL_TARGET_MAX,
    measured_hit=None, peak_ctx: dict | None = None, force_recovery: bool = False,
) -> dict | None:
    return _gates_mod.derive_pool_gates(
        rows, model, target_min=target_min, target_max=target_max, measured_hit=measured_hit,
        peak_ctx=peak_ctx, force_recovery=force_recovery,
        overrides_fn=model_overrides, bounds_fn=_effective_pool_bounds, deny_fn=_channel_deny_for,
    )

def _peak():
    from . import a6api_peak_price as peak_price
    return peak_price
def rank_pin_candidates(
    rows: list[dict], model: str, *, workload: "Workload | None" = None,
    measured_hit=None, denylist: dict | None = None, topk: int | None = None, peak_ctx: dict | None = None,
) -> dict:
    return _gates_mod.rank_pin_candidates(
        rows, model, workload=_workload(workload), measured_hit=measured_hit,
        denylist=denylist, topk=SUGGEST_TOPK if topk is None else topk, peak_ctx=peak_ctx,
    )

def _member_candidate_rows(rows: list[dict], model: str, *, denylist: dict | None = None, measured_hit=None) -> list[dict]:
    return _gates_mod._member_candidate_rows(rows, model, denylist=denylist, measured_hit=measured_hit, deny_fn=None)
def member_target(
    model: str, rows: list[dict], *, denylist: dict | None = None, measured_hit=None,
    baseline: dict | None = None, peak_ctx: dict | None = None, recent_multipliers=None,
) -> dict:
    return _gates_mod.member_target(
        model, rows, denylist=denylist, measured_hit=measured_hit, baseline=baseline,
        peak_ctx=peak_ctx, deny_fn=None, recent_multipliers=recent_multipliers,
    )

# ---- _route_pin_targeting 兼容门面 ----
_strip_denied_channels = _targeting_mod._strip_denied_channels
merge_peer_measured_hits = _targeting_mod.merge_peer_measured_hits

def _circuit_open_entries(state_dir: str | Path | None = None, *, now: float | None = None) -> list[dict]:
    return _targeting_mod._circuit_open_entries(_SELF, state_dir, now=now)
def recent_perf_evidence() -> dict:
    return _targeting_mod.recent_perf_evidence(_SELF)
def recent_multipliers_by_model(models: list[str], *, now: float | None = None, evidence: dict | None = None, peer_frame: Any = None) -> dict[str, dict[int, float]]:
    return _targeting_mod.recent_multipliers_by_model(_SELF, models, now=now, evidence=evidence, peer_frame=peer_frame)
def _verdicts_snapshot() -> dict:
    return _targeting_mod._verdicts_snapshot(_SELF)
def overcharge_denied_by_model(
    models: list[str], *, verdicts: dict | None = None, peer_frame: Any = None,
    eligible_ids_by_model: dict[str, set[int]] | None = None, excluded_by_model: dict[str, set[int]] | None = None,
) -> dict[str, set[int]]:
    return _targeting_mod.overcharge_denied_by_model(
        _SELF, models, verdicts=verdicts, peer_frame=peer_frame,
        eligible_ids_by_model=eligible_ids_by_model, excluded_by_model=excluded_by_model,
    )

def slow_denied_by_model(
    models: list[str], *, evidence: dict | None = None, peer_frame: Any = None,
    eligible_ids_by_model: dict[str, set[int]] | None = None, excluded_by_model: dict[str, set[int]] | None = None,
) -> dict[str, set[int]]:
    return _targeting_mod.slow_denied_by_model(
        _SELF, models, evidence=evidence, peer_frame=peer_frame,
        eligible_ids_by_model=eligible_ids_by_model, excluded_by_model=excluded_by_model,
    )

def resolve_peer_guarded_exclusions(
    rows: list[dict], models: list[str], *, perf_evidence: dict | None = None,
    verdicts: dict | None = None, measured_hit: Any = None, peer_frame: Any = None,
) -> tuple[dict[str, set[int]], dict[str, set[int]], dict[str, set[int]], dict[str, set[int]]]:
    return _targeting_mod.resolve_peer_guarded_exclusions(
        _SELF, rows, models, perf_evidence=perf_evidence, verdicts=verdicts, measured_hit=measured_hit, peer_frame=peer_frame,
    )

def member_targets(
    rows: list[dict], models: list[str], *, denylist: dict | None = None, measured_hit=None,
    peak_ctx: dict | None = None, use_score_cache: bool = True, cache_path: Path | None = None,
    recent_multipliers_by_model: dict[str, dict[int, float]] | None = None,
    overcharge_denied_by_model: dict[str, set[int]] | None = None,
    slow_denied_by_model: dict[str, set[int]] | None = None,
    cost_bleed_by_model: dict[str, set[int]] | None = None,
    in_pool_sched_by_model: dict[str, set[int]] | None = None,
    hard_denied_by_model: dict[str, set[int]] | None = None,
    soft_denied_by_model: dict[str, set[int]] | None = None,
    peer_frame: Any = None,
) -> dict[str, dict]:
    return _targeting_mod.member_targets(
        _SELF, rows, models, denylist=denylist, measured_hit=measured_hit, peak_ctx=peak_ctx,
        use_score_cache=use_score_cache, cache_path=cache_path,
        recent_multipliers_by_model=recent_multipliers_by_model,
        overcharge_denied_by_model=overcharge_denied_by_model,
        slow_denied_by_model=slow_denied_by_model, cost_bleed_by_model=cost_bleed_by_model,
        in_pool_sched_by_model=in_pool_sched_by_model, hard_denied_by_model=hard_denied_by_model,
        soft_denied_by_model=soft_denied_by_model, peer_frame=peer_frame,
    )

def _select_pins(
    rows: list[dict], models: list[str], *, topk: int | None = None,
    denylist: dict | None = None, measured_hit=None, peak_ctx: dict | None = None,
) -> tuple[dict[str, list[int]], dict[str, list[dict]]]:
    return _targeting_mod._select_pins(_SELF, rows, models, topk=topk, denylist=denylist, measured_hit=measured_hit, peak_ctx=peak_ctx)
def _ideal_pins(
    rows: list[dict], models: list[str], *, topk: int | None = None,
    denylist: dict | None = None, measured_hit=None, peak_ctx: dict | None = None,
) -> dict[str, list[int]]:
    return _targeting_mod._ideal_pins(_SELF, rows, models, topk=topk, denylist=denylist, measured_hit=measured_hit, peak_ctx=peak_ctx)
def reconcile_plan(
    models: list[str], subs_by_model: dict[str, list[dict]], *,
    targets_by_model: dict[str, dict] | None = None, candidates_by_model: dict[str, list[dict]] | None = None,
    gates_by_model: dict[str, dict] | None = None, calibrations_by_model: dict[str, dict] | None = None,
    stale_gates: bool = False, stale_by_model: dict[str, str] | None = None,
    snapshot_ts_by_model: dict[str, float] | None = None, quick_fix: bool = False,
    lazy_pool: bool = False, min_keep: int | None = None, allow_remove: bool | None = None,
    replace_gain: float = DEFAULT_REPLACE_GAIN,
) -> dict[str, dict]:
    return _targeting_mod.reconcile_plan(
        _SELF, models, subs_by_model, targets_by_model=targets_by_model,
        candidates_by_model=candidates_by_model, gates_by_model=gates_by_model,
        calibrations_by_model=calibrations_by_model, stale_gates=stale_gates,
        stale_by_model=stale_by_model, snapshot_ts_by_model=snapshot_ts_by_model,
        quick_fix=quick_fix, lazy_pool=lazy_pool, min_keep=min_keep,
        allow_remove=allow_remove, replace_gain=replace_gain,
    )

# ---- _route_pin_commands / 执行器兼容门面 ----
_fmt_config_override = _commands_mod._fmt_config_override
_fmt_action = _commands_mod._fmt_action
_print_measured_hits = _commands_mod._print_measured_hits
_print_scope = _commands_mod._print_scope
_fail = _commands_mod._fail

def _print_snapshot_header(rows: list[dict], path: "str | Path") -> float | None:
    return _commands_mod._print_snapshot_header(_SELF, rows, path)
def _measured_for_command(args: argparse.Namespace, models: list[str]) -> dict:
    return _commands_mod._measured_for_command(_SELF, args, models)
def scope_report(models: list[str], subs_by_model: dict[str, list[dict]], *, registry: list[str] | None = None) -> dict:
    return _commands_mod.scope_report(_SELF, models, subs_by_model, registry=registry)
def scope_findings(models: list[str], subs_by_model: dict[str, list[dict]]) -> list[dict]:
    return _commands_mod.scope_findings(_SELF, models, subs_by_model)
def snapshot_ts_by_model(rows: list[dict]) -> dict[str, float]:
    return _commands_mod.snapshot_ts_by_model(_SELF, rows)
def plan_report(
    models: list[str], subs_by_model: dict[str, list[dict]], *,
    targets_by_model: dict[str, dict] | None = None, candidates_by_model: dict[str, list[dict]] | None = None,
    gates_by_model: dict[str, dict] | None = None, calibrations_by_model: dict[str, dict] | None = None,
    stale_gates: bool = False, stale_by_model: dict[str, str] | None = None,
    snapshot_ts_by_model: dict[str, float] | None = None, quick_fix: bool = False,
    lazy_pool: bool = False, replace_gain: float = DEFAULT_REPLACE_GAIN,
) -> dict:
    return _commands_mod.plan_report(
        _SELF, models, subs_by_model, targets_by_model=targets_by_model,
        candidates_by_model=candidates_by_model, gates_by_model=gates_by_model,
        calibrations_by_model=calibrations_by_model, stale_gates=stale_gates,
        stale_by_model=stale_by_model, snapshot_ts_by_model=snapshot_ts_by_model,
        quick_fix=quick_fix, lazy_pool=lazy_pool, replace_gain=replace_gain,
    )

def evaluate_pool_inputs(
    rows: list[dict], models: list[str], *, denylist: dict | None = None,
    measured_hit=None, peak_ctx: dict | None = None, force_recovery: bool = False,
) -> tuple[dict, dict]:
    return _commands_mod.evaluate_pool_inputs(
        _SELF, rows, models, denylist=denylist, measured_hit=measured_hit, peak_ctx=peak_ctx, force_recovery=force_recovery,
    )

def _fmt_gate(gate: dict) -> str:
    return _commands_mod._fmt_gate(_SELF, gate)
def _current_peak_ctx(now_ts: float | None = None) -> dict:
    return _commands_mod._current_peak_ctx(_SELF, now_ts)
def cmd_plan(args: argparse.Namespace) -> int:
    return _commands_mod.cmd_plan(_SELF, args)
def _apply_workers(value: str) -> int:
    try:
        n = int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(f"workers 必须是整数，实际 {value!r}")
    if not 1 <= n <= MAX_APPLY_WORKERS:
        raise argparse.ArgumentTypeError(f"workers 必须在 1..{MAX_APPLY_WORKERS}，实际 {n}")
    return n

_row_epoch = _apply_exec_mod._row_epoch
_preview_gate_plan = _apply_exec_mod.preview_gate_plan

def recent_demand_models(window_s: int = DEMAND_WINDOW_DEFAULT, token_id: int | None = None) -> "set[str] | None":
    def _fetch(log_type: int, max_pages: int, *, window_hours: int):
        from . import a6api_log_health as log_health
        return log_health.fetch_logs(log_type, max_pages, window_hours=window_hours)

    return _apply_exec_mod.recent_demand_models(window_s=window_s, token_id=token_id, fetch_logs_fn=_fetch)
def _billing_adapter():
    from .. import billing_adapter as module
    return module
def apply_model(
    model: str, entry: dict, sess: str, uid: str, base: str, token_id: int, *,
    candidates: list[dict] | None = None, gates: dict | None = None, stale_gates: bool = False,
    active: bool = False, lock_writes: bool = True, live_subs: list[dict] | None = None,
) -> dict:
    return _apply_exec_mod.apply_model(_SELF, model, entry, sess, uid, base, token_id, lock_writes=lock_writes, live_subs=live_subs)
def _cmd_apply_locked(args: argparse.Namespace, *, write_lock_held: bool = False) -> int:
    return _apply_exec_mod.run_apply_locked(_SELF, args, write_lock_held=write_lock_held)

_stamp_observed_at = _refresh_mod._stamp_observed_at
dedupe_market_rows = _refresh_mod.dedupe_market_rows
_same_bytes = _refresh_mod._same_bytes

def fetch_market_channels(
    base: str, sess: str, uid: str, models: list[str], pages_per_model: int = PAGES_PER_MODEL,
    price_cap_ratio: float = PRICE_CAP_RATIO, workload: "Workload | None" = None, measured_hit=None,
) -> list[dict]:
    return _refresh_mod.fetch_market_channels(
        base, sess, uid, models, pages_per_model=pages_per_model, price_cap_ratio=price_cap_ratio,
        workload=workload, measured_hit=measured_hit, workers=MARKET_FETCH_WORKERS,
        workload_fn=_workload, fetch_one_fn=_fetch_model_rows,
    )

def _fetch_model_rows(
    base: str, sess: str, uid: str, model: str, pages_per_model: int, price_cap_ratio: float,
    measured_hit, *, workload: "Workload | None" = None,
) -> list[dict]:
    return _refresh_mod.fetch_model_rows(
        base, sess, uid, model, pages_per_model, price_cap_ratio, measured_hit,
        workload=workload, getter=_get, workload_fn=_workload,
        page_bound_fn=_page_bound, effective_cost_fn=_market_effective_cost,
    )

def cmd_refresh_channels(args: argparse.Namespace) -> int:
    return _refresh_mod.run_refresh_channels_command(args, _SELF)
def cmd_apply(args: argparse.Namespace) -> int:
    return _commands_mod.cmd_apply(_SELF, args)
def cmd_doctor(args: argparse.Namespace) -> int:
    return _commands_mod.cmd_doctor(_SELF, args)
def build_phase_minus_one_plan(
    models: list[str], subs_by_model: dict[str, list[dict]], pins: list[dict], rows: list[dict], *,
    mode_target: str = "strict-gate", strict_max_ratio: str | None = None,
    strict_min_bps: int = int(pool_preview.STRICT_GATE_MIN_BPS), use_calibrated_ratio: bool = False,
    close_fallback: bool = False, denylist: dict | None = None, measured_hit=None,
) -> dict:
    """委托 `a6api_migration.build_phase_minus_one_plan`（纯函数）。"""
    targets = member_targets(rows, models, denylist=denylist, measured_hit=measured_hit)
    return _migration_mod.build_phase_minus_one_plan(
        models, subs_by_model, pins, rows, targets_by_model=targets, mode_target=mode_target,
        strict_max_ratio=strict_max_ratio, strict_min_bps=strict_min_bps,
        use_calibrated_ratio=use_calibrated_ratio, close_fallback=close_fallback,
    )

def cmd_pins(args: argparse.Namespace) -> int:
    if require_credentials is _DEFAULT_REQUIRE_CREDENTIALS:
        auth = resolve_account_auth(getattr(args, "account", None))
        if hasattr(args, "token_name"):
            args.token_name = resolve_token_name(args, auth)
        with _account_context(auth):
            return _migration_mod.run_pins_command(args, _SELF)
    return _migration_mod.run_pins_command(args, _SELF)
def cmd_migrate(args: argparse.Namespace) -> int:
    if require_credentials is _DEFAULT_REQUIRE_CREDENTIALS:
        auth = resolve_account_auth(getattr(args, "account", None))
        if hasattr(args, "token_name"):
            args.token_name = resolve_token_name(args, auth)
        with _account_context(auth):
            return _migration_mod.run_migrate_command(args, _SELF)
    return _migration_mod.run_migrate_command(args, _SELF)
def main(argv: list[str] | None = None) -> int:
    return _commands_mod.main(_SELF, argv)

if __name__ == "__main__":
    sys.exit(main())
