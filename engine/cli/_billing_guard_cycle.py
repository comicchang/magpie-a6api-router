"""Billing guard station view and cycle runner (split from a6api_billing_guard.py)."""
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
import datetime
import fcntl
import hashlib
import json
import os
import re
import socket
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Iterator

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

from . import a6api_spend_watch as spend_watch
from . import a6api_route_pin as route_pin
from .. import billing_adapter
from .. import billing_budget
from .. import billing_guard as bg
# 池模式/成员身份的唯一真源（`pool_mode` / `manual_member_ids`）：守卫不得自带第二套
# 口径，否则「历史 removed_at 记录算不算成员」「极严门算不算手动」两处会分叉。
from .. import pool_preview
from .. import quality_signals
from .. import route_catalog as route_catalog_lib
from .._host_bridge import get_yaml_compat as _get_yaml_compat

yaml = _get_yaml_compat()
from .. import cache_hit_rate as cache_analyzer
# 渠道快照的形状/去重口径唯一真源（守卫不得自带第二套宽容度，见 load_channel_rows）。
from ..channel_ranker import DuplicateChannelRows, load_channel_rows
# 状态目录 env 覆盖顺序的唯一真源（账本/relay circuits/billing_switch/station-hub 同序）
from ..billing_events import STATE_DIR_ENV_VARS

SCHEMA_VERSION = 1
JOB_NAME = "billing-guard"
DEFAULT_BASE = spend_watch.DEFAULT_BASE

from .._compat import (
    env_get,
    kill_switch_candidates,
    resolve_billing_state_dir,
    resolve_cache_path,
    resolve_state_path,
)

STATE_DIR = resolve_billing_state_dir()
ROUTING_DIR = Path.home() / ".config" / "magpie" / "routing"
KILL_SWITCH_PATH = resolve_cache_path("billing-guard.disabled")
_DEFAULT_KILL_SWITCH_PATH = KILL_SWITCH_PATH
# 计划 §5.7：新统一开关（优先级最高：runner 退出 + 新旧电路一起旁路）。
PROTECTION_DISABLED_PATH = resolve_cache_path("billing-protection.disabled")
_DEFAULT_PROTECTION_DISABLED_PATH = PROTECTION_DISABLED_PATH
# relay（circuits.mjs / cache_breaker）与 station-hub 同款的**状态目录内**开关文件名：
# 卡片/拒绝者看 `<state>/billing-protection.disabled`，runner 必须看同一处，否则
# 「界面显示已旁路、runner 照旧动作」。
PROTECTION_DISABLED_NAME = "billing-protection.disabled"
GUARD_DISABLED_NAME = "billing-guard.disabled"
EXECUTORS_ON_PATH = resolve_cache_path("billing-guard.executors-on")
# 名单门读点（scripts/a6api_route_pin.GUARD_VERDICTS_PATH）：verdicts 的派生投影。
DENYLIST_VERDICTS_PATH = resolve_cache_path("billing-guard", "verdicts.json")
MODELS_YML = REPO_ROOT / "profiles" / "omp" / "models.yml"
TRACKED_QUOTES_PATH = REPO_ROOT / "data" / "pricing-evidence" / "a6api.channels.json"
QUOTES_PATH = resolve_state_path("pricing-evidence", "a6api.channels.json")
FALLBACK_PATH = REPO_ROOT / "profiles" / "omp" / "billing-route-fallback.json"
GENERATED_DIR = REPO_ROOT / "magpie" / "generated"
# 价目白名单（报价快照/合同锚只用这四个数字键：无价即 unknown，绝不补 0）
PRICE_FIELDS = ("input_price_micros", "output_price_micros",
                "cache_read_price_micros", "cache_write_price_micros")
# 倍率证据随市场行下发（诊断/审计面）：渠道价相对官方价的倍率，与价目同一份
# **本轮已消费**的渠道快照行。缺证据 = unknown（绝不补默认值）。
RATIO_EVIDENCE_FIELDS = ("ratio", "realtime_ratio_usd", "realtime_ratio_unavailable")
# 价目**计费语义**元数据（§2.2/§3）：非 token 计费 / 非 USD / 档位或倍率不符时
# price_evidence 必须能判 comparable=False。只留下单价数字会被默认成
# USD/per_1m_tokens/tier=None → 生产可把不适用的价目当可比并累计 price_deviation。
PRICE_META_FIELDS = ("charge_type", "pricing_currency", "pricing_unit", "tier", "multiplier")

A6API_STATION = "a6api"
RELAY_PLUGIN_MARKER = "relay-plugin/provider.mjs"  # 兼容旧路径（relay-plugin/provider.mjs）
RELAY_PLUGIN_MARKERS = (
    RELAY_PLUGIN_MARKER,
    "relay/provider.mjs",  # relay-hub 拆分后的新路径（relay-hub/relay/provider.mjs）
)
_JS_LEX_RE = re.compile(
    r"(?P<comment>/\*[\s\S]*?\*/|//[^\n]*)"
    r"|(?P<regex_bol>\A\s*/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<regex_kw>\b(?:return|throw|case|typeof|void|delete|in|of|yield|await)\s+/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<regex>(?<=[=(:,;!?\[{&|\n])\s*/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<str>\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*')"
    r"|(?P<tpl>`(?:\\.|[^`\\])*`)"
    r"|(?P<id>[A-Za-z_$][\w$]*)"
    r"|(?P<sym>[;:.,={}()*\[\]])"
)


from ._billing_guard_inputs import *  # noqa: F401,F403
from ._billing_guard_inputs import (
    _DEFAULT_KILL_SWITCH_PATH,
    _DEFAULT_PROTECTION_DISABLED_PATH,
    _JS_LEX_RE,
    _imports_relay_provider,
    _HOST,
    _iso,
    _parse_iso,
    _num,
    _same_dir,
    _backup_corrupt,
    _read_runner_state,
    _projection_failed_alert,
    _cost_rows_equal,
    _market_rows_equal,
    _routes_provider_index,
    _station_cost_index,
    _observed_ts,
    _market_key,
    _market_channel,
    _is_configured_price_row,
    _event_channel_id,
    _row_tie_key,
    _market_row_sort_key,
    _wire_index,
    _runway_alert,
)
from ._billing_guard_circuits import *  # noqa: F401,F403
from ._billing_guard_circuits import (
    _existing_pins,
    _route_pin_auth_context,
    _switch_applied_row,
    _l1_applied_row,
    _l1_identity,
    _price_reason_hints,
    _failed_event,
    _overlay_source_route,
    _overlay_target_route,
    _overlay_publication_verdict,
    _invalid_event_alert,
    _finding_detail_counts,
    _load_balance_aliases,
    _build_console_to_route_aliases,
    _load_protected_alias_stations,
    _PROTECTED_ALIAS_STATIONS,
    _CONSOLE_TO_ROUTE_ALIASES,
    _route_evidence,
    _circuit_station_decl,
    _PROTECTION_REJECTION_MARKS,
    _is_protection_rejection,
    _circuit_token,
    _block_tokens,
    _default_cache_paths,
    _degradation_value,
    _cache_degradation,
    _breaker_pairs,
    _breaker_carrier,
    _cache_python_view,
    _evidence_ref,
)



def settled_coverage(counts: dict | None) -> float | None:
    """账单覆盖率 = min(1.0, charge 行数 / 本机路由请求数)；无路由请求 → None。

    共享账号场景下 charge 行数来自账号全量（多机汇总），可能大于本机 route_requests；
    覆盖率封顶 1.0 避免误报数千百分比（原始比值另由 `settled_coverage_raw` 外显）。
    """
    row = counts or {}
    route = int(row.get("route_requests") or 0)
    charge = int(row.get("charge_rows") or 0)
    if route <= 0:
        return None
    return min(1.0, charge / route)


def settled_coverage_raw(counts: dict | None) -> float | None:
    """未封顶的 charge 行数 / 本机路由请求数（仅作跨机共享账号诊断观测）。"""
    row = counts or {}
    route = int(row.get("route_requests") or 0)
    charge = int(row.get("charge_rows") or 0)
    if route <= 0:
        return None
    return charge / route


def import_skipped_keys(snapshot: dict) -> list[str]:
    """导入快照里被白名单丢弃的源键（各站并集，供 packet 外显；不是证据面）。"""
    out: set[str] = set()
    stations = (snapshot.get("stations") if isinstance(snapshot, dict) else None) or {}
    if not isinstance(stations, dict):
        return []
    for entry in stations.values():
        if not isinstance(entry, dict):
            continue
        keys = entry.get("import_skipped_keys")
        if isinstance(keys, list):
            out.update(str(k) for k in keys if isinstance(k, str) and k)
    return sorted(out)


def _unguarded_belongs_to_station(item: object, station_ids: set[str]) -> bool:
    """判断一条 coverage.unguarded 项是否归属于指定站集合（缺站前缀的通用项保守归属全站）。"""
    if isinstance(item, dict):
        carrier = str(item.get("carrier") or item.get("station_id") or "").strip().lower()
        if not carrier:
            return True
        canon = (canonical_station_id(carrier) or "").lower()
        return carrier in station_ids or (bool(canon) and canon in station_ids)
    if isinstance(item, str):
        if "/" not in item:
            return True
        prefix = item.split("/", 1)[0].strip().lower()
        canon = (canonical_station_id(prefix) or "").lower()
        return prefix in station_ids or (bool(canon) and canon in station_ids)
    return True


def build_stations(*, events: list[dict], station_costs: dict, balance_snapshot: dict,
                   circuits: dict, cache_snapshot: dict, coverage_detail: dict,
                   coverage: dict, armed: bool, degraded: bool, now: float,
                   generated_at: str, station_providers: dict | None = None,
                   runner_degraded: bool | None = None) -> dict:
    """§6.2 卡片数据源：站级聚合（settled 只来自 charge_event、estimated 只来自路由估算）。

    两个金额口径**永不相加**：无 charge_event 的站 settled_usd=null，绝不用估算顶替实付。
    estimated_usd 只汇总「有真实 usage 且有配置锚价」的事件；无任何可估事件 → null；
    存在无可估事件（无 usage/缺锚价）时 estimated_complete=false 并计数，不谎称完整。
    账单覆盖不足（settled_coverage < SETTLED_COVERAGE_MIN）时该站 runway_h=null：
    用几百行账单推几千小时 runway 是样本放大，卡片应显示「—」并外显覆盖率。

    `provider_ids` 取回退表 `stations[sid].provider_ids`（缺声明=空数组，不猜）：station-hub
    用它把 cache-breaker 快照的 provider（carrier uid）映射到站，缺该字段时非 a6api 站的
    实时缓存态落不出来。
    """
    providers_by_station = station_providers if isinstance(station_providers, dict) else {}
    rows: dict = {}

    def _row(station_id: str) -> dict:
        return rows.setdefault(station_id, {
            "last_event_at": None, "last_event_ts": None, "observed_requests": 0,
            "settled": 0.0, "has_charge": False, "estimated": 0.0,
            "estimated_events": 0, "unknown_cost_events": 0, "evidence_ref": None,
            "charge_rows": 0,
        })

    for event in events or []:
        if not isinstance(event, dict) or event.get("source") == "price_observation":
            continue
        # station 归属：charge 用 station_id；route 无站字段 → provider（=carrier uid）兜底；
        # console 别名站名归一到路由规范站 id，避免拆成双行。
        station_id = canonical_station_id(event_station_id(event))
        if not station_id:
            continue
        row = _row(station_id)
        ts = _parse_iso(event.get("occurred_at"))
        if ts is not None and (row["last_event_ts"] is None or ts > row["last_event_ts"]):
            row["last_event_ts"] = ts
            row["last_event_at"] = event.get("occurred_at")
        if row["evidence_ref"] is None:
            row["evidence_ref"] = _evidence_ref(event)
        if event.get("source") == "route_event":
            row["observed_requests"] += 1
            est = estimate_usd(event, station_costs, station_id)
            if est is None:
                # 无 usage / 缺锚价：不计入估算，但如实计数（估算因此标 partial，不谎称完整）
                row["unknown_cost_events"] += 1
            else:
                row["estimated"] += est
                row["estimated_events"] += 1
        elif event.get("source") == "charge_event":
            usd = _num(event.get("settled_usd"))
            if usd is None:
                continue  # 失败台账行（type 5）本就无实付：不是估算缺失，也不当 0
            row["has_charge"] = True
            row["settled"] += usd
            row["charge_rows"] += 1

    for station_id in (balance_snapshot or {}):
        canon = canonical_station_id(str(station_id))
        if canon:
            _row(canon)
    for station_id in ((coverage_detail or {}).get("stations") or {}):
        canon = canonical_station_id(str(station_id))
        if canon:
            _row(canon)
    for entry in (circuits.get("entries") if isinstance(circuits, dict) else None) or []:
        if isinstance(entry, dict) and isinstance(entry.get("station_id"), str):
            canon = canonical_station_id(entry["station_id"])
            if canon:
                _row(canon)

    names = (coverage_detail or {}).get("names") or {}
    station_cov = (coverage_detail or {}).get("stations") or {}
    out: list[dict] = []
    for station_id in sorted(rows):
        row = rows[station_id]
        console_alias = BALANCE_STATION_ALIASES.get(station_id)
        # 金额保留 9 位（nano-USD）：估算值常在 1e-5 量级，round(…, 6) 会把它抹平。
        # estimated 只汇总可估事件；estimated_complete=False 明确「还有未知成本事件」，
        # 无任何可估事件时给 null（不拿 0 冒充全站费用）。
        settled = round(row["settled"], 9) if row["has_charge"] else None
        estimated = round(row["estimated"], 9) if row["estimated_events"] else None
        balance = fresh_balance(balance_snapshot, station_id, now)
        if balance is None and console_alias:
            balance = fresh_balance(balance_snapshot, console_alias, now)
        coverage_counts = {
            "route_requests": row["observed_requests"], "charge_rows": row["charge_rows"]}
        coverage_ratio = settled_coverage(coverage_counts)
        coverage_raw = settled_coverage_raw(coverage_counts)
        coverage_scope = (
            "account_vs_local"
            if (coverage_raw is not None and coverage_raw > 1.0)
            else "local"
        )
        runway_h = None
        # 账单覆盖不足 → runway 未知（不拿账单小样本放大成几千小时；卡片显「—」）
        if (balance is not None and settled and settled > 0
                and (coverage_ratio is None or coverage_ratio >= SETTLED_COVERAGE_MIN)):
            runway_h = round(balance / (settled / 24.0), 3)
        cache_state, cache_ratio = cache_state_of(cache_snapshot, station_id)
        if cache_state is None and console_alias:
            cache_state, cache_ratio = cache_state_of(cache_snapshot, console_alias)
        reasons = active_circuits(circuits, station_id=station_id, now=now)
        if console_alias:
            reasons.extend(active_circuits(circuits, station_id=console_alias, now=now))
        if cache_state in CACHE_ALERT_STATES:
            reasons.append({"scope": "station", "station_id": station_id, "provider_id": None,
                            "model": None, "reason": "cache_collapse",
                            "evidence_ref": f"cache:{station_id}"})
        cov = (station_cov.get(station_id)
               or (station_cov.get(console_alias) if console_alias else None)
               or {"protected": 0, "total": 0})
        my_ids = {station_id.lower()} | ({console_alias.lower()} if console_alias else set())
        unguarded_items = coverage.get("unguarded") or []
        station_has_unguarded = any(
            _unguarded_belongs_to_station(u, my_ids) for u in unguarded_items
        )
        global_degraded = (
            bool(runner_degraded)
            if runner_degraded is not None
            else (bool(degraded) and not bool(unguarded_items))
        )
        station_degraded = bool(
            global_degraded
            or station_has_unguarded
            or (int(cov.get("total") or 0) > int(cov.get("protected") or 0))
        )
        raw_providers = (providers_by_station.get(station_id)
                         or (providers_by_station.get(console_alias) if console_alias else None)
                         or [])
        display_name = (names.get(station_id)
                        or (names.get(console_alias) if console_alias else None)
                        or station_id)
        out.append({
            "station_id": station_id,
            "name": display_name,
            "last_event_at": row["last_event_at"],
            "observed_requests": int(row["observed_requests"]),
            "settled_usd": settled,
            "estimated_usd": estimated,
            "estimated_complete": row["unknown_cost_events"] == 0,
            "estimated_unknown_events": int(row["unknown_cost_events"]),
            "balance_usd": balance,
            "runway_h": runway_h,
            "settled_rows": int(row["charge_rows"]),
            "settled_coverage": (round(coverage_ratio, 4)
                                 if coverage_ratio is not None else None),
            "settled_coverage_raw": (round(coverage_raw, 4)
                                     if coverage_raw is not None else None),
            "settled_coverage_scope": coverage_scope,
            "cache_state": cache_state,
            "cache_ratio": cache_ratio,
            "provider_ids": [str(p) for p in raw_providers if isinstance(p, str) and p],
            "active_circuits": reasons,
            "guard_coverage": {"protected": int(cov.get("protected") or 0),
                               "total": int(cov.get("total") or 0)},
            "armed": bool(armed),
            "degraded": station_degraded,
            "evidence_ref": row["evidence_ref"] or f"stations:{station_id}",
            "generated_at": generated_at,
        })
    return {
        "schema_version": 2,
        "generated_at": generated_at,
        "armed": bool(armed),
        "degraded": bool(degraded),
        "guard_coverage": normalize_coverage(coverage),
        "stations": out,
    }



def station_identity(value, *, source: Path) -> str | None:
    """站身份归一：去空白 + 小写（magpie uid 硬约束）；空/非字符串 → None（不猜）。

    非法（带空白字符）→ ImportInvalid：站 id 是机器身份，宁失败不静默改写，
    否则同一站会以 `Relay ` / `relay` 两个键分裂，账单与余额/事件永远对不上。
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ImportInvalid(f"station_identity_invalid: {source} 站身份须为字符串")
    text = value.strip()
    if not text:
        return None
    if any(ch.isspace() for ch in text):
        raise ImportInvalid(f"station_identity_invalid: {source} 站身份含空白 {value!r}")
    return text.lower()


def _row_station(row: dict, *, source: Path) -> str | None:
    """行内站身份（station_id/station）→ 归一 id；行内多个键不一致 → ImportInvalid。"""
    found = {station_identity(row.get(key), source=source) for key in STATION_ROW_KEYS
             if key in row}
    found.discard(None)
    if len(found) > 1:
        raise ImportInvalid(f"station_identity_conflict: {source} 行内站身份不一致 {sorted(found)}")
    return found.pop() if found else None


def _strip_station_keys(row: dict) -> dict:
    """去掉已消费的站身份键（它是导入分组依据，不是账单字段，也不该计入丢弃键数）。"""
    if not any(key in row for key in STATION_ROW_KEYS):
        return row
    return {k: v for k, v in row.items() if k not in STATION_ROW_KEYS}


def _charge_rows(raw, source: Path, *, station_id: str | None = None) -> dict[str, list[dict]]:
    """导入源 → {station_id: 账单行 list}（list / {"data": [...]} / 已归一快照三种形态）。

    站身份规则（**不默认 a6api**：把别站的实付记到 A6API 会与本站账单条目重复计费）：
    · `{"stations": {sid: {rows: [...]}}}` → 逐站保留原 key（快照形态自带身份）；
    · 裸数组 / `{"data": [...]}` → 需显式 `station_id`（CLI `--import-station`）或
      **行内可验证身份**（每行 station_id/station 一致）；身份不明/冲突 → ImportInvalid。
    裸行既无显式站也无行内站 = 身份不可证，拒绝导入（exit 2，原快照不变）。
    """
    groups: dict[str, list] = {}
    if isinstance(raw, list):
        groups[""] = raw
    elif isinstance(raw, dict):
        if isinstance(raw.get("data"), list):
            groups[""] = raw["data"]
        elif isinstance(raw.get("stations"), dict):
            for key, entry in raw["stations"].items():
                if not isinstance(entry, dict):
                    raise ImportInvalid(
                        f"charge_import_invalid: {source} station {key} 非对象")
                rows = entry.get("rows")
                if rows is None:
                    continue
                if not isinstance(rows, list):
                    raise ImportInvalid(
                        f"charge_import_invalid: {source} station {key} rows 非列表")
                sid = station_identity(key, source=source)
                if sid is None:
                    raise ImportInvalid(
                        f"station_identity_invalid: {source} station 键为空")
                groups.setdefault(sid, []).extend(rows)
    if not groups:
        raise ImportInvalid(
            f"charge_import_invalid: {source} 顶层须为行数组、data 数组或快照 stations")

    explicit = station_identity(station_id, source=source)
    snapshot_sids = {sid for sid in groups if sid}
    if explicit and snapshot_sids and snapshot_sids != {explicit}:
        # 快照自带站身份时再给 --import-station 只能重复声明同一站：不一致就是身份冲突
        raise ImportInvalid(
            f"station_identity_conflict: {source} 快照站 {sorted(snapshot_sids)} "
            f"与 --import-station {explicit} 不一致")
    out: dict[str, list[dict]] = {}
    for sid, rows in groups.items():
        where = f"{source}#{sid}" if sid else f"{source}"
        for idx, row in enumerate(rows, start=1):
            if not isinstance(row, dict):
                raise ImportInvalid(f"charge_import_invalid: {where}:{idx} 非对象行")
            if not any(key in row for key in ("quota", "created_at", "model_name",
                                              "prompt_tokens")):
                raise ImportInvalid(
                    f"charge_import_invalid: {where}:{idx} 缺账单字段"
                    "（quota/created_at/model_name）")
            row_sid = _row_station(row, source=source)
            if sid and row_sid and row_sid != sid:
                raise ImportInvalid(
                    f"station_identity_conflict: {where}:{idx} 行内声明 {row_sid} "
                    f"与所在站 {sid} 不一致")
            if explicit and row_sid and row_sid != explicit:
                raise ImportInvalid(
                    f"station_identity_conflict: {where}:{idx} --import-station {explicit} "
                    f"与行内站身份 {row_sid} 不一致")
            owner = sid or row_sid or explicit
            if owner is None:
                raise ImportInvalid(
                    f"station_identity_unknown: {where}:{idx} 缺站身份"
                    "（快照形态或 --import-station / 行内 station_id）")
            out.setdefault(owner, []).append(_strip_station_keys(row))
    return out


def _whitelist_charge_rows(rows: list[dict], source: Path
                           ) -> tuple[list[dict], list[str], int]:
    """账单行 → 白名单投影（复用 a6api_status._charge_row：非白名单键丢弃并计数）。

    导入源是不可信输入面：行里可能带凭据/原始报文/随意键。投影后只剩账单身份与
    价格元数据（type 缺失的半截行按 a6api_status 契约退化为纯元数据），被丢弃的键名
    逐条计数外显（packet.import_skipped_keys），不静默吞掉。
    """
    from . import a6api_status as status

    clean_rows: list[dict] = []
    skipped: set[str] = set()
    dropped = 0
    for row in rows:
        clean = status._charge_row(row)
        if not clean:
            dropped += 1
            skipped.update(str(k) for k in row if isinstance(k, str) and k)
            continue
        for key in row:
            if isinstance(key, str) and key and key not in clean:
                skipped.add(key)
        clean_rows.append(clean)
    return clean_rows, sorted(skipped), dropped


def _snapshot_target(dest: Path, name: str) -> Path:
    """导入目标校验：文件名必须是契约快照名（写入器按名字合并，绝不另起一份快照）。"""
    dest = Path(dest)
    if dest.name != name:
        raise ImportInvalid(f"snapshot_target_invalid: {dest} 必须命名为 {name}")
    return dest


def _write_snapshot(dest: Path, name: str, stations: dict) -> dict:
    """按站合并写快照（provider_status：validate → snapshots.lock → staged 0600 → replace）。

    绝不用整文件 save_atomic：那会抹掉另一个 CLI/另一站同时写入的读数。返回写后内容。
    """
    from . import provider_status

    doc = {"schema_version": provider_status.SNAPSHOT_SCHEMA_VERSION, "stations": stations}
    dest = _snapshot_target(dest, name)
    try:
        provider_status.write_snapshot_documents({name: doc},
                                                 snapshot_dir_override=dest.parent)
    except provider_status.SnapshotInvalid as exc:
        raise ImportInvalid(f"snapshot_invalid: {dest.name}: {exc}") from exc
    written = load_json(dest, None)
    if not isinstance(written, dict):
        raise ImportInvalid(f"snapshot_unreadable: {dest} 写入后不可读")
    return written


def import_charge(src: Path, dest: Path, *, station_id: str | None = None,
                  now: float | None = None) -> dict:
    """本地账单源 → 白名单校验 → **逐站**合并原子快照（非法 raise ImportInvalid）。

    多站输入一律保留自己的站身份（不再整批写单站）；任一站投影后零有效行 →
    整次导入失败（原子：一个字都不写）。`station_id` 只作用于无身份的行（裸数组）。
    """
    from . import provider_status

    src = Path(src)
    try:
        raw = json.loads(src.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ImportInvalid(f"charge_import_unreadable: {src}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ImportInvalid(f"charge_import_invalid: {src}: {exc}") from exc
    grouped = _charge_rows(raw, src, station_id=station_id)
    stations: dict = {}
    for sid, rows in grouped.items():
        clean_rows, skipped, dropped = _whitelist_charge_rows(rows, src)
        if not clean_rows:
            raise ImportInvalid(
                f"charge_import_invalid: {src}#{sid} 白名单投影后无有效账单行（丢弃 {dropped} 行）")
        stations[sid] = {
            "imported_at": _iso(now),
            "source": f"import:{src.name}",
            "balance_usd": None,
            "rows": clean_rows,
            "import_skipped_keys": skipped,
            "import_rows_dropped": dropped,
        }
    return _write_snapshot(dest, provider_status.CHARGE_SNAPSHOT_NAME, stations)


def import_balance(src: Path, dest: Path, *, station_id: str | None = None,
                   now: float | None = None) -> dict:
    """本地余额源 → 校验 → 按站合并原子快照（数字 / {"balance_usd"|"balance"} / 快照形态）。

    标量形态没有站身份，必须显式给 `station_id`（CLI `--import-station`）：默认写 a6api
    会把别站余额记到 A6API（与账单导入同一身份红线，不猜）。
    """
    from . import provider_status

    src = Path(src)
    try:
        raw = json.loads(src.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ImportInvalid(f"balance_import_unreadable: {src}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ImportInvalid(f"balance_import_invalid: {src}: {exc}") from exc
    stations: dict = {}
    if isinstance(raw, dict) and isinstance(raw.get("stations"), dict):
        for sid, entry in raw["stations"].items():
            if not isinstance(entry, dict):
                raise ImportInvalid(f"balance_import_invalid: {src} station {sid} 非对象")
            balance = _num(entry.get("balance_usd"))
            if balance is None:
                raise ImportInvalid(f"balance_import_invalid: {src} station {sid} 余额非数值")
            name = station_identity(sid, source=src)
            if name is None:
                raise ImportInvalid(f"station_identity_invalid: {src} station 键为空")
            stations[name] = {
                "imported_at": entry.get("imported_at") or _iso(now),
                "source": entry.get("source") or f"import:{src.name}",
                "balance_usd": balance,
                "rows": [],
            }
    else:
        balance = raw if isinstance(raw, (int, float)) and not isinstance(raw, bool) else None
        if balance is None and isinstance(raw, dict):
            balance = _num(raw.get("balance_usd", raw.get("balance")))
        if balance is None:
            raise ImportInvalid(f"balance_import_invalid: {src} 缺数值余额（balance_usd）")
        name = station_identity(station_id, source=src)
        if name is None:
            raise ImportInvalid(
                f"station_identity_unknown: {src} 标量余额缺站身份（须 --import-station）")
        stations[name] = {
            "imported_at": _iso(now),
            "source": f"import:{src.name}",
            "balance_usd": float(balance),
            "rows": [],
        }
    return _write_snapshot(dest, provider_status.BALANCE_SNAPSHOT_NAME, stations)


def load_replay(path: Path) -> list[dict]:
    """回放文件（JSON 数组或 JSONL 事件包）→ 事件 list；非法 raise ImportInvalid。"""
    src = Path(path)
    try:
        text = src.read_text(encoding="utf-8")
    except OSError as exc:
        raise ImportInvalid(f"replay_unreadable: {src}: {exc}") from exc
    events: list = []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        events = parsed
    elif isinstance(parsed, dict):
        events = [parsed]
    else:
        for idx, line in enumerate(text.splitlines(), start=1):
            if not line.strip():
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError as exc:
                raise ImportInvalid(f"replay_invalid: {src}:{idx} {exc}") from exc
    out: list[dict] = []
    for idx, event in enumerate(events, start=1):
        if not isinstance(event, dict):
            raise ImportInvalid(f"replay_invalid: {src}#{idx} 非对象事件")
        if not isinstance(event.get("event_id"), str) or not event["event_id"]:
            raise ImportInvalid(f"replay_invalid: {src}#{idx} 缺 event_id")
        if not isinstance(event.get("source"), str):
            raise ImportInvalid(f"replay_invalid: {src}#{idx} 缺 source")
        out.append(event)
    return out



def _locked_packet(*, now: float, sdir: Path, policy: dict | None, lock_path: Path) -> dict:
    """锁占用出口：不读事件、不写状态、不执行动作（status=busy / exit 0）。

    **并发锁占用不是人工停用**：`disabled` 只留给 kill switch（用户显式暂停）。这里必须
    报 `busy` + `A6API-GUARD-BUSY`，否则「本轮没跑成」会被上游折叠成绿灯（2026-11-18
    用户投诉：巡检自己变成暂停/禁用状态却仍显示正常）。
    """
    detail = f"另一实例持有锁，本轮跳过（未读事件、未写状态、未执行动作）：{lock_path}"
    return packet(
        run_id=uuid.uuid4().hex[:12], started_at=_iso(now), status="busy", alerts=[],
        completeness="skipped", policy_rev=policy_revision(resolve_policy(policy)),
        armed=False, dry_run=True,
        executor_gate=f"gate: runner 锁被占用（{lock_path}，另一进程在跑；本轮跳过）",
        guard_coverage=None, degraded=False, new_events=0, actions=[], reads_view=reads(0),
        note=detail, frame=int(now) // 3600, state_dir=str(sdir),
        error_code="A6API-GUARD-BUSY", detail=detail,
    )


def _error_packet(*, now: float, sdir: Path, policy: dict | None, detail: str) -> dict:
    """启动级故障包（锁/状态目录不可用）：不写任何状态面，status=error → exit 2。"""
    return packet(
        run_id=uuid.uuid4().hex[:12], started_at=_iso(now), status="error", alerts=[],
        completeness="none", policy_rev=policy_revision(resolve_policy(policy)),
        error=str(detail)[:200], armed=False, dry_run=True,
        executor_gate=f"gate: 启动失败（{detail}）", guard_coverage=None, degraded=True,
        new_events=0, actions=[], reads_view=reads(0), frame=int(now) // 3600,
        state_dir=str(sdir),
    )


def run_cycle(*, base: str = DEFAULT_BASE, apply_changes: bool = False,
              enable_executors: bool = False, offline: bool = False,
              state_dir: Path | None = None, routing_dir: Path | None = None,
              kill_switch: Path | None = None, protection_disabled: Path | None = None,
              executors_on: Path | None = None, models_yml: Path | None = None,
              denylist_path: Path | None = None, policy: dict | None = None,
              ledger=None, applier=None, switch_fn=None, credentials_fn=None,
              charge_snapshot: Path | None = None, balance_snapshot: Path | None = None,
              circuits_path: Path | None = None, cache_snapshot: Path | None = None,
              cache_breaker_dir: Path | None = None,
              cache_summary_path: Path | None = None,
              observations_path: Path | None = None,
              routes_path: Path | None = None, plugins_path: Path | None = None,
              quotes_path: Path | None = None, fallback_path: Path | None = None,
              generated_dir: Path | None = None,
              env: str | None = None, env_fn=None, replay: list[dict] | None = None,
              current_pins=None, pins_snapshot=None, now_ts: float | None = None,
              repo_root: Path | None = None) -> dict:
    """单轮入口：先抢 `<state>/runner.lock` 并全程持有，抢不到 = 本轮不做事。

    状态目录解析见 resolve_state_dir（--state-dir > MAGPIE_BILLING_STATE_DIR >
    BILLING_GUARD_STATE_DIR > 默认）；`--replay` 未显式给目录时强制临时目录，绝不写
    生产状态。锁内顺序：消费 → 决策 → 执行 → 提交，多个调度/relay 进程不会并发写同一份
    事件与状态面。
    """
    now = float(now_ts if now_ts is not None else datetime.datetime.now().timestamp())
    try:
        sdir, isolated = resolve_run_state_dir(state_dir, replay)
    except ReplayStateDirError as exc:
        # 启动级拒绝：回放注入不得写生产证据/预算/电路面（不抢锁、不读事件、不写任何档）
        detail = str(exc)
        label = Path(state_dir) if state_dir else STATE_DIR
        return {"killed": False, "error": detail,
                "packet": _error_packet(now=now, sdir=label, policy=policy,
                                        detail=detail)}
    lock_path = sdir / RUNNER_LOCK_NAME
    with contextlib.ExitStack() as stack:
        try:
            owned = stack.enter_context(runner_lock(lock_path))
        except OSError as exc:  # 状态目录不可创建/不可写：启动级故障（exit 2，不写状态面）
            detail = f"runner 锁不可用（{lock_path}）：{type(exc).__name__}: {exc}"
            return {"killed": False, "runner_lock": str(lock_path), "error": detail,
                    "packet": _error_packet(now=now, sdir=sdir, policy=policy, detail=detail)}
        if not owned:
            return {"killed": False, "locked": True, "runner_lock": str(lock_path),
                    "packet": _locked_packet(now=now, sdir=sdir, policy=policy,
                                             lock_path=lock_path)}
        out = _run_cycle(
            base=base, apply_changes=apply_changes, enable_executors=enable_executors,
            offline=offline, state_dir=sdir, routing_dir=routing_dir,
            kill_switch=kill_switch, protection_disabled=protection_disabled,
            executors_on=executors_on, models_yml=models_yml,
            denylist_path=denylist_path, policy=policy, ledger=ledger, applier=applier,
            switch_fn=switch_fn, credentials_fn=credentials_fn,
            charge_snapshot=charge_snapshot, balance_snapshot=balance_snapshot,
            circuits_path=circuits_path, cache_snapshot=cache_snapshot,
            cache_breaker_dir=cache_breaker_dir, cache_summary_path=cache_summary_path,
            observations_path=observations_path,
            routes_path=routes_path, plugins_path=plugins_path, quotes_path=quotes_path,
            fallback_path=fallback_path, generated_dir=generated_dir, env=env,
            env_fn=env_fn, replay=replay, current_pins=current_pins,
            pins_snapshot=pins_snapshot, now_ts=now,
            repo_root=repo_root, isolated=isolated)
    out.setdefault("killed", False)
    out["runner_lock"] = str(lock_path)
    if isolated:
        out["replay_isolated"] = True
        pkt = out["packet"]
        pkt["replay_isolated"] = True
        pkt["state_dir"] = str(sdir)
        note = pkt.get("note")
        pkt["note"] = (f"{note}；" if note else "") + \
            f"replay 隔离：未显式指定状态目录，写入临时目录 {sdir}"
    return out


def _run_cycle(*, base: str = DEFAULT_BASE, apply_changes: bool = False,
               enable_executors: bool = False, offline: bool = False,
               state_dir: Path | None = None, routing_dir: Path | None = None,
               kill_switch: Path | None = None, protection_disabled: Path | None = None,
               executors_on: Path | None = None, models_yml: Path | None = None,
               denylist_path: Path | None = None, policy: dict | None = None,
               ledger=None, applier=None, switch_fn=None, credentials_fn=None,
               charge_snapshot: Path | None = None, balance_snapshot: Path | None = None,
               circuits_path: Path | None = None, cache_snapshot: Path | None = None,
               cache_breaker_dir: Path | None = None,
               cache_summary_path: Path | None = None,
               observations_path: Path | None = None,
               routes_path: Path | None = None, plugins_path: Path | None = None,
               quotes_path: Path | None = None, fallback_path: Path | None = None,
               generated_dir: Path | None = None,
               env: str | None = None, env_fn=None, replay: list[dict] | None = None,
               current_pins=None, pins_snapshot=None, now_ts: float | None = None,
               repo_root: Path | None = None, isolated: bool = False) -> dict:
    """锁内单轮：kill switch → 覆盖 → 事件账本 → plan_layers → 落盘 → 分派执行 → 卡片。

    决策面单一入口 = plan_layers（内部唯一 gate 调用）；执行面只吃 plan["actions"]，
    按 kind 分派给 execute_l1 / execute_switches，proposed/deferred/refusals 只进完成包。
    返回 {"killed": bool, "packet": <完成包>, ...内部事实}：packet 是唯一对外面。
    依赖（ledger/applier/switch_fn/credentials_fn/env_fn/current_pins）都可注入，测试零网络。
    `replay` 给定时完全绕开账本与生产执行器（只走注入依赖），且强制 offline。
    `isolated`（replay 强制临时目录）时不再把该临时目录当状态目录查总开关。
    """
    now = float(now_ts if now_ts is not None else datetime.datetime.now().timestamp())
    now_frame = int(now) // 3600
    started_at = _iso(now)
    run_id = uuid.uuid4().hex[:12]
    root = Path(repo_root) if repo_root is not None else REPO_ROOT
    sdir = Path(state_dir) if state_dir else STATE_DIR
    routing = Path(routing_dir) if routing_dir else ROUTING_DIR
    verdicts_path = sdir / "verdicts.json"
    rstate_path = sdir / "runner-state.json"
    journal = sdir / "actions.jsonl"
    stations_path = sdir / "stations.json"
    circuits_file = Path(circuits_path) if circuits_path else sdir / "circuits.json"
    observations_file = Path(observations_path) if observations_path else \
        observations_path_of(circuits_file)
    charge_snap = Path(charge_snapshot) if charge_snapshot else sdir / "charge_snapshot.json"
    balance_snap = Path(balance_snapshot) if balance_snapshot else sdir / "balance_snapshot.json"
    pol = resolve_policy(policy)
    rev = policy_revision(pol)   # 早期出口（disabled/启动级 error）只声明 guard policy 指纹
    if replay is not None:
        offline = True
    if kill_switch:
        kill_paths = [Path(kill_switch)]
    elif KILL_SWITCH_PATH != _DEFAULT_KILL_SWITCH_PATH:
        kill_paths = [Path(KILL_SWITCH_PATH)]
    else:
        kill_paths = list(kill_switch_candidates(GUARD_DISABLED_NAME))
    if protection_disabled:
        kill_paths.append(Path(protection_disabled))
    elif PROTECTION_DISABLED_PATH != _DEFAULT_PROTECTION_DISABLED_PATH:
        kill_paths.append(Path(PROTECTION_DISABLED_PATH))
    else:
        kill_paths.extend(kill_switch_candidates(PROTECTION_DISABLED_NAME))
    if not isolated:
        # relay（circuits.mjs/缓存闸）与 station-hub 读的是 `<state>/billing-protection.disabled`：
        # 只认 ~/.cache 那份会让「卡片显示已旁路、runner 照旧动作」。
        kill_paths.append(sdir / PROTECTION_DISABLED_NAME)
        kill_paths.append(sdir / GUARD_DISABLED_NAME)
    local_reads = 0
    alerts: list[dict] = []
    ctx = {"armed": False, "coverage": normalize_coverage(None), "gate": "gate: 未执行",
           "new_events": 0, "completeness": "full", "degraded": False,
           "projection": None,
           # 预算视图/观察消费摘要：失败轮也必须与成功轮同形（None=该步还没跑到）
           "route_budget": None, "circuit_observations": None,
           # 身份证据充分性（失败轮同样同形：跑到过带真值，未跑＝None）
           "identity_admission": None}

    def _error(detail: str, *, dry_run: bool = True) -> dict:
        """监控故障出口：exit2，保留已积累 alerts/证据，游标不推进（下一轮重读事件）。

        `dry_run` 只描述**当时**的远端执行闸（启动级/前置失败一律 True）；已经执行过动作
        才发现失败时（如执行后台账投影写失败）按真实闸值外显，不谎称零写面。
        """
        st, _ = _read_runner_state(rstate_path, now)  # 损坏时先留档 .corrupt-<ts>
        st.update({"last_error": str(detail)[:200], "last_error_at": _iso(now),
                   "last_error_kind": "monitor", "at": _iso(now)})
        try:
            save_atomic(rstate_path, json.dumps(st, ensure_ascii=False), mode=0o600)
        except OSError:
            pass  # 错误记账自身失败不得掩盖原始故障
        pkt = packet(
            run_id=run_id, started_at=started_at, status="error", alerts=alerts,
            completeness=ctx["completeness"], policy_rev=rev, error=str(detail)[:200],
            frame=now_frame, armed=ctx["armed"], dry_run=dry_run, executor_gate=ctx["gate"],
            guard_coverage=ctx["coverage"], degraded=True, new_events=ctx["new_events"],
            actions=[], reads_view=reads(local_reads), state_dir=str(sdir),
            # 完成包同形：失败轮也必须给出回放摘要（已跑过就带真值，未跑＝空壳）
            identity_replay=dict(ctx.get("identity_replay") or {}),
            identity_admission=dict(ctx.get("identity_admission") or {}),
            # 预算视图/观察消费摘要同样必须可审计（跑到过就带真值，未跑＝None）
            route_budget=ctx.get("route_budget"),
            circuit_observations=ctx.get("circuit_observations"),
        )
        return {"killed": False, "error": str(detail), "packet": pkt,
                "state_path": rstate_path, "verdicts_path": verdicts_path}

    # ---- 分层 policy 合成（单一真源 = 回退表 policy 块）----
    # 新鲜度/TTL/动作身份必须吃**合并**值：未合并的 guard policy 会退回模块默认。
    try:
        fallback_doc = load_fallback(fallback_path)
        merged_pol = merged_layer_policy(pol, fallback_doc)
    except (ImportError, ValueError) as exc:
        return _error(f"分层策略非法（回退表 policy 块）: {type(exc).__name__}: {exc}")
    rev = policy_revision(merged_pol)   # 此后决策/动作/完成包都用这个合并 revision

    for path in kill_paths:
        if path.exists():
            pkt = packet(
                run_id=run_id, started_at=started_at, status="disabled", alerts=[],
                completeness="skipped", policy_rev=rev, armed=False, dry_run=True,
                executor_gate="gate: kill switch（整器旁路）", guard_coverage=None,
                degraded=False, new_events=0, actions=[], reads_view=reads(0),
                note=f"kill switch 存在：{path}（整器退出 0）", frame=now_frame,
                state_dir=str(sdir),
            )
            return {"killed": True, "packet": pkt, "state_path": rstate_path}

    # ---- 覆盖：每条按量路由必须由 relay guard 承载（缺覆盖=部署失败）----
    coverage_detail: dict = {}
    # relay 承载面投影 `{站 uid: {模型: bool}}`：只来自生成物，缺证据=缺键（unknown），
    # 覆盖不可证时整个为空 —— 换路目标不得在「不知道是否走 relay」的站上自动落地。
    relay_coverage: dict = {}
    coverage_error: str | None = None
    # env 解析失败时不得把 A6API URL（`base`）当作 env 名传给 roles.yml 绑定解析
    env_name: str | None = None
    base_env: str | None = None
    try:
        env_name, base_env = current_env(env, env_fn=env_fn)
        if routes_path or plugins_path:
            routes_file = Path(routes_path) if routes_path else \
                GENERATED_DIR / base_env / "routes.json"
            plugins_file = Path(plugins_path) if plugins_path else \
                GENERATED_DIR / base_env / "plugins.json"
            projection_env = base_env if not env_name else env_base(env_name)
        else:
            routes_file, plugins_file, projection_env = resolve_projection(
                env_name, generated_dir=generated_dir)
        coverage_detail = guard_coverage(routes_file, plugins_file)
        local_reads += 2
        ctx["coverage"] = normalize_coverage(coverage_detail.get("coverage"))
        ctx["route_rows"] = coverage_detail.get("routes") or []
        # 同一份覆盖明细 → 逐 (站, 模型) 承载结论（口径见 relay_coverage_from：
        # 只有生成物里真实存在的按量路由才有键；unguarded/disabled=false；其余缺键）
        relay_coverage = relay_coverage_from(coverage_detail, fallback_doc)
        ctx["projection"] = {"env": projection_env, "base": base_env,
                             "routes": str(routes_file), "plugins": str(plugins_file)}
    except (CoverageError, RuntimeError, OSError, ValueError) as exc:
        coverage_error = str(exc)
        ctx["coverage"] = normalize_coverage(None)
    coverage = ctx["coverage"]
    # armed = 每个「仍会发请求」的按量 carrier 都被 relay guard 覆盖（§7.3）；
    # 停用站（off 插件）不属于保护面，故不影响 armed。
    ctx["armed"] = coverage_error is None and not coverage["unguarded"]
    ctx["degraded"] = coverage_error is not None
    if coverage_error is not None:
        alerts.append({
            "kind": "alert", "key": "guard_coverage_unavailable", "severity": "P0",
            "scope": "guard", "reason": "guard_coverage_unavailable",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "guard_coverage:unavailable", "requires_human_confirm": False,
            "msg": f"guard 覆盖不可证（部署失败，不得报 healthy）：{coverage_error}",
        })
    elif coverage["unguarded"]:
        names = ", ".join(f"{u.get('carrier')}/{u.get('model')}" for u in coverage["unguarded"][:6])
        alerts.append({
            "kind": "alert", "key": "guard_coverage_gap", "severity": "P0",
            "scope": "guard", "reason": "guard_coverage_gap",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "guard_coverage:unguarded", "requires_human_confirm": False,
            "msg": f"relay guard 未覆盖 {len(coverage['unguarded'])}/{coverage['total']} "
                   f"条按量路由（{names}）：这些请求绕过 429 seam，部署失败",
        })

    # ---- 状态面 ----
    verdicts, verdicts_status = load_verdicts(verdicts_path)
    local_reads += 1
    if verdicts_status == "corrupt":
        ctx["degraded"] = True
        backup = _backup_corrupt(verdicts_path, now)  # 留档损坏档，否则整档重写会抹掉证据
        alerts.append({
            "kind": "alert", "key": "verdicts_corrupt", "severity": "P1", "scope": "state",
            "reason": "verdicts_corrupt", "model": None, "channel": None, "supplier": None,
            "evidence_ref": f"state:{verdicts_path}", "requires_human_confirm": True,
            "msg": (f"verdicts 账本损坏（{verdicts_path}）：已留档 {backup or '(留档失败)'}，"
                    "本轮停止决策（空账本 + 已应用游标会把历史事件全部过滤，静默清零账目）"),
        })
        # 不能用空账本继续：applied_event_ids 仍在，事件全被过滤 → 下一轮 healthy/0 账。
        # fail-closed 退出，人工修复/删除账本后自然恢复（事件按 ID 重放，不双计）。
        return _error(f"verdicts 账本损坏（{verdicts_path}）：拒绝以空账本继续（原档已留档）")
    rstate, rstate_status = _read_runner_state(rstate_path, now)
    local_reads += 1
    if rstate_status == "corrupt":
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "runner_state_corrupt", "severity": "P1", "scope": "state",
            "reason": "runner_state_corrupt", "model": None, "channel": None, "supplier": None,
            "evidence_ref": f"state:{rstate_path}", "requires_human_confirm": False,
            "msg": (f"runner 状态损坏（{rstate_path}）：原档留档 .corrupt-<ts>，"
                    "事件应用游标从头重建（账本内事件按 ID 去重）"),
        })
        rstate = {}
    applied_ids = rstate.get("applied_event_ids")
    applied_ids = dict(applied_ids) if isinstance(applied_ids, dict) else {}
    # verdicts 内的事件幂等标记与 runner-state 取并集：崩溃窗口（verdicts 已落盘、
    # runner-state 未落盘）重跑时不重复计费/计数（P0 双计修复）。
    carried_ids = verdicts.get("applied_event_ids") if isinstance(verdicts, dict) else None
    if isinstance(carried_ids, dict):
        for eid, stamp in carried_ids.items():
            applied_ids.setdefault(str(eid), str(stamp))
    applied_ids = prune_applied(applied_ids, now)
    cursor = _num(rstate.get("events_applied_through"))

    # ---- journal 读取（已执行台账/overlay 失败面共用）----
    from .. import billing_autopilot as autopilot

    try:
        journal_rows = autopilot.read_journal(journal)
    except (OSError, ValueError, TypeError):
        journal_rows = []

    # ---- 价目/候选面（事件证据与换路目标共用；缺即 None/空，不补默认值）----
    models_doc = read_models_doc(models_yml)
    cost_by_provider, provider_models = registry_from_doc(models_doc)
    fallback = fallback_doc   # 已在策略合成阶段读过（同一份文件，不重复解析）
    models_file = Path(MODELS_YML if models_yml is None else models_yml)
    try:
        models_mtime: float | None = models_file.stat().st_mtime
    except OSError:
        models_mtime = None
    local_reads += 1
    # 合同锚/价目一律取 A6API 站（实付证据来自 A6API 账单）；卡片估算按站取各自价目
    a6_cost = (cost_by_provider or {}).get("A6API") or {}
    # §2.5 价目新鲜度：**只认行内 observed_at**（`refresh-channels` 逐行盖章）。`quote_rows`
    # 的第二项是快照级「已盖章行最晚时刻」：它不是对未盖章行的逐行断言，唯一用途是
    # contract 头部；回灌成逐行 observed_at 就会让「同一快照里一行盖章」把其余无章行洗成
    # 新鲜。未盖章行保持 unknown（价格证据落 expected_age_unknown，外显但不算过期），
    # 只有真过期才落 expected_stale（不可比）：绝不按旧价/无证据价比出价格不实指控。
    quote_list, snapshot_stamped_at = quote_rows(quotes_path)
    price_ttl = price_evidence_ttl(pol, fallback)
    contract = contract_from(a6_cost, observed_at=snapshot_stamped_at,
                             price_evidence_ttl_s=price_ttl)
    quotes = quotes_from_rows(quote_list, price_evidence_ttl_s=price_ttl)
    # 站内价目 + 已登记别名（§1.3/§1.4）：同名不同价且无路由证据消歧 → 该模型不计价；
    # 生成物 routes.json 兼作「同一 (站,模型) 只由一个 provider 块承载」的消歧真源。
    station_costs, cost_ambiguities = _station_cost_index(
        cost_by_provider, fallback, routes=ctx.get("route_rows"))
    ctx["cost_ambiguities"] = cost_ambiguities
    if cost_ambiguities:
        # 歧义 = 该模型在站内不可定价（unknown，不是 0）：外显但不阻塞保护逻辑
        names = ", ".join(sorted(cost_ambiguities)[:6])
        alerts.append({
            "kind": "alert", "key": "cost_rows_ambiguous", "severity": "P3",
            "scope": "config", "reason": "cost_rows_ambiguous",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "config:models.yml", "requires_human_confirm": False,
            "msg": (f"{len(cost_ambiguities)} 个站有同名模型多块不同价（该模型按 unknown 不计价）："
                    f"{names}"),
        })
    # §4.3 绑定真源：当前 env roles.yml 的只读绑定投影 → 动作 locator 唯一来源。
    # 读不到 = 无绑定：gate 只会发 swap_unavailable（绝不按「角色名 == 模型」猜绑定）。
    binding_env = env_name or base_env
    if binding_env:
        binding_tbl, binding_error = load_binding_roles(root, binding_env, fallback)
    else:
        binding_tbl, binding_error = {}, coverage_error or "无 setup env 记录，无法读取 roles.yml 绑定"
    local_reads += 1
    if binding_error is not None:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "binding_roles_unavailable", "severity": "P1",
            "scope": "config", "reason": "binding_roles_unavailable", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": "config:bindings", "requires_human_confirm": False,
            "msg": f"env 绑定面不可读（换路动作全部降级 swap_unavailable）：{binding_error}",
        })
    targets = build_targets(fallback, policy=merged_pol, provider_models=provider_models,
                            binding_roles_tbl=binding_tbl)
    aliases = load_aliases(fallback)  # §2.6 被动身份：只认已登记 wire 别名
    local_reads += 3

    # ---- 别名迁移回放（每 tick 一次，纯本地）----
    # 某个 wire 名补登记进回退表后，账本里的旧累计 mismatch / 旧身份隔离不会自己回滚
    # （`_recompute()` 只会继续从帧级 `served_mismatch` 相加）。这里是唯一改判入口：
    # 只在「重算等价 + 态理由以 identity 开头 + 连续第 2 次清洁回放」时解除阻断。
    # fail-soft：回放异常只记 finding，绝不跳过后面的保护逻辑（gate/动作/熔断照跑）。
    identity_replay: dict | None = None
    try:
        identity_replay = replay_identity_evidence(verdicts, aliases, now=now_frame)
    except Exception as exc:  # noqa: BLE001 — 迁移失败不得影响本轮防护
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "identity_replay_failed", "severity": "P2",
            "scope": "state", "reason": "identity_replay_failed",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "state:identity_replay", "requires_human_confirm": False,
            "msg": f"身份证据迁移回放失败（旧 mismatch/旧隔离保持原样）：{type(exc).__name__}: {exc}",
        })
    ctx["identity_replay"] = identity_replay
    if identity_replay and (int(identity_replay.get("cleared") or 0)
                            or int(identity_replay.get("migrated") or 0)):
        # 只有「别名补齐真的改判了旧结论」才发 finding：replayed 每 tick 都 >0，恒发即噪声
        alerts.append({
            "kind": "alert", "key": "identity_replayed", "severity": "P3",
            "scope": "state", "reason": "identity_replayed",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "state:identity_replay", "requires_human_confirm": False,
            "msg": (f"身份证据按新别名表重算：迁移旧累计 {identity_replay.get('migrated', 0)} 条，"
                    f"解除身份隔离 {identity_replay.get('cleared', 0)} 条，"
                    f"仍不符 {identity_replay.get('still_mismatch', 0)} 条"),
        })

    # ---- 事件：consume（入库）→ 应用游标 → apply_events（证据）----
    consumed: dict = {"new": [], "new_events": 0, "skipped": 0, "invalid": [],
                      "late_outside_window": 0, "errors": [], "files": []}
    # 重放窗 == applied_event_ids 保留窗（48h）：去重集已过期的旧事件一旦重放就会双计
    # spend（停摆 >48h 恢复的真实事故面）。更早的积压只告警，不重放。
    replay_floor = now - REPLAY_WINDOW_S
    recent: list[dict] = []
    # 本轮事件视图的起点（=「读数从哪开始」）：必须与渠道证据**选择窗**分开外显——
    # 加载窗可能因 replay 到 48h，而渠道选择窗恒为 24h（见 channel_cache_evidence.window）。
    recent_since: float | None = None
    if replay is not None:
        recent = [e for e in replay if isinstance(e, dict)]
        recent_since = replay_floor
    else:
        led = ledger
        if led is None:
            try:
                led = make_ledger(sdir, routing, charge_snapshot=charge_snap,
                                  balance_snapshot=balance_snap)
            except (ImportError, RuntimeError) as exc:
                return _error(f"事件账本不可用: {type(exc).__name__}: {exc}")
        try:
            # 时基一致（P2）：账本窗口过滤/保留期/去重时间戳都用本轮注入的 now，
            # 与 frame/决策/卡片同一时钟——否则测试注入的 now 与真实时钟混用会让
            # 「账本窗/48h 重放窗」在两套时基间漂移。
            consumed = led.consume(now=now) or consumed
        except (Exception, OSError) as exc:  # noqa: BLE001 — 账本故障=监控故障
            return _error(f"事件账本消费失败: {type(exc).__name__}: {exc}")
        since = now - EVENT_WINDOW_S
        if cursor is not None:
            since = max(min(float(cursor), now - EVENT_WINDOW_S), replay_floor)
            if float(cursor) < replay_floor:
                alerts.append({
                    "kind": "alert", "key": "events_outside_replay_window", "severity": "P2",
                    "scope": "events", "reason": "events_outside_replay_window",
                    "model": None, "channel": None, "supplier": None,
                    "evidence_ref": "events:replay_window", "requires_human_confirm": False,
                    "msg": (f"游标 {_iso(float(cursor))} 早于重放窗 {_iso(replay_floor)}"
                            f"（{int(REPLAY_WINDOW_S // 3600)}h）：更早事件不再重放"
                            "（去重集已过期，重放会双计），如需补账请人工核对旧账单"),
                })
        # 请求账本的截止时刻（不是「实际最早事件」）：反馈的是本轮读数的证据窗起点。
        recent_since = float(since)
        try:
            recent = led.recent(since) or []
        except (Exception, OSError) as exc:  # noqa: BLE001
            recent = []
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "events_recent_failed", "severity": "P1",
                "scope": "events", "reason": "events_recent_failed",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "events:recent", "requires_human_confirm": False,
                "msg": f"事件账本回读失败（本轮只应用 in-flight 事件）：{type(exc).__name__}: {exc}",
            })
    for item in consumed.get("invalid") or []:
        if isinstance(item, dict):
            alerts.append(_invalid_event_alert(item))
            ctx["degraded"] = True
    for err in consumed.get("errors") or []:
        alerts.append({
            "kind": "alert", "key": "event_source_error", "severity": "P1", "scope": "events",
            "reason": "event_source_error", "model": None, "channel": None, "supplier": None,
            "evidence_ref": "events:source", "requires_human_confirm": False,
            "msg": f"事件源异常（该源证据本轮缺省，判据按 unknown 跳过）：{err}",
        })
        ctx["degraded"] = True

    candidates = [e for e in recent if isinstance(e, dict)]
    for event in consumed.get("new") or []:
        if isinstance(event, dict):
            candidates.append(event)
    # relay 决策行 → 站级债务证据（宿主 routing 行缺站，债务闸永远收不到）。
    from .. import route_dispatch

    dispatch_rows = route_dispatch.load_dispatch_rows(now=now)
    candidates.extend(route_dispatch.debt_events(dispatch_rows))
    events = new_events(candidates, applied_ids)
    ctx["new_events"] = len(events)
    event_frames = sorted({f for f in (event_frame(e) for e in events) if f is not None})
    if events:
        try:
            apply_events(verdicts, events, now_frame, quotes=quotes, contract=contract,
                         aliases=aliases)
        except (Exception, OSError) as exc:  # noqa: BLE001
            return _error(f"事件归一失败: {type(exc).__name__}: {exc}")
        # 事件级幂等标记写进 verdicts（与账本同一次原子落盘），先于 runner-state：
        # 崩溃后重跑按 ID 跳过，不会双计 settled/请求数。
        stamp = _iso(now)
        for event in events:
            eid = event.get("event_id")
            if isinstance(eid, str) and eid:
                applied_ids[eid] = stamp
        verdicts["applied_event_ids"] = prune_applied(applied_ids, now)

    # ---- 余额 / runway / 计划面 context ----
    # 卡片/runway/计划面共用同一份事件视图（settled 覆盖率按 charge 行 / route 请求分开计）
    station_events = dedupe_events([e for e in recent if isinstance(e, dict)] or list(events))
    # ---- 身份隔离的证据充分性（只读外显；解除仍只由 replay_identity_evidence 做）----
    # 回放发生在事件消费**之前**，所以「第二个清洁帧刚好到齐」的这一轮，回放还没看到它：
    # 报告说 eligible 是正常的，下一轮回放就会解除。持续 eligible 才是真缺口（解除路径没
    # 走到），因此这条只作 P3 外显（`identity_admission_ready` 在 NON_FINDING 名单里），
    # 不把稳态翻成 findings、也不允许任何人据此直接清隔离。
    try:
        admission = identity_admission_report(verdicts, station_events, aliases)
    except Exception as exc:  # noqa: BLE001 — 证据面异常不得影响防护逻辑
        ctx["degraded"] = True
        admission = {"blocked": 0, "eligible": 0, "insufficient": 0, "routes": [],
                     "error": f"{type(exc).__name__}: {exc}"}
        alerts.append({
            "kind": "alert", "key": "identity_admission_failed", "severity": "P3",
            "scope": "state", "reason": "identity_admission_failed", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": "state:identity_admission", "requires_human_confirm": False,
            "msg": f"身份证据充分性重算失败（隔离保持原样，回放照常）：{type(exc).__name__}: {exc}",
        })
    ctx["identity_admission"] = admission
    if int(admission.get("eligible") or 0) > 0:
        ready = [r for r in admission.get("routes") or [] if r.get("eligible")]
        alerts.append({
            "kind": "alert", "key": "identity_admission_ready", "severity": "P3",
            "scope": "state", "reason": "identity_admission_ready",
            "model": (ready[0].get("model") if ready else None),
            "channel": None, "supplier": None,
            "evidence_ref": "state:identity_admission", "requires_human_confirm": False,
            "msg": (f"{admission['eligible']} 条身份隔离已具备清洁帧证据"
                    f"（{ready[0].get('clean_frame_count') if ready else '?'}/"
                    f"{ready[0].get('required_clean_frames') if ready else '?'} 帧）："
                    "下一轮别名回放应解除；若持续出现说明解除路径未走到"),
        })
    # 被动质量代理（降智观察）：只产 P2 finding，绝不产动作/电路，也不发探针。
    q_alerts, quality_state = quality_alerts(station_events, now=now,
                                             state=rstate.get("quality_findings") or {})
    alerts.extend(q_alerts)
    balance_stations = snapshot_stations(balance_snap)
    local_reads += 1
    balance_usd = fresh_balance(balance_stations, A6API_STATION, now)
    context, burn24 = build_context(verdicts, balance_usd, anchors_from(a6_cost), now_frame,
                                    station_id=A6API_STATION)
    # ---- §2.4 北京日自动路由预算账本（BudgetLedger）----
    # 结算面：charge_event 的**已结算实付**（唯一 settled 来源；估算永不冒充实付）。
    # 预留面：route_event 的有效估算（真实 usage × 该站锚价）→ `route_reservation`。
    # 只结算账单时，账单没到之前日内的大量真实请求完全不占额度（一笔 switch 预留 +
    # 后续会话照跑），10 USD 真实负载门会形同虚设。两面对账：同一请求按 request_id
    # 命中，`billing_budget` 站级取 max(settled, estimated_unbilled)，不相加。
    # 结算/预留都用**本轮事件视图**（24h 内已应用去重后的 station_events，而不是只看本轮
    # 新事件）：同一请求幂等，重放、崩溃重跑、同批二次消费都只落一条——顺带补齐上一轮
    # 中途失败的缺口。北京日归属按事件自己的 occurred_at（不是本轮 now）。
    # 账本读不到 = 监控故障（missing 视图 + P1），绝不当作「零花费」——那等于把 10 USD
    # 硬上限静默放开。
    budget_limit = _num(merged_pol.get("route_budget_limit_usd"))
    budget_warn = _num(merged_pol.get("route_warning_usd"))
    route_budget: dict = {"source": "missing", "day": billing_budget.beijing_day(now),
                          "total_usd": None, "warn": False, "exhausted": False}
    try:
        budget_ledger = billing_budget.BudgetLedger(state_dir=sdir, now=now)
        # 超过 4 MiB 时裁剪 7 天前的历史北京日行（保留近 7 天全部审计与请求足迹），防止账本无界膨胀拖慢每轮 _load。
        try:
            budget_ledger.compact_old_days(keep_days=3, min_bytes=4 << 20, max_bytes=16 << 20, now=now)
        except OSError:
            pass
        # 结算：一次 records() 预筛 + 只对新/改账行 settle（按事件北京日）。
        settlements = settle_charge_events(sdir, station_events, ledger=budget_ledger)
        # 预留：一次 reserve_many（一次 flock + 一次整档读 + 一次写）——逐条 reserve()
        # 每次整档 _load（12k 行 ≈ 40ms/条）会把 18k 事件 backlog 拖成十几分钟墙钟，
        # 直接打爆 60s 调度 tick。语义不变：按 event.occurred_at 归日、record_id 幂等、
        # 不判上限（ingest 记已发生的真实负载，超限也如实入账）。
        reservations = reserve_route_events(
            sdir, station_events, station_costs, ledger=budget_ledger,
            # 完整性只由**当前北京日**的未知付费用量决定：24h 窗里昨天的未知价事件
            # 不得让今天的预算视图永久 incomplete（价格优化被无谓降级）。
            day=billing_budget.beijing_day(now),
            # 订阅面只认生成物显式 `subscription: true`；免费面只认回退表 `free is True`
            # ——绝不从「价目缺失/为 0」反推免费（缺价是 unknown，不是免费）。
            subscription=subscription_models(ctx.get("route_rows")),
            free_stations={sid for sid, decl in ((fallback.get("stations") or {}).items())
                           if isinstance(decl, dict) and decl.get("free") is True},
            # 显式「不计入预算」站（回退表 `no_bill: true`）。
            no_bill_stations={sid for sid, decl in ((fallback.get("stations") or {}).items())
                              if isinstance(decl, dict) and decl.get("no_bill") is True},
            limit_usd=ROUTE_BUDGET_LIMIT_USD if budget_limit is None else budget_limit,
            warn_usd=ROUTE_BUDGET_WARN_USD if budget_warn is None else budget_warn)
        # 批处理的 state 与 state() 同口径且只算一次（省掉 tick 末尾第二次全量读）；缺失才回退。
        route_budget = reservations.get("state")
        if not isinstance(route_budget, dict):
            route_budget = budget_ledger.state(
                limit_usd=ROUTE_BUDGET_LIMIT_USD if budget_limit is None else budget_limit,
                warn_usd=ROUTE_BUDGET_WARN_USD if budget_warn is None else budget_warn)
        # 口径收口在 `finalize_route_budget`（唯一的 incomplete/estimated_complete 计算点）：
        # 缺价/缺身份/坏行/写面失败/旧账身份不可证 → 总额只是下界。runner 不再另算一套，
        # 否则决策面（读 estimated_complete）与执行层（reserve_if_affordable）会得出不同结论。
        finalized = finalize_route_budget(
            route_budget, reservations=reservations, settlements=settlements,
            ledger_path=sdir / billing_budget.LEDGER_NAME)
        route_budget = finalized["view"]
        alerts.extend(finalized["alerts"])
        if finalized["degraded"]:
            ctx["degraded"] = True
    except Exception as exc:  # noqa: BLE001 — 账本坏=监控故障，绝不当零花费
        ctx["degraded"] = True
        # 与成功轮同形（settlements/reservations/reconciliation 永远在场）：卡片与决策面
        # 按固定键读，缺键会退化成「没有覆盖证据」而不是「账本读不到」。
        route_budget = {"source": "missing", "day": billing_budget.beijing_day(now),
                        "total_usd": None, "warn": False, "exhausted": False,
                        "estimated_complete": False, "incomplete": True,
                        "settled_rows": 0, "settlements": {}, "reservations": {},
                        "reconciliation": {},
                        "error": f"{type(exc).__name__}: {exc}"}
        alerts.append({
            "kind": "alert", "key": "route_budget_unreadable", "severity": "P1",
            "scope": "budget", "reason": "route_budget_unreadable", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{sdir / billing_budget.LEDGER_NAME}",
            "requires_human_confirm": False,
            "msg": ("北京日路由预算账本不可用（预算视图按 missing 外显，绝不当作零花费）："
                    f"{type(exc).__name__}: {exc}"),
        })
    context["route_budget"] = route_budget
    ctx["route_budget"] = route_budget
    # 决策面要读同目录的请求选择器运行态（`route-balancer-runtime.json`）：显式注入
    # 本 tick 解析出的 state dir，`--state-dir`/测试隔离目录才不会被默认目录绕过。
    context["state_dir"] = str(sdir)
    ctx["state_dir"] = str(sdir)
    # 缺证据/坏行/写面失败/身份不可证的告警由 `finalize_route_budget` 统一产出（同一份
    # 视图 → 同一批告警）；这里只补**达线**判定（warn/exhausted 的文案要带当日读数）。
    if route_budget.get("exhausted"):
        alerts.append({
            "kind": "alert", "key": "route_budget_exhausted", "severity": "P2",
            "scope": "budget", "reason": "route_budget_exhausted", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{sdir / billing_budget.LEDGER_NAME}",
            "requires_human_confirm": False,
            "msg": (f"北京日 {route_budget.get('day')} 自动付费路由已达硬上限 "
                    f"{route_budget.get('total_usd')}/{route_budget.get('limit_usd')} USD："
                    "只允许已授权免费/订阅路由，其余换路将被结构化拒绝"),
        })
    elif route_budget.get("warn"):
        alerts.append({
            "kind": "alert", "key": "route_budget_warning", "severity": "P2",
            "scope": "budget", "reason": "route_budget_warning", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{sdir / billing_budget.LEDGER_NAME}",
            "requires_human_confirm": False,
            "msg": (f"北京日 {route_budget.get('day')} 自动付费路由已达告警线 "
                    f"{route_budget.get('total_usd')}/{route_budget.get('warn_usd')} USD："
                    "停止价格寻优，只保留故障恢复"),
        })
    # §2.4 缓存慢层输入：v5 断路快照 + Python 分析器 summary（纯本地；plan_layers 消费
    # context["cache"] 产 cache_degradation 层动作，绝不改写 v5 闩锁）
    cache_evidence = read_cache_evidence(breaker_dir=cache_breaker_dir,
                                         summary_path=cache_summary_path, now=now)
    local_reads += 1
    context["cache"] = cache_evidence
    # §4.3：换路目标由 runner 构造后注入（决策面禁 IO）；无合法目标=swap_unavailable
    context["targets"] = targets
    context["fallback"] = fallback
    # 绑定真源：动作的 role/locator 只能取自这里的该模型真实绑定（缺项=不发 switch）；
    # model_providers 让多块站的动作 provider_id 收窄到模型真正所在的块。
    context["binding_roles"] = binding_tbl
    context["model_providers"] = model_providers(binding_tbl)
    # models.yml 库存（{块名: 模型 id 集}）：电路/跨模型身份判据唯一真源——
    # 多块站按别名/末段解析块、订阅/未登记 provider 一律不产跨模型动作与电路。
    context["provider_models"] = {
        str(name): sorted(ids) for name, ids in (provider_models or {}).items()
    }
    # station uid → models.yml provider 块名投影（A3/F8：动作 provider_id 必须是块名）
    station_providers = {
        str(sid): [p.strip() for p in (decl.get("provider_ids") or [])
                   if isinstance(p, str) and p.strip()]
        for sid, decl in (fallback.get("stations") or {}).items()
        if isinstance(decl, dict)
    }
    context["station_providers"] = station_providers
    # ---- §1/§2/§4 计划面注入（缺项留空/None，绝不编造）----
    context["frame"] = now_frame              # 帧号由本 runner 定（决策面同源换算）
    context["policy_revision"] = rev          # 动作身份/去重都吃这个 revision
    # 本轮新事件数进**决策 context**（不是只写完成包）：gate 用 advance_frames 决定是否
    # 推进 pending/clean_frames 惯性——零新事件时空转绝不能凑满「连续 N 帧」。
    context["new_events"] = len(events)
    # 真实流量证据的**权威**计数（边车模式唯一判据，`billing_autopilot._traffic_evidence`）：
    # 只数本轮新事件里的 `source=route_event`。charge_event 是账单、price_observation 是
    # 价目元数据——它们都不代表「有请求流量」，计入就会让零流量的空转 tick 也重算路由/
    # 续租热 overlay（用户裁定：没有主动刷新，只有真实流量才定期检测更新）。
    # 键**恒注入**：显式 0 = 本轮确实没有流量；缺键只留給旧调用方（按未知处理）。
    context["new_route_events"] = sum(
        1 for event in events
        if isinstance(event, dict) and event.get("source") == "route_event")
    # 本轮**真有 route 流量**的模型（含已登记 wire 的 canonical 身份）：周期选优/异常槽只
    # 重算这些模型——别的模型有流量不代表这个模型该改路由，而零流量的模型连重算都不该
    # 发生（边车模式）。未登记别名不猜（原样保留，由决策面按未知处理）。
    route_models = {
        str(event.get("model")).strip()
        for event in events
        if isinstance(event, dict) and event.get("source") == "route_event"
        and isinstance(event.get("model"), str) and event.get("model").strip()
    }
    wires = _wire_index(fallback)
    route_models |= {wires[name.lower()] for name in route_models
                     if name.lower() in wires}
    context["new_route_models"] = sorted(route_models)
    # market：多源价目（①渠道快照 ②配置价族只补缺 ③relay price_observation 真实实测）。
    # 只对**实测证据**（①③）做 TTL 剔除=不拿过期实测价比价；②配置价族（models.yml 锚价
    # 与 relay `source=configured` 观察行同一族）不带整表 TTL（mtime/配置生效时刻不是观测
    # 证据），恒以 price_source=configured 带出，决策面只据此解释/提案，不自动换路；配置
    # 族也绝不替换渠道挂牌行或推进实测时间轴（详见 merged_market_rows）。
    market_ambiguities: set = set()
    # quotes_observed_at=None：文件路径只认行内章——快照级 max 不是逐行断言（见
    # quote_rows 文档），传下来就会把混合快照里的未盖章行洗成新鲜。
    context["market"] = merged_market_rows(
        quote_list, quotes_observed_at=None,
        configured=configured_price_rows(cost_by_provider, fallback,
                                         observed_at=models_mtime),
        observations=observation_price_rows(station_events),
        now=now, ttl_s=price_ttl, ambiguities=market_ambiguities)
    # 配置价歧义（同站多块同模型不同价）在 market 面是 unknown 而非「没有候选」：必须
    # 单独外显，否则价格优化会把它读成「这一路不可用」而静默跳过比较（§2.1 只提案也不是）。
    ctx["market_ambiguities"] = sorted([list(key) for key in market_ambiguities])
    already = {(str(sid), str(model))
               for sid, models in (ctx.get("cost_ambiguities") or {}).items()
               for model in (models or {})}
    extra = market_ambiguities - already
    if extra:
        pairs = ", ".join(f"{sid}/{model}" for sid, model in sorted(extra)[:6])
        alerts.append({
            "kind": "alert", "key": "market_price_ambiguous", "severity": "P3",
            "scope": "config", "reason": "market_price_ambiguous",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "config:models.yml", "requires_human_confirm": False,
            "msg": (f"{len(extra)} 个 (站, 模型) 的配置价多块不一致"
                    f"（当作 unknown 不计价、不作价格锚）：{pairs}"),
        })
    # dispatch：relay 决策行（真实派发站）——质量/恢复观察的唯一可信站位证据；
    # 与 usage 面分开，绝不把决策行当负载/花费相加。
    from .. import route_dispatch

    context["dispatch"] = dispatch_rows
    # usage：近 2h route_event（真实负载画像/命中/成功率；账单行不相加）
    context["usage"] = plan_usage_rows(station_events, now=now)
    # 渠道级**实测**命中（被动证据、纯函数、零 IO）：直接吃本轮已加载的 station_events，
    # 不重读账本、不发探针。口径单点在 `a6api_route_pin.measured_hit_evidence`：只认
    # 站内显式 `channel_id` + `usage_protocol=openai` 的账单行，每 (模型, 渠道) ≥20 条
    # 才出读数；route 日志没有渠道归属 → 永远不产生条目（绝不由 pin/served 反推渠道）。
    # 选择窗与 CLI `load_measured_hits` 同一份（`MEASURED_HIT_WINDOW_S`，24h）：runner 即便
    # 为补游标重放 48h 事件，渠道证据面也只收 `[now-24h, now]` 的行——两边的候选集合必须
    # 一致；缺时间戳/未来/过期行在 skipped 里外显（replay 的事件**应用**范围不变，只窄化
    # 本证据面）。规划面（L1 池候选）据此拿到**真实渠道**命中：缺条目 = 未知，不得按 0 或
    # 声明值编造。
    channel_hits = route_pin.measured_hit_evidence(
        station_events, now=now, window_s=route_pin.MEASURED_HIT_WINDOW_S)
    context["channel_cache_hits"] = channel_hits
    # 审计面：两个窗必须分开读。`window` = 本轮**加载/应用**的事件窗（账本保留 24h、
    # replay 48h——事件应用口径不变）；`selection_*` = 渠道证据真正的选择窗（与 CLI 同一
    # 24h 口径，过期/未来行在 skipped 里按 stale/future/no_timestamp 外显）。绝不拿应用窗
    # 冒充选择窗，也不为「对齐窗口」去重读账本（计划 §1 只读本地、零重读）。
    context["channel_cache_evidence"] = {
        "source": "station_events",
        "station": channel_hits.get("station"),
        "protocol": channel_hits.get("protocol"),
        "min_events": channel_hits.get("min_events"),
        "events": len(station_events),
        "groups": channel_hits.get("groups") or [],
        "skipped": channel_hits.get("skipped") or {},
        "window": {
            # 事件加载/应用窗：本轮实际喂给证据函数的行集（replay 面更宽，属预期）
            "since_ts": recent_since,
            "window_s": (now - recent_since) if recent_since is not None else None,
            # 渠道命中选择窗：函数内按事件自身 occurred_at 过滤（陈旧行绝不入账）
            "selection_window_s": channel_hits.get("window_s"),
            "selection_since_ts": channel_hits.get("since_ts"),
            "selection_now_ts": channel_hits.get("now_ts"),
            "cli_window_s": route_pin.MEASURED_HIT_WINDOW_S,
            "ledger_retention_s": EVENT_WINDOW_S,
            "replay_retention_s": REPLAY_WINDOW_S,
        },
    }
    context["balance"] = balance_stations     # 站级余额快照（>2h 由决策面判 stale）
    context["denylist"] = denylist_context(fallback)   # 只认策略排除，不搬观测态
    # §2.4 双算法分工：Python 分析器的 firing 分组（provider/model/state + 新鲜度）单独注入，
    # 决策面据此能识别「慢性退化但 v5 未达绝对崩塌」的路由。
    context["cache_python_incidents"] = list(
        (cache_evidence.get("python") or {}).get("incidents") or [])
    # 控制面在册成员集（current_pins 契约）：只有本轮**真有新事件**且控制面门全开时才读
    # （见下方执行闸），零新事件=证据没变=不可能出新 L1 动作，无条件每 tick 拉订阅只是
    # 给控制台加噪声。
    context["current_pins"] = {}
    context["capabilities"] = capabilities_from(fallback=fallback, doc=models_doc)
    # relay 承载面（换路前置门的唯一来源）：`{站 uid: {模型: bool}}`，只投影生成物里
    # 真实存在的按量路由；订阅/私有/未生成的模型一律缺键 = unknown（不按站铺满）。
    # 规划面按回退表把 provider 块映射到站，再按目标模型（canonical 或已注册 wire）查表：
    # `False`/缺键 都不得成为自动换路目标，只有 `True` 才是「请求确实走 429 seam」的证据。
    context["relay_coverage"] = relay_coverage
    # 订阅面站集合（生成物显式 `subscription: true`）：周期价格寻优在规划面直接终止
    # （用户裁定 2026-11-19）。与预算完整性同一判据同源（`subscription_models`），
    # 绝不从「缺价/价为 0」反推订阅——回退表里没有 free 旗标，两者是不同真源。
    context["subscription_stations"] = sorted(subscription_models(ctx.get("route_rows")))
    context["stability"] = {}                 # 可空：排序退化为 0（未知不当稳定）
    # ---- 执行闸（先算）：电路观察消费与 breaker 发布必须同一个本地门 ----
    # 两道闸分开：remote 门（模板/远端控制，offline/replay 全关）与 local 门（只发布
    # 本地 circuits.json，offline 不关——离线不等于放弃止付）。local 门必须在观察消费
    # **之前**求值：门没开时观察只能出 preview，不得写 circuits、也不得记消费标记。
    on_path = Path(executors_on or EXECUTORS_ON_PATH)
    open_, why = executors_gate(enable_executors, on_path, offline=offline,
                                replay=replay is not None)
    local_open, local_why = local_executors_gate(
        apply_changes, enable_executors, on_path, replay=replay is not None)
    # §3.6 慢层电路：只读（发布在切换腿）；损坏保留 last-good 并外显
    circuits, circuits_status = load_json_status(circuits_file)
    local_reads += 1
    if circuits_status == "corrupt":
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "circuits_unreadable", "severity": "P1", "scope": "state",
            "reason": "circuits_unreadable", "model": None, "channel": None, "supplier": None,
            "evidence_ref": f"state:{circuits_file}", "requires_human_confirm": False,
            "msg": f"circuits.json 不可读（保留 last-good，不覆盖）：{circuits_file}",
        })
    context["circuits"] = circuits if isinstance(circuits, dict) else {}
    # ---- 存量纠偏：渠道证据的 model 级电路（2026-12-03 事故）----
    if circuits_status != "corrupt":
        scope_release = release_channel_scoped_model_circuits(
            circuits_file, now=now, local_open=local_open, local_why=local_why)
        if scope_release.get("released"):
            refreshed, refreshed_status = load_json_status(circuits_file)
            if refreshed_status != "corrupt" and isinstance(refreshed, dict):
                circuits = refreshed
                context["circuits"] = circuits
        ctx["circuit_scope_correction"] = scope_release
    # ---- 资金类永久电路（expires_at=null）的新鲜余额释放闭环 ----
    # 入口见 `release_fund_circuits_on_fresh_balance`：有到期时间的条目仍走 F11 观察；
    # 这里只补「永久资金电路」的释放证据，避免误开一次 402 把整条路由锁死 8h+。
    if circuits_status != "corrupt":
        fund_release = release_fund_circuits_on_fresh_balance(
            circuits_file, balance_stations, now=now,
            local_open=local_open, local_why=local_why)
        if fund_release.get("released"):
            refreshed, refreshed_status = load_json_status(circuits_file)
            if refreshed_status != "corrupt" and isinstance(refreshed, dict):
                circuits = refreshed
                context["circuits"] = circuits
        alerts.extend(fund_release.get("findings") or [])
        ctx["circuit_fund_release"] = {
            key: value for key, value in fund_release.items() if key != "findings"}
    # ---- §4.4 电路恢复闭环：消费 relay 观察账本（released / 重新武装）----
    # 到期电路的「一次真实请求观察」结果只存在于 relay 的观察账本里；不消费它，电路会
    # 永远停在 unverified_release（整条路由 429）。这里只做证据闭环，绝不发请求/探针；
    # 任何读写异常都只转 finding，保护逻辑（gate/层序/执行腿）照常跑。
    obs_state = rstate.get("circuit_observations")
    if circuits_status != "corrupt":   # 损坏时保留 last-good，绝不覆盖
        observations = consume_circuit_observations(
            circuits_file=circuits_file, observations_file=observations_file,
            events=station_events, verdicts=verdicts,
            state=obs_state if isinstance(obs_state, dict) else {}, now=now,
            local_open=local_open, local_why=local_why, fallback=fallback)
        local_reads += 1
        alerts.extend(observations.get("findings") or [])
        if observations.get("bad_lines"):
            ctx["degraded"] = True
        if observations.get("document") is not None:
            circuits = observations["document"]          # 卡片/计划面看新状态
            context["circuits"] = circuits
        ctx["circuit_observations"] = {
            key: value for key, value in observations.items()
            if key not in ("findings", "consumed", "document")}
        obs_marks = prune_observation_marks(observations.get("consumed") or {})
    else:
        obs_marks = prune_observation_marks(
            (obs_state or {}).get("consumed")
            if isinstance(obs_state, dict) else {})

    # §3.3 L4 global 默认禁用：只认 policy 显式 allowlist（空=不全局跳闸）
    allow = pol.get("global_allow")
    if allow is None:
        allow = pol.get("global_breaker_allow")
    context["global_allow"] = (
        # `"global"` 字面量是 gate 的**启用开关**（policy 语义）；计划面的 allowlist 要的是
        # 需要新鲜余额背书的**站 uid**（拿 "global" 当站去查余额会永远 stale 而锁死闸门）。
        [str(s).strip() for s in allow
         if isinstance(s, str) and s.strip() and str(s).strip().lower() != "global"]
        if isinstance(allow, (list, tuple)) else [])
    # §3.5 切换后观察面：台账（verdicts["switches"]）+ journal 执行行 + 动作后事件桶
    context["applied_switches"] = build_applied_switches(verdicts, journal_rows)
    context["post_switch"] = derive_post_switch(journal_rows, station_events,
                                                fallback=fallback, now=now)
    # §3.3 发布面反馈：热 overlay 发布/读回失败的**精确源路由**事实，只从上面已读完的
    # journal 行推导（零重读/零请求）：规划面据此在「当日该源路由发布失败」时先做精确
    # 源电路，而不是无限重发同一失败的 overlay（不设尝试次数额度）。attempt 行、坏行、
    # 上一北京日行都不进这一面（绝不凭空触发保护）。
    overlay_publish_failures = build_overlay_publish_failures(
        journal_rows, policy=merged_pol, now=now)
    context["overlay_publish_failures"] = overlay_publish_failures
    ctx["overlay_publish_failures"] = overlay_publish_failures
    a6_counts = station_event_counts(station_events).get(A6API_STATION) or {}
    settled_cov = settled_coverage(a6_counts)
    settled_cov_raw = settled_coverage_raw(a6_counts)
    context["settled_coverage"] = settled_cov
    if settled_cov_raw is not None and settled_cov_raw > 1.0:
        context["settled_coverage_raw"] = round(settled_cov_raw, 4)
        context["settled_coverage_scope"] = "account_vs_local"
    else:
        context["settled_coverage_scope"] = "local"
    if settled_cov is not None and settled_cov < SETTLED_COVERAGE_MIN:
        # 账单覆盖不足：runway 用小样本账单会放大成几千小时 → 未知（卡片显「—」）
        context["runway_h"] = None
        context["runway_suppressed"] = "insufficient_settled_coverage"
    alerts.extend(runway_alerts(merged_pol, context))

    # ---- 执行闸（续）：dry_run 派生与外显（门值在观察消费前已算，同一份结果）----
    # 计划面需要真实在册成员集（`removed_at != 0` 不算），否则 L1 no-change 后永远规划不到
    # L2/L3；两道闸的语义见上。
    dry_run = True
    if apply_changes:
        dry_run = not open_
        if not open_:
            alerts.append({
                "kind": "alert", "key": "apply_forced_dry_run", "scope": "executors",
                "reason": "apply_forced_dry_run",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "executors:locked", "requires_human_confirm": False,
                "note": why,
            })
    else:
        why = "gate: --apply 未给（默认 dry_run）"
    ctx["gate"] = why
    pins_map: dict = {}
    creds_pair: tuple[str, str] | None = None
    creds_extra: dict[str, str] = {}
    control_reads = 0   # 真实控制面读次数（计入 reads.remote_control，不谎报 0）
    # 只有「本轮有新事件」才读控制面：零事件 ⇒ 证据没变 ⇒ 不可能出新 L1 动作，无条件
    # 每 tick 拉订阅（find_token_id + fetch_subscriptions）只是给控制台加噪声。
    if not dry_run and events:
        try:
            if credentials_fn is not None:
                sess, uid = credentials_fn()
            else:
                auth = spend_watch._resolve_auth()
                sess = auth.token
                uid = auth.uid
                if auth.token:
                    creds_extra["console_token"] = auth.token
                if getattr(auth, "model_token", ""):
                    creds_extra["model_token"] = auth.model_token
                if getattr(auth, "token_name", ""):
                    creds_extra["token_name"] = auth.token_name
            creds_pair = (sess, uid)
            if pins_snapshot is not None:
                snap = pins_snapshot
            else:
                snap = (make_pins_snapshot(base, sess, uid, **creds_extra)
                        if creds_extra else make_pins_snapshot(base, sess, uid))
                control_reads += 1   # 真实订阅拉取（控制面读，不是检测探针）
            pins_map = snap() if callable(snap) else {}
        except (Exception, SystemExit) as exc:  # AuthRequired 继承 SystemExit
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "console_credentials_missing", "severity": "P1",
                "scope": "executors", "reason": "console_credentials_missing",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "executors:credentials", "requires_human_confirm": True,
                "msg": (f"控制面凭据缺失/读取失败（计划面按 pin 未知处理，L1 腿降级 dry_run）："
                        f"{type(exc).__name__}: {exc}"),
            })
    context["current_pins"] = dict(pins_map or {}) if pins_map else {}

    # ---- 热 overlay 失败 finding → 失效目标冷却（§3.3 闭环）----
    # 发布者读回 ok 只证明文件写对了；relay 每次退源都写一行 finding，这里把它变成
    # 「该目标暂不可用」的上下文证据，避免「readback 绿、relay 持续退源」的假生效。
    # 只对**当前 revision ∧ 同 opened_at ∧ 同身份**的 active 条目成立（不误伤新条目/
    # 不降级整站）；档缺失/读不动 = stale（无冷却，绝不当作覆盖健康）。
    overlay_doc: dict | None = None
    try:
        overlay_doc = ctx.get("hot_route_doc")
        if overlay_doc is None:
            from .. import hot_route as hot_route_mod
            overlay_doc = hot_route_mod.load(state_dir=sdir).get("doc")
        overlay_state = overlay_target_findings(sdir, overlay_doc, now=now)
    except Exception as exc:  # noqa: BLE001 — 读不动只降级为 stale，不影响防护逻辑
        overlay_state = {"source": "unreadable", "stale": True, "truncated": False,
                         "bad_lines": 0, "targets": {},
                         # 与成功轮同形：分类键恒在场（缺键会被读成「没有闸门拒绝证据」）
                         "guard_blocked": _finding_detail_counts([]),
                         "peek_errors": _finding_detail_counts([]),
                         "error": f"{type(exc).__name__}: {exc}"}
    context["overlay_findings"] = overlay_state
    # 决策面（周期优化/健康续租）要的 overlay 真值就是**这里已经读到的那一份**：
    # 同一个键 `hot_route_doc` 下发实际 doc（含 revision/entries/fallback_targets），
    # 让规划面零额外 IO——绝不为「再看一眼条目」二次读盘，也不允许它另立口径。
    # 档缺失/坏档时是 None（= 已知无可用 overlay），与「没注入」区分得开。
    context["hot_route_doc"] = overlay_doc
    ctx["overlay_findings"] = overlay_state
    if overlay_state.get("bad_lines"):
        alerts.append({
            "kind": "alert", "key": "overlay_findings_corrupt", "severity": "P3",
            "scope": "overlay", "reason": "overlay_findings_corrupt", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{overlay_findings_path(sdir)}",
            "requires_human_confirm": False,
            "msg": (f"overlay 失败台账有 {overlay_state['bad_lines']} 行无法解析"
                    "（这些行不参与冷却，其余行照常判）"),
        })

    # ---- 决策面：单一入口 plan_layers（内部唯一 gate 调用；L0-L5 层序）----
    # gate 会推进 pending/clean_frames 惯性计数：本轮再跑一次等于凭空多一帧，「连续 2 帧」
    # 会在单周期被满足；两条判据（gate 与层序）并存必然漂移。故只调一次、只信这一份输出。
    try:
        plan = autopilot.plan_layers(verdicts, merged_pol, now, context,
                                    max_one_per_route=True)
    except (Exception, OSError) as exc:  # noqa: BLE001 — 决策面异常=监控故障
        return _error(f"决策面失败: {type(exc).__name__}: {exc}")
    plan = plan if isinstance(plan, dict) else {}
    plan_faces = plan_summary(plan)
    # Python 慢性退化分组在完成包的 cache 视图里保持可诊断（压成单一 state 会整路消失）
    plan_faces["cache"]["python_incidents"] = list(
        (cache_evidence.get("python") or {}).get("incidents") or [])
    # overlay finding 的分类面（**不产冷却**的那两类）：缓存闩锁/慢层电路拒绝目标时 relay
    # 写的是 `overlay_guard_blocked`，peek 抛异常写 `overlay_guard_peek_error`——它们只作为
    # 审计/诊断证据进完成包，绝不进入 `overlay_findings.targets`（计划 §4.3）。
    plan_faces["cache"]["overlay_guard_blocked"] = dict(
        overlay_state.get("guard_blocked") or {})
    plan_faces["cache"]["overlay_peek_errors"] = dict(
        overlay_state.get("peek_errors") or {})
    alerts.extend(plan_alerts(plan))

    # ---- 落盘（真源 → 名单门投影 → runner 游标）----
    verdicts_text = bg.to_json(verdicts)
    # 名单门投影是 route_pin 的生产读点（~/.cache/magpie/...）：回放不得改写它
    mirror = None if (replay is not None and denylist_path is None) else \
        (Path(denylist_path) if denylist_path else DENYLIST_VERDICTS_PATH)
    try:
        mirror_err = write_verdicts(verdicts_text, verdicts_path, mirror)
    except OSError as exc:
        return _error(f"verdicts 落盘失败: {type(exc).__name__}: {exc}")
    if mirror_err is not None:
        # §7.3：投影/持久写失败 → exit 2、**不执行新写面**、不推进 offset。投影写不进去
        # 说明名单门读点已与账本脱钩（a6api_route_pin 会按旧名单放行），此时继续执行
        # L1/切换只会在「保护面已失明」的状态下改配置。
        alerts.append(_projection_failed_alert(mirror, mirror_err))
        return _error(
            f"名单门投影写失败（不执行新写面、游标不推进）：{mirror}: {mirror_err}")

    # 分派（只执行 plan["actions"]）：rebuild_pool/disable_channel → L1 腿；
    # station_swap(hot_route)/breaker → 校验后交切换腿；proposed/deferred/refusals 只进包。
    plan_actions = [a for a in (plan.get("actions") or []) if isinstance(a, dict)]
    l1_kinds = tuple(getattr(autopilot, "L1_KINDS", ("rebuild_pool", "disable_channel")))
    switch_kinds = tuple(getattr(autopilot, "SWITCH_KINDS", SWITCH_KINDS))
    l1_actions = [a for a in plan_actions if a.get("kind") in l1_kinds]
    candidates_actions = [a for a in plan_actions if a.get("kind") in switch_kinds]

    applier_fn = applier
    # 池模式闸的让出事件（manual/unknown → 守卫 L1 零写）；由 `pool_hold_alerts` 转成
    # 告警行（manual 非 finding 汇总 / unknown P1 finding），见下方 L1 分派。
    pool_hold_events: list = []
    # 凭据在计划面已取得（供 pins 快照）；只有本轮真有 L1 动作才建 applier。
    if not dry_run and applier_fn is None and l1_actions and creds_pair is not None:
        try:
            # 写面只由成员调整逻辑单写（manual 池）；auto 遗留订阅仍走既有 CLI 同源收敛，
            # `max_ratio` 由本轮候选倍率证据派生（注入**本轮已消费**的市场行，不二次读盘）。
            stale_gates, _evidence_note = route_pin.gates_evidence_stale(quote_list)
            applier_fn = make_applier(base, *creds_pair,
                                      market_evidence=list(context.get("market") or []),
                                      snapshot_rows=quote_list,
                                      stale_gates=stale_gates,
                                      pool_hold_events=pool_hold_events,
                                      **creds_extra)
        except (Exception, SystemExit) as exc:  # noqa: BLE001
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "console_applier_unavailable", "severity": "P1",
                "scope": "executors", "reason": "console_applier_unavailable",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "executors:applier", "requires_human_confirm": True,
                "msg": f"控制面执行器不可用（L1 腿降级为 dry_run）：{type(exc).__name__}: {exc}",
            })
    # L1 幂等判定：必须读真实当前在册成员集，否则 execute_l1 只能出 dry_run 行、每轮重复记账。
    # 生产读用同一控制面凭据（单轮一次订阅拉取，计入 reads.remote_control）；dry_run 零网络
    # → 不建读取器；本轮没有 L1 动作也不建（不白读控制台）。读取器是惰性闭包：构造不触网，
    # 只有 execute_l1 真正调用它时才计一次控制面读。
    pins_reader = current_pins
    pins_read_used: list = []   # 非空＝execute_l1 真的调用过读取器（一次订阅拉取）
    if pins_reader is None and creds_pair is not None and l1_actions:
        base_reader = (make_current_pins(base, *creds_pair, **creds_extra)
                       if creds_extra else make_current_pins(base, *creds_pair))

        def _counted_reader(model):
            """首次真正读订阅时记一次控制面读（构造读取器本身不触网）。"""
            if not pins_read_used:
                pins_read_used.append(model)
            return base_reader(model)

        pins_reader = _counted_reader
    try:
        # 无 applier（缺凭据/未注入）→ L1 只能 dry_run：绝不把 None 当执行器调用。
        l1_dry = dry_run or applier_fn is None
        # verdicts 交给腿：L1 成功动作由 billing_guard.record_switch_applied 单写者记台账
        # （缺它则 L1 永不进 verdicts["switches"]，观察面失明）。
        l1_rows = autopilot.execute_l1(l1_actions, applier_fn, journal,
                                       dry_run=l1_dry, current_pins=pins_reader, now=now,
                                       verdicts=verdicts)
        # 池模式闸的让出事件：`unknown` → fail-closed 零写必须外显（P1 finding → findings
        # 状态 + degraded）；`manual`（含极严门）是计划期望的稳态 → 只外显成 P3
        # 非 finding 汇总行（不改 status、不标 degraded），见 `pool_hold_alerts`。
        hold_alerts = pool_hold_alerts(pool_hold_events)
        if hold_alerts:
            alerts.extend(hold_alerts)
            if any(a.get("key") == POOL_MODE_UNKNOWN_HOLD for a in hold_alerts):
                ctx["degraded"] = True
    except (Exception, OSError) as exc:  # noqa: BLE001
        return _error(f"L1 执行面失败: {type(exc).__name__}: {exc}")

    # L2/L3/L4：先校验动作（runner/执行器共用 validate_action），再交切换腿。
    switch_actions: list[dict] = []
    for action in candidates_actions:
        try:
            checked = validate_action(action, rev)
        except Exception as exc:  # noqa: BLE001 — ActionInvalid=显式失败，不猜值
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "action_invalid", "severity": "P1", "scope": "actions",
                "reason": "action_invalid", "model": action.get("model"),
                "channel": action.get("channel"), "supplier": action.get("supplier"),
                "evidence_ref": "actions:invalid", "requires_human_confirm": True,
                "msg": f"动作非法（不执行）：{type(exc).__name__}: {exc}",
            })
            continue
        switch_actions.append(checked if isinstance(checked, dict) else action)

    switch_rows: list[dict] = []
    if switch_actions:
        # breaker 只原子写本地 circuits.json（无模板写/无 setup/无网络）：走 local 门；
        # 其它 kind 是远端控制/模板写：走 remote 门。两门结果相同时合并成一批（保持单批
        # 去重与审计形态），不同时（如 --offline 且 local 门全开）分两批各按自己的闸。
        breaker_batch = [a for a in switch_actions if a.get("kind") == BREAKER_KIND]
        remote_batch = [a for a in switch_actions if a.get("kind") != BREAKER_KIND]
        breaker_dry = not local_open
        if breaker_dry == dry_run:
            batches = [(switch_actions, dry_run)]
        else:
            batches = []
            if remote_batch:
                batches.append((remote_batch, dry_run))
            if breaker_batch:
                batches.append((breaker_batch, breaker_dry))
        for batch, batch_dry in batches:
            fn = switch_fn
            try:
                if fn is None and not batch_dry:
                    fn = make_switch_fn(sdir)
                # verdicts 交给腿：apply+读回通过由 billing_guard.record_switch_applied 单写者
                # 记账（runner 不二次记，避免两条台账写路径），缺依赖只外显 switches_not_recorded。
                switch_rows.extend(execute_switches(
                    batch, fn, journal, dry_run=batch_dry, now=now,
                    verdicts=verdicts, policy=merged_pol))
            except (Exception, SystemExit) as exc:  # noqa: BLE001
                return _error(f"切换腿失败: {type(exc).__name__}: {exc}")

    # 真实 apply 且读回通过者即执行台账（腿内已写 verdicts["switches"]）；这里只回写落盘。
    # L1 也走同一份台账（execute_l1 收到 verdicts 后由 record_switch_applied 单写），
    # 所以 L1 真的 apply 过也要回写——否则那次台账写入随进程消失，下一轮重复同一动作。
    # 热 overlay（route_overlay_applied）与冷切换同账：它改的是本地 hot-route.json，
    # 但同样是已生效的真实切换，必须进 recorded（否则冷却/观察面失明）。
    applied_names = switch_applied_actions()
    recorded = [row for row in switch_rows
                if isinstance(row, dict) and row.get("action") in applied_names
                and row.get("ok") and row.get("readback_ok") is not False]
    l1_recorded = [row for row in l1_rows
                   if isinstance(row, dict) and _l1_applied_row(row)]
    if recorded or l1_recorded:
        try:
            mirror_err = write_verdicts(bg.to_json(verdicts), verdicts_path, mirror)
        except OSError as exc:
            return _error(f"执行台账落盘失败: {type(exc).__name__}: {exc}")
        if mirror_err is not None:
            # 已经执行过（改配置/发电路）才发现投影写不进去：同样 fail-closed exit 2，
            # 且不提交 runner 游标（下一轮按 event_id 重放不双计，verdicts 内 applied ids 兜住）。
            alerts.append(_projection_failed_alert(mirror, mirror_err))
            return _error(
                f"执行后台账投影写失败（游标不推进）：{mirror}: {mirror_err}",
                dry_run=dry_run)
    # 「改了配置但没记进执行台账」= 冷却/升级判据会失明（下一轮还会重复同一动作），
    # 必须在完成包里外显并降级；绝不静默当成正常 apply。
    not_recorded = [row for row in list(switch_rows) + list(l1_rows)
                    if isinstance(row, dict) and row.get("switches_not_recorded")]
    if not_recorded:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "switches_not_recorded", "severity": "P1",
            "scope": "state", "reason": "switches_not_recorded",
            "model": not_recorded[0].get("model"), "channel": None, "supplier": None,
            "evidence_ref": "state:switches", "requires_human_confirm": True,
            "msg": (f"{len(not_recorded)} 条切换已 apply 但未写入执行台账"
                    f"（{not_recorded[0].get('switches_not_recorded')}）："
                    "双桶升级判据缺证据，下一轮可能重复同一动作"),
        })

    # 失败 switch 必须外显（P1 + degraded）：执行腿返回 ok=false 却只躺在 packet.switches
    # 里，等于「动作没生效」被静默吞掉——下一轮照旧付费/照旧同路由。
    failed_switches = [row for row in switch_rows
                       if isinstance(row, dict) and row.get("ok") is False
                       and row.get("action") in applied_names]
    # L1 的 apply 失败同样必须外显：pin 池没改成功=路由仍走原池，卡片/观察面不能当没事
    failed_switches += [row for row in l1_rows
                        if isinstance(row, dict) and row.get("ok") is False
                        and row.get("action") == "apply"]
    skipped_failures = [row for row in switch_rows
                        if isinstance(row, dict) and row.get("ok") is False
                        and row.get("action") not in applied_names]
    for row in failed_switches:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "switch_failed", "severity": "P1",
            "scope": str(row.get("scope") or "switch"), "reason": "switch_failed",
            "model": row.get("model"), "channel": row.get("channel"),
            "supplier": row.get("supplier"), "action_id": row.get("action_id"),
            "evidence_ref": "state:switches", "requires_human_confirm": True,
            "msg": (f"{row.get('kind')} 切换执行失败（{row.get('error') or '未知错误'}）："
                    f"目标未生效，路由仍走原路径；error={row.get('error')!r}"),
        })
    if skipped_failures:
        alerts.append({
            "kind": "alert", "key": "switch_deferred", "severity": "P2",
            "scope": "switch", "reason": "switch_deferred",
            "model": skipped_failures[0].get("model"), "channel": None, "supplier": None,
            "evidence_ref": "state:switches", "requires_human_confirm": False,
            "msg": (f"{len(skipped_failures)} 条切换未执行："
                    f"{skipped_failures[0].get('note') or ''}"),
        })

    # 未执行的只数**真出 dry_run 行**的动作：offline 下 breaker 仍会执行（本地电路），
    # 把它们也算「延后」会与 packet.actions 自相矛盾。
    l1_dry_rows = [r for r in l1_rows
                   if isinstance(r, dict) and r.get("action") == "dry_run"]
    switch_dry_rows = [r for r in switch_rows
                       if isinstance(r, dict) and r.get("action") == "dry_run"]
    deferred = len(l1_dry_rows) + len(switch_dry_rows)
    if deferred and (offline or replay is not None):
        alerts.append({
            "kind": "alert", "key": "control_action_deferred", "severity": "P1",
            "scope": "executors", "reason": "control_action_deferred",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "executors:deferred", "requires_human_confirm": False,
            "msg": f"{len(l1_dry_rows)} 条 L1 + {len(switch_dry_rows)} 条切换动作未执行"
                   f"（{why}）：只产提案，控制面事务延后",
        })

    # ---- 卡片投影（stations.json）----
    cache_data: dict = {}
    if cache_snapshot is not None:
        cache_data = load_json(cache_snapshot, {})
        local_reads += 1
    else:
        # 生产不传 --cache-snapshot：由本轮 cache_evidence + 实测命中推导站级缓存面，
        # 否则卡片 cache 列永远“—”（计划 §2.4/§6.2 要求展示自身实测）。
        cache_data = cache_snapshot_from_evidence(cache_evidence, verdicts)
    runner_degraded = bool(ctx["degraded"])
    if coverage["unguarded"]:
        ctx["degraded"] = True
    stations_doc = build_stations(
        events=station_events,
        station_costs=station_costs, balance_snapshot=balance_stations, circuits=circuits,
        cache_snapshot=cache_data, coverage_detail=coverage_detail, coverage=coverage,
        armed=ctx["armed"], degraded=ctx["degraded"], now=now, generated_at=_iso(now),
        station_providers=station_providers,
        runner_degraded=runner_degraded,
    )
    try:
        save_atomic(stations_path, dump_json(stations_doc), mode=0o600)
    except OSError as exc:
        return _error(f"卡片投影落盘失败: {type(exc).__name__}: {exc}")
    # 导入时被白名单丢弃的源键（a6api_status._charge_row 投影面）：外显而非静默吞掉
    import_skipped = import_skipped_keys(load_json(charge_snap, {}))
    local_reads += 1

    # ---- 游标提交（事件 → verdicts 已落盘才推进；失败=下一轮按 ID 重放，不双计）----
    new_applied = dict(applied_ids)
    for event in events:
        new_applied[str(event["event_id"])] = _iso(now)
    partial: list[str] = []
    if not any(isinstance(s, dict) and s.get("settled_usd") is not None
               for s in stations_doc.get("stations") or []):
        partial.append("no_charge_evidence")  # 无实付证据：价差判据按 unknown 跳过
    if balance_usd is None:
        partial.append("no_fresh_balance")
    if runway_evidence_missing(context):
        partial.append("no_runway")
    if context.get("runway_suppressed"):
        partial.append(str(context["runway_suppressed"]))
    if import_skipped:
        partial.append("import_whitelist_dropped")
    if coverage_error is not None or coverage["unguarded"]:
        ctx["degraded"] = True
    ctx["completeness"] = "partial" if (partial or ctx["degraded"]) else "full"
    state_doc = {
        "schema_version": 2,
        "at": _iso(now),
        "events_applied_through": now,
        "applied_event_ids": prune_applied(new_applied, now),
        "last_frame": max(event_frames) if event_frames else now_frame,
        "replay_floor": _iso(replay_floor),
        "events": {
            "consumed": int(consumed.get("new_events") or 0),
            "applied": len(events),
            "skipped": int(consumed.get("skipped") or 0),
            "invalid": len(consumed.get("invalid") or []),
            "late_outside_window": int(consumed.get("late_outside_window") or 0),
            "files": list(consumed.get("files") or []),
        },
        "balance_usd": balance_usd,
        "runway_h": context["runway_h"],
        "settled_coverage": settled_cov,
        "burn_24h_usd": burn24,
        "policy_revision": rev,
        "armed": ctx["armed"],
        "degraded": ctx["degraded"],
        "guard_coverage": coverage,
        "quality_findings": quality_state,
        # §4.4 观察消费游标：已消费键 (entry_key, observation_epoch, ts) + 仍未定论的键。
        # 它必须随 runner-state 落盘，否则同一观察会被重复 release/re-arm（白送观察）。
        "circuit_observations": {
            "consumed": obs_marks,
            "awaiting": list((ctx.get("circuit_observations") or {}).get("awaiting") or []),
        },
        "partial_reasons": partial,
    }
    try:
        save_atomic(rstate_path, json.dumps(state_doc, ensure_ascii=False), mode=0o600)
    except OSError as exc:
        return _error(f"runner 游标落盘失败: {type(exc).__name__}: {exc}")

    # ---- 完成包 ----
    actions_out: list[dict] = []
    for row in l1_rows:
        if not isinstance(row, dict):
            continue
        actions_out.append({"action": row.get("action"), "kind": row.get("kind"),
                            "model": row.get("model"), "channel": None,
                            "target_pins": row.get("pins_after"), "ok": row.get("ok"),
                            "action_id": row.get("action_id"), "note": row.get("note")})
    for row in switch_rows:
        if not isinstance(row, dict):
            continue
        actions_out.append({"action": row.get("action"), "kind": row.get("kind"),
                            "model": row.get("model"), "channel": row.get("channel"),
                            "scope": row.get("scope"), "supplier": row.get("supplier"),
                            "reason": row.get("reason"), "ok": row.get("ok"),
                            "action_id": row.get("action_id"),
                            # 失败/未记账原因必须可见（round3 P2-4 / round4 P3）
                            "error": row.get("error"),
                            "switches_not_recorded": row.get("switches_not_recorded"),
                            "note": row.get("note")})
    # reads.remote_control = 真实控制面**读**（订阅拉取）+ 真实控制面**写**（L1 apply /
    # 冷切换 apply_switch）。breaker 只写本地 circuits.json、热 overlay 只写本地
    # hot-route.json——两者都不算远端控制（offline 下必须保持 0，否则「零远端」声明失真；
    # overlay 行因此**故意**只认 `SWITCH_APPLIED`，不跟着 applied_names 扩面）。
    remote_control = control_reads + (1 if pins_read_used else 0) + sum(
        1 for row in l1_rows + switch_rows
        if isinstance(row, dict) and row.get("action") in ("apply", SWITCH_APPLIED)
        and row.get("kind") != BREAKER_KIND)

    coverage_msg = None
    if coverage_error is not None:
        coverage_msg = f"guard_coverage_unavailable: {coverage_error}"
    elif coverage["unguarded"]:
        names = ", ".join(f"{u.get('carrier')}/{u.get('model')}" for u in coverage["unguarded"][:6])
        coverage_msg = (f"guard_coverage_incomplete: {len(coverage['unguarded'])}/"
                        f"{coverage['total']} 条按量路由未走 relay guard（{names}）")
    failed_rows = [r for r in l1_rows + switch_rows
                   if isinstance(r, dict) and r.get("ok") is False]
    # 缺证据类告警（runway:unknown / cache / capabilities）只进 partial_reasons/明细：
    # 证据不存在≠站点有问题，不能让它单独把整轮判成 findings（真告警被噪声淹没）。
    finding_alerts = [a for a in alerts if alert_is_finding(a)]
    proposed = [a for a in (plan.get("proposed") or []) if isinstance(a, dict)]
    deferred_plan = [d for d in (plan.get("deferred") or []) if isinstance(d, dict)]
    refusals = [r for r in (plan.get("refusals") or []) if isinstance(r, dict)]
    if coverage_msg is not None:
        status = "error"
    elif finding_alerts or actions_out or failed_rows or proposed or refusals:
        # 提案待人工确认、L5 拒绝（电路生效中）都是「有结论」：不伪装 healthy
        status = "findings"
    else:
        status = "healthy"

    by_source: dict = {}
    for event in events:
        name = event.get("source")
        by_source[str(name)] = by_source.get(str(name), 0) + 1
    accounting = {
        # 单通路声明：只走被动事件通路，绝不回退远程账单行拉取（remote_bill_rows 恒 0）
        "path": "events" if events else "none",
        "route_events": by_source.get("route_event", 0),
        "charge_events": by_source.get("charge_event", 0),
        "price_observations": by_source.get("price_observation", 0),
        "remote_bill_rows": 0,
        "quotes": "present" if quotes else "missing",
        "contract": "present" if contract else "missing",
        "targets": len(targets),
        "projection_env": (ctx["projection"] or {}).get("env"),
    }
    # 告警账号归因（2026-11-29）：与 spend-watch 一致，runway/余额/全部 alert 带
    # `[account]` 前缀，多账号场景定位「哪个账号余额告警」。
    # 复用本轮已解析的 auth（上面 pins 读取处 resolved），绝不在此再触发凭据探测——
    # 零事件路径的「检测阶段不得调用远程账单/余额」铁律不受影响。
    account_label = None
    if locals().get("auth") is not None:
        account_label = getattr(auth, "account_id", None) or "default"
    if account_label:
        for a in alerts:
            if isinstance(a, dict) and a.get("msg") and not a["msg"].startswith("["):
                a["msg"] = f"[{account_label}] {a['msg']}"
                a.setdefault("account", account_label)
    pkt = packet(
        run_id=run_id, started_at=started_at, status=status, alerts=alerts,
        completeness=ctx["completeness"], policy_rev=rev,
        error=coverage_msg, frame=now_frame, accounting=accounting,
        armed=ctx["armed"], dry_run=dry_run, executor_gate=why,
        guard_coverage=coverage, degraded=ctx["degraded"], new_events=len(events),
        actions=actions_out, reads_view=reads(local_reads, remote_control),
        last_frame=state_doc["last_frame"], frames_fed=len(event_frames),
        events=state_doc["events"], channels=len(verdicts["channels"]),
        suppliers=len(verdicts["suppliers"]), balance_usd=balance_usd,
        burn_24h_usd=burn24, runway_h=context["runway_h"],
        partial_reasons=partial, stations=len(stations_doc["stations"]),
        settled_coverage=settled_cov, import_skipped_keys=import_skipped,
        cache_evidence=cache_evidence_summary(cache_evidence),
        # 已写入执行台账的条目数（switch + L1 同一份单写者台账；未记账的 L1 不计）
        recorded_switches=len(recorded) + len(
            [r for r in l1_recorded if not r.get("switches_not_recorded")]),
        state_dir=str(sdir),
        # 别名迁移回放摘要（replayed/cleared/still_mismatch/migrated）：每 tick 都外显，
        # 「旧 mismatch 是否已被新别名表改判」必须可审计，不能只靠 finding 时有时无。
        identity_replay=dict(identity_replay or {}),
        # 身份隔离的证据充分性（blocked/eligible/insufficient + 逐路由清洁帧计数）：
        # 「证据够不够解除」必须可审计；解除仍只由 replay_identity_evidence 写回。
        identity_admission=dict(ctx.get("identity_admission") or {}),
        # 北京日路由预算视图（settled/unbilled/total/day/warn/exhausted）：自动付费路由
        # 的硬上限必须每轮可审计——缺省/坏账本也要给出 missing 视图（绝不留空）。
        route_budget=ctx.get("route_budget"),
        # §4.4 观察消费摘要（loaded/bad_lines/actions/awaiting/revision/writes）：
        # released/重新武装都必须可追溯，否则「谁解了电路」只能靠翻 circuits.json。
        circuit_observations=ctx.get("circuit_observations"),
        # 配置价歧义 [(站, 模型)]：同站多块同模型不同价 = unknown（不计价、不作价格锚）。
        # 只看「market 里没有这一路」无法区分「没有候选」与「价目冲突」，故单列外显。
        market_ambiguities=list(ctx.get("market_ambiguities") or []),
        # 本地写面闸（只覆盖 breaker→circuits.json）：offline 下 dry_run 可为 True 而
        # local_exec_ok 仍为 True——完成包必须把两件事分开说，不能含糊成「全 dry_run」。
        local_exec_ok=local_open, local_executor_gate=local_why,
        # §7.3 计划面摘要：层序计数 / 每路由决策 / 缓存慢层（proposed/deferred/refusals
        # 只在这里外显，绝不执行——提案要人工确认，L5 拒绝只是决策不发 HTTP）
        layers=plan_faces["layers"], routes=plan_faces["routes"],
        cache=plan_faces["cache"], plan_notes=list(plan.get("notes") or []),
        proposed=[{k: a.get(k) for k in ("action_id", "kind", "layer", "scope", "model",
                                         "station_id", "provider_id", "target",
                                         "role_locator", "reason", "cost_basis",
                                         "requires_human_confirm")}
                  for a in proposed],
        deferred=[{k: d.get(k) for k in ("route_key", "layer", "station_id", "provider_id",
                                         "model", "status", "reasons", "target", "note",
                                         "blocked_by")}
                  for d in deferred_plan],
        refusals=[{k: r.get(k) for k in ("kind", "scope", "station_id", "provider_id",
                                         "model", "reason", "retry_after", "expires_at")}
                  for r in refusals],
        l1=[{k: r.get(k) for k in ("action", "kind", "model", "pins_after", "ok", "note")}
            for r in l1_rows if isinstance(r, dict)],
        switches=[{k: r.get(k) for k in ("action", "kind", "model", "channel", "scope",
                                         "ok", "error", "note", "switches_not_recorded")}
                  for r in switch_rows if isinstance(r, dict)],
    )
    # ---- 契约一：候选路由目录（证据通过后原子发布，失败绝不破坏本轮）----
    # 发布点刻意选在**完成包已构造完**之后：本轮的事件/价目/余额/质量证据都已落盘
    # （runner-state 已提交、游标已推进），此时目录与证据是同一份输入。任何异常（含
    # 目录构建、原子写盘、revision 非递增）都只记进完成包，绝不改变本轮防护结论。
    # `channels=quote_list` **必须是本轮已读的那份**：`quote_rows`（§2.5）已经在上面把
    # 12.6MB 渠道快照读解析过一次；不传进来目录就会再读一遍全量。目录侧只做同一份行的
    # 形状复核（`load_channel_rows`），文件 I/O 与解析在同一个 tick 里只发生一次。
    try:
        catalog_run = route_catalog_lib.build_and_publish(
            now=now, state_dir=sdir, models_doc=models_doc, fallback=fallback_doc,
            routes=[r for r in (coverage_detail.get("routes") or [])
                    if isinstance(r, dict)],
            channels=quote_list,
            balances=balance_stations, events=station_events,
            measured_hits=channel_hits, env=env_name, repo_root=root)
        route_candidates = {
            "status": catalog_run.get("status"),
            "revision": catalog_run.get("revision"),
            "path": catalog_run.get("path"),
            "routes": len(catalog_run["catalog"]["routes"]),
            "counts": catalog_run["report"].get("counts"),
        }
        if catalog_run.get("status") != "published":
            route_candidates["reason"] = (catalog_run.get("published") or {}).get("reason")
    except Exception as exc:  # noqa: BLE001 — 目录发布失败不得打断防护链路
        route_candidates = {"status": "error",
                            "reason": f"{type(exc).__name__}: {exc}"[:200]}
    pkt["route_candidates"] = route_candidates
    return {"killed": False, "packet": pkt, "verdicts": verdicts, "plan": plan,
            "l1_rows": l1_rows, "switch_rows": switch_rows, "context": context,
            "identity_replay": identity_replay,
            "events": events, "consumed": consumed, "stations": stations_doc,
            "targets": targets, "quotes": quotes, "contract": contract,
            "verdicts_path": verdicts_path, "state_path": rstate_path,
            "stations_path": stations_path, "journal": journal}
