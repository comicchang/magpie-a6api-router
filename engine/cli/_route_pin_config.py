"""a6api_route_pin 配置、门槛校验、漂移比对、优先级与模型范围子模块。

零循环依赖：不导入 ``a6api_route_pin``，所有可 monkeypatch 常量与钩子均通过显式
``rp`` 门面参数读取。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
from typing import Any

from .. import a6api_scope, pool_preview
from .._host_bridge import yaml_safe_load as yaml_load
from ..channel_ranker import rank_candidates


def cache_floor_row(rp: Any, model: str, table: "dict | None" = None) -> dict:
    """该模型的门槛声明行（未登记 → canonical 行 "*"）。table 仅供自检/测试注入。"""
    tbl = rp.CACHE_FLOORS if table is None else table
    return tbl.get(model) or tbl["*"]


def cache_effective_floor_bps(rp: Any, model: str, table: "dict | None" = None) -> int:
    """生效池地板 = override ?? canonical（订阅 config min_cache_hit_rate_bps 目标）。"""
    row = rp.cache_floor_row(model, table)
    override = row.get("override_bps")
    return int(row["canonical_floor_bps"] if override is None else override)


def cache_alert_bps(rp: Any, model: str, table: "dict | None" = None) -> int:
    """慢层告警门槛 = max(声明下界, 生效池地板)：池会剔除的区段不得静默。"""
    return max(
        int(rp.cache_floor_row(model, table).get("alert_floor_bps") or 0),
        rp.cache_effective_floor_bps(model, table),
    )


def validate_cache_floors(rp: Any, table: "dict | None" = None) -> None:
    """声明表自检（plan/apply 启动 + 测试共用）：任一不变量破裂 → LookupError（exit 2）。

    ① 每行三项齐备且为正整数（override 可为 None），canonical 行 "*" 必须在；
    ② alert_floor ≤ 该模型实际告警门槛（声明下界不得高于真正生效的门槛）；
    ③ 实际告警门槛 ≥ 生效池地板（池剔除的区段必须先报警，禁 5000–5999 夹层）；
    ④ 表与 DESIRED_CONFIG / DEFAULT_MODEL_CONFIG_OVERRIDES 不得漂移（单一真源）。
    """
    tbl = rp.CACHE_FLOORS if table is None else table
    if "*" not in tbl:
        raise LookupError('CACHE_FLOORS 缺 canonical 行 "*"')
    for model, row in tbl.items():
        if not isinstance(row, dict):
            raise LookupError(f"CACHE_FLOORS[{model!r}] 须为 dict，实际 {type(row).__name__}")
        missing = [k for k in rp.CACHE_FLOOR_KEYS if k not in row]
        if missing:
            raise LookupError(f"CACHE_FLOORS[{model!r}] 缺字段 {missing}")
        for key in ("canonical_floor_bps", "alert_floor_bps"):
            val = row[key]
            if not isinstance(val, int) or isinstance(val, bool) or val <= 0:
                raise LookupError(
                    f"CACHE_FLOORS[{model!r}].{key} 须为正整数 bps，实际 {val!r}"
                )
        override = row["override_bps"]
        if override is not None and (
            not isinstance(override, int) or isinstance(override, bool) or override <= 0
        ):
            raise LookupError(
                f"CACHE_FLOORS[{model!r}].override_bps 须为正整数 bps 或 None，"
                f"实际 {override!r}"
            )
    for model in tbl:
        alert = rp.cache_alert_bps(model, tbl)
        floor = rp.cache_effective_floor_bps(model, tbl)
        declared = int(rp.cache_floor_row(model, tbl)["alert_floor_bps"])
        if declared > alert:
            raise LookupError(
                f"CACHE_FLOORS[{model!r}].alert_floor_bps={declared} > 实际告警门槛 {alert}"
            )
        if alert < floor:
            raise LookupError(
                f"CACHE_FLOORS[{model!r}] 告警门槛 {alert} < 生效池地板 {floor}"
                f"（池剔除的区段会静默）"
            )
    if table is not None:
        return
    canonical = rp.CACHE_FLOORS["*"]["canonical_floor_bps"]
    if rp.DESIRED_CONFIG["min_cache_hit_rate_bps"] != canonical:
        raise LookupError(
            f"DESIRED_CONFIG.min_cache_hit_rate_bps={rp.DESIRED_CONFIG['min_cache_hit_rate_bps']}"
            f" 与 CACHE_FLOORS canonical {canonical} 漂移"
        )
    derived = {
        m: {"min_cache_hit_rate_bps": int(r["override_bps"])}
        for m, r in rp.CACHE_FLOORS.items()
        if m != "*" and r["override_bps"] is not None
    }
    if rp.DEFAULT_MODEL_CONFIG_OVERRIDES != derived:
        raise LookupError(
            f"DEFAULT_MODEL_CONFIG_OVERRIDES={rp.DEFAULT_MODEL_CONFIG_OVERRIDES} 与声明表派生 "
            f"{derived} 漂移"
        )


def _num(value) -> float | None:
    """可比较的有限浮点；bool / 非数值 / NaN / inf → None（走精确比较）。

    `desired_config` 的 ratio 字段是**字符串**（`"0.1"`/`"0"`，canonical 原样），平台
    回显可能是 float → 不做强转，容差对这两个字段就是死代码。
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        f = float(value)
    elif isinstance(value, str):
        try:
            f = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return f if math.isfinite(f) else None


def _lazy_same(rp: Any, field: str, want, got) -> bool:
    """该字段的两值是否落在 lazy 容差内（只对放宽方向生效）。"""
    tol = rp.LAZY_TOLERANCE.get(field)
    if not tol:
        return want == got
    want_f, got_f = rp._num(want), rp._num(got)
    if want_f is None or got_f is None:
        return want == got
    diff = abs(want_f - got_f)
    quantum = tol.get("quantum")
    if quantum and diff <= float(quantum) + 1e-12:
        return True
    stricter_high = tol.get("dir") == "higher_is_stricter"
    if (want_f > got_f) if stricter_high else (want_f < got_f):
        return False
    caps = []
    if "abs" in tol:
        caps.append(float(tol["abs"]))
    if "rel" in tol:
        caps.append(abs(want_f) * float(tol["rel"]))
    if not caps:
        return want == got
    return diff <= max(caps)


def _config_drift(rp: Any, live: dict, desired: dict) -> list[tuple[str, object, object]]:
    """desired vs live 的 config 字段差异（live 缺字段按缺失报 drift）。

    lazy：放宽方向的小漂移不算 drift（plan 因此不产生 update_config，apply 读回也不会
    因平台浮点格式化差异误报 FAILED）；收紧方向永不吞（见 `LAZY_TOLERANCE`）。
    """
    drift = []
    for field in rp.CONFIG_FIELDS:
        want = desired[field]
        got = live.get(field)
        if rp._lazy_same(field, want, got):
            continue
        drift.append((field, want, got))
    return drift


def _readback_same(rp: Any, field: str, want, got) -> bool:
    """写后读回判据：**双向**、只容忍一个写面量子（ratio 1e-4 / 地板 100bps）。

    与 plan 判据（`_lazy_same`）分开是有意的：plan 决定「要不要写」，读回证明「这次写
    落没落」。平台把 6000 存成 6050 时必须算失败——那是池被静默收窄、便宜渠道被挤掉，
    不是"格式噪声"。
    """
    want_f, got_f = rp._num(want), rp._num(got)
    if want_f is None or got_f is None:
        return want == got
    tol = 0.5 if field == "min_cache_hit_rate_bps" else 1e-6
    return abs(want_f - got_f) <= tol


def _quantize(rp: Any, field: str, value: float) -> float:
    """平台写面档位归一（读回比较用；plan 判据不用它，避免把放宽吞进舍入）。"""
    if field == "min_cache_hit_rate_bps":
        q = float(rp.ROUTE_FLOOR_QUANTUM_BPS)
        return round(value / q) * q
    step = float(rp.ROUTE_RATIO_QUANTUM)
    return round(value / step) * step


def _readback_drift(rp: Any, live: dict, desired: dict) -> list[tuple[str, object, object]]:
    """`apply_model` 的写后断言（见 `_readback_same`）。"""
    drift = []
    for field in rp.CONFIG_FIELDS:
        want = desired[field]
        got = live.get(field)
        if not rp._readback_same(field, want, got):
            drift.append((field, want, got))
    return drift


def _fmt_gate_value(value) -> str:
    """journal 观测面的值格式化：want 保留 canonical 字面、got 去尾零保留差异精度。"""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return str(value)
        text = f"{value:.10f}".rstrip("0")
        return text + "0" if text.endswith(".") else text
    return str(value)


def _readback_tolerated(rp: Any, live: dict, desired: dict) -> list[str]:
    """读回判等时被存储噪声容忍的字段（`_readback_same` 为真但数值并不精确相等）。

    纯观测：为 journal 外显「平台存回来的值与下发值差多少仍判通过」，不参与任何
    写判据。精确相等不算容忍（那不是噪声）；非数值面没有容差这回事，跳过。
    格式 `field:want->got`，如 `max_ratio:0.0500->0.0500005`。
    """
    tolerated: list[str] = []
    for field in rp.CONFIG_FIELDS:
        want = desired[field]
        got = live.get(field)
        want_f, got_f = rp._num(want), rp._num(got)
        if want_f is None or got_f is None or want_f == got_f:
            continue
        if rp._readback_same(field, want, got):
            tolerated.append(f"{field}:{rp._fmt_gate_value(want)}->{rp._fmt_gate_value(got)}")
    return tolerated


def _gate_digest(model: str, channels, max_ratio, min_cache_hit_rate_bps) -> str:
    """本次实际下发池策略的稳定摘要（sha256 前 12 位十六进制）。"""
    chans = sorted(channels or [])
    payload = {
        "model": model,
        "channels": chans,
        "max_ratio": str(max_ratio),
        "min_cache_hit_rate_bps": str(min_cache_hit_rate_bps),
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:12]


def _effective_pool_bounds(rp: Any, model: str) -> tuple[float, float]:
    override = rp.model_overrides(model)
    raw_ratio = override.get("max_ratio", rp.DESIRED_CONFIG["max_ratio"])
    try:
        ratio = float(raw_ratio)
    except (TypeError, ValueError):
        raise LookupError(
            f"MODEL_CONFIG_OVERRIDES[{model!r}].max_ratio 非数值：{raw_ratio!r}"
        ) from None
    if not math.isfinite(ratio) or ratio <= 0:
        raise LookupError(
            f"MODEL_CONFIG_OVERRIDES[{model!r}].max_ratio 须为正数：{raw_ratio!r}"
        )
    raw_floor = override.get("min_cache_hit_rate_bps")
    floor = rp.cache_effective_floor_bps(model) if raw_floor is None else raw_floor
    if isinstance(floor, bool) or not isinstance(floor, int) or floor < 0:
        raise LookupError(
            f"MODEL_CONFIG_OVERRIDES[{model!r}].min_cache_hit_rate_bps"
            f" 须为非负整数 bps：{raw_floor!r}"
        )
    return ratio, int(floor)


def actionable_drift(rp: Any, entry: dict) -> bool:
    """该模型是否有可执行 drift（ACTIONABLE_OPS；note 不算）。"""
    return any(a.get("op") in rp.ACTIONABLE_OPS for a in entry.get("actions") or ())


def writes_needed(rp: Any, entry: dict) -> bool:
    """该模型本轮是否真有写请求（`ACTIONABLE_OPS`）。"""
    return any(
        isinstance(a, dict) and a.get("op") in rp.ACTIONABLE_OPS
        for a in (entry.get("actions") or ())
    )


def validate_config_overrides(rp: Any, overrides: dict[str, dict] | None = None) -> None:
    """override 注册面校验：未知字段 / 空 override / 非字典显式报错（exit 2 面）。"""
    overrides = rp.MODEL_CONFIG_OVERRIDES if overrides is None else overrides
    if not isinstance(overrides, dict):
        raise LookupError(f"MODEL_CONFIG_OVERRIDES 须为 dict，得到 {type(overrides).__name__}")
    for model, cfg in overrides.items():
        if not isinstance(cfg, dict) or not cfg:
            raise LookupError(
                f"MODEL_CONFIG_OVERRIDES[{model!r}] 须为非空 dict（override 字段→值）"
            )
        unknown = [k for k in cfg if k not in rp.CONFIG_FIELDS]
        if unknown:
            raise LookupError(
                f"MODEL_CONFIG_OVERRIDES[{model!r}] 未知/越界字段 {unknown}；"
                f"白名单: {list(rp.CONFIG_FIELDS)}"
            )


def model_overrides(rp: Any, model: str) -> dict:
    """该模型的 config override（无则空 dict）。"""
    return rp.MODEL_CONFIG_OVERRIDES.get(model) or {}


def desired_config(rp: Any, model: str, token_id: int, *, live_sub: dict | None = None) -> dict:
    """策略 B 严格门槛 + 该模型 override（override 覆盖同名字段）；plan/apply 共用收敛目标。"""
    cfg = dict(rp.DESIRED_CONFIG)
    cfg.update(rp.STRICT_POOL_GATES)
    cfg["token_id"] = token_id
    cfg["model_name"] = model
    overrides = rp.model_overrides(model)
    if isinstance(live_sub, dict) and isinstance(live_sub.get("fallback_enabled"), bool):
        cfg["fallback_enabled"] = live_sub["fallback_enabled"]
    if isinstance(live_sub, dict) and live_sub.get("ratio_currency"):
        cfg["ratio_currency"] = live_sub["ratio_currency"]
    cfg.update(overrides)
    return cfg


def manual_desired_config(rp: Any, model: str, sub: dict, *, use_priorities: bool) -> dict:
    """显式手动池的收敛目标：保留 manual 模式字段，只改成员/排序/优先级。"""
    cfg = rp.desired_config(model, 0, live_sub=sub)
    cfg.update({
        "auto_pool_enabled": False,
        "min_ratio": "",
        "max_ratio": "",
        "min_cache_hit_rate_bps": None,
    })
    cfg["sort_strategy"] = (
        "user_priority_desc"
        if use_priorities
        else (sub.get("sort_strategy") or cfg["sort_strategy"])
    )
    return cfg


def member_priority_scores(model: str, sub: dict) -> dict[int, float]:
    """在册成员的统一综合分（价格 × 缓存命中 / 成功率；缺失证据不伪造）。"""
    rows: list[dict] = []
    for raw in sub.get("channels") or []:
        if not isinstance(raw, dict):
            continue
        if raw.get("removed_at") not in (None, 0):
            continue
        cid = raw.get("channel_id")
        if not isinstance(cid, int) or isinstance(cid, bool) or cid < 1:
            continue
        price = raw.get("effective_price") or raw.get("current_price") or {}
        stats = raw.get("market_stats") or {}
        cache_bps = stats.get("cache_hit_rate_24h")
        state = stats.get("cache_hit_state")
        if not state:
            state = "rate" if cache_bps is not None else None
        rows.append({
            "model_name": model,
            "channel_id": cid,
            "pricing_currency": "USD",
            "pricing_unit": "per_1m_tokens",
            "charge_type": price.get("charge_type") or "per_token",
            "input_price_micros": price.get("input_price_micros"),
            "output_price_micros": price.get("output_price_micros"),
            "cache_read_price_micros": price.get("cache_read_price_micros"),
            "cache_write_price_micros": price.get("cache_write_price_micros"),
            "cache_hit_state": state,
            "cache_hit_rate_24h": cache_bps,
            "recent_success_rate": (
                raw.get("recent_success_rate")
                if raw.get("recent_success_rate") is not None
                else stats.get("recent_success_rate")
            ),
            "success_rate_24h": (
                raw.get("success_rate_24h")
                if raw.get("success_rate_24h") is not None
                else stats.get("success_rate_24h")
            ),
            "sample_count": (
                raw.get("sample_count")
                if raw.get("sample_count") is not None
                else stats.get("sample_count")
            ),
            "calls_24h": (
                raw.get("calls_24h")
                if raw.get("calls_24h") is not None
                else stats.get("calls_24h")
            ),
            "success_buckets": (
                raw.get("success_buckets")
                if raw.get("success_buckets") is not None
                else stats.get("success_buckets")
            ),
            "circuit_status": raw.get("circuit_status"),
            "cooldown_status": raw.get("cooldown_status"),
        })
    if not rows:
        return {}
    ranked = rank_candidates(rows, baseline=None)
    return {
        cand.channel_id: float(cand.score)
        for cand in ranked
        if cand.eligible and math.isfinite(cand.score)
    }


def _priority_drift(sub: dict, priorities: dict[int, int]) -> list[dict]:
    live = {
        member.channel_id: member.priority
        for member in pool_preview.manual_members(sub)
    }
    return [
        {"channel_id": cid, "want": want, "live": live.get(cid)}
        for cid, want in sorted(priorities.items())
        if live.get(cid) != want
    ]


def load_model_ids(rp: Any, path: "Path | None" = None, provider: "str | None" = None) -> list[str]:
    """models.yml provider <provider> 的 models[].id（yaml_compat 解析）。"""
    eff_path = rp.MODELS_YML if path is None else path
    eff_provider = rp.PROVIDER if provider is None else provider
    data = yaml_load(eff_path.read_text(encoding="utf-8"))
    prov = (data.get("providers") or {}).get(eff_provider)
    if not isinstance(prov, dict):
        raise LookupError(f"models.yml 里没有 provider {eff_provider!r}")
    models = prov.get("models")
    if not isinstance(models, list) or not models:
        raise LookupError(f"provider {eff_provider!r} 没有可用的 models 列表")
    ids = [m.get("id") for m in models if isinstance(m, dict) and m.get("id")]
    if not ids:
        raise LookupError(f"provider {eff_provider!r} 的 models 均缺 id")
    return ids


def scope_models(rp: Any) -> list[str]:
    """候选模型集 = 我们的 A6API 模型（`a6api_scope.our_models`）。"""
    return a6api_scope.our_models(rp.MODELS_YML)


def resolve_models(rp: Any, args: argparse.Namespace) -> list[str]:
    """本轮巡检的模型集：默认我们的模型；`--models` 收窄；`--all-models` 回旧口径。"""
    all_models = bool(getattr(args, "all_models", False))
    active_only = bool(getattr(args, "active_only", False))
    pseudo_names = rp.PSEUDO_MODEL_NAMES
    if active_only and not all_models and not args.models:
        active, _inactive, _meta = a6api_scope.active_models(rp.MODELS_YML)
        return [m for m in active if m not in pseudo_names]
    ids = rp.load_model_ids() if all_models else rp.scope_models()
    ids = [m for m in ids if m not in pseudo_names]
    if args.models:
        wanted = [m.strip() for m in args.models.split(",") if m.strip()]
        pseudo = [m for m in wanted if m in pseudo_names]
        if pseudo:
            raise LookupError(
                f"--models 含平台伪池对象 {pseudo}（model_name 字面 "
                f"{sorted(pseudo_names)}）：不是我们的模型，不建池/不写配置"
            )
        unknown = [m for m in wanted if m not in ids]
        if unknown:
            source = (
                "models.yml 全量清单（--all-models）"
                if all_models
                else "我们的模型清单（models.yml A6API，a6api_scope.our_models）"
            )
            raise LookupError(f"--models 不在{source}里: {unknown}；可用: {ids}")
        return wanted
    return ids
