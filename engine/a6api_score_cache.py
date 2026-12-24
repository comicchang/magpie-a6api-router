"""A6API 平台级共享渠道打分与目标池缓存（纯标准库，跨账号共享，零凭据落盘）。

同一平台（A6API）的渠道市场价格、缓存命中率、成功率和首字时延是平台级公开/共享事实，
多账号场景下无需每个账号重复抓取与打分：所有账号共享同一份平台打分结论
`~/.local/share/magpie/pricing-evidence/a6api.channel-scores.json`（`MAGPIE_A6_SCORE_CACHE_PATH`
可覆盖），仅在写入池子成员时按各自账号独立更新。

不变量：
- 严禁写入任何凭据（token/session/api_key）或账号 ID；
- 原子写：`mkstemp` + `fsync` + `chmod 0o600` + `os.replace`；
- fail-safe：缓存缺失、损坏、版本不匹配、指纹不匹配、过期或未覆盖全部模型 → 返回 `None`。
"""
from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import tempfile
import threading
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 6  # v6: 实时峰谷价（peak_follow/peak_active/peak_effective_* + 当前峰谷态）纳入缓存指纹
PLATFORM_ID = "a6api"
DEFAULT_TTL_S = 1800
from ._compat import env_get, resolve_state_path

DEFAULT_SCORE_CACHE_PATH = resolve_state_path("pricing-evidence", "a6api.channel-scores.json")

_CACHE_LOCK = threading.Lock()

# 严禁落盘的敏感/账号级字段名（兜底防御，绝不让凭据或账号标识混入平台共享缓存）
_FORBIDDEN_KEYS = frozenset({
    "account_id",
    "account",
    "session",
    "console_session",
    "console_token",
    "console_api_key",
    "api_key",
    "model_token",
    "authorization",
    "cookie",
    "token",
    "uid",
    "console_uid",
})

# 恢复 int 渠道键的字典字段（JSON 序列化会把 int key 转为 str）
_INT_KEY_DICT_FIELDS = ("scores", "raw_ratios")


def default_score_cache_path() -> Path:
    """平台共享打分缓存路径：`MAGPIE_A6_SCORE_CACHE_PATH` > `DOTAI_A6_SCORE_CACHE_PATH` > `MAGPIE_STATE_DIR`/`DOTAI_STATE_DIR` > 默认。"""
    explicit = env_get("MAGPIE_A6_SCORE_CACHE_PATH", "DOTAI_A6_SCORE_CACHE_PATH")
    if explicit:
        return Path(explicit).expanduser()
    return resolve_state_path("pricing-evidence", "a6api.channel-scores.json")


def _resolve_cache_path(cache_path: str | Path | None = None) -> Path:
    if cache_path is not None:
        return Path(cache_path).expanduser()
    return default_score_cache_path()


def _norm_num(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        if not math.isfinite(num):
            return None
        return int(value) if isinstance(value, int) else round(num, 10)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            num = float(text)
            return round(num, 10) if math.isfinite(num) else text
        except ValueError:
            return text
    return None


def _digest_peak_ctx(peak_ctx: Any) -> dict[str, Any] | None:
    if not isinstance(peak_ctx, Mapping):
        return None
    profile = peak_ctx.get("profile")
    hour = peak_ctx.get("hour")
    if isinstance(profile, Mapping):
        models_map = profile.get("models")
        models_digest = hashlib.sha256(
            json.dumps(
                models_map if isinstance(models_map, Mapping) else {},
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                default=str,
            ).encode("utf-8")
        ).hexdigest()[:16]
        return {
            "hour": hour,
            "generated_at": profile.get("generated_at"),
            "days": profile.get("days"),
            "models_digest": models_digest,
        }
    return {"hour": hour, "has_profile": profile is not None}


def _digest_measured_hit(measured_hit: Any) -> str | None:
    if not measured_hit:
        return None
    if isinstance(measured_hit, Mapping):
        canonical: dict[str, dict[str, Any]] = {}
        for model, chans in measured_hit.items():
            if not isinstance(chans, Mapping):
                continue
            canonical[str(model)] = {
                str(cid): _norm_num(val)
                for cid, val in sorted(chans.items(), key=lambda kv: str(kv[0]))
            }
        blob = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]
    blob = json.dumps(measured_hit, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def snapshot_fingerprint(
    rows: Iterable[Mapping[str, Any]],
    *,
    peak_ctx: Mapping[str, Any] | None = None,
    measured_hit: Any = None,
) -> str:
    """对快照内容 + peak_ctx + measured_hit 计算确定性 SHA-256 指纹。"""
    from . import peak_pricing

    fp_now = None
    if isinstance(peak_ctx, Mapping):
        raw_now = peak_ctx.get("now")
        if isinstance(raw_now, (int, float)) and not isinstance(raw_now, bool):
            fp_now = float(raw_now)
    row_tuples: list[tuple[Any, ...]] = []
    models: set[str] = set()
    max_observed: float | None = None
    count = 0
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        count += 1
        model_name = str(row.get("model_name") or "")
        if model_name:
            models.add(model_name)
        obs = _norm_num(row.get("observed_at"))
        if isinstance(obs, (int, float)):
            obs_f = float(obs)
            max_observed = obs_f if max_observed is None else max(max_observed, obs_f)
        cid_raw = row.get("channel_id")
        try:
            cid_key: Any = int(cid_raw) if cid_raw is not None and not isinstance(cid_raw, bool) else ""
        except (TypeError, ValueError):
            cid_key = str(cid_raw or "")
        cs_obj = row.get("circuit_status") if isinstance(row.get("circuit_status"), Mapping) else {}
        cd_obj = row.get("cooldown_status") if isinstance(row.get("cooldown_status"), Mapping) else {}
        raw_buckets = row.get("success_buckets")
        buckets_sig = (
            tuple(
                (_norm_num(b.get("sample_count")), _norm_num(b.get("success_count")))
                for b in raw_buckets if isinstance(b, Mapping)
            )
            if isinstance(raw_buckets, list) and raw_buckets else None
        )
        row_tuples.append((
            model_name,
            str(cid_key),
            _norm_num(row.get("supplier_id")),
            _norm_num(row.get("input_price_micros")),
            _norm_num(row.get("output_price_micros")),
            _norm_num(row.get("cache_read_price_micros")),
            _norm_num(row.get("cache_write_price_micros")),
            _norm_num(row.get("cache_write_1h_price_micros")),
            bool(row.get("peak_follow")) if row.get("peak_follow") is not None else None,
            bool(row.get("peak_active")) if row.get("peak_active") is not None else None,
            _norm_num(row.get("peak_multiplier_bps")),
            _norm_num(row.get("peak_effective_input_price_micros")),
            _norm_num(row.get("peak_effective_output_price_micros")),
            _norm_num(row.get("peak_effective_cache_read_price_micros")),
            _norm_num(row.get("peak_effective_cache_write_price_micros")),
            _norm_num(row.get("peak_next_switch_at")),
            (
                peak_pricing.is_peak_active_at(row, at_ts=fp_now)
                if row.get("peak_follow")
                else False
            ),
            _norm_num(row.get("realtime_ratio_usd")),
            _norm_num(row.get("ratio")),
            _norm_num(row.get("cache_hit_rate_24h")),
            str(row.get("cache_hit_state") or ""),
            _norm_num(row.get("recent_success_rate")),
            _norm_num(row.get("success_rate_24h")),
            _norm_num(row.get("sample_count")),
            _norm_num(row.get("calls_24h")),
            _norm_num(row.get("p50_ttft_ms")),
            _norm_num(row.get("p95_ttft_ms")),
            _norm_num(row.get("p50_tps")),
            _norm_num(row.get("throughput_tps")),
            _norm_num(row.get("p50_latency_ms")),
            str(row.get("last_failure_code") or ""),
            bool(row.get("disabled")) if row.get("disabled") is not None else None,
            _norm_num(row.get("listing_availability")),
            bool(row.get("supplier_channel_disabled")),
            bool(row.get("user_channel_disabled")),
            bool(row.get("circuit_blocked")),
            str(cs_obj.get("state") or ""),
            _norm_num(cs_obj.get("remaining_seconds")),
            str(cd_obj.get("state") or ""),
            _norm_num(cd_obj.get("remaining_seconds")),
            buckets_sig,
            str(row.get("description") or ""),
            _norm_num(row.get("last_failure_at")),
            _norm_num(row.get("last_success_at")),
            _norm_num(row.get("recent_p50_ms")),
            _norm_num(row.get("success_rate_7d")),
            _norm_num(row.get("last_sample_at")),
            _norm_num(row.get("observed_at")),
            row.get("status") if isinstance(row.get("status"), (int, str)) and not isinstance(row.get("status"), bool) else None,
        ))
    row_tuples.sort()
    rows_digest = hashlib.sha256(
        json.dumps(row_tuples, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()
    envelope = {
        "schema_version": SCHEMA_VERSION,
        "platform": PLATFORM_ID,
        "row_count": count,
        "max_observed_at": max_observed,
        "models": sorted(models),
        "rows_digest": rows_digest,
        "peak_ctx": _digest_peak_ctx(peak_ctx),
        "measured_hit": _digest_measured_hit(measured_hit),
    }
    blob = json.dumps(envelope, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _sanitize_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            ks = str(k)
            if ks.lower() in _FORBIDDEN_KEYS:
                continue
            out[ks] = _sanitize_value(v)
        return out
    if isinstance(value, (set, frozenset)):
        items = [_sanitize_value(v) for v in value]
        return sorted(items, key=lambda x: str(x))
    if isinstance(value, (list, tuple)):
        return [_sanitize_value(v) for v in value]
    return str(value)


def _hydrate_target_entry(raw: Mapping[str, Any]) -> dict[str, Any]:
    entry = copy.deepcopy(dict(raw))
    for field in _INT_KEY_DICT_FIELDS:
        mapping = entry.get(field)
        if not isinstance(mapping, Mapping):
            continue
        restored: dict[int | str, Any] = {}
        for k, v in mapping.items():
            if isinstance(k, int) and not isinstance(k, bool):
                restored[k] = v
            elif isinstance(k, str) and k.lstrip("-").isdigit():
                restored[int(k)] = v
            else:
                restored[k] = v
        entry[field] = restored
    return entry


def _read_raw_doc(path: Path) -> dict[str, Any] | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    if raw.get("schema_version") != SCHEMA_VERSION or raw.get("platform") != PLATFORM_ID:
        return None
    return raw


def load_shared_targets(
    models: Iterable[str],
    *,
    fingerprint: str,
    cache_path: str | Path | None = None,
    now: float | None = None,
    ttl_s: float = DEFAULT_TTL_S,
) -> dict[str, dict[str, Any]] | None:
    """读取平台共享打分缓存；命中且覆盖全部 `models` 且未过期时返回 `{model: target}`，否则 `None`。"""
    model_list = [str(m) for m in models if m]
    if not model_list or not fingerprint:
        return None
    path = _resolve_cache_path(cache_path)
    doc = _read_raw_doc(path)
    if doc is None:
        return None
    if doc.get("fingerprint") != fingerprint:
        return None
    computed_at = doc.get("computed_at")
    if isinstance(computed_at, bool) or not isinstance(computed_at, (int, float)):
        return None
    comp_f = float(computed_at)
    if not math.isfinite(comp_f):
        return None
    now_ts = time.time() if now is None else float(now)
    age = now_ts - comp_f
    if age < -60.0 or age > float(ttl_s):
        return None
    cached_models = doc.get("models")
    if not isinstance(cached_models, Mapping):
        return None
    out: dict[str, dict[str, Any]] = {}
    for model in model_list:
        entry = cached_models.get(model)
        if not isinstance(entry, Mapping):
            return None
        out[model] = _hydrate_target_entry(entry)
    return out


def save_shared_targets(
    targets_by_model: Mapping[str, Mapping[str, Any]],
    *,
    fingerprint: str,
    cache_path: str | Path | None = None,
    now: float | None = None,
) -> Path:
    """原子合并/落盘平台级打分结论（`mkstemp` + `fsync` + `chmod 0o600` + `os.replace`）。"""
    path = _resolve_cache_path(cache_path)
    now_ts = time.time() if now is None else float(now)
    sanitized_new: dict[str, Any] = {}
    for model, entry in (targets_by_model or {}).items():
        if isinstance(model, str) and model and isinstance(entry, Mapping):
            sanitized_new[model] = _sanitize_value(entry)

    with _CACHE_LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        merged_models: dict[str, Any] = {}
        existing = _read_raw_doc(path)
        if (
            existing is not None
            and existing.get("fingerprint") == fingerprint
            and isinstance(existing.get("models"), Mapping)
        ):
            for m, entry in existing["models"].items():
                if isinstance(m, str) and m and isinstance(entry, Mapping):
                    merged_models[m] = _sanitize_value(entry)
        merged_models.update(sanitized_new)
        doc = {
            "schema_version": SCHEMA_VERSION,
            "platform": PLATFORM_ID,
            "fingerprint": str(fingerprint),
            "computed_at": round(now_ts, 3),
            "models": merged_models,
        }
        payload = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
    return path


def cache_summary(
    cache_path: str | Path | None = None,
    *,
    now: float | None = None,
) -> dict[str, Any]:
    """返回脱敏缓存状态摘要（仅元数据，无凭据/账号信息）。"""
    path = _resolve_cache_path(cache_path)
    if not path.is_file():
        return {
            "path": str(path),
            "exists": False,
            "age_s": None,
            "model_count": 0,
            "fingerprint": None,
        }
    doc = _read_raw_doc(path)
    if doc is None:
        return {
            "path": str(path),
            "exists": True,
            "age_s": None,
            "model_count": 0,
            "fingerprint": None,
        }
    now_ts = time.time() if now is None else float(now)
    computed_at = doc.get("computed_at")
    age_s: float | None = None
    if isinstance(computed_at, (int, float)) and not isinstance(computed_at, bool):
        comp_f = float(computed_at)
        if math.isfinite(comp_f):
            age_s = round(max(0.0, now_ts - comp_f), 1)
    models = doc.get("models")
    fp = doc.get("fingerprint")
    return {
        "path": str(path),
        "exists": True,
        "age_s": age_s,
        "model_count": len(models) if isinstance(models, Mapping) else 0,
        "fingerprint": str(fp)[:16] if isinstance(fp, str) and fp else None,
    }


__all__ = [
    "DEFAULT_SCORE_CACHE_PATH",
    "DEFAULT_TTL_S",
    "PLATFORM_ID",
    "SCHEMA_VERSION",
    "cache_summary",
    "default_score_cache_path",
    "load_shared_targets",
    "save_shared_targets",
    "snapshot_fingerprint",
]
