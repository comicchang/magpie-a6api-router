"""A6API 多机池维护元数据同步层（基于 ~/Dropbox 本地共享目录，纯 stdlib、零网络、一机一文件）。

核心不变量：
1. 严格一机一文件（`peers/<host>.json` + `snapshots/channels.<host>.json`）：每台设备只写自己的分片，
   只读他机分片，天然零 `.sync-conflict-*` 写冲突；
2. 跨进程互斥写（本地非 Dropbox 状态目录 `fcntl.flock`）+ 原子落盘（`*.tmp` → `fsync` → `os.replace`，
   失败自动清理 `.tmp`）+ 忽略嵌套时间戳的业务面零写去重；
3. 零凭据硬守卫：键名黑名单 + 值级密钥正则清洗 + 市场快照公开字段白名单；
4. 池宽与防回声红线：合并他机风控受剩余可用池宽（≥2）约束（缺快照 fail-closed 返回空集）；
   各机仅发布本机一手证据并携带真实源时间戳，绝不洗白陈旧证据或回声复播他机租约；
5. 算法互理解：`algo_version` + 策略常量 `algo_digest` + `features` 显式声明，默认外显告警差异
   （仅在显式 `MAGPIE_A6_PEER_VERSION_GATE=readonly` 时自动降级只读，绝不因单测试机静默冻结生产）；
6. 优雅降级与单测隔离：未装 Dropbox 或 `MAGPIE_A6_PEER_SYNC=0` 静默退回本机；`PYTEST_CURRENT_TEST`
   下未显式设置 `MAGPIE_A6_PEER_SYNC_DIR` 默认不触碰宿主机 `~/Dropbox`。
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import json
import math
import os
import re
import socket
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 2
ALGO_VERSION = 2

DEFAULT_SUBPATH = ("Dropbox", "Config", "a6api-sync")
PEER_ACTIVE_WINDOW_S = 3600.0  # 1 小时内更新过的 peer 视为在线活跃节点
PEER_FUTURE_SKEW_MAX_S = 300.0  # 允许最大时钟超前容忍（5 分钟），超出视为异常时钟拒信
PEER_APPLY_COOLDOWN_S = 300.0  # 同/高版本 peer 5 分钟内真实写过该模型，routine 轮跳过重复写
PEER_SNAPSHOT_FRESH_S = 600.0  # 10 分钟内他机刚刷过市场快照，routine refresh 复用免爬
PEER_RETRY_AFTER_MAX_S = 600.0  # 跨机 429/503 Retry-After 接受上界（防异常时钟长冻结）
PEER_CHANNEL_HEALTH_MAX_AGE_S = 6 * 3600.0
PEER_RECENT_PERF_MAX_AGE_S = 2 * 3600.0
PEER_MEASURED_HITS_MAX_AGE_S = 6 * 3600.0
PEER_SNAPSHOT_MAX_AGE_S = 24 * 3600.0
PEER_POOL_META_MAX_AGE_S = 24 * 3600.0
COLD_OPT_INTERVAL_S = 6 * 3600.0  # 冷池跨机协同定期优化间隔（默认 6 小时，MAGPIE_A6_COLD_OPT_INTERVAL_S 可覆写）
MAX_COLD_OPT_PER_RUN = 3  # 单次例行维护最多顺带优化的冷模型数（错峰防突发 429，MAGPIE_A6_COLD_OPT_MAX_PER_RUN 可覆写）
PEER_REMEDIATION_MAX_AGE_S = 3600.0
PEER_NOTIFY_MAX_AGE_S = 7 * 86400.0
PEER_NOTIFY_MAX_ENTRIES = 256
PEER_MIN_REMAINING_WIDTH = 2

_FORBIDDEN_KEY_FRAGMENTS = (
    "access_token",
    "access-token",
    "access_key",
    "access-key",
    "refresh_token",
    "refresh-token",
    "auth_token",
    "auth-token",
    "auth_cookie",
    "model_token",
    "console_token",
    "api_token",
    "api-token",
    "a6_token",
    "id_token",
    "token_id",
    "a6_key",
    "a6_account",
    "raw_uid",
    "secret",
    "password",
    "passwd",
    "passphrase",
    "cookie",
    "authorization",
    "auth_header",
    "auth-key",
    "api_key",
    "api-key",
    "apikey",
    "x-api-key",
    "x_api_key",
    "x-auth-token",
    "session",
    "console_uid",
    "owner_uid",
    "user_uid",
    "a6_uid",
    "user_id",
    "owner_id",
    "account_id",
    "account_name",
    "account_email",
    "user_email",
    "raw_account",
    "acct_id",
    "credential",
    "creds",
    "bearer",
    "private_key",
    "jwt",
    "email",
    "phone",
    "username",
)
_FORBIDDEN_EXACT_KEYS = frozenset({"uid", "key", "key_id", "account", "acct", "auth", "token", "headers", "pwd"})

_SECRET_VALUE_RE = re.compile(
    r"(?:(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}"
    r"|(?<![A-Za-z0-9])sk-[A-Za-z0-9_-]{12,}"
    r"|(?<![A-Za-z0-9])sk_[a-z]+_[A-Za-z0-9]{12,}"
    r"|(?<![A-Za-z0-9])gh[po]_[A-Za-z0-9]{20,}"
    r"|(?<![A-Za-z0-9])xox[baprs]-[A-Za-z0-9-]{10,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|AIza[0-9A-Za-z_-]{20,}"
    r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}(?:\.[A-Za-z0-9_-]{6,})?"
    r"|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
    r"|(?i:(?:^|(?<=[^A-Za-z0-9]))(?:[a-z0-9-]{1,16}_)?(?:api_key|api-key|apikey|api_token|api-token|access_key|access-key|access_token|refresh_token|refresh-token|auth_token|console_token|model_token|id_token|token_id|authorization|auth|secret|cookie|token|key|password|passwd|pwd|session|account_id|acct_id|user_id|owner_id)[\"']?\s*[:=]\s*[\"']?[^\s&,;\"']{6,}))"
)
_SAFE_SHARD_FILENAME_RE = re.compile(r"^[A-Za-z0-9._-]+\.json$")
_CONFLICT_NAME_RE = re.compile(r"(?:sync-conflict|conflicted|conflict|冲突副本)", re.IGNORECASE)

#: 市场快照公开字段白名单（杜绝自由备注或内部账号字段泄漏，并瘦身同步体积）
_PUBLIC_SNAPSHOT_FIELDS = frozenset({
    "model_name",
    "channel_id",
    "supplier_id",
    "supplier_name",
    "supplier_nickname",
    "description",
    "authenticity_guaranteed",
    "listing_availability",
    "supplier_channel_disabled",
    "user_channel_disabled",
    "observed_at",
    "ratio",
    "realtime_ratio_usd",
    "realtime_ratio_unavailable",
    "input_price_micros",
    "output_price_micros",
    "cache_read_price_micros",
    "cache_write_price_micros",
    "per_request_price_micros",
    "peak_follow",
    "peak_active",
    "peak_multiplier_bps",
    "peak_effective_input_price_micros",
    "peak_effective_output_price_micros",
    "peak_effective_cache_read_price_micros",
    "peak_effective_cache_write_price_micros",
    "peak_next_switch_at",
    "pricing_unit",
    "pricing_currency",
    "charge_type",
    "cache_hit_rate_24h",
    "cache_hit_state",
    "p50_ttft_ms",
    "avg_ttft_ms_24h",
    "recent_p50_ms",
    "throughput_tps",
    "recent_success_rate",
    "success_rate_24h",
    "success_rate_7d",
    "sample_count",
    "calls_24h",
    "success_buckets",
    "last_failure_code",
    "last_failure_at",
    "last_success_at",
    "last_sample_at",
    "circuit_status",
    "cooldown_status",
    "circuit_blocked",
    "sr_24h_state",
    "sr_7d_state",
    "ttft_24h_state",
    "ttft_samples_24h",
})

_WRITE_LOCK = threading.Lock()
_ALGO_MANIFEST_CACHE: dict[str, Any] | None = None


def host_id() -> str:
    """稳定、文件名安全的本机短主机名（可用 `MAGPIE_A6_PEER_HOST` 覆盖）。"""
    from ._compat import env_get

    override = env_get("MAGPIE_A6_PEER_HOST", "DOTAI_A6_PEER_HOST")
    raw = override or ""
    if not raw:
        try:
            raw = socket.gethostname().strip()
        except OSError:
            raw = "unknown"
    short = raw.split(".", 1)[0].strip() or "unknown"
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", short)
    if _CONFLICT_NAME_RE.search(safe):
        safe = _CONFLICT_NAME_RE.sub("node", safe)
    safe = safe.strip("._-")
    return safe[:64] or "unknown"


def account_scope(account_id: str | None = None) -> str:
    """将账号 ID 折叠为非明文、可隔离的作用域键（`default` 或 `acct_<8hex>`）。"""
    aid = (account_id or "").strip().lower()
    if not aid or aid == "default":
        return "default"
    return "acct_" + hashlib.sha256(aid.encode("utf-8")).hexdigest()[:8]


def _real_user_home() -> Path | None:
    """读取操作系统账号表真实家目录（兼容 headless systemd/Magpie 覆写 HOME=service-home 的场景）。"""
    try:
        import pwd

        pw_dir = pwd.getpwuid(os.getuid()).pw_dir
        if pw_dir:
            return Path(pw_dir)
    except Exception:  # noqa: BLE001 — Windows 无 pwd 模块或容器缺 passwd 条目
        pass
    return None


def peer_sync_dir(sync_dir: str | Path | None = None) -> Path | None:
    """解析共享同步根目录；不可用或被关闭时返回 `None`（静默退回纯本机）。"""
    if sync_dir is not None:
        text = str(sync_dir).strip()
        return Path(text).expanduser() if text else None
    from ._compat import env_get

    if env_get("MAGPIE_A6_PEER_SYNC", "DOTAI_A6_PEER_SYNC") == "0":
        return None
    explicit = env_get("MAGPIE_A6_PEER_SYNC_DIR", "DOTAI_A6_PEER_SYNC_DIR")
    if explicit:
        return Path(explicit).expanduser()
    if os.environ.get("PYTEST_CURRENT_TEST"):
        return None
    candidates = [Path.home()]
    real_home = _real_user_home()
    if real_home is not None and real_home != candidates[0]:
        candidates.append(real_home)
    for home_base in candidates:
        dropbox = home_base / DEFAULT_SUBPATH[0]
        if dropbox.is_dir():
            return dropbox.joinpath(*DEFAULT_SUBPATH[1:])
    return None


def cold_opt_interval_s() -> float:
    """读取冷池跨机定期优化间隔（秒；≤0 表示关闭定期冷池优化）。"""
    raw = os.environ.get("MAGPIE_A6_COLD_OPT_INTERVAL_S") or os.environ.get("DOTAI_A6_COLD_OPT_INTERVAL_S")
    if raw is not None and str(raw).strip():
        try:
            val = float(str(raw).strip())
            if math.isfinite(val):
                return max(0.0, val)
        except ValueError:
            pass
    return float(COLD_OPT_INTERVAL_S)


def cold_opt_max_per_run() -> int:
    """读取单次例行维护最多纳入的冷模型数（默认 3）。"""
    raw = os.environ.get("MAGPIE_A6_COLD_OPT_MAX_PER_RUN") or os.environ.get("DOTAI_A6_COLD_OPT_MAX_PER_RUN")
    if raw is not None and str(raw).strip():
        try:
            val = int(str(raw).strip())
            if val >= 0:
                return val
        except ValueError:
            pass
    return int(MAX_COLD_OPT_PER_RUN)


def algo_manifest() -> dict[str, Any]:
    """构建本机确定性算法声明（版本号 + 核心策略常量摘要 + 能力列表），供多机互相理解。"""
    global _ALGO_MANIFEST_CACHE
    if _ALGO_MANIFEST_CACHE is not None:
        return dict(_ALGO_MANIFEST_CACHE)
    spec: dict[str, Any] = {
        "algo_version": ALGO_VERSION,
        "peer_min_remaining_width": PEER_MIN_REMAINING_WIDTH,
    }
    try:
        from . import a6api_pool_ops as _po
        from . import a6api_pool_ops_channel_health as _ch
        from . import channel_ranker as _cr

        spec.update({
            "strict_gates": _po.STRICT_POOL_GATES,
            "stateless_replace_gain": _po.STATELESS_REPLACE_GAIN,
            "pool_soft_max": getattr(_cr, "POOL_SOFT_MAX", None),
            "default_max_spread": getattr(_cr, "DEFAULT_MAX_SPREAD", None),
            "pool_deny_evict_min": _ch.POOL_DENY_EVICT_MIN,
            "local_fail_soft_deny_rate": _ch.LOCAL_FAIL_SOFT_DENY_RATE,
        })
    except Exception:  # noqa: BLE001
        pass
    try:
        from .cli import a6api_route_alert as _ra

        spec.update({
            "multi_circuit_min_errors": _ra.MULTI_CHANNEL_CIRCUIT_MIN_ERRORS,
            "multi_min_remaining_width": _ra.MULTI_CHANNEL_MIN_REMAINING_WIDTH,
            "temp_blacklist_ttl_tiers_s": list(_ra.TEMP_BLACKLIST_TTL_TIERS_S),
            "cold_opt_interval_s": int(COLD_OPT_INTERVAL_S),
        })
    except Exception:  # noqa: BLE001
        pass
    digest = hashlib.sha256(
        json.dumps(spec, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:12]
    features = [
        "multi_channel_circuit_v1",
        "tiered_blacklist_ttl_v1",
        "pool_width_guard_v2",
        "peer_dropbox_sync_v2",
        "account_scoped_meta_v1",
        "peer_alert_dedup_v1",
        "cold_pool_periodic_opt_v1",
    ]
    _ALGO_MANIFEST_CACHE = {
        "algo_version": ALGO_VERSION,
        "algo_digest": digest,
        "features": features,
    }
    return dict(_ALGO_MANIFEST_CACHE)


def _is_forbidden_key(key: str) -> bool:
    low = key.strip().lower()
    if low in _FORBIDDEN_EXACT_KEYS:
        return True
    return any(frag in low for frag in _FORBIDDEN_KEY_FRAGMENTS)


def _as_dict(v: Any) -> dict[str, Any]:
    return v if isinstance(v, dict) else {}


def _as_list(v: Any) -> list[Any]:
    return list(v) if isinstance(v, (list, tuple, set)) else []


def _strip_secrets(obj: Any) -> Any:
    """写前递归清除疑似凭据键（含命中密钥/邮箱正则的键名）、清洗文本值密钥模式并剔除非有限浮点。"""
    if isinstance(obj, dict):
        return {
            str(k): _strip_secrets(v)
            for k, v in obj.items()
            if isinstance(k, str) and not _is_forbidden_key(k) and not _SECRET_VALUE_RE.search(k)
        }
    if isinstance(obj, (list, tuple)):
        return [_strip_secrets(item) for item in obj]
    if isinstance(obj, str):
        return _SECRET_VALUE_RE.sub("<redacted>", obj)
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    return obj


def _is_ignored_filename(name: str) -> bool:
    """严格文件名白名单：仅接受 `[A-Za-z0-9._-]+.json` 且不含临时文件与 Syncthing/Dropbox 中英文冲突标记。"""
    if not name or name.startswith("."):
        return True
    if ".tmp." in name or name.endswith(".tmp.json"):
        return True
    if not _SAFE_SHARD_FILENAME_RE.match(name):
        return True
    if _CONFLICT_NAME_RE.search(name):
        return True
    return False


def _open_lock_file(lock_name: str, *, root: Path | None = None) -> Any:
    """优先使用与 $TMPDIR 及 service-home 无关的固定本机非 Dropbox 目录（<real_home>/.cache/a6api-router），受限时退回 /tmp。

    测试态（`PYTEST_CURRENT_TEST`）下将锁放进测试自己的 `root/.peer-sync.lock`，随 `tmp_path` 自动回收，绝不污染宿主机 `~/.cache/a6api-router/`。
    """
    if os.environ.get("PYTEST_CURRENT_TEST") and root is not None:
        try:
            root.mkdir(parents=True, exist_ok=True)
            return (root / ".peer-sync.lock").open("a+", encoding="utf-8")
        except OSError:
            pass
    candidates: list[Path] = []
    real_home = _real_user_home()
    if real_home is not None:
        candidates.append(real_home / ".cache" / "a6api-router")
    home_cache = Path.home() / ".cache" / "a6api-router"
    if home_cache not in candidates:
        candidates.append(home_cache)
    candidates.append(Path("/tmp"))
    for base in candidates:
        try:
            base.mkdir(parents=True, exist_ok=True)
            return (base / lock_name).open("a+", encoding="utf-8")
        except OSError:
            continue
    return (Path(tempfile.gettempdir()) / lock_name).open("a+", encoding="utf-8")


@contextlib.contextmanager
def _peer_process_lock(root: Path):
    """本地非 Dropbox 目录下的跨进程短锁（不依赖随 launchd/shell 变化的 $TMPDIR），防并发写丢更新。"""
    lock_key = hashlib.sha256(f"{root.resolve()}:{host_id()}".encode("utf-8")).hexdigest()[:12]
    uid = os.getuid() if hasattr(os, "getuid") else 0
    lock_name = f"a6api-peer-sync-{uid}-{lock_key}.lock"
    with _WRITE_LOCK:
        fh = None
        try:
            fh = _open_lock_file(lock_name, root=root)
            try:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            yield
        finally:
            if fh is not None:
                try:
                    import fcntl
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                except (ImportError, OSError):
                    pass
                try:
                    fh.close()
                except OSError:
                    pass


def _atomic_write_json(path: Path, data: Any) -> bool:
    """字节无变化零写 + `*.tmp` 原子替换（异常必清 `.tmp`；禁止非法 NaN/Infinity；损坏旧文件自愈）。"""
    clean = _strip_secrets(data)
    payload = json.dumps(clean, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    try:
        if path.is_file() and path.read_text(encoding="utf-8") == payload:
            return False
    except (OSError, ValueError):
        pass
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        return True
    except BaseException:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass
        if isinstance(sys.exc_info()[1], OSError):
            return False
        raise


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _own_peer_path(root: Path) -> Path:
    return root / "peers" / f"{host_id()}.json"


def _load_own_doc(root: Path) -> dict[str, Any]:
    raw = _read_json(_own_peer_path(root))
    return dict(raw) if isinstance(raw, dict) else {}


def _valid_cid(raw: Any) -> int | None:
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        cid = int(raw)
    except (TypeError, ValueError):
        return None
    return cid if cid > 0 else None


def _valid_num(raw: Any) -> float | None:
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _is_fresh_ts(ts: float | None, now_ts: float, max_age_s: float) -> bool:
    """统一新鲜度与未来时钟偏斜守卫：拒绝过老或超前 >5min 的异常时间戳。"""
    if ts is None or ts <= 0:
        return False
    if ts - now_ts > PEER_FUTURE_SKEW_MAX_S:
        return False
    return (now_ts - ts) <= float(max_age_s)


def _strip_Volatile_ts(obj: Any) -> Any:
    """递归剥离纯时间戳元数据键，仅用于判断业务内容是否真正变化（防止零变抖动写盘）。"""
    if isinstance(obj, dict):
        return {
            k: _strip_Volatile_ts(v)
            for k, v in obj.items()
            if k not in ("updated_at", "observed_at", "model_ts", "overcharge_model_ts", "schema_version", "host")
        }
    if isinstance(obj, list):
        return [_strip_Volatile_ts(x) for x in obj]
    return obj


def _model_ts_jumped(before_doc: dict[str, Any], after_doc: dict[str, Any], *, min_delta_s: float = 600.0) -> bool:
    """当真实源文件更新导致任一模型的源时间戳前进 ≥ min_delta_s 时返回 True，及时刷新新鲜度且无高频抖动。"""
    for sec_name in ("channel_health", "recent_perf", "measured_hits"):
        b_sec = before_doc.get(sec_name)
        a_sec = after_doc.get(sec_name)
        if not isinstance(a_sec, dict):
            continue
        for ts_key in ("model_ts", "overcharge_model_ts"):
            a_mts = a_sec.get(ts_key)
            if not isinstance(a_mts, dict):
                continue
            b_mts = b_sec.get(ts_key) if isinstance(b_sec, dict) and isinstance(b_sec.get(ts_key), dict) else {}
            for m, new_t in a_mts.items():
                nt = _valid_num(new_t)
                if nt is None:
                    continue
                ot = _valid_num(b_mts.get(m))
                if ot is None or (nt - ot) >= min_delta_s:
                    return True
    return False


def _prune_unavailable(raw_map: Any, now_ts: float) -> dict[str, dict[str, dict[str, Any]]]:
    out: dict[str, dict[str, dict[str, Any]]] = {}
    if not isinstance(raw_map, dict):
        return out
    for model, entries in raw_map.items():
        if not isinstance(model, str) or not model or not isinstance(entries, dict):
            continue
        kept: dict[str, dict[str, Any]] = {}
        for raw_cid, info in entries.items():
            cid = _valid_cid(raw_cid)
            if cid is None:
                continue
            if isinstance(info, (int, float)) and not isinstance(info, bool):
                exp = float(info)
                meta: dict[str, Any] = {"expires_at": round(exp, 3)}
            elif isinstance(info, dict):
                exp_val = _valid_num(info.get("expires_at"))
                if exp_val is None:
                    continue
                exp = exp_val
                meta = {"expires_at": round(exp, 3)}
                reason = str(info.get("reason") or "").strip()
                if reason:
                    meta["reason"] = reason[:80]
                errs = _valid_num(info.get("errors"))
                if errs is not None and errs > 0:
                    meta["errors"] = int(errs)
                stks = _valid_num(info.get("strikes"))
                if stks is not None and stks > 0:
                    meta["strikes"] = int(stks)
            else:
                continue
            # 拒绝异常超长未来 TTL（>24h）
            if now_ts < exp <= now_ts + 24 * 3600.0:
                kept[str(cid)] = meta
        if kept:
            out[model] = kept
    return out


def _update_own_doc(
    mutator: Any,
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    root = peer_sync_dir(sync_dir)
    if root is None:
        return False
    now_ts = time.time() if now is None else float(now)
    manifest = algo_manifest()
    with _peer_process_lock(root):
        doc = _load_own_doc(root)
        before_snapshot = {
            k: copy.deepcopy(v)
            for k, v in doc.items()
            if k in ("channel_health", "recent_perf", "measured_hits")
        }
        before_cmp = _strip_Volatile_ts(doc)
        doc["unavailable"] = _prune_unavailable(doc.get("unavailable"), now_ts)
        mutator(doc, now_ts)
        doc["algo_version"] = manifest["algo_version"]
        doc["algo_digest"] = manifest["algo_digest"]
        doc["features"] = list(manifest["features"])
        after_cmp = _strip_Volatile_ts(doc)
        last_upd = _valid_num(doc.get("updated_at")) or 0.0
        heartbeat_due = (now_ts - last_upd) >= 600.0
        ts_renewed = _model_ts_jumped(before_snapshot, doc, min_delta_s=600.0)
        if after_cmp == before_cmp and not heartbeat_due and not ts_renewed:
            return False
        doc["schema_version"] = SCHEMA_VERSION
        doc["host"] = host_id()
        doc["updated_at"] = round(now_ts, 3)
        return _atomic_write_json(_own_peer_path(root), doc)


def iter_peer_docs(
    *,
    exclude_self: bool = True,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> list[dict[str, Any]]:
    """读取全部有效 peer 分片（跳过本机、临时文件、Syncthing/Dropbox 冲突副本、文件名与 host 不符及损坏 JSON）。"""
    root = peer_sync_dir(sync_dir)
    if root is None:
        return []
    peers_dir = root / "peers"
    if not peers_dir.is_dir():
        return []
    me = host_id()
    now_guard = time.time() if now is None else float(now)
    by_host: dict[str, tuple[float, dict[str, Any]]] = {}
    try:
        entries = sorted(peers_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    for path in entries:
        if not path.is_file() or _is_ignored_filename(path.name):
            continue
        file_host = path.stem.strip()
        if not file_host or file_host.endswith(".tmp") or ".tmp." in file_host:
            continue
        doc = _read_json(path)
        if not isinstance(doc, dict):
            continue
        raw_host = doc.get("host")
        # 严格要求显式自声明 host 且与文件名一致，防止缺失 host 的散落 JSON 或异名文件冒名混入
        if not isinstance(raw_host, str) or raw_host.strip() != file_host:
            continue
        peer_host = file_host
        if exclude_self and peer_host == me:
            continue
        doc = dict(doc)
        doc["host"] = peer_host
        upd = _valid_num(doc.get("updated_at")) or 0.0
        # 异常超前未来时间戳的分片不得遮蔽同 host 的正常分片
        upd_rank = -1.0 if (upd - now_guard > PEER_FUTURE_SKEW_MAX_S and upd > 0 and now_guard > 0) else upd
        cur = by_host.get(peer_host)
        if cur is None or upd_rank >= cur[0]:
            by_host[peer_host] = (upd_rank, doc)
    return [by_host[h][1] for h in sorted(by_host)]


class PeerFrame:
    """单轮 plan/apply 共享的一致性内存帧：一次读盘、全轮复用，防中途状态撕裂与重复读盘。"""

    def __init__(self, docs: list[dict[str, Any]], *, now: float, sync_dir: Path | None) -> None:
        self.docs = docs
        self.now = float(now)
        self.sync_dir = sync_dir


def load_peer_frame(
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> PeerFrame:
    root = peer_sync_dir(sync_dir)
    now_ts = time.time() if now is None else float(now)
    docs = iter_peer_docs(exclude_self=True, now=now_ts, sync_dir=root) if root is not None else []
    return PeerFrame(docs, now=now_ts, sync_dir=root)


def _docs_for(frame: PeerFrame | None, sync_dir: str | Path | None) -> list[dict[str, Any]]:
    if frame is not None:
        return frame.docs
    return iter_peer_docs(exclude_self=True, sync_dir=sync_dir)


# ── 1. 算法互理解与版本检测 ───────────────────────────────────────────────────


def higher_version_peer(
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
    active_window_s: float = PEER_ACTIVE_WINDOW_S,
    local_version: int = ALGO_VERSION,
    frame: PeerFrame | None = None,
) -> dict[str, Any] | None:
    """若存在活跃的高版本 peer，返回版本最高者。"""
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    best: dict[str, Any] | None = None
    best_ver = int(local_version)
    for doc in _docs_for(frame, sync_dir):
        upd = _valid_num(doc.get("updated_at"))
        ver_num = _valid_num(doc.get("algo_version"))
        if ver_num is None or not _is_fresh_ts(upd, now_ts, active_window_s):
            continue
        ver = int(ver_num)
        if ver > best_ver:
            best_ver = ver
            best = {
                "host": doc["host"],
                "algo_version": ver,
                "algo_digest": str(doc.get("algo_digest") or ""),
                "updated_at": upd,
                "age_s": int(max(0.0, now_ts - float(upd))),
            }
    return best


def algo_drift_peers(
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
    active_window_s: float = PEER_ACTIVE_WINDOW_S,
    frame: PeerFrame | None = None,
) -> list[dict[str, Any]]:
    """列出与本机 `algo_version` 或策略常量 `algo_digest` 不一致的在线活跃 peer。"""
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    mine = algo_manifest()
    drifted: list[dict[str, Any]] = []
    for doc in _docs_for(frame, sync_dir):
        upd = _valid_num(doc.get("updated_at"))
        if not _is_fresh_ts(upd, now_ts, active_window_s):
            continue
        p_ver = int(_valid_num(doc.get("algo_version")) or 0)
        p_dig = str(doc.get("algo_digest") or "")
        if p_ver != mine["algo_version"] or (p_dig and p_dig != mine["algo_digest"]):
            drifted.append({
                "host": doc["host"],
                "algo_version": p_ver,
                "algo_digest": p_dig,
                "age_s": int(max(0.0, now_ts - float(upd))),
            })
    return drifted


def version_gate_enforces_readonly() -> bool:
    """默认仅外显告警（防单测试机静默冻结生产，符合 REDBOOK §5.4）；显式配置 `readonly` 才强制只读。"""
    from ._compat import env_get

    mode = (env_get("MAGPIE_A6_PEER_VERSION_GATE", "DOTAI_A6_PEER_VERSION_GATE") or "warn").strip().lower()
    return mode in ("readonly", "enforce", "strict", "1")


# ── 2. 风控与实测质量证据共享 ─────────────────────────────────────────────────


def eligible_channel_ids_from_rows(
    rows: list[dict[str, Any]],
    model: str,
    *,
    measured_hit: Any = None,
) -> set[int]:
    """从快照/live 行提取该模型真正可进池的健康候选集合（与 `member_target` 完全同源：全量 evidence_rows 基线 + 实测缓存叠加 + rank_candidates）。"""
    from . import a6api_measured_hits as _mh
    from . import a6api_pool_gates as _pg
    from . import a6api_pool_gates_evidence as _pge
    from . import a6api_pool_ops_channel_health as _ch_health
    from . import channel_ranker as _cr
    from . import latency_gate as _lg

    raw_model_rows = [r for r in rows if isinstance(r, dict) and r.get("model_name") == model]
    if not raw_model_rows:
        return set()
    # 兼容裸 `{"hits": {model: {cid: val}}}`、含 `missing` 的部分字典与完整 measured_hit 报告
    norm_mh = measured_hit
    if (
        isinstance(measured_hit, dict)
        and isinstance(measured_hit.get("hits"), dict)
        and not any(k in measured_hit for k in ("groups", "skipped", "min_events"))
    ):
        if isinstance(measured_hit.get("missing"), dict) and measured_hit["missing"]:
            norm_mh = {**measured_hit, "groups": [], "skipped": {}, "min_events": 0}
        else:
            norm_mh = measured_hit["hits"]
    evidence_rows = raw_model_rows
    if norm_mh is not None:
        try:
            evidence_rows, _ = _mh.overlay_cache_rates(raw_model_rows, model, norm_mh)
        except Exception:  # noqa: BLE001
            evidence_rows = raw_model_rows

    banned = _cr.short_context_excluded(model)
    injected = _cr.prompt_injected_excluded(model)
    model_rows: list[dict[str, Any]] = []
    for row in evidence_rows:
        cid = _valid_cid(row.get("channel_id"))
        if cid is None or cid in banned or cid in injected:
            continue
        if row.get("supplier_channel_disabled") or row.get("user_channel_disabled"):
            continue
        if row.get("listing_availability", 1) not in (1, True):
            continue
        if _ch_health.is_circuit_blocked(row):
            continue
        if _pg._low_success_exclusion(row):
            continue
        if not _pge._row_pool_healthy(row, frozenset()):
            continue
        if _ch_health._is_cache_collapsed(row):
            continue
        desc = row.get("description")
        if _cr.bait_description(desc) or _cr.prompt_inject_description(desc):
            continue
        raw_ttft = _valid_num(row.get("p50_ttft_ms"))
        raw_rec_ttft = _valid_num(row.get("recent_p50_ms"))
        # <=0 视作无样本哨兵，回退检查 avg_ttft_ms_24h >= 30s 兜底
        ttft = raw_ttft if (raw_ttft is not None and raw_ttft > 0) else None
        rec_ttft = raw_rec_ttft if (raw_rec_ttft is not None and raw_rec_ttft > 0) else None
        avg_ttft = _valid_num(row.get("avg_ttft_ms_24h")) if (ttft is None and rec_ttft is None) else None
        if (
            (ttft is not None and ttft >= 30_000.0)
            or (rec_ttft is not None and rec_ttft >= 30_000.0)
            or (avg_ttft is not None and avg_ttft >= 30_000.0)
        ):
            continue
        model_rows.append(row)

    if not model_rows:
        return set()

    # 对齐 a6api_pool_gates._member_candidate_rows 单边低流量准入门槛，防止极低并发小渠道虚增池宽
    pos_calls = [
        float(r["calls_24h"]) for r in evidence_rows
        if isinstance(r.get("calls_24h"), (int, float))
        and not isinstance(r.get("calls_24h"), bool)
        and r["calls_24h"] > 0
    ]
    if len(pos_calls) >= 5:
        p50_calls = float(statistics.median(pos_calls))
        if p50_calls >= 200.0:
            min_calls_floor = max(50.0, min(300.0, p50_calls * 0.05))
            active_vol = [
                row for row in model_rows
                if not (
                    isinstance(row.get("calls_24h"), (int, float))
                    and not isinstance(row.get("calls_24h"), bool)
                    and float(row["calls_24h"]) < min_calls_floor
                )
            ]
            if len(active_vol) >= PEER_MIN_REMAINING_WIDTH:
                model_rows = active_vol

    # 在未过滤的全量 evidence_rows 上判断是否具备定价 schema（防止定价行全死后残余无价垃圾行绕过 rank_candidates）
    has_pricing_schema = any(
        r.get("pricing_currency") is not None
        or r.get("input_price_micros") is not None
        or r.get("pricing_unit") is not None
        or r.get("realtime_ratio_usd") is not None
        or r.get("ratio") is not None
        for r in evidence_rows
    )
    if has_pricing_schema:
        try:
            stats_full = _lg.model_baseline(evidence_rows, model)
            ranked_full = _cr.rank_candidates(model_rows, baseline=stats_full, shrink_cache=False)
            eligible = {int(c.channel_id) for c in ranked_full if c.eligible and _valid_cid(c.channel_id) is not None}
            if len(model_rows) != len(evidence_rows):
                # 同步以纯干净健康行 model_rows 重算基线并取交集：
                # 既与 member_target 同源不虚高，又防死/禁用/诱饵/注入/缓存坍缩/30s+ 便宜慢渠道污染基线虚增池宽
                stats_clean = _lg.model_baseline(model_rows, model)
                ranked_clean = _cr.rank_candidates(model_rows, baseline=stats_clean, shrink_cache=False)
                eligible &= {int(c.channel_id) for c in ranked_clean if c.eligible and _valid_cid(c.channel_id) is not None}
            return eligible
        except Exception:  # noqa: BLE001 — fail-closed，不放行未校验池宽
            return set()

    return {cid for r in model_rows for cid in (_valid_cid(r.get("channel_id")),) if cid is not None}


def publish_unavailable(
    model: str,
    channel_id: int,
    *,
    expires_at: float,
    reason: str = "",
    errors: int = 0,
    strikes: int = 0,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """将本机单条渠道临时风控/不可用记录镜像到本机 peer 分片。"""
    cid = _valid_cid(channel_id)
    exp = _valid_num(expires_at)
    if not model or cid is None or exp is None:
        return False

    def _mutate(doc: dict[str, Any], now_ts: float) -> None:
        if exp <= now_ts:
            return
        unavail = doc.get("unavailable")
        if not isinstance(unavail, dict):
            unavail = {}
            doc["unavailable"] = unavail
        m_map = unavail.get(model)
        if not isinstance(m_map, dict):
            m_map = {}
            unavail[model] = m_map
        entry: dict[str, Any] = {"expires_at": round(min(exp, now_ts + 24 * 3600.0), 3)}
        if reason:
            entry["reason"] = str(reason).strip()[:80]
        err_n = _valid_num(errors)
        if err_n is not None and err_n > 0:
            entry["errors"] = int(err_n)
        stk_n = _valid_num(strikes)
        if stk_n is not None and stk_n > 0:
            entry["strikes"] = int(stk_n)
        m_map[str(cid)] = entry

    return _update_own_doc(_mutate, now=now, sync_dir=sync_dir)


def peer_unavailable_channels(
    model: str | None,
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> dict[int, dict[str, Any]]:
    """汇聚全部他机未过期风控渠道：`{cid: {expires_at, errors, reasons, hosts}}`。"""
    if not model:
        return {}
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    merged: dict[int, dict[str, Any]] = {}
    for doc in _docs_for(frame, sync_dir):
        if not _is_fresh_ts(_valid_num(doc.get("updated_at")), now_ts, PEER_ACTIVE_WINDOW_S * 24):
            continue
        unavail = _prune_unavailable(doc.get("unavailable"), now_ts)
        entries = unavail.get(model)
        if not entries:
            continue
        peer_host = doc["host"]
        for raw_cid, meta in entries.items():
            cid = _valid_cid(raw_cid)
            if cid is None:
                continue
            exp = float(meta["expires_at"])
            errs = int(meta.get("errors") or 1)
            reason = str(meta.get("reason") or "").strip()
            cur = merged.get(cid)
            if cur is None:
                merged[cid] = {
                    "expires_at": exp,
                    "errors": errs,
                    "reasons": [reason] if reason else [],
                    "hosts": [peer_host],
                }
            else:
                cur["expires_at"] = max(cur["expires_at"], exp)
                cur["errors"] += errs
                if reason and reason not in cur["reasons"]:
                    cur["reasons"].append(reason)
                if peer_host not in cur["hosts"]:
                    cur["hosts"].append(peer_host)
    return merged


def select_pool_safe_peer_denies(
    peer_entries: dict[int, dict[str, Any]],
    *,
    eligible_ids: set[int] | None,
    local_denied: set[int],
    min_remaining_width: int = PEER_MIN_REMAINING_WIDTH,
) -> set[int]:
    """合并他机风控渠道时执行剩余池宽护栏（缺候选快照 fail-closed 返回空集，绝不盲目打穿窄池）。"""
    if not peer_entries or not eligible_ids:
        return set()
    remaining = set(eligible_ids) - set(local_denied)
    ordered = sorted(
        peer_entries.items(),
        key=lambda kv: (-int(kv[1].get("errors") or 0), -float(kv[1].get("expires_at") or 0.0), kv[0]),
    )
    accepted: set[int] = set()
    for cid, _meta in ordered:
        if cid in local_denied:
            continue
        if cid in remaining:
            if len(remaining) - 1 >= int(min_remaining_width):
                remaining.remove(cid)
                accepted.add(cid)
        else:
            if len(remaining) >= int(min_remaining_width):
                accepted.add(cid)
    return accepted


def publish_evidence(
    *,
    channel_health: dict[str, Any] | None = None,
    channel_health_ts: float | None = None,
    channel_health_model_ts: dict[str, float] | None = None,
    recent_perf: dict[str, Any] | None = None,
    recent_perf_ts: float | None = None,
    recent_perf_model_ts: dict[str, float] | None = None,
    overcharge_ts: float | None = None,
    overcharge_model_ts: dict[str, float] | None = None,
    measured_hits: dict[str, Any] | None = None,
    measured_hits_ts: float | None = None,
    measured_hits_model_ts: dict[str, float] | None = None,
    scoped_models: list[str] | set[str] | None = None,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """发布本机一手聚合质量证据：按 `scoped_models` 增量合并且逐模型独立记账 `model_ts`，
    更新模型 B 绝不会将模型 A 已过期的旧证据洗白复活；源文件真实更新时持续坏渠道可正常续期。"""
    if channel_health is None and recent_perf is None and measured_hits is None:
        return False
    scope_set = {str(m) for m in scoped_models if m} if scoped_models is not None else None

    def _merge_scoped(old_map: Any, new_map: dict[str, Any]) -> dict[str, Any]:
        if scope_set is None or not isinstance(old_map, dict):
            return dict(new_map)
        merged = {str(m): v for m, v in old_map.items() if isinstance(m, str) and m not in scope_set}
        merged.update(new_map)
        return merged

    def _within_decay_eps(prev_m: Any, inner: dict[str, float]) -> bool:
        if not isinstance(prev_m, dict) or set(prev_m.keys()) != set(inner.keys()):
            return False
        for k, v in inner.items():
            pv = _valid_num(prev_m.get(k))
            if pv is None or abs(float(v) - pv) >= 0.02:
                return False
        return True

    def _next_model_ts(
        old_sec: dict[str, Any],
        active_models: set[str],
        changed_models: set[str],
        per_model_ts: dict[str, float] | None,
        section_ts: float | None,
        now_ts: float,
        *,
        mts_key: str = "model_ts",
        allow_now_fallback: bool = True,
    ) -> dict[str, float]:
        old_mts = _as_dict(old_sec.get(mts_key))
        # 仅在纯 v1 遗留段（不含独立分轨 key）时兼容 updated_at，绝不借用他轨（如 slow_denied）model_ts
        old_sec_ts = _valid_num(old_sec.get("updated_at")) if mts_key not in old_sec else None
        out_ts: dict[str, float] = {}
        for m in sorted(active_models):
            prev_t = _valid_num(old_mts.get(m))
            if prev_t is None and old_sec_ts is not None:
                prev_t = old_sec_ts
            if scope_set is not None and m not in scope_set:
                # 非本次作用域模型：严格保留原时间戳，绝不随他模刷新
                if prev_t is not None:
                    out_ts[m] = round(prev_t, 3)
                continue
            explicit_m_ts = _valid_num((per_model_ts or {}).get(m))
            if explicit_m_ts is not None and explicit_m_ts > 0:
                out_ts[m] = round(explicit_m_ts, 3)
            elif section_ts is not None and section_ts > 0:
                # 严格跟随真实源文件的生成/修改时间戳（陈旧文件仍保陈旧时间，真更新文件可为持续坏渠道续期）
                out_ts[m] = round(float(section_ts), 3)
            elif allow_now_fallback and (m in changed_models or prev_t is None):
                out_ts[m] = round(now_ts, 3)
            elif prev_t is not None:
                out_ts[m] = round(prev_t, 3)
        return out_ts

    def _mutate(doc: dict[str, Any], now_ts: float) -> None:
        if channel_health is not None:
            old_ch = _as_dict(doc.get("channel_health"))
            old_ch_deny = _as_dict(old_ch.get("deny"))
            old_ch_soft = _as_dict(old_ch.get("soft_deny"))
            old_ch_pen = _as_dict(old_ch.get("penalties"))
            in_deny = {
                str(m): sorted({int(c) for c in _as_list(cids) if _valid_cid(c) is not None})
                for m, cids in _as_dict(channel_health.get("deny")).items()
                if _as_list(cids)
            }
            in_soft = {
                str(m): sorted({int(c) for c in _as_list(cids) if _valid_cid(c) is not None})
                for m, cids in _as_dict(channel_health.get("soft_deny")).items()
                if _as_list(cids)
            }
            in_pen = {
                str(m): {
                    str(int(c)): round(float(v), 4)
                    for c, v in _as_dict(mults).items()
                    if _valid_cid(c) is not None and (_valid_num(v) or 0.0) > 1.0
                }
                for m, mults in _as_dict(channel_health.get("penalties")).items()
                if _as_dict(mults)
            }
            new_ch = {
                "deny": _merge_scoped(old_ch_deny, {m: v for m, v in in_deny.items() if v}),
                "soft_deny": _merge_scoped(old_ch_soft, {m: v for m, v in in_soft.items() if v}),
                "penalties": _merge_scoped(old_ch_pen, {m: v for m, v in in_pen.items() if v}),
            }
            active_m = set(new_ch["deny"]) | set(new_ch["soft_deny"]) | set(new_ch["penalties"])
            changed_m = {
                m for m in active_m
                if (
                    old_ch_deny.get(m) != new_ch["deny"].get(m)
                    or old_ch_soft.get(m) != new_ch["soft_deny"].get(m)
                    or old_ch_pen.get(m) != new_ch["penalties"].get(m)
                )
            }
            mts = _next_model_ts(old_ch, active_m, changed_m, channel_health_model_ts, channel_health_ts, now_ts)
            doc["channel_health"] = {"model_ts": mts, **new_ch}

        if recent_perf is not None:
            old_rp = _as_dict(doc.get("recent_perf"))
            old_rp_slow = _as_dict(old_rp.get("slow_denied"))
            old_rp_over = _as_dict(old_rp.get("overcharge_denied"))
            old_rp_mult = _as_dict(old_rp.get("multipliers"))
            in_slow = {
                str(m): sorted({int(c) for c in _as_list(cids) if _valid_cid(c) is not None})
                for m, cids in _as_dict(recent_perf.get("slow_denied")).items()
                if _as_list(cids)
            }
            in_over = {
                str(m): sorted({int(c) for c in _as_list(cids) if _valid_cid(c) is not None})
                for m, cids in _as_dict(recent_perf.get("overcharge_denied")).items()
                if _as_list(cids)
            }
            in_mult = {
                str(m): {
                    str(int(c)): round(float(v), 4)
                    for c, v in _as_dict(mults).items()
                    if _valid_cid(c) is not None and (_valid_num(v) or 0.0) > 1.0
                }
                for m, mults in _as_dict(recent_perf.get("multipliers")).items()
                if _as_dict(mults)
            }
            new_rp = {
                "slow_denied": _merge_scoped(old_rp_slow, {m: v for m, v in in_slow.items() if v}),
                "overcharge_denied": _merge_scoped(old_rp_over, {m: v for m, v in in_over.items() if v}),
                "multipliers": _merge_scoped(old_rp_mult, {m: v for m, v in in_mult.items() if v}),
            }
            slow_active = set(new_rp["slow_denied"]) | set(new_rp["multipliers"])
            slow_changed = {
                m for m in slow_active
                if (
                    old_rp_slow.get(m) != new_rp["slow_denied"].get(m)
                    or old_rp_mult.get(m) != new_rp["multipliers"].get(m)
                )
            }
            over_active = set(new_rp["overcharge_denied"])
            over_changed = {
                m for m in over_active
                if old_rp_over.get(m) != new_rp["overcharge_denied"].get(m)
            }
            # slow/multipliers 严格跟随 charge_snapshot 源时间，overcharge_denied 独立跟随 verdicts.json 源时间，绝不互相借壳洗白
            allow_now_over = (overcharge_ts is None and overcharge_model_ts is None and recent_perf_ts is None)
            mts = _next_model_ts(old_rp, slow_active, slow_changed, recent_perf_model_ts, recent_perf_ts, now_ts)
            over_mts = _next_model_ts(
                old_rp, over_active, over_changed, overcharge_model_ts, overcharge_ts, now_ts,
                mts_key="overcharge_model_ts",
                allow_now_fallback=allow_now_over,
            )
            doc["recent_perf"] = {"model_ts": mts, "overcharge_model_ts": over_mts, **new_rp}

        if measured_hits is not None:
            old_mh = _as_dict(doc.get("measured_hits"))
            old_hits_map = _as_dict(old_mh.get("hits"))
            hits_new: dict[str, dict[str, float]] = {}
            for m, cmap in _as_dict(measured_hits.get("hits")).items():
                if not isinstance(m, str) or not m or not isinstance(cmap, dict):
                    continue
                inner = {
                    str(int(c)): round(float(v), 2)
                    for c, v in cmap.items()
                    if _valid_cid(c) is not None and (_valid_num(v) is not None) and 0.0 <= float(v) <= 1.0
                }
                if not inner:
                    continue
                # 实测命中率带 3h 指数衰减：同集合且各渠道变化 < 0.02（2%）视作衰减噪声，保留旧值与旧 model_ts 防持续刷盘与洗白
                prev_m = old_hits_map.get(m)
                if _within_decay_eps(prev_m, inner):
                    hits_new[m] = {k: round(float(prev_m[k]), 2) for k in inner}
                else:
                    hits_new[m] = inner
            hits_clean = _merge_scoped(old_hits_map, hits_new)
            active_m = set(hits_clean)
            changed_m = {m for m in active_m if old_hits_map.get(m) != hits_clean.get(m)}
            # 调用方显式传入 measured_hits_model_ts dict（即便空）时严禁为无事件时间戳模型回退 now_ts 洗白
            allow_now_mh = measured_hits_model_ts is None
            mts = _next_model_ts(
                old_mh, active_m, changed_m, measured_hits_model_ts, measured_hits_ts, now_ts,
                allow_now_fallback=allow_now_mh,
            )
            if not allow_now_mh:
                hits_clean = {m: cmap for m, cmap in hits_clean.items() if m in mts}
            doc["measured_hits"] = {"model_ts": mts, "hits": hits_clean}

    return _update_own_doc(_mutate, now=now, sync_dir=sync_dir)


def _section_model_ts(sec: dict[str, Any], model: str, *, key: str = "model_ts") -> float | None:
    """读取证据段内某模型的源时间戳（严格按轨道读取，绝不借壳他轨 model_ts 或 doc 心跳）。"""
    if key in sec:
        mts = sec.get(key)
        return _valid_num(mts.get(model)) if isinstance(mts, dict) else None
    if key != "model_ts" and "model_ts" in sec:
        # 已有分模型 model_ts 轨道但无指定轨道（如旧分片无 overcharge_model_ts）时，绝不跨轨借用 slow_denied 时间戳
        return None
    return _valid_num(sec.get("updated_at"))


def peer_channel_health(
    model: str | None,
    *,
    now: float | None = None,
    max_age_s: float = PEER_CHANNEL_HEALTH_MAX_AGE_S,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> tuple[set[int], dict[int, float], set[int]]:
    """合并他机新鲜 `channel_health`：返回 `(deny, penalties, soft_deny)`（逐模型时间戳，不借心跳永生）。"""
    if not model:
        return set(), {}, set()
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    deny: set[int] = set()
    penalties: dict[int, float] = {}
    soft_deny: set[int] = set()
    for doc in _docs_for(frame, sync_dir):
        sec = doc.get("channel_health")
        if not isinstance(sec, dict):
            continue
        ts = _section_model_ts(sec, model)
        if not _is_fresh_ts(ts, now_ts, max_age_s):
            continue
        for raw_cid in _as_list(_as_dict(sec.get("deny")).get(model)):
            cid = _valid_cid(raw_cid)
            if cid is not None:
                deny.add(cid)
        for raw_cid in _as_list(_as_dict(sec.get("soft_deny")).get(model)):
            cid = _valid_cid(raw_cid)
            if cid is not None:
                soft_deny.add(cid)
        raw_p = _as_dict(sec.get("penalties")).get(model)
        if isinstance(raw_p, dict):
            for raw_cid, raw_mult in raw_p.items():
                cid = _valid_cid(raw_cid)
                mult = _valid_num(raw_mult)
                if cid is not None and mult is not None and mult > penalties.get(cid, 1.0):
                    penalties[cid] = mult
    return deny, penalties, soft_deny


def peer_recent_perf(
    model: str | None,
    *,
    now: float | None = None,
    max_age_s: float = PEER_RECENT_PERF_MAX_AGE_S,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> tuple[set[int], set[int], dict[int, float]]:
    """合并他机新鲜 `recent_perf`：返回 `(slow_denied, overcharge_denied, multipliers)`（逐模型时间戳）。"""
    if not model:
        return set(), set(), {}
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    slow: set[int] = set()
    overcharge: set[int] = set()
    mults: dict[int, float] = {}
    for doc in _docs_for(frame, sync_dir):
        sec = doc.get("recent_perf")
        if not isinstance(sec, dict):
            continue
        ts = _section_model_ts(sec, model)
        if _is_fresh_ts(ts, now_ts, max_age_s):
            for raw_cid in _as_list(_as_dict(sec.get("slow_denied")).get(model)):
                cid = _valid_cid(raw_cid)
                if cid is not None:
                    slow.add(cid)
            raw_m = _as_dict(sec.get("multipliers")).get(model)
            if isinstance(raw_m, dict):
                for raw_cid, raw_mult in raw_m.items():
                    cid = _valid_cid(raw_cid)
                    mult = _valid_num(raw_mult)
                    if cid is not None and mult is not None and mult > mults.get(cid, 1.0):
                        mults[cid] = mult
        over_ts = _section_model_ts(sec, model, key="overcharge_model_ts")
        if _is_fresh_ts(over_ts, now_ts, max_age_s):
            for raw_cid in _as_list(_as_dict(sec.get("overcharge_denied")).get(model)):
                cid = _valid_cid(raw_cid)
                if cid is not None:
                    overcharge.add(cid)
    return slow, overcharge, mults


def peer_measured_hits(
    models: list[str] | set[str] | None = None,
    *,
    now: float | None = None,
    max_age_s: float = PEER_MEASURED_HITS_MAX_AGE_S,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> dict[str, dict[int, float]]:
    """合并他机新鲜实测缓存命中率（逐模型时间戳，永不借 doc 心跳续命）。"""
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    wanted = set(models) if models is not None else None
    best: dict[tuple[str, int], tuple[float, float]] = {}
    for doc in _docs_for(frame, sync_dir):
        sec = doc.get("measured_hits")
        if not isinstance(sec, dict):
            continue
        hits_map = sec.get("hits")
        if not isinstance(hits_map, dict):
            continue
        for m, cmap in hits_map.items():
            if not isinstance(m, str) or (wanted is not None and m not in wanted) or not isinstance(cmap, dict):
                continue
            ts = _section_model_ts(sec, m)
            if not _is_fresh_ts(ts, now_ts, max_age_s):
                continue
            for raw_cid, raw_hit in cmap.items():
                cid = _valid_cid(raw_cid)
                hit = _valid_num(raw_hit)
                if cid is None or hit is None or not (0.0 <= hit <= 1.0):
                    continue
                cur = best.get((m, cid))
                if cur is None or float(ts) > cur[0]:
                    best[(m, cid)] = (float(ts), hit)
    out: dict[str, dict[int, float]] = {}
    for (m, cid), (_ts, hit) in best.items():
        out.setdefault(m, {})[cid] = hit
    return out


# ── 3. 池维护元数据（按账号作用域隔离的写协调 / 429 退避 / 热模型 / 池价格） ────


def publish_pool_meta(
    updates: dict[str, dict[str, Any]],
    *,
    account_id: str | None = None,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """增量合并本机各模型的池维护元数据（写时间与 429 退避按 `account_scope` 严格隔离）。"""
    if not updates:
        return False
    scope = account_scope(account_id)

    def _mutate(doc: dict[str, Any], now_ts: float) -> None:
        pool_meta = doc.get("pool_meta")
        if not isinstance(pool_meta, dict):
            pool_meta = {}
        cleaned: dict[str, dict[str, Any]] = {}
        for m, info in pool_meta.items():
            if not isinstance(m, str) or not isinstance(info, dict):
                continue
            stamps = [
                _valid_num(info.get("last_applied_at")) or 0.0,
                _valid_num(info.get("hot_until")) or 0.0,
                _valid_num(info.get("observed_at")) or 0.0,
                _valid_num(info.get("retry_after_until")) or 0.0,
            ]
            raw_scopes = info.get("scopes")
            for s_info in (raw_scopes.values() if isinstance(raw_scopes, dict) else ()):
                if isinstance(s_info, dict):
                    stamps.append(_valid_num(s_info.get("last_applied_at")) or 0.0)
                    stamps.append(_valid_num(s_info.get("last_cold_opt_at")) or 0.0)
                    stamps.append(_valid_num(s_info.get("retry_after_until")) or 0.0)
                    stamps.append(_valid_num(s_info.get("observed_at")) or 0.0)
            newest = max(stamps)
            if newest > 0 and now_ts - newest <= PEER_POOL_META_MAX_AGE_S:
                cleaned[m] = dict(info)

        for model, patch in updates.items():
            if not isinstance(model, str) or not model or not isinstance(patch, dict):
                continue
            cur = dict(cleaned.get(model) or {})
            scopes = dict(cur.get("scopes") or {}) if isinstance(cur.get("scopes"), dict) else {}
            # 迁移 v1 遗留顶层作用域字段至 scopes["default"] 并清除顶层幽灵键，杜绝跨账号串味
            legacy_scope_keys = ("last_applied_at", "retry_after_until", "members", "decision")
            if any(k in cur for k in legacy_scope_keys):
                def_sc = dict(scopes.get("default") or {}) if isinstance(scopes.get("default"), dict) else {}
                for lk in legacy_scope_keys:
                    if lk in cur:
                        def_sc.setdefault(lk, cur.pop(lk))
                if def_sc:
                    scopes["default"] = def_sc
            sc = dict(scopes.get(scope) or {}) if isinstance(scopes.get(scope), dict) else {}
            for key in ("last_applied_at", "last_cold_opt_at", "retry_after_until"):
                if key in patch:
                    val = _valid_num(patch[key])
                    if val is not None and val > 0:
                        if key == "retry_after_until":
                            if val <= now_ts:
                                sc.pop(key, None)
                                continue
                            val = min(val, now_ts + PEER_RETRY_AFTER_MAX_S)
                        sc[key] = round(val, 3)
                    elif patch[key] in (None, 0, 0.0):
                        sc.pop(key, None)
            if "members" in patch and isinstance(patch["members"], (list, tuple, set)):
                sc["members"] = sorted({c for c in (_valid_cid(x) for x in patch["members"]) if c is not None})
            if "median_ratio" in patch:
                mr = _valid_num(patch["median_ratio"])
                if mr is not None and mr > 0:
                    sc["median_ratio"] = round(mr, 6)
            if "observed_at" in patch:
                obs = _valid_num(patch["observed_at"])
                if obs is not None and obs > 0:
                    sc["observed_at"] = round(obs, 3)
            if "decision" in patch and patch["decision"]:
                # 剥离易变秒数后缀（如 peer_recent_apply:host(25s) → peer_recent_apply:host）防零变刷盘抖动
                dec_clean = re.sub(r"\(\d+s\)$", "", str(patch["decision"]).strip())
                sc["decision"] = dec_clean[:64]
            if sc:
                if "observed_at" not in sc and (
                    "members" in sc or "median_ratio" in sc or "last_applied_at" in sc or "last_cold_opt_at" in sc
                ):
                    sc["observed_at"] = round(now_ts, 3)
                scopes[scope] = sc
            else:
                scopes.pop(scope, None)
            if scopes:
                cur["scopes"] = scopes
            else:
                cur.pop("scopes", None)
            for key in ("hot_until", "observed_at"):
                if key in patch:
                    val = _valid_num(patch[key])
                    if val is not None and val > 0:
                        cur[key] = round(val, 3)
                    elif patch[key] in (None, 0, 0.0):
                        cur.pop(key, None)
            if cur:
                prev_cmp = _strip_Volatile_ts(cleaned.get(model) or {})
                next_cmp = _strip_Volatile_ts(cur)
                if next_cmp != prev_cmp or not cur.get("observed_at"):
                    cur["observed_at"] = round(now_ts, 3)
                cleaned[model] = cur
        doc["pool_meta"] = cleaned

    return _update_own_doc(_mutate, now=now, sync_dir=sync_dir)


def _scope_meta(model_meta: dict[str, Any], scope: str) -> dict[str, Any]:
    scopes = model_meta.get("scopes")
    if isinstance(scopes, dict):
        entry = scopes.get(scope)
        return entry if isinstance(entry, dict) else {}
    # 仅兼容未含 scopes 字段的纯 v1 旧分片（归属 default 作用域）
    if scope == "default":
        return model_meta
    return {}


def peer_retry_after(
    model: str | None,
    *,
    account_id: str | None = None,
    now: float | None = None,
    max_wait_s: float = PEER_RETRY_AFTER_MAX_S,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> tuple[float, str] | None:
    """同账号作用域下未过期的平台 429/503 Retry-After（带活跃窗、未来时钟与上界保护）。"""
    if not model:
        return None
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    scope = account_scope(account_id)
    best_until = 0.0
    best_host = ""
    for doc in _docs_for(frame, sync_dir):
        if not _is_fresh_ts(_valid_num(doc.get("updated_at")), now_ts, PEER_ACTIVE_WINDOW_S):
            continue
        meta = _as_dict(doc.get("pool_meta")).get(model)
        if not isinstance(meta, dict):
            continue
        sc = _scope_meta(meta, scope)
        until = _valid_num(sc.get("retry_after_until"))
        if until is None or until <= now_ts:
            continue
        capped = min(until, now_ts + float(max_wait_s))
        if capped > best_until:
            best_until = capped
            best_host = doc["host"]
    return (best_until, best_host) if best_until > now_ts else None


def peer_recent_apply(
    model: str | None,
    *,
    account_id: str | None = None,
    now: float | None = None,
    cooldown_s: float = PEER_APPLY_COOLDOWN_S,
    min_algo_version: int = ALGO_VERSION,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> dict[str, Any] | None:
    """同账号作用域下，存在同/高版本 peer 在 `cooldown_s` 内真实写过该模型时返回其元数据。"""
    if not model or cooldown_s <= 0:
        return None
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    scope = account_scope(account_id)
    freshest: dict[str, Any] | None = None
    best_ts = 0.0
    for doc in _docs_for(frame, sync_dir):
        if not _is_fresh_ts(_valid_num(doc.get("updated_at")), now_ts, PEER_ACTIVE_WINDOW_S):
            continue
        ver = int(_valid_num(doc.get("algo_version")) or 0)
        if ver < int(min_algo_version):
            continue
        meta = _as_dict(doc.get("pool_meta")).get(model)
        if not isinstance(meta, dict):
            continue
        sc = _scope_meta(meta, scope)
        applied_at = _valid_num(sc.get("last_applied_at"))
        if applied_at is None or applied_at <= 0:
            continue
        age = now_ts - applied_at
        if -60.0 <= age < float(cooldown_s) and applied_at > best_ts:
            best_ts = applied_at
            freshest = {
                "host": doc["host"],
                "algo_version": ver,
                "last_applied_at": applied_at,
                "age_s": int(max(0.0, age)),
                "members": [c for c in (_valid_cid(x) for x in _as_list(sc.get("members"))) if c is not None],
                "decision": str(sc.get("decision") or ""),
            }
    return freshest


def cluster_last_opt_at(
    model: str,
    *,
    account_id: str | None = None,
    now: float | None = None,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> float:
    """返回全集群（本机分片 + 全部 peer 分片）对该模型最近一次优化/冷池巡检时间戳。

    取 `max(last_applied_at, last_cold_opt_at)`，拒信超出时钟容忍的未来时间戳，
    供冷池定期优化去重（切主或重跑绝不重复折腾已新鲜的冷池）。
    """
    if not model:
        return 0.0
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    scope = account_scope(account_id)
    docs: list[dict[str, Any]] = list(_docs_for(frame, sync_dir))
    root = (frame.sync_dir if frame is not None else None) or peer_sync_dir(sync_dir)
    if root is not None:
        own = _load_own_doc(root)
        if isinstance(own, dict) and own:
            docs.append(own)
    best = 0.0
    for doc in docs:
        meta = _as_dict(doc.get("pool_meta")).get(model)
        if not isinstance(meta, dict):
            continue
        sc = _scope_meta(meta, scope)
        for key in ("last_applied_at", "last_cold_opt_at"):
            val = _valid_num(sc.get(key))
            if val is not None and 0.0 < val <= now_ts + PEER_FUTURE_SKEW_MAX_S and val > best:
                best = float(val)
    return best


def cold_models_due(
    models: Iterable[str],
    *,
    active_models: Iterable[str] = (),
    account_id: str | None = None,
    interval_s: float | None = None,
    limit: int | None = None,
    now: float | None = None,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> list[str]:
    """按跨机同步时间戳筛选到期需做定期优化的冷模型（按最久未优化优先，单轮有界错峰）。"""
    eff_interval = cold_opt_interval_s() if interval_s is None else float(interval_s)
    eff_limit = cold_opt_max_per_run() if limit is None else int(limit)
    if eff_interval <= 0 or eff_limit <= 0:
        return []
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    active_set = {str(m) for m in active_models if m}
    due: list[tuple[float, str]] = []
    seen: set[str] = set()
    for raw_m in models:
        m = str(raw_m or "").strip()
        if not m or m in seen or m in active_set:
            continue
        seen.add(m)
        last_ts = cluster_last_opt_at(m, account_id=account_id, now=now_ts, sync_dir=sync_dir, frame=frame)
        if last_ts <= 0.0 or (now_ts - last_ts) >= eff_interval:
            due.append((last_ts, m))
    due.sort(key=lambda item: (item[0], item[1]))
    return [m for _, m in due[:eff_limit]]


def peer_hot_models(
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> set[str]:
    """合并全网他机未过期的热模型集合（拒绝异常未来时钟）。"""
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    hot: set[str] = set()
    for doc in _docs_for(frame, sync_dir):
        if not _is_fresh_ts(_valid_num(doc.get("updated_at")), now_ts, PEER_ACTIVE_WINDOW_S):
            continue
        pool_meta = doc.get("pool_meta")
        if not isinstance(pool_meta, dict):
            continue
        for model, meta in pool_meta.items():
            if not isinstance(model, str) or not model or not isinstance(meta, dict):
                continue
            hot_until = _valid_num(meta.get("hot_until"))
            if hot_until is not None and now_ts < hot_until <= now_ts + 24 * 3600.0:
                hot.add(model)
    return hot


def peer_pool_prices(
    *,
    account_id: str | None = None,
    now: float | None = None,
    max_age_s: float = PEER_POOL_META_MAX_AGE_S,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> dict[str, dict[str, Any]]:
    """合并全网最新池成员与中位价（每个模型取最新有效观测）。"""
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    scope = account_scope(account_id)
    best: dict[str, dict[str, Any]] = {}
    for doc in _docs_for(frame, sync_dir):
        pool_meta = doc.get("pool_meta")
        if not isinstance(pool_meta, dict):
            continue
        for model, meta in pool_meta.items():
            if not isinstance(model, str) or not model or not isinstance(meta, dict):
                continue
            sc = _scope_meta(meta, scope)
            if not sc:
                continue
            members = [c for c in (_valid_cid(x) for x in _as_list(sc.get("members"))) if c is not None]
            sc_ratio = _valid_num(sc.get("median_ratio"))
            if sc_ratio is None and "scopes" not in meta:
                sc_ratio = _valid_num(meta.get("median_ratio"))
            # 仅含 retry_after_until 的空壳 scope 不返回池价格条目
            if not members and sc_ratio is None:
                continue
            ts = max(
                _valid_num(sc.get("last_applied_at")) or 0.0,
                _valid_num(sc.get("observed_at")) or 0.0,
                (_valid_num(meta.get("observed_at")) or 0.0) if "scopes" not in meta else 0.0,
            )
            if not _is_fresh_ts(ts, now_ts, max_age_s):
                continue
            cur = best.get(model)
            if cur is None or float(ts) > cur["observed_at"]:
                best[model] = {
                    "host": doc["host"],
                    "observed_at": float(ts),
                    "members": members,
                    "median_ratio": sc_ratio,
                }
    return best


# ── 3.5 跨机告警处置冷却共享（避免多机同时驱逐同模型） ────────────────────────


def publish_remediation_stamps(
    stamps: dict[str, float],
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """单次原子批量记录告警处置冷却键（消除 N+1 写盘）。"""
    valid: dict[str, float] = {}
    for k, v in (stamps or {}).items():
        nv = _valid_num(v)
        if isinstance(k, str) and k and nv is not None and nv > 0:
            valid[k] = round(nv, 3)
    if not valid:
        return False

    def _mutate(doc: dict[str, Any], now_ts: float) -> None:
        rem = doc.get("remediation")
        if not isinstance(rem, dict):
            rem = {}
        cleaned = {
            k: round(float(v), 3)
            for k, v in rem.items()
            if isinstance(k, str) and _is_fresh_ts(_valid_num(v), now_ts, PEER_REMEDIATION_MAX_AGE_S)
        }
        cleaned.update(valid)
        doc["remediation"] = cleaned

    return _update_own_doc(_mutate, now=now, sync_dir=sync_dir)


def publish_remediation_stamp(
    key: str,
    *,
    stamp: float,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """记录本机刚完成的告警处置冷却键（如 `evict:<model>:<cid>` / `sync_opt:<model>`）。"""
    if not key or stamp <= 0:
        return False
    return publish_remediation_stamps({key: stamp}, now=now, sync_dir=sync_dir)


def peer_remediation_stamp(
    key: str,
    *,
    now: float | None = None,
    max_age_s: float = PEER_REMEDIATION_MAX_AGE_S,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> float:
    """查询他机最近一次同处置键的时间戳（无则返回 `0.0`）。"""
    if not key:
        return 0.0
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    newest = 0.0
    for doc in _docs_for(frame, sync_dir):
        rem = doc.get("remediation")
        if not isinstance(rem, dict):
            continue
        ts = _valid_num(rem.get(key))
        if _is_fresh_ts(ts, now_ts, max_age_s) and float(ts) > newest:
            newest = float(ts)
    return newest


def _normalize_notify_key(key: str) -> str:
    """规范化跨机通知去重键：安全可读键原样保留，含敏感片段/空白/超长键折叠为确定性哈希（防静默丢键或泄密）。"""
    raw = str(key or "").strip()
    if not raw:
        return ""
    if (
        len(raw) > 120
        or any(ch.isspace() or ord(ch) < 32 for ch in raw)
        or _is_forbidden_key(raw)
        or _SECRET_VALUE_RE.search(raw)
    ):
        return "h:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return raw


def publish_notify_stamps(
    stamps: dict[str, float],
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """批量发布本机已成功投递的告警通知去重邮戳（一次读锁合并写盘，避免多机重复推送）。"""
    if not isinstance(stamps, dict) or not stamps:
        return False
    valid: dict[str, float] = {}
    for k, v in stamps.items():
        nk = _normalize_notify_key(k)
        nv = _valid_num(v)
        if nk and nv is not None and nv > 0:
            prev = valid.get(nk, 0.0)
            if nv > prev:
                valid[nk] = round(nv, 3)
    if not valid:
        return False

    def _mutate(doc: dict[str, Any], now_ts: float) -> None:
        raw_ns = doc.get("notify_stamps")
        if not isinstance(raw_ns, dict):
            raw_ns = {}
        cleaned: dict[str, float] = {}
        for k, v in raw_ns.items():
            if not isinstance(k, str):
                continue
            ts = _valid_num(v)
            if _is_fresh_ts(ts, now_ts, PEER_NOTIFY_MAX_AGE_S):
                cleaned[k] = round(float(ts), 3)
        for nk, nv in valid.items():
            if not _is_fresh_ts(nv, now_ts, PEER_NOTIFY_MAX_AGE_S):
                continue
            if nv > cleaned.get(nk, 0.0):
                cleaned[nk] = nv
        if len(cleaned) > PEER_NOTIFY_MAX_ENTRIES:
            newest_items = sorted(cleaned.items(), key=lambda kv: kv[1], reverse=True)[:PEER_NOTIFY_MAX_ENTRIES]
            cleaned = dict(newest_items)
        doc["notify_stamps"] = cleaned

    return _update_own_doc(_mutate, now=now, sync_dir=sync_dir)


def publish_notify_stamp(
    key: str,
    *,
    stamp: float,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """记录本机刚成功投递的一条告警通知去重邮戳（如 `billing_p0:default:runway:p0` / `tg_multi:<model>`）。"""
    if not key or stamp <= 0:
        return False
    return publish_notify_stamps({key: stamp}, now=now, sync_dir=sync_dir)


def peer_notify_stamp(
    key: str,
    *,
    now: float | None = None,
    max_age_s: float = PEER_NOTIFY_MAX_AGE_S,
    include_self: bool = False,
    sync_dir: str | Path | None = None,
    frame: PeerFrame | None = None,
) -> float:
    """查询集群内最近一次同告警通知键的投递时间戳（无则返回 `0.0`）。"""
    nk = _normalize_notify_key(key)
    if not nk:
        return 0.0
    now_ts = (frame.now if frame is not None else time.time()) if now is None else float(now)
    eff_sync_dir = sync_dir if sync_dir is not None else (frame.sync_dir if frame is not None else None)
    if include_self:
        docs = iter_peer_docs(exclude_self=False, now=now_ts, sync_dir=eff_sync_dir)
    elif frame is not None:
        docs = frame.docs
    else:
        docs = iter_peer_docs(exclude_self=True, now=now_ts, sync_dir=eff_sync_dir)
    newest = 0.0
    for doc in docs:
        ns = doc.get("notify_stamps")
        if not isinstance(ns, dict):
            continue
        ts = _valid_num(ns.get(nk))
        if _is_fresh_ts(ts, now_ts, max_age_s) and float(ts) > newest:
            newest = float(ts)
    return newest


# ── 4. 市场快照跨机复用（snapshots/channels.<host>.json） ────────────────────


def _row_observed_ts(row: dict[str, Any]) -> float:
    val = _valid_num(row.get("observed_at"))
    if val is not None:
        return val
    raw = row.get("observed_at")
    if isinstance(raw, str) and raw.strip():
        try:
            from . import a6api_pool_ops_channel_health as _ch_health

            ts = _ch_health._epoch_of(raw)
            if ts is not None:
                ft = float(ts)
                return ft if math.isfinite(ft) else 0.0
            return 0.0
        except Exception:  # noqa: BLE001
            return 0.0
    return 0.0


def _sanitize_snapshot_row(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k in _PUBLIC_SNAPSHOT_FIELDS}


def publish_channels_snapshot(
    rows: list[dict[str, Any]],
    *,
    models_fetched: set[str] | list[str] | None = None,
    sync_dir: str | Path | None = None,
) -> bool:
    """仅将本机真实抓取的模型行（经公开字段白名单清洗）增量合并进 `snapshots/channels.<host>.json`。"""
    root = peer_sync_dir(sync_dir)
    if root is None or not rows:
        return False
    dest = root / "snapshots" / f"channels.{host_id()}.json"
    with _peer_process_lock(root):
        if models_fetched is not None:
            fetched_set = set(models_fetched)
            fresh_clean = [
                _sanitize_snapshot_row(r)
                for r in rows
                if isinstance(r, dict) and r.get("model_name") in fetched_set
            ]
            if not fresh_clean:
                return False
            existing = _read_json(dest)
            kept = [
                r for r in (existing if isinstance(existing, list) else [])
                if isinstance(r, dict) and r.get("model_name") not in fetched_set
            ]
            out_rows = kept + fresh_clean
        else:
            out_rows = [_sanitize_snapshot_row(r) for r in rows if isinstance(r, dict) and r.get("model_name")]
        # 规范排序：确保同内容不同输入顺序或单模型重抓产物字节完全一致，避免 Dropbox 零变重写
        out_rows.sort(key=lambda r: (str(r.get("model_name") or ""), _valid_cid(r.get("channel_id")) or 0))
        return _atomic_write_json(dest, out_rows)


def _iter_peer_snapshots(
    *,
    sync_dir: str | Path | None = None,
) -> list[tuple[str, list[dict[str, Any]]]]:
    root = peer_sync_dir(sync_dir)
    if root is None:
        return []
    snap_dir = root / "snapshots"
    if not snap_dir.is_dir():
        return []
    me_name = f"channels.{host_id()}.json"
    out: list[tuple[str, list[dict[str, Any]]]] = []
    try:
        entries = sorted(snap_dir.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    for path in entries:
        if not path.is_file() or _is_ignored_filename(path.name):
            continue
        if not path.name.startswith("channels.") or path.name == me_name:
            continue
        peer_host = path.name[len("channels."):-len(".json")]
        # host_id() 恒按首个 '.' 截断短主机名，含 '.' 的文件名（如 channels.node1.bak.json）一律拒绝
        if not peer_host or "." in peer_host:
            continue
        raw = _read_json(path)
        if not isinstance(raw, list):
            continue
        rows = [r for r in raw if isinstance(r, dict) and r.get("model_name")]
        if rows:
            out.append((peer_host, rows))
    return out


def _group_model_min_ts(
    rows: list[dict[str, Any]],
    *,
    wanted: set[str] | None = None,
) -> dict[str, tuple[float, list[dict[str, Any]]]]:
    """按模型分组并取 `min(observed_at)` 作为该模型整组新鲜度（对齐 evidence_age_s，防 1 新行盖 99 旧行）。"""
    grouped: dict[str, list[tuple[float, dict[str, Any]]]] = {}
    for row in rows:
        m = str(row.get("model_name") or "")
        if not m or (wanted is not None and m not in wanted):
            continue
        grouped.setdefault(m, []).append((_row_observed_ts(row), row))
    out: dict[str, tuple[float, list[dict[str, Any]]]] = {}
    for m, pairs in grouped.items():
        min_ts = min(ts for ts, _ in pairs)
        out[m] = (min_ts, [r for _, r in pairs])
    return out


def merge_fresher_peer_channels(
    local_rows: list[dict[str, Any]],
    *,
    models: set[str] | list[str] | None = None,
    max_age_s: float = PEER_SNAPSHOT_MAX_AGE_S,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """逐模型对比 `min(observed_at)`：若他机快照严格更新于本机且非异常未来时钟，采用他机行。"""
    peer_snaps = _iter_peer_snapshots(sync_dir=sync_dir)
    if not peer_snaps:
        return list(local_rows), {}
    now_ts = time.time() if now is None else float(now)
    wanted = set(models) if models is not None else None

    local_grouped = _group_model_min_ts(local_rows)
    by_model: dict[str, tuple[float, str, list[dict[str, Any]]]] = {
        m: (ts, "", m_rows) for m, (ts, m_rows) in local_grouped.items()
    }

    for peer_host, rows in peer_snaps:
        p_grouped = _group_model_min_ts(rows, wanted=wanted)
        for m, (p_ts, p_rows) in p_grouped.items():
            if not p_rows or not _is_fresh_ts(p_ts, now_ts, max_age_s):
                continue
            cur = by_model.get(m)
            if cur is not None:
                # 完整度守卫：本机已有 ≥2 条行时，拒绝被不足本机一半（且 <2）的残片快照覆盖
                cur_n = len(cur[2])
                if cur_n >= 2 and len(p_rows) < max(2, int(cur_n * 0.5)):
                    continue
            if cur is None or p_ts > cur[0]:
                by_model[m] = (p_ts, peer_host, p_rows)

    merged: list[dict[str, Any]] = []
    adopted: dict[str, str] = {}
    for m in sorted(by_model):
        _ts, src_host, m_rows = by_model[m]
        merged.extend(m_rows)
        if src_host:
            adopted[m] = src_host
    return merged, adopted


def fresh_peer_models(
    models: list[str],
    *,
    fresh_s: float = PEER_SNAPSHOT_FRESH_S,
    local_counts: dict[str, int] | None = None,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> tuple[set[str], list[dict[str, Any]]]:
    """找出 `min(observed_at)` 在 `fresh_s`（默认 10min）内且满足完整度守卫的他机新鲜模型行，供 routine refresh 免爬复用。"""
    if not models:
        return set(), []
    now_ts = time.time() if now is None else float(now)
    wanted = set(models)
    best_by_model: dict[str, tuple[float, list[dict[str, Any]]]] = {}
    for _peer_host, rows in _iter_peer_snapshots(sync_dir=sync_dir):
        p_grouped = _group_model_min_ts(rows, wanted=wanted)
        for m, (p_ts, m_rows) in p_grouped.items():
            if not m_rows or not _is_fresh_ts(p_ts, now_ts, fresh_s):
                continue
            cur_n = int((local_counts or {}).get(m) or 0)
            if cur_n >= 2 and len(m_rows) < max(2, int(cur_n * 0.5)):
                continue
            cur = best_by_model.get(m)
            if cur is None or p_ts > cur[0]:
                best_by_model[m] = (p_ts, m_rows)
    reused_rows: list[dict[str, Any]] = []
    for m in sorted(best_by_model):
        reused_rows.extend(best_by_model[m][1])
    return set(best_by_model), reused_rows


# ── 5. 集群状态摘要（供 a6api_status.py 展示） ───────────────────────────────


def cluster_summary(
    *,
    now: float | None = None,
    sync_dir: str | Path | None = None,
) -> dict[str, Any]:
    root = peer_sync_dir(sync_dir)
    if root is None:
        return {"enabled": False}
    now_ts = time.time() if now is None else float(now)
    mine = algo_manifest()
    peers: list[dict[str, Any]] = []
    for doc in iter_peer_docs(exclude_self=False, sync_dir=root):
        upd = _valid_num(doc.get("updated_at")) or 0.0
        unavail = _prune_unavailable(doc.get("unavailable"), now_ts)
        q_count = sum(len(v) for v in unavail.values())
        peers.append({
            "host": doc["host"],
            "self": doc["host"] == host_id(),
            "algo_version": int(_valid_num(doc.get("algo_version")) or 0),
            "algo_digest": str(doc.get("algo_digest") or ""),
            "age_s": int(max(0.0, now_ts - upd)) if upd > 0 else None,
            "active": _is_fresh_ts(upd, now_ts, PEER_ACTIVE_WINDOW_S),
            "quarantined_channels": q_count,
            "tracked_models": len(_as_dict(doc.get("pool_meta"))),
        })
    higher = higher_version_peer(now=now_ts, sync_dir=root)
    drifted = algo_drift_peers(now=now_ts, sync_dir=root)
    pool_prices = peer_pool_prices(now=now_ts, sync_dir=root)
    return {
        "enabled": True,
        "dir": str(root),
        "self_host": host_id(),
        "self_algo_version": mine["algo_version"],
        "self_algo_digest": mine["algo_digest"],
        "version_gate_mode": "readonly" if version_gate_enforces_readonly() else "warn",
        "higher_version_peer": higher,
        "algo_drift_peers": drifted,
        "peer_pool_prices_count": len(pool_prices),
        "peers": peers,
    }


__all__ = [
    "ALGO_VERSION",
    "PEER_ACTIVE_WINDOW_S",
    "PEER_APPLY_COOLDOWN_S",
    "PEER_NOTIFY_MAX_AGE_S",
    "PEER_SNAPSHOT_FRESH_S",
    "PeerFrame",
    "SCHEMA_VERSION",
    "account_scope",
    "algo_drift_peers",
    "algo_manifest",
    "cluster_summary",
    "eligible_channel_ids_from_rows",
    "fresh_peer_models",
    "higher_version_peer",
    "host_id",
    "iter_peer_docs",
    "load_peer_frame",
    "merge_fresher_peer_channels",
    "peer_channel_health",
    "peer_hot_models",
    "peer_measured_hits",
    "peer_notify_stamp",
    "peer_pool_prices",
    "peer_recent_apply",
    "peer_recent_perf",
    "peer_remediation_stamp",
    "peer_retry_after",
    "peer_sync_dir",
    "peer_unavailable_channels",
    "publish_channels_snapshot",
    "publish_evidence",
    "publish_notify_stamp",
    "publish_notify_stamps",
    "publish_pool_meta",
    "publish_remediation_stamp",
    "publish_remediation_stamps",
    "publish_unavailable",
    "select_pool_safe_peer_denies",
    "version_gate_enforces_readonly",
]
