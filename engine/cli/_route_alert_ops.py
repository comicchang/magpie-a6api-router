"""Shared constants, pool-width guards, sync optimization, and notifications for ``a6api_route_alert``."""
from __future__ import annotations

import json
import math
import os
import socket
import subprocess
import sys
import time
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

from .. import route_alerts

REPO_ROOT = _find_repo_root(__file__)

STATUS_BALANCE = {401, 402, 403, 429}
ATTRIBUTE_DELAY_S = 2.0
BALANCE_EXHAUSTED_USD = 0.5  # 余额读数低于此值视为「欠费」而非凭证问题
INVESTIGATIONS_MAX_BYTES = 2 << 20  # 2 MiB 上限，超限保留最新 1 MiB 完整行
DEFAULT_DRAIN_MAX_JOBS = 10  # 60s 节拍单轮最多消费条数（防风暴后积压数小时）
DEFERRED_DRAIN_MIN_AGE_S = 3.0  # relay 未 spawn（deferred=True）的告警只需等平台日志可见即消费

# 旁路异常检测与即时同步优化参数（宽度缩到 2 后需快速兜底，零付费探针、零请求阻塞）
BURST_WINDOW_S = 300.0  # 5 分钟突发统计窗口
BURST_MIN_ERRORS = 2  # 宽度=2 精简池：窗口内 2 次报错即失冗余，立即触发归因与同步优化
MULTI_CHANNEL_CIRCUIT_MIN_ERRORS = 3  # 多渠道突发风控门槛：单渠道 5 分钟窗口内累计 ≥3 次报错触发临时移出池子
MULTI_CHANNEL_MIN_REMAINING_WIDTH = 2  # 多渠道风控剩余池宽下限：移出后该模型至少保留 2 条可用候选渠道
TEMP_BLACKLIST_TTL_TIERS_S: tuple[int, ...] = (5 * 60, 10 * 60, 30 * 60)  # 分级递进封禁 TTL：5 分钟 → 10 分钟 → 30 分钟
TEMP_BLACKLIST_STRIKE_WINDOW_S = 2 * 3600.0  # 2 小时无再犯自动重置回 5 分钟档
TEMP_BLACKLIST_TTL_S = TEMP_BLACKLIST_TTL_TIERS_S[-1]  # 兼容上限常量（30 分钟）
EVICT_COOLDOWN_S = 180.0  # 同 (model, channel) 触发 route_pin 除名最小间隔（3 分钟）
SYNC_OPT_COOLDOWN_S = 300.0  # 同模型旁路同步优化最小间隔（5 分钟防抖，可用环境变量覆盖）
SYNC_OPT_REFRESH_STALE_S = 180.0  # 触发同步优化时，若该模型快照超 3 分钟则先单模型增量刷新
SYNC_OPT_CHARGE_FRESH_S = 90.0  # 单模型近 2h 账单快照增量刷新最小间隔（避免重复拉 /api/log/self）
SYNC_OPT_CHARGE_WINDOW_S = 2 * 3600.0  # 同步优化前拉取单模型近 2h 实结行供 recent_perf 实时识别劣化渠道
MAX_SYNC_OPT_PER_DRAIN = 2  # 单次 60s drain 最多执行 2 个模型的同步优化（保超时预算）
MULTI_CHANNEL_NOTIFY_COOLDOWN_S = 1800.0  # 同模型 Telegram 告警最小间隔（30 分钟）
ALERT_MIN_BLACKLIST_TTL_S = 1800.0  # 仅当渠道拉黑满 30 分钟（≥1800s）才推送 Telegram，5m/10m 短风控静默处理
REMEDIATION_STATE_NAME = "route-alert-remediation-state.json"
BURST_ELIGIBLE_STATUS = {400, 404, 408, 429}
BURST_ELIGIBLE_REASONS = {
    "stream_mid_failure",
    "a6api_error_burst",
    "a6api_slow_response",
    "a6api_cache_drop",
    "a6api_price_spike",
    "channel_offline",
}
ANOMALY_REASONS = {"a6api_slow_response", "a6api_cache_drop", "a6api_price_spike"}
OFFLINE_SIGNATURES = (
    "smart_route_no_active_candidates",
    "no_active_candidates",
    "no available channel",
    "no channel",
    "无可用渠道",
    "未指定供应商",
    "没有活跃候选",
    "订阅池中没有可进入路由的活跃商家",
    "channel_disabled",
    "model not found",
    "no upstream",
    "channel offline",
)
BURST_SKIP_CLASSIFICATIONS = {"circuit_open", "station_balance", "auth_or_balance"}

# 被动旁路扫描阈值（消费本地 usage.jsonl / cache-alerts.jsonl / charge_snapshot.json / verdicts.json）
PASSIVE_SCAN_WINDOW_S = 600.0  # 10 分钟实时流量/缓存告警回看窗
PRICE_SPIKE_WINDOW_S = 1800.0  # 30 分钟实结账单/裁决涨价回看窗
USAGE_TAIL_MAX_BYTES = 4 << 20  # usage.jsonl 尾部有界读上限（4 MiB，<20ms）
SLOW_TTFT_THRESHOLD_MS = 20_000.0  # 中位首字 ≥20s 判速度慢（与 a6api_recent_perf.SLOW_ABS_MS 对齐）
SLOW_TPS_THRESHOLD = 12.0  # 中位有效吞吐 <12 tps 判速度慢（与 a6api_recent_perf.SLOW_ABS_TPS 对齐）
SLOW_MIN_SAMPLES = 3
SLOW_MIN_OUT_TOKENS = 50
SLOW_TPS_MAX_PROMPT_TOKENS = 120_000  # 超大上下文预填充（>120k）不拿端到端 out/ms 误判渠道流式吐字慢
SLOW_STAGED_TTFT_RATIO = 0.85  # relay SSE 暂存（a6apiStageSse）在工具调用轮会把 ttft_ms 记成接近总耗时 ms，须过滤
SLOW_CHARGE_MIN_SAMPLES = 5  # charge_snapshot.json 真实上游 frt/tps 慢速检测最小样本数
CACHE_DROP_MIN_PROMPT = 20_000  # 大 prompt 才评缓存命中（过滤短请求噪声）
CACHE_DROP_MAX_HIT = 0.30  # 实测缓存命中率 <30% 判掉缓存
CACHE_DROP_MIN_SAMPLES = 4
PRICE_SPIKE_LISTED_RATIO = 1.45  # 实结渠道挂牌价 ≥ 快照价 1.45× 判涨价
DEEPSEEK_PEAK_MAX_RATIO = 2.15  # DeepSeek 官方 2× 峰谷切换容忍上限（含舍入余量）
PRICE_SPIKE_LISTED_BLACKLIST_RATIO = 2.20  # 实结挂牌价异常暴涨（>2.2×）且显著高于市场 p25 才临时拉黑
PRICE_SPIKE_P25_EXEMPT_FACTOR = 1.15  # 新价格仍接近/低于市场健康 p25（≤1.15×）时不误判为暴涨
PRICE_SPIKE_LISTED_MIN_ROWS = 2
PRICE_SPIKE_EFFECTIVE_RATIO = 2.20  # 模型实结 $/Mp ≥ 锚(p25) 2.2× 且达绝对底线判涨价/高耗
PRICE_SPIKE_EFFECTIVE_FLOOR_USD_MP = 0.004
PRICE_SPIKE_EFFECTIVE_MIN_ROWS = 4
QUOTA_PER_USD_CHARGE = 500_000.0
# DeepSeek 官方峰时（UTC 01:00–04:00, 06:00–10:00；对应 09:00–12:00, 14:00–18:00 CST）
DEEPSEEK_OFFICIAL_PEAK_HOURS_UTC = frozenset({1, 2, 3, 6, 7, 8, 9})


def is_deepseek_peak_model(model: str) -> bool:
    """已知存在官方 2× 峰谷定价的 DeepSeek 模型族。"""
    return "deepseek" in (model or "").strip().lower()


def is_deepseek_official_peak_hour(ts: float) -> bool:
    """判断给定 Unix 时间戳是否落在 DeepSeek 官方峰时窗口（UTC）。"""
    import datetime as _dt

    hour = _dt.datetime.fromtimestamp(float(ts), tz=_dt.timezone.utc).hour
    return hour in DEEPSEEK_OFFICIAL_PEAK_HOURS_UTC


def _facade_attr(name: str, default: Any) -> Any:
    """Resolve an attribute from the active ``a6api_route_alert`` facade so monkeypatches apply."""
    mod = sys.modules.get(f"{__package__}.a6api_route_alert")
    return getattr(mod, name, default) if mod is not None else default


def _bound_jsonl_file(path: Path, max_bytes: int = INVESTIGATIONS_MAX_BYTES) -> bool:
    """超过 max_bytes 时按行边界裁剪保留最新一半（原子替换，0600，绝不影响主流程）。"""
    try:
        if path.stat().st_size <= max_bytes:
            return False
        data = path.read_bytes()
        keep = max_bytes >> 1
        tail = data[-keep:] if len(data) > keep else data
        nl = tail.find(b"\n")
        if nl >= 0:
            tail = tail[nl + 1:]
        tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
        tmp.write_bytes(tail)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
        return True
    except OSError:
        return False


def _text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def _status_of(alert: "dict[str, Any]") -> int | None:
    raw = alert.get("status")
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        return int(raw.strip())
    return None


def _num(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    f = float(value)
    return f if math.isfinite(f) else None


def _valid_channel_id(value: object) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        cid = int(value)
    except (TypeError, ValueError):
        return None
    return cid if cid > 0 else None


def _remediation_state_path(state_dir: Path) -> Path:
    return state_dir / REMEDIATION_STATE_NAME


def _read_remediation_state(state_dir: Path) -> dict[str, float]:
    path = _remediation_state_path(state_dir)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, float] = {}
    for k, v in raw.items():
        if isinstance(k, str) and isinstance(v, (int, float)) and not isinstance(v, bool):
            out[k] = float(v)
    return out


def _write_remediation_state(state_dir: Path, state: dict[str, float], *, now: float) -> None:
    pruned = {k: round(v, 3) for k, v in state.items() if now - v <= 24 * 3600}
    path = _remediation_state_path(state_dir)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
        tmp.write_text(json.dumps(pruned, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except OSError:
        pass


def _find_alert(path: Path, alert_id: str | None) -> "dict[str, Any] | None":
    rows = route_alerts.read_jsonl(path)
    if alert_id is None:
        return rows[-1] if rows else None
    for row in reversed(rows):
        if row.get("alert_id") == alert_id:
            return row
    return None


def _append_investigation_row(root: Path, row: "dict[str, Any]") -> None:
    path = route_alerts.investigations_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    _facade_attr("_bound_jsonl_file", _bound_jsonl_file)(path)


def _sync_opt_cooldown_s() -> float:
    from .._compat import env_get

    raw = env_get("MAGPIE_A6_SYNC_OPT_COOLDOWN_S", "DOTAI_A6_SYNC_OPT_COOLDOWN_S")
    if raw:
        try:
            val = float(raw)
            if val >= 0:
                return val
        except ValueError:
            pass
    return _facade_attr("SYNC_OPT_COOLDOWN_S", SYNC_OPT_COOLDOWN_S)


def _default_channels_path() -> Path:
    try:
        from . import a6api_route_pin as rp
        return Path(rp.DEFAULT_CHANNELS)
    except Exception:  # noqa: BLE001
        from .._compat import resolve_state_path

        return resolve_state_path("pricing-evidence", "a6api.channels.json")


def _load_channels_snapshot(channels_path: Path | None = None) -> list[dict[str, Any]]:
    default_ch = _facade_attr("_default_channels_path", _default_channels_path)
    path = channels_path if channels_path is not None else default_ch()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    return [row for row in raw if isinstance(row, dict)] if isinstance(raw, list) else []


def _model_snapshot_age_s(model: str, *, channels_path: Path | None = None, now: float | None = None) -> float | None:
    """读取 `a6api.channels.json` 中该模型最新行的 `observed_at` 年龄（秒）；缺失返回 None。"""
    stamp = time.time() if now is None else float(now)
    newest: float | None = None
    load_snap = _facade_attr("_load_channels_snapshot", _load_channels_snapshot)
    for row in load_snap(channels_path):
        if row.get("model_name") != model:
            continue
        ts = route_alerts._ts(row.get("observed_at"))
        if ts is not None and (newest is None or ts > newest):
            newest = ts
    if newest is None:
        return None
    return max(0.0, stamp - newest)


def _eligible_snapshot_channel_ids(
    model: str,
    *,
    channels_path: Path | None = None,
    include_peer_measured: bool = True,
    now: float | None = None,
) -> set[int]:
    """从 `a6api.channels.json` 提取该模型真正可进池的健康候选集合（含他机实测缓存坍缩与 rank_candidates 同源过滤）。"""
    from .. import peer_sync as _peer_sync

    mh = None
    if include_peer_measured:
        local_rep: dict[str, Any] | None = None
        try:
            from .. import a6api_measured_hits as _mh_mod
            rep = _mh_mod.load_measured_hits([model], now=now)
            if isinstance(rep, dict) and isinstance(rep.get("hits"), dict):
                local_rep = rep
        except Exception:  # noqa: BLE001
            local_rep = None
        p_hits: dict[str, dict[int, float]] = {}
        try:
            raw_p = _peer_sync.peer_measured_hits([model], now=now)
            if isinstance(raw_p, dict) and isinstance(raw_p.get(model), dict):
                p_hits = {model: dict(raw_p[model])}
        except Exception:  # noqa: BLE001
            p_hits = {}
        if local_rep is not None:
            merged = dict(local_rep)
            hits_copy = {m: dict(cmap) for m, cmap in local_rep["hits"].items() if isinstance(cmap, dict)}
            if model in p_hits:
                dst = hits_copy.setdefault(model, {})
                for cid, val in p_hits[model].items():
                    dst.setdefault(cid, val)
            merged["hits"] = hits_copy
            mh = merged
        elif p_hits:
            mh = {"hits": p_hits, "missing": {}, "groups": [], "skipped": {}, "min_events": 1}
    load_snap = _facade_attr("_load_channels_snapshot", _load_channels_snapshot)
    return _peer_sync.eligible_channel_ids_from_rows(
        load_snap(channels_path), model, measured_hit=mh,
    )


def _local_soft_excluded_ids(model: str, *, now: float) -> set[int]:
    """汇聚本机新鲜软排除集合（soft_deny / slow_denied / overcharge_denied）。"""
    out: set[int] = set()
    try:
        from .. import a6api_pool_ops_channel_health as _ch_health
        _, l_soft = _ch_health.channel_local_failure_signals(model, now=now, include_peer=False)
        out.update(l_soft)
    except Exception:  # noqa: BLE001
        pass
    try:
        from .. import a6api_recent_perf as _rp
        perf = _rp.load_recent_perf(now=now)
        out.update(_rp.slow_channels_for(perf, model))
    except Exception:  # noqa: BLE001
        pass
    try:
        from . import a6api_route_pin as _rpin
        over_map = _rpin.overcharge_denied_by_model([model])
        out.update(over_map.get(model) or set())
    except Exception:  # noqa: BLE001
        pass
    return out


def _guarded_peer_soft_excluded_ids(
    model: str,
    *,
    eligible_ids: set[int],
    already_excluded: set[int],
    now: float,
) -> set[int]:
    """按与 `resolve_peer_guarded_exclusions` 完全同源的优先级（overcharge → slow → soft）做池宽护栏合入他机软排除。"""
    if not eligible_ids:
        return set()
    budget = set(already_excluded)
    accepted: set[int] = set()
    try:
        from .. import peer_sync as _peer_sync
        _, _, p_soft = _peer_sync.peer_channel_health(model, now=now)
        p_slow, p_over, _ = _peer_sync.peer_recent_perf(model, now=now)
        for peer_set, weight in ((p_over, 4), (p_slow, 3), (p_soft, 2)):
            if not peer_set:
                continue
            picked = _peer_sync.select_pool_safe_peer_denies(
                {cid: {"expires_at": 0.0, "errors": weight} for cid in peer_set},
                eligible_ids=eligible_ids,
                local_denied=budget,
            )
            accepted |= picked
            budget |= picked
    except Exception:  # noqa: BLE001
        pass
    return accepted


def _peer_soft_excluded_ids(
    model: str,
    *,
    now: float,
    eligible_ids: set[int] | None = None,
    already_excluded: set[int] | None = None,
) -> set[int]:
    """汇聚本机软排除 + 经池宽护栏筛选的他机软排除，供生产态池宽预算与防回声共用。"""
    local_soft = _facade_attr("_local_soft_excluded_ids", _local_soft_excluded_ids)(model, now=now)
    if eligible_ids is None:
        return local_soft
    base = set(already_excluded or ()) | local_soft
    peer_soft_fn = _facade_attr("_guarded_peer_soft_excluded_ids", _guarded_peer_soft_excluded_ids)
    return local_soft | peer_soft_fn(
        model, eligible_ids=eligible_ids, already_excluded=base, now=now,
    )


def _can_safely_blacklist_channel(
    model: str,
    cid: int,
    *,
    channels_path: Path | None,
    unavailable_path: Path | None,
    now: float,
    min_remaining_width: int = MULTI_CHANNEL_MIN_REMAINING_WIDTH,
) -> tuple[bool, str | None]:
    """生产态（`unavailable_path is None`）单渠道写临时拉黑前的统一池宽护栏（空快照 fail-closed + 剩余 ≥ 2）。"""
    if unavailable_path is not None:
        return True, None
    from .. import a6api_pool_ops_channel_health as _ch_health

    local_unavail = _ch_health.load_unavailable_channels(model, path=None, now=now, include_peer=False)
    if cid in local_unavail:
        return True, None
    eligible_fn = _facade_attr("_eligible_snapshot_channel_ids", _eligible_snapshot_channel_ids)
    eligible_ids = eligible_fn(
        model, channels_path=channels_path, include_peer_measured=True, now=now,
    )
    if not eligible_ids:
        return False, "snapshot_unavailable"
    local_soft = _facade_attr("_local_soft_excluded_ids", _local_soft_excluded_ids)(model, now=now)
    effective_deny = _ch_health.channel_deny_channels(
        model, now=now, eligible_ids=eligible_ids, extra_excluded=local_soft,
    )
    peer_soft_fn = _facade_attr("_guarded_peer_soft_excluded_ids", _guarded_peer_soft_excluded_ids)
    peer_soft = peer_soft_fn(
        model, eligible_ids=eligible_ids, already_excluded=effective_deny | local_soft, now=now,
    )
    soft_excl = local_soft | peer_soft
    all_unavail = _ch_health.load_unavailable_channels(model, path=None, now=now, include_peer=True)
    # 若该渠道已在对端拉黑且本机已生效（经硬风控采纳或本机/对端软排除覆盖），绝不回声复播
    effective_all = effective_deny | soft_excl
    if cid in ((all_unavail - local_unavail) & effective_all):
        return False, "peer_already_blacklisted"
    remaining = set(eligible_ids) - effective_all
    if cid in remaining and len(remaining) - 1 < min_remaining_width:
        return False, "min_pool_width_reached"
    if cid not in remaining and len(remaining) < min_remaining_width:
        return False, "min_pool_width_reached"
    return True, None


def _select_multi_channel_circuit_evictions(
    model: str,
    channel_counts: dict[int, int],
    *,
    channels_path: Path | None = None,
    unavailable_path: Path | None = None,
    now: float,
    min_errors: int = MULTI_CHANNEL_CIRCUIT_MIN_ERRORS,
    min_remaining_width: int = MULTI_CHANNEL_MIN_REMAINING_WIDTH,
) -> dict[str, Any]:
    """多渠道突发风控筛选：单渠道达熔断次数后临时移出池子，并严格守住剩余可用池宽下限。

    - 未达 `min_errors` 的偶发报错渠道不拉黑；
    - 市场快照无该模型可用候选（无法确认剩余池宽）时 fail-closed 不盲目拉黑；
    - 按窗口内报错次数降序（重灾优先）逐个移出，一旦继续移出会令剩余可用候选 < `min_remaining_width` 立即止步。
    """
    tripped = sorted(
        ((cid, cnt) for cid, cnt in channel_counts.items() if cnt >= min_errors),
        key=lambda kv: (-kv[1], kv[0]),
    )
    if not tripped:
        return {
            "to_blacklist": [],
            "already_blacklisted": [],
            "skipped_for_pool_width": [],
            "remaining_candidates": None,
            "guard_reason": None,
        }

    from .. import a6api_pool_ops_channel_health as _ch_health

    # 严格区分本机拉黑与他机拉黑：绝不把他机条目当本机 already_blacklisted 复播续命（防无限 TTL 回声环）
    local_unavail = _ch_health.load_unavailable_channels(
        model, path=unavailable_path, now=now, include_peer=False,
    )
    all_unavail = _ch_health.load_unavailable_channels(
        model, path=unavailable_path, now=now, include_peer=(unavailable_path is None),
    )
    eligible_fn = _facade_attr("_eligible_snapshot_channel_ids", _eligible_snapshot_channel_ids)
    eligible_ids = eligible_fn(
        model, channels_path=channels_path, include_peer_measured=(unavailable_path is None), now=now,
    )
    if not eligible_ids:
        return {
            "to_blacklist": [],
            "already_blacklisted": [cid for cid, _ in tripped if cid in local_unavail],
            "peer_already_blacklisted": [],
            "skipped_for_pool_width": [cid for cid, _ in tripped if cid not in local_unavail],
            "remaining_candidates": 0,
            "guard_reason": "snapshot_unavailable",
        }
    if unavailable_path is not None:
        effective_deny = set(local_unavail)
        soft_excl: set[int] = set()
    else:
        local_soft = _facade_attr("_local_soft_excluded_ids", _local_soft_excluded_ids)(model, now=now)
        effective_deny = _ch_health.channel_deny_channels(
            model, now=now, eligible_ids=eligible_ids, extra_excluded=local_soft,
        )
        peer_soft_fn = _facade_attr("_guarded_peer_soft_excluded_ids", _guarded_peer_soft_excluded_ids)
        soft_excl = local_soft | peer_soft_fn(
            model, eligible_ids=eligible_ids, already_excluded=effective_deny | local_soft, now=now,
        )
    # 仅将已被本机实际排除（经池宽护栏采纳或软排除覆盖）的对端拉黑计入 peer_only_unavail，
    # 既不把未采纳条目误报为已生效，也不在 unavailable 与 soft_excl 重叠时回声复播
    already_denied = effective_deny | soft_excl
    peer_only_unavail = (all_unavail - local_unavail) & already_denied

    remaining = set(eligible_ids) - already_denied
    to_blacklist: list[int] = []
    already_blacklisted: list[int] = []
    peer_already_blacklisted: list[int] = []
    skipped_for_width: list[int] = []

    for cid, _cnt in tripped:
        if cid in local_unavail:
            already_blacklisted.append(cid)
            continue
        if cid in peer_only_unavail:
            # 已被他机风控并在本机生效，无需复播回声，直接跳过写入
            peer_already_blacklisted.append(cid)
            continue
        if cid in remaining:
            if len(remaining) - 1 >= min_remaining_width:
                remaining.remove(cid)
                to_blacklist.append(cid)
            else:
                skipped_for_width.append(cid)
        else:
            # 渠道在快照中已下架/禁用或已在 channel_deny 中，写临时 TTL 不削减 remaining 池宽
            if len(remaining) >= min_remaining_width:
                to_blacklist.append(cid)
            else:
                skipped_for_width.append(cid)

    return {
        "to_blacklist": to_blacklist,
        "already_blacklisted": already_blacklisted,
        "peer_already_blacklisted": peer_already_blacklisted,
        "skipped_for_pool_width": skipped_for_width,
        "remaining_candidates": len(remaining),
        "guard_reason": "min_pool_width_reached" if skipped_for_width else None,
    }


def _resolve_apply_accounts() -> list[str | None]:
    """解析需同步优化的启用 A6API 账号列表；无多账号配置时回退 `[None]`（单账号默认）。"""
    try:
        from .. import a6api_accounts as _accounts
        accts = _accounts.load_accounts()
        ids = [a.id for a in accts if a.enabled and a.has_console_auth]
        return ids if ids else [None]
    except Exception:  # noqa: BLE001
        return [None]


def _run_route_pin_cmd(args: list[str], *, timeout_s: int = 90) -> tuple[bool, str]:
    repo_root = Path(_facade_attr("REPO_ROOT", REPO_ROOT))
    script = repo_root / "scripts" / "a6api_route_pin.py"
    if not script.is_file():
        return False, "route_pin_script_missing"
    try:
        proc = subprocess.run(
            [sys.executable, str(script), *args],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f"exec_error:{type(exc).__name__}"
    if proc.returncode == 0:
        return True, "ok"
    combined = f"{proc.stderr or ''}\n{proc.stdout or ''}"
    if "apply_busy" in combined:
        return False, "apply_busy"
    lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
    tail = lines[-1][:120] if lines else ""
    return False, f"exit_{proc.returncode}:{tail}" if tail else f"exit_{proc.returncode}"


def _refresh_model_charge_snapshot(
    model: str,
    *,
    root: Path,
    now: float,
    window_s: float = SYNC_OPT_CHARGE_WINDOW_S,
) -> tuple[bool, str]:
    """轻量刷新单模型近 2h 实结账单行并原子合并进 `charge_snapshot.json`（只读 GET，零付费探针）。

    使 `apply` 内的 `a6api_recent_perf` 立即看到刚发生的 60s 慢渠道 / 掉缓存渠道，无需等 15min 周期 `spend-watch`。
    """
    cs_path = root / "charge_snapshot.json"
    try:
        if cs_path.is_file() and 0 <= now - cs_path.stat().st_mtime < SYNC_OPT_CHARGE_FRESH_S:
            return False, "fresh_skip"
    except OSError:
        pass
    try:
        from .. import a6api_accounts as _accounts, a6api_scope as _scope
        from . import a6api_route_pin as rp
        accts = [a for a in _accounts.load_accounts() if a.enabled and a.has_console_auth]
        if not accts:
            return False, "no_console_auth"
        since_ts = int(max(0.0, now - window_s))
        fresh_rows: list[dict[str, Any]] = []
        for acct in accts:
            try:
                rows, _ = _scope.fetch_model_rows_many(
                    rp.DEFAULT_BASE,
                    acct.console_api_key,
                    acct.console_uid,
                    [model],
                    since_ts=since_ts,
                    console_token=acct.console_api_key,
                )
                if isinstance(rows, list):
                    fresh_rows.extend(r for r in rows if isinstance(r, dict))
            except Exception:  # noqa: BLE001 — 单账号拉取失败不阻断其它账号与主流程
                continue
        if not fresh_rows:
            return False, "no_rows"
        existing_doc: dict[str, Any] = {}
        try:
            loaded = json.loads(cs_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                existing_doc = loaded
        except (OSError, ValueError):
            existing_doc = {}
        stations = existing_doc.get("stations")
        if not isinstance(stations, dict):
            stations = {}
            existing_doc["stations"] = stations
        a6 = stations.get("a6api")
        if not isinstance(a6, dict):
            a6 = {"rows": []}
            stations["a6api"] = a6
        old_rows = a6.get("rows") if isinstance(a6.get("rows"), list) else []
        # 保留其它模型的历史行与本模型窗口外旧行；用最新拉到的本模型近 2h 行替换同窗口数据
        kept_rows: list[dict[str, Any]] = []
        for r in old_rows:
            if not isinstance(r, dict):
                continue
            r_model = _text(r.get("model_name") or r.get("model"))
            r_ts = _num(r.get("created_at"))
            if r_ts is not None and r_ts > 1e12:
                r_ts /= 1000.0
            if r_model == model and r_ts is not None and r_ts >= since_ts:
                continue
            kept_rows.append(r)
        a6["rows"] = kept_rows + fresh_rows
        a6["imported_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(now))
        existing_doc.setdefault("schema_version", 1)
        cs_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = cs_path.with_name(f".{cs_path.name}.tmp.{os.getpid()}")
        tmp.write_text(json.dumps(existing_doc, ensure_ascii=False), encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, cs_path)
        return True, f"merged:{len(fresh_rows)}"
    except Exception as exc:  # noqa: BLE001 — 刷新失败绝不阻断主优化链
        return False, f"error:{type(exc).__name__}"


def _sync_optimize_model(
    model: str,
    *,
    reason: str,
    root: Path,
    now: float,
    force_refresh: bool = False,
    rem_state: dict[str, float] | None = None,
    channels_path: Path | None = None,
) -> "dict[str, Any]":
    """单模型即时同步优化：按需单模型增量刷新快照 → 多账号串行 `apply --allow-create --models <m>`。

    防风暴：同模型 `SYNC_OPT_COOLDOWN_S`（默认 5 分钟）冷却；遇 `apply_busy` 不消耗满冷却。
    """
    model = (model or "").strip()
    if not model:
        return {"ok": False, "reason": "missing_model"}
    from .._compat import env_get

    if env_get("MAGPIE_A6_ROUTE_APPLY", "DOTAI_A6_ROUTE_APPLY") == "0":
        return {"ok": False, "model": model, "reason": "apply_disabled"}

    from .. import a6api_pool_writer

    writer = a6api_pool_writer.pool_writer_decision()
    if not writer["allowed"]:
        return {
            "ok": True,
            "model": model,
            "reason": f"standby_writer:{writer['reason']}",
            "skipped": True,
            "primary_host": writer["primary_host"],
            "primary_age_s": writer["primary_age_s"],
        }

    read_state = _facade_attr("_read_remediation_state", _read_remediation_state)
    write_state = _facade_attr("_write_remediation_state", _write_remediation_state)
    cooldown_fn = _facade_attr("_sync_opt_cooldown_s", _sync_opt_cooldown_s)
    snap_age = _facade_attr("_model_snapshot_age_s", _model_snapshot_age_s)
    run_cmd = _facade_attr("_run_route_pin_cmd", _run_route_pin_cmd)
    refresh_charge = _facade_attr("_refresh_model_charge_snapshot", _refresh_model_charge_snapshot)
    resolve_accts = _facade_attr("_resolve_apply_accounts", _resolve_apply_accounts)

    own_state = rem_state is None
    state = read_state(root) if own_state else rem_state
    opt_key = f"sync_opt:{model}"
    cooldown_s = cooldown_fn()
    last_opt = state.get(opt_key, 0.0)
    try:
        from .. import peer_sync as _peer_sync
        last_opt = max(last_opt, _peer_sync.peer_remediation_stamp(opt_key, now=now))
    except Exception:  # noqa: BLE001
        pass
    if last_opt > 0 and 0 <= now - last_opt < cooldown_s:
        return {
            "ok": False,
            "model": model,
            "reason": "cooldown",
            "cooldown_remaining_s": int(round(cooldown_s - (now - last_opt))),
        }

    # Step 1：按需单模型增量刷新市场快照（~2-4s，增量合并绝不清空其它模型）
    refreshed = False
    refresh_reason = "fresh_skip"
    age_s = None if force_refresh else snap_age(model, channels_path=channels_path, now=now)
    if force_refresh or age_s is None or age_s >= SYNC_OPT_REFRESH_STALE_S:
        ok_ref, ref_detail = run_cmd(["refresh-channels", "--models", model], timeout_s=75)
        refreshed = ok_ref
        refresh_reason = "refreshed" if ok_ref else f"refresh_failed:{ref_detail}"

    # Step 1.5：异常涉及慢速/掉缓存/涨价时，顺带轻量拉取该模型近 2h 实结行合并进 charge_snapshot.json，
    # 让接下来的 apply -> a6api_recent_perf 立刻看见刚劣化的渠道并自动剔除（无需等待 15min spend-watch）。
    charge_refreshed = False
    charge_refresh_reason = "skipped"
    if any(k in (reason or "") for k in ("slow", "cache", "price", "bypass")):
        charge_refreshed, charge_refresh_reason = refresh_charge(
            model, root=root, now=now,
        )

    # Step 2：对全部启用且具控制台凭据的账号串行执行单模型 apply（避免 _ApplyLock 冲突）
    accounts = resolve_accts()
    account_results: dict[str, str] = {}
    any_ok = False
    for acct in accounts:
        cmd_args = ["apply", "--allow-create", "--models", model]
        if acct:
            cmd_args += ["--account", acct]
        ok_apply, detail = run_cmd(cmd_args, timeout_s=120)
        label = acct or "default"
        account_results[label] = "applied" if ok_apply else detail
        if ok_apply:
            any_ok = True

    if any_ok:
        state[opt_key] = now
        if own_state:
            write_state(root, state, now=now)
        try:
            from .. import peer_sync as _peer_sync
            _peer_sync.publish_remediation_stamp(opt_key, stamp=now, now=now)
        except Exception:  # noqa: BLE001
            pass

    summary = ",".join(f"{k}={v}" for k, v in account_results.items())
    return {
        "ok": any_ok,
        "model": model,
        "trigger_reason": reason,
        "reason": "applied" if any_ok else (summary or "apply_failed"),
        "refreshed": refreshed,
        "refresh_reason": refresh_reason,
        "charge_refreshed": charge_refreshed,
        "charge_refresh_reason": charge_refresh_reason,
        "accounts": account_results,
    }


def _evict_channel_from_pool(model: str) -> tuple[bool, str]:
    """触发单模型刷新 + 多账号 `a6api_route_pin.py apply --allow-create` 立即替换异常渠道。"""
    run_cmd = _facade_attr("_run_route_pin_cmd", _run_route_pin_cmd)
    resolve_accts = _facade_attr("_resolve_apply_accounts", _resolve_apply_accounts)
    ref_ok, _ = run_cmd(["refresh-channels", "--models", model], timeout_s=75)
    accounts = resolve_accts()
    any_ok = False
    details: list[str] = []
    for acct in accounts:
        cmd_args = ["apply", "--allow-create", "--models", model]
        if acct:
            cmd_args += ["--account", acct]
        ok, msg = run_cmd(cmd_args, timeout_s=120)
        if ok:
            any_ok = True
        details.append(f"{acct or 'default'}:{'applied' if ok else msg}")
    if any_ok:
        suffix = "+refreshed" if ref_ok else ""
        return True, f"applied{suffix}" if len(accounts) == 1 else f"applied{suffix}({','.join(details)})"
    return False, ",".join(details) if details else "apply_failed"


def _host_tag() -> str:
    try:
        name = socket.gethostname().strip()
        return name.split(".")[0] if name else "gateway"
    except OSError:
        return "gateway"


def _notify_multi_channel(
    model: str,
    channel_counts: dict[int, int],
    total_errors: int,
    *,
    blacklisted_channels: list[int] | None = None,
    skipped_for_pool_width: list[int] | None = None,
    remaining_candidates: int | None = None,
    channel_ttl_s: dict[int, float] | None = None,
) -> bool:
    """多渠道同时报错时投递桌面提醒（若有达阈值渠道已按池宽保护临时移出池子，一并说明分级 TTL）。"""
    ordered = sorted(channel_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ch_summary = ", ".join(f"#{cid}×{cnt}" for cid, cnt in ordered[:5])
    if len(ordered) > 5:
        ch_summary += f" 等{len(ordered)}个渠道"
    if blacklisted_channels:
        ttl_map = channel_ttl_s or {}
        ev_str = ", ".join(
            f"#{cid}({max(1, int(round(float(ttl_map.get(cid, TEMP_BLACKLIST_TTL_TIERS_S[0])) / 60)))}m)"
            for cid in blacklisted_channels
        )
        title = "A6API 多渠道频繁报错（已风控移出）"
        extra = ""
        if skipped_for_pool_width:
            sk_str = ", ".join(f"#{cid}" for cid in skipped_for_pool_width)
            extra = f"；因池宽下限保留 {sk_str}"
        rem_str = f"，剩余可用候选 {remaining_candidates} 个" if remaining_candidates is not None else ""
        message = (
            f"{model} 近5分钟 {total_errors} 次报错（{ch_summary}），"
            f"已临时移出 {ev_str}（{rem_str.lstrip('，')}{extra}）"
        )
    else:
        title = "A6API 多渠道频繁报错（已透传）"
        message = f"{model} 近5分钟 {total_errors} 次报错涉及 {len(ordered)} 个渠道（{ch_summary}），未自动拉黑，请人工排查"
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    try:
        from .._host_bridge import notify_mac as _mac_notify
        return bool(_mac_notify(title, message, url=url, group=f"a6api-multi-err-{model}"))
    except Exception:  # noqa: BLE001 — 通知失败不得中断主调查链
        return False


def _notify_telegram_burst(
    *,
    kind: str,
    model: str,
    total_errors: int,
    channel_counts: dict[int, int],
    evict_reason: str = "",
    blacklisted_channels: list[int] | None = None,
    skipped_for_pool_width: list[int] | None = None,
    remaining_candidates: int | None = None,
    ttl_s: float | None = None,
    channel_ttl_s: dict[int, float] | None = None,
    alert_reason: str = "",
) -> bool:
    """渠道风控拉黑满 30 分钟时投递 Telegram 提醒（区分报错 vs 性能异常，绝不把缓存/慢响应误报为报错）。"""
    host = _facade_attr("_host_tag", _host_tag)()
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    _reason_labels = {
        "a6api_cache_drop": ("缓存掉档", "次低缓存"),
        "a6api_slow_response": ("响应过慢", "次慢响应"),
        "a6api_price_spike": ("计费涨价", "次涨价"),
    }
    label, unit = _reason_labels.get(alert_reason, ("高频报错", "次报错"))
    if kind == "single_channel":
        cid = next(iter(channel_counts))
        eff_ttl = float(ttl_s) if ttl_s is not None else float(TEMP_BLACKLIST_TTL_TIERS_S[0])
        ttl_min = max(1, int(round(eff_ttl / 60)))
        title = f"[A6API 单渠道{label}] {model}"
        message = (
            f"节点: {host}\n"
            f"近5分钟 {total_errors} {unit}均来自渠道 #{cid}，已临时拉黑 {ttl_min} 分钟"
            f"（移出订阅池: {evict_reason or 'skipped'}）"
        )
    else:
        ordered = sorted(channel_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        ch_summary = ", ".join(f"#{cid}×{cnt}" for cid, cnt in ordered[:5])
        if len(ordered) > 5:
            ch_summary += f" 等{len(ordered)}个渠道"
        title = f"[A6API 多渠道{label}] {model}"
        if blacklisted_channels:
            ttl_map = channel_ttl_s or {}
            ev_str = ", ".join(
                f"#{cid}({max(1, int(round(float(ttl_map.get(cid, TEMP_BLACKLIST_TTL_TIERS_S[0])) / 60)))}m)"
                for cid in blacklisted_channels
            )
            rem_str = f"，剩余可用候选 {remaining_candidates} 个" if remaining_candidates is not None else ""
            skip_str = (
                f"\n池宽保护保留: {', '.join(f'#{cid}' for cid in skipped_for_pool_width)}"
                if skipped_for_pool_width
                else ""
            )
            message = (
                f"节点: {host}\n"
                f"近5分钟 {total_errors} {unit}涉及 {len(ordered)} 个渠道（{ch_summary}）\n"
                f"已风控临时移出 {ev_str}（换池: {evict_reason or 'skipped'}{rem_str}）"
                f"{skip_str}"
            )
        else:
            message = (
                f"节点: {host}\n"
                f"近5分钟 {total_errors} {unit}涉及 {len(ordered)} 个渠道（{ch_summary}），"
                "已原样透传未拉黑，请人工排查"
            )
    try:
        from .._host_bridge import notify_telegram as _tg_notify
        return bool(_tg_notify(title, message, url=url))
    except Exception:  # noqa: BLE001 — 通知失败不得中断主调查链
        return False
