"""A6API 请求路径线路证据与成员身份辅助（Layer 1 纯函数层，自 `a6api_pool_ops` 正交拆出）。

职责：成员身份/熔断辅助读面（`_member_ids` / `is_circuit_blocked` 等）、
channel-health 不可用线路证据（`channel_deny_channels` /
`channel_local_failure_signals`，`member_targets` deny_fn 唯一真源）、
扣费明细加载与成本失血/缓存坍缩检测。零网络 I/O、零 Layer 2/3 依赖；
`a6api_pool_ops` 经导入回绑继续对外再导出全部符号，调用方无需改动。
"""
from __future__ import annotations

import json
import math
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Iterable

from . import channel_ranker as _cr
from . import pool_preview

def _num(value) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _epoch_of(value) -> float | None:
    """行内时间戳 → epoch 秒（数字 / ISO-8601 / 秒级字符串）；解析不了 → None。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if math.isfinite(num) else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            num = float(text)
        except ValueError:
            pass
        else:
            return num if math.isfinite(num) else None
        try:
            return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def _member_ids(sub: dict | None) -> "list[int] | None":
    """订阅当前手动池在册成员 id（`removed_at != 0` 历史不计入；身份不可判定 → None）。"""
    if not isinstance(sub, dict):
        return None
    return pool_preview.manual_member_ids(sub)


def _member_defects(sub: dict | None) -> list[str]:
    return pool_preview.manual_member_defects(sub) if isinstance(sub, dict) else ["subscription_invalid"]


CIRCUIT_BLOCKED_STATES = frozenset({"cooling", "open", "half_open"})
DEAD_INEFFECTIVE_REASONS = frozenset({"supplier_unavailable", "user_channel_disabled"})
DEAD_MEMBER_STATES = frozenset({"listing_unavailable", "listing_deleted"})


def is_circuit_blocked(obj: object) -> bool:
    """渠道或成员是否处于平台熔断/冷却拦截态（同时检查 circuit_status 与 cooldown_status）。"""
    if not isinstance(obj, dict):
        return False
    if obj.get("circuit_blocked") is True:
        return True
    for key in ("circuit_status", "cooldown_status"):
        st = obj.get(key)
        if isinstance(st, dict):
            state = str(st.get("state") or "").strip().lower()
            if state in CIRCUIT_BLOCKED_STATES:
                return True
    return False


def _is_dead_member_entry(raw: object) -> bool:
    """在册成员是否已明确失效/不可调度（下架、供应商停用或用户禁用，非临时熔断）。"""
    if not isinstance(raw, dict):
        return False
    if raw.get("route_effective") is True:
        return False
    reason = str(raw.get("ineffective_reason") or "").strip().lower()
    state = str(raw.get("state") or "").strip().lower()
    return reason in DEAD_INEFFECTIVE_REASONS or state in DEAD_MEMBER_STATES


def _dead_member_ids(sub: dict | None) -> list[int]:
    """当前在册但明确失效（下架/禁用）的渠道 id，不计入历史 removed_at != 0。"""
    if _member_ids(sub) is None:
        return []
    return sorted(
        m.channel_id for m in pool_preview.manual_members(sub)
        if _is_dead_member_entry(m.raw)
    )


def _cooling_member_ids(sub: dict | None) -> list[int]:
    """当前在册且 route_effective=True，但处于平台熔断冷却/半开的渠道 id。"""
    if _member_ids(sub) is None:
        return []
    return sorted(
        m.channel_id for m in pool_preview.manual_members(sub)
        if m.route_effective is True and is_circuit_blocked(m.raw)
    )


def _schedulable_member_ids(sub: dict | None) -> "list[int] | None":
    """当前可调度手动池成员 id（`removed_at == 0` 且 `route_effective is True`）。"""
    if _member_ids(sub) is None:
        return None
    return sorted(
        m.channel_id for m in pool_preview.manual_members(sub) if m.route_effective is True
    )


def _historical_member_ids(sub: dict | None) -> list[int]:
    """已移除历史记录（`removed_at != 0`）的 channel_id，只作审计显示。"""
    return sorted(_member_removed_at(sub))


def _member_created_at(sub: dict | None) -> dict[int, float]:
    """在册手动成员的 `created_at` epoch 秒（平台自带，用于无中心多机因果守卫与浸泡窗）。"""
    if not isinstance(sub, dict) or not isinstance(sub.get("channels"), list):
        return {}
    out: dict[int, float] = {}
    for entry in sub["channels"]:
        if not isinstance(entry, dict):
            continue
        rem = entry.get("removed_at")
        if rem not in (None, 0, "0") and not isinstance(rem, bool):
            continue
        cid = entry.get("channel_id")
        if not isinstance(cid, int) or isinstance(cid, bool) or cid <= 0:
            continue
        ts = _epoch_of(entry.get("created_at"))
        if ts is not None and ts > 0:
            out[cid] = max(out.get(cid, 0.0), ts)
    return out


def _member_removed_at(sub: dict | None) -> dict[int, float]:
    """历史已移除条目的最新 `removed_at` epoch 秒（平台自带，用于无中心防旧快照反手加回）。"""
    if not isinstance(sub, dict) or not isinstance(sub.get("channels"), list):
        return {}
    out: dict[int, float] = {}
    for entry in sub["channels"]:
        if not isinstance(entry, dict):
            continue
        rem = entry.get("removed_at")
        if rem in (None, 0, "0") or isinstance(rem, bool):
            continue
        cid = entry.get("channel_id")
        if not isinstance(cid, int) or isinstance(cid, bool) or cid <= 0:
            continue
        ts = _epoch_of(rem)
        if ts is not None and ts > 0:
            out[cid] = max(out.get(cid, 0.0), ts)
    return out


# 请求路径线路证据 → 成员池自动修复接线（2026-11-27 实证缺口，自 a6api_pool_gates
# 迁入控制模块体量）：relay 请求路径把不可用/被拒线路记进 channel-health.json，但慢层
# 成员池从不读它 → 坏线路一直留在订阅池被打（deepseek-v4.1-flash-1017 的 7085/7288 被
# deny 却未被剔除）。这里是 member_targets deny_fn 的唯一真源 → hard_unhealthy →
# remove_member 自动剔除，下个 apply tick 生效。坏/缺文件 → 空集（fail-open，绝不阻
# 断 apply）。
from ._compat import env_get, resolve_cache_path

CHANNEL_HEALTH_PATH = resolve_cache_path("a6api-router", "channel-health.json")
UNAVAILABLE_CHANNELS_PATH: Path | None = None
UNAVAILABLE_CHANNEL_TTL_S = 6 * 3600
TEMP_BLACKLIST_TTL_TIERS_S: tuple[int, ...] = (5 * 60, 10 * 60, 30 * 60)  # 分级递进熔断 TTL：5m → 10m → 30m
TEMP_BLACKLIST_STRIKE_WINDOW_S = 2 * 3600.0  # 2 小时回溯窗：连续 2h 无再犯自动重置回 5 分钟档


def _unavailable_channels_path(path: Path | None = None) -> Path:
    if path is not None:
        return Path(path)
    if UNAVAILABLE_CHANNELS_PATH is not None:
        return Path(UNAVAILABLE_CHANNELS_PATH)
    override_dir = env_get("MAGPIE_ROUTE_WRITE_STATE_DIR", "DOTAI_ROUTE_WRITE_STATE_DIR")
    if override_dir:
        return Path(override_dir).expanduser() / "unavailable-channels.json"
    return Path(CHANNEL_HEALTH_PATH).parent / "unavailable-channels.json"
POOL_DENY_EVICT_MIN = 3  # events 明细兜底阈值：与写面 DENY_MIN_FAILURES 单一真源
# （2026-11-27 会诊决议 A8：deny 列表恒进为主路径；events 分支是防手改/旧格式文件的
# 纵深防御，阈值故意同写面——任何 count≥3 已被写面聚合进 deny 列表，此分支可证冗余）
# 运行时示例：7288 deny∈名单（累计 208 次拒绝）但 events=4 —— deny 恒进已覆盖。
CHANNEL_DENY_MAX_AGE_S = 24 * 3600
CHANNEL_LOCAL_SIGNAL_MAX_AGE_S = 6 * 3600


def _load_channel_health_doc(
    path: Path | None = None,
    *,
    max_age_s: float | None = None,
    now: float | None = None,
) -> dict | None:
    """读取 `channel-health.json` 并校验新鲜度（超龄返回 None，防僵尸故障长期滞留）。"""
    target = Path(path) if path is not None else CHANNEL_HEALTH_PATH
    try:
        raw_text = target.read_text(encoding="utf-8")
        data = json.loads(raw_text)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    if max_age_s is not None and max_age_s > 0:
        now_ts = time.time() if now is None else float(now)
        ts = _epoch_of(data.get("generated_at") or data.get("updated_at") or data.get("observed_at"))
        if ts is None:
            try:
                ts = float(target.stat().st_mtime)
            except OSError:
                ts = None
        if ts is not None and (now_ts - ts) > float(max_age_s):
            return None
    return data


def load_unavailable_channels(
    model: str | None,
    *,
    path: Path | None = None,
    now: float | None = None,
    include_peer: bool = True,
    frame: Any = None,
) -> set[int]:
    """读取尚未过期的上游 400 `channel_disabled_or_unavailable` 临时排除集合（6h TTL，自动过期）。"""
    if not model:
        return set()
    now_ts = time.time() if now is None else float(now)
    out: set[int] = set()
    target = _unavailable_channels_path(path)
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        data = None
    if isinstance(data, dict):
        by_model = data.get("models")
        entries = by_model.get(model) if isinstance(by_model, dict) else None
        if isinstance(entries, dict):
            for raw_cid, raw_exp in entries.items():
                try:
                    cid = int(raw_cid)
                    exp = float(raw_exp)
                except (TypeError, ValueError):
                    continue
                if cid > 0 and exp > now_ts:
                    out.add(cid)
    if path is None and include_peer:
        try:
            from . import peer_sync as _peer_sync
            out.update(_peer_sync.peer_unavailable_channels(model, now=now_ts, frame=frame))
        except Exception:  # noqa: BLE001 — peer 同步失败永不阻断本机读路径
            pass
    return out


def _prune_strike_map(raw_strikes: Any, now_ts: float, strike_window_s: float) -> dict[str, dict[str, dict[str, Any]]]:
    """清理超过回溯窗的历史熔断计数，返回干净的 `{model: {cid_str: {count, last_ts, last_expires_at}}}`。"""
    out: dict[str, dict[str, dict[str, Any]]] = {}
    if not isinstance(raw_strikes, dict):
        return out
    for m_key, m_entries in raw_strikes.items():
        if not isinstance(m_key, str) or not m_key or not isinstance(m_entries, dict):
            continue
        kept: dict[str, dict[str, Any]] = {}
        for k, v in m_entries.items():
            if not isinstance(v, dict):
                continue
            try:
                cid = int(k)
                cnt = int(v.get("count") or 0)
                last_ts = float(v.get("last_ts") or 0.0)
                last_exp = float(v.get("last_expires_at") or last_ts)
            except (TypeError, ValueError):
                continue
            anchor = max(last_ts, last_exp)
            if cid > 0 and cnt > 0 and anchor > 0 and (now_ts - anchor) <= float(strike_window_s):
                kept[str(cid)] = {
                    "count": cnt,
                    "last_ts": round(last_ts, 3),
                    "last_expires_at": round(last_exp, 3),
                }
        if kept:
            out[m_key] = kept
    return out


def _write_unavailable_doc(target: Path, now_ts: float, models_clean: dict[str, dict[str, float]], strikes_clean: dict[str, dict[str, dict[str, Any]]]) -> None:
    doc: dict[str, Any] = {"schema_version": 1, "updated_at": round(now_ts, 3), "models": models_clean}
    if strikes_clean:
        doc["strikes"] = strikes_clean
    payload = json.dumps(doc, ensure_ascii=False, indent=2) + "\n"
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.tmp.{os.getpid()}")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, target)
    except OSError:
        pass


def record_unavailable_channel(
    model: str,
    channel_id: int,
    *,
    ttl_s: float = UNAVAILABLE_CHANNEL_TTL_S,
    path: Path | None = None,
    now: float | None = None,
    reason: str = "",
    errors: int = 0,
    strikes: int = 0,
) -> None:
    """将上游明确返回 `channel_disabled_or_unavailable` 的渠道记入有界 TTL 侧车（自动剪枝过期项并保留分级计数）。"""
    if not model or not isinstance(channel_id, int) or isinstance(channel_id, bool) or channel_id <= 0:
        return
    target = _unavailable_channels_path(path)
    now_ts = time.time() if now is None else float(now)
    try:
        existing = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        existing = {}
    models_map = existing.get("models") if isinstance(existing, dict) else {}
    if not isinstance(models_map, dict):
        models_map = {}
    cleaned: dict[str, dict[str, float]] = {}
    for m_key, m_entries in models_map.items():
        if not isinstance(m_key, str) or not isinstance(m_entries, dict):
            continue
        kept = {}
        for k, v in m_entries.items():
            try:
                if int(k) > 0 and float(v) > now_ts:
                    kept[str(int(k))] = float(v)
            except (TypeError, ValueError):
                continue
        if kept:
            cleaned[m_key] = kept
    strikes_clean = _prune_strike_map(
        existing.get("strikes") if isinstance(existing, dict) else None,
        now_ts,
        TEMP_BLACKLIST_STRIKE_WINDOW_S,
    )
    expires_at = round(now_ts + float(ttl_s), 3)
    cleaned.setdefault(model, {})[str(int(channel_id))] = expires_at
    _write_unavailable_doc(target, now_ts, cleaned, strikes_clean)
    if path is None:
        try:
            from . import peer_sync as _peer_sync
            _peer_sync.publish_unavailable(
                model,
                int(channel_id),
                expires_at=expires_at,
                reason=reason,
                errors=errors,
                strikes=strikes,
                now=now_ts,
            )
        except Exception:  # noqa: BLE001
            pass


def record_tiered_unavailable_channel(
    model: str,
    channel_id: int,
    *,
    tiers: tuple[float, ...] = TEMP_BLACKLIST_TTL_TIERS_S,
    strike_window_s: float = TEMP_BLACKLIST_STRIKE_WINDOW_S,
    path: Path | None = None,
    now: float | None = None,
    reason: str = "",
    errors: int = 0,
) -> tuple[float, int]:
    """分级递进临时熔断（默认 5m → 10m → 30m）：

    - 首次熔断（或距上次解禁已过回溯窗 `strike_window_s`）：1 档（5 分钟，短平快释放）；
    - 同一次仍在封禁期内收到重复告警（`now < prev_exp`）：维持当前档位不误升级，且不缩短原到期时间；
    - 解禁回池后在回溯窗内再次出问题（`now >= prev_exp`）：递增升级（5m → 10m → 30m 封顶）。
    返回 `(applied_ttl_s, tier_level)`。
    """
    eff_tiers = tuple(float(t) for t in tiers if float(t) > 0) or (300.0, 600.0, 1800.0)
    if not model or not isinstance(channel_id, int) or isinstance(channel_id, bool) or channel_id <= 0:
        return eff_tiers[0], 1
    target = _unavailable_channels_path(path)
    now_ts = time.time() if now is None else float(now)
    try:
        existing = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        existing = {}
    models_map = existing.get("models") if isinstance(existing, dict) else {}
    if not isinstance(models_map, dict):
        models_map = {}
    cleaned: dict[str, dict[str, float]] = {}
    for m_key, m_entries in models_map.items():
        if not isinstance(m_key, str) or not isinstance(m_entries, dict):
            continue
        kept = {}
        for k, v in m_entries.items():
            try:
                if int(k) > 0 and float(v) > now_ts:
                    kept[str(int(k))] = float(v)
            except (TypeError, ValueError):
                continue
        if kept:
            cleaned[m_key] = kept

    strikes_clean = _prune_strike_map(
        existing.get("strikes") if isinstance(existing, dict) else None,
        now_ts,
        strike_window_s,
    )
    cid_str = str(int(channel_id))
    prev_exp = float((cleaned.get(model) or {}).get(cid_str) or 0.0)
    prev_strike = (strikes_clean.get(model) or {}).get(cid_str)
    prev_count = int(prev_strike.get("count") or 0) if isinstance(prev_strike, dict) else 0

    if prev_exp > now_ts:
        # 仍在当前封禁窗口内：属同一次事件，严禁滑动延寿原到期时间或重复刷盘/刷 Dropbox
        strike_count = max(1, min(prev_count or 1, len(eff_tiers)))
        return float(eff_tiers[strike_count - 1]), int(strike_count)
    if prev_count > 0:
        # 上一次封禁已到期放回池子，在回溯窗内再次故障：递增升级
        strike_count = min(prev_count + 1, len(eff_tiers))
    else:
        strike_count = 1

    ttl_s = eff_tiers[strike_count - 1]
    expires_at = round(now_ts + ttl_s, 3)
    cleaned.setdefault(model, {})[cid_str] = expires_at
    strikes_clean.setdefault(model, {})[cid_str] = {
        "count": strike_count,
        "last_ts": round(now_ts, 3),
        "last_expires_at": expires_at,
    }
    _write_unavailable_doc(target, now_ts, cleaned, strikes_clean)
    if path is None:
        try:
            from . import peer_sync as _peer_sync
            _peer_sync.publish_unavailable(
                model,
                int(channel_id),
                expires_at=expires_at,
                reason=reason,
                errors=errors,
                strikes=strike_count,
                now=now_ts,
            )
        except Exception:  # noqa: BLE001
            pass
    return float(ttl_s), int(strike_count)


def channel_deny_channels(model: str | None,
                          path: Path | None = None,
                          *,
                          now: float | None = None,
                          max_age_s: float | None = CHANNEL_DENY_MAX_AGE_S,
                          include_peer: bool = True,
                          eligible_ids: set[int] | None = None,
                          extra_excluded: set[int] | None = None,
                          frame: Any = None) -> set[int]:
    """请求路径线路证据 → 不可选线路集合。

    口径：`deny.<model>` 列表恒排除；`events` 明细同模型累计 count ≥ POOL_DENY_EVICT_MIN
    也排除；默认读面同时并入未过期的本机与他机临时风控集合（传入 `eligible_ids` 时经
    `select_pool_safe_peer_denies` 守住剩余池宽 ≥2，且计入 `extra_excluded` 防硬/软联合打穿窄池）。
    """
    if not model:
        return set()
    eff_now = frame.now if (now is None and frame is not None) else now
    local_bad: set[int] = set()
    if path is None:
        local_bad.update(load_unavailable_channels(model, now=eff_now, include_peer=False))
    data = _load_channel_health_doc(path, max_age_s=max_age_s, now=eff_now)
    if data is not None:
        deny = data.get("deny") or {}
        if isinstance(deny, dict):
            for cid in deny.get(model) or []:
                if isinstance(cid, int) and not isinstance(cid, bool):
                    local_bad.add(cid)
                elif isinstance(cid, str) and cid.isdigit():
                    local_bad.add(int(cid))
        events = data.get("events") or []
        if isinstance(events, list):
            for row in events:
                if not isinstance(row, dict) or row.get("model") != model:
                    continue
                count = row.get("count")
                if isinstance(count, int) and not isinstance(count, bool) and count >= POOL_DENY_EVICT_MIN:
                    cid = row.get("channel")
                    if isinstance(cid, int) and not isinstance(cid, bool):
                        local_bad.add(cid)
                    elif isinstance(cid, str) and cid.isdigit():
                        local_bad.add(int(cid))
    bad = set(local_bad)
    if path is None and include_peer and eligible_ids is not None:
        try:
            from . import peer_sync as _peer_sync
            peer_entries = dict(_peer_sync.peer_unavailable_channels(model, now=eff_now, frame=frame))
            p_deny, _, _ = _peer_sync.peer_channel_health(model, now=eff_now, frame=frame)
            for cid in p_deny:
                peer_entries.setdefault(cid, {"expires_at": 0.0, "errors": 3})
            bad.update(
                _peer_sync.select_pool_safe_peer_denies(
                    peer_entries,
                    eligible_ids=eligible_ids,
                    local_denied=local_bad | set(extra_excluded or ()),
                )
            )
        except Exception:  # noqa: BLE001
            pass
    return bad


LOCAL_FAIL_MIN_SAMPLES = 5
LOCAL_FAIL_MIN_ERRORS = 2
LOCAL_FAIL_WARN_RATE = 0.20
LOCAL_FAIL_SOFT_DENY_RATE = 0.50


def channel_local_failure_signals(
    model: str | None,
    path: Path | None = None,
    *,
    now: float | None = None,
    max_age_s: float | None = CHANNEL_LOCAL_SIGNAL_MAX_AGE_S,
    include_peer: bool = True,
    eligible_ids: set[int] | None = None,
    already_excluded: set[int] | None = None,
    frame: Any = None,
) -> tuple[dict[int, float], set[int]]:
    """从 `channel-health.json`（账号控制台 24h 同窗 ok + events 计数）提炼失败惩罚与软排除。

    返回 `(multipliers, soft_deny)`：
      - 样本 `ok + fail >= 5` 且 `fail >= 2` 且 `fail_rate > 20%` → 有界惩罚 `1.0..3.0`；
      - 样本 `ok + fail >= 5` 且 `fail >= 3` 且 `fail_rate >= 50%` → 加入 `soft_deny`。
    文件缺失/损坏/超龄（默认 > 6h）返回 `({}, set())`（fail-open，不阻断主流程且不污染共享缓存）。
    """
    if not model:
        return {}, set()
    eff_now = frame.now if (now is None and frame is not None) else now
    data = _load_channel_health_doc(path, max_age_s=max_age_s, now=eff_now)
    mults: dict[int, float] = {}
    soft_deny: set[int] = set()
    if data is not None:
        ok_map: dict[int, int] = {}
        ok_section = (data.get("ok") or {}).get(model)
        if isinstance(ok_section, dict):
            for raw_cid, cnt in ok_section.items():
                try:
                    cid = int(raw_cid)
                    n = int(cnt)
                except (TypeError, ValueError):
                    continue
                if cid > 0 and n > 0:
                    ok_map[cid] = n

        fail_map: dict[int, int] = {}
        for row in (data.get("events") or []):
            if not isinstance(row, dict) or row.get("model") != model:
                continue
            raw_cid = row.get("channel")
            cnt = row.get("count", 0)
            try:
                cid = int(raw_cid)
                n = int(cnt)
            except (TypeError, ValueError):
                continue
            if cid > 0 and n > 0:
                fail_map[cid] = fail_map.get(cid, 0) + n

        for cid, fails in fail_map.items():
            if fails < LOCAL_FAIL_MIN_ERRORS:
                continue
            total = fails + ok_map.get(cid, 0)
            if total < LOCAL_FAIL_MIN_SAMPLES:
                continue
            fail_rate = fails / total
            if fail_rate > LOCAL_FAIL_WARN_RATE:
                mults[cid] = round(1.0 + min(2.0, fail_rate * 3.0), 4)
            if fails >= 3 and fail_rate >= LOCAL_FAIL_SOFT_DENY_RATE:
                soft_deny.add(cid)

    if path is None and include_peer:
        try:
            from . import peer_sync as _peer_sync
            _, p_mults, p_soft = _peer_sync.peer_channel_health(model, now=eff_now, frame=frame)
            for cid, pmult in p_mults.items():
                if pmult > mults.get(cid, 1.0):
                    mults[cid] = pmult
            if p_soft and eligible_ids is not None:
                peer_soft_entries = {cid: {"expires_at": 0.0, "errors": 3} for cid in p_soft}
                base_excluded = set(soft_deny) | set(already_excluded or ())
                soft_deny.update(
                    _peer_sync.select_pool_safe_peer_denies(
                        peer_soft_entries,
                        eligible_ids=eligible_ids,
                        local_denied=base_excluded,
                    )
                )
        except Exception:  # noqa: BLE001
            pass
    return mults, soft_deny


#: 证据硬剔理由（plan/apply 共用）：满足严格门也不能阻止这些删除。
EVIDENCE_HARD_REASONS = frozenset({"hard_unhealthy", "price_asc_hijacker", "degraded_spread"})
#: 新增失败轮仍允许执行的硬剔子集（硬坏与低价劫持即使无关 add 失败也必须清理，前提仍守住 min_keep）。
ADD_FAILURE_EVICT_REASONS = frozenset({"hard_unhealthy", "price_asc_hijacker"})
POOL_EVICT_CACHE_HIT_BPS = 3000
POOL_CACHE_EVICT_MIN_SAMPLES = 20
PRICE_ASC_HIJACK_ADMIT_TOL = 1.18
PRICE_ASC_HIJACK_EVICT_TOL = 1.26

COST_BLEED_WINDOW_S = 6 * 3600
COST_BLEED_MIN_CALLS = 20
COST_BLEED_MIN_SHARE = 0.60
COST_BLEED_RAW_SPREAD = 1.12


def load_a6api_charge_rows(state_dir: Path | None = None) -> list[dict]:
    """只读加载本地 billing-guard/charge_snapshot.json 的 a6api 扣费明细行（零远端请求）。"""
    from . import billing_events as _be
    base = _be.state_dir(state_dir)
    path = Path(base) / "charge_snapshot.json"
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    stations = doc.get("stations") if isinstance(doc, dict) else None
    a6 = stations.get("a6api") if isinstance(stations, dict) else None
    rows = a6.get("rows") if isinstance(a6, dict) else None
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


_BLEED_BAD_FAILURE_CODES = frozenset({
    "all_upstreams_failed",
    "upstream_unavailable_retry",
    "upstream_unavailable",
    "upstream_error",
    "upstream_invalid_response",
    "do_request_failed",
    "empty_response",
    "empty_stream_response",
})


def _is_healthy_bleed_peer(row: dict) -> bool:
    """判断市场行是否具备作为成本渗血低价对照基线的健康资质（排除残血/无缓存/禁用/冷却/未恢复故障渠道）。"""
    if row.get("user_channel_disabled") is True or row.get("supplier_channel_disabled") is True:
        return False
    avail = row.get("listing_availability")
    if avail is False or avail == 0:
        return False
    if _cr._is_row_cooling(row) or _cr.is_tail_outage(row) or _is_cache_collapsed(row):
        return False
    sr24 = _num(row.get("success_rate_24h"))
    if sr24 is not None and sr24 < 9000:
        return False
    sr_rec = _num(row.get("recent_success_rate"))
    samples = _num(row.get("sample_count"))
    if sr_rec is not None and (samples is None or samples >= 20) and sr_rec < 8500:
        return False
    failure = str(row.get("last_failure_code") or "").strip()
    if failure in _BLEED_BAD_FAILURE_CODES:
        fail_at = _num(row.get("last_failure_at"))
        ok_at = _num(row.get("last_success_at"))
        if fail_at is None or ok_at is None or fail_at <= 0 or ok_at <= 0 or fail_at >= ok_at:
            return False
    return True


def _row_eff_cost_estimate(row: dict) -> float | None:
    """仅作成本渗血预筛的有效成本估算（防止低裸价低缓存劫持渠借刀误杀高缓存最优主渠）。"""
    try:
        p, _pflags = _cr.prices(row)
        h = _cr.cache_rate(row, [])
        if p is None or h is None:
            return None
        eff = _cr.effective_cost(p, h, _cr.Workload())
        return float(eff) if (eff is not None and math.isfinite(float(eff)) and float(eff) > 0) else None
    except (TypeError, ValueError, KeyError):
        return None


def _normal_raw_anchor(values: Iterable[float], *, promo_gap: float = 3.0) -> float | None:
    """常态挂牌裸价锚点：与 channel_ranker._normal_anchor_index 同口径，仅跳过前排孤立单条极端促销，绝不把尾部 12×–20× 贵渠当锚点。"""
    ordered = sorted(v for v in values if math.isfinite(v) and v > 0)
    n = len(ordered)
    if n == 0:
        return None
    if n < 4:
        return ordered[0]
    nxt = ordered[1]
    if (
        nxt >= ordered[0] * promo_gap
        and ordered[2] < nxt * 2.0
        and ordered[3] < nxt * 2.0
    ):
        return nxt
    return ordered[0]


def _is_consume_charge_type(row_type: object) -> bool:
    """判断扣费明细行 type 是否为消费记录（None 兼容旧格式；2 / 2.0 / '2' 视为消费）。"""
    if row_type is None:
        return True
    if isinstance(row_type, bool):
        return False
    if isinstance(row_type, (int, float)):
        return math.isfinite(float(row_type)) and float(row_type) == 2.0
    text = str(row_type).strip()
    if text == "2":
        return True
    try:
        return float(text) == 2.0
    except ValueError:
        return False


def detect_cost_bleed_channels(
    charge_rows: Iterable[dict],
    live_rows: Iterable[dict],
    subs_by_model: dict[str, list[dict]],
    *,
    now: float | None = None,
    window_s: float = COST_BLEED_WINDOW_S,
    min_calls: int = COST_BLEED_MIN_CALLS,
    min_share: float = COST_BLEED_MIN_SHARE,
    raw_spread: float = COST_BLEED_RAW_SPREAD,
    excluded_peers_by_model: Mapping[str, set[int]] | None = None,
) -> dict[str, set[int]]:
    """动态成本渗血检测（纯函数）：识别被 A6API 粘滞亲和锁死烧钱的偏贵池成员。

    触发条件（全满足才触发，防误伤与乒乓）：
    1. 在滚动 `window_s`（默认 6h）内，该成员承载该模型 ≥`min_calls` 次消费调用（type==2）且占 ≥`min_share`（60%）总费用；
    2. 同一订阅池内存在至少 1 个**未冷却、健康（非无缓存/低成功率/未恢复故障/禁用/本地拒绝）且非极端促销离群**的更便宜同行；
    3. 该成员挂牌裸价 > 该健康常态同行裸价 × `raw_spread`（1.12×），且若两者皆可算有效成本，其有效成本亦高于该同行。
    """
    now_ts = time.time() if now is None else float(now)
    promo_gap = float(getattr(_cr, "DEFAULT_PROMO_GAP", 3.0))
    raw_by_mc: dict[tuple[str, int], float] = {}
    eff_by_mc: dict[tuple[str, int], float] = {}
    healthy_market_raws: dict[str, list[float]] = {}
    healthy_by_mc: dict[tuple[str, int], bool] = {}
    for row in live_rows:
        if not isinstance(row, dict):
            continue
        m = str(row.get("model_name") or "").strip()
        try:
            cid = int(row.get("channel_id"))
        except (TypeError, ValueError):
            continue
        if not m or cid <= 0:
            continue
        ratio = None
        for key in ("realtime_ratio_usd", "ratio"):
            val = _num(row.get(key))
            if val is not None and val > 0:
                ratio = val
                break
        if ratio is None:
            micros = _num(row.get("input_price_micros"))
            if micros is not None and micros > 0:
                ratio = micros / 1_000_000.0
        if ratio is not None and ratio > 0:
            raw_by_mc[(m, cid)] = ratio
            eff_val = _row_eff_cost_estimate(row)
            if eff_val is not None:
                eff_by_mc[(m, cid)] = eff_val
            is_ok = _is_healthy_bleed_peer(row)
            healthy_by_mc[(m, cid)] = is_ok
            if is_ok:
                healthy_market_raws.setdefault(m, []).append(ratio)

    spend_by_model: dict[str, dict[int, tuple[int, float]]] = {}
    for row in charge_rows:
        if not isinstance(row, dict):
            continue
        if not _is_consume_charge_type(row.get("type")):
            continue
        m = str(row.get("model_name") or "").strip()
        if not m:
            continue
        ts = _epoch_of(row.get("created_at"))
        if ts is not None and ts > 1e12:
            ts = ts / 1000.0
        if ts is None or (now_ts - ts) > float(window_s):
            continue
        try:
            cid = int(row.get("channel") or row.get("channel_id") or 0)
        except (TypeError, ValueError):
            continue
        q = _num(row.get("quota"))
        if cid <= 0 or q is None or q <= 0:
            continue
        slot = spend_by_model.setdefault(m, {})
        prev_n, prev_q = slot.get(cid, (0, 0.0))
        slot[cid] = (prev_n + 1, prev_q + q)

    bleed: dict[str, set[int]] = {}
    for model, subs in (subs_by_model or {}).items():
        if not subs:
            continue
        sub = pool_preview.canonical_subscription(subs) or subs[0]
        sched = set(_schedulable_member_ids(sub) or ())
        cooling = set(_cooling_member_ids(sub))
        excluded = set((excluded_peers_by_model or {}).get(model) or ())
        healthy_sched = sched - cooling - excluded
        if not healthy_sched:
            continue
        # 仅把健康且非极端促销离群的池内同行纳入基线池，防止残血 0% 缓存或 0.05× 促销离群误杀正常主渠
        market_anchor = _normal_raw_anchor(healthy_market_raws.get(model) or (), promo_gap=promo_gap)
        promo_floor = (market_anchor / promo_gap) if (market_anchor is not None and market_anchor > 0) else 0.0
        peer_raws = {
            cid: raw_by_mc[(model, cid)]
            for cid in healthy_sched
            if (model, cid) in raw_by_mc
            and healthy_by_mc.get((model, cid), False)
            and raw_by_mc[(model, cid)] >= promo_floor - 1e-12
        }
        if not peer_raws:
            continue
        per_cid = spend_by_model.get(model) or {}
        total_q = sum(q for _, q in per_cid.values())
        if total_q <= 0:
            continue
        # 遍历 6h 窗口内实际发生大额消费的渠道（含刚被驱逐出池的渗血渠），避免驱逐后下一轮失忆复活导致 add/remove 乒乓
        flagged: set[int] = set()
        for cid, (calls, q) in per_cid.items():
            if calls < int(min_calls) or (q / total_q) < float(min_share):
                continue
            ratio = raw_by_mc.get((model, cid))
            if ratio is None or ratio <= 0:
                continue
            cand_eff = eff_by_mc.get((model, cid))
            has_cheaper_peer = any(
                pid != cid
                and ratio > pr * float(raw_spread)
                and (
                    cand_eff is None
                    or (model, pid) not in eff_by_mc
                    or cand_eff > eff_by_mc[(model, pid)]
                )
                for pid, pr in peer_raws.items()
            )
            if has_cheaper_peer:
                flagged.add(cid)
        if flagged:
            bleed[model] = flagged
    return bleed


def _cache_evict_floor_bps(model: str | None) -> int:
    """按模型取缓存坍缩硬剔除地板（routing-policy.json `canonical_floor_bps` 优先，缺省 3000）。"""
    if model:
        floors = _cr.routing_policy.load_cache_floors()
        entry = floors.get(str(model))
        if isinstance(entry, dict):
            ov = entry.get("override_bps")
            raw = entry.get("canonical_floor_bps") if ov is None else ov
            if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
                return int(raw)
    return POOL_EVICT_CACHE_HIT_BPS


def _is_cache_collapsed(row: dict, *, floor_bps: int | None = None) -> bool:
    """缓存命中结构性坍缩（24h 命中率低于模型地板、显式 zero 态或描述自述无缓且缺有效命中）。"""
    state = row.get("cache_hit_state")
    hit = row.get("cache_hit_rate_24h")
    floor = _cache_evict_floor_bps(row.get("model_name")) if floor_bps is None else int(floor_bps)
    samples = row.get("sample_count")
    has_enough_samples = (
        isinstance(samples, (int, float))
        and not isinstance(samples, bool)
        and samples >= POOL_CACHE_EVICT_MIN_SAMPLES
    )
    if state == "zero":
        # 平台显式标 zero（即便 cache_hit_rate_24h 为 None）即确认无缓存：样本充足或描述自述无缓直接剔除
        return has_enough_samples or _cr.no_cache_description(row.get("description"))
    # cache_read 缺失率坍缩（2026-12-15）：实测事件 ≥20（盖章门槛，见
    # a6api_measured_hits.overlay_cache_rates）且过半缺 cache_read 字段 →
    # 无可验证缓存，按结构性坍缩剔除出成员候选。盖章与 hit 覆盖解耦：
    # 即便该行已有实测 hit（缺字段事件按 0 命中计入），missing_rate ≥0.5
    # 仍独立触发坍缩；无章行（hits-only 旧调用方）不受影响，其缺失已按
    # 0 命中计入实测 hit 走上方 hit 地板。
    missing_rate = row.get("measured_cache_missing_rate")
    if isinstance(missing_rate, (int, float)) and not isinstance(missing_rate, bool) \
            and float(missing_rate) >= 0.5:
        return True
    if not isinstance(hit, (int, float)) or isinstance(hit, bool):
        return _cr.no_cache_description(row.get("description"))
    if not has_enough_samples:
        return False
    return hit < floor


__all__ = [
    "ADD_FAILURE_EVICT_REASONS",
    "CHANNEL_DENY_MAX_AGE_S",
    "CHANNEL_HEALTH_PATH",
    "CHANNEL_LOCAL_SIGNAL_MAX_AGE_S",
    "CIRCUIT_BLOCKED_STATES",
    "COST_BLEED_MIN_CALLS",
    "COST_BLEED_MIN_SHARE",
    "COST_BLEED_RAW_SPREAD",
    "COST_BLEED_WINDOW_S",
    "DEAD_INEFFECTIVE_REASONS",
    "DEAD_MEMBER_STATES",
    "EVIDENCE_HARD_REASONS",
    "LOCAL_FAIL_MIN_ERRORS",
    "LOCAL_FAIL_MIN_SAMPLES",
    "LOCAL_FAIL_SOFT_DENY_RATE",
    "LOCAL_FAIL_WARN_RATE",
    "POOL_CACHE_EVICT_MIN_SAMPLES",
    "POOL_DENY_EVICT_MIN",
    "POOL_EVICT_CACHE_HIT_BPS",
    "PRICE_ASC_HIJACK_ADMIT_TOL",
    "PRICE_ASC_HIJACK_EVICT_TOL",
    "TEMP_BLACKLIST_STRIKE_WINDOW_S",
    "TEMP_BLACKLIST_TTL_TIERS_S",
    "UNAVAILABLE_CHANNELS_PATH",
    "UNAVAILABLE_CHANNEL_TTL_S",
    "_BLEED_BAD_FAILURE_CODES",
    "_cache_evict_floor_bps",
    "_cooling_member_ids",
    "_dead_member_ids",
    "_epoch_of",
    "_historical_member_ids",
    "_is_cache_collapsed",
    "_is_consume_charge_type",
    "_is_dead_member_entry",
    "_is_healthy_bleed_peer",
    "_load_channel_health_doc",
    "_member_created_at",
    "_member_defects",
    "_member_ids",
    "_member_removed_at",
    "_normal_raw_anchor",
    "_num",
    "_row_eff_cost_estimate",
    "_schedulable_member_ids",
    "_unavailable_channels_path",
    "channel_deny_channels",
    "channel_local_failure_signals",
    "detect_cost_bleed_channels",
    "is_circuit_blocked",
    "load_a6api_charge_rows",
    "load_unavailable_channels",
    "record_tiered_unavailable_channel",
    "record_unavailable_channel",
]
