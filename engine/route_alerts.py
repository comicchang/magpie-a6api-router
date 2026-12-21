"""路由错误事件账本与「即时调查」占位契约。

数据面（全部落在 billing-guard 状态目录，与失败账本同源）：

- `route-alerts.jsonl`：relay 在**错误发生的那一刻**写入的路由失败事件
  （站/运营商/模型/wire/状态码/原因/request_id）。同一错误只写一行，不聚合。
- `route-alert-investigations.jsonl`：`scripts/a6api_route_alert.py` 对该事件的调查
  结论（渠道归因 / 站余额读数 / 分类）。零探针：只读平台日志与余额面，不额外发付费请求。

**为什么不是定时调查**（2026-11-21 用户裁定）：周期性 doctor 探针是付费请求且延迟
（错误发生后最多等一个 interval），既制造「探针自己的失败」噪声，也不能覆盖已发生的
故障。现在调查由错误事件触发：relay 写事件 → 本机立刻跑一次定向调查。
定时任务保留的 `route-log-health`/`route-quarantine` 只做**事后归因与剔除**，不做探活。

本模块只做契约（路径/序列化/待调查判定），不写业务状态；写者分别是 relay（JS）与
`a6api_route_alert.py`（调查结论）。
"""
from __future__ import annotations

import datetime as _dt
import json
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

ALERTS_NAME = "route-alerts.jsonl"
INVESTIGATIONS_NAME = "route-alert-investigations.jsonl"
CACHE_ALERTS_NAME = "cache-alerts.jsonl"
REPO_ROOT_MARKER_NAME = "repo-root"
# 标记落盘位置的显式覆盖（测试隔离用）。默认仍挂在 billing_events.STATE_DIR 旁，
# 但那是**模块常量**：HOME/XDG 沙箱改不动它，用例只要传入临时 repo_root 就会把
# 真实标记（所有 magpie uvx shim 定位 checkout 的依据）写成临时目录。
REPO_ROOT_MARKER_ENV = "MAGPIE_REPO_ROOT_MARKER"


def state_dir(override: str | Path | None = None) -> Path:
    """与 billing-guard 状态目录同源（relay 的 findingsDir 就是它）。"""
    from . import billing_events

    return Path(billing_events.state_dir(override))


def alerts_path(override: str | Path | None = None) -> Path:
    return state_dir(override) / ALERTS_NAME


def investigations_path(override: str | Path | None = None) -> Path:
    return state_dir(override) / INVESTIGATIONS_NAME


def cache_alerts_path(override: str | Path | None = None) -> Path:
    return state_dir(override) / CACHE_ALERTS_NAME


def repo_root_marker_path() -> Path:
    """setup 写入的仓库根标记：relay 插件运行在 Magpie 进程里，无法可靠推断 checkout。

    `MAGPIE_REPO_ROOT_MARKER` 可覆盖落盘位置（测试隔离用）：默认路径挂在
    `billing_events.STATE_DIR` 这一模块常量旁，HOME 沙箱改不动它，用例无法靠
    环境隔离阻止把真实标记写成临时仓库。
    """
    from ._compat import env_get

    override = env_get(REPO_ROOT_MARKER_ENV, "DOTAI_REPO_ROOT_MARKER")
    if override:
        return Path(override).expanduser()
    from . import billing_events

    return Path(billing_events.STATE_DIR).parent / REPO_ROOT_MARKER_NAME


def write_repo_root_marker(repo_root: str | Path) -> Path:
    path = repo_root_marker_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(str(Path(repo_root).resolve()) + "\n", encoding="utf-8")
    tmp.replace(path)
    return path


def _ts(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = _dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_dt.timezone.utc)
    return parsed.timestamp()


def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    """读 jsonl；坏行跳过（证据面不能因一行坏档整体归零）。"""
    out: list[dict[str, Any]] = []
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return out
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict):
            out.append(row)
    return out


def alert_ts(alert: dict[str, Any]) -> float | None:
    return _ts(alert.get("ts"))


def is_deferred_missing_creds(row: dict[str, Any]) -> bool:
    """判定 relay 无 console 凭据即时调查留下的显式交接行（应交由持凭据的 drain 接手）。"""
    if row.get("investigator") != "relay_alert":
        return False
    rem = row.get("remediation")
    return isinstance(rem, dict) and rem.get("action") == "deferred_to_drain"


def investigated_ids(investigations: Iterable[dict[str, Any]]) -> set[str]:
    return {
        str(row.get("alert_id"))
        for row in investigations
        if isinstance(row.get("alert_id"), str)
        and row.get("alert_id")
        and not is_deferred_missing_creds(row)
    }


def pending_alerts(alerts: Iterable[dict[str, Any]],
                   investigations: Iterable[dict[str, Any]], *,
                   now: float, grace_s: float,
                   deferred_grace_s: float | None = None) -> list[dict[str, Any]]:
    """已发生但还没有调查结论的告警。

    `grace_s` 给 relay→调查进程的启动留余量（冷启动 + 平台日志可见性重试都在其内）；
    `deferred_grace_s` 给 relay 未实际 spawn（`deferred=True`）或因缺凭据延后给 drain 的告警
    单独的更短等待窗，避免白等完整宽限期；合并（coalesced）事件本来就不单独调查，不算待调查。
    """
    inv_list = list(investigations)
    done = investigated_ids(inv_list)
    deferred_by_relay = {
        str(row.get("alert_id"))
        for row in inv_list
        if isinstance(row.get("alert_id"), str)
        and row.get("alert_id")
        and is_deferred_missing_creds(row)
    }
    out: list[dict[str, Any]] = []
    for alert in alerts:
        alert_id = alert.get("alert_id")
        if not isinstance(alert_id, str) or not alert_id or alert_id in done:
            continue
        if alert.get("coalesced") is True:
            continue
        ts = alert_ts(alert)
        is_deferred = alert.get("deferred") is True or alert_id in deferred_by_relay
        eff_grace = deferred_grace_s if (deferred_grace_s is not None and is_deferred) else grace_s
        if ts is None or now - ts > 24 * 3600 or now - ts < eff_grace:
            continue
        out.append(alert)
    return out
