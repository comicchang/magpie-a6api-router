"""A6API 路由写闸、失败退避状态机、决策台账与文件互斥锁（正交持久化层）。

职责单一：
- 本机 `route_write_state.json` 的线程安全读改写与原子替换；
- `write_gate` / `record_write` / `mark_hard_write`（消费 429/503 Retry-After 与连续失败退避，不设每日死上限/共享墓碑）；
- `_ApplyLock` / `_WriteLock`（进程级 flock + 线程本地可重入深度）；
- `_log_decision`（本机 append-only 判读台账 `route_apply.jsonl`）。
"""
from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROUTE_APPLY_LOG = "route_apply.jsonl"
ROUTE_WRITE_WARN_STALE_S = 6 * 3600
ROUTE_WRITE_STATE_FILE = "route_write_state.json"

#: 连续失败的有界短退避阶梯（秒，上限 5min，不设 2h 长冻结）；429/503 单独走 `retry_after_until`。
WRITE_FREEZE_BACKOFF_S = (60, 180, 300)
#: 平台没回 Retry-After 时的保守等待（429/503）。
RETRY_AFTER_DEFAULT_S = 300
#: 快速修复（hard）同模型最小间隔：避免故障轮里反复打同一个写面。
HARD_WRITE_MIN_INTERVAL_S = 600

_DECISION_LOG_LOCK = threading.Lock()
_WRITE_STATE_LOCK = threading.Lock()


def _apply_state_dir() -> Path:
    """apply 锁与账本同源目录。

    优先级：`MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR`
    > `MAGPIE_STATE_DIR/billing-guard` > `billing_events.state_dir()` 默认路径。
    """
    for env_name in ("MAGPIE_BILLING_STATE_DIR", "BILLING_GUARD_STATE_DIR"):
        raw = (os.environ.get(env_name) or "").strip()
        if raw:
            return Path(raw).expanduser()
    magpie_state = (os.environ.get("MAGPIE_STATE_DIR") or "").strip()
    if magpie_state:
        return Path(magpie_state).expanduser() / "billing-guard"
    try:
        from scripts.libs.billing_events import state_dir  # 惰性：避免模块加载期循环
        return Path(state_dir())
    except ImportError:
        return Path.home() / ".local" / "share" / "dotai" / "billing-guard"


def _write_state_filename(account_id: str | None = None) -> str:
    """按账号隔离写闸文件名：`None`/`default` 保持 `route_write_state.json` 兼容。"""
    aid = (account_id or "").strip().lower()
    if not aid or aid == "default":
        return ROUTE_WRITE_STATE_FILE
    safe = re.sub(r"[^a-z0-9_-]+", "_", aid).strip("_")
    if not safe or safe == "default":
        return ROUTE_WRITE_STATE_FILE
    return f"route_write_state.{safe}.json"


def _write_state_path(state_dir: "Path | None" = None,
                      account_id: str | None = None) -> Path:
    filename = _write_state_filename(account_id)
    if state_dir:
        return Path(state_dir) / filename
    override = os.environ.get("DOTAI_ROUTE_WRITE_STATE_DIR")
    base = Path(override) if override else _apply_state_dir()
    return base / filename


def _beijing_day(now: float) -> str:
    return datetime.fromtimestamp(now + 8 * 3600, tz=timezone.utc).date().isoformat()


def load_write_state(state_dir: "Path | None" = None,
                     account_id: str | None = None) -> dict:
    path = _write_state_path(state_dir, account_id=account_id)
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


def save_write_state(doc: dict, state_dir: "Path | None" = None,
                     account_id: str | None = None) -> None:
    path = _write_state_path(state_dir, account_id=account_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(doc, ensure_ascii=False, sort_keys=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    try:
        path.chmod(0o600)
    except OSError:
        pass


def record_write(model: str, *, now: float | None = None, ok: bool = True,
                 kind: str = "member", state_dir: "Path | None" = None,
                 status: int | None = None,
                 retry_after_s: float | None = None,
                 account_id: str | None = None) -> None:
    """记账一次真实写请求，并写可被 `write_gate` 读到的退避状态。"""
    now = time.time() if now is None else float(now)
    with _WRITE_STATE_LOCK:
        doc = load_write_state(state_dir, account_id=account_id)
        st = dict(doc.get(model) or {})
        day = _beijing_day(now)
        if str(st.get("day")) != day:
            st["day"] = day
            st["writes_today"] = 0
        if ok:
            st["last_write_at"] = now
            st["last_write_kind"] = kind
            st["writes_today"] = int(st.get("writes_today") or 0) + 1
            st["fail_streak"] = 0
            st.pop("freeze_until", None)
            st.pop("freeze_reason", None)
            st.pop("retry_after_until", None)
            st.pop("retry_after_reason", None)
        else:
            streak = int(st.get("fail_streak") or 0) + 1
            st["fail_streak"] = streak
            wait = float(WRITE_FREEZE_BACKOFF_S[
                min(streak, len(WRITE_FREEZE_BACKOFF_S)) - 1])
            if status in (429, 503):
                wait = (float(retry_after_s) if retry_after_s is not None
                        else float(RETRY_AFTER_DEFAULT_S))
                st["retry_after_until"] = now + max(1.0, wait)
                st["retry_after_reason"] = f"http_{status}"
            st["freeze_until"] = max(float(st.get("freeze_until") or 0), now + wait)
            st["freeze_reason"] = "write_errors"
        doc[model] = st
        save_write_state(doc, state_dir, account_id=account_id)


def _failure_status(error: object) -> int | None:
    """从读回错误文本里取 HTTP 状态。"""
    match = re.search(r"HTTP (\d{3})", str(error or ""))
    return int(match.group(1)) if match else None


def write_gate(model: str, *, now: float | None = None, hard: bool = False,
               emergency: bool = False,
               state_dir: "Path | None" = None,
               account_id: str | None = None) -> tuple[bool, str]:
    """写前闸：429/503 Retry-After + 失败短退避 + 快速修复间隔（返回 `(允许, 原因)`）。

    `emergency=True`（空池保底 `--seed-empty`）仍尊重平台 `retry_after_until`，
    但不被历史 `write_errors` 冻结或 `HARD_WRITE_MIN_INTERVAL_S` 阻断救池。
    """
    now = time.time() if now is None else float(now)
    st = load_write_state(state_dir, account_id=account_id).get(model) or {}
    if not isinstance(st, dict):
        return True, "ok"
    fields = (("retry_after_until", "retry_after"),) if emergency else (
        ("retry_after_until", "retry_after"),
        ("freeze_until", "write_errors"),
    )
    for field, reason in fields:
        until = st.get(field)
        if isinstance(until, (int, float)) and not isinstance(until, bool) \
                and float(until) > now:
            return False, f"{reason}:{int(float(until) - now)}s"
    if hard and not emergency:
        last = st.get("last_hard_write_at")
        if isinstance(last, (int, float)) and not isinstance(last, bool) \
                and 0 <= now - float(last) < HARD_WRITE_MIN_INTERVAL_S:
            return False, f"hard_interval:{int(now - float(last))}s"
    return True, "ok"


def mark_hard_write(model: str, *, now: float | None = None,
                    state_dir: "Path | None" = None,
                    account_id: str | None = None) -> None:
    """记录一次快速修复写（`write_gate(hard=True)` 的硬间隔依据）。"""
    now = time.time() if now is None else float(now)
    with _WRITE_STATE_LOCK:
        doc = load_write_state(state_dir, account_id=account_id)
        st = dict(doc.get(model) or {})
        st["last_hard_write_at"] = now
        doc[model] = st
        save_write_state(doc, state_dir, account_id=account_id)


def _log_decision(model: str, decision: str, *, writes: int, note: str | None = None,
                  state_dir: "Path | None" = None,
                  gate_digest: str | None = None,
                  tolerated: "list[str] | None" = None,
                  error: "str | None" = None,
                  channel_id: "int | None" = None,
                  status: "int | None" = None) -> None:
    """判读行（本机 append-only）：区分「lazy 没写」与「写了/写失败」。

    失败行必须带 `error`（API 返回文本）与可选 `channel_id`/`status`：只有
    `note=add_failed` 时无法定位失败原因，事后只能重放写面（2026-12-01 实证）。
    """
    path = (Path(state_dir) if state_dir else _apply_state_dir()) / ROUTE_APPLY_LOG
    row = {"at": datetime.now(tz=timezone.utc).isoformat(),
           "host": os.uname().nodename if hasattr(os, "uname") else "",
           "pid": os.getpid(), "model": model, "decision": decision,
           "writes": int(writes)}
    if note:
        row["note"] = note
    if error is not None:
        row["error"] = str(error)[:600]
    if channel_id is not None:
        row["channel_id"] = int(channel_id)
    if status is not None:
        row["status"] = int(status)
    if gate_digest is not None:
        row["gate_digest"] = gate_digest
    if tolerated is not None:
        row["tolerated"] = list(tolerated)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with _DECISION_LOG_LOCK:
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    except OSError:
        pass  # 观测面写不进不影响收敛本身


class _ApplyLock:
    """本机写面互斥（flock）。跨机不设 owner：所有节点平等，靠同值目标与写后读回收敛。"""

    def __init__(self, state_dir: Path, name: str = "route_apply.lock"):
        self.path = Path(state_dir) / name
        self.handle = None

    def __enter__(self):
        import fcntl
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = open(self.path, "a+", encoding="utf-8")
        try:
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.handle.seek(0)
            holder = (self.handle.read() or "").strip() or "unknown"
            self.handle.close()
            self.handle = None
            raise BlockingIOError(holder)
        self.handle.seek(0)
        self.handle.truncate()
        self.handle.write(f"{os.getpid()}")
        self.handle.flush()
        return self

    def __exit__(self, *exc):
        if self.handle is not None:
            import fcntl
            try:
                fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
            finally:
                self.handle.close()
                self.handle = None
        return False


class _WriteLock:
    """写面短临界区（flock `<state>/route_write.lock`），线程安全可重入。"""

    _local = threading.local()

    def __init__(self, state_dir: Path | None = None):
        self._state_dir = Path(state_dir) if state_dir else _apply_state_dir()
        self._lock = None

    @property
    def _depth(self) -> int:
        return int(getattr(_WriteLock._local, "depth", 0))

    @_depth.setter
    def _depth(self, value: int) -> None:
        _WriteLock._local.depth = value

    def __enter__(self):
        if self._depth == 0:
            self._lock = _ApplyLock(self._state_dir, name="route_write.lock")
            self._lock.__enter__()
        self._depth = self._depth + 1
        return self

    def __exit__(self, *exc):
        self._depth = max(0, self._depth - 1)
        if self._lock is not None and self._depth == 0:
            lock = self._lock
            self._lock = None
            lock.__exit__(*exc)
        return False


__all__ = [
    "HARD_WRITE_MIN_INTERVAL_S",
    "RETRY_AFTER_DEFAULT_S",
    "ROUTE_APPLY_LOG",
    "ROUTE_WRITE_STATE_FILE",
    "ROUTE_WRITE_WARN_STALE_S",
    "WRITE_FREEZE_BACKOFF_S",
    "_ApplyLock",
    "_DECISION_LOG_LOCK",
    "_WRITE_STATE_LOCK",
    "_WriteLock",
    "_apply_state_dir",
    "_beijing_day",
    "_failure_status",
    "_log_decision",
    "_write_state_path",
    "load_write_state",
    "mark_hard_write",
    "record_write",
    "save_write_state",
    "write_gate",
]
