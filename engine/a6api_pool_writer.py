"""A6API 订阅池单写主节点裁决与 peer 分片目录卫生（纯标准库，直连 `peer_sync`）。

设计原则：
- 不在代码中硬编码任何私有主机名或内网地址；主写节点完全由环境变量
  `A6API_POOL_WRITER_HOST` 配置（未配置时保持单机兼容：`allowed=True`）。
- 仅当配置了主写节点且本机不是主写节点时，读取 peer 目录中主写节点的分片心跳：
  - 目录解析优先顺序：显式参数 > `A6API_PEERS_DIR` > `A6API_SYNC_DIR[/peers]`
    > `peer_sync.peer_sync_dir()/peers`（复用三机真实 `peers/<host>.json` 心跳，
    并在 `PYTEST_CURRENT_TEST` 下自动遵守 `peer_sync` 隔离约定）；
  - 心跳新鲜（`age <= lease_ttl_s`，默认 900s）：跳过订阅池写回（standby）；
  - 心跳缺失或失联超 TTL：fail-open 自动接管写入，保证高可用。
- 读取 `peers/*.json` 时严格忽略：
  - Syncthing / Dropbox 冲突文件（`*.sync-conflict-*.json` 等）；
  - 临时/隐藏文件（`.*.tmp`、`*.tmp`、含 `.tmp.` 的文件）；
  - 超过 `PEER_STALE_DROP_S`（默认 6h）的孤立旧主机名分片。
"""
from __future__ import annotations

import datetime
import json
import os
import socket
import time
from pathlib import Path
from typing import Any, Mapping

from ._compat import env_get

DEFAULT_WRITER_LEASE_TTL_S = 900.0
PEER_STALE_DROP_S = 6 * 3600.0
_TIMESTAMP_KEYS = ("updated_at", "heartbeat_at", "written_at", "ts", "generated_at")
_HOST_KEYS = ("host", "hostname", "node", "node_id")


def _normalize_host(raw: object) -> str:
    return str(raw or "").strip().lower().rstrip(".")


def _short_host(raw: object) -> str:
    norm = _normalize_host(raw)
    return norm.split(".", 1)[0] if norm else ""


def _hosts_match(a: object, b: object) -> bool:
    na, nb = _normalize_host(a), _normalize_host(b)
    if not na or not nb:
        return False
    return na == nb or _short_host(na) == _short_host(nb)


def _local_hostname(explicit: str | None = None) -> str:
    if explicit:
        return _normalize_host(explicit)
    try:
        from . import peer_sync as _peer_sync

        hid = _peer_sync.host_id()
        if hid and hid != "unknown":
            return _normalize_host(hid)
    except Exception:  # noqa: BLE001 — peer_sync 不可用时退回 socket.gethostname
        pass
    try:
        return _normalize_host(socket.gethostname())
    except OSError:
        return ""


def _parse_ts(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        if v > 1e12:
            v /= 1000.0
        return v if v > 0 else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            v = float(text)
            if v > 1e12:
                v /= 1000.0
            return v if v > 0 else None
        except ValueError:
            pass
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.datetime.fromisoformat(text)
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return float(dt.timestamp())
    return None


def is_ignored_peer_filename(name: str) -> bool:
    """判断 peer 目录条目是否应忽略（冲突副本、临时文件、隐藏文件、非 JSON）。"""
    if not name or name.startswith("."):
        return True
    low = name.lower()
    if not low.endswith(".json"):
        return True
    if ".sync-conflict-" in low or "conflicted" in low or "冲突副本" in name:
        return True
    if ".tmp." in low or low.endswith(".tmp"):
        return True
    try:
        from . import peer_sync as _peer_sync

        if _peer_sync._is_ignored_filename(name):
            return True
    except Exception:  # noqa: BLE001
        pass
    return False


def resolve_peers_dir(
    peers_dir: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path | None:
    """解析 peer 分片目录：显式 > `A6API_PEERS_DIR` > `A6API_SYNC_DIR[/peers]` > `peer_sync`."""
    if peers_dir is not None:
        return Path(peers_dir).expanduser()
    source = os.environ if env is None else env
    explicit = str(source.get("A6API_PEERS_DIR") or "").strip()
    if explicit:
        return Path(explicit).expanduser()
    sync_root = str(source.get("A6API_SYNC_DIR") or "").strip()
    if sync_root:
        root = Path(sync_root).expanduser()
        nested = root / "peers"
        return nested if nested.is_dir() else root
    if env is None:
        try:
            from . import peer_sync as _peer_sync

            ps_root = _peer_sync.peer_sync_dir()
            if ps_root is not None:
                return ps_root / "peers"
        except Exception:  # noqa: BLE001
            pass
    else:
        ps_explicit = str(source.get("MAGPIE_A6_PEER_SYNC_DIR") or source.get("DOTAI_A6_PEER_SYNC_DIR") or "").strip()
        if ps_explicit:
            return Path(ps_explicit).expanduser() / "peers"
    return None


def _shard_ts(path: Path, payload: Mapping[str, Any] | None) -> float | None:
    if isinstance(payload, Mapping):
        for key in _TIMESTAMP_KEYS:
            parsed = _parse_ts(payload.get(key))
            if parsed is not None:
                return parsed
    try:
        return float(path.stat().st_mtime)
    except OSError:
        return None


def list_peer_files(
    peers_dir: str | Path | None,
    *,
    now: float | None = None,
    max_age_s: float | None = PEER_STALE_DROP_S,
) -> list[Path]:
    """返回有效 peer 分片文件路径（忽略冲突文件、临时文件与超龄孤立文件）。"""
    if peers_dir is None:
        return []
    root = Path(peers_dir)
    if not root.is_dir():
        return []
    now_ts = time.time() if now is None else float(now)
    out: list[Path] = []
    try:
        entries = sorted(root.iterdir(), key=lambda p: p.name)
    except OSError:
        return []
    for entry in entries:
        if is_ignored_peer_filename(entry.name):
            continue
        if not entry.is_file():
            continue
        if max_age_s is not None and max_age_s > 0:
            try:
                mtime = float(entry.stat().st_mtime)
            except OSError:
                continue
            if now_ts - mtime > float(max_age_s):
                continue
        out.append(entry)
    return out


def load_peer_shards(
    peers_dir: str | Path | None,
    *,
    now: float | None = None,
    max_age_s: float | None = PEER_STALE_DROP_S,
) -> list[dict[str, Any]]:
    """加载有效 peer 分片（过滤冲突/临时/坏 JSON 及心跳超 `max_age_s` 的孤立旧主机）。"""
    now_ts = time.time() if now is None else float(now)
    shards: list[dict[str, Any]] = []
    for path in list_peer_files(peers_dir, now=now_ts, max_age_s=None):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(payload, dict):
            continue
        ts = _shard_ts(path, payload)
        if ts is None:
            continue
        age_s = max(0.0, now_ts - ts)
        if max_age_s is not None and max_age_s > 0 and age_s > float(max_age_s):
            continue
        host = ""
        for key in _HOST_KEYS:
            val = _normalize_host(payload.get(key))
            if val:
                host = val
                break
        if not host:
            host = _normalize_host(path.stem)
        shards.append({
            "path": path,
            "name": path.stem,
            "host": host,
            "ts": ts,
            "age_s": age_s,
            "payload": payload,
        })
    return shards


def _configured_ttl_s(env: Mapping[str, str], explicit: float | None) -> float:
    if explicit is not None:
        return max(1.0, float(explicit))
    raw = str(env.get("A6API_POOL_WRITER_TTL_S") or "").strip()
    if raw:
        try:
            val = float(raw)
            if val > 0:
                return val
        except ValueError:
            pass
    return DEFAULT_WRITER_LEASE_TTL_S


def pool_writer_decision(
    *,
    env: Mapping[str, str] | None = None,
    local_host: str | None = None,
    peers_dir: str | Path | None = None,
    now: float | None = None,
    lease_ttl_s: float | None = None,
) -> dict[str, Any]:
    """裁决本机当前是否拥有订阅池写回权（主写独占 + 主写失联超 TTL 自动接管）。"""
    source = os.environ if env is None else env
    primary_raw = (
        str(source.get("A6API_POOL_WRITER_HOST") or "").strip()
        if env is not None
        else env_get("A6API_POOL_WRITER_HOST")
    )
    primary = _normalize_host(primary_raw)
    local = _local_hostname(local_host)
    ttl = _configured_ttl_s(source, lease_ttl_s)
    resolved_dir = resolve_peers_dir(peers_dir, env=env)
    now_ts = time.time() if now is None else float(now)

    if not primary:
        return {
            "allowed": True,
            "role": "unconfigured",
            "reason": "no_writer_host_configured",
            "local_host": local,
            "primary_host": "",
            "primary_age_s": None,
            "lease_ttl_s": ttl,
            "peers_dir": str(resolved_dir) if resolved_dir else None,
        }
    if _hosts_match(local, primary):
        return {
            "allowed": True,
            "role": "primary",
            "reason": "is_primary_writer",
            "local_host": local,
            "primary_host": primary,
            "primary_age_s": 0.0,
            "lease_ttl_s": ttl,
            "peers_dir": str(resolved_dir) if resolved_dir else None,
        }

    shards = load_peer_shards(resolved_dir, now=now_ts, max_age_s=PEER_STALE_DROP_S)
    best_age: float | None = None
    for shard in shards:
        if _hosts_match(shard.get("host"), primary) or _hosts_match(shard.get("name"), primary):
            age = float(shard["age_s"])
            if best_age is None or age < best_age:
                best_age = age

    if best_age is not None and best_age <= ttl:
        return {
            "allowed": False,
            "role": "standby",
            "reason": "primary_writer_fresh",
            "local_host": local,
            "primary_host": primary,
            "primary_age_s": round(best_age, 1),
            "lease_ttl_s": ttl,
            "peers_dir": str(resolved_dir) if resolved_dir else None,
        }
    return {
        "allowed": True,
        "role": "takeover",
        "reason": "primary_writer_stale" if best_age is not None else "primary_writer_missing",
        "local_host": local,
        "primary_host": primary,
        "primary_age_s": round(best_age, 1) if best_age is not None else None,
        "lease_ttl_s": ttl,
        "peers_dir": str(resolved_dir) if resolved_dir else None,
    }


__all__ = [
    "DEFAULT_WRITER_LEASE_TTL_S",
    "PEER_STALE_DROP_S",
    "is_ignored_peer_filename",
    "list_peer_files",
    "load_peer_shards",
    "pool_writer_decision",
    "resolve_peers_dir",
]
