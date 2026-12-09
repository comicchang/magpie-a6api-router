"""SQLite WAL 增量索引层（零第三方依赖，仅用 Python stdlib sqlite3）。

用于加速 BudgetLedger（route_budget.jsonl）与 EventLedger（events-*.jsonl）：
- 保持既有 JSONL 文件作为人类可读/可审计真源与 0600 权限契约；
- 维护同目录 SQLite WAL 索引（0600），通过 (inode, complete_offset, mtime_ns) 追踪增量字节：
  * 稳态只读：0 字节磁盘读取 + SQLite B-tree 索引查询 O(log N + k)；
  * 去重写入（_append_unique）：O(log N) 索引命中，消灭 O(K*N) 全文件重读与 JSON 反序列化；
  * 外部追加/截断/替换/删库：自动增量同步或原子全量重建，100% 自愈。
"""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any


def _connect_wal(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA busy_timeout=5000")
    try:
        os.chmod(db_path, 0o600)
    except OSError:
        pass
    return conn


class BudgetSqliteIndex:
    """BudgetLedger 的 SQLite WAL 增量索引（route_budget.sqlite3）。"""

    SCHEMA_VERSION = "1"

    def __init__(
        self,
        db_path: Path,
        jsonl_path: Path,
        decode_fn: Callable[[str], tuple[dict | None, str | None]],
    ) -> None:
        self.db_path = db_path
        self.jsonl_path = jsonl_path
        self._decode = decode_fn
        self._conn: sqlite3.Connection | None = None

    def _get_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            conn = _connect_wal(self.db_path)
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS records (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    kind TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    day TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_budget_kind_id
                    ON records(kind, record_id);
                CREATE INDEX IF NOT EXISTS idx_budget_day
                    ON records(day, seq);
                """
            )
            self._conn = conn
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass
            self._conn = None

    def _meta_get(self, conn: sqlite3.Connection, key: str, default: str = "") -> str:
        row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else default

    def _meta_set(self, conn: sqlite3.Connection, pairs: dict[str, str]) -> None:
        conn.executemany(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            list(pairs.items()),
        )

    def _sync(self) -> tuple[sqlite3.Connection | None, bool]:
        """将 SQLite 索引与 route_budget.jsonl 增量对齐，返回 (conn, jsonl_exists)。"""
        try:
            st = self.jsonl_path.stat()
        except FileNotFoundError:
            if self.db_path.exists():
                conn = self._get_conn()
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute("DELETE FROM records")
                    conn.execute("DELETE FROM meta")
                    conn.execute("COMMIT")
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise
            return None, False

        if not os.access(self.jsonl_path, os.R_OK):
            raise PermissionError(f"Permission denied: '{self.jsonl_path}'")

        conn = self._get_conn()
        cur_ino = str(st.st_ino)
        cur_size = st.st_size
        cur_mtime = str(st.st_mtime_ns)

        saved_ver = self._meta_get(conn, "schema_version")
        saved_ino = self._meta_get(conn, "inode")
        saved_offset = int(self._meta_get(conn, "offset", "-1"))
        saved_size = int(self._meta_get(conn, "file_size", "-1"))
        saved_mtime = self._meta_get(conn, "mtime_ns")

        if (
            saved_ver == self.SCHEMA_VERSION
            and saved_ino == cur_ino
            and saved_size == cur_size
            and saved_mtime == cur_mtime
            and saved_offset >= 0
        ):
            return conn, True

        can_incremental = (
            saved_ver == self.SCHEMA_VERSION
            and saved_ino == cur_ino
            and saved_offset >= 0
            and cur_size >= saved_offset
            and (cur_size > saved_size or cur_size == saved_offset)
        )

        if can_incremental:
            self._sync_incremental(conn, saved_offset, cur_ino, cur_size, cur_mtime)
        else:
            self._rebuild_full(conn, cur_ino, cur_size, cur_mtime)
        return conn, True

    def _read_complete_lines_from(self, offset: int) -> tuple[list[bytes], int]:
        """从 offset 读取所有以 \\n 结尾的完整行，返回 (lines_bytes, new_complete_offset)。"""
        lines: list[bytes] = []
        new_offset = offset
        with open(self.jsonl_path, "rb") as fh:
            if offset:
                fh.seek(offset)
            for raw in fh:
                if not raw.endswith(b"\n"):
                    # 尾块无换行 = 未完成写，与 BudgetLedger._load 语义完全一致：忽略且不推进 offset
                    break
                lines.append(raw)
                new_offset += len(raw)
        return lines, new_offset

    def _sync_incremental(
        self,
        conn: sqlite3.Connection,
        saved_offset: int,
        cur_ino: str,
        cur_size: int,
        cur_mtime: str,
    ) -> None:
        raw_lines, new_offset = self._read_complete_lines_from(saved_offset)
        if not raw_lines:
            conn.execute("BEGIN IMMEDIATE")
            try:
                self._meta_set(
                    conn,
                    {
                        "inode": cur_ino,
                        "offset": str(new_offset),
                        "file_size": str(cur_size),
                        "mtime_ns": cur_mtime,
                    },
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            return

        line_count = int(self._meta_get(conn, "line_count", "0"))
        errors = json.loads(self._meta_get(conn, "errors", "[]"))
        inserts: list[tuple[str, str, str, str]] = []
        for raw in raw_lines:
            line_count += 1
            stripped = raw.decode("utf-8", errors="replace").strip()
            if not stripped:
                continue
            record, reason = self._decode(stripped)
            if record is None:
                errors.append({"line": line_count, "reason": reason})
            else:
                inserts.append(
                    (
                        str(record.get("kind", "")),
                        str(record.get("record_id", "")),
                        str(record.get("day", "")),
                        json.dumps(record, ensure_ascii=False, separators=(",", ":")),
                    )
                )

        conn.execute("BEGIN IMMEDIATE")
        try:
            if inserts:
                conn.executemany(
                    "INSERT INTO records(kind, record_id, day, payload) VALUES (?, ?, ?, ?)",
                    inserts,
                )
            self._meta_set(
                conn,
                {
                    "schema_version": self.SCHEMA_VERSION,
                    "inode": cur_ino,
                    "offset": str(new_offset),
                    "file_size": str(cur_size),
                    "mtime_ns": cur_mtime,
                    "line_count": str(line_count),
                    "errors": json.dumps(errors, ensure_ascii=False, separators=(",", ":")),
                },
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def _rebuild_full(
        self,
        conn: sqlite3.Connection,
        cur_ino: str,
        cur_size: int,
        cur_mtime: str,
    ) -> None:
        inserts: list[tuple[str, str, str, str]] = []
        errors: list[dict[str, Any]] = []
        line_count = 0
        complete_offset = 0
        with open(self.jsonl_path, "rb") as fh:
            for raw in fh:
                if not raw.endswith(b"\n"):
                    break
                complete_offset += len(raw)
                line_count += 1
                stripped = raw.decode("utf-8", errors="replace").strip()
                if not stripped:
                    continue
                record, reason = self._decode(stripped)
                if record is None:
                    errors.append({"line": line_count, "reason": reason})
                else:
                    inserts.append(
                        (
                            str(record.get("kind", "")),
                            str(record.get("record_id", "")),
                            str(record.get("day", "")),
                            json.dumps(record, ensure_ascii=False, separators=(",", ":")),
                        )
                    )

        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("DELETE FROM records")
            if inserts:
                conn.executemany(
                    "INSERT INTO records(kind, record_id, day, payload) VALUES (?, ?, ?, ?)",
                    inserts,
                )
            self._meta_set(
                conn,
                {
                    "schema_version": self.SCHEMA_VERSION,
                    "inode": cur_ino,
                    "offset": str(complete_offset),
                    "file_size": str(cur_size),
                    "mtime_ns": cur_mtime,
                    "line_count": str(line_count),
                    "errors": json.dumps(errors, ensure_ascii=False, separators=(",", ":")),
                },
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def find_unique(self, kind: str, record_id: str) -> dict | None:
        """O(log N) 索引查询同 kind+record_id 既有记录。"""
        conn, exists = self._sync()
        if not exists or conn is None:
            return None
        row = conn.execute(
            "SELECT payload FROM records WHERE kind = ? AND record_id = ? ORDER BY seq LIMIT 1",
            (kind, record_id),
        ).fetchone()
        return json.loads(row[0]) if row else None

    def load_all(self) -> tuple[list[dict], list[dict], bool]:
        """返回与 BudgetLedger._load() 语义完全一致的 (rows, errors, exists)。"""
        conn, exists = self._sync()
        if not exists or conn is None:
            return [], [], False
        rows = [
            json.loads(payload)
            for (payload,) in conn.execute("SELECT payload FROM records ORDER BY seq")
        ]
        errors = json.loads(self._meta_get(conn, "errors", "[]"))
        return rows, errors, True


class EventSqliteIndex:
    """EventLedger 的 SQLite WAL 增量索引（events.sqlite3）。"""

    SCHEMA_VERSION = "1"

    def __init__(
        self,
        db_path: Path,
        parse_ts_fn: Callable[[str], Any],
    ) -> None:
        self.db_path = db_path
        self._parse_ts = parse_ts_fn
        self._conn: sqlite3.Connection | None = None

    def _get_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            conn = _connect_wal(self.db_path)
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tracked_files (
                    filename TEXT PRIMARY KEY,
                    inode INTEGER NOT NULL,
                    offset INTEGER NOT NULL,
                    file_size INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT NOT NULL,
                    event_id TEXT,
                    occurred_ts REAL NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_events_file_ts
                    ON events(filename, occurred_ts, seq);
                CREATE INDEX IF NOT EXISTS idx_events_ts
                    ON events(occurred_ts, seq);
                """
            )
            self._conn = conn
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass
            self._conn = None

    def _sync_paths(self, conn: sqlite3.Connection, paths: list[Path]) -> None:
        existing_map = {
            row[0]: (row[1], row[2], row[3], row[4])
            for row in conn.execute(
                "SELECT filename, inode, offset, file_size, mtime_ns FROM tracked_files"
            )
        }
        present_names = {p.name for p in paths}

        for path in paths:
            try:
                st = path.stat()
            except FileNotFoundError:
                present_names.discard(path.name)
                continue

            prev = existing_map.get(path.name)
            if (
                prev is not None
                and prev[0] == st.st_ino
                and prev[2] == st.st_size
                and prev[3] == st.st_mtime_ns
            ):
                continue

            incremental = (
                prev is not None
                and prev[0] == st.st_ino
                and prev[1] >= 0
                and st.st_size >= prev[1]
                and (st.st_size > prev[2] or st.st_size == prev[1])
            )
            start_offset = prev[1] if incremental else 0

            inserts: list[tuple[str, str | None, float, str]] = []
            new_offset = start_offset
            ends_nl = True
            try:
                with open(path, "rb") as fh:
                    if start_offset:
                        fh.seek(start_offset)
                    for raw in fh:
                        if raw.endswith(b"\n"):
                            new_offset += len(raw)
                        else:
                            ends_nl = False
                        stripped = raw.decode("utf-8", errors="replace").strip()
                        if not stripped:
                            continue
                        try:
                            packet = json.loads(stripped)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(packet, dict):
                            continue
                        occurred = packet.get("occurred_at")
                        if not isinstance(occurred, str):
                            continue
                        try:
                            when = self._parse_ts(occurred)
                        except ValueError:
                            continue
                        eid = packet.get("event_id")
                        inserts.append(
                            (
                                path.name,
                                eid if isinstance(eid, str) else None,
                                float(when.timestamp()),
                                json.dumps(packet, ensure_ascii=False, separators=(",", ":")),
                            )
                        )
            except FileNotFoundError:
                present_names.discard(path.name)
                continue

            stored_offset = new_offset if ends_nl else -1
            conn.execute("BEGIN IMMEDIATE")
            try:
                if not incremental:
                    conn.execute("DELETE FROM events WHERE filename = ?", (path.name,))
                if inserts:
                    conn.executemany(
                        "INSERT INTO events(filename, event_id, occurred_ts, payload) VALUES (?, ?, ?, ?)",
                        inserts,
                    )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO tracked_files(filename, inode, offset, file_size, mtime_ns)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (path.name, st.st_ino, stored_offset, st.st_size, st.st_mtime_ns),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

        # 清理磁盘上已移除的归档文件索引（防止 sqlite 保留已删除日期的孤儿行）
        stale = [
            fname for fname in existing_map
            if fname not in present_names and not (self.db_path.parent / fname).exists()
        ]
        if stale:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.executemany("DELETE FROM events WHERE filename = ?", [(f,) for f in stale])
                conn.executemany("DELETE FROM tracked_files WHERE filename = ?", [(f,) for f in stale])
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise

    def sync_paths(self, paths: list[Path]) -> None:
        """写路径调用：创建/增量更新 SQLite WAL 索引。"""
        if not paths:
            return
        conn = self._get_conn()
        self._sync_paths(conn, paths)

    def query_since(self, paths: list[Path], since_ts: float) -> list[dict] | None:
        """O(log N + k) 按时间索引读回 since_ts 之后的事件；若索引尚未创建返回 None（保持纯只读不落新文件）。"""
        if not paths:
            return []
        if not self.db_path.exists():
            return None
        conn = self._get_conn()
        self._sync_paths(conn, paths)
        names = [p.name for p in paths]
        placeholders = ",".join("?" for _ in names)
        sql = (
            f"SELECT payload FROM events "
            f"WHERE filename IN ({placeholders}) AND occurred_ts >= ? "
            f"ORDER BY filename ASC, seq ASC"
        )
        return [
            json.loads(payload)
            for (payload,) in conn.execute(sql, (*names, float(since_ts)))
        ]


__all__ = ["BudgetSqliteIndex", "EventSqliteIndex"]
