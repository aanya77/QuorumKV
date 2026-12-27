from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sqlite3
import threading


@dataclass(frozen=True)
class KVEntry:
    key: str
    value: str | None
    version: int
    deleted: bool



class StaleWriteError(RuntimeError):
    def __init__(self, key: str, current_version: int, incoming_version: int) -> None:
        self.key = key
        self.current_version = current_version
        self.incoming_version = incoming_version
        super().__init__(
            f"stale write for key={key!r}: incoming version {incoming_version} <= current {current_version}"
        )


class SQLiteKVStore:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._configure()
        self._init_schema()

    def _configure(self) -> None:
        with self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=FULL;")

    def _init_schema(self) -> None:
        with self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS kv_entries (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    deleted INTEGER NOT NULL DEFAULT 0
                )
                """
            )

    def put(self, key: str, value: str, version: int | None = None, strict: bool = False) -> KVEntry:
        with self._lock:
            current = self._get_unlocked(key)
            next_version = (current.version + 1) if (version is None and current) else (version or 1)
            if current and strict and next_version <= current.version:
                raise StaleWriteError(key, current.version, next_version)
            if current and next_version < current.version:
                return current

            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO kv_entries (key, value, version, deleted)
                    VALUES (?, ?, ?, 0)
                    ON CONFLICT(key) DO UPDATE SET
                        value = excluded.value,
                        version = excluded.version,
                        deleted = 0
                    """,
                    (key, value, next_version),
                )
            return KVEntry(key=key, value=value, version=next_version, deleted=False)

    def delete(self, key: str, version: int | None = None, strict: bool = False) -> KVEntry:
        with self._lock:
            current = self._get_unlocked(key)
            next_version = (current.version + 1) if (version is None and current) else (version or 1)
            if current and strict and next_version <= current.version:
                raise StaleWriteError(key, current.version, next_version)
            if current and next_version < current.version:
                return current

            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO kv_entries (key, value, version, deleted)
                    VALUES (?, '', ?, 1)
                    ON CONFLICT(key) DO UPDATE SET
                        value = '',
                        version = excluded.version,
                        deleted = 1
                    """,
                    (key, next_version),
                )
            return KVEntry(key=key, value=None, version=next_version, deleted=True)

    def _get_unlocked(self, key: str) -> KVEntry | None:
        row = self._conn.execute(
            "SELECT key, value, version, deleted FROM kv_entries WHERE key = ?",
            (key,),
        ).fetchone()
        if row is None:
            return None
        deleted = bool(row[3])
        return KVEntry(
            key=row[0],
            value=None if deleted else row[1],
            version=int(row[2]),
            deleted=deleted,
        )

    def get(self, key: str) -> str | None:
        with self._lock:
            entry = self._get_unlocked(key)
            return None if entry is None else entry.value

    def get_entry(self, key: str) -> KVEntry | None:
        with self._lock:
            return self._get_unlocked(key)

    def close(self) -> None:
        with self._lock:
            self._conn.close()
