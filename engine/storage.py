import sqlite3
from pathlib import Path
from engine.replication import LogEntry

class PersistentRaftStorage:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=FULL;")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_term INTEGER NOT NULL DEFAULT 0,
                    voted_for TEXT
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS raft_log (
                    log_index INTEGER PRIMARY KEY,
                    term INTEGER NOT NULL,
                    command TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                INSERT OR IGNORE INTO meta (id, current_term, voted_for)
                VALUES (1, 0, NULL)
                """
            )

    def save_hard_state(self, current_term: int, voted_for: str | None) -> None:
        with self._conn:
            self._conn.execute(
                "UPDATE meta SET current_term = ?, voted_for = ? WHERE id = 1",
                (current_term, voted_for),
            )

    def load_hard_state(self) -> tuple[int, str | None]:
        cur = self._conn.execute("SELECT current_term, voted_for FROM meta WHERE id = 1")
        row = cur.fetchone()
        if row is None:
            return 0, None
        return int(row[0]), row[1]

    def append_entries(self, entries: list[LogEntry]) -> None:
        if not entries:
            return
        with self._conn:
            self._conn.executemany(
                """
                INSERT OR REPLACE INTO raft_log (log_index, term, command)
                VALUES (?, ?, ?)
                """,
                [(e.index, e.term, e.command) for e in entries],
            )

    def truncate_from(self, start_index: int) -> None:
        with self._conn:
            self._conn.execute("DELETE FROM raft_log WHERE log_index >= ?", (start_index,))

    def load_log(self) -> list[LogEntry]:
        cur = self._conn.execute(
            "SELECT term, log_index, command FROM raft_log ORDER BY log_index ASC"
        )
        return [LogEntry(term=int(r[0]), index=int(r[1]), command=str(r[2])) for r in cur.fetchall()]

    def close(self) -> None:
        self._conn.close()
