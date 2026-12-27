import json
import os
from pathlib import Path
import threading


class KVStore:
    def __init__(self, wal_path: str | Path) -> None:
        self.wal_path = Path(wal_path)
        self.wal_path.parent.mkdir(parents=True, exist_ok=True)
        self._data: dict[str, str] = {}
        self._lock = threading.Lock()
        self._replay()

    def _replay(self) -> None:
        if not self.wal_path.exists():
            return

        with self.wal_path.open("r", encoding="utf-8") as handle:
            for line_num, raw_line in enumerate(handle, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    # Stop at a torn tail line left by a mid-write crash.
                    break

                op = record.get("op")
                key = record.get("key")
                if op == "put" and isinstance(key, str):
                    self._data[key] = str(record.get("value", ""))
                elif op == "delete" and isinstance(key, str):
                    self._data.pop(key, None)

    def _append_wal(self, record: dict) -> None:
        payload = json.dumps(record, separators=(",", ":")) + "\n"
        with self._lock:
            with self.wal_path.open("a", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())

    def put(self, key: str, value: str) -> None:
        record = {"op": "put", "key": key, "value": value}
        self._append_wal(record)
        with self._lock:
            self._data[key] = value

    def get(self, key: str) -> str | None:
        with self._lock:
            return self._data.get(key)

    def delete(self, key: str) -> None:
        record = {"op": "delete", "key": key}
        self._append_wal(record)
        with self._lock:
            self._data.pop(key, None)
