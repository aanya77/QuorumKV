from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from framing import encode_message, read_message
from sqlite_store import SQLiteKVStore, StaleWriteError


class KVNodeServer:
    def __init__(self, host: str, port: int, db_path: str | Path) -> None:
        self.host = host
        self.port = port
        self.store = SQLiteKVStore(db_path)
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        self.store.close()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            while True:
                try:
                    req = await read_message(reader)
                except asyncio.IncompleteReadError:
                    break

                resp = self._dispatch(req)
                writer.write(encode_message(resp))
                await writer.drain()
        except Exception as exc:
            try:
                err_resp = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
                writer.write(encode_message(err_resp))
                await writer.drain()
            except Exception:
                pass
        finally:
            writer.close()
            await writer.wait_closed()

    def _dispatch(self, req: dict[str, Any]) -> dict[str, Any]:
        op = req.get("op")
        if op == "ping":
            return {"ok": True, "pong": True}

        key = req.get("key")
        if not isinstance(key, str) or not key:
            return {"ok": False, "error": "missing or invalid key"}

        if op == "put":
            value = str(req.get("value", ""))
            version = req.get("version")
            ver_int = int(version) if isinstance(version, int) and not isinstance(version, bool) else None
            strict = bool(req.get("strict", False))
            try:
                entry = self.store.put(key, value, version=ver_int, strict=strict)
            except StaleWriteError as exc:
                return {"ok": False, "error": "stale_write", "current_version": exc.current_version}
            return {
                "ok": True,
                "key": entry.key,
                "value": entry.value,
                "version": entry.version,
                "deleted": entry.deleted,
            }

        if op == "get":
            entry = self.store.get_entry(key)
            if entry is None:
                return {"ok": True, "found": False, "key": key}
            return {
                "ok": True,
                "found": True,
                "key": entry.key,
                "value": entry.value,
                "version": entry.version,
                "deleted": entry.deleted,
            }

        if op == "delete":
            version = req.get("version")
            ver_int = int(version) if isinstance(version, int) and not isinstance(version, bool) else None
            entry = self.store.delete(key, version=ver_int)
            return {
                "ok": True,
                "key": entry.key,
                "version": entry.version,
                "deleted": entry.deleted,
            }

        return {"ok": False, "error": f"unknown op: {op}"}
