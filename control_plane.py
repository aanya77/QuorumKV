from __future__ import annotations

import asyncio
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from coordinator import NodeAddr, QuorumCoordinator
from framing import encode_message, read_message


async def probe_node(addr: NodeAddr, timeout: float = 0.5) -> dict[str, Any]:
    start = time.perf_counter()
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(addr.host, addr.port),
            timeout=timeout,
        )
        try:
            writer.write(encode_message({"op": "ping"}))
            await asyncio.wait_for(writer.drain(), timeout=timeout)
            resp = await asyncio.wait_for(read_message(reader), timeout=timeout)
            latency_ms = round((time.perf_counter() - start) * 1000, 2)
            return {
                "host": addr.host,
                "port": addr.port,
                "alive": bool(resp.get("ok")),
                "latency_ms": latency_ms,
            }
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
    except Exception as exc:
        latency_ms = round((time.perf_counter() - start) * 1000, 2)
        return {
            "host": addr.host,
            "port": addr.port,
            "alive": False,
            "latency_ms": latency_ms,
            "error": f"{type(exc).__name__}: {exc}",
        }


async def inspect_key_all_nodes(
    nodes: list[NodeAddr], key: str, timeout: float = 0.5
) -> dict[str, Any]:
    async def _one(addr: NodeAddr) -> dict[str, Any]:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(addr.host, addr.port),
                timeout=timeout,
            )
            try:
                writer.write(encode_message({"op": "get", "key": key}))
                await asyncio.wait_for(writer.drain(), timeout=timeout)
                resp = await asyncio.wait_for(read_message(reader), timeout=timeout)
                return {"host": addr.host, "port": addr.port, "reachable": True, **resp}
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
        except Exception as exc:
            return {
                "host": addr.host,
                "port": addr.port,
                "reachable": False,
                "error": f"{type(exc).__name__}: {exc}",
            }

    replicas = await asyncio.gather(*[_one(a) for a in nodes])
    versions = [
        int(r.get("version", 0))
        for r in replicas
        if r.get("reachable") and r.get("found")
    ]
    max_ver = max(versions) if versions else 0
    diverged = any(
        r.get("reachable") and r.get("found") and int(r.get("version", 0)) < max_ver
        for r in replicas
    )
    return {
        "key": key,
        "max_version": max_ver,
        "diverged": diverged,
        "replicas": replicas,
    }


def start_admin_server(
    coordinator: QuorumCoordinator, host: str = "127.0.0.1", port: int = 8080
) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, indent=2).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                nodes = asyncio.run(
                    asyncio.gather(*[probe_node(a, coordinator.timeout) for a in coordinator.nodes])
                )
                self._send_json(
                    200,
                    {
                        "n": len(coordinator.nodes),
                        "read_quorum": coordinator.read_quorum,
                        "write_quorum": coordinator.write_quorum,
                        "nodes": nodes,
                    },
                )
                return

            if parsed.path == "/inspect":
                qs = parse_qs(parsed.query)
                key = (qs.get("key") or [""])[0]
                if not key:
                    self._send_json(400, {"error": "missing ?key= parameter"})
                    return
                report = asyncio.run(
                    inspect_key_all_nodes(coordinator.nodes, key, coordinator.timeout)
                )
                self._send_json(200, report)
                return

            self._send_json(404, {"error": "not found"})

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer((host, port), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server
