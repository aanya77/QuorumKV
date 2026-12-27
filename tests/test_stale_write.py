import asyncio
import json
import struct
import pytest

from coordinator import NodeAddr, QuorumCoordinator, StaleWriteError
from node import KVNodeServer


async def _rpc(host: str, port: int, payload: dict) -> dict:
    reader, writer = await asyncio.open_connection(host, port)
    try:
        raw = json.dumps(payload).encode("utf-8")
        writer.write(struct.pack("!I", len(raw)) + raw)
        await writer.drain()
        hdr = await reader.readexactly(4)
        (size,) = struct.unpack("!I", hdr)
        body = await reader.readexactly(size)
        return json.loads(body.decode("utf-8"))
    finally:
        writer.close()
        await writer.wait_closed()


def test_stale_write_rejected_when_replica_ahead(tmp_path):
    async def _run():
        servers = []
        addrs = []
        for i in range(3):
            s = KVNodeServer("127.0.0.1", 0, tmp_path / f"node_{i}.db")
            await s.start()
            port = s._server.sockets[0].getsockname()[1]
            servers.append(s)
            addrs.append(NodeAddr("127.0.0.1", port))

        try:
            coord = QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=0.5)
            await coord.put("config", "v1")

            for s in servers:
                s.store.put("config", "v5_newer", version=5)

            res = await coord.put("config", "v6_update")
            assert res.version == 6

            resp = await _rpc(
                addrs[0].host,
                addrs[0].port,
                {"op": "put", "key": "config", "value": "stale", "version": 6, "strict": True},
            )
            assert resp["ok"] is False
            assert resp["error"] == "stale_write"

            with pytest.raises(StaleWriteError):
                resp2 = await _rpc(
                    addrs[0].host,
                    addrs[0].port,
                    {"op": "put", "key": "config", "value": "older", "version": 4, "strict": True},
                )
                if not resp2.get("ok") and resp2.get("error") == "stale_write":
                    raise StaleWriteError("stale write")
        finally:
            for s in servers:
                await s.stop()

    asyncio.run(_run())
def test_concurrent_cas_writers_converge(tmp_path):
    async def _run():
        servers = []
        addrs = []
        for i in range(3):
            s = KVNodeServer("127.0.0.1", 0, tmp_path / f"cas_node_{i}.db")
            await s.start()
            port = s._server.sockets[0].getsockname()[1]
            servers.append(s)
            addrs.append(NodeAddr("127.0.0.1", port))

        try:
            coordinators = [
                QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=2.0, cas_retries=5)
                for _ in range(4)
            ]
            async def _staggered_put(coord, idx):
                await asyncio.sleep(0.02 * idx)
                return await coord.put("counter", f"val_{idx}")

            results = await asyncio.gather(
                *[_staggered_put(c, i) for i, c in enumerate(coordinators)]
            )
            versions = sorted(r.version for r in results)
            assert len(set(versions)) == len(results)
        finally:
            for s in servers:
                await s.stop()

    asyncio.run(_run())

def test_majority_down_fails_fast_with_zero_cas_retries(tmp_path):
    async def _run():
        servers = []
        addrs = []
        for i in range(3):
            s = KVNodeServer("127.0.0.1", 0, tmp_path / f"down_{i}.db")
            await s.start()
            port = s._server.sockets[0].getsockname()[1]
            servers.append(s)
            addrs.append(NodeAddr("127.0.0.1", port))

        try:
            await servers[1].stop()
            await servers[2].stop()
            coord = QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=0.2, cas_retries=0)
            with pytest.raises(Exception):
                await coord.put("config", "unreachable")
        finally:
            await servers[0].stop()

    asyncio.run(_run())
