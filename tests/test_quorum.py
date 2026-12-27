import asyncio
import pytest

from coordinator import NodeAddr, QuorumCoordinator, QuorumError
from node import KVNodeServer


async def _start_cluster(tmp_path, count=3):
    servers = []
    addrs = []
    for i in range(count):
        s = KVNodeServer("127.0.0.1", 0, tmp_path / f"node_{i}.db")
        await s.start()
        assert s._server is not None
        port = s._server.sockets[0].getsockname()[1]
        servers.append(s)
        addrs.append(NodeAddr("127.0.0.1", port))
    return servers, addrs


def test_quorum_write_read_with_one_node_down(tmp_path):
    async def _run():
        servers, addrs = await _start_cluster(tmp_path, count=3)
        try:
            # Stop node 2 before writing
            await servers[2].stop()
            servers[2] = None

            coord = QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=0.5)
            put_res = await coord.put("region", "ap-south-1")
            assert put_res.acks == 2
            assert put_res.version == 1

            get_res = await coord.get("region", repair=False)
            assert get_res.found is True
            assert get_res.value == "ap-south-1"
            assert get_res.acks == 2
        finally:
            for s in servers:
                if s is not None:
                    await s.stop()

    asyncio.run(_run())


def test_quorum_read_repair_heals_stale_node(tmp_path):
    async def _run():
        servers, addrs = await _start_cluster(tmp_path, count=3)
        try:
            coord = QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=1.0)
            await coord.put("flag", "v1")

            # Directly overwrite node 0 with a higher version to simulate divergence
            servers[0].store.put("flag", "v2_newer", version=5)
            assert servers[1].store.get("flag") == "v1"

            res = await coord.get("flag", repair=True)
            assert res.value == "v2_newer"
            assert res.version == 5
            assert res.repaired >= 1
            assert servers[1].store.get("flag") == "v2_newer"
        finally:
            for s in servers:
                if s is not None:
                    await s.stop()

    asyncio.run(_run())


def test_quorum_fails_when_majority_down(tmp_path):
    async def _run():
        servers, addrs = await _start_cluster(tmp_path, count=3)
        try:
            await servers[1].stop()
            servers[1] = None
            await servers[2].stop()
            servers[2] = None

            coord = QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=0.3)
            with pytest.raises(QuorumError):
                await coord.put("k", "v")
        finally:
            for s in servers:
                if s is not None:
                    await s.stop()

    asyncio.run(_run())
