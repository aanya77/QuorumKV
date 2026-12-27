import asyncio

from control_plane import inspect_key_all_nodes, probe_node
from coordinator import NodeAddr, QuorumCoordinator
from node import KVNodeServer


def test_probe_detects_stopped_node_and_inspect_flags_divergence(tmp_path):
    async def _run():
        servers = []
        addrs = []
        db_paths = []
        for i in range(3):
            db = tmp_path / f"node_{i}.db"
            db_paths.append(db)
            s = KVNodeServer("127.0.0.1", 0, db)
            await s.start()
            assert s._server is not None
            port = s._server.sockets[0].getsockname()[1]
            servers.append(s)
            addrs.append(NodeAddr("127.0.0.1", port))

        try:
            coord = QuorumCoordinator(addrs, read_quorum=2, write_quorum=2, timeout=0.5)
            await coord.put("service", "v1")

            # Inject divergence on node 1
            servers[1].store.put("service", "v4_ahead", version=4)
            report_before = await inspect_key_all_nodes(addrs, "service", timeout=0.5)
            assert report_before["diverged"] is True
            assert report_before["max_version"] == 4

            # Repair via quorum read
            repaired = await coord.get("service", repair=True)
            assert repaired.value == "v4_ahead"
            assert repaired.version == 4

            # Stop node 2 and verify health probe marks it down
            await servers[2].stop()
            servers[2] = None
            probes = await asyncio.gather(*[probe_node(a, timeout=0.3) for a in addrs])
            assert [p["alive"] for p in probes] == [True, True, False]
        finally:
            for s in servers:
                if s is not None:
                    await s.stop()

    asyncio.run(_run())
