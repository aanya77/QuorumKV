import asyncio
import pytest
from engine.cluster_sim import build_three_node_cluster
from engine.runtime import AsyncClusterRunner

@pytest.mark.asyncio
async def test_async_cluster_elects_one_leader_and_recovers_on_failure():
    nodes = build_three_node_cluster()
    runner = AsyncClusterRunner(nodes, heartbeat_interval_s=0.05)

    await runner.start()
    try:
        await asyncio.sleep(0.45)
        leaders = [nid for nid, n in nodes.items() if n.role == "leader"]
        assert len(leaders) == 1
        first_leader = leaders[0]

        # Simulate leader crash by demoting & freezing its heartbeat updates
        nodes[first_leader].role = "follower"
        runner._last_heartbeat[first_leader] = asyncio.get_running_loop().time() + 9999

        # Wait long enough for a survivor to time out and win re-election
        await asyncio.sleep(0.55)
        new_leaders = [nid for nid, n in nodes.items() if n.role == "leader"]
        assert len(new_leaders) == 1
    finally:
        await runner.stop()
