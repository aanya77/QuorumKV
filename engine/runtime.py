import asyncio
from engine.cluster_sim import run_election
from engine.logger import log_event
from engine.node import RaftNode, pick_election_timeout_ms

class AsyncClusterRunner:
    def __init__(self, nodes: dict[str, RaftNode], heartbeat_interval_s: float = 0.06) -> None:
        self.nodes = nodes
        self.heartbeat_interval_s = heartbeat_interval_s
        self._tasks: list[asyncio.Task] = []
        self._stop_event = asyncio.Event()
        self._last_heartbeat: dict[str, float] = {
            node_id: asyncio.get_running_loop().time() if asyncio.get_running_loop() else 0.0
            for node_id in nodes
        }

    def record_heartbeat(self, node_id: str) -> None:
        loop = asyncio.get_running_loop()
        self._last_heartbeat[node_id] = loop.time()

    async def _node_loop(self, node_id: str) -> None:
        node = self.nodes[node_id]
        loop = asyncio.get_running_loop()
        self._last_heartbeat[node_id] = loop.time()
        timeout_s = pick_election_timeout_ms(180, 320) / 1000.0

        while not self._stop_event.is_set():
            await asyncio.sleep(0.03)
            if node.role == "leader":
                # Broadcast heartbeats to followers
                for peer_id, peer in self.nodes.items():
                    if peer_id == node_id:
                        continue
                    peer.current_term = max(peer.current_term, node.current_term)
                    peer.role = "follower"
                    self._last_heartbeat[peer_id] = loop.time()
                    log_event(
                        node_id=peer_id,
                        term=peer.current_term,
                        role=peer.role,
                        event="heartbeat_received",
                        leader_id=node_id,
                    )
                await asyncio.sleep(self.heartbeat_interval_s)
                continue

            # Follower/candidate checks for heartbeat timeout
            elapsed = loop.time() - self._last_heartbeat[node_id]
            if elapsed >= timeout_s:
                run_election(self.nodes, node_id)
                timeout_s = pick_election_timeout_ms(180, 320) / 1000.0
                self._last_heartbeat[node_id] = loop.time()

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        for node_id in self.nodes:
            self._last_heartbeat[node_id] = loop.time()
            self._tasks.append(asyncio.create_task(self._node_loop(node_id)))

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
