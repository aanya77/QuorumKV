from dataclasses import dataclass, field
from engine.config import NodeConfig
from engine.logger import log_event

@dataclass
class RaftNode:
    config: NodeConfig
    current_term: int = 0
    voted_for: str | None = None
    role: str = "follower"
    commit_index: int = 0
    log: list[dict] = field(default_factory=list)

    def start(self) -> None:
        log_event(
            node_id=self.config.node_id,
            term=self.current_term,
            role=self.role,
            event="node_started",
            peers_count=len(self.config.peers),
        )
