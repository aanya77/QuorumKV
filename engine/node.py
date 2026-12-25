from dataclasses import dataclass, field
import random
from engine.config import NodeConfig
from engine.election import VoteDecision, evaluate_vote_request
from engine.logger import log_event

def quorum_size(total_nodes: int) -> int:
    if total_nodes < 1:
        raise ValueError("total_nodes must be at least 1")
    return (total_nodes // 2) + 1

def pick_election_timeout_ms(min_ms: int = 150, max_ms: int = 300) -> int:
    if min_ms <= 0 or max_ms < min_ms:
        raise ValueError("invalid election timeout bounds")
    return random.randint(min_ms, max_ms)

@dataclass
class RaftNode:
    config: NodeConfig
    current_term: int = 0
    voted_for: str | None = None
    role: str = "follower"
    commit_index: int = 0
    log: list[dict] = field(default_factory=list)

    @property
    def total_nodes(self) -> int:
        return len(self.config.peers) + 1

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        if not self.log:
            return 0
        return int(self.log[-1]["term"])

    def start(self) -> None:
        log_event(
            node_id=self.config.node_id,
            term=self.current_term,
            role=self.role,
            event="node_started",
            peers_count=len(self.config.peers),
        )

    def start_election(self) -> tuple[int, str, int, int]:
        self.current_term += 1
        self.role = "candidate"
        self.voted_for = self.config.node_id
        log_event(
            node_id=self.config.node_id,
            term=self.current_term,
            role=self.role,
            event="election_started",
            voted_for=self.voted_for,
        )
        return (
            self.current_term,
            self.config.node_id,
            self.last_log_index,
            self.last_log_term,
        )

    def on_vote_response(self, votes_granted: int) -> bool:
        if self.role != "candidate":
            return False
        if votes_granted >= quorum_size(self.total_nodes):
            self.role = "leader"
            log_event(
                node_id=self.config.node_id,
                term=self.current_term,
                role=self.role,
                event="leader_elected",
                votes_granted=votes_granted,
                quorum=quorum_size(self.total_nodes),
            )
            return True
        return False

    def handle_request_vote(
        self,
        *,
        candidate_id: str,
        candidate_term: int,
        candidate_last_term: int,
        candidate_last_index: int,
    ) -> VoteDecision:
        decision = evaluate_vote_request(
            current_term=self.current_term,
            voted_for=self.voted_for,
            my_last_term=self.last_log_term,
            my_last_index=self.last_log_index,
            candidate_id=candidate_id,
            candidate_term=candidate_term,
            candidate_last_term=candidate_last_term,
            candidate_last_index=candidate_last_index,
        )
        self.current_term = decision.term
        self.voted_for = decision.voted_for
        if decision.stepped_down:
            self.role = "follower"
        return decision
