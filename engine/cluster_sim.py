from engine.config import NodeConfig
from engine.node import RaftNode

def build_three_node_cluster() -> dict[str, RaftNode]:
    addrs = ("127.0.0.1:5001", "127.0.0.1:5002", "127.0.0.1:5003")
    configs = [
        NodeConfig("node-1", "127.0.0.1", 5001, (addrs[1], addrs[2])),
        NodeConfig("node-2", "127.0.0.1", 5002, (addrs[0], addrs[2])),
        NodeConfig("node-3", "127.0.0.1", 5003, (addrs[0], addrs[1])),
    ]
    return {cfg.node_id: RaftNode(cfg) for cfg in configs}

def run_election(nodes: dict[str, RaftNode], candidate_id: str) -> tuple[str, int]:
    candidate = nodes[candidate_id]
    term, cand_id, last_idx, last_term = candidate.start_election()

    votes_granted = 1  # self-vote
    for peer_id, peer in nodes.items():
        if peer_id == candidate_id:
            continue
        decision = peer.handle_request_vote(
            candidate_id=cand_id,
            candidate_term=term,
            candidate_last_term=last_term,
            candidate_last_index=last_idx,
        )
        if decision.term > candidate.current_term:
            candidate.current_term = decision.term
            candidate.role = "follower"
            candidate.voted_for = None
            return candidate.role, votes_granted
        if decision.vote_granted:
            votes_granted += 1

    candidate.on_vote_response(votes_granted)
    return candidate.role, votes_granted
