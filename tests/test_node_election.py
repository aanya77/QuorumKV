from engine.config import NodeConfig
from engine.node import RaftNode, quorum_size

def test_quorum_math():
    assert quorum_size(1) == 1
    assert quorum_size(3) == 2
    assert quorum_size(5) == 3

def test_candidate_becomes_leader_on_quorum():
    cfg = NodeConfig("node-1", "127.0.0.1", 5001, ("127.0.0.1:5002", "127.0.0.1:5003"))
    node = RaftNode(cfg)

    term, cand_id, _, _ = node.start_election()
    assert term == 1
    assert cand_id == "node-1"
    assert node.role == "candidate"
    assert node.voted_for == "node-1"

    assert node.on_vote_response(1) is False  # only self-vote
    assert node.on_vote_response(2) is True   # 2 of 3 quorum
    assert node.role == "leader"

def test_leader_steps_down_on_higher_term_vote_request():
    cfg = NodeConfig("node-1", "127.0.0.1", 5001, ("127.0.0.1:5002", "127.0.0.1:5003"))
    node = RaftNode(cfg)
    node.start_election()
    node.on_vote_response(2)
    assert node.role == "leader"

    decision = node.handle_request_vote(
        candidate_id="node-2",
        candidate_term=5,
        candidate_last_term=0,
        candidate_last_index=0,
    )
    assert decision.vote_granted is True
    assert node.role == "follower"
    assert node.current_term == 5
    assert node.voted_for == "node-2"
