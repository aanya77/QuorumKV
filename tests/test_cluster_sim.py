from engine.cluster_sim import build_three_node_cluster, run_election

def test_single_candidate_wins_three_node_election():
    nodes = build_three_node_cluster()
    role, votes = run_election(nodes, "node-1")

    assert role == "leader"
    assert votes == 3
    assert nodes["node-1"].role == "leader"
    assert nodes["node-2"].role == "follower"
    assert nodes["node-3"].role == "follower"

def test_second_election_in_same_term_does_not_create_two_leaders():
    nodes = build_three_node_cluster()
    run_election(nodes, "node-1")

    # node-2 tries to campaign in the SAME term (1) -> should fail
    nodes["node-2"].current_term = 1
    nodes["node-2"].role = "candidate"
    nodes["node-2"].voted_for = "node-2"

    votes_for_2 = 1
    for peer_id, peer in nodes.items():
        if peer_id in ("node-1", "node-2"):
            continue
        d = peer.handle_request_vote(
            candidate_id="node-2",
            candidate_term=1,
            candidate_last_term=0,
            candidate_last_index=0,
        )
        if d.vote_granted:
            votes_for_2 += 1

    assert votes_for_2 < 2
    assert nodes["node-1"].role == "leader"
