from engine.election import evaluate_vote_request

def test_rejects_stale_candidate_term():
    res = evaluate_vote_request(
        current_term=3,
        voted_for="node-2",
        my_last_term=2,
        my_last_index=5,
        candidate_id="node-1",
        candidate_term=2,
        candidate_last_term=5,
        candidate_last_index=10,
    )
    assert res.vote_granted is False
    assert res.term == 3

def test_grants_vote_and_updates_term_when_candidate_newer():
    res = evaluate_vote_request(
        current_term=1,
        voted_for=None,
        my_last_term=1,
        my_last_index=2,
        candidate_id="node-3",
        candidate_term=2,
        candidate_last_term=1,
        candidate_last_index=2,
    )
    assert res.vote_granted is True
    assert res.term == 2
    assert res.voted_for == "node-3"
    assert res.stepped_down is True

def test_rejects_candidate_with_older_log_term():
    res = evaluate_vote_request(
        current_term=2,
        voted_for=None,
        my_last_term=2,
        my_last_index=1,
        candidate_id="node-2",
        candidate_term=2,
        candidate_last_term=1,
        candidate_last_index=9,
    )
    assert res.vote_granted is False
