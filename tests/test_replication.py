from engine.replication import (
    LogEntry,
    compute_quorum_commit_index,
    handle_append_entries,
)
from engine.state_machine import KVStateMachine

def test_follower_rejects_mismatched_prev_log_term_and_truncates():
    follower_log = [
        LogEntry(term=1, index=1, command="PUT a 1"),
        LogEntry(term=2, index=2, command="PUT b 2"),
    ]
    res = handle_append_entries(
        current_term=2,
        commit_index=0,
        log=follower_log,
        leader_term=3,
        prev_log_index=2,
        prev_log_term=3,
        entries=[LogEntry(term=3, index=3, command="PUT c 3")],
        leader_commit=3,
    )
    assert res.success is False
    assert len(follower_log) == 1

def test_quorum_commit_and_state_machine_apply():
    log = [LogEntry(term=1, index=1, command="PUT city Delhi")]
    commit_idx = compute_quorum_commit_index(
        current_term=1,
        current_commit_index=0,
        log=log,
        match_indices_including_self=[1, 1, 0],
        quorum=2,
    )
    assert commit_idx == 1

    kv = KVStateMachine()
    kv.apply(log[0].index, log[0].command)
    assert kv.get("city") == "Delhi"
    assert kv.apply(1, "PUT city Mumbai") is None
    assert kv.get("city") == "Delhi"
