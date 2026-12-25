from engine.replication import LogEntry
from engine.storage import PersistentRaftStorage

def test_hard_state_and_log_survive_reopen(tmp_path):
    db_file = tmp_path / "node-1.db"

    store = PersistentRaftStorage(db_file)
    store.save_hard_state(current_term=4, voted_for="node-2")
    store.append_entries([
        LogEntry(term=1, index=1, command="PUT a 1"),
        LogEntry(term=4, index=2, command="PUT b 2"),
    ])
    store.close()

    # Reopen as if the process crashed and restarted
    reopened = PersistentRaftStorage(db_file)
    try:
        term, voted_for = reopened.load_hard_state()
        log = reopened.load_log()
        assert term == 4
        assert voted_for == "node-2"
        assert len(log) == 2
        assert log[1].command == "PUT b 2"

        # Simulate conflict truncation from index 2 onward
        reopened.truncate_from(2)
        assert [e.index for e in reopened.load_log()] == [1]
    finally:
        reopened.close()
