from engine.kv_cluster import KVClusterCoordinator
from engine.recovery import DurableReplica
from engine.replication import LogEntry

def test_cluster_write_survives_node_restart_and_replays_kv(tmp_path):
    d1 = DurableReplica.open("node-1", tmp_path / "node-1.db", role="leader")
    d2 = DurableReplica.open("node-2", tmp_path / "node-2.db", role="follower")
    d3 = DurableReplica.open("node-3", tmp_path / "node-3.db", role="follower")

    for d in (d1, d2, d3):
        d.persist_term(1, voted_for=None)

    try:
        cluster = KVClusterCoordinator(
            replicas={"node-1": d1.replica, "node-2": d2.replica, "node-3": d3.replica},
            leader_id="node-1",
        )
        ok, commit_idx = cluster.submit_write("PUT branch CSAI")
        assert ok is True
        assert commit_idx == 1

        # Persist replicated log to SQLite before simulating crash
        d1.append_and_persist(d1.replica.log)
        d2.append_and_persist(d2.replica.log)
    finally:
        d1.close()
        d2.close()
        d3.close()

    # Simulate node-2 crashing and rebooting from disk
    restarted_d2 = DurableReplica.open("node-2", tmp_path / "node-2.db", role="follower")
    try:
        assert restarted_d2.replica.term == 1
        assert len(restarted_d2.replica.log) == 1
        restarted_d2.recover_committed_up_to(commit_index=1)
        assert restarted_d2.replica.kv.get("branch") == "CSAI"
    finally:
        restarted_d2.close()
