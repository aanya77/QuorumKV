from engine.kv_cluster import KVClusterCoordinator, ReplicaNode

def _make_cluster() -> KVClusterCoordinator:
    replicas = {
        "node-1": ReplicaNode("node-1", term=1, role="leader"),
        "node-2": ReplicaNode("node-2", term=1, role="follower"),
        "node-3": ReplicaNode("node-3", term=1, role="follower"),
    }
    return KVClusterCoordinator(replicas=replicas, leader_id="node-1")

def test_put_get_delete_replicate_to_majority():
    cluster = _make_cluster()

    ok, commit_idx = cluster.submit_write("PUT course CSAI")
    assert ok is True
    assert commit_idx == 1
    assert cluster.get("course") == "CSAI"
    assert cluster.replicas["node-2"].kv.get("course") == "CSAI"

    ok, commit_idx = cluster.submit_write("DELETE course")
    assert ok is True
    assert commit_idx == 2
    assert cluster.get("course") is None
    assert cluster.replicas["node-3"].kv.get("course") is None

def test_write_fails_if_quorum_cannot_replicate():
    cluster = _make_cluster()
    # Force followers to have a higher term so both reject AppendEntries
    cluster.replicas["node-2"].term = 5
    cluster.replicas["node-3"].term = 5

    ok, _ = cluster.submit_write("PUT city Delhi")
    assert ok is False
    assert cluster.get("city") is None
    assert len(cluster.replicas["node-1"].log) == 0
