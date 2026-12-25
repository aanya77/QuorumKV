import json
from engine.config import NodeConfig
from engine.node import RaftNode

def test_raft_node_initializes_as_follower_and_logs_start(capsys):
    cfg = NodeConfig("node-1", "127.0.0.1", 5001, ("127.0.0.1:5002", "127.0.0.1:5003"))
    node_a = RaftNode(cfg)
    node_b = RaftNode(cfg)

    node_a.log.append({"term": 1, "cmd": "PUT x=1"})
    assert node_b.log == []  # independent per-node state

    node_a.start()
    payload = json.loads(capsys.readouterr().out.strip())
    assert node_a.role == "follower"
    assert payload["event"] == "node_started"
    assert payload["peers_count"] == 2
