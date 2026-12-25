from engine.config import NodeConfig

def test_node_config_holds_identity_and_peers():
    cfg = NodeConfig(
        node_id="node-1",
        host="127.0.0.1",
        port=5001,
        peers=("127.0.0.1:5002", "127.0.0.1:5003"),
    )
    assert cfg.node_id == "node-1"
    assert len(cfg.peers) == 2
