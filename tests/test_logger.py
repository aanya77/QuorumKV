import json
from engine.logger import log_event

def test_log_event_emits_valid_json(capsys):
    log_event("node-1", term=2, role="follower", event="heartbeat_ok", peers=2)
    captured = capsys.readouterr()
    data = json.loads(captured.out.strip())
    assert data["node_id"] == "node-1"
    assert data["term"] == 2
    assert data["role"] == "follower"
    assert data["event"] == "heartbeat_ok"
    assert data["peers"] == 2
    assert "ts" in data
