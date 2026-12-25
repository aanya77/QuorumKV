from fastapi.testclient import TestClient
from api.server import app, state


def test_control_plane_write_partition_and_heal():
    state.log.clear()
    state.commit_index = 0
    state.majority_commits = 0
    state.blocked_writes = 0
    state.network.heal()

    client = TestClient(app)

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    ok_write = client.post("/kv/write", json={"key": "env", "value": "prod", "majority_peers": ["node-1", "node-2"]})
    assert ok_write.status_code == 200
    assert ok_write.json()["committed"] is True
    assert ok_write.json()["cluster"]["kv"] == {"env": "prod"}

    blocked_write = client.post("/kv/write", json={"key": "env", "value": "stale", "majority_peers": ["node-1"]})
    assert blocked_write.json()["committed"] is False
    assert blocked_write.json()["cluster"]["chaos_report"]["blocked_writes"] == 1
