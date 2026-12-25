from dataclasses import asdict
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from engine.chaos import ChaosReport, apply_entries_to_kv, replicas_converged, run_partition_chaos_round
from engine.faults import FaultPolicy, PartitionedNetwork
from engine.replication import LogEntry

app = FastAPI(title="QuorumKV Control Plane", version="0.7.0")


class WriteRequest(BaseModel):
    key: str
    value: str
    majority_peers: list[str] = ["node-1", "node-2"]


class PartitionRequest(BaseModel):
    groups: list[list[str]]


class ClusterState:
    def __init__(self) -> None:
        self.term = 1
        self.leader_id = "node-1"
        self.followers = ["node-2", "node-3"]
        self.cluster_size = 3
        self.log: list[LogEntry] = []
        self.commit_index = 0
        self.majority_commits = 0
        self.blocked_writes = 0
        self.network = PartitionedNetwork(policy=FaultPolicy(drop_rate=0.0))
        self.subscribers: set[WebSocket] = set()

    async def broadcast(self, event: dict) -> None:
        stale: list[WebSocket] = []
        for ws in self.subscribers:
            try:
                await ws.send_json(event)
            except Exception:
                stale.append(ws)
        for ws in stale:
            self.subscribers.discard(ws)

    def snapshot(self) -> dict:
        kv = dict(apply_entries_to_kv(self.log, self.commit_index)._data)
        report = ChaosReport(
            rounds=self.majority_commits + self.blocked_writes,
            majority_commits=self.majority_commits,
            blocked_writes=self.blocked_writes,
            converged=replicas_converged({"n1": kv, "n2": kv, "n3": kv}),
        )
        return {
            "term": self.term,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "log_length": len(self.log),
            "kv": kv,
            "partitions": [sorted(g) for g in self.network.policy.partitions],
            "metrics": {
                "delivered_messages": self.network.delivered_messages,
                "dropped_messages": self.network.dropped_messages,
            },
            "chaos_report": asdict(report),
        }


state = ClusterState()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "milestone": "v0.7.0-phase7"}


@app.get("/cluster/status")
def cluster_status() -> dict:
    return state.snapshot()


@app.post("/cluster/partition")
async def set_partition(req: PartitionRequest) -> dict:
    state.network.isolate([set(g) for g in req.groups])
    snap = state.snapshot()
    await state.broadcast({"type": "partition_updated", "data": snap})
    return snap


@app.post("/cluster/heal")
async def heal_partition() -> dict:
    state.network.heal()
    snap = state.snapshot()
    await state.broadcast({"type": "partition_healed", "data": snap})
    return snap


@app.post("/kv/write")
async def kv_write(req: WriteRequest) -> dict:
    next_index = len(state.log) + 1
    entry = LogEntry(term=state.term, index=next_index, command=f"PUT {req.key} {req.value}")
    ok, commit_idx, updated_log = run_partition_chaos_round(
        cluster_size=state.cluster_size,
        leader_id=state.leader_id,
        followers=state.followers,
        majority_peers=set(req.majority_peers),
        network=state.network,
        base_log=state.log,
        candidate_entry=entry,
        current_term=state.term,
    )
    if ok:
        state.log = updated_log
        state.commit_index = max(state.commit_index, commit_idx)
        state.majority_commits += 1
    else:
        state.blocked_writes += 1

    snap = state.snapshot()
    await state.broadcast({"type": "write_result", "committed": ok, "data": snap})
    return {"committed": ok, "cluster": snap}


@app.websocket("/ws/events")
async def ws_events(websocket: WebSocket) -> None:
    await websocket.accept()
    state.subscribers.add(websocket)
    try:
        await websocket.send_json({"type": "snapshot", "data": state.snapshot()})
        while True:
            await asyncio.sleep(30)
    except WebSocketDisconnect:
        state.subscribers.discard(websocket)


@app.get("/", response_class=HTMLResponse)
def dashboard() -> str:
    return """<!doctype html>
<html>
<head><meta charset="utf-8"><title>QuorumKV Control Plane</title></head>
<body style="font-family:system-ui;max-width:760px;margin:2rem auto;">
  <h1>QuorumKV Control Plane</h1>
  <button onclick="heal()">Heal Partition</button>
  <button onclick="isolateMinority()">Isolate node-3</button>
  <button onclick="writeSample()">Write PUT demo=ok</button>
  <pre id="out" style="background:#111;color:#eee;padding:1rem;border-radius:8px;"></pre>
  <script>
    const out = document.getElementById('out');
    async function refresh() {
      const r = await fetch('/cluster/status');
      out.textContent = JSON.stringify(await r.json(), null, 2);
    }
    async function heal() { await fetch('/cluster/heal', {method:'POST'}); refresh(); }
    async function isolateMinority() {
      await fetch('/cluster/partition', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({groups:[['node-1','node-2'],['node-3']]})
      });
      refresh();
    }
    async function writeSample() {
      await fetch('/kv/write', {
        method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify({key:'demo', value:'ok', majority_peers:['node-1','node-2']})
      });
      refresh();
    }
    const ws = new WebSocket(ws:///ws/events);
    ws.onmessage = (e) => { out.textContent = e.data; };
    refresh();
  </script>
</body>
</html>"""
