# QuorumKV

A fault-tolerant distributed key-value storage engine built from scratch in Python. QuorumKV implements Raft consensus primitives, quorum-backed log replication, SQLite WAL crash recovery, deterministic fault injection, partition chaos verification, a FastAPI/WebSocket control plane, write benchmarks, and Docker Compose deployment—verified by 24 `pytest` tests.

## Core Guarantees & Verification

- **Single-leader safety:** Rejects stale candidate terms, resets votes on higher terms, and enforces one vote per term with term-then-index log freshness checks.
- **Automatic failure recovery:** Randomized `asyncio` election timeouts and heartbeats detect silent leaders and re-elect a new leader without manual intervention.
- **Consistent quorum replication:** `AppendEntries` verifies `(prev_log_index, prev_log_term)`, truncates conflicting tails, and commits entries only after a majority `(N // 2) + 1` holds them in the current term.
- **Crash-safe persistence:** Hard state (`current_term`, `voted_for`) and log entries persist to SQLite with `WAL` journaling and `FULL` synchronous writes before replay into the KV state machine.
- **Fault injection & chaos convergence:** Seeded packet drops, latency jitter, and group partitions block minority commits while ensuring majority writes heal and converge to identical KV state.
- **Live control plane & telemetry:** FastAPI endpoints, WebSocket event broadcasts (`/ws/events`), and a lightweight browser dashboard (`/`) expose cluster state, partition toggles, and quorum writes.

## Architecture Flow

```text
Client Write (PUT / DELETE)  ──▶  FastAPI Control Plane (/kv/write)
          │                                │
          ▼                                ▼
  KVClusterCoordinator  ──(FaultPolicy)──▶  WebSocket Stream (/ws/events)
          │                                │
     majority ack?                         ▼
     (N // 2) + 1                   Browser Dashboard (/)
          │
          ▼
  Advance commit_index  ──▶  PersistentRaftStorage (SQLite WAL)
          │
          ▼
  KVStateMachine.apply()  (idempotent via last_applied_index)
```

## Module Map

| Path | Responsibility |
| :--- | :--- |
| `proto/raft.proto` | Protobuf contract for `RequestVote` and `AppendEntries` RPCs |
| `engine/config.py` | Immutable `NodeConfig` and cluster peer topology |
| `engine/logger.py` | Structured UTC JSON event logging |
| `engine/node.py` | `RaftNode` state, `(N // 2) + 1` quorum math, role transitions |
| `engine/election.py` | Pure `RequestVote` evaluation and log up-to-date checks |
| `engine/cluster_sim.py` | In-memory 3-node election simulator |
| `engine/runtime.py` | `asyncio` election timer and heartbeat runner (`AsyncClusterRunner`) |
| `engine/state_machine.py` | Deterministic `KVStateMachine` (`PUT`, `GET`, `DELETE`) |
| `engine/replication.py` | Log consistency checks and quorum replication primitives |
| `engine/kv_cluster.py` | Quorum-backed write coordinator (`KVClusterCoordinator`) |
| `engine/storage.py` | SQLite WAL storage engine (`PersistentRaftStorage`) |
| `engine/recovery.py` | Restart state reload and log replay (`DurableReplica`) |
| `engine/faults.py` | Deterministic `FaultPolicy` and `PartitionedNetwork` simulator |
| `engine/chaos.py` | Multi-round partition chaos runner, convergence checks, and `ChaosReport` |
| `api/server.py` | FastAPI control plane, WebSocket broadcaster, and HTML dashboard |
| `benchmarks/bench_writes.py` | Quorum write throughput benchmark script |
| `Dockerfile` & `docker-compose.yml` | Containerized control-plane deployment (`:8000`) |
| `tests/` | 24 `pytest` unit, async, recovery, fault, chaos, and API tests |

## Running Tests, Benchmarks & Control Plane

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install pytest pytest-asyncio fastapi uvicorn websockets httpx

# Run full test suite
python -m pytest

# Run quorum write benchmark
python benchmarks\bench_writes.py

# Start control plane locally
uvicorn api.server:app --host 0.0.0.0 --port 8000
```

Or run the control plane via Docker Compose (once Docker is installed on the host):

```powershell
docker compose up --build
```

## Current Limitations & Roadmap

- **In-memory transport:** Nodes communicate in-process rather than over gRPC/TCP sockets (`proto/raft.proto` defines the target contract).
- **No async retry loop:** `KVClusterCoordinator.submit_write` rolls back if quorum cannot be reached rather than retrying lagging followers in the background.
- **Unverified container build:** `Dockerfile` and `docker-compose.yml` are committed, though live image builds still need to be run on a Docker-enabled host.
- **Future enhancements:** Real gRPC/TCP RPC transport, multi-leader/term-change UI controls, and persistent control-plane snapshots.
