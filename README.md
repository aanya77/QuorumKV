# QuorumKV

A fault-tolerant distributed key-value storage engine built from scratch in Python. QuorumKV implements Raft consensus primitives, quorum-backed log replication, SQLite WAL crash recovery, deterministic fault injection, and partition chaos verification—backed by 23 `pytest` unit, async, and simulation tests.

> **Milestone:** `v0.6.0-phase6` · Phases 1–6 complete · In-memory cluster transport

## Core Guarantees & Verification

- **Single-leader safety:** Rejects stale candidate terms, resets votes on higher terms, and enforces one vote per term with term-then-index log freshness checks.
- **Automatic failure recovery:** Randomized `asyncio` election timeouts and heartbeats detect silent leaders and re-elect a new leader without manual intervention.
- **Consistent quorum replication:** `AppendEntries` verifies `(prev_log_index, prev_log_term)`, truncates conflicting tails, and commits entries only after a majority `(N // 2) + 1` holds them in the current term.
- **Crash-safe persistence:** Hard state (`current_term`, `voted_for`) and log entries persist to SQLite with `WAL` journaling and `FULL` synchronous writes before replay into the KV state machine.
- **Fault injection & chaos convergence:** Seeded packet drops, latency jitter, and group partitions block minority commits while ensuring majority writes heal and converge to identical KV state.

## Architecture Flow

```text
Client Write (PUT / DELETE)
          │
          ▼
  KVClusterCoordinator  ──(AppendEntries / FaultPolicy)──▶  Follower Replicas
          │                                                        │
     majority ack?                                       consistency check
     (N // 2) + 1                                        + tail truncation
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
| `tests/` | 23 `pytest` unit, async, recovery, fault-injection, and chaos tests |

## Running Tests

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install pytest pytest-asyncio
python -m pytest
```

**Latest run:** `23 passed` covering election safety, async re-election recovery, log conflict truncation, quorum commits, SQLite WAL durability, crash replay, packet drops/partitions, and post-heal KV convergence.

## Current Limitations & Roadmap

- **In-memory transport:** Nodes communicate in-process rather than over gRPC/TCP sockets (`proto/raft.proto` defines the target contract).
- **No async retry loop:** `KVClusterCoordinator.submit_write` rolls back if quorum cannot be reached rather than retrying lagging followers in the background.
- **Planned next steps:**
  - FastAPI + WebSocket control plane and React/TypeScript cluster dashboard
  - Throughput/latency benchmarks, charts, and Docker Compose deployment
