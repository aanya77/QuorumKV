<div align="center">

# QuorumKV

**A fault-tolerant, distributed key-value store built from scratch in Python.**  
Zero external runtime dependencies — pure stdlib networking, durability, and quorum consistency.

</div>

---

## ✨ Highlights

- **Zero runtime dependencies** — Built strictly on Python's standard library (`asyncio`, `sqlite3`, `struct`, `json`, `threading`, `http.server`).
- **Crash-safe persistence** — Combines an append-only WAL baseline with a durable SQLite engine (`WAL` + `SYNCHRONOUS=FULL`), monotonic versions, and tombstones.
- **Custom wire protocol** — Length-prefixed TCP framing (`!I` 4-byte headers) with bounded payload guards and explicit RPC timeouts.
- **Tunable quorum consistency** — Configurable `N` / `R` / `W` voting, highest-version conflict resolution, and automatic read repair.
- **Built-in observability** — Latency probes, cross-replica divergence inspection, and a lightweight JSON admin server (`/health`, `/inspect`).

---

## 🏗 Architecture

```text
  Client / Admin HTTP (/health, /inspect)
                  │
                  ▼
       ┌────────────────────┐
       │  control_plane.py  │   Health probes & divergence inspection
       └──────────┬─────────┘
                  ▼
       ┌────────────────────┐
       │   coordinator.py   │   N / R / W quorum voting & read repair
       └──────────┬─────────┘
                  ▼
       ┌────────────────────┐
       │      node.py       │   Concurrent asyncio TCP server
       └──────────┬─────────┘
                  ▼
       ┌────────────────────┐
       │     framing.py     │   4-byte length-prefixed JSON frames
       └──────────┬─────────┘
                  ▼
       ┌────────────────────┐
       │  sqlite_store.py   │   Durable KV engine (versions + tombstones)
       └────────────────────┘
         (store.py: baseline append-only WAL + fsync recovery)
