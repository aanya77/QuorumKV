<div align="center">

# QuorumKV

**A fault-tolerant, distributed key-value store built from scratch in Python.**  
Zero external runtime dependencies — pure stdlib networking, durability, and quorum consistency.

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=flat-square&logo=python&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-WAL%20Mode-003B57?style=flat-square&logo=sqlite&logoColor=white)
![Asyncio](https://img.shields.io/badge/Transport-Asyncio%20TCP-4B8BBE?style=flat-square)
![Tests](https://img.shields.io/badge/Tests-8%20Passing-2EA44F?style=flat-square)

[Architecture](#-architecture) • [Modules](#-modules) • [Guarantees](#-key-guarantees) • [Quick Start](#-quick-start)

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
