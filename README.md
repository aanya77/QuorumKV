<div align="center">

# QuorumKV

**A fault-tolerant, distributed key-value store built from scratch in Python.**  
Zero external runtime dependencies — pure stdlib networking, crash-safe durability, and tunable quorum consistency.

</div>

---

## ✨ Highlights

- **Zero runtime dependencies** — Built strictly on Python's standard library (`asyncio`, `sqlite3`, `struct`, `json`, `threading`, `http.server`).
- **Crash-safe persistence** — Durable SQLite storage (`sqlite_store.py`) with monotonic versions, tombstones, lock-wait tuning (`PRAGMA busy_timeout`), and strict version guards (`StaleWriteError`).
- **Custom wire protocol** — Length-prefixed TCP framing (`!I` 4-byte headers) with bounded payload guards and explicit RPC timeouts.
- **Tunable quorum consistency** — Configurable `N` / `R` / `W` voting, highest-version conflict resolution, automatic read repair, and bounded compare-and-swap (CAS) retries (`_retry_cas`).
- **Observability & benchmarking** — Cross-replica divergence inspection, lightweight JSON admin hooks (`/health`, `/inspect`), and loopback `p50`/`p95`/`p99` benchmarks (`benchmarks/run_bench.py`).

---

## Architecture & Trade-Offs

- **Strict stale-write protection** — `sqlite_store.py` enforces version checks on guarded writes, and `node.py` surfaces rejections as explicit `stale_write` responses instead of masking them as generic exceptions.
- **Bounded CAS retries vs. fail-fast** — `QuorumCoordinator` retries conflicting writes up to `cas_retries` with backoff to aid convergence under contention, while `cas_retries=0` keeps majority outages fail-fast.
- **Read/write asymmetry** — `GET` serves quorum reads across replicas without mutating state, whereas `PUT` coordinates quorum acknowledgments, version validation, CAS retries, and SQLite durability.
- **Scope & limitations** — Prioritizes deterministic local verification and code clarity over multi-region Raft elections, multiplexed RPC framing, or horizontal sharding.

---

## Benchmarks

Measured locally on loopback (`127.0.0.1`, 3 nodes, `Q=2`, 120 operations, concurrency 6) using `benchmarks/run_bench.py`:

| Operation | Throughput | `p50` | `p95` | `p99` |
| :--- | :--- | :--- | :--- | :--- |
| `PUT` | `117.3 ops/s` | `34.03 ms` | `132.04 ms` | `133.11 ms` |
| `GET` | `609.0 ops/s` | `8.75 ms` | `10.68 ms` | `11.69 ms` |

*Single-run loopback results vary with OS scheduler jitter, SQLite journal mode, and local disk I/O.*

---

## Reproducing Locally

```powershell
# Run the loopback benchmark
python .\benchmarks\run_bench.py --ops 120 --concurrency 6 --nodes 3

# Run the full test suite (stale-write guards, CAS retries, quorum faults)
python -m pytest tests -v --tb=short
