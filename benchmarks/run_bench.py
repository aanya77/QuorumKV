from __future__ import annotations

import argparse
import asyncio
import math
import statistics
import tempfile
import time
from pathlib import Path

import sys
ROOT = str(Path(__file__).resolve().parent.parent)
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from coordinator import NodeAddr, QuorumCoordinator
from node import KVNodeServer


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (idx - lo)


async def run_benchmark(ops: int, concurrency: int, nodes: int) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        servers: list[KVNodeServer] = []
        addrs: list[NodeAddr] = []

        for i in range(nodes):
            srv = KVNodeServer("127.0.0.1", 0, tmp_path / f"bench_{i}.db")
            await srv.start()
            port = srv._server.sockets[0].getsockname()[1]
            servers.append(srv)
            addrs.append(NodeAddr("127.0.0.1", port))

        quorum = (nodes // 2) + 1
        coords = [
            QuorumCoordinator(addrs, read_quorum=quorum, write_quorum=quorum, timeout=2.0, cas_retries=3)
            for _ in range(concurrency)
        ]

        try:
            put_latencies_ms: list[float] = []
            sem = asyncio.Semaphore(concurrency)

            async def one_put(i: int) -> None:
                async with sem:
                    coord = coords[i % concurrency]
                    key = f"k:{i % 64}"
                    t0 = time.perf_counter()
                    await coord.put(key, f"payload-{i}")
                    put_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

            t_start = time.perf_counter()
            await asyncio.gather(*(one_put(i) for i in range(ops)))
            put_elapsed = time.perf_counter() - t_start

            get_latencies_ms: list[float] = []

            async def one_get(i: int) -> None:
                async with sem:
                    coord = coords[i % concurrency]
                    key = f"k:{i % 64}"
                    t0 = time.perf_counter()
                    await coord.get(key)
                    get_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

            t_get = time.perf_counter()
            await asyncio.gather(*(one_get(i) for i in range(ops)))
            get_elapsed = time.perf_counter() - t_get

            print(f"Cluster: {nodes} nodes (Q={quorum}), ops={ops}, concurrency={concurrency}")
            print(
                f"PUT: {ops / put_elapsed:.1f} ops/s | "
                f"p50={statistics.median(put_latencies_ms):.2f}ms "
                f"p95={percentile(put_latencies_ms, 95):.2f}ms "
                f"p99={percentile(put_latencies_ms, 99):.2f}ms"
            )
            print(
                f"GET: {ops / get_elapsed:.1f} ops/s | "
                f"p50={statistics.median(get_latencies_ms):.2f}ms "
                f"p95={percentile(get_latencies_ms, 95):.2f}ms "
                f"p99={percentile(get_latencies_ms, 99):.2f}ms"
            )
        finally:
            for srv in servers:
                await srv.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="QuorumKV loopback benchmark")
    parser.add_argument("--ops", type=int, default=120)
    parser.add_argument("--concurrency", type=int, default=6)
    parser.add_argument("--nodes", type=int, default=3)
    args = parser.parse_args()
    asyncio.run(run_benchmark(args.ops, args.concurrency, args.nodes))


if __name__ == "__main__":
    main()
