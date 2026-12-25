import time
from engine.faults import FaultPolicy, PartitionedNetwork
from engine.replication import LogEntry
from engine.chaos import run_partition_chaos_round


def main() -> None:
    net = PartitionedNetwork(policy=FaultPolicy(drop_rate=0.0))
    log: list[LogEntry] = []
    iterations = 500
    start = time.perf_counter()

    for i in range(1, iterations + 1):
        entry = LogEntry(term=1, index=i, command=f"PUT k{i} v{i}")
        ok, _, log = run_partition_chaos_round(
            cluster_size=3,
            leader_id="node-1",
            followers=["node-2", "node-3"],
            majority_peers={"node-1", "node-2"},
            network=net,
            base_log=log,
            candidate_entry=entry,
            current_term=1,
        )
        assert ok

    elapsed = time.perf_counter() - start
    ops_per_sec = iterations / elapsed if elapsed > 0 else 0.0
    print(f"Committed {iterations} quorum writes in {elapsed:.3f}s ({ops_per_sec:.1f} ops/sec)")


if __name__ == "__main__":
    main()
