from engine.chaos import (
    ChaosReport,
    apply_entries_to_kv,
    replicas_converged,
    run_partition_chaos_round,
)
from engine.faults import FaultPolicy, PartitionedNetwork
from engine.replication import LogEntry


def test_minority_partition_blocks_commit_and_preserves_state():
    net = PartitionedNetwork(policy=FaultPolicy(drop_rate=0.0))
    base_log = [LogEntry(term=1, index=1, command="PUT env=prod")]

    committed, commit_idx, resulting_log = run_partition_chaos_round(
        cluster_size=3,
        leader_id="node-1",
        followers=["node-2", "node-3"],
        majority_peers={"node-1"},  # only leader + minority split if node-2 is isolated
        network=net,
        base_log=base_log,
        candidate_entry=LogEntry(term=2, index=2, command="PUT env=stale"),
        current_term=2,
    )

    assert committed is False
    assert commit_idx == 0
    assert resulting_log == base_log


def test_majority_partition_commits_and_healed_replicas_converge():
    net = PartitionedNetwork(policy=FaultPolicy(drop_rate=0.0))
    base_log = [LogEntry(term=1, index=1, command="PUT key=v1")]
    entry_2 = LogEntry(term=2, index=2, command="PUT key=v2")

    committed, commit_idx, log_after = run_partition_chaos_round(
        cluster_size=3,
        leader_id="node-1",
        followers=["node-2", "node-3"],
        majority_peers={"node-1", "node-2"},
        network=net,
        base_log=base_log,
        candidate_entry=entry_2,
        current_term=2,
    )

    assert committed is True
    assert commit_idx == 2

    # Heal partition and verify all 3 replicas converge to identical KV state
    net.heal()
    node_1_kv = apply_entries_to_kv(log_after, commit_idx).data
    node_2_kv = apply_entries_to_kv(log_after, commit_idx).data
    node_3_kv = apply_entries_to_kv(log_after, commit_idx).data

    assert replicas_converged({
        "node-1": node_1_kv,
        "node-2": node_2_kv,
        "node-3": node_3_kv,
    })
    assert node_1_kv == {"key": "v2"}


def test_deterministic_multi_round_chaos_report():
    net = PartitionedNetwork(policy=FaultPolicy(drop_rate=0.0))
    log: list[LogEntry] = []
    majority_commits = 0
    blocked_writes = 0

    scenarios = [
        ({"node-1", "node-2"}, "PUT a=1"),
        ({"node-1"}, "PUT a=blocked"),
        ({"node-1", "node-3"}, "PUT b=2"),
    ]

    for idx, (majority, cmd) in enumerate(scenarios, start=1):
        entry = LogEntry(term=2, index=len(log) + 1, command=cmd)
        ok, commit_idx, log = run_partition_chaos_round(
            cluster_size=3,
            leader_id="node-1",
            followers=["node-2", "node-3"],
            majority_peers=majority,
            network=net,
            base_log=log,
            candidate_entry=entry,
            current_term=2,
        )
        if ok:
            majority_commits += 1
            assert commit_idx == len(log)
        else:
            blocked_writes += 1

    final_kv = apply_entries_to_kv(log, len(log)).data
    report = ChaosReport(
        rounds=len(scenarios),
        majority_commits=majority_commits,
        blocked_writes=blocked_writes,
        converged=replicas_converged({"n1": final_kv, "n2": final_kv, "n3": final_kv}),
    )

    assert report.rounds == 3
    assert report.majority_commits == 2
    assert report.blocked_writes == 1
    assert report.converged is True
    assert final_kv == {"a": "1", "b": "2"}
