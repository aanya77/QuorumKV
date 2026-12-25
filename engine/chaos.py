from dataclasses import dataclass
from engine.faults import PartitionedNetwork
from engine.replication import LogEntry, compute_commit_index
from engine.state_machine import KVStateMachine


@dataclass(frozen=True)
class ChaosReport:
    rounds: int
    majority_commits: int
    blocked_writes: int
    converged: bool


def apply_entries_to_kv(entries: list[LogEntry], up_to_index: int) -> KVStateMachine:
    sm = KVStateMachine()
    for entry in entries:
        if entry.index <= up_to_index:
            sm.apply(entry.index, entry.command)
    return sm


def replicas_converged(replica_states: dict[str, dict[str, str]]) -> bool:
    if not replica_states:
        return True
    iterator = iter(replica_states.values())
    baseline = next(iterator)
    return all(state == baseline for state in iterator)


def run_partition_chaos_round(
    cluster_size: int,
    leader_id: str,
    followers: list[str],
    majority_peers: set[str],
    network: PartitionedNetwork,
    base_log: list[LogEntry],
    candidate_entry: LogEntry,
    current_term: int,
) -> tuple[bool, int, list[LogEntry]]:
    # Isolate majority group (including leader) from minority peers
    minority = {node_id for node_id in ([leader_id] + followers) if node_id not in majority_peers}
    groups = [set(majority_peers) | {leader_id}]
    if minority:
        groups.append(minority)
    network.isolate(groups)

    acks = 1  # leader itself
    reachable_match_indices = [len(base_log) + 1]

    for follower in followers:
        ok, _ = network.send_entries(leader_id, follower, [candidate_entry])
        if ok and follower in majority_peers:
            acks += 1
            reachable_match_indices.append(len(base_log) + 1)

    quorum = (cluster_size // 2) + 1
    if acks < quorum:
        return False, 0, list(base_log)

    updated_log = list(base_log) + [candidate_entry]
    commit_idx = compute_commit_index(
        match_indices=reachable_match_indices,
        log_entries=updated_log,
        current_term=current_term,
    )
    return True, commit_idx, updated_log
