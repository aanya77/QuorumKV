from dataclasses import dataclass, field
from engine.node import quorum_size
from engine.replication import (
    LogEntry,
    compute_quorum_commit_index,
    handle_append_entries,
)
from engine.state_machine import KVStateMachine

@dataclass
class ReplicaNode:
    node_id: str
    term: int = 1
    role: str = "follower"
    commit_index: int = 0
    log: list[LogEntry] = field(default_factory=list)
    kv: KVStateMachine = field(default_factory=KVStateMachine)

    def apply_committed(self) -> None:
        while self.kv.last_applied_index < self.commit_index:
            next_idx = self.kv.last_applied_index + 1
            entry = self.log[next_idx - 1]
            self.kv.apply(entry.index, entry.command)

@dataclass
class KVClusterCoordinator:
    replicas: dict[str, ReplicaNode]
    leader_id: str

    @property
    def quorum(self) -> int:
        return quorum_size(len(self.replicas))

    def submit_write(self, command: str) -> tuple[bool, int]:
        leader = self.replicas[self.leader_id]
        if leader.role != "leader":
            return False, leader.commit_index

        next_index = len(leader.log) + 1
        prev_index = len(leader.log)
        prev_term = leader.log[-1].term if leader.log else 0
        entry = LogEntry(term=leader.term, index=next_index, command=command)
        leader.log.append(entry)

        match_indices = [len(leader.log)]

        for peer_id, peer in self.replicas.items():
            if peer_id == self.leader_id:
                continue
            res = handle_append_entries(
                current_term=peer.term,
                commit_index=peer.commit_index,
                log=peer.log,
                leader_term=leader.term,
                prev_log_index=prev_index,
                prev_log_term=prev_term,
                entries=[entry],
                leader_commit=leader.commit_index,
            )
            peer.term = res.term
            if res.success:
                match_indices.append(res.match_index)

        new_commit = compute_quorum_commit_index(
            current_term=leader.term,
            current_commit_index=leader.commit_index,
            log=leader.log,
            match_indices_including_self=match_indices,
            quorum=self.quorum,
        )

        if new_commit == leader.commit_index:
            # Roll back uncommitted append if majority did not replicate
            leader.log.pop()
            return False, leader.commit_index

        leader.commit_index = new_commit
        leader.apply_committed()

        # Propagate updated commit_index to followers that accepted the entry
        for peer_id, peer in self.replicas.items():
            if peer_id == self.leader_id:
                continue
            if len(peer.log) >= new_commit and peer.log[new_commit - 1].term == leader.term:
                peer.commit_index = new_commit
                peer.apply_committed()

        return True, leader.commit_index

    def get(self, key: str) -> str | None:
        leader = self.replicas[self.leader_id]
        return leader.kv.get(key)
