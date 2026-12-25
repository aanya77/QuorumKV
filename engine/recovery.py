from dataclasses import dataclass
from engine.kv_cluster import ReplicaNode
from engine.replication import LogEntry
from engine.storage import PersistentRaftStorage

@dataclass
class DurableReplica:
    replica: ReplicaNode
    storage: PersistentRaftStorage

    @classmethod
    def open(cls, node_id: str, db_path: str, role: str = "follower") -> "DurableReplica":
        storage = PersistentRaftStorage(db_path)
        term, voted_for = storage.load_hard_state()
        log = storage.load_log()
        replica = ReplicaNode(
            node_id=node_id,
            term=term,
            role=role,
            commit_index=0,
            log=log,
        )
        return cls(replica=replica, storage=storage)

    def persist_term(self, term: int, voted_for: str | None = None) -> None:
        self.replica.term = term
        self.storage.save_hard_state(term, voted_for)

    def append_and_persist(self, entries: list[LogEntry]) -> None:
        self.storage.append_entries(entries)
        self.replica.log = self.storage.load_log()

    def recover_committed_up_to(self, commit_index: int) -> None:
        bounded_commit = min(commit_index, len(self.replica.log))
        self.replica.commit_index = max(self.replica.commit_index, bounded_commit)
        self.replica.apply_committed()

    def close(self) -> None:
        self.storage.close()
