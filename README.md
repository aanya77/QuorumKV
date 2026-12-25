# QuorumKV

Fault-tolerant distributed key-value store in Python with Raft consensus, asyncio election/replication, and SQLite WAL crash recovery.

## Milestones (Phases 1-4)
- Phase 1: Config, JSON logger, RaftNode, raft.proto
- Phase 2: RequestVote rules, quorum math, 3-node sim, asyncio timers/heartbeats
- Phase 3: KVStateMachine, AppendEntries checks, quorum commits, KVClusterCoordinator
- Phase 4: PersistentRaftStorage (SQLite WAL) and DurableReplica crash recovery

## Run Tests
`powershell
python -m pytest
`
