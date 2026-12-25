# QuorumKV

Headless Raft consensus engine and key-value store in Python (syncio + SQLite WAL).

## Milestone: Phase 4 (Complete)
- Phase 1: Config, structured JSON logger, RaftNode shell, aft.proto
- Phase 2: RequestVote rules, quorum math, 3-node simulator, syncio timers/heartbeats
- Phase 3: KVStateMachine, AppendEntries consistency checks, quorum commits, coordinator
- Phase 4: PersistentRaftStorage (SQLite WAL) and DurableReplica crash recovery
