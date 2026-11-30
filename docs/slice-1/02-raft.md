# 02 — Sans-IO Raft

## Interface

`raft.step(event: RaftEvent) -> Vec<RaftEffect>`

- Logical ticks only (no wall-clock access).
- Effects are strictly ordered: persistence effects (`PersistHardState`, `PersistEntries`, `TruncateFrom`, `PersistSnapshot`) are always emitted before `Send`.
- Supports:
  - **PreVote** to avoid term inflation from partitioned nodes.
  - **Learners** (non-voting nodes receiving `AppendEntries` / `InstallSnapshot`).
  - **Snapshots** for log compaction and fresh learner catch-up.
  - **Single-server membership changes** (`AddVoter`, `AddLearner`, `RemoveMember`), one uncommitted config change at a time.

## PBT Invariants

Under simulated lossy, duplicating, reordering, partitioning, crashing/restarting networks:
- Election safety (at most one leader per term).
- Log matching (identical index & term implies identical prefix).
- Leader completeness (every committed entry present in every future leader's log).
- State machine safety (no two nodes apply different entries at the same index).
- Post-heal liveness (cluster elects a leader and commits new entries once a quorum can communicate).
