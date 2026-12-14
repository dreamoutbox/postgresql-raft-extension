# Implementation Plan: Targeted Leader Switchover (`TimeoutNow`)

Enable deterministic manual leader switchover to a user-specified target node (e.g. `./scripts/switchover.sh pg2` or `SELECT raft.transfer_leadership(2);`) using Raft's standard `TimeoutNow` leadership transfer protocol (Ongaro §3.10), while preserving WAL-aware voting, leader lease fencing, and automatic `pg_rewind` rejoin.

---

### Phase 1: Wire Protocol & Raft Core `TimeoutNow` Leadership Transfer [STATUS: TODO]
- Goal: Add `TimeoutNow` framing and deterministic leadership transfer state machine logic to the standalone C Raft core, verified by unit tests.
- Tasks:
  - [ ] Add `PG_RAFT_FRAME_TIMEOUT_NOW = 7` to `PgRaftFrameType` in `src/frame.h` and allow it in `src/frame.c` (zero-length payload; carries sender ID and current term in the 20-byte header).
  - [ ] Extend `PgRaftCallbacks` in `src/raft_core.h` with `void (*send_timeout_now)(int dest_id, uint64_t term, void *ctx)`.
  - [ ] Add leadership transfer state to `PgRaftCore` (`transfer_target_id`, `transfer_deadline_ms`) and implement:
    - `pg_raft_core_transfer_leadership(PgRaftCore *raft, int target_id, int64_t now_ms)`: rejects if not leader, unknown peer, or self; records `transfer_target_id` and deadline (`now_ms + election_timeout_ms`); immediately sends `TimeoutNow` if `match_index[target] == last_log_index`, otherwise sends `AppendEntries` immediately and triggers `TimeoutNow` once `AppendEntriesResp` catches up.
    - `pg_raft_core_handle_timeout_now(PgRaftCore *raft, int sender_id, uint64_t term, int64_t now_ms)`: ignores if `term < current_term` or sender is not the known leader; otherwise bypasses Pre-Vote and immediately starts a real election (`term + 1`).
    - Clear active transfer in `pg_raft_core_tick` when `now_ms >= transfer_deadline_ms` or whenever the leader steps down.
    - Expose `pg_raft_core_transfer_target(const PgRaftCore *raft)` so the glue layer knows a transfer is in progress.
  - [ ] Verify real `RequestVote` handling in `src/raft_core.c` does not block `TimeoutNow`-triggered elections on `leader_recent` (only Pre-Vote checks `leader_recent`).
  - [ ] Add unit tests in `test/unit/frame_test.c` (encode/decode `PG_RAFT_FRAME_TIMEOUT_NOW`) and `test/unit/raft_core_test.c`:
    - 3-node cluster transfers leadership deterministically to a specific chosen follower (`node 2`, then `node 3`).
    - Transfer to a follower with a lagging Raft log catches up via `AppendEntries` before sending `TimeoutNow`.
    - Transfer to a partitioned/down follower aborts cleanly after `election_timeout_ms` without destabilizing the current leader.
    - Stale-term or non-leader `TimeoutNow` frames are ignored.
- Done when: `./scripts/test.sh` compiles cleanly (`-Wall -Wextra -Werror`) and all unit tests (including new `frame_test` and `raft_core_test` cases) pass.

### Phase 2: Shared-Memory Transfer Bridge & SQL API (`raft.transfer_leadership`) [STATUS: TODO]
- Goal: Expose `raft.transfer_leadership(target_node_id integer)` in SQL and wire it through shared memory to the `pg_raft` background worker and PostgreSQL WAL/fencing hooks.
- Tasks:
  - [ ] Add a transfer request/ack slot to `PgRaftShmem` in `src/shmem.h` / `src/shmem.c` (`transfer_target_id`, `transfer_req_seq`, `transfer_ack_seq`, `transfer_accepted`, `transfer_err[PG_RAFT_MSG_MAX]`), protected by `shmem->lock`, with helper functions to submit, poll, and acknowledge requests.
  - [ ] Wire `send_timeout_now` and `PG_RAFT_FRAME_TIMEOUT_NOW` frame dispatch in `src/raft_glue.c`, and poll pending shmem transfer requests on each `pg_raft_glue_tick()` iteration.
  - [ ] Update `check_vote_eligibility` in `src/raft_glue.c` (and `src/wal_position.{h,c}` if needed) so that when the current primary has an active `transfer_target_id == req->candidate_id`, it waives the `is_primary` tie-break bias and grants the vote once the target's WAL position is caught up.
  - [ ] Ensure the old primary steps down and fences cleanly on seeing the new term (writes `default_transaction_read_only = on` and executes configured `pg_raft.fence_mode`), recording `transfer:nodeN` in `last_action` / `status.json`.
  - [ ] Implement `pg_raft_transfer_leadership(PG_FUNCTION_ARGS)` in `src/pg_raft.c`:
    - Validate superuser privilege (`superuser()`), non-null `target_node_id`, active `leader` role, and that `target_node_id` is a valid connected peer != self.
    - Submit request to shmem and wait (bounded, e.g. up to 1s in short sleeps with `CHECK_FOR_INTERRUPTS()`) for worker acknowledgement, raising `ERROR` with detail on rejection or returning `true` once transfer begins.
  - [ ] Add `raft.transfer_leadership(target_node_id integer)` to `sql/pg_raft--0.1.sql` (or bump extension to `0.2` with `sql/pg_raft--0.1--0.2.sql` upgrade script if backwards-compatible in-place upgrade is required).
  - [ ] Add regression tests in `test/regress/sql/init.sql` & `test/regress/expected/init.out` covering argument validation (self-target, unknown peer, non-leader rejection).
- Done when: `./scripts/test.sh` passes all C unit tests, GUC validation checks, and `pg_regress` (`make installcheck`) with the new SQL function.

### Phase 3: Targeted `scripts/switchover.sh`, Integration Tests & Documentation [STATUS: TODO]
- Goal: Support `./scripts/switchover.sh <target_node>` end-to-end with zero WAL loss, verified by deterministic multi-hop integration tests.
- Tasks:
  - [ ] Update `scripts/switchover.sh` to accept an optional target node name (`./scripts/switchover.sh [pg1|pg2|pg3] [--no-rejoin]`):
    - Map target node name (`pg1`/`pg2`/`pg3`) to its Raft `node_id` (from `raft.peers()` or `PG_RAFT_PEERS`).
    - Reject if target is already the current leader or not actively streaming from the leader.
    - Run `CHECKPOINT;` on the current leader and wait until the **specific target's** `replay_lsn` reaches `pg_current_wal_lsn()` (zero WAL loss and guarantees WAL-aware vote eligibility).
    - Invoke `SELECT raft.transfer_leadership(<target_id>);` on the current leader.
    - Wait for `<target_node>` specifically to become the promoted Raft leader (`find_current_leader` matches `<target_node>`).
    - Rejoin the former leader: if `fence_mode=shutdown`, start the stopped container (`docker start <old_leader>`) and wait for `pg_rewind` + `streaming` status (unless `--no-rejoin` is passed); if `fence_mode=read_only`, restart it so `pg-raft-entrypoint.sh` rewinds it cleanly into standby mode.
    - Preserve no-argument `./scripts/switchover.sh` behavior (or auto-select the most caught-up streaming standby).
  - [ ] Add `test/integration/test_switchover.py` verifying:
    - Deterministic targeted switchover chain: `pg1 -> pg2`, then `pg2 -> pg3`, then `pg3 -> pg1`.
    - Pre-switchover writes committed on the old leader are present on the chosen target and all standbys with zero data loss.
    - Former leader automatically rejoins as a streaming standby and HAProxy `:5000` routes writes to the chosen target.
    - Error handling when targeting the current leader or a stopped standby.
  - [ ] Update `README.md` (`SQL API`, `Quickstart`, `Helper Scripts`) with `raft.transfer_leadership(target_node_id)` and `./scripts/switchover.sh <target_node>` usage examples (including non-Docker SQL switchover notes).
- Done when: `./scripts/build-image.sh`, `./scripts/test.sh`, and `uv run --project test/integration pytest test/integration/test_switchover.py -v` all pass cleanly.

---

## Unknowns, Risks, Assumptions

- **Extension SQL versioning**: Adding `raft.transfer_leadership()` to `sql/pg_raft--0.1.sql` is simplest during pre-release development; if already deployed in production, ship `sql/pg_raft--0.1--0.2.sql` and update `pg_raft.control` to `0.2` instead.
- **Active write traffic during switchover**: Between `CHECKPOINT` + `replay_lsn` catch-up and `TimeoutNow`, concurrent writes on the old primary could momentarily advance its LSN ahead of the target. In `quorum` sync mode this is bounded; in `off` mode, optionally setting `default_transaction_read_only = on` briefly (or pausing writes) on the old leader before `transfer_leadership()` eliminates the race entirely.
- **Old-leader fencing under `read_only` mode**: When `pg_raft.fence_mode = 'shutdown'` (the default), the old primary exits cleanly and restarts into `pg-raft-entrypoint.sh` -> `rejoin.sh` (`pg_rewind`). Under `fence_mode = 'read_only'`, PostgreSQL stays up in read-only mode on the old timeline and still requires a restart + `pg_rewind` to become a standby; `switchover.sh` should handle both modes explicitly.
- **Single-node / 2-node degraded cluster**: Targeted switchover requires a reachable quorum including the target node; if a 3-node cluster already has 1 node down, transferring to the remaining healthy standby still succeeds while both nodes are up, since the old leader grants its vote before stepping down.
