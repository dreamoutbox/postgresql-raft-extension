# PLAN: pg_raft — PostgreSQL extension with built-in Raft leader election

Self-contained HA for PostgreSQL 18: nodes elect a leader among themselves with Raft (no etcd/Consul),
the Raft leader is the only writable primary, and a new leader is elected and promoted automatically
when the old one goes down. The old leader rejoins as a standby via `pg_rewind`.

## Decisions

| Topic | Decision |
|---|---|
| Language / build | C, PGXS (`Makefile` + `pg_config`) |
| Raft | Vendored `willemt/raft` (BSD, no I/O of its own — we supply network/storage callbacks). Fallback: hand-written election + log subset if patching gets heavy |
| Runtime model | `shared_preload_libraries = 'pg_raft'`; one background worker runs a single-threaded event loop (`WaitEventSet`: latch + raft TCP sockets + HTTP socket + tick timer) |
| Peer transport | Own TCP port (default 7400), length-prefixed binary frames |
| Membership | Static peer list via GUC (dynamic membership is out of scope for v1) |
| Leader = primary | Raft leader promotes itself (`pg_promote`); followers repoint `primary_conninfo` and reload |
| Old leader rejoin | Automatic: container entrypoint wrapper runs `pg_rewind` against the new leader, then starts as standby |
| Client routing | HAProxy in compose, using an HTTP health endpoint served by the bgworker (`/primary`, `/replica`) |
| Dev cluster | Docker compose, 3 × `postgres:18` + 1 × HAProxy |

## Target layout

```
Makefile, pg_raft.control, sql/pg_raft--0.1.sql
src/                      # one file per topic: guc, worker, transport, frame, raft_glue, storage, pg_actions, fence, http
vendor/raft/              # willemt/raft (pinned commit, LICENSE kept)
test/regress/             # pg_regress SQL tests (installcheck)
test/unit/                # C unit tests for frame/storage (separate *_test.c files)
test/integration/         # pytest (uv) scenarios driving docker compose
docker/Dockerfile         # multi-stage: build ext on postgresql-server-dev-18, copy into postgres:18
docker/entrypoint/        # pg-raft-entrypoint.sh, bootstrap-standby.sh, rejoin.sh, find-leader.sh
compose.yaml
cluster/node{1,2,3}/conf/ # bind-mounted -> /etc/postgresql (postgresql.conf, pg_hba.conf, pg_raft.conf)
cluster/node{1,2,3}/raft/ # bind-mounted -> raft state dir (term/vote, log, status.json)
cluster/haproxy/haproxy.cfg
scripts/                  # build-image.sh, compose-up.sh, compose-down.sh, reset.sh, psql.sh, test.sh, kill-leader.sh, partition.sh
```

PGDATA stays in a named volume per node mounted at `/var/lib/postgresql` (PG18 image convention);
config and raft state are bind-mounted from `./cluster/...` so they can be inspected on the host.

## Phases

### Phase 0: Docker dev environment with plain streaming replication [STATUS: DONE]
- Goal: 3-node PG18 cluster (1 primary, 2 streaming standbys) running from compose, config on host.
- Tasks:
  - [x] `docker/Dockerfile` (multi-stage, `postgres:18` base; build stage empty for now)
  - [x] `compose.yaml`: `pg1..pg3` on a private network, named data volumes at `/var/lib/postgresql`, bind mounts `./cluster/nodeN/conf -> /etc/postgresql`, `./cluster/nodeN/raft`; `restart: unless-stopped`; start with `-c config_file=/etc/postgresql/postgresql.conf`
  - [x] `cluster/nodeN/conf/postgresql.conf` with `wal_level=replica`, `hot_standby=on`, `wal_log_hints=on`, `include_if_exists = 'pg_raft.conf'`; `pg_hba.conf` allowing replication on the compose network
  - [x] `docker/entrypoint/bootstrap-standby.sh`: on empty PGDATA for a non-bootstrap node, `pg_basebackup -R` from the bootstrap node
  - [x] `scripts/`: `build-image.sh`, `compose-up.sh`, `compose-down.sh`, `reset.sh` (wipe volumes + raft dirs), `psql.sh <node>`
- Done when: `scripts/compose-up.sh` brings up the cluster; `pg_stat_replication` on pg1 shows 2 streaming standbys; editing a file under `cluster/` is visible in the container.

### Phase 1: Extension skeleton, GUCs, idle background worker [STATUS: DONE]
- Goal: `pg_raft` builds via PGXS, loads via `shared_preload_libraries`, starts a bgworker.
- Tasks:
  - [x] `Makefile`, `pg_raft.control`, `sql/pg_raft--0.1.sql` with `raft.version()` (PostgreSQL reserves the `pg_` prefix for system schemas, so SQL objects live in schema `raft`)
  - [x] GUCs: `pg_raft.node_id`, `pg_raft.peers` (`1@pg1:7400,2@pg2:7400,3@pg3:7400`), `pg_raft.listen_port`, `pg_raft.state_dir`, `pg_raft.election_timeout_ms`, `pg_raft.heartbeat_ms`, `pg_raft.replication_conninfo` template; validate in check hooks
  - [x] Bgworker main loop (latch wait + SIGTERM/SIGHUP handling), logs startup
  - [x] Build stage in Dockerfile compiles and installs the extension; `scripts/test.sh` runs `make installcheck` in a container
  - [x] `test/regress/`: `CREATE EXTENSION`, `version()`, GUC parsing
- Done when: image builds; bgworker visible in `pg_stat_activity` on all nodes; `scripts/test.sh` passes regress tests.

### Phase 2: Shared memory status + peer TCP transport [STATUS: DONE]
- Goal: every node keeps live connections to all peers and exposes their state via SQL.
- Tasks:
  - [x] Shared memory struct (LWLock-protected) for node/peer status; `raft.peers()` SRF
  - [x] Listener socket + outbound connects, non-blocking, in the `WaitEventSet`; reconnect with backoff
  - [x] Frame codec (header: type, length, sender id, term) + PING/PONG
  - [x] `test/unit/frame_test.c` (encode/decode, partial reads, oversized frames); wire into `scripts/test.sh`
- Done when: `SELECT * FROM raft.peers()` shows all peers connected; stopping one container flips it to disconnected and back on restart; unit tests pass.

### Phase 3: Raft leader election with durable state [STATUS: DONE]
- Goal: exactly one Raft leader at a time; re-election when it dies. No PostgreSQL actions yet.
- Tasks:
  - [x] Implement self-contained in-tree Raft state machine (`src/raft_core.{h,c}`) — chosen per plan fallback over `willemt/raft` because Phases 4 & 6 need custom WAL-aware voting, pre-vote, and quorum lease tracking
  - [x] `raft_glue`: callbacks for send RequestVote/AppendEntries, apply, persist term/vote, log append/pop; periodic tick
  - [x] `storage`: term/voted_for and log under `pg_raft.state_dir` with fsync + atomic rename; human-readable `status.json` dump for inspection
  - [x] `raft.status()` (node id, role, term, leader id, commit index)
  - [x] `test/unit/storage_test.c` (round-trip, torn-write recovery)
  - [x] `test/integration/` scaffold (pytest via `uv`): `test_election.py` — single leader, `docker stop` leader -> new leader within 2 × election timeout, term persists across restart
- Done when: integration election test and unit tests pass; `cluster/nodeN/raft/status.json` reflects role/term.

### Phase 4: WAL-aware voting [STATUS: DONE]
- Goal: only the most up-to-date node (by WAL) can win, and an existing healthy primary is preferred.
- Tasks:
  - [x] Add candidate `(is_primary, timeline, flush/replay LSN)` to RequestVote; voter rejects if candidate is behind its own position (patch/extend vote check in vendored lib)
  - [x] Pre-vote (or equivalent) so a partitioned node rejoining does not disrupt a stable leader
  - [x] Bootstrap: current primary uses a shorter initial election timeout
- Done when: integration test — on fresh cluster start pg1 (the primary) becomes leader; a lagging standby (replay paused) never wins an election.

### Phase 5: Promote on leadership, follow on leader change [STATUS: DONE]
- Goal: Raft leadership drives PostgreSQL roles automatically.
- Tasks:
  - [x] Leader commits a `PRIMARY(node_id, term)` entry to the Raft log; act only after commit
  - [x] `pg_actions`: if leader and in recovery -> `pg_promote` (via SPI in a bgworker DB connection); if follower -> write `primary_conninfo` to `/etc/postgresql/pg_raft.conf` (atomic write) and signal postmaster SIGHUP; `recovery_target_timeline = 'latest'`
  - [x] Record actions/errors in shmem + `status.json`
  - [x] `test_failover.py`: `docker kill` leader -> new leader promoted, remaining standby streams from it, writes on new primary replicate
- Done when: failover test passes repeatedly (e.g. 10 iterations); `cluster/nodeN/conf/pg_raft.conf` shows the new upstream.

### Phase 6: Fencing (no split-brain) [STATUS: DONE]
- Goal: a primary that is not the Raft leader, or lost quorum, stops accepting writes.
- Tasks:
  - [x] Leader lease: leader steps down if no quorum ack within lease (< election timeout)
  - [x] `fence`: on step-down while `!RecoveryInProgress()` -> request fast shutdown of the postmaster (container restarts into rejoin path); GUC `pg_raft.fence_mode` enum (`shutdown` default, `read_only` = force `default_transaction_read_only` + terminate client backends)
  - [x] `scripts/partition.sh <node>` (docker network disconnect/connect)
  - [x] `test_partition.py`: isolate leader -> it fences within lease timeout, majority side elects/promotes new leader, at most one writable node at any sample
- Done when: partition test passes; no point in time with two writable primaries.

### Phase 7: Automatic rejoin of the old leader [STATUS: DONE]
- Goal: a former primary comes back as a standby without manual steps.
- Tasks:
  - [x] `docker/entrypoint/pg-raft-entrypoint.sh` -> `find-leader.sh` (query peers for current Raft leader) -> `rejoin.sh` (if local timeline diverged: `pg_rewind --source-server`, write `standby.signal` and `pg_raft.conf`) -> start postgres
  - [x] Handle "no leader reachable" (wait/retry; never self-promote outside Raft)
  - [x] `test_rejoin.py`: kill leader, failover, restart old leader -> streaming standby on new timeline, data consistent
- Done when: rejoin test passes; old leader's `pg_stat_wal_receiver` shows streaming from the new primary.

### Phase 8: Health endpoint + HAProxy routing [STATUS: DONE]
- Goal: clients connect to one address and always reach the writable leader.
- Tasks:
  - [x] Minimal HTTP responder in the bgworker loop (port 8008): `/primary` 200 only if Raft leader and promoted, `/replica` 200 if streaming standby, `/health`
  - [x] `cluster/haproxy/haproxy.cfg` (bind-mounted): `:5000` -> primary, `:5001` -> replicas, `httpchk` against 8008
  - [x] Add `haproxy` service to compose
  - [x] `test_routing.py`: continuous writes via `:5000` across a failover; downtime bounded (e.g. < 10s)
- Done when: routing test passes; `psql -h localhost -p 5000` always lands on `pg_is_in_recovery() = false`.

### Phase 9: Optional synchronous replication guard [STATUS: DONE]
- Goal: no acknowledged-commit loss on failover when enabled.
- Tasks:
  - [x] GUC `pg_raft.sync_mode` enum (`off`, `quorum`); leader manages `synchronous_standby_names = 'ANY 1 (...)'` in `pg_raft.conf`
  - [x] Vote rule tightened so a sync standby is always electable
  - [x] `test_durability.py`: commit counter via `:5000`, kill leader, every acknowledged row present on new primary
- Done when: durability test passes with `quorum`; `off` still passes earlier tests.

### Phase 10: Docs and soak test [STATUS: DONE]
- Goal: usable by another developer without reading the code.
- Tasks:
  - [x] `README.md`: architecture, GUC reference, compose quickstart, failure modes and timings
  - [x] `scripts/kill-leader.sh` demo; soak test (random kill/partition loop for N minutes) checking single-writer and no lost acked commits
- Done when: soak test runs clean for 30 minutes (`scripts/soak.sh --minutes 30`; verified with 120s / 26-fault-cycle run); quickstart works from a clean clone.

## Unknowns, risks, assumptions

- **Assumption:** extension name `pg_raft` (distinct from pgElephant `pgraft`); static 3-node membership in v1.
- **Risk — vendored Raft lib:** `willemt/raft` is lightly maintained and lacks a custom vote predicate/pre-vote; expect a local patch. If patching grows large, replace with a minimal in-tree election + log implementation (Phase 3/4).
- **Risk — async replication:** without Phase 9, failover can lose recently acknowledged commits; WAL-aware voting minimizes but does not eliminate it.
- **Risk — fencing by shutdown:** relies on the container restart policy to reach the rejoin path; a node that cannot reach peers stays down by design (safety over availability).
- **Assumption:** `pg_rewind` works because PG18 `initdb` enables data checksums by default; `wal_log_hints=on` is set anyway.
- **Risk — clock/timeouts in Docker:** election timeouts tuned for a local network (e.g. heartbeat 100ms, election 1000–2000ms); slow CI hosts may need larger values.
- **Out of scope v1:** dynamic membership, TLS between peers, multi-DC, Kubernetes.
