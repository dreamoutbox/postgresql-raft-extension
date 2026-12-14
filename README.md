# pg_raft — Self-Contained Raft Leader Election & Failover for PostgreSQL 18

`pg_raft` is a C (PGXS) PostgreSQL 18 extension that embeds Raft consensus directly inside a PostgreSQL background worker. Nodes elect a primary, promote standbys, fence partitioned primaries, and expose HTTP health endpoints for HAProxy without requiring an external etcd or Consul cluster.

## Architecture

```
                       +---------------------------+
  Write clients :5000  |          HAProxy          |  Read clients :5001
  -------------------->+   GET /primary   :8008    +<--------------------
                       |   GET /replica   :8008    |
                       +-----+-------+-------+-----+
                             |       |       |
              +--------------+       |       +--------------+
              v                      v                      v
     +------------------+   +------------------+   +------------------+
     |   pg1 (node 1)   |   |   pg2 (node 2)   |   |   pg3 (node 3)   |
     | Postgres 18      |   | Postgres 18      |   | Postgres 18      |
     | pg_raft worker   |<=>| pg_raft worker   |<=>| pg_raft worker   |
     |  - Raft TCP 7400 |   |  - Raft TCP 7400 |   |  - Raft TCP 7400 |
     |  - HTTP     8008 |   |  - HTTP     8008 |   |  - HTTP     8008 |
     +------------------+   +------------------+   +------------------+
       ./cluster/node1/       ./cluster/node2/       ./cluster/node3/
         conf/  raft/           conf/  raft/           conf/  raft/
```

### How it works

1. **In-process background worker**: Loaded via `shared_preload_libraries = 'pg_raft'`, one worker per node runs a single-threaded PostgreSQL `WaitEventSet` event loop handling peer TCP sockets (`7400`), non-blocking IPv4 DNS, HTTP health checks (`8008`), and Raft timers.
2. **WAL-aware Raft elections + Pre-Vote**: Candidates attach `(is_primary, timeline, LSN)` to `RequestVote` and `PreVote` RPCs. Voters reject candidates behind their WAL position (replay LSN in `off` mode; max of flush and replay LSN in `quorum` mode). Pre-Vote prevents partitioned followers from inflating terms or disrupting a stable leader.
3. **Commit-gated role changes**: On election, the Raft leader proposes `PRIMARY(node_id, term)` to the Raft log. Nodes act only after quorum commit:
   - The leader runs `SELECT pg_promote(false)` via SPI if in recovery and manages `synchronous_standby_names` in `/etc/postgresql/pg_raft.conf`.
   - Followers atomically write `primary_conninfo` and `recovery_target_timeline = 'latest'` to `/etc/postgresql/pg_raft.conf` and send `SIGHUP` to the postmaster.
4. **Leader lease fencing**: If a leader fails to receive quorum `AppendEntries` acknowledgements within `lease_ms` (`2/3 * election_timeout_ms`, strictly less than `election_timeout_ms`), it steps down and fences itself before the majority partition can elect a new leader (`shutdown` writes `default_transaction_read_only = on` and sends `SIGINT` fast shutdown; `read_only` sets `default_transaction_read_only = on` and terminates client backends).
5. **Automatic old-leader rejoin**: When a killed or fenced former primary restarts, `pg-raft-entrypoint.sh` refuses to self-promote. It discovers the active Raft leader via `find-leader.sh`, runs crash recovery (preserving WAL) + `pg_rewind` via `rejoin.sh`, writes `standby.signal` and `pg_raft.conf`, and starts PostgreSQL as a streaming standby on the latest timeline.
6. **Host-inspectable state**: Each node bind-mounts `./cluster/nodeN/conf -> /etc/postgresql` and `./cluster/nodeN/raft -> /var/lib/pg_raft` (containing durable CRC32-protected `meta.dat`, `log.dat`, and human-readable `status.json`). PostgreSQL data volumes stay in named Docker volumes mounted at `/var/lib/postgresql`.

## Quickstart

Prerequisites: Docker (with Compose v2) and `uv` (for integration/soak tests).

```bash
# 1. Build the PG18 + pg_raft image and start the 3-node cluster + HAProxy
./scripts/build-image.sh
./scripts/compose-up.sh

# 2. Create the SQL inspection functions on the primary (replicates to standbys)
./scripts/psql.sh pg1 -c "CREATE EXTENSION IF NOT EXISTS pg_raft;"

# 3. Inspect cluster status and peer mesh
./scripts/psql.sh pg1 -c "SELECT * FROM raft.status();"
./scripts/psql.sh pg1 -c "SELECT * FROM raft.peers() ORDER BY node_id;"
cat cluster/node1/raft/status.json

# 4. Connect through HAProxy (:5000 always routes to the writable primary, :5001 to replicas)
PGPASSWORD=postgres psql -h 127.0.0.1 -p 5000 -U postgres -c "SELECT pg_is_in_recovery();"
PGPASSWORD=postgres psql -h 127.0.0.1 -p 5001 -U postgres -c "SELECT pg_is_in_recovery();"

# 5. Trigger a live failover and watch automatic pg_rewind rejoin
./scripts/kill-leader.sh --rejoin

# 6. Tear down and wipe all volumes and Raft state
./scripts/reset.sh
```

## SQL API

PostgreSQL reserves the `pg_` prefix for system schemas, so SQL functions live in the `raft` schema:

| Function | Returns | Description |
|---|---|---|
| `raft.version()` | `text` | Extension version string |
| `raft.peers()` | `TABLE(node_id, host, port, is_self, connected, last_seen)` | Live peer mesh connectivity from shared memory |
| `raft.status()` | `(node_id, role, term, voted_for, leader_id, commit_index, last_log_index, last_log_term, last_action, last_error)` | Local Raft consensus state and last PostgreSQL action |

## HTTP Health Endpoints

Served directly by the `pg_raft` background worker on `pg_raft.http_port` (default `8008`, mapped to host ports `18001`–`18003`):

- `GET /primary` — `200 OK` only when this node is the Raft leader, holds a valid quorum lease, has committed its `PRIMARY` entry, is promoted (`!RecoveryInProgress()`), and is not fenced; otherwise `503`.
- `GET /replica` — `200 OK` only when in recovery and actively streaming WAL (`WalRcvStreaming()`); otherwise `503`.
- `GET /health` — `200 OK` with JSON status snapshot.

## GUC Reference

| Parameter | Context | Default | Description |
|---|---|---|---|
| `pg_raft.node_id` | `postmaster` | `0` | Unique node ID (`1..1024`; `0` disables the worker) |
| `pg_raft.peers` | `postmaster` | `""` | Comma-separated static peer list (`1@pg1:7400,2@pg2:7400,3@pg3:7400`) |
| `pg_raft.listen_port` | `postmaster` | `7400` | Inter-node Raft TCP port |
| `pg_raft.http_port` | `postmaster` | `8008` | HTTP health-check port (`0` disables) |
| `pg_raft.state_dir` | `postmaster` | `"/var/lib/pg_raft"` | Persistent state directory (`meta.dat`, `log.dat`, `status.json`) |
| `pg_raft.election_timeout_ms` | `sighup` | `1500` | Base Raft election timeout in ms (`100..60000`) |
| `pg_raft.heartbeat_ms` | `sighup` | `150` | Leader heartbeat interval in ms (`20..10000`) |
| `pg_raft.replication_conninfo` | `sighup` | `"host={host} port=5432 user=postgres password=postgres application_name={appname}"` | Template written to `pg_raft.conf` for standbys |
| `pg_raft.fence_mode` | `sighup` | `shutdown` | Primary fencing action: `shutdown` (fast `SIGINT` + read-only guard) or `read_only` (`default_transaction_read_only = on` + terminate client backends) |
| `pg_raft.sync_mode` | `sighup` | `off` | Synchronous replication durability: `off` (async) or `quorum` (`synchronous_standby_names = 'ANY 1 (...)'` + flush-LSN voting) |

## Docker Image Environment Variables

The `ghcr.io/dreamoutbox/pg_raft` image generates `/etc/pg_raft/pg_raft_env.conf` on container startup and uses the following environment variables.

### Raft Configuration (`pg_raft_env.conf`)

| Environment Variable | Default | Maps To | Description |
|---|---|---|---|
| `PG_RAFT_NODE_ID` | `1` | `pg_raft.node_id` | Unique numeric Raft node ID for this container (`1..1024`; must match its entry in `PG_RAFT_PEERS`). |
| `PG_RAFT_PEERS` | `1@pg1:7400,2@pg2:7400,3@pg3:7400` | `pg_raft.peers` | Comma-separated static peer list (`<id>@<host>:<port>`) shared by every node in the cluster. |
| `PG_RAFT_LISTEN_PORT` | `7400` | `pg_raft.listen_port` | TCP port the `pg_raft` worker binds for inter-node Raft RPCs. |
| `PG_RAFT_STATE_DIR` | `/var/lib/pg_raft` | `pg_raft.state_dir` | Persistent directory storing Raft term/vote (`meta.dat`), log (`log.dat`), and `status.json`. |
| `PG_RAFT_ELECTION_TIMEOUT_MS` | `1500` | `pg_raft.election_timeout_ms` | Base Raft election timeout in milliseconds (`100..60000`); leader lease is `2/3` of this value. |
| `PG_RAFT_HEARTBEAT_MS` | `150` | `pg_raft.heartbeat_ms` | Leader heartbeat interval in milliseconds (`20..10000`). |
| `PG_RAFT_REPLICATION_CONNINFO` | `host={host} port=5432 user=postgres password=postgres application_name={appname}` | `pg_raft.replication_conninfo` | Template written to `primary_conninfo` on standbys (`{host}` and `{appname}` are substituted automatically). |

### Bootstrap & Rejoin Entrypoint

| Environment Variable | Default | Description |
|---|---|---|
| `PG_RAFT_IS_BOOTSTRAP` | `true` | First-boot cluster init mode when `PGDATA` is empty: `true` runs `initdb` as the initial primary; `false` clones `PG_RAFT_BOOTSTRAP_PRIMARY` via `pg_basebackup` as a standby. Ignored once `PGDATA` is initialized. |
| `PG_RAFT_BOOTSTRAP_PRIMARY` | `""` | Hostname of the initial primary that non-bootstrap nodes (`PG_RAFT_IS_BOOTSTRAP=false`) clone from on first boot. |
| `PG_RAFT_NODE_NAME` | container `hostname` | Node hostname used as `application_name` during standby bootstrap/rejoin and to skip self when probing peers in `find-leader.sh`. |
| `PG_RAFT_REPL_USER` | `postgres` | PostgreSQL user used by `bootstrap-standby.sh`, `find-leader.sh`, and `rejoin.sh` (`pg_basebackup` / `pg_rewind` / `psql`). |
| `PG_RAFT_REPL_PASSWORD` | `postgres` | Password for `PG_RAFT_REPL_USER` during bootstrap, leader discovery, and `pg_rewind`. |
| `PG_RAFT_CONF_FILE` | `/etc/postgresql/postgresql.conf` | Fallback config file path parsed by `find-leader.sh` if `PG_RAFT_PEERS` and `/etc/pg_raft/pg_raft_env.conf` are unavailable. |

## Failure Modes & Timings

With default settings (`heartbeat_ms = 150`, `election_timeout_ms = 1500`):

- **Leader lease (`~1000 ms`)**: `2/3 * election_timeout_ms`, strictly below the minimum follower election timeout (`1500 ms`). An isolated leader steps down and fences itself at least `~500 ms` before the majority side can elect a successor.
- **Failover time (`~2–4 s`)**: Randomized election timeout (`1.5–3.0 s`) + `PRIMARY` Raft commit + `pg_promote(false)` (`~100–300 ms`) + HAProxy health check (`inter 500ms, rise 1`).
- **Leader hard crash (`SIGKILL`)**: Surviving majority elects the most up-to-date standby; when the killed leader restarts, `rejoin.sh` runs crash recovery with `wal_keep_size=256MB`, executes `pg_rewind`, and brings it back as a streaming standby.
- **No quorum (2 of 3 nodes down)**: By design (safety over availability), no new leader can be elected, any former primary fences itself, and restarting a former primary waits in `pg-raft-entrypoint.sh` until a Raft leader is reachable.
- **Data durability**:
  - `pg_raft.sync_mode = 'off'`: WAL-aware voting selects the most caught-up standby, minimizing but not eliminating recent async commit loss.
  - `pg_raft.sync_mode = 'quorum'`: Primary enforces `synchronous_standby_names = 'ANY 1 (...)'` and voting compares `max(flush_lsn, replay_lsn)`, guaranteeing zero acknowledged-commit loss on single-node failure.

## Testing

```bash
# C unit tests (8 suites) + GUC validation + pg_regress (inside Docker)
./scripts/test.sh

# Full integration test suite (election, WAL voting, failover, partition, rejoin, routing, durability)
uv run --project test/integration pytest test/integration

# Randomized soak test (default 30 minutes; use --seconds N for shorter runs)
./scripts/soak.sh --minutes 30
```

## Helper Scripts

| Script | Purpose |
|---|---|
| `scripts/build-image.sh` | Build the `ghcr.io/dreamoutbox/pg_raft` Docker image |
| `scripts/compose-up.sh` | Start `pg1`, `pg2`, `pg3`, and `haproxy` via Docker Compose |
| `scripts/compose-down.sh` | Stop containers (keeps volumes) |
| `scripts/reset.sh` | Stop containers, wipe Docker volumes, Raft state, and generated `pg_raft.conf` |
| `scripts/psql.sh <node>` | Open `psql` inside `pg1`, `pg2`, or `pg3` |
| `scripts/cluster-info.sh` | Print cluster status, Raft state, replication lag, peer mesh, and HAProxy targets |
| `scripts/test-rw.sh` | Verify leader supports read+write and all followers are read-only |
| `scripts/partition.sh [isolate\|heal] <node>` | Disconnect or reconnect a node from the Docker cluster network |
| `scripts/kill-leader.sh [--rejoin]` | Demo failover by killing the active leader (and optionally rejoining it) |
| `scripts/test.sh` | Run C unit tests, GUC validation, and `pg_regress` |
| `scripts/soak.sh [--minutes N \| --seconds N]` | Run the randomized kill/partition/rejoin soak test |
