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
# 1. Build the PG18 + pg_raft image, start the 3-node cluster + HAProxy,
#    wait for PostgreSQL readiness, and run CREATE EXTENSION IF NOT EXISTS pg_raft
./scripts/build-image.sh
./scripts/compose-up.sh

# 2. Inspect cluster status and peer mesh
./scripts/psql.sh pg1 -c "SELECT * FROM raft.status();"
./scripts/psql.sh pg1 -c "SELECT * FROM raft.peers() ORDER BY node_id;"
cat cluster/node1/raft/status.json

# 3. Connect through HAProxy (:5000 always routes to the writable primary, :5001 to replicas)
PGPASSWORD=postgres psql -h 127.0.0.1 -p 5000 -U postgres -c "SELECT pg_is_in_recovery();"
PGPASSWORD=postgres psql -h 127.0.0.1 -p 5001 -U postgres -c "SELECT pg_is_in_recovery();"

# 4. Planned graceful switchover (CHECKPOINT -> WAL sync -> clean stop -> auto rejoin)
./scripts/switchover.sh

# 5. Or simulate a hard crash (SIGKILL) failover and automatic pg_rewind rejoin
./scripts/kill-leader.sh --rejoin

# 6. Tear down and wipe all volumes and Raft state
./scripts/reset.sh
```

## Using with Docker Compose

You can run a 3-node `pg_raft` cluster in any project using the published `ghcr.io/dreamoutbox/pg_raft` image — no custom `postgresql.conf` is required because the image ships with replication-ready defaults and generates `/etc/pg_raft/pg_raft_env.conf` from environment variables.

### 1. Create `compose.yaml`

```yaml
x-pg-common: &pg-common
  image: ghcr.io/dreamoutbox/pg_raft:latest
  restart: unless-stopped
  networks:
    - pg_raft_net
  healthcheck:
    test: ["CMD", "pg_isready", "-U", "postgres"]
    interval: 2s
    timeout: 2s
    retries: 30

services:
  pg1:
    <<: *pg-common
    hostname: pg1
    ports:
      - "15431:5432"
      - "18001:8008"
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: postgres
      PG_RAFT_NODE_ID: "1"
      PG_RAFT_NODE_NAME: pg1
      PG_RAFT_PEERS: "1@pg1:7400,2@pg2:7400,3@pg3:7400"
      PG_RAFT_IS_BOOTSTRAP: "true"
      PG_RAFT_BOOTSTRAP_PRIMARY: pg1
      PG_RAFT_REPL_USER: postgres
      PG_RAFT_REPL_PASSWORD: postgres
    volumes:
      - pg1_data:/var/lib/postgresql
      - pg1_raft:/var/lib/pg_raft

  pg2:
    <<: *pg-common
    hostname: pg2
    ports:
      - "15432:5432"
      - "18002:8008"
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: postgres
      PG_RAFT_NODE_ID: "2"
      PG_RAFT_NODE_NAME: pg2
      PG_RAFT_PEERS: "1@pg1:7400,2@pg2:7400,3@pg3:7400"
      PG_RAFT_IS_BOOTSTRAP: "false"
      PG_RAFT_BOOTSTRAP_PRIMARY: pg1
      PG_RAFT_REPL_USER: postgres
      PG_RAFT_REPL_PASSWORD: postgres
    volumes:
      - pg2_data:/var/lib/postgresql
      - pg2_raft:/var/lib/pg_raft

  pg3:
    <<: *pg-common
    hostname: pg3
    ports:
      - "15433:5432"
      - "18003:8008"
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: postgres
      PG_RAFT_NODE_ID: "3"
      PG_RAFT_NODE_NAME: pg3
      PG_RAFT_PEERS: "1@pg1:7400,2@pg2:7400,3@pg3:7400"
      PG_RAFT_IS_BOOTSTRAP: "false"
      PG_RAFT_BOOTSTRAP_PRIMARY: pg1
      PG_RAFT_REPL_USER: postgres
      PG_RAFT_REPL_PASSWORD: postgres
    volumes:
      - pg3_data:/var/lib/postgresql
      - pg3_raft:/var/lib/pg_raft

networks:
  pg_raft_net:
    driver: bridge

volumes:
  pg1_data:
  pg1_raft:
  pg2_data:
  pg2_raft:
  pg3_data:
  pg3_raft:
```

> **Tip:** To customize PostgreSQL parameters or inspect Raft state on the host, bind-mount `./conf:/etc/postgresql` (include `include = '/etc/pg_raft/pg_raft_env.conf'` in your custom `postgresql.conf`) and `./raft:/var/lib/pg_raft` as shown in this repository's `compose.yaml`. For automatic client routing to the current leader/replicas, add HAProxy using `cluster/haproxy/haproxy.cfg`.

### 2. Start and verify

```bash
# Start the cluster (pulls ghcr.io/dreamoutbox/pg_raft:latest if not built locally)
docker compose up -d

# Wait until healthy, then create the SQL inspection extension on the primary
docker compose exec pg1 psql -U postgres -c "CREATE EXTENSION IF NOT EXISTS pg_raft;"

# Check Raft leadership and peer mesh
docker compose exec pg1 psql -U postgres -c "SELECT * FROM raft.status();"
docker compose exec pg1 psql -U postgres -c "SELECT * FROM raft.peers() ORDER BY node_id;"

# Check HTTP health endpoints (200 on leader's /primary, 200 on standbys' /replica)
curl -i http://127.0.0.1:18001/primary
curl -i http://127.0.0.1:18002/replica
```

## Installing on a Non-Docker PostgreSQL 18 Server

To run `pg_raft` on standard (bare-metal or VM) PostgreSQL 18 servers without Docker, repeat steps 1–4 on every node (3+ odd number of nodes recommended).

### 1. Install the extension

Choose either a pre-built release archive (recommended for production servers without a compiler) or a local PGXS build.

#### Option A: Download pre-built binary from GitHub Releases

Download the release tarball and checksum file for your target tag (replace `v0.1.0` with the desired release tag):

```bash
VERSION=v0.1.0
curl -fsSLO "https://github.com/dreamoutbox/postgresql-raft-extension/releases/download/${VERSION}/pg_raft-${VERSION}-pg18-linux-amd64.tar.gz"
curl -fsSLO "https://github.com/dreamoutbox/postgresql-raft-extension/releases/download/${VERSION}/SHA256SUMS"
sha256sum -c SHA256SUMS

tar -xzf "pg_raft-${VERSION}-pg18-linux-amd64.tar.gz"
sudo install -m 0755 pg_raft/lib/pg_raft.so /usr/lib/postgresql/18/lib/pg_raft.so
sudo install -m 0644 pg_raft/extension/pg_raft.control pg_raft/extension/pg_raft--*.sql /usr/share/postgresql/18/extension/
```

If your PostgreSQL 18 installation uses different directories (non-Debian/Ubuntu distros), install into `$(pg_config --pkglibdir)` and `$(pg_config --sharedir)/extension/`.

#### Option B: Build from source (PGXS)

Install the PostgreSQL 18 development headers and build tools (Debian/Ubuntu example):

```bash
sudo apt-get update
sudo apt-get install -y build-essential postgresql-server-dev-18
```

Compile and install via PGXS (pass `PG_CONFIG=/path/to/pg_config` if multiple PostgreSQL versions are installed):

```bash
make
sudo make install
```

### 2. Create the Raft state directory

```bash
sudo mkdir -p /var/lib/pg_raft
sudo chown postgres:postgres /var/lib/pg_raft
sudo chmod 0700 /var/lib/pg_raft
```

Ensure the `postgres` user can also create and rename `pg_raft.conf` inside the directory containing `postgresql.conf` (for example `/etc/postgresql/18/main` on Debian/Ubuntu or `$PGDATA`).

### 3. Configure `postgresql.conf` and `pg_hba.conf`

Add the replication prerequisites and `pg_raft` settings to `postgresql.conf` on each node (set a unique `pg_raft.node_id` per node):

```ini
# Streaming replication and pg_rewind prerequisites
wal_level = replica
max_wal_senders = 10
max_replication_slots = 10
hot_standby = on
wal_log_hints = on
wal_keep_size = 256MB

# Dynamic settings managed at runtime by pg_raft
include_if_exists = 'pg_raft.conf'

# pg_raft extension
shared_preload_libraries = 'pg_raft'
pg_raft.node_id = 1
pg_raft.peers = '1@10.0.0.11:7400,2@10.0.0.12:7400,3@10.0.0.13:7400'
pg_raft.listen_port = 7400
pg_raft.http_port = 8008
pg_raft.state_dir = '/var/lib/pg_raft'
pg_raft.election_timeout_ms = 1500
pg_raft.heartbeat_ms = 150
pg_raft.replication_conninfo = 'host={host} port=5432 user=postgres password=<password> application_name={appname}'
```

Allow inter-node client and replication connections in `pg_hba.conf` (e.g. `host replication postgres 10.0.0.0/24 scram-sha-256` and `host all postgres 10.0.0.0/24 scram-sha-256`), and open TCP ports `5432` (PostgreSQL), `7400` (Raft), and `8008` (HTTP health checks) between nodes.

### 4. Bootstrap primary and standbys

1. Start/restart PostgreSQL on node 1 (the initial primary) and install the SQL inspection functions:
   ```bash
   sudo systemctl restart postgresql
   sudo -u postgres psql -c "CREATE EXTENSION IF NOT EXISTS pg_raft;"
   ```
2. On each standby node (nodes 2 and 3), stop PostgreSQL, replace `$PGDATA` using `pg_basebackup` from node 1, and move `primary_conninfo` out of `postgresql.auto.conf` so it never overrides `pg_raft.conf` during failover:
   ```bash
   sudo systemctl stop postgresql
   sudo -u postgres rm -rf "$PGDATA"/*
   sudo -u postgres pg_basebackup \
     -d "host=10.0.0.11 port=5432 user=postgres password=<password> application_name=pg2" \
     -D "$PGDATA" -Fp -Xs -P -R
   # Clear primary_conninfo from postgresql.auto.conf so pg_raft.conf takes precedence
   # (pg_raft writes primary_conninfo into pg_raft.conf automatically once the node joins Raft)
   sudo -u postgres sh -c 'printf "# Do not edit this file manually!\n" > "$1/postgresql.auto.conf"' _ "$PGDATA"
   sudo systemctl start postgresql
   ```
3. Verify the cluster on node 1:
   ```bash
   sudo -u postgres psql -c "SELECT * FROM raft.status();"
   sudo -u postgres psql -c "SELECT * FROM raft.peers() ORDER BY node_id;"
   ```

### 5. Rejoining a crashed or fenced former primary

Outside Docker, `pg_raft` does not automatically run `pg_rewind` before PostgreSQL starts. Do not restart a fenced or crashed former primary directly as a primary:

1. Identify the current Raft leader (`curl http://<peer>:8008/health` or `SELECT * FROM raft.status();` on a live peer).
2. Run `pg_rewind --target-pgdata="$PGDATA" --source-server="host=<leader> port=5432 user=postgres dbname=postgres"` as `postgres`.
3. Create `$PGDATA/standby.signal`, clear `primary_conninfo` in `$PGDATA/postgresql.auto.conf`, and start PostgreSQL. (See `docker/entrypoint/find-leader.sh` and `docker/entrypoint/rejoin.sh` for a complete automated wrapper you can adapt for systemd `ExecStartPre`.)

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

**GUC** stands for **Grand Unified Configuration** — PostgreSQL's built-in configuration system for server parameters set via `postgresql.conf`, `ALTER SYSTEM`, or `-c` command-line flags.

- `postmaster` context: requires a PostgreSQL restart to take effect.
- `sighup` context: can be reloaded on a running server (`SELECT pg_reload_conf();` or `SIGHUP`).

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
./scripts/soak.sh
# OR uv run --project test/integration pytest test/integration

# Randomized soak test (default 30 minutes; use --seconds N for shorter runs)
./scripts/soak.sh --minutes 30
```

## Helper Scripts

| Script | Purpose |
|---|---|
| `scripts/build-image.sh` | Build the `ghcr.io/dreamoutbox/pg_raft` Docker image |
| `scripts/package-extension.sh [ver]` | Build and package the PG18 extension tarball + `SHA256SUMS` into `dist/` |
| `scripts/compose-up.sh` | Start `pg1`, `pg2`, `pg3`, and `haproxy`, wait for PG readiness, and install `pg_raft` extension |
| `scripts/compose-down.sh` | Stop containers (keeps volumes) |
| `scripts/reset.sh` | Stop containers, wipe Docker volumes, Raft state, and generated `pg_raft.conf` |
| `scripts/psql.sh <node>` | Open `psql` inside `pg1`, `pg2`, or `pg3` |
| `scripts/cluster-info.sh` | Print cluster status, Raft state, replication lag, peer mesh, and HAProxy targets |
| `scripts/test-rw.sh` | Verify leader supports read+write and all followers are read-only |
| `scripts/partition.sh [isolate\|heal] <node>` | Disconnect or reconnect a node from the Docker cluster network |
| `scripts/switchover.sh [--no-rejoin]` | Planned graceful leader switchover (`CHECKPOINT`, WAL catch-up, clean stop, automatic rejoin) |
| `scripts/kill-leader.sh [--rejoin]` | Demo failover by killing the active leader (and optionally rejoining it) |
| `scripts/test.sh` | Run C unit tests, GUC validation, and `pg_regress` |
| `scripts/soak.sh [--minutes N \| --seconds N]` | Run the randomized kill/partition/rejoin soak test |
