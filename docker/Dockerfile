FROM postgres:18 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        postgresql-server-dev-18 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY Makefile pg_raft.control ./
COPY sql/ ./sql/
COPY src/ ./src/

RUN make && make install

FROM postgres:18 AS runtime

COPY --from=builder /usr/lib/postgresql/18/lib/pg_raft.so /usr/lib/postgresql/18/lib/pg_raft.so
COPY --from=builder /usr/share/postgresql/18/extension/pg_raft.control /usr/share/postgresql/18/extension/pg_raft.control
COPY --from=builder /usr/share/postgresql/18/extension/pg_raft--*.sql /usr/share/postgresql/18/extension/

COPY docker/config/postgresql.conf docker/config/pg_hba.conf /usr/local/share/pg_raft/
COPY docker/entrypoint/*.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/*.sh

ENV PG_RAFT_NODE_ID=1 \
    PG_RAFT_PEERS="1@pg1:7400,2@pg2:7400,3@pg3:7400" \
    PG_RAFT_LISTEN_PORT=7400 \
    PG_RAFT_STATE_DIR="/var/lib/pg_raft" \
    PG_RAFT_ELECTION_TIMEOUT_MS=1500 \
    PG_RAFT_HEARTBEAT_MS=150 \
    PG_RAFT_REPLICATION_CONNINFO="host={host} port=5432 user=postgres password=postgres application_name={appname}"

ENTRYPOINT ["/usr/local/bin/pg-raft-entrypoint.sh"]
CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]
