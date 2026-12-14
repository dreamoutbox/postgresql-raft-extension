FROM postgres:18 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        postgresql-server-dev-18 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY Makefile pg_raft.control ./
COPY sql/ ./sql/
COPY src/ ./src/
COPY test/ ./test/
COPY scripts/run-regress-in-container.sh /usr/local/bin/run-regress-in-container.sh
RUN chmod +x /usr/local/bin/run-regress-in-container.sh

RUN make && make install

FROM postgres:18 AS runtime

COPY --from=builder /usr/lib/postgresql/18/lib/pg_raft.so /usr/lib/postgresql/18/lib/pg_raft.so
COPY --from=builder /usr/share/postgresql/18/extension/pg_raft.control /usr/share/postgresql/18/extension/pg_raft.control
COPY --from=builder /usr/share/postgresql/18/extension/pg_raft--*.sql /usr/share/postgresql/18/extension/

COPY docker/entrypoint/*.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/*.sh

ENTRYPOINT ["/usr/local/bin/pg-raft-entrypoint.sh"]
CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]
