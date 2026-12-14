FROM postgres:18 AS builder
# Extension PGXS build stage will be populated in Phase 1.

FROM postgres:18 AS runtime

COPY docker/entrypoint/*.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/*.sh

ENTRYPOINT ["/usr/local/bin/bootstrap-standby.sh"]
CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]
