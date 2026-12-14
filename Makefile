MODULE_big = pg_raft
OBJS = \
	src/pg_raft.o \
	src/peer_config.o \
	src/guc.o \
	src/frame.o \
	src/dns.o \
	src/storage.o \
	src/wal_position.o \
	src/sync_mode.o \
	src/raft_cmd.o \
	src/raft_core.o \
	src/shmem.o \
	src/transport.o \
	src/pg_actions.o \
	src/fence.o \
	src/http_route.o \
	src/http.o \
	src/raft_glue.o \
	src/worker.o

EXTENSION = pg_raft
DATA = sql/pg_raft--0.1.sql
PGFILEDESC = "pg_raft - built-in Raft consensus for PostgreSQL"

REGRESS = init
REGRESS_OPTS = --inputdir=test/regress --outputdir=test/regress

PG_CPPFLAGS = -Isrc -Wall -Wextra

PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
