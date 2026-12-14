#ifndef PG_RAFT_STORAGE_H
#define PG_RAFT_STORAGE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "raft_log_entry.h"

/* Result codes returned by durable storage operations. */
typedef enum PgRaftStorageStatus
{
	PG_RAFT_STORAGE_OK = 0,
	PG_RAFT_STORAGE_IO_ERROR,
	PG_RAFT_STORAGE_CORRUPT,
	PG_RAFT_STORAGE_INVALID_ARG
} PgRaftStorageStatus;

/* Persistent Raft metadata (current term and vote in that term). */
typedef struct PgRaftMeta
{
	uint64_t	current_term;
	int32_t		voted_for;
} PgRaftMeta;

/* Human-readable status snapshot written to <state_dir>/status.json. */
typedef struct PgRaftStatusSnapshot
{
	int32_t		node_id;
	const char *role;
	uint64_t	term;
	int32_t		voted_for;
	int32_t		leader_id;
	uint64_t	commit_index;
	uint64_t	last_log_index;
	uint64_t	last_log_term;
	bool		in_recovery;
	const char *last_action;
	const char *last_error;
} PgRaftStatusSnapshot;

/*
 * Atomically persist term and voted_for to <state_dir>/meta.dat with fsync.
 */
PgRaftStorageStatus pg_raft_storage_save_meta(const char *state_dir,
											  const PgRaftMeta *meta);

/*
 * Load <state_dir>/meta.dat. If the file does not exist, initializes out_meta
 * to (term=0, voted_for=0) and returns PG_RAFT_STORAGE_OK.
 */
PgRaftStorageStatus pg_raft_storage_load_meta(const char *state_dir,
											  PgRaftMeta *out_meta);

/*
 * Atomically persist the Raft log entries to <state_dir>/log.dat with fsync.
 */
PgRaftStorageStatus pg_raft_storage_save_log(const char *state_dir,
											 const PgRaftLogEntry *entries,
											 size_t count);

/*
 * Load <state_dir>/log.dat into a newly malloc'd array (*out_entries).
 * Caller must free(*out_entries). If the file does not exist, sets
 * *out_entries = NULL, *out_count = 0, and returns PG_RAFT_STORAGE_OK.
 */
PgRaftStorageStatus pg_raft_storage_load_log(const char *state_dir,
											 PgRaftLogEntry **out_entries,
											 size_t *out_count);

/*
 * Atomically write <state_dir>/status.json for host-side inspection.
 */
PgRaftStorageStatus pg_raft_storage_write_status_json(const char *state_dir,
													  const PgRaftStatusSnapshot *snap);

#endif /* PG_RAFT_STORAGE_H */
