#ifndef PG_RAFT_CMD_H
#define PG_RAFT_CMD_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define PG_RAFT_CMD_WIRE_SIZE 20u

/* Replicated Raft state-machine command types. */
typedef enum PgRaftCmdType
{
	PG_RAFT_CMD_SET_PRIMARY = 1
} PgRaftCmdType;

/* Decoded Raft log command payload. */
typedef struct PgRaftCommand
{
	PgRaftCmdType type;
	int32_t		primary_node_id;
	uint64_t	term;
} PgRaftCommand;

/*
 * Encode a PgRaftCommand into big-endian wire bytes (PG_RAFT_CMD_WIRE_SIZE).
 */
bool		pg_raft_cmd_encode(const PgRaftCommand *cmd,
							   uint8_t *out_buf,
							   size_t out_cap,
							   size_t *out_len);

/*
 * Decode a PgRaftCommand from wire bytes.
 */
bool		pg_raft_cmd_decode(const uint8_t *buf,
							   size_t buf_len,
							   PgRaftCommand *out_cmd);

/*
 * Expand a replication_conninfo template by replacing "{host}" and "{appname}"
 * placeholders safely (without printf format-string interpretation).
 */
bool		pg_raft_format_conninfo(const char *tmpl,
									const char *host,
									const char *appname,
									char *out_buf,
									size_t out_cap);

#endif /* PG_RAFT_CMD_H */
