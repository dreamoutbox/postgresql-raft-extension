#ifndef PG_RAFT_LOG_ENTRY_H
#define PG_RAFT_LOG_ENTRY_H

#include <stdint.h>

#define PG_RAFT_LOG_DATA_MAX 256u

/* Single replicated entry in the Raft log (1-based index). */
typedef struct PgRaftLogEntry
{
	uint64_t	index;
	uint64_t	term;
	uint32_t	data_len;
	uint8_t		data[PG_RAFT_LOG_DATA_MAX];
} PgRaftLogEntry;

#endif /* PG_RAFT_LOG_ENTRY_H */
