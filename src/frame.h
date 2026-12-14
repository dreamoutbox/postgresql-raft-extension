#ifndef PG_RAFT_FRAME_H
#define PG_RAFT_FRAME_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define PG_RAFT_FRAME_MAGIC_0 0x50u	/* 'P' */
#define PG_RAFT_FRAME_MAGIC_1 0x52u	/* 'R' */
#define PG_RAFT_FRAME_VERSION 1u
#define PG_RAFT_FRAME_HEADER_SIZE 20u
#define PG_RAFT_FRAME_MAX_PAYLOAD (1024u * 1024u)

/* Wire frame types exchanged between pg_raft peers. */
typedef enum PgRaftFrameType
{
	PG_RAFT_FRAME_PING = 1,
	PG_RAFT_FRAME_PONG = 2,
	PG_RAFT_FRAME_REQUEST_VOTE = 3,
	PG_RAFT_FRAME_REQUEST_VOTE_RESP = 4,
	PG_RAFT_FRAME_APPEND_ENTRIES = 5,
	PG_RAFT_FRAME_APPEND_ENTRIES_RESP = 6
} PgRaftFrameType;

/* Result status from pg_raft_frame_decode(). */
typedef enum PgRaftFrameDecodeStatus
{
	PG_RAFT_DECODE_OK = 0,
	PG_RAFT_DECODE_INCOMPLETE,
	PG_RAFT_DECODE_INVALID_MAGIC,
	PG_RAFT_DECODE_INVALID_VERSION,
	PG_RAFT_DECODE_INVALID_TYPE,
	PG_RAFT_DECODE_TOO_LARGE
} PgRaftFrameDecodeStatus;

/* Decoded fixed-size frame header. */
typedef struct PgRaftFrameHeader
{
	uint8_t		version;
	PgRaftFrameType type;
	uint32_t	length;
	int32_t		sender_id;
	uint64_t	term;
} PgRaftFrameHeader;

/*
 * Encode a frame header and optional payload into out_buf in big-endian order.
 *
 * Params:
 *   hdr     - frame metadata (hdr->length must match payload byte length).
 *   payload - payload bytes (may be NULL when hdr->length == 0).
 *   out_buf - destination buffer.
 *   out_cap - byte capacity of out_buf.
 *   out_len - receives total encoded frame length on success.
 *
 * Returns true on success, false if arguments are invalid or out_cap is too small.
 */
bool		pg_raft_frame_encode(const PgRaftFrameHeader *hdr,
								 const uint8_t *payload,
								 uint8_t *out_buf,
								 size_t out_cap,
								 size_t *out_len);

/*
 * Decode one frame from the front of a stream buffer.
 *
 * Params:
 *   buf          - input byte buffer.
 *   buf_len      - number of valid bytes in buf.
 *   out_hdr      - receives parsed header when status is PG_RAFT_DECODE_OK.
 *   out_payload  - receives pointer into buf for payload bytes (may be NULL).
 *   out_consumed - receives total frame bytes consumed (header + payload).
 *
 * Returns PG_RAFT_DECODE_OK when a complete valid frame is decoded,
 * PG_RAFT_DECODE_INCOMPLETE when more bytes are needed, or a protocol error.
 */
PgRaftFrameDecodeStatus pg_raft_frame_decode(const uint8_t *buf,
											 size_t buf_len,
											 PgRaftFrameHeader *out_hdr,
											 const uint8_t **out_payload,
											 size_t *out_consumed);

#endif /* PG_RAFT_FRAME_H */
