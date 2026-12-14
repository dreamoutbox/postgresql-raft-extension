#include "frame.h"

#include <string.h>

static bool
is_valid_frame_type(uint8_t raw_type)
{
	switch ((PgRaftFrameType) raw_type)
	{
		case PG_RAFT_FRAME_PING:
		case PG_RAFT_FRAME_PONG:
		case PG_RAFT_FRAME_REQUEST_VOTE:
		case PG_RAFT_FRAME_REQUEST_VOTE_RESP:
		case PG_RAFT_FRAME_APPEND_ENTRIES:
		case PG_RAFT_FRAME_APPEND_ENTRIES_RESP:
			return true;
		default:
			return false;
	}
}

static void
write_be32(uint8_t *dst, uint32_t val)
{
	dst[0] = (uint8_t) ((val >> 24) & 0xFFu);
	dst[1] = (uint8_t) ((val >> 16) & 0xFFu);
	dst[2] = (uint8_t) ((val >> 8) & 0xFFu);
	dst[3] = (uint8_t) (val & 0xFFu);
}

static void
write_be64(uint8_t *dst, uint64_t val)
{
	write_be32(dst, (uint32_t) (val >> 32));
	write_be32(dst + 4, (uint32_t) (val & 0xFFFFFFFFu));
}

static uint32_t
read_be32(const uint8_t *src)
{
	return ((uint32_t) src[0] << 24) |
		((uint32_t) src[1] << 16) |
		((uint32_t) src[2] << 8) |
		(uint32_t) src[3];
}

static uint64_t
read_be64(const uint8_t *src)
{
	uint64_t	hi = read_be32(src);
	uint64_t	lo = read_be32(src + 4);

	return (hi << 32) | lo;
}

bool
pg_raft_frame_encode(const PgRaftFrameHeader *hdr,
					 const uint8_t *payload,
					 uint8_t *out_buf,
					 size_t out_cap,
					 size_t *out_len)
{
	size_t		total_len;

	if (hdr == NULL || out_buf == NULL || out_len == NULL)
		return false;

	if (!is_valid_frame_type((uint8_t) hdr->type))
		return false;

	if (hdr->length > PG_RAFT_FRAME_MAX_PAYLOAD)
		return false;

	if (hdr->length > 0 && payload == NULL)
		return false;

	total_len = PG_RAFT_FRAME_HEADER_SIZE + (size_t) hdr->length;
	if (out_cap < total_len)
		return false;

	out_buf[0] = PG_RAFT_FRAME_MAGIC_0;
	out_buf[1] = PG_RAFT_FRAME_MAGIC_1;
	out_buf[2] = (hdr->version == 0) ? PG_RAFT_FRAME_VERSION : hdr->version;
	out_buf[3] = (uint8_t) hdr->type;
	write_be32(out_buf + 4, hdr->length);
	write_be32(out_buf + 8, (uint32_t) hdr->sender_id);
	write_be64(out_buf + 12, hdr->term);

	if (hdr->length > 0)
		memcpy(out_buf + PG_RAFT_FRAME_HEADER_SIZE, payload, hdr->length);

	*out_len = total_len;
	return true;
}

PgRaftFrameDecodeStatus
pg_raft_frame_decode(const uint8_t *buf,
					 size_t buf_len,
					 PgRaftFrameHeader *out_hdr,
					 const uint8_t **out_payload,
					 size_t *out_consumed)
{
	uint8_t		version;
	uint8_t		raw_type;
	uint32_t	length;
	size_t		total_len;

	if (buf == NULL || out_hdr == NULL || out_consumed == NULL)
		return PG_RAFT_DECODE_INCOMPLETE;

	if (buf_len < PG_RAFT_FRAME_HEADER_SIZE)
		return PG_RAFT_DECODE_INCOMPLETE;

	if (buf[0] != PG_RAFT_FRAME_MAGIC_0 || buf[1] != PG_RAFT_FRAME_MAGIC_1)
		return PG_RAFT_DECODE_INVALID_MAGIC;

	version = buf[2];
	if (version != PG_RAFT_FRAME_VERSION)
		return PG_RAFT_DECODE_INVALID_VERSION;

	raw_type = buf[3];
	if (!is_valid_frame_type(raw_type))
		return PG_RAFT_DECODE_INVALID_TYPE;

	length = read_be32(buf + 4);
	if (length > PG_RAFT_FRAME_MAX_PAYLOAD)
		return PG_RAFT_DECODE_TOO_LARGE;

	total_len = PG_RAFT_FRAME_HEADER_SIZE + (size_t) length;
	if (buf_len < total_len)
		return PG_RAFT_DECODE_INCOMPLETE;

	out_hdr->version = version;
	out_hdr->type = (PgRaftFrameType) raw_type;
	out_hdr->length = length;
	out_hdr->sender_id = (int32_t) read_be32(buf + 8);
	out_hdr->term = read_be64(buf + 12);

	if (out_payload != NULL)
		*out_payload = (length > 0) ? (buf + PG_RAFT_FRAME_HEADER_SIZE) : NULL;

	*out_consumed = total_len;
	return PG_RAFT_DECODE_OK;
}
