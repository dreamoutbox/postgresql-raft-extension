#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "frame.h"

static void
test_roundtrip_empty_payload(void)
{
	PgRaftFrameHeader in_hdr;
	PgRaftFrameHeader out_hdr;
	uint8_t		buf[64];
	size_t		encoded_len = 0;
	size_t		consumed = 0;
	const uint8_t *payload = NULL;

	in_hdr.version = PG_RAFT_FRAME_VERSION;
	in_hdr.type = PG_RAFT_FRAME_PING;
	in_hdr.length = 0;
	in_hdr.sender_id = 3;
	in_hdr.term = 0x1122334455667788ULL;

	assert(pg_raft_frame_encode(&in_hdr, NULL, buf, sizeof(buf), &encoded_len));
	assert(encoded_len == PG_RAFT_FRAME_HEADER_SIZE);

	assert(pg_raft_frame_decode(buf, encoded_len, &out_hdr, &payload, &consumed) == PG_RAFT_DECODE_OK);
	assert(consumed == PG_RAFT_FRAME_HEADER_SIZE);
	assert(payload == NULL);
	assert(out_hdr.version == PG_RAFT_FRAME_VERSION);
	assert(out_hdr.type == PG_RAFT_FRAME_PING);
	assert(out_hdr.length == 0);
	assert(out_hdr.sender_id == 3);
	assert(out_hdr.term == 0x1122334455667788ULL);
}

static void
test_roundtrip_with_payload_and_back_to_back(void)
{
	const uint8_t msg1[] = "hello-raft";
	const uint8_t msg2[] = {0x00, 0xFF, 0x10, 0x20};
	PgRaftFrameHeader h1 = {PG_RAFT_FRAME_VERSION, PG_RAFT_FRAME_REQUEST_VOTE, sizeof(msg1), 1, 42};
	PgRaftFrameHeader h2 = {PG_RAFT_FRAME_VERSION, PG_RAFT_FRAME_APPEND_ENTRIES, sizeof(msg2), 2, 99};
	PgRaftFrameHeader dec;
	uint8_t		stream[256];
	size_t		len1 = 0;
	size_t		len2 = 0;
	size_t		consumed = 0;
	const uint8_t *payload = NULL;

	assert(pg_raft_frame_encode(&h1, msg1, stream, sizeof(stream), &len1));
	assert(pg_raft_frame_encode(&h2, msg2, stream + len1, sizeof(stream) - len1, &len2));

	assert(pg_raft_frame_decode(stream, len1 + len2, &dec, &payload, &consumed) == PG_RAFT_DECODE_OK);
	assert(consumed == len1);
	assert(dec.type == PG_RAFT_FRAME_REQUEST_VOTE);
	assert(dec.sender_id == 1);
	assert(dec.term == 42);
	assert(dec.length == sizeof(msg1));
	assert(memcmp(payload, msg1, sizeof(msg1)) == 0);

	assert(pg_raft_frame_decode(stream + consumed, len2, &dec, &payload, &consumed) == PG_RAFT_DECODE_OK);
	assert(consumed == len2);
	assert(dec.type == PG_RAFT_FRAME_APPEND_ENTRIES);
	assert(dec.sender_id == 2);
	assert(dec.term == 99);
	assert(dec.length == sizeof(msg2));
	assert(memcmp(payload, msg2, sizeof(msg2)) == 0);
}

static void
test_partial_reads(void)
{
	const uint8_t msg[] = "abcdef0123456789";
	PgRaftFrameHeader hdr = {PG_RAFT_FRAME_VERSION, PG_RAFT_FRAME_PONG, sizeof(msg), 7, 5};
	PgRaftFrameHeader dec;
	uint8_t		buf[128];
	size_t		encoded_len = 0;
	size_t		consumed = 0;
	const uint8_t *payload = NULL;

	assert(pg_raft_frame_encode(&hdr, msg, buf, sizeof(buf), &encoded_len));

	for (size_t partial = 0; partial < encoded_len; partial++)
	{
		PgRaftFrameDecodeStatus st = pg_raft_frame_decode(buf, partial, &dec, &payload, &consumed);

		assert(st == PG_RAFT_DECODE_INCOMPLETE);
	}

	assert(pg_raft_frame_decode(buf, encoded_len, &dec, &payload, &consumed) == PG_RAFT_DECODE_OK);
	assert(consumed == encoded_len);
}

static void
test_error_conditions(void)
{
	PgRaftFrameHeader hdr = {PG_RAFT_FRAME_VERSION, PG_RAFT_FRAME_PING, 0, 1, 1};
	PgRaftFrameHeader dec;
	uint8_t		buf[64];
	size_t		encoded_len = 0;
	size_t		consumed = 0;

	/* Output buffer too small */
	assert(!pg_raft_frame_encode(&hdr, NULL, buf, PG_RAFT_FRAME_HEADER_SIZE - 1, &encoded_len));

	/* Oversized payload rejected on encode */
	hdr.length = PG_RAFT_FRAME_MAX_PAYLOAD + 1;
	assert(!pg_raft_frame_encode(&hdr, buf, buf, sizeof(buf), &encoded_len));
	hdr.length = 0;

	assert(pg_raft_frame_encode(&hdr, NULL, buf, sizeof(buf), &encoded_len));

	/* Bad magic */
	buf[0] = 0x00;
	assert(pg_raft_frame_decode(buf, encoded_len, &dec, NULL, &consumed) == PG_RAFT_DECODE_INVALID_MAGIC);
	buf[0] = PG_RAFT_FRAME_MAGIC_0;

	/* Bad version */
	buf[2] = 99;
	assert(pg_raft_frame_decode(buf, encoded_len, &dec, NULL, &consumed) == PG_RAFT_DECODE_INVALID_VERSION);
	buf[2] = PG_RAFT_FRAME_VERSION;

	/* Bad frame type */
	buf[3] = 0x7F;
	assert(pg_raft_frame_decode(buf, encoded_len, &dec, NULL, &consumed) == PG_RAFT_DECODE_INVALID_TYPE);
	buf[3] = PG_RAFT_FRAME_PING;

	/* Oversized length on wire */
	buf[4] = 0x01;
	buf[5] = 0x00;
	buf[6] = 0x00;
	buf[7] = 0x00;
	assert(pg_raft_frame_decode(buf, encoded_len, &dec, NULL, &consumed) == PG_RAFT_DECODE_TOO_LARGE);
}

int
main(void)
{
	test_roundtrip_empty_payload();
	test_roundtrip_with_payload_and_back_to_back();
	test_partial_reads();
	test_error_conditions();
	printf("PASS: frame_test\n");
	return 0;
}
