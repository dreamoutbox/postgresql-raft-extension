#include <arpa/inet.h>
#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "dns.h"

int
main(void)
{
	struct in_addr addr;
	uint8_t		query[128];
	size_t		qlen = 0;

	/* IPv4 literal resolves locally. */
	assert(pg_raft_dns_resolve_local("127.0.0.1", &addr));
	assert(addr.s_addr == htonl(INADDR_LOOPBACK));

	/* Build query for "pg1" and verify wire format. */
	assert(pg_raft_dns_build_query("pg1", 0x1234, query, sizeof(query), &qlen));
	assert(qlen == 12 + 1 + 3 + 1 + 4);
	assert(query[0] == 0x12 && query[1] == 0x34);
	assert(query[12] == 3 && memcmp(query + 13, "pg1", 3) == 0 && query[16] == 0);

	/* Synthetic DNS response for "pg1" -> 172.18.0.2 using compression pointer 0xC0 0x0C. */
	uint8_t		resp[] = {
		0x12, 0x34,				/* txid */
		0x81, 0x80,				/* QR=1, NOERROR */
		0x00, 0x01,				/* QDCOUNT=1 */
		0x00, 0x01,				/* ANCOUNT=1 */
		0x00, 0x00, 0x00, 0x00,
		/* Question: pg1 A IN */
		0x03, 'p', 'g', '1', 0x00,
		0x00, 0x01, 0x00, 0x01,
		/* Answer: ptr->12, A, IN, TTL=60, RDLEN=4, 172.18.0.2 */
		0xC0, 0x0C,
		0x00, 0x01, 0x00, 0x01,
		0x00, 0x00, 0x00, 0x3C,
		0x00, 0x04,
		172, 18, 0, 2
	};

	assert(pg_raft_dns_parse_response(resp, sizeof(resp), 0x1234, &addr));
	assert(strcmp(inet_ntoa(addr), "172.18.0.2") == 0);

	/* Wrong txid rejected. */
	assert(!pg_raft_dns_parse_response(resp, sizeof(resp), 0x9999, &addr));

	/* NXDOMAIN rejected. */
	resp[3] = 0x83;
	assert(!pg_raft_dns_parse_response(resp, sizeof(resp), 0x1234, &addr));

	printf("PASS: dns_test\n");
	return 0;
}
