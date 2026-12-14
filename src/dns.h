#ifndef PG_RAFT_DNS_H
#define PG_RAFT_DNS_H

#include <netinet/in.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/*
 * Synchronously resolve IPv4 literals and /etc/hosts entries without touching
 * the network. Returns true and fills *out_addr on hit.
 */
bool		pg_raft_dns_resolve_local(const char *host, struct in_addr *out_addr);

/*
 * Read the first IPv4 nameserver address from /etc/resolv.conf.
 * Returns true and fills *out_ns on success.
 */
bool		pg_raft_dns_read_nameserver(struct in_addr *out_ns);

/*
 * Build an RFC 1035 A-record DNS query packet for `host` with transaction `txid`.
 * Returns true and writes packet length into *out_len.
 */
bool		pg_raft_dns_build_query(const char *host,
									uint16_t txid,
									uint8_t *out_buf,
									size_t out_cap,
									size_t *out_len);

/*
 * Parse an RFC 1035 DNS response packet and extract the first IPv4 A record
 * matching `expected_txid`. Returns true and fills *out_addr on success.
 */
bool		pg_raft_dns_parse_response(const uint8_t *buf,
									   size_t buf_len,
									   uint16_t expected_txid,
									   struct in_addr *out_addr);

#endif /* PG_RAFT_DNS_H */
