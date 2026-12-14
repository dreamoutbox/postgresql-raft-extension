#include "dns.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <stdio.h>
#include <string.h>

#define DNS_HEADER_SIZE 12u
#define DNS_TYPE_A 1u
#define DNS_CLASS_IN 1u

static uint16_t
read_be16(const uint8_t *p)
{
	return (uint16_t) (((uint16_t) p[0] << 8) | p[1]);
}

static void
write_be16(uint8_t *p, uint16_t v)
{
	p[0] = (uint8_t) ((v >> 8) & 0xFFu);
	p[1] = (uint8_t) (v & 0xFFu);
}

bool
pg_raft_dns_resolve_local(const char *host, struct in_addr *out_addr)
{
	FILE	   *fp;
	char		line[512];

	if (host == NULL || host[0] == '\0' || out_addr == NULL)
		return false;

	if (inet_pton(AF_INET, host, out_addr) == 1)
		return true;

	fp = fopen("/etc/hosts", "r");
	if (fp == NULL)
		return false;

	while (fgets(line, sizeof(line), fp) != NULL)
	{
		char	   *hash = strchr(line, '#');
		char	   *saveptr = NULL;
		char	   *ip_tok;
		char	   *name_tok;
		struct in_addr candidate;

		if (hash != NULL)
			*hash = '\0';

		ip_tok = strtok_r(line, " \t\r\n", &saveptr);
		if (ip_tok == NULL)
			continue;

		if (inet_pton(AF_INET, ip_tok, &candidate) != 1)
			continue;

		while ((name_tok = strtok_r(NULL, " \t\r\n", &saveptr)) != NULL)
		{
			if (strcasecmp(name_tok, host) == 0)
			{
				*out_addr = candidate;
				fclose(fp);
				return true;
			}
		}
	}

	fclose(fp);
	return false;
}

bool
pg_raft_dns_read_nameserver(struct in_addr *out_ns)
{
	FILE	   *fp;
	char		line[256];

	if (out_ns == NULL)
		return false;

	fp = fopen("/etc/resolv.conf", "r");
	if (fp == NULL)
		return false;

	while (fgets(line, sizeof(line), fp) != NULL)
	{
		char	   *saveptr = NULL;
		char	   *kw = strtok_r(line, " \t\r\n", &saveptr);
		char	   *ip;

		if (kw == NULL || strcmp(kw, "nameserver") != 0)
			continue;

		ip = strtok_r(NULL, " \t\r\n", &saveptr);
		if (ip != NULL && inet_pton(AF_INET, ip, out_ns) == 1)
		{
			fclose(fp);
			return true;
		}
	}

	fclose(fp);
	return false;
}

bool
pg_raft_dns_build_query(const char *host,
						uint16_t txid,
						uint8_t *out_buf,
						size_t out_cap,
						size_t *out_len)
{
	size_t		off = DNS_HEADER_SIZE;
	const char *p = host;

	if (host == NULL || host[0] == '\0' || out_buf == NULL || out_len == NULL)
		return false;
	if (out_cap < DNS_HEADER_SIZE + 6)
		return false;

	memset(out_buf, 0, DNS_HEADER_SIZE);
	write_be16(out_buf + 0, txid);
	write_be16(out_buf + 2, 0x0100u);	/* standard query, recursion desired */
	write_be16(out_buf + 4, 1u);	/* QDCOUNT = 1 */

	while (*p != '\0')
	{
		const char *dot = strchr(p, '.');
		size_t		label_len = (dot != NULL) ? (size_t) (dot - p) : strlen(p);

		if (label_len == 0 || label_len > 63u)
			return false;
		if (off + 1 + label_len + 5 > out_cap)
			return false;

		out_buf[off++] = (uint8_t) label_len;
		memcpy(out_buf + off, p, label_len);
		off += label_len;

		if (dot == NULL)
			break;
		p = dot + 1;
	}

	if (off + 5 > out_cap)
		return false;

	out_buf[off++] = 0u;		/* root label */
	write_be16(out_buf + off, DNS_TYPE_A);
	off += 2;
	write_be16(out_buf + off, DNS_CLASS_IN);
	off += 2;

	*out_len = off;
	return true;
}

static bool
skip_dns_name(const uint8_t *buf, size_t buf_len, size_t *off)
{
	size_t		pos = *off;
	int			hops = 0;

	while (pos < buf_len && hops < 128)
	{
		uint8_t		len = buf[pos];

		if (len == 0)
		{
			*off = pos + 1;
			return true;
		}
		if ((len & 0xC0u) == 0xC0u)
		{
			if (pos + 2 > buf_len)
				return false;
			*off = pos + 2;
			return true;
		}
		pos += 1 + (size_t) len;
		hops++;
	}

	return false;
}

bool
pg_raft_dns_parse_response(const uint8_t *buf,
						   size_t buf_len,
						   uint16_t expected_txid,
						   struct in_addr *out_addr)
{
	uint16_t	txid;
	uint16_t	flags;
	uint16_t	qdcount;
	uint16_t	ancount;
	size_t		off = DNS_HEADER_SIZE;

	if (buf == NULL || out_addr == NULL || buf_len < DNS_HEADER_SIZE)
		return false;

	txid = read_be16(buf + 0);
	flags = read_be16(buf + 2);
	qdcount = read_be16(buf + 4);
	ancount = read_be16(buf + 6);

	if (txid != expected_txid)
		return false;
	if ((flags & 0x8000u) == 0)
		return false;			/* not a response */
	if ((flags & 0x000Fu) != 0)
		return false;			/* DNS error (e.g. NXDOMAIN) */

	for (uint16_t i = 0; i < qdcount; i++)
	{
		if (!skip_dns_name(buf, buf_len, &off) || off + 4 > buf_len)
			return false;
		off += 4;
	}

	for (uint16_t i = 0; i < ancount; i++)
	{
		uint16_t	rtype;
		uint16_t	rclass;
		uint16_t	rdlen;

		if (!skip_dns_name(buf, buf_len, &off) || off + 10 > buf_len)
			return false;

		rtype = read_be16(buf + off);
		rclass = read_be16(buf + off + 2);
		rdlen = read_be16(buf + off + 8);
		off += 10;

		if (off + rdlen > buf_len)
			return false;

		if (rtype == DNS_TYPE_A && rclass == DNS_CLASS_IN && rdlen == 4)
		{
			memcpy(&out_addr->s_addr, buf + off, 4);
			return true;
		}
		off += rdlen;
	}

	return false;
}
