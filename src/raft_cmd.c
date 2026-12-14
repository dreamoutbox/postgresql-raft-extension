#include "raft_cmd.h"

#include <string.h>

#define PG_RAFT_CMD_MAGIC 0x50524331u	/* "PRC1" */

static void
put_be32(uint8_t *dst, uint32_t v)
{
	dst[0] = (uint8_t) ((v >> 24) & 0xFFu);
	dst[1] = (uint8_t) ((v >> 16) & 0xFFu);
	dst[2] = (uint8_t) ((v >> 8) & 0xFFu);
	dst[3] = (uint8_t) (v & 0xFFu);
}

static void
put_be64(uint8_t *dst, uint64_t v)
{
	put_be32(dst, (uint32_t) (v >> 32));
	put_be32(dst + 4, (uint32_t) (v & 0xFFFFFFFFu));
}

static uint32_t
get_be32(const uint8_t *src)
{
	return ((uint32_t) src[0] << 24) |
		((uint32_t) src[1] << 16) |
		((uint32_t) src[2] << 8) |
		(uint32_t) src[3];
}

static uint64_t
get_be64(const uint8_t *src)
{
	return ((uint64_t) get_be32(src) << 32) | (uint64_t) get_be32(src + 4);
}

bool
pg_raft_cmd_encode(const PgRaftCommand *cmd,
				   uint8_t *out_buf,
				   size_t out_cap,
				   size_t *out_len)
{
	if (cmd == NULL || out_buf == NULL || out_len == NULL)
		return false;
	if (cmd->type != PG_RAFT_CMD_SET_PRIMARY)
		return false;
	if (out_cap < PG_RAFT_CMD_WIRE_SIZE)
		return false;

	put_be32(out_buf + 0, PG_RAFT_CMD_MAGIC);
	put_be32(out_buf + 4, (uint32_t) cmd->type);
	put_be32(out_buf + 8, (uint32_t) cmd->primary_node_id);
	put_be64(out_buf + 12, cmd->term);
	*out_len = PG_RAFT_CMD_WIRE_SIZE;
	return true;
}

bool
pg_raft_cmd_decode(const uint8_t *buf,
				   size_t buf_len,
				   PgRaftCommand *out_cmd)
{
	uint32_t	magic;
	uint32_t	raw_type;

	if (buf == NULL || out_cmd == NULL || buf_len < PG_RAFT_CMD_WIRE_SIZE)
		return false;

	magic = get_be32(buf + 0);
	if (magic != PG_RAFT_CMD_MAGIC)
		return false;

	raw_type = get_be32(buf + 4);
	if (raw_type != (uint32_t) PG_RAFT_CMD_SET_PRIMARY)
		return false;

	out_cmd->type = (PgRaftCmdType) raw_type;
	out_cmd->primary_node_id = (int32_t) get_be32(buf + 8);
	out_cmd->term = get_be64(buf + 12);
	return true;
}

static bool
append_str(char *dst, size_t dst_cap, size_t *pos, const char *src)
{
	size_t		len = strlen(src);

	if (*pos + len >= dst_cap)
		return false;
	memcpy(dst + *pos, src, len);
	*pos += len;
	dst[*pos] = '\0';
	return true;
}

bool
pg_raft_format_conninfo(const char *tmpl,
						const char *host,
						const char *appname,
						char *out_buf,
						size_t out_cap)
{
	size_t		pos = 0;
	const char *p = tmpl;

	if (tmpl == NULL || host == NULL || out_buf == NULL || out_cap == 0)
		return false;

	if (appname == NULL)
		appname = "pg_raft";

	out_buf[0] = '\0';

	while (*p != '\0')
	{
		if (strncmp(p, "{host}", 6) == 0)
		{
			if (!append_str(out_buf, out_cap, &pos, host))
				return false;
			p += 6;
		}
		else if (strncmp(p, "{appname}", 9) == 0)
		{
			if (!append_str(out_buf, out_cap, &pos, appname))
				return false;
			p += 9;
		}
		else
		{
			if (pos + 1 >= out_cap)
				return false;
			out_buf[pos++] = *p++;
			out_buf[pos] = '\0';
		}
	}

	return true;
}
