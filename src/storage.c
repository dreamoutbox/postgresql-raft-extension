#include "storage.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define PG_RAFT_META_MAGIC 0x50524D31u	/* "PRM1" */
#define PG_RAFT_LOG_MAGIC  0x50524C31u	/* "PRL1" */
#define PG_RAFT_STORAGE_VERSION 1u
#define PG_RAFT_PATH_MAX 512

typedef struct MetaDiskRecord
{
	uint32_t	magic;
	uint32_t	version;
	uint64_t	current_term;
	int32_t		voted_for;
	uint32_t	crc32;
} MetaDiskRecord;

typedef struct LogDiskHeader
{
	uint32_t	magic;
	uint32_t	version;
	uint32_t	count;
	uint32_t	crc32;
} LogDiskHeader;

/* Standard IEEE 802.3 CRC32 (polynomial 0xEDB88320). */
static uint32_t
crc32_update(uint32_t crc, const uint8_t *data, size_t len)
{
	crc = ~crc;
	for (size_t i = 0; i < len; i++)
	{
		crc ^= data[i];
		for (int bit = 0; bit < 8; bit++)
		{
			if (crc & 1u)
				crc = (crc >> 1) ^ 0xEDB88320u;
			else
				crc >>= 1;
		}
	}
	return ~crc;
}

static bool
write_all(int fd, const uint8_t *buf, size_t len)
{
	size_t		written = 0;

	while (written < len)
	{
		ssize_t		n = write(fd, buf + written, len - written);

		if (n < 0)
		{
			if (errno == EINTR)
				continue;
			return false;
		}
		written += (size_t) n;
	}
	return true;
}

static bool
read_all(int fd, uint8_t *buf, size_t len)
{
	size_t		got = 0;

	while (got < len)
	{
		ssize_t		n = read(fd, buf + got, len - got);

		if (n < 0)
		{
			if (errno == EINTR)
				continue;
			return false;
		}
		if (n == 0)
			return false;
		got += (size_t) n;
	}
	return true;
}

static bool
fsync_dir(const char *dir_path)
{
	int			dfd = open(dir_path, O_RDONLY | O_DIRECTORY);

	if (dfd < 0)
		return false;

	(void) fsync(dfd);
	close(dfd);
	return true;
}

/* Write bytes to <dir>/<filename>.tmp, fsync, chmod 0644, rename, fsync dir. */
static PgRaftStorageStatus
atomic_write_file(const char *state_dir,
				  const char *filename,
				  const uint8_t *buf,
				  size_t len,
				  bool durable_fsync)
{
	char		tmp_path[PG_RAFT_PATH_MAX];
	char		final_path[PG_RAFT_PATH_MAX];
	int			fd;

	if (snprintf(tmp_path, sizeof(tmp_path), "%s/%s.tmp", state_dir, filename) >= (int) sizeof(tmp_path) ||
		snprintf(final_path, sizeof(final_path), "%s/%s", state_dir, filename) >= (int) sizeof(final_path))
		return PG_RAFT_STORAGE_INVALID_ARG;

	fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
	if (fd < 0)
		return PG_RAFT_STORAGE_IO_ERROR;

	if (!write_all(fd, buf, len))
	{
		close(fd);
		unlink(tmp_path);
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	if (durable_fsync && fsync(fd) < 0)
	{
		close(fd);
		unlink(tmp_path);
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	if (close(fd) < 0)
	{
		unlink(tmp_path);
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	(void) chmod(tmp_path, 0644);

	if (rename(tmp_path, final_path) < 0)
	{
		unlink(tmp_path);
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	if (durable_fsync)
		(void) fsync_dir(state_dir);

	return PG_RAFT_STORAGE_OK;
}

PgRaftStorageStatus
pg_raft_storage_save_meta(const char *state_dir, const PgRaftMeta *meta)
{
	MetaDiskRecord rec;

	if (state_dir == NULL || meta == NULL)
		return PG_RAFT_STORAGE_INVALID_ARG;

	memset(&rec, 0, sizeof(rec));
	rec.magic = PG_RAFT_META_MAGIC;
	rec.version = PG_RAFT_STORAGE_VERSION;
	rec.current_term = meta->current_term;
	rec.voted_for = meta->voted_for;
	rec.crc32 = crc32_update(0, (const uint8_t *) &rec, offsetof(MetaDiskRecord, crc32));

	return atomic_write_file(state_dir, "meta.dat",
							 (const uint8_t *) &rec, sizeof(rec), true);
}

PgRaftStorageStatus
pg_raft_storage_load_meta(const char *state_dir, PgRaftMeta *out_meta)
{
	char		path[PG_RAFT_PATH_MAX];
	MetaDiskRecord rec;
	int			fd;
	uint32_t	expected_crc;

	if (state_dir == NULL || out_meta == NULL)
		return PG_RAFT_STORAGE_INVALID_ARG;

	if (snprintf(path, sizeof(path), "%s/meta.dat", state_dir) >= (int) sizeof(path))
		return PG_RAFT_STORAGE_INVALID_ARG;

	fd = open(path, O_RDONLY);
	if (fd < 0)
	{
		if (errno == ENOENT)
		{
			out_meta->current_term = 0;
			out_meta->voted_for = 0;
			return PG_RAFT_STORAGE_OK;
		}
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	if (!read_all(fd, (uint8_t *) &rec, sizeof(rec)))
	{
		close(fd);
		return PG_RAFT_STORAGE_CORRUPT;
	}
	close(fd);

	if (rec.magic != PG_RAFT_META_MAGIC || rec.version != PG_RAFT_STORAGE_VERSION)
		return PG_RAFT_STORAGE_CORRUPT;

	expected_crc = crc32_update(0, (const uint8_t *) &rec, offsetof(MetaDiskRecord, crc32));
	if (rec.crc32 != expected_crc)
		return PG_RAFT_STORAGE_CORRUPT;

	out_meta->current_term = rec.current_term;
	out_meta->voted_for = rec.voted_for;
	return PG_RAFT_STORAGE_OK;
}

PgRaftStorageStatus
pg_raft_storage_save_log(const char *state_dir,
						 const PgRaftLogEntry *entries,
						 size_t count)
{
	LogDiskHeader hdr;
	size_t		payload_bytes;
	size_t		total_bytes;
	uint8_t    *buf;
	uint8_t    *p;
	PgRaftStorageStatus st;

	if (state_dir == NULL || (count > 0 && entries == NULL))
		return PG_RAFT_STORAGE_INVALID_ARG;

	payload_bytes = 0;
	for (size_t i = 0; i < count; i++)
	{
		if (entries[i].data_len > PG_RAFT_LOG_DATA_MAX)
			return PG_RAFT_STORAGE_INVALID_ARG;
		payload_bytes += sizeof(uint64_t) * 2 + sizeof(uint32_t) + entries[i].data_len;
	}

	total_bytes = sizeof(LogDiskHeader) + payload_bytes;
	buf = malloc(total_bytes);
	if (buf == NULL)
		return PG_RAFT_STORAGE_IO_ERROR;

	p = buf + sizeof(LogDiskHeader);
	for (size_t i = 0; i < count; i++)
	{
		memcpy(p, &entries[i].index, sizeof(uint64_t));
		p += sizeof(uint64_t);
		memcpy(p, &entries[i].term, sizeof(uint64_t));
		p += sizeof(uint64_t);
		memcpy(p, &entries[i].data_len, sizeof(uint32_t));
		p += sizeof(uint32_t);
		if (entries[i].data_len > 0)
		{
			memcpy(p, entries[i].data, entries[i].data_len);
			p += entries[i].data_len;
		}
	}

	hdr.magic = PG_RAFT_LOG_MAGIC;
	hdr.version = PG_RAFT_STORAGE_VERSION;
	hdr.count = (uint32_t) count;
	hdr.crc32 = crc32_update(0, buf + sizeof(LogDiskHeader), payload_bytes);
	memcpy(buf, &hdr, sizeof(hdr));

	st = atomic_write_file(state_dir, "log.dat", buf, total_bytes, true);
	free(buf);
	return st;
}

PgRaftStorageStatus
pg_raft_storage_load_log(const char *state_dir,
						 PgRaftLogEntry **out_entries,
						 size_t *out_count)
{
	char		path[PG_RAFT_PATH_MAX];
	struct stat sb;
	int			fd;
	uint8_t    *buf;
	LogDiskHeader hdr;
	size_t		payload_bytes;
	PgRaftLogEntry *entries = NULL;
	const uint8_t *p;
	const uint8_t *end;

	if (state_dir == NULL || out_entries == NULL || out_count == NULL)
		return PG_RAFT_STORAGE_INVALID_ARG;

	*out_entries = NULL;
	*out_count = 0;

	if (snprintf(path, sizeof(path), "%s/log.dat", state_dir) >= (int) sizeof(path))
		return PG_RAFT_STORAGE_INVALID_ARG;

	fd = open(path, O_RDONLY);
	if (fd < 0)
	{
		if (errno == ENOENT)
			return PG_RAFT_STORAGE_OK;
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	if (fstat(fd, &sb) < 0 || sb.st_size < (off_t) sizeof(LogDiskHeader))
	{
		close(fd);
		return PG_RAFT_STORAGE_CORRUPT;
	}

	buf = malloc((size_t) sb.st_size);
	if (buf == NULL)
	{
		close(fd);
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	if (!read_all(fd, buf, (size_t) sb.st_size))
	{
		free(buf);
		close(fd);
		return PG_RAFT_STORAGE_CORRUPT;
	}
	close(fd);

	memcpy(&hdr, buf, sizeof(hdr));
	if (hdr.magic != PG_RAFT_LOG_MAGIC || hdr.version != PG_RAFT_STORAGE_VERSION)
	{
		free(buf);
		return PG_RAFT_STORAGE_CORRUPT;
	}

	payload_bytes = (size_t) sb.st_size - sizeof(LogDiskHeader);
	if (crc32_update(0, buf + sizeof(LogDiskHeader), payload_bytes) != hdr.crc32)
	{
		free(buf);
		return PG_RAFT_STORAGE_CORRUPT;
	}

	if (hdr.count == 0)
	{
		free(buf);
		return PG_RAFT_STORAGE_OK;
	}

	entries = calloc(hdr.count, sizeof(PgRaftLogEntry));
	if (entries == NULL)
	{
		free(buf);
		return PG_RAFT_STORAGE_IO_ERROR;
	}

	p = buf + sizeof(LogDiskHeader);
	end = buf + (size_t) sb.st_size;

	for (uint32_t i = 0; i < hdr.count; i++)
	{
		if ((size_t) (end - p) < sizeof(uint64_t) * 2 + sizeof(uint32_t))
		{
			free(entries);
			free(buf);
			return PG_RAFT_STORAGE_CORRUPT;
		}
		memcpy(&entries[i].index, p, sizeof(uint64_t));
		p += sizeof(uint64_t);
		memcpy(&entries[i].term, p, sizeof(uint64_t));
		p += sizeof(uint64_t);
		memcpy(&entries[i].data_len, p, sizeof(uint32_t));
		p += sizeof(uint32_t);

		if (entries[i].data_len > PG_RAFT_LOG_DATA_MAX ||
			(size_t) (end - p) < entries[i].data_len)
		{
			free(entries);
			free(buf);
			return PG_RAFT_STORAGE_CORRUPT;
		}
		if (entries[i].data_len > 0)
		{
			memcpy(entries[i].data, p, entries[i].data_len);
			p += entries[i].data_len;
		}
	}

	free(buf);
	*out_entries = entries;
	*out_count = hdr.count;
	return PG_RAFT_STORAGE_OK;
}

/* Escape JSON string safely into dst (quotes/backslashes/control chars). */
static void
json_escape(const char *src, char *dst, size_t dst_cap)
{
	size_t		j = 0;

	if (dst_cap == 0)
		return;
	if (src == NULL)
	{
		dst[0] = '\0';
		return;
	}

	for (size_t i = 0; src[i] != '\0' && j + 2 < dst_cap; i++)
	{
		unsigned char c = (unsigned char) src[i];

		if (c == '"' || c == '\\')
		{
			dst[j++] = '\\';
			dst[j++] = (char) c;
		}
		else if (c < 0x20)
		{
			dst[j++] = ' ';
		}
		else
		{
			dst[j++] = (char) c;
		}
	}
	dst[j] = '\0';
}

PgRaftStorageStatus
pg_raft_storage_write_status_json(const char *state_dir,
								  const PgRaftStatusSnapshot *snap)
{
	char		buf[2048];
	char		action_esc[256];
	char		error_esc[256];
	int			n;

	if (state_dir == NULL || snap == NULL)
		return PG_RAFT_STORAGE_INVALID_ARG;

	json_escape(snap->last_action ? snap->last_action : "", action_esc, sizeof(action_esc));
	json_escape(snap->last_error ? snap->last_error : "", error_esc, sizeof(error_esc));

	n = snprintf(buf, sizeof(buf),
				 "{\n"
				 "  \"node_id\": %d,\n"
				 "  \"role\": \"%s\",\n"
				 "  \"term\": %llu,\n"
				 "  \"voted_for\": %d,\n"
				 "  \"leader_id\": %d,\n"
				 "  \"commit_index\": %llu,\n"
				 "  \"last_log_index\": %llu,\n"
				 "  \"last_log_term\": %llu,\n"
				 "  \"in_recovery\": %s,\n"
				 "  \"last_action\": \"%s\",\n"
				 "  \"last_error\": \"%s\"\n"
				 "}\n",
				 snap->node_id,
				 snap->role ? snap->role : "follower",
				 (unsigned long long) snap->term,
				 snap->voted_for,
				 snap->leader_id,
				 (unsigned long long) snap->commit_index,
				 (unsigned long long) snap->last_log_index,
				 (unsigned long long) snap->last_log_term,
				 snap->in_recovery ? "true" : "false",
				 action_esc,
				 error_esc);

	if (n < 0 || (size_t) n >= sizeof(buf))
		return PG_RAFT_STORAGE_INVALID_ARG;

	return atomic_write_file(state_dir, "status.json",
							 (const uint8_t *) buf, (size_t) n, false);
}
