#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "storage.h"

static void
make_temp_dir(char *tmpl)
{
	assert(mkdtemp(tmpl) != NULL);
}

static void
remove_file_if_exists(const char *dir, const char *name)
{
	char		path[512];

	snprintf(path, sizeof(path), "%s/%s", dir, name);
	unlink(path);
}

static void
test_meta_roundtrip_and_torn_tmp(void)
{
	char		dir[] = "/tmp/pg_raft_storage_meta_XXXXXX";
	PgRaftMeta	in_meta = {7, 2};
	PgRaftMeta	out_meta;
	char		tmp_path[512];
	int			fd;

	make_temp_dir(dir);

	/* Missing meta.dat initializes cleanly to (0, 0). */
	assert(pg_raft_storage_load_meta(dir, &out_meta) == PG_RAFT_STORAGE_OK);
	assert(out_meta.current_term == 0);
	assert(out_meta.voted_for == 0);

	/* Save and reload. */
	assert(pg_raft_storage_save_meta(dir, &in_meta) == PG_RAFT_STORAGE_OK);
	assert(pg_raft_storage_load_meta(dir, &out_meta) == PG_RAFT_STORAGE_OK);
	assert(out_meta.current_term == 7);
	assert(out_meta.voted_for == 2);

	/* Simulate a torn write left behind in meta.dat.tmp before crash. */
	snprintf(tmp_path, sizeof(tmp_path), "%s/meta.dat.tmp", dir);
	fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
	assert(fd >= 0);
	assert(write(fd, "GARB", 4) == 4);
	close(fd);

	/* Committed meta.dat must remain intact and readable. */
	assert(pg_raft_storage_load_meta(dir, &out_meta) == PG_RAFT_STORAGE_OK);
	assert(out_meta.current_term == 7);
	assert(out_meta.voted_for == 2);

	/* Corrupting a byte inside meta.dat must be detected via CRC32. */
	snprintf(tmp_path, sizeof(tmp_path), "%s/meta.dat", dir);
	fd = open(tmp_path, O_RDWR);
	assert(fd >= 0);
	assert(lseek(fd, 12, SEEK_SET) == 12);
	uint8_t		b = 0;

	assert(read(fd, &b, 1) == 1);
	b ^= 0xFFu;
	assert(lseek(fd, 12, SEEK_SET) == 12);
	assert(write(fd, &b, 1) == 1);
	close(fd);

	assert(pg_raft_storage_load_meta(dir, &out_meta) == PG_RAFT_STORAGE_CORRUPT);

	remove_file_if_exists(dir, "meta.dat");
	remove_file_if_exists(dir, "meta.dat.tmp");
	rmdir(dir);
}

static void
test_log_roundtrip_and_corruption(void)
{
	char		dir[] = "/tmp/pg_raft_storage_log_XXXXXX";
	PgRaftLogEntry in_entries[2];
	PgRaftLogEntry *out_entries = NULL;
	size_t		out_count = 99;
	char		path[512];
	int			fd;

	make_temp_dir(dir);

	/* Missing log.dat loads as empty log. */
	assert(pg_raft_storage_load_log(dir, &out_entries, &out_count) == PG_RAFT_STORAGE_OK);
	assert(out_entries == NULL);
	assert(out_count == 0);

	memset(in_entries, 0, sizeof(in_entries));
	in_entries[0].index = 1;
	in_entries[0].term = 1;
	in_entries[0].data_len = 8;
	memcpy(in_entries[0].data, "PRIMARY1", 8);

	in_entries[1].index = 2;
	in_entries[1].term = 3;
	in_entries[1].data_len = 8;
	memcpy(in_entries[1].data, "PRIMARY2", 8);

	assert(pg_raft_storage_save_log(dir, in_entries, 2) == PG_RAFT_STORAGE_OK);
	assert(pg_raft_storage_load_log(dir, &out_entries, &out_count) == PG_RAFT_STORAGE_OK);
	assert(out_count == 2);
	assert(out_entries[0].index == 1 && out_entries[0].term == 1);
	assert(memcmp(out_entries[0].data, "PRIMARY1", 8) == 0);
	assert(out_entries[1].index == 2 && out_entries[1].term == 3);
	assert(memcmp(out_entries[1].data, "PRIMARY2", 8) == 0);
	free(out_entries);

	/* Truncate log.dat -> must fail with CORRUPT. */
	snprintf(path, sizeof(path), "%s/log.dat", dir);
	fd = open(path, O_RDWR);
	assert(fd >= 0);
	assert(ftruncate(fd, 20) == 0);
	close(fd);
	assert(pg_raft_storage_load_log(dir, &out_entries, &out_count) == PG_RAFT_STORAGE_CORRUPT);

	remove_file_if_exists(dir, "log.dat");
	rmdir(dir);
}

static void
test_status_json(void)
{
	char		dir[] = "/tmp/pg_raft_storage_json_XXXXXX";
	PgRaftStatusSnapshot snap;
	char		path[512];
	char		buf[1024];
	FILE	   *fp;
	size_t		n;

	make_temp_dir(dir);

	memset(&snap, 0, sizeof(snap));
	snap.node_id = 2;
	snap.role = "leader";
	snap.term = 5;
	snap.voted_for = 2;
	snap.leader_id = 2;
	snap.commit_index = 4;
	snap.last_log_index = 4;
	snap.last_log_term = 5;
	snap.in_recovery = false;
	snap.last_action = "promote";
	snap.last_error = "";

	assert(pg_raft_storage_write_status_json(dir, &snap) == PG_RAFT_STORAGE_OK);

	snprintf(path, sizeof(path), "%s/status.json", dir);
	fp = fopen(path, "r");
	assert(fp != NULL);
	n = fread(buf, 1, sizeof(buf) - 1, fp);
	buf[n] = '\0';
	fclose(fp);

	assert(strstr(buf, "\"node_id\": 2") != NULL);
	assert(strstr(buf, "\"role\": \"leader\"") != NULL);
	assert(strstr(buf, "\"term\": 5") != NULL);
	assert(strstr(buf, "\"leader_id\": 2") != NULL);
	assert(strstr(buf, "\"last_action\": \"promote\"") != NULL);

	remove_file_if_exists(dir, "status.json");
	rmdir(dir);
}

int
main(void)
{
	test_meta_roundtrip_and_torn_tmp();
	test_log_roundtrip_and_corruption();
	test_status_json();
	printf("PASS: storage_test\n");
	return 0;
}
