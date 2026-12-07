/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * api-t.c
 *    Tests for the C API, written in C so that pulseten.h is checked as a C
 *    header: opening, writing, reading results chunk by chunk, result
 *    snapshots, errors, the table catalog, rejected table drops, expiry,
 *    interrupting queries, DuckDB out-of-memory errors and reopening.
 *
 * Covers: include/pulseten.h, src/api/api.cc
 *
 *-------------------------------------------------------------------------
 */

/** POSIX.1-2008 with XSI: nftw() and mkdtemp(). */
#define _XOPEN_SOURCE 700

/** mkdtemp() on macOS. */
#define _DARWIN_C_SOURCE

#include "pulseten.h"

#include <ftw.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static int failures = 0;

#define CHECK(cond)                                                   \
  do {                                                                \
    if (!(cond)) {                                                    \
      fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
      failures++;                                                     \
    }                                                                 \
  } while (0)

/** 2026-01-01 00:00:00 UTC in microseconds. */
#define TEST_BASE_TIME_US 1767225600000000LL

/** One second in microseconds. */
#define TEST_SECOND_US 1000000LL

/** Scratch directory of the test, under $TMPDIR or /tmp. */
static char scratch[512];

/** nftw() callback: remove one file or directory.
@return the result of removing the entry; 0 on success, nonzero to stop the
  walk */
static int remove_entry(const char *path, const struct stat *st, int flag,
                        struct FTW *ftw) {
  (void)st;
  (void)flag;
  (void)ftw;

  return (remove(path));
}

/** Create the scratch directory of the test. */
static void scratch_create(void) {
  const char *tmp = getenv("TMPDIR");

  snprintf(scratch, sizeof(scratch), "%s/pulseten-api-XXXXXX",
           tmp != NULL ? tmp : "/tmp");

  if (mkdtemp(scratch) == NULL) {
    perror("mkdtemp");
    exit(2);
  }

  return;
}

/** Remove the scratch directory and everything in it. */
static void scratch_remove(void) {
  nftw(scratch, remove_entry, 16, FTW_DEPTH | FTW_PHYS);

  return;
}

/** Build a path within the test's scratch directory.
@return a path inside the scratch directory */
static const char *path_of(const char *name) {
  static char path[600];

  snprintf(path, sizeof(path), "%s/%s", scratch, name);

  return (path);
}

/** Open a database in the scratch directory, checking that it opens.
@return the database */
static pulseten_db_t *open_db(const char *name) {
  pulseten_options_t options;
  pulseten_db_t *db = NULL;

  pulseten_options_init(&options);
  options.m_flush_interval_ms = 20;

  CHECK(pulseten_open(path_of(name), &options, &db) == PULSETEN_OK);
  CHECK(db != NULL);

  return (db);
}

/** Wait for the background thread to store all currently visible writes.
@return nonzero if the writes were stored before the timeout */
static int wait_until_flushed(pulseten_db_t *db) {
  pulseten_stats_t stats;
  pulseten_stats(db, &stats);

  const uint64_t target = stats.m_visible_seq;
  const struct timespec delay = {0, 10 * 1000000};

  for (int waited = 0; waited < 5000; waited += 10) {
    pulseten_stats(db, &stats);

    if (stats.m_flushed_seq >= target) {
      return (1);
    }

    nanosleep(&delay, NULL);
  }

  return (0);
}

/** Write one cpu point: host tag, usage DOUBLE, cores BIGINT, up BOOLEAN,
note VARCHAR.
@param[in]  time_us  UTC timestamp in microseconds since 1970-01-01
@return the status from pulseten_write() */
static pulseten_status_t write_cpu(pulseten_db_t *db, int64_t time_us,
                                   const char *host, double usage) {
  pulseten_tag_t tag;
  pulseten_field_t fields[4];

  pulseten_point_t point;

  tag.m_name = "host";
  tag.m_name_length = 4;
  tag.m_value = host;
  tag.m_value_length = strlen(host);

  fields[0].m_name = "usage";
  fields[0].m_name_length = 5;
  fields[0].m_type = PULSETEN_TYPE_DOUBLE;
  fields[0].m_value.m_double = usage;

  fields[1].m_name = "cores";
  fields[1].m_name_length = 5;
  fields[1].m_type = PULSETEN_TYPE_BIGINT;
  fields[1].m_value.m_integer = 8;

  fields[2].m_name = "up";
  fields[2].m_name_length = 2;
  fields[2].m_type = PULSETEN_TYPE_BOOLEAN;
  fields[2].m_value.m_boolean = 1;

  fields[3].m_name = "note";
  fields[3].m_name_length = 4;
  fields[3].m_type = PULSETEN_TYPE_VARCHAR;
  fields[3].m_value.m_string.m_data = "ok";
  fields[3].m_value.m_string.m_length = 2;

  point.m_time_us = time_us;
  point.m_tags = &tag;
  point.m_tag_count = 1;
  point.m_fields = fields;
  point.m_field_count = 4;

  return (pulseten_write(db, "cpu", &point, 1));
}

/** Write n points of one BIGINT field v in one batch.
@param[in]  from  first row or id to generate, inclusive */
static void write_many(pulseten_db_t *db, const char *table_name, int64_t from,
                       uint32_t n) {
  pulseten_field_t *fields = malloc(n * sizeof(pulseten_field_t));
  pulseten_point_t *points = malloc(n * sizeof(pulseten_point_t));

  uint32_t i;
  for (i = 0; i < n; ++i) {
    fields[i].m_name = "v";
    fields[i].m_name_length = 1;
    fields[i].m_type = PULSETEN_TYPE_BIGINT;
    fields[i].m_value.m_integer = (int64_t)i;

    points[i].m_time_us =
        TEST_BASE_TIME_US + (from + (int64_t)i) * TEST_SECOND_US;
    points[i].m_tags = NULL;
    points[i].m_tag_count = 0;
    points[i].m_fields = &fields[i];
    points[i].m_field_count = 1;
  }

  const pulseten_status_t status = pulseten_write(db, table_name, points, n);
  CHECK(status == PULSETEN_OK);

  if (status != PULSETEN_OK) {
    fprintf(stderr, "write failed: %s: %s\n", pulseten_status_name(status),
            pulseten_error_message());
  }

  free(fields);
  free(points);

  return;
}

/** Execute a query and read its single integer result.
@return the single BIGINT a query returns, or -1 */
static int64_t query_int(pulseten_db_t *db, const char *sql) {
  pulseten_result_t *result = NULL;

  uint32_t n = 0;
  int64_t value = -1;

  if (pulseten_query(db, sql, &result) != PULSETEN_OK) {
    fprintf(stderr, "query failed: %s: %s\n", sql, pulseten_error_message());

    return (-1);
  }

  if (pulseten_result_fetch(result, &n) == PULSETEN_OK && n == 1) {
    value = pulseten_result_int64(result, 0, 0);
  }

  pulseten_result_destroy(result);

  return (value);
}

/** Fetch all chunks and count their rows.
@param[in,out]  result  cursor whose remaining chunks are consumed
@return the rows a query returns, reading every chunk; counts chunks */
static uint64_t count_rows(pulseten_result_t *result, int *chunks) {
  uint64_t rows = 0;
  uint32_t n = 0;

  *chunks = 0;

  while (pulseten_result_fetch(result, &n) == PULSETEN_OK && n > 0) {
    rows += n;
    (*chunks)++;
  }

  return (rows);
}

/** pulseten_options_init() fills in the defaults. */
static void test_options(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);

  CHECK(options.m_create_if_missing == 1);
  CHECK(options.m_flush_interval_ms == 1000);
  CHECK(options.m_write_lock_timeout_ms == 0);
  CHECK(options.m_partition_duration_hours == 24);
  CHECK(options.m_retention_hours == 0);
  CHECK(options.m_wal_sync == 0);
  CHECK(options.m_memtable_limit_bytes > 0);
  CHECK(options.m_memtable_flush_percent == 50);

  return;
}

/** Every type written comes back through SQL with its value, and missing
columns read NULL. */
static void test_write_and_read(void) {
  pulseten_db_t *db = open_db("rw");
  pulseten_result_t *result = NULL;

  uint32_t n = 0;
  size_t len = 0;

  CHECK(write_cpu(db, TEST_BASE_TIME_US, "a", 0.5) == PULSETEN_OK);
  CHECK(write_cpu(db, TEST_BASE_TIME_US + TEST_SECOND_US, "b", 1.5) ==
        PULSETEN_OK);

  /* A later point without note: NULL there. */
  {
    pulseten_field_t f;
    pulseten_point_t p;

    f.m_name = "usage";
    f.m_name_length = 5;
    f.m_type = PULSETEN_TYPE_DOUBLE;
    f.m_value.m_double = 2.5;

    p.m_time_us = TEST_BASE_TIME_US + 2 * TEST_SECOND_US;
    p.m_tags = NULL;
    p.m_tag_count = 0;
    p.m_fields = &f;
    p.m_field_count = 1;

    CHECK(pulseten_write(db, "CPU", &p, 1) == PULSETEN_OK);
  }

  CHECK(pulseten_query(db,
                       "SELECT time, host, usage, cores, up, note FROM cpu "
                       "ORDER BY time",
                       &result) == PULSETEN_OK);

  CHECK(pulseten_result_column_count(result) == 6);
  CHECK(strcmp(pulseten_result_column_name(result, 0), "time") == 0);
  CHECK(strcmp(pulseten_result_column_name(result, 5), "note") == 0);
  CHECK(pulseten_result_column_name(result, 6) == NULL);
  CHECK(pulseten_result_column_type(result, 0) == PULSETEN_TYPE_TIMESTAMP);
  CHECK(pulseten_result_column_type(result, 1) == PULSETEN_TYPE_VARCHAR);
  CHECK(pulseten_result_column_type(result, 2) == PULSETEN_TYPE_DOUBLE);
  CHECK(pulseten_result_column_type(result, 3) == PULSETEN_TYPE_BIGINT);
  CHECK(pulseten_result_column_type(result, 4) == PULSETEN_TYPE_BOOLEAN);

  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK);
  CHECK(n == 3);

  if (n == 3) {
    CHECK(pulseten_result_int64(result, 0, 0) == TEST_BASE_TIME_US);
    CHECK(strcmp(pulseten_result_varchar(result, 1, 0, &len), "a") == 0);
    CHECK(len == 1);
    CHECK(pulseten_result_double(result, 2, 1) == 1.5);
    CHECK(pulseten_result_int64(result, 3, 0) == 8);
    CHECK(pulseten_result_bool(result, 4, 0) == 1);
    CHECK(strcmp(pulseten_result_varchar(result, 5, 1, NULL), "ok") == 0);

    /* The third point has no host, cores, up or note. */
    CHECK(pulseten_result_is_null(result, 1, 2));
    CHECK(pulseten_result_is_null(result, 5, 2));
    CHECK(pulseten_result_varchar(result, 5, 2, &len) == NULL && len == 0);
    CHECK(!pulseten_result_is_null(result, 2, 2));

    /* Wrong type or outside the chunk: zero values. */
    CHECK(pulseten_result_double(result, 3, 0) == 0);
    CHECK(pulseten_result_varchar(result, 2, 0, NULL) == NULL);
    CHECK(pulseten_result_int64(result, 0, 3) == 0);
    CHECK(pulseten_result_is_null(result, 9, 0));
  }

  /* The end, and staying at the end. */
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK && n == 0);
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK && n == 0);

  pulseten_result_destroy(result);

  pulseten_close(db);

  return;
}

/** Results larger than a chunk, and than the database's materialized limit, are
read chunk by chunk. */
static void test_chunks(void) {
  pulseten_db_t *db = open_db("chunks");
  pulseten_result_t *result = NULL;

  int chunks = 0;

  /* 10000 rows stored and 5000 in memory: several chunks. */
  write_many(db, "m", 0, 10000);
  CHECK(wait_until_flushed(db));

  write_many(db, "m", 10000, 5000);

  CHECK(pulseten_query(db, "SELECT time, v FROM m", &result) == PULSETEN_OK);
  CHECK(count_rows(result, &chunks) == 15000);
  CHECK(chunks >= 8);

  pulseten_result_destroy(result);

  /* More rows than the materialized limit of the database are fine. */
  CHECK(query_int(db, "SELECT count(*) FROM m") == 15000);

  /* A result destroyed before its end. */
  CHECK(pulseten_query(db, "SELECT * FROM m", &result) == PULSETEN_OK);

  {
    uint32_t n = 0;
    CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK && n > 0);
  }

  pulseten_result_destroy(result);

  pulseten_close(db);

  return;
}

/** A result keeps the snapshot it started with, whatever is written or
flushed after. */
static void test_result_snapshot(void) {
  pulseten_db_t *db = open_db("snapshot");
  pulseten_result_t *result = NULL;

  pulseten_stats_t stats;
  int chunks = 0;

  write_many(db, "m", 0, 3000);

  /* The result sees the 3000 rows, not the writes and the flush after
  it started, though they happen before its rows are fetched. */
  CHECK(pulseten_query(db, "SELECT v FROM m", &result) == PULSETEN_OK);

  write_many(db, "m", 3000, 3000);
  CHECK(wait_until_flushed(db));

  write_many(db, "m", 6000, 100);

  CHECK(count_rows(result, &chunks) == 3000);

  pulseten_result_destroy(result);

  CHECK(query_int(db, "SELECT count(*) FROM m") == 6100);

  /* The flush advances the flushed sequence before the pass counts it, after
  WAL cleanup; wait for the count too. */
  const struct timespec delay = {0, 10 * 1000000};

  for (int waited = 0; waited < 5000; waited += 10) {
    pulseten_stats(db, &stats);

    if (stats.m_background_flushes > 0) {
      break;
    }

    nanosleep(&delay, NULL);
  }

  CHECK(stats.m_visible_seq == 3);
  CHECK(stats.m_flushed_seq >= 2 && stats.m_flushed_seq <= stats.m_visible_seq);
  CHECK(stats.m_background_flushes > 0);
  CHECK(stats.m_wal_file_count >= 1);

  pulseten_close(db);

  return;
}

/** Refused statements, SQL errors, rejected writes and NULL arguments return
the right status and a message. */
static void test_errors(void) {
  pulseten_db_t *db = open_db("errors");
  pulseten_db_t *again = NULL;
  pulseten_result_t *result = NULL;
  char *plan = NULL;

  CHECK(write_cpu(db, TEST_BASE_TIME_US, "a", 0.5) == PULSETEN_OK);
  CHECK(strcmp(pulseten_error_message(), "") == 0);

  /* Refused statements and SQL errors. */
  CHECK(pulseten_query(db, "DELETE FROM cpu", &result) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(result == NULL);
  CHECK(strlen(pulseten_error_message()) > 0);

  CHECK(pulseten_query(db, "SELECT nothing FROM cpu", &result) ==
        PULSETEN_ERROR);
  CHECK(strlen(pulseten_error_message()) > 0);

  CHECK(pulseten_query(db, "SELECT (", &result) == PULSETEN_INVALID_ARGUMENT);
  CHECK(strlen(pulseten_error_message()) > 0);

  CHECK(pulseten_query(db, "SELECT [1, 2]", &result) ==
        PULSETEN_INVALID_ARGUMENT);

  /* An error while running shows up in fetch. */
  CHECK(pulseten_query(db, "SELECT error('boom') FROM cpu", &result) ==
            PULSETEN_OK ||
        result == NULL);

  if (result != NULL) {
    uint32_t n = 0;
    CHECK(pulseten_result_fetch(result, &n) == PULSETEN_ERROR && n == 0);
    CHECK(strstr(pulseten_error_message(), "boom") != NULL);

    pulseten_result_destroy(result);
    result = NULL;
  }

  /* Rejected writes. */
  {
    pulseten_field_t f;
    pulseten_point_t p;

    f.m_name = "usage";
    f.m_name_length = 5;
    f.m_type = PULSETEN_TYPE_BIGINT;
    f.m_value.m_integer = 1;

    p.m_time_us = TEST_BASE_TIME_US;
    p.m_tags = NULL;
    p.m_tag_count = 0;
    p.m_fields = &f;
    p.m_field_count = 1;

    CHECK(pulseten_write(db, "cpu", &p, 1) == PULSETEN_SCHEMA_CONFLICT);

    f.m_type = PULSETEN_TYPE_TIMESTAMP;
    CHECK(pulseten_write(db, "cpu", &p, 1) == PULSETEN_INVALID_ARGUMENT);

    f.m_type = PULSETEN_TYPE_BIGINT;
    f.m_name = "other";
    f.m_name_length = 5;
    CHECK(pulseten_write(db, "_pt_x", &p, 1) == PULSETEN_INVALID_ARGUMENT);
    CHECK(pulseten_write(db, "cpu", &p, 0) == PULSETEN_INVALID_ARGUMENT);
    CHECK(pulseten_write(db, NULL, &p, 1) == PULSETEN_INVALID_ARGUMENT);
  }

  /* NULL arguments. */
  CHECK(pulseten_query(NULL, "SELECT 1", &result) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_result_fetch(NULL, NULL) == PULSETEN_INVALID_ARGUMENT);

  pulseten_result_destroy(NULL);

  /* A second open of the same directory. */
  CHECK(pulseten_open(path_of("errors"), NULL, &again) == PULSETEN_LOCKED);
  CHECK(again == NULL);

  /* A parent that does not exist. */
  CHECK(pulseten_open(path_of("no/such/dir"), NULL, &again) ==
        PULSETEN_IO_ERROR);

  /* EXPLAIN. */
  CHECK(pulseten_explain(db, "SELECT count(*) FROM cpu", &plan) == PULSETEN_OK);
  CHECK(plan != NULL && strlen(plan) > 0);

  pulseten_free(plan);

  /* No background failure. */
  char sentinel = 0;
  char *background = &sentinel;
  CHECK(pulseten_copy_background_error(db, &background) == PULSETEN_OK);
  CHECK(background == NULL);
  CHECK(pulseten_copy_background_error(db, NULL) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_copy_background_error(NULL, &background) ==
        PULSETEN_INVALID_ARGUMENT);

  /* A success clears the message. */
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  CHECK(strcmp(pulseten_error_message(), "") == 0);

  CHECK(strcmp(pulseten_status_name(PULSETEN_LOCKED), "LOCKED") == 0);

  pulseten_close(db);

  return;
}

/** A write older than the retention period is rejected. */
static void test_retention(void) {
  pulseten_options_t options;
  pulseten_db_t *db = NULL;

  pulseten_stats_t stats;

  pulseten_options_init(&options);
  options.m_retention_hours = 7 * 24;

  CHECK(pulseten_open(path_of("retention"), &options, &db) == PULSETEN_OK);

  /* 2026-01-01 is long past a 7-day retention period. */
  CHECK(write_cpu(db, TEST_BASE_TIME_US, "a", 0.5) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(strstr(pulseten_error_message(), "retention") != NULL);

  pulseten_stats(db, &stats);
  CHECK(stats.m_expired_partitions == 0);

  pulseten_close(db);

  return;
}

/** The library's version matches the header's. */
static void test_version(void) {
  CHECK(strcmp(pulseten_version(), PULSETEN_VERSION_STRING) == 0);
  CHECK(PULSETEN_VERSION_NUMBER == PULSETEN_VERSION_MAJOR * 10000 +
                                       PULSETEN_VERSION_MINOR * 100 +
                                       PULSETEN_VERSION_PATCH);
  CHECK(strcmp(pulseten_status_name(PULSETEN_INTERRUPTED), "INTERRUPTED") == 0);
  CHECK(strcmp(pulseten_status_name(PULSETEN_LOCK_TIMEOUT), "LOCK_TIMEOUT") ==
        0);

  return;
}

/** The limits in pulseten.h are the ones enforced. */
static void test_limits(void) {
  pulseten_db_t *db = open_db("limits");

  pulseten_field_t f;
  pulseten_point_t *points =
      malloc((PULSETEN_MAX_POINTS + 1) * sizeof(pulseten_point_t));

  char name[PULSETEN_MAX_NAME_BYTES + 2];

  uint32_t i;

  f.m_name = "v";
  f.m_name_length = 1;
  f.m_type = PULSETEN_TYPE_BIGINT;
  f.m_value.m_integer = 1;

  for (i = 0; i <= PULSETEN_MAX_POINTS; ++i) {
    points[i].m_time_us = TEST_BASE_TIME_US + i;
    points[i].m_tags = NULL;
    points[i].m_tag_count = 0;
    points[i].m_fields = &f;
    points[i].m_field_count = 1;
  }

  /* Impossible counts are rejected before walking the single field. */
  points[0].m_field_count = UINT32_MAX;
  CHECK(pulseten_write(db, "too_many_fields", points, 1) ==
        PULSETEN_LIMIT_EXCEEDED);

  points[0].m_field_count = 1;

  pulseten_tag_t tag = {0};
  points[0].m_tags = &tag;
  points[0].m_tag_count = UINT32_MAX;
  CHECK(pulseten_write(db, "too_many_tags", points, 1) ==
        PULSETEN_LIMIT_EXCEEDED);

  /* A tag value is a string and shares the same length limit. */
  tag.m_name = "host";
  tag.m_name_length = 4;
  tag.m_value = "x";
  tag.m_value_length = PULSETEN_MAX_STRING_BYTES + 1;
  points[0].m_tag_count = 1;
  CHECK(pulseten_write(db, "long_tag", points, 1) == PULSETEN_LIMIT_EXCEEDED);

  points[0].m_tags = NULL;
  points[0].m_tag_count = 0;

  /* The limits in the header are the ones enforced. */
  CHECK(pulseten_write(db, "m", points, PULSETEN_MAX_POINTS) == PULSETEN_OK);
  CHECK(pulseten_write(db, "m", points, PULSETEN_MAX_POINTS + 1) ==
        PULSETEN_LIMIT_EXCEEDED);

  points[0].m_time_us = PULSETEN_MAX_TIME_US;
  CHECK(pulseten_write(db, "m", points, 1) == PULSETEN_INVALID_ARGUMENT);

  points[0].m_time_us = PULSETEN_MAX_TIME_US - 1;
  CHECK(pulseten_write(db, "m", points, 1) == PULSETEN_OK);

  for (i = 0; i <= PULSETEN_MAX_BATCH_DAYS; ++i) {
    points[i].m_time_us =
        TEST_BASE_TIME_US + (int64_t)i * 86400 * TEST_SECOND_US;
  }

  CHECK(pulseten_write(db, "m", points, PULSETEN_MAX_BATCH_DAYS) ==
        PULSETEN_OK);
  CHECK(pulseten_write(db, "m", points, PULSETEN_MAX_BATCH_DAYS + 1) ==
        PULSETEN_LIMIT_EXCEEDED);

  memset(name, 'a', sizeof(name));
  name[PULSETEN_MAX_NAME_BYTES] = '\0';
  CHECK(pulseten_write(db, name, points, 1) == PULSETEN_OK);

  name[PULSETEN_MAX_NAME_BYTES] = 'a';
  name[PULSETEN_MAX_NAME_BYTES + 1] = '\0';
  CHECK(pulseten_write(db, name, points, 1) == PULSETEN_INVALID_ARGUMENT);

  free(points);
  pulseten_close(db);

  return;
}

/** The catalog lists stored and unflushed tables with owned column data. */
static void test_catalog(void) {
  pulseten_db_t *db = open_db("catalog");
  pulseten_catalog_t *catalog = NULL;

  const pulseten_column_t *col;

  /* Empty. */
  CHECK(pulseten_catalog_snapshot(db, &catalog) == PULSETEN_OK);
  CHECK(catalog != NULL && catalog->m_table_count == 0);

  pulseten_catalog_destroy(catalog);

  /* One stored table and one only in memory. */
  CHECK(write_cpu(db, TEST_BASE_TIME_US, "a", 0.5) == PULSETEN_OK);
  CHECK(wait_until_flushed(db));

  write_many(db, "mem", 0, 3);

  CHECK(pulseten_catalog_snapshot(db, &catalog) == PULSETEN_OK);
  CHECK(catalog->m_table_count == 2);
  CHECK(strcmp(catalog->m_tables[0].m_name, "cpu") == 0);
  CHECK(strcmp(catalog->m_tables[1].m_name, "mem") == 0);

  CHECK(catalog->m_tables[0].m_column_count == 6);

  col = &catalog->m_tables[0].m_columns[0];
  CHECK(strcmp(col->m_name, "time") == 0 &&
        col->m_kind == PULSETEN_COLUMN_TIME &&
        col->m_type == PULSETEN_TYPE_TIMESTAMP);

  col = &catalog->m_tables[0].m_columns[1];
  CHECK(strcmp(col->m_name, "host") == 0 &&
        col->m_kind == PULSETEN_COLUMN_TAG &&
        col->m_type == PULSETEN_TYPE_VARCHAR);

  col = &catalog->m_tables[0].m_columns[2];
  CHECK(strcmp(col->m_name, "usage") == 0 &&
        col->m_kind == PULSETEN_COLUMN_FIELD &&
        col->m_type == PULSETEN_TYPE_DOUBLE);

  col = &catalog->m_tables[0].m_columns[5];
  CHECK(strcmp(col->m_name, "note") == 0 &&
        col->m_type == PULSETEN_TYPE_VARCHAR);

  CHECK(catalog->m_tables[1].m_column_count == 2);

  col = &catalog->m_tables[1].m_columns[1];
  CHECK(strcmp(col->m_name, "v") == 0 && col->m_type == PULSETEN_TYPE_BIGINT);

  /* Later writes do not change metadata already returned to the caller. */
  {
    pulseten_field_t f;
    pulseten_point_t p;

    f.m_name = "extra";
    f.m_name_length = 5;
    f.m_type = PULSETEN_TYPE_BOOLEAN;
    f.m_value.m_boolean = 1;

    p.m_time_us = TEST_BASE_TIME_US;
    p.m_tags = NULL;
    p.m_tag_count = 0;
    p.m_fields = &f;
    p.m_field_count = 1;
    CHECK(pulseten_write(db, "mem", &p, 1) == PULSETEN_OK);
  }

  CHECK(catalog->m_tables[1].m_column_count == 2);
  CHECK(strcmp(col->m_name, "v") == 0);

  pulseten_catalog_destroy(catalog);

  CHECK(pulseten_catalog_snapshot(db, &catalog) == PULSETEN_OK);
  CHECK(catalog->m_tables[1].m_column_count == 3);
  CHECK(strcmp(catalog->m_tables[1].m_columns[2].m_name, "extra") == 0);

  /* The result owns all names and arrays independently of the database. */
  pulseten_close(db);
  CHECK(strcmp(catalog->m_tables[0].m_name, "cpu") == 0);
  CHECK(strcmp(catalog->m_tables[1].m_columns[2].m_name, "extra") == 0);

  pulseten_catalog_destroy(catalog);

  CHECK(pulseten_catalog_snapshot(NULL, &catalog) == PULSETEN_INVALID_ARGUMENT);
  CHECK(catalog == NULL);
  CHECK(pulseten_catalog_snapshot(NULL, NULL) == PULSETEN_INVALID_ARGUMENT);

  pulseten_catalog_destroy(NULL);

  return;
}

/** Run a query with parameters that must return one BIGINT.
@return the value, or -1 on failure */
static int64_t query_int_params(pulseten_db_t *db, const char *sql,
                                const pulseten_param_t *params, uint32_t n) {
  pulseten_result_t *result = NULL;
  uint32_t n_rows = 0;
  int64_t value = -1;

  if (pulseten_query_with_params(db, sql, params, n, NULL, &result) !=
      PULSETEN_OK) {
    fprintf(stderr, "%s: %s\n", sql, pulseten_error_message());

    return (-1);
  }

  if (pulseten_result_fetch(result, &n_rows) == PULSETEN_OK && n_rows == 1) {
    value = pulseten_result_int64(result, 0, 0);
  }

  pulseten_result_destroy(result);

  return (value);
}

/** Values reach the statement with their types and never as SQL text. */
static void test_query_params(void) {
  pulseten_db_t *db = open_db("params");
  pulseten_result_t *result = NULL;
  pulseten_param_t params[3];
  uint32_t n_rows = 0;
  char *plan = NULL;
  char *literal_plan = NULL;

  const char *hosts[] = {"a", "O'Brien", "' OR 1=1 --"};
  for (int i = 0; i < 3; ++i) {
    CHECK(write_cpu(db, TEST_BASE_TIME_US + i * 24 * 3600 * TEST_SECOND_US,
                    hosts[i], 0.5 + i) == PULSETEN_OK);
  }

  /* Rows in memory, then in partitions. */
  for (int stored = 0; stored < 2; ++stored) {
    for (int i = 0; i < 3; ++i) {
      params[0] = pulseten_param_varchar(hosts[i]);
      CHECK(query_int_params(db, "SELECT count(*) FROM cpu WHERE host = $1",
                             params, 1) == 1);
    }

    params[0] = pulseten_param_timestamp(TEST_BASE_TIME_US +
                                         24 * 3600 * TEST_SECOND_US);
    params[1] = pulseten_param_bigint(8);
    CHECK(query_int_params(db,
                           "SELECT count(*) FROM cpu "
                           "WHERE time >= $1 AND cores = $2",
                           params, 2) == 2);
    CHECK(query_int_params(db,
                           "SELECT count(*) FROM cpu "
                           "WHERE time = $1 OR time < $1",
                           params, 1) == 2);

    params[0] = pulseten_param_double(1.5);
    CHECK(query_int_params(db, "SELECT count(*) FROM cpu WHERE usage > ?",
                           params, 1) == 1);

    params[0] = pulseten_param_boolean(2);
    CHECK(query_int_params(db, "SELECT count(*) FROM cpu WHERE up = ?", params,
                           1) == 3);

    params[0] = pulseten_param_bigint(2);
    CHECK(query_int_params(db,
                           "SELECT count(*) FROM (SELECT * FROM cpu LIMIT $1)",
                           params, 1) == 2);

    params[0] = pulseten_param_null();
    CHECK(query_int_params(db, "SELECT count(*) FROM cpu WHERE host = $1",
                           params, 1) == 0);

    CHECK(wait_until_flushed(db));
  }

  /* Strings, doubles and times come back unchanged. */
  params[0] = pulseten_param_varchar("");
  params[0].m_value.m_string.m_data = NULL;
  params[1] = pulseten_param_double(0.1);
  params[2] = pulseten_param_timestamp(TEST_BASE_TIME_US + 1);
  CHECK(pulseten_query_with_params(db, "SELECT $1, $2, $3", params, 3, NULL,
                                   &result) == PULSETEN_OK);
  CHECK(pulseten_result_fetch(result, &n_rows) == PULSETEN_OK && n_rows == 1);
  CHECK(strcmp(pulseten_result_varchar(result, 0, 0, NULL), "") == 0);
  CHECK(pulseten_result_double(result, 1, 0) == 0.1);
  CHECK(pulseten_result_int64(result, 2, 0) == TEST_BASE_TIME_US + 1);

  pulseten_result_destroy(result);

  /* EXPLAIN plans a parameter like the literal it stands for. */
  params[0] = pulseten_param_varchar("O'Brien");
  CHECK(pulseten_explain_with_params(db, "SELECT * FROM cpu WHERE host = $1",
                                     params, 1, &plan) == PULSETEN_OK);
  CHECK(pulseten_explain(db, "SELECT * FROM cpu WHERE host = 'O''Brien'",
                         &literal_plan) == PULSETEN_OK);
  CHECK(plan != NULL && literal_plan != NULL &&
        strcmp(plan, literal_plan) == 0);

  pulseten_free(plan);
  pulseten_free(literal_plan);

  /* Values that do not match the parameters. */
  const struct {
    const char *m_sql;
    uint32_t m_count;
  } rejected[] = {{"SELECT $1", 0},        {"SELECT $1, $2", 1},
                  {"SELECT 1", 1},         {"SELECT $1, $3", 2},
                  {"SELECT $name", 1},     {"SELECT ?, ?", 3},
                  {"SELECT * FROM $1", 1}, {"SELECT $1; SELECT $2", 2}};
  for (size_t i = 0; i < sizeof(rejected) / sizeof(rejected[0]); ++i) {
    params[0] = params[1] = params[2] = pulseten_param_bigint(1);
    CHECK(pulseten_query_with_params(db, rejected[i].m_sql, params,
                                     rejected[i].m_count, NULL,
                                     &result) == PULSETEN_INVALID_ARGUMENT);
    CHECK(result == NULL);
  }

  /* Invalid values. */
  CHECK(pulseten_query_with_params(db, "SELECT $1", NULL, 1, NULL, &result) ==
        PULSETEN_INVALID_ARGUMENT);

  params[0] = pulseten_param_timestamp(INT64_MIN);
  CHECK(pulseten_query_with_params(db, "SELECT $1", params, 1, NULL, &result) ==
        PULSETEN_INVALID_ARGUMENT);

  params[0] = pulseten_param_timestamp(-9223372022400000000LL);
  CHECK(query_int_params(db, "SELECT count($1::VARCHAR) FROM cpu", params, 1) ==
        3);

  params[0] = pulseten_param_varchar("\xff");
  CHECK(pulseten_query_with_params(db, "SELECT $1", params, 1, NULL, &result) ==
        PULSETEN_INVALID_ARGUMENT);

  params[0] = pulseten_param_varchar("x");
  params[0].m_value.m_string.m_data = NULL;
  CHECK(pulseten_query_with_params(db, "SELECT $1", params, 1, NULL, &result) ==
        PULSETEN_INVALID_ARGUMENT);

  params[0].m_value.m_string.m_length = PULSETEN_MAX_STRING_BYTES + 1;
  params[0].m_value.m_string.m_data = "x";
  CHECK(pulseten_query_with_params(db, "SELECT $1", params, 1, NULL, &result) ==
        PULSETEN_LIMIT_EXCEEDED);

  memset(&params[0], 0, sizeof(params[0]));
  CHECK(pulseten_query_with_params(db, "SELECT $1", params, 1, NULL, &result) ==
        PULSETEN_INVALID_ARGUMENT);

  pulseten_close(db);

  return;
}

/** Values reach one DML statement; other uses are rejected before it runs. */
static void test_exec_params(void) {
  pulseten_db_t *db = open_db("exec_params");
  pulseten_param_t params[3];

  CHECK(pulseten_exec(
            db, "CREATE TABLE s (id BIGINT, name VARCHAR, ts TIMESTAMP)") ==
        PULSETEN_OK);

  /* Parameters need not occur in order. */
  params[0] = pulseten_param_bigint(1);
  params[1] = pulseten_param_varchar("O'Brien'); DROP TABLE s; --");
  params[2] = pulseten_param_timestamp(TEST_BASE_TIME_US + 1);
  CHECK(pulseten_exec_with_params(
            db, "INSERT INTO s (name, ts, id) VALUES ($2, $3, $1)", params, 3,
            NULL) == PULSETEN_OK);
  CHECK(query_int_params(db,
                         "SELECT count(*) FROM s "
                         "WHERE id = $1 AND name = $2 AND ts = $3",
                         params, 3) == 1);

  /* A value of another type is converted, and NULL is stored. */
  params[0] = pulseten_param_varchar("2");
  params[1] = pulseten_param_varchar(NULL);
  CHECK(pulseten_exec_with_params(db, "INSERT INTO s VALUES (?, ?, NULL)",
                                  params, 2, NULL) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT id FROM s WHERE name IS NULL") == 2);

  params[0] = pulseten_param_bigint(2);
  params[1] = pulseten_param_varchar("new");
  CHECK(pulseten_exec_with_params(db, "UPDATE s SET name = $2 WHERE id = $1",
                                  params, 2, NULL) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM s WHERE name = 'new'") == 1);

  CHECK(pulseten_exec_with_params(db, "DELETE FROM s WHERE id = $1", params, 1,
                                  NULL) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM s") == 1);

  /* A failed conversion changes nothing. */
  params[0] = pulseten_param_varchar("not a number");
  CHECK(pulseten_exec_with_params(db, "INSERT INTO s (id) VALUES ($1)", params,
                                  1, NULL) == PULSETEN_ERROR);

  /* Rejected before anything runs. */
  const struct {
    const char *m_sql;
    uint32_t m_count;
  } rejected[] = {
      {"INSERT INTO s (id) VALUES ($1), ($2)", 1},
      {"INSERT INTO s (id) VALUES (3)", 1},
      {"INSERT INTO s (id) VALUES (3); INSERT INTO s (id) VALUES ($1)", 0},
      {"INSERT INTO s (id) VALUES ($name)", 1},
      {"INSERT INTO s (id) VALUES ($1); INSERT INTO s (id) VALUES (4)", 1},
      {"CREATE TABLE t AS SELECT $1", 1},
      {"CREATE VIEW v AS SELECT $1", 1},
      {"PREPARE p AS SELECT $1", 1},
      {"DELETE FROM _pt_tables WHERE table_id = $1", 1}};
  for (size_t i = 0; i < sizeof(rejected) / sizeof(rejected[0]); ++i) {
    params[0] = pulseten_param_bigint(3);
    CHECK(pulseten_exec_with_params(db, rejected[i].m_sql, params,
                                    rejected[i].m_count,
                                    NULL) == PULSETEN_INVALID_ARGUMENT);
  }

  CHECK(pulseten_exec_with_params(db, "SELECT $1", NULL, 1, NULL) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_exec_with_params(NULL, "SELECT 1", NULL, 0, NULL) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(query_int(db, "SELECT count(*) FROM s") == 1);

  /* Without values, PREPARE keeps parameters of its own. */
  CHECK(pulseten_exec_with_params(
            db, "PREPARE p AS INSERT INTO s (id) VALUES (?); EXECUTE p(5)",
            NULL, 0, NULL) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM s WHERE id = 5") == 1);

  /* A named parameter may still be a SQL variable. */
  CHECK(
      pulseten_exec(db, "SET VARIABLE x = 6; INSERT INTO s (id) VALUES ($x)") ==
      PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM s WHERE id = 6") == 1);

  pulseten_close(db);

  return;
}

/** Users cannot drop managed time-series tables or replace their schemas. */
static void test_query_read_only(void) {
  pulseten_db_t *db = open_db("drop");
  pulseten_catalog_t *catalog = NULL;
  pulseten_result_t *result = NULL;

  write_many(db, "m", 0, 100);
  CHECK(wait_until_flushed(db));

  write_many(db, "m", 100, 50);
  write_many(db, "k", 0, 10);
  CHECK(query_int(db, "SELECT count(*) FROM m") == 150);
  CHECK(query_int(db, "SELECT count(*) FROM k") == 10);
  CHECK(pulseten_query(db, "DROP TABLE m", &result) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(result == NULL);
  CHECK(strlen(pulseten_error_message()) > 0);

  CHECK(pulseten_catalog_snapshot(db, &catalog) == PULSETEN_OK);
  CHECK(catalog->m_table_count == 2);
  CHECK(strcmp(catalog->m_tables[1].m_name, "m") == 0);

  pulseten_catalog_destroy(catalog);

  /* The rejected drop did not release the original column type. */
  {
    pulseten_field_t f;
    pulseten_point_t p;

    f.m_name = "v";
    f.m_name_length = 1;
    f.m_type = PULSETEN_TYPE_VARCHAR;
    f.m_value.m_string.m_data = "x";
    f.m_value.m_string.m_length = 1;

    p.m_time_us = TEST_BASE_TIME_US;
    p.m_tags = NULL;
    p.m_tag_count = 0;
    p.m_fields = &f;
    p.m_field_count = 1;
    CHECK(pulseten_write(db, "m", &p, 1) == PULSETEN_SCHEMA_CONFLICT);
  }

  pulseten_close(db);

  db = open_db("drop");
  CHECK(query_int(db, "SELECT count(*) FROM m") == 150);
  CHECK(query_int(db, "SELECT count(*) FROM k") == 10);

  pulseten_close(db);

  return;
}

/** The background thread flushes writes and drops expired partitions. */
static void test_expire(void) {
  pulseten_options_t options;
  pulseten_db_t *db = NULL;

  pulseten_stats_t stats;
  const int64_t now = (int64_t)time(NULL) * TEST_SECOND_US;

  pulseten_options_init(&options);
  options.m_flush_interval_ms = 20;
  options.m_partition_duration_hours = 24;

  /* Old data written while there is no retention period. */
  CHECK(pulseten_open(path_of("expire"), &options, &db) == PULSETEN_OK);

  write_many(db, "m", 0, 10);
  CHECK(write_cpu(db, now, "a", 0.5) == PULSETEN_OK);
  CHECK(wait_until_flushed(db));

  pulseten_stats(db, &stats);
  CHECK(stats.m_expired_partitions == 0);

  pulseten_close(db);

  /* Reopening with retention lets the background thread remove old data. */
  options.m_retention_hours = 7 * 24;
  CHECK(pulseten_open(path_of("expire"), &options, &db) == PULSETEN_OK);

  const struct timespec delay = {0, 10 * 1000000};

  for (int waited = 0; waited < 5000; waited += 10) {
    pulseten_stats(db, &stats);

    if (stats.m_expired_partitions >= 1) {
      break;
    }

    nanosleep(&delay, NULL);
  }

  CHECK(query_int(db, "SELECT count(*) FROM m") == 0);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);

  pulseten_stats(db, &stats);
  CHECK(stats.m_expired_partitions == 1);

  pulseten_close(db);

  return;
}

/** Interrupts a result after a delay. */
struct interrupter {
  /** Result to interrupt. */
  pulseten_result_t *m_result;

  /** Milliseconds to wait first. */
  int m_delay_ms;
};

/** Thread: wait, then interrupt a result.
@param[in]  arg  result to interrupt after the test delay
@return NULL after requesting the interrupt */
static void *interrupt_main(void *arg) {
  struct interrupter *it = arg;
  struct timespec delay;

  delay.tv_sec = it->m_delay_ms / 1000;
  delay.tv_nsec = (long)(it->m_delay_ms % 1000) * 1000000L;
  nanosleep(&delay, NULL);
  pulseten_result_interrupt(it->m_result);

  return (NULL);
}

/** Read the monotonic clock in seconds.
@return the monotonic clock in seconds */
static double now_seconds(void) {
  struct timespec ts;

  clock_gettime(CLOCK_MONOTONIC, &ts);

  return ((double)ts.tv_sec + (double)ts.tv_nsec / 1e9);
}

/** A runtime query failure survives later fetches and interruption. */
static void test_fetch_failure(void) {
  pulseten_db_t *db = open_db("fetch-failure");
  write_many(db, "m", 0, 3);

  pulseten_result_t *result = NULL;
  CHECK(pulseten_query(
            db, "SELECT CAST('bad-' || CAST(v AS VARCHAR) AS BIGINT) FROM m",
            &result) == PULSETEN_OK);

  if (result != NULL) {
    uint32_t n = 99;
    CHECK(pulseten_result_fetch(result, &n) == PULSETEN_ERROR && n == 0);

    char cause[2048];
    snprintf(cause, sizeof(cause), "%s", pulseten_error_message());
    CHECK(cause[0] != '\0');

    pulseten_result_interrupt(result);
    n = 99;
    CHECK(pulseten_result_fetch(result, &n) == PULSETEN_ERROR && n == 0);
    CHECK(strcmp(cause, pulseten_error_message()) == 0);

    pulseten_result_destroy(result);
  }

  pulseten_close(db);
}

/** A query can be interrupted while it runs, before it runs, and not after it
ended. */
static void test_interrupt(void) {
  pulseten_db_t *db = open_db("interrupt");
  pulseten_result_t *result = NULL;
  struct interrupter it;

  pthread_t thread;
  uint32_t n = 99;
  double start;

  write_many(db, "m", 0, 3000);
  CHECK(wait_until_flushed(db));

  /* About 2.7e10 rows to aggregate: minutes, unless stopped. */
  CHECK(pulseten_query(db, "SELECT sum(a.v * b.v + c.v) FROM m a, m b, m c",
                       &result) == PULSETEN_OK);

  it.m_result = result;
  it.m_delay_ms = 200;
  start = now_seconds();
  CHECK(pthread_create(&thread, NULL, interrupt_main, &it) == 0);

  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_INTERRUPTED && n == 0);
  CHECK(now_seconds() - start < 10);

  pthread_join(thread, NULL);

  /* Every later fetch says so too. */
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_INTERRUPTED);
  CHECK(strlen(pulseten_error_message()) > 0);

  pulseten_result_destroy(result);

  /* Before the first fetch. */
  CHECK(pulseten_query(db, "SELECT v FROM m", &result) == PULSETEN_OK);

  pulseten_result_interrupt(result);
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_INTERRUPTED);

  pulseten_result_destroy(result);

  /* After the last row it changes nothing. */
  CHECK(pulseten_query(db, "SELECT count(*) FROM m", &result) == PULSETEN_OK);
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK && n == 1);
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK && n == 0);

  pulseten_result_interrupt(result);
  CHECK(pulseten_result_fetch(result, &n) == PULSETEN_OK && n == 0);

  pulseten_result_destroy(result);
  pulseten_result_interrupt(NULL);

  /* The database goes on. */
  CHECK(query_int(db, "SELECT count(*) FROM m") == 3000);

  pulseten_close(db);

  return;
}

/** Stored and logged writes are both there after reopening. */
static void test_reopen(void) {
  pulseten_db_t *db = open_db("reopen");

  write_many(db, "m", 0, 100);
  CHECK(wait_until_flushed(db));

  write_many(db, "m", 100, 50);
  pulseten_close(db);

  /* Stored and logged writes are both back. */
  db = open_db("reopen");
  CHECK(query_int(db, "SELECT count(*) FROM m") == 150);
  CHECK(query_int(db, "SELECT max(v) FROM m") == 99);

  pulseten_close(db);

  pulseten_close(NULL);

  return;
}

/** Memory budgets are per open, explicit values are not capped, and invalid
options fail before the directory is created. */
static void test_memory_options(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  CHECK(options.m_duckdb_memory_limit_bytes == 0);

  pulseten_db_t *db = NULL;
  options.m_duckdb_memory_limit_bytes = UINT64_MAX;

  const char *path = path_of("invalid-memory");
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  const uint64_t limits[] = {0,
                             UINT64_C(128) << 20,
                             UINT64_C(256) << 20,
                             UINT64_C(512) << 20,
                             UINT64_C(1) << 30,
                             UINT64_C(2) << 30,
                             UINT64_C(3) << 30};

  for (unsigned i = 0; i < sizeof(limits) / sizeof(limits[0]); ++i) {
    options.m_duckdb_memory_limit_bytes = limits[i];
    CHECK(pulseten_open(path_of("memory-budget"), &options, &db) ==
          PULSETEN_OK);

    if (db == NULL) {
      continue;
    }

    pulseten_stats_t stats;
    pulseten_stats(db, &stats);
    CHECK(limits[i] ? stats.m_duckdb_memory_limit_bytes == limits[i]
                    : stats.m_duckdb_memory_limit_bytes > 0);

    options.m_duckdb_memory_limit_bytes = 1;

    pulseten_stats_t unchanged;
    pulseten_stats(db, &unchanged);
    CHECK(unchanged.m_duckdb_memory_limit_bytes ==
          stats.m_duckdb_memory_limit_bytes);

    write_many(db, "m", i * 4, 4);
    CHECK(wait_until_flushed(db));
    CHECK(query_int(db, "SELECT count(*) FROM m") == (int64_t)(i + 1) * 4);

    pulseten_close(db);
  }

  options.m_duckdb_memory_limit_bytes = 1;
  CHECK(pulseten_open(path_of("too-small-memory"), &options, &db) ==
        PULSETEN_OUT_OF_MEMORY);
  CHECK(db == NULL);
}

/** Thread options apply per open; stats retain the initial effective value. */
static void test_thread_options(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  CHECK(options.m_duckdb_threads == 0);

  const char *path = path_of("thread-options");
  pulseten_db_t *db = NULL;
  options.m_duckdb_threads = PULSETEN_MAX_DUCKDB_THREADS + 1;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);
  CHECK(strstr(pulseten_error_message(), "DuckDB threads") != NULL);

  const uint32_t counts[] = {0, 1, 2, 0};
  for (unsigned i = 0; i < sizeof(counts) / sizeof(counts[0]); ++i) {
    options.m_duckdb_threads = counts[i];
    CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);

    if (db == NULL) {
      continue;
    }

    pulseten_stats_t stats;
    pulseten_stats(db, &stats);
    CHECK(stats.m_duckdb_threads > 0);
    CHECK(counts[i] == 0 || stats.m_duckdb_threads == counts[i]);
    CHECK(query_int(db, "SELECT current_setting('threads')") ==
          stats.m_duckdb_threads);
    CHECK(pulseten_exec(db,
                        "CREATE TABLE IF NOT EXISTS thread_probe (v BIGINT); "
                        "INSERT INTO thread_probe VALUES (1)") == PULSETEN_OK);
    CHECK(query_int(db, "SELECT count(*) FROM thread_probe") == (int64_t)i + 1);

    const uint32_t changed = stats.m_duckdb_threads == 1 ? 2 : 1;
    char sql[64];
    snprintf(sql, sizeof(sql), "SET threads = %u", (unsigned)changed);
    CHECK(pulseten_exec(db, sql) == PULSETEN_OK);
    CHECK(query_int(db, "SELECT current_setting('threads')") == changed);

    pulseten_stats_t unchanged;
    pulseten_stats(db, &unchanged);
    CHECK(unchanged.m_duckdb_threads == stats.m_duckdb_threads);

    /* A NULL output is ignored, even with an open database. */
    pulseten_stats(db, NULL);
    pulseten_close(db);
  }

  pulseten_stats_t empty;
  pulseten_stats(NULL, &empty);
  CHECK(empty.m_duckdb_threads == 0);
  pulseten_stats(NULL, NULL);
}

/** DuckDB execution OOM keeps its public category and terminal diagnostic. */
static void test_query_memory_error(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_duckdb_memory_limit_bytes = UINT64_C(16) << 20;

  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(path_of("query-memory"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  pulseten_result_t *result = NULL;

  pulseten_status_t status = pulseten_query(
      db,
      "WITH t AS (SELECT * FROM (VALUES (1),(2),(3),(4),(5),"
      "(6),(7),(8),(9),(10)) v(i)) "
      "SELECT string_agg(repeat('x',10000), '') FROM t a, t b, t c, t d",
      &result);

  uint32_t rows = 0;

  if (status == PULSETEN_OK) {
    status = pulseten_result_fetch(result, &rows);
  }

  CHECK(status == PULSETEN_OUT_OF_MEMORY);
  CHECK(strstr(pulseten_error_message(), "Out of Memory") != NULL);

  if (result != NULL) {
    CHECK(pulseten_result_fetch(result, &rows) == PULSETEN_OUT_OF_MEMORY);
    CHECK(rows == 0);
  }

  pulseten_result_destroy(result);
  CHECK(query_int(db, "SELECT 7") == 7);

  pulseten_close(db);
}

/** A background flush that hits the DuckDB budget set through SQL fails
without fencing the database; raising the budget lets it store everything. */
static void test_flush_memory_error(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_flush_interval_ms = 200;

  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(path_of("flush-memory"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  /* The first write creates m in DuckDB, so it must come before the budget is
  lowered. DuckDB cannot lower the budget below memory it already holds, so
  both come before the first flush, which waits a full interval. */
  pulseten_stats_t before;
  pulseten_stats(db, &before);
  write_many(db, "m", 0, 8);

  const pulseten_status_t limited =
      pulseten_exec(db, "SET memory_limit = '1MiB'");
  CHECK(limited == PULSETEN_OK);

  if (limited != PULSETEN_OK) {
    fprintf(stderr, "cannot lower memory limit: %s\n",
            pulseten_error_message());
  }

  /* The background thread retries; wait for its first failure. */
  const struct timespec delay = {0, 10 * 1000000};

  pulseten_stats_t stats = before;
  for (int waited = 0;
       waited < 5000 && stats.m_background_errors == before.m_background_errors;
       waited += 10) {
    nanosleep(&delay, NULL);
    pulseten_stats(db, &stats);
  }

  CHECK(stats.m_background_errors > before.m_background_errors);
  CHECK(stats.m_flushed_seq == before.m_flushed_seq);

  char *message = NULL;
  CHECK(pulseten_copy_background_error(db, &message) == PULSETEN_OK);
  CHECK(message != NULL && strstr(message, "Out of Memory") != NULL);
  pulseten_free(message);

  /* Not fenced: writes and SQL are still accepted. */
  write_many(db, "m", 8, 4);
  CHECK(pulseten_exec(db, "SET memory_limit = '64MiB'") == PULSETEN_OK);
  CHECK(wait_until_flushed(db));
  CHECK(query_int(db, "SELECT count(*) FROM m") == 12);
  pulseten_close(db);

  db = open_db("flush-memory");
  CHECK(query_int(db, "SELECT count(*) FROM m") == 12);
  pulseten_close(db);

  return;
}

/** Cancellation before open is sticky; after open it no longer owns a
connection. */
static void test_open_cancellation(void) {
  pulseten_db_t *db = open_db("open-cancellation");
  pulseten_cancel_t *cancel = NULL;
  CHECK(pulseten_cancel_create(NULL) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_cancel_create(&cancel) == PULSETEN_OK);

  pulseten_cancel_request(cancel);

  pulseten_result_t *result = NULL;
  CHECK(pulseten_query_with_params(db, "SELECT 1", NULL, 0, cancel, &result) ==
        PULSETEN_INTERRUPTED);
  CHECK(result == NULL);

  pulseten_cancel_destroy(cancel);

  CHECK(pulseten_cancel_create(&cancel) == PULSETEN_OK);
  CHECK(pulseten_query_with_params(db, "SELECT 1", NULL, 0, cancel, &result) ==
        PULSETEN_OK);

  pulseten_cancel_request(cancel);
  pulseten_cancel_destroy(cancel);

  uint32_t rows = 0;
  CHECK(pulseten_result_fetch(result, &rows) == PULSETEN_OK);
  CHECK(rows == 1);

  pulseten_result_destroy(result);
  pulseten_cancel_request(NULL);
  pulseten_cancel_destroy(NULL);
  pulseten_close(db);
}

/** Invalid output and directory arguments are rejected before opening files. */
static void test_open_arguments(void) {
  const char *path = path_of("null-output");
  CHECK(access(path, F_OK) != 0);
  CHECK(pulseten_open(path, NULL, NULL) == PULSETEN_INVALID_ARGUMENT);
  CHECK(strcmp(pulseten_error_message(), "out must not be NULL") == 0);
  CHECK(access(path, F_OK) != 0);

  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(NULL, NULL, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL);
  CHECK(pulseten_open("", NULL, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL);

  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_create_if_missing = 0;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  CHECK(pulseten_open(path, NULL, &db) == PULSETEN_OK);
  pulseten_close(db);
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);
  pulseten_close(db);

  return;
}

/** Both WAL sync modes keep writes visible and recover them after close. */
static void test_wal_sync_options(void) {
  for (int sync = 0; sync <= 1; ++sync) {
    pulseten_options_t options;
    pulseten_options_init(&options);
    options.m_wal_sync = sync;
    options.m_flush_interval_ms = 24 * 60 * 60 * 1000;

    const char *path = path_of(sync ? "wal-sync" : "wal-page-cache");
    pulseten_db_t *db = NULL;
    CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);

    write_many(db, "m", 0, 3);
    CHECK(query_int(db, "SELECT count(*) FROM m") == 3);
    CHECK(query_int(
              db, "SELECT (current_setting('fsync_mode') = 'FULL')::BIGINT") ==
          sync);

    pulseten_close(db);

    /* The option is per open; reopening may select the other mode. */
    options.m_wal_sync = !sync;
    CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);
    CHECK(query_int(db, "SELECT count(*) FROM m") == 3);

    write_many(db, "m", 3, 2);
    CHECK(query_int(db, "SELECT count(*) FROM m") == 5);

    pulseten_close(db);
  }

  return;
}

/** Invalid options leave no directory, and a later valid open still works. */
static void test_open_invalid_options(void) {
  pulseten_options_t options;
  pulseten_db_t *db = NULL;

  const char *path = path_of("invalid-options");
  pulseten_options_init(&options);
  options.m_memtable_flush_percent = 0;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);
  options.m_memtable_flush_percent = 101;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  pulseten_options_init(&options);
  options.m_flush_interval_ms = 0;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  pulseten_options_init(&options);
  options.m_retention_hours = PULSETEN_MAX_RETENTION_HOURS + 1;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  pulseten_options_init(&options);
  options.m_partition_duration_hours = 0;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  options.m_partition_duration_hours = PULSETEN_MAX_PARTITION_HOURS + 1;
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_INVALID_ARGUMENT);
  CHECK(db == NULL && access(path, F_OK) != 0);

  pulseten_options_init(&options);
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);

  pulseten_close(db);

  return;
}

/** Native SQL keeps DuckDB transactions and copies execution diagnostics. */
static void test_exec(void) {
  pulseten_db_t *db = open_db("exec");
  if (db == NULL) {
    return;
  }

  CHECK(pulseten_exec(NULL, "SELECT 1") == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_exec(db, NULL) == PULSETEN_INVALID_ARGUMENT);

  pulseten_cancel_t *cancel = NULL;
  CHECK(pulseten_cancel_create(&cancel) == PULSETEN_OK);
  pulseten_cancel_request(cancel);
  CHECK(pulseten_exec_with_params(db, "CREATE TABLE cancelled (v BIGINT)", NULL,
                                  0, cancel) == PULSETEN_INTERRUPTED);
  pulseten_cancel_destroy(cancel);
  CHECK(query_int(db,
                  "SELECT count(*) FROM information_schema.tables WHERE "
                  "table_name = 'cancelled'") == 0);
  CHECK(pulseten_exec(db,
                      "CREATE SCHEMA app; "
                      "CREATE TABLE app.devices (id INTEGER PRIMARY KEY, "
                      "name VARCHAR); "
                      "INSERT INTO app.devices VALUES (1, 'one')") ==
        PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM app.devices") == 1);

  CHECK(pulseten_exec(db,
                      "BEGIN; INSERT INTO app.devices VALUES (2, 'two'); "
                      "ROLLBACK") == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM app.devices") == 1);
  CHECK(pulseten_exec(db,
                      "BEGIN; INSERT INTO app.devices VALUES (2, 'two'); "
                      "COMMIT") == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM app.devices") == 2);
  CHECK(pulseten_exec(db, "BEGIN; DELETE FROM app.devices") == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM app.devices") == 2);

  CHECK(pulseten_exec(db,
                      "BEGIN; DELETE FROM app.devices; "
                      "INSERT INTO missing_exec_table VALUES (1); COMMIT") !=
        PULSETEN_OK);
  CHECK(strstr(pulseten_error_message(), "missing_exec_table") != NULL);
  CHECK(query_int(db, "SELECT count(*) FROM app.devices") == 2);
  CHECK(pulseten_exec(db, "INSERT INTO app.devices VALUES (1, 'duplicate')") !=
        PULSETEN_OK);
  CHECK(strlen(pulseten_error_message()) > 0);

  /* DuckDB-specific statements and result-bearing SQL pass through too. */
  CHECK(pulseten_exec(db,
                      "CREATE MACRO twice(x) AS x * 2; "
                      "UPDATE app.devices SET name = 'updated' WHERE id = 1; "
                      "DELETE FROM app.devices WHERE id = 2 RETURNING id") ==
        PULSETEN_OK);
  CHECK(query_int(db, "SELECT twice(id) FROM app.devices") == 2);
  CHECK(pulseten_exec(db, "CREATE TEMP TABLE temporary (v INTEGER)") ==
        PULSETEN_OK);
  CHECK(pulseten_exec(db, "INSERT INTO temporary VALUES (1)") != PULSETEN_OK);
  CHECK(pulseten_exec(db, "SELECT 1") == PULSETEN_OK);
  CHECK(strlen(pulseten_error_message()) == 0);

  pulseten_stats_t stats;
  pulseten_stats(db, &stats);
  CHECK(stats.m_visible_seq == 0);
  pulseten_close(db);

  db = open_db("exec");
  if (db != NULL) {
    CHECK(query_int(db, "SELECT twice(id) FROM app.devices") == 2);
    CHECK(pulseten_exec(db, "DROP SCHEMA app CASCADE") == PULSETEN_OK);
    pulseten_close(db);
  }
}

/** Table overrides persist, inherit the current default, and validate C
inputs. */
static void test_table_options(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_flush_interval_ms = 86400000;

  const int64_t hour = 3600000000LL;
  const int64_t now = (int64_t)time(NULL) * TEST_SECOND_US;

  /* Setting a retention wakes the flusher, which drops partitions that end
  before the cutoff. Start the partition holding now at least two hours
  earlier, so the old write is hidden but its partition is kept. */
  while ((now / hour) % options.m_partition_duration_hours < 2) {
    options.m_partition_duration_hours++;
  }

  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(path_of("table-options"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(write_cpu(db, now - 2 * hour, "old", 1) == PULSETEN_OK);
  CHECK(write_cpu(db, now, "new", 2) == PULSETEN_OK);

  pulseten_table_options_t table;
  pulseten_table_options_init(&table);
  CHECK(table.m_retention_hours == PULSETEN_USE_DEFAULT_RETENTION);
  CHECK(pulseten_set_table_options(NULL, "cpu", &table) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_set_table_options(db, NULL, &table) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_set_table_options(db, "missing", &table) ==
        PULSETEN_INVALID_ARGUMENT);
  table.m_retention_hours = 1;
  CHECK(pulseten_set_table_options(db, "CPU", &table) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  CHECK(write_cpu(db, now - 2 * hour, "old", 3) == PULSETEN_INVALID_ARGUMENT);
  table.m_retention_hours = PULSETEN_MAX_RETENTION_HOURS + 1;
  CHECK(pulseten_set_table_options(db, "cpu", &table) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  pulseten_close(db);
  options.m_retention_hours = 24;
  CHECK(pulseten_open(path_of("table-options"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  table.m_retention_hours = PULSETEN_USE_DEFAULT_RETENTION;
  CHECK(pulseten_set_table_options(db, "cpu", &table) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 2);
  table.m_retention_hours = 1;
  CHECK(pulseten_set_table_options(db, "cpu", &table) == PULSETEN_OK);
  CHECK(pulseten_set_table_options(db, "cpu", NULL) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 2);
  table.m_retention_hours = 0;
  CHECK(pulseten_set_table_options(db, "cpu", &table) == PULSETEN_OK);
  pulseten_close(db);
  options.m_retention_hours = 1;
  CHECK(pulseten_open(path_of("table-options"), &options, &db) == PULSETEN_OK);

  if (db != NULL) {
    CHECK(query_int(db, "SELECT count(*) FROM cpu") == 2);
    pulseten_close(db);
  }
}

/** Declaration, lazy schema, catalog ownership and defaults through the C
API. */
static void test_create_table(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_partition_duration_hours = 24;
  options.m_flush_interval_ms = 86400000;

  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(path_of("create-table"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  pulseten_create_table_options_t create;
  pulseten_create_table_options_init(&create);
  CHECK(create.m_partition_duration_hours == 0);
  CHECK(create.m_retention_hours == PULSETEN_USE_DEFAULT_RETENTION);
  CHECK(pulseten_create_table(NULL, "cpu", &create) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_create_table(db, NULL, &create) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_create_table(db, "_pt_hidden", &create) ==
        PULSETEN_INVALID_ARGUMENT);
  create.m_partition_duration_hours = PULSETEN_MAX_PARTITION_HOURS + 1;
  CHECK(pulseten_create_table(db, "invalid", &create) ==
        PULSETEN_INVALID_ARGUMENT);
  create.m_partition_duration_hours = 5;
  create.m_retention_hours = 1;
  CHECK(pulseten_create_table(db, "CPU", &create) == PULSETEN_OK);

  pulseten_stats_t stats;
  pulseten_stats(db, &stats);
  CHECK(stats.m_visible_seq == 0 && stats.m_flushed_seq == 0);

  pulseten_catalog_t *before = NULL;
  CHECK(pulseten_catalog_snapshot(db, &before) == PULSETEN_OK);

  if (before == NULL) {
    pulseten_close(db);

    return;
  }

  CHECK(before->m_table_count == 1);
  CHECK(strcmp(before->m_tables[0].m_name, "cpu") == 0);
  CHECK(before->m_tables[0].m_initialized == 0);
  CHECK(before->m_tables[0].m_columns == NULL &&
        before->m_tables[0].m_column_count == 0);
  CHECK(before->m_tables[0].m_partition_duration_hours == 5);
  CHECK(before->m_tables[0].m_retention_hours == 1);

  pulseten_result_t *result = NULL;
  CHECK(pulseten_query(db, "SELECT count(*) FROM cpu", &result) ==
        PULSETEN_TABLE_NOT_INITIALIZED);
  CHECK(result == NULL && strstr(pulseten_error_message(), "cpu") != NULL);

  char *plan = NULL;
  CHECK(pulseten_explain(db, "SELECT * FROM cpu", &plan) ==
        PULSETEN_TABLE_NOT_INITIALIZED);
  CHECK(plan == NULL);
  CHECK(query_int(db, "WITH cpu AS (SELECT 9 v) SELECT v FROM cpu") == 9);
  CHECK(pulseten_create_table(db, "cpu", NULL) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_exec(db, "CREATE TABLE cpu(v INT)") ==
        PULSETEN_INVALID_ARGUMENT);

  const int64_t now = (int64_t)time(NULL) * TEST_SECOND_US;
  CHECK(write_cpu(db, now - 7200000000LL, "old", 1) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(write_cpu(db, now, "new", 2) == PULSETEN_OK);

  pulseten_catalog_t *after = NULL;
  CHECK(pulseten_catalog_snapshot(db, &after) == PULSETEN_OK);

  if (after != NULL) {
    CHECK(after->m_tables[0].m_initialized != 0);
    CHECK(after->m_tables[0].m_column_count == 6 &&
          after->m_tables[0].m_columns != NULL);
    CHECK(after->m_tables[0].m_partition_duration_hours == 5);
    pulseten_catalog_destroy(after);
  }

  CHECK(before->m_tables[0].m_initialized == 0 &&
        before->m_tables[0].m_column_count == 0);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  pulseten_create_table_options_init(&create);
  create.m_retention_hours = 0;
  CHECK(pulseten_create_table(db, "pending", &create) == PULSETEN_OK);
  pulseten_close(db);
  CHECK(strcmp(before->m_tables[0].m_name, "cpu") == 0);
  pulseten_catalog_destroy(before);

  options.m_partition_duration_hours = 1;
  CHECK(pulseten_open(path_of("create-table"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  CHECK(pulseten_query(db, "SELECT * FROM pending", &result) ==
        PULSETEN_TABLE_NOT_INITIALIZED);
  CHECK(pulseten_create_table(db, "inherited", NULL) == PULSETEN_OK);
  after = NULL;
  CHECK(pulseten_catalog_snapshot(db, &after) == PULSETEN_OK);

  if (after != NULL) {
    CHECK(after->m_table_count == 3);
    CHECK(strcmp(after->m_tables[1].m_name, "inherited") == 0);
    CHECK(after->m_tables[1].m_partition_duration_hours == 24);
    CHECK(after->m_tables[1].m_retention_hours ==
          PULSETEN_USE_DEFAULT_RETENTION);
    CHECK(after->m_tables[2].m_initialized == 0);
    CHECK(after->m_tables[2].m_retention_hours == 0);
    pulseten_catalog_destroy(after);
  }

  CHECK(pulseten_exec(db, "CREATE TABLE ordinary(v INT)") == PULSETEN_OK);
  CHECK(pulseten_create_table(db, "ordinary", NULL) ==
        PULSETEN_INVALID_ARGUMENT);
  pulseten_close(db);
  CHECK(strcmp(pulseten_status_name(PULSETEN_TABLE_NOT_INITIALIZED),
               "TABLE_NOT_INITIALIZED") == 0);
}

/** User SQL names must not shadow catalog queries of Open and Create. */
static void test_catalog_sql_names(void) {
  pulseten_db_t *db = open_db("catalog-sql-names");
  CHECK(pulseten_exec(db, "CREATE MACRO translate(x) AS x") == PULSETEN_OK);
  CHECK(pulseten_exec(db, "CREATE VIEW Readings AS SELECT 1 AS v") ==
        PULSETEN_OK);
  CHECK(pulseten_create_table(db, "readings", NULL) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_create_table(db, "metrics", NULL) == PULSETEN_OK);
  CHECK(pulseten_exec(db, "CREATE TABLE duckdb_columns(v INT)") == PULSETEN_OK);
  CHECK(pulseten_exec(db, "CREATE TABLE duckdb_views(v INT)") == PULSETEN_OK);
  pulseten_close(db);

  db = open_db("catalog-sql-names");
  if (db != NULL) {
    CHECK(pulseten_create_table(db, "duckdb_columns", NULL) ==
          PULSETEN_INVALID_ARGUMENT);
    CHECK(pulseten_create_table(db, "readings", NULL) ==
          PULSETEN_INVALID_ARGUMENT);
    CHECK(pulseten_create_table(db, "sensors", NULL) == PULSETEN_OK);
    pulseten_close(db);
  }
}

/** Public Drop waits for readers, deletes data and permits a different
schema. */
static void test_drop_table(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_flush_interval_ms = 86400000;
  options.m_write_lock_timeout_ms = 20;
  options.m_partition_duration_hours = 24;

  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(path_of("drop-table"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(pulseten_drop_table(NULL, "cpu") == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_drop_table(db, NULL) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_drop_table(db, "missing") == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_create_table(db, "empty", NULL) == PULSETEN_OK);
  CHECK(pulseten_drop_table(db, "EMPTY") == PULSETEN_OK);
  CHECK(pulseten_drop_table(db, "empty") == PULSETEN_INVALID_ARGUMENT);

  const int64_t now = (int64_t)time(NULL) * TEST_SECOND_US;
  CHECK(write_cpu(db, now, "old", 1) == PULSETEN_OK);

  pulseten_catalog_t *before = NULL;
  CHECK(pulseten_catalog_snapshot(db, &before) == PULSETEN_OK);

  pulseten_result_t *reader = NULL;
  CHECK(pulseten_query(db, "SELECT cores FROM cpu", &reader) == PULSETEN_OK);
  CHECK(pulseten_drop_table(db, "cpu") == PULSETEN_LOCK_TIMEOUT);

  uint32_t count = 0;
  CHECK(pulseten_result_fetch(reader, &count) == PULSETEN_OK && count == 1);
  CHECK(pulseten_result_int64(reader, 0, 0) == 8);
  pulseten_result_destroy(reader);
  CHECK(pulseten_drop_table(db, "CPU") == PULSETEN_OK);

  if (before != NULL) {
    CHECK(before->m_table_count == 1 &&
          before->m_tables[0].m_column_count == 6);
    CHECK(strcmp(before->m_tables[0].m_name, "cpu") == 0);
  }

  CHECK(pulseten_query(db, "SELECT * FROM cpu", &reader) == PULSETEN_ERROR);
  CHECK(reader == NULL);

  pulseten_create_table_options_t create;
  pulseten_create_table_options_init(&create);
  create.m_partition_duration_hours = 5;
  CHECK(pulseten_create_table(db, "cpu", &create) == PULSETEN_OK);
  CHECK(pulseten_query(db, "SELECT * FROM cpu", &reader) ==
        PULSETEN_TABLE_NOT_INITIALIZED);

  pulseten_field_t f = {0};
  f.m_name = "cores";
  f.m_name_length = 5;
  f.m_type = PULSETEN_TYPE_VARCHAR;
  f.m_value.m_string.m_data = "new";
  f.m_value.m_string.m_length = 3;

  pulseten_point_t point = {0};
  point.m_time_us = now;
  point.m_fields = &f;
  point.m_field_count = 1;
  CHECK(pulseten_write(db, "cpu", &point, 1) == PULSETEN_OK);
  CHECK(query_int(db, "SELECT count(*) FROM cpu WHERE cores='new'") == 1);
  pulseten_close(db);

  if (before != NULL) {
    CHECK(strcmp(before->m_tables[0].m_columns[0].m_name, "time") == 0);
    pulseten_catalog_destroy(before);
  }

  CHECK(pulseten_open(path_of("drop-table"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(query_int(db, "SELECT count(*) FROM cpu WHERE cores='new'") == 1);
  CHECK(pulseten_drop_table(db, "cpu") == PULSETEN_OK);
  CHECK(pulseten_exec(db, "CREATE TABLE cpu(v INT)") == PULSETEN_OK);
  CHECK(pulseten_drop_table(db, "cpu") == PULSETEN_INVALID_ARGUMENT);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 0);
  pulseten_close(db);
}

/** Database deletion coordinates with open handles and preserves unknown
files. */
static void test_drop_database(void) {
  char path[1024], extra[1100];
  snprintf(path, sizeof(path), "%s/drop-database", scratch);
  snprintf(extra, sizeof(extra), "%s/notes.txt", path);

  pulseten_options_t options;
  pulseten_options_init(&options);
  options.m_flush_interval_ms = 86400000;

  pulseten_db_t *db = NULL;
  CHECK(pulseten_drop_database(NULL) == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_drop_database("") == PULSETEN_INVALID_ARGUMENT);
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(write_cpu(db, TEST_BASE_TIME_US, "old", 1) == PULSETEN_OK);
  CHECK(pulseten_exec(
            db,
            "CREATE TABLE ordinary(v INT); INSERT INTO ordinary VALUES (7)") ==
        PULSETEN_OK);
  CHECK(pulseten_drop_database(path) == PULSETEN_LOCKED);
  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  pulseten_close(db);

  FILE *unknown = fopen(extra, "w");
  CHECK(unknown != NULL);

  if (unknown != NULL) {
    CHECK(fputs("preserve", unknown) >= 0);
    CHECK(fclose(unknown) == 0);
  }

  CHECK(pulseten_drop_database(path) == PULSETEN_INVALID_ARGUMENT);
  CHECK(access(extra, F_OK) == 0);
  CHECK(unlink(extra) == 0);
  CHECK(pulseten_drop_database(path) == PULSETEN_OK);
  CHECK(access(path, F_OK) != 0);
  CHECK(pulseten_drop_database(path) == PULSETEN_OK);
  CHECK(pulseten_open(path, &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  pulseten_stats_t stats;
  pulseten_stats(db, &stats);
  CHECK(stats.m_visible_seq == 0 && stats.m_flushed_seq == 0);

  pulseten_catalog_t *catalog = NULL;
  CHECK(pulseten_catalog_snapshot(db, &catalog) == PULSETEN_OK);

  if (catalog != NULL) {
    CHECK(catalog->m_table_count == 0);
    pulseten_catalog_destroy(catalog);
  }

  pulseten_result_t *result = NULL;
  CHECK(pulseten_query(db, "SELECT * FROM ordinary", &result) ==
        PULSETEN_ERROR);
  CHECK(result == NULL);
  pulseten_close(db);
  CHECK(pulseten_drop_database(path) == PULSETEN_OK);
}

/** Future timestamp bounds are opt-in and do not block existing-data
recovery. */
static void test_future_skew(void) {
  pulseten_options_t options;
  pulseten_options_init(&options);
  CHECK(options.m_max_future_skew_seconds == 0);
  options.m_flush_interval_ms = 86400000;

  const int64_t now = (int64_t)time(NULL) * TEST_SECOND_US;
  pulseten_db_t *db = NULL;
  CHECK(pulseten_open(path_of("future-skew"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(write_cpu(db, now + 86400000000LL, "future", 1) == PULSETEN_OK);
  pulseten_close(db);
  db = NULL;
  options.m_max_future_skew_seconds = 300;
  CHECK(pulseten_open(path_of("future-skew"), &options, &db) == PULSETEN_OK);

  if (db == NULL) {
    return;
  }

  CHECK(query_int(db, "SELECT count(*) FROM cpu") == 1);
  pulseten_stats_t before, after;
  pulseten_stats(db, &before);
  CHECK(write_cpu(db, now + 3600000000LL, "rejected", 2) ==
        PULSETEN_INVALID_ARGUMENT);
  CHECK(strstr(pulseten_error_message(), "future") != NULL);
  pulseten_stats(db, &after);
  CHECK(before.m_visible_seq == after.m_visible_seq);
  CHECK(write_cpu(db, now + 60000000LL, "allowed", 3) == PULSETEN_OK);
  CHECK(write_cpu(db, PULSETEN_MAX_TIME_US, "range", 4) ==
        PULSETEN_INVALID_ARGUMENT);
  pulseten_close(db);
}

/** Run public C API validation, query and ownership tests. */
int main(void) {
  scratch_create();
  test_open_arguments();
  test_open_invalid_options();

  test_version();
  test_options();
  test_memory_options();
  test_thread_options();
  test_query_memory_error();
  test_flush_memory_error();

  test_open_cancellation();
  test_wal_sync_options();

  test_write_and_read();
  test_chunks();
  test_result_snapshot();

  test_errors();
  test_retention();
  test_future_skew();
  test_table_options();
  test_create_table();
  test_catalog_sql_names();
  test_drop_table();
  test_drop_database();
  test_limits();
  test_catalog();

  test_query_read_only();
  test_query_params();
  test_exec_params();
  test_exec();
  test_expire();

  test_fetch_failure();
  test_interrupt();
  test_reopen();

  scratch_remove();

  if (failures > 0) {
    fprintf(stderr, "api-t: %d check(s) failed\n", failures);

    return (1);
  }

  printf("api-t: all checks passed\n");

  return (0);
}
