/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * api.cc
 *    The C API of include/pulseten.h, on top of the database.
 *
 * Each function turns its arguments into the database's types, calls the
 * db and turns the result back. Errors are status codes; checked
 * allocations that fail return PULSETEN_OUT_OF_MEMORY. The message of the
 * last failure is kept per thread.
 *
 *-------------------------------------------------------------------------
 */

#include "pulseten.h"

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "db.h"
#include "db_schema.h"
#include "ingest.h"
#include "query.h"
#include "storage.h"
#include "ut.h"

/* The public limits are the ones the layers below enforce. */
static_assert(PULSETEN_MAX_POINTS == INGEST_MAX_POINTS);
static_assert(PULSETEN_MAX_BATCH_DAYS == INGEST_MAX_BATCH_DAYS);
static_assert(PULSETEN_MAX_BATCH_BYTES == INGEST_MAX_BATCH_BYTES);
static_assert(PULSETEN_MAX_STRING_BYTES == INGEST_MAX_STRING_BYTES);
static_assert(PULSETEN_MIN_TIME_US == INGEST_MIN_TIME_US);
static_assert(PULSETEN_MAX_TIME_US == INGEST_MAX_TIME_US);
static_assert(PULSETEN_MAX_COLUMNS == SCHEMA_MAX_COLUMNS);
static_assert(PULSETEN_MAX_NAME_BYTES == SCHEMA_MAX_NAME_BYTES);
static_assert(PULSETEN_MAX_PARTITION_HOURS == STORAGE_MAX_PARTITION_HOURS);
static_assert(PULSETEN_MAX_RETENTION_HOURS == STORAGE_MAX_RETENTION_HOURS);
static_assert(PULSETEN_MAX_CHUNK_ROWS == QUERY_MAX_CHUNK_ROWS);
static_assert(PULSETEN_MAX_DUCKDB_THREADS == PT_DUCKDB_MAX_THREADS);

/* Column kinds and data types cross the API by value. */
static_assert(PULSETEN_COLUMN_TIME == static_cast<int>(column_type_t::TIME));
static_assert(PULSETEN_COLUMN_TAG == static_cast<int>(column_type_t::TAG));
static_assert(PULSETEN_COLUMN_FIELD == static_cast<int>(column_type_t::FIELD));
static_assert(PULSETEN_TYPE_BOOLEAN == static_cast<int>(data_type_t::BOOLEAN));
static_assert(PULSETEN_TYPE_BIGINT == static_cast<int>(data_type_t::BIGINT));
static_assert(PULSETEN_TYPE_DOUBLE == static_cast<int>(data_type_t::DOUBLE));
static_assert(PULSETEN_TYPE_TIMESTAMP ==
              static_cast<int>(data_type_t::TIMESTAMP));
static_assert(PULSETEN_TYPE_VARCHAR == static_cast<int>(data_type_t::VARCHAR));

/** Convert the public opaque handle back to its database instance. */
static db *api_database(pulseten_db_t *handle) {
  return (reinterpret_cast<db *>(handle));
}

/** Build a self-contained C catalog whose arrays and names share one
allocation. */
class api_catalog final : private ut_noncopyable {
 public:
  /** Release a catalog whose ownership has not been transferred. */
  ~api_catalog() { free(m_buffer); }

  /** Copy database metadata into independently owned C arrays and strings. */
  db_status_t init(db &database);

  /** Transfer the completed catalog to the caller. */
  pulseten_catalog_t *release();

 private:
  /** Reserve aligned storage, rejecting size overflow. */
  bool reserve(size_t count, size_t width, size_t alignment, size_t &offset);

  /** Copy a name and advance the position in the owned name storage. */
  static const char *copy_name(char *&position, const std::string &name);

  /** Number of tables in the completed catalog. */
  uint32_t m_table_count{0};

  /** C table views inside the owned allocation. */
  pulseten_table_t *m_tables{nullptr};

  /** Allocation transferred to pulseten_catalog_destroy() by release(). */
  void *m_buffer{nullptr};

  /** Total storage reserved for the catalog, arrays and names. */
  size_t m_bytes{sizeof(pulseten_catalog_t)};
};

/** A query being read chunk by chunk. */
class api_query_result final : private ut_noncopyable {
 public:
  /** Stop the owned database cursor before releasing row buffers. */
  ~api_query_result() { db_cursor::destroy(m_cursor); }

  /** Open the owned database cursor. */
  db_status_t open(db &database, const char *sql, query_cancel *cancel,
                   query_params_t params);

  /** Fetch the next chunk, clearing rows on failure. */
  db_status_t fetch(uint32_t &n_rows);

  /** Count columns fixed while opening. */
  uint32_t column_count() const {
    return (static_cast<uint32_t>(m_cursor->columns().size()));
  }

  /** Return a column name, or NULL for an invalid column. */
  const char *column_name(uint32_t col) const;

  /** Read a public column type, or return zero for an invalid column. */
  pulseten_type_t column_type(uint32_t col) const;

  /** Read a non-NULL cell of either accepted type, or return NULL. */
  const query_value_t *value(uint32_t col, uint32_t row, data_type_t type,
                             data_type_t other) const;

  /** Treat an absent cell as NULL. */
  bool is_null(uint32_t col, uint32_t row) const;

  /** Interrupt the active cursor without modifying the current row buffers. */
  void interrupt() {
    m_cursor->interrupt();

    return;
  }

 private:
  /** Database cursor that produces the chunks. */
  db_cursor *m_cursor{nullptr};

  /** The current chunk. */
  query_rows_t m_rows;
};

/** Public opaque handle; the internal class owns behavior and resources. */
struct pulseten_result_t {
  /** Internal result object; the public header shows only the handle. */
  api_query_result m_result;
};

/** Public cancellation handle owns its synchronized native request state. */
struct pulseten_cancel_t {
  /** Cancellation state used while opening a query. */
  query_cancel m_cancel;
};

/** Message of the last failure on this thread. */
static thread_local char api_error[2048] = {};

/** Translate an internal db status to the public C status.
@return the C status of a database error code */
static pulseten_status_t api_status(dberr_t err) {
  switch (err) {
    case DB_SUCCESS:
      return (PULSETEN_OK);
    case DB_ERROR:
      return (PULSETEN_ERROR);
    case DB_OUT_OF_MEMORY:
      return (PULSETEN_OUT_OF_MEMORY);
    case DB_IO_ERROR:
      return (PULSETEN_IO_ERROR);
    case DB_CORRUPTION:
      return (PULSETEN_CORRUPTION);
    case DB_INVALID_ARGUMENT:
      return (PULSETEN_INVALID_ARGUMENT);
    case DB_FENCED:
      return (PULSETEN_FENCED);
    case DB_LOCKED:
      return (PULSETEN_LOCKED);
    case DB_SCHEMA_CONFLICT:
      return (PULSETEN_SCHEMA_CONFLICT);
    case DB_LIMIT_EXCEEDED:
      return (PULSETEN_LIMIT_EXCEEDED);
    case DB_OUTCOME_UNKNOWN:
      return (PULSETEN_OUTCOME_UNKNOWN);
    case DB_INTERRUPTED:
      return (PULSETEN_INTERRUPTED);
    case DB_TABLE_NOT_INITIALIZED:
      return (PULSETEN_TABLE_NOT_INITIALIZED);
    case DB_LOCK_TIMEOUT:
      return (PULSETEN_LOCK_TIMEOUT);
  }

  return (PULSETEN_ERROR);
}

/** Record the outcome of a call.
@param[in]  status  operation result whose message is copied for this thread
@return the C status */
static pulseten_status_t api_return_status(const db_status_t &status) {
  api_error[0] = '\0';

  if (status.ok()) {
    return (PULSETEN_OK);
  }

  const std::string &message = status.message();
  size_t len = message.size();
  if (len >= sizeof(api_error)) {
    len = sizeof(api_error) - 1;
  }

  memcpy(api_error, message.data(), len);
  api_error[len] = '\0';

  return (api_status(status.code()));
}

/** Record a rejected argument.
@return PULSETEN_INVALID_ARGUMENT, with message recorded for the calling
  thread */
static pulseten_status_t api_invalid_argument(const char *message) {
  return (api_return_status(db_status_t(DB_INVALID_ARGUMENT, message)));
}

/** Return the library version fixed at build time. */
const char *pulseten_version(void) {
  return (PULSETEN_VERSION_STRING);
}

/** Describe the last call returning pulseten_status_t on the calling thread. */
const char *pulseten_error_message(void) {
  return (api_error);
}

/** Return the symbolic name of a public status code. */
const char *pulseten_status_name(pulseten_status_t status) {
  switch (status) {
    case PULSETEN_OK:
      return ("OK");
    case PULSETEN_ERROR:
      return ("ERROR");
    case PULSETEN_INVALID_ARGUMENT:
      return ("INVALID_ARGUMENT");
    case PULSETEN_SCHEMA_CONFLICT:
      return ("SCHEMA_CONFLICT");
    case PULSETEN_LIMIT_EXCEEDED:
      return ("LIMIT_EXCEEDED");
    case PULSETEN_OUT_OF_MEMORY:
      return ("OUT_OF_MEMORY");
    case PULSETEN_IO_ERROR:
      return ("IO_ERROR");
    case PULSETEN_CORRUPTION:
      return ("CORRUPTION");
    case PULSETEN_LOCKED:
      return ("LOCKED");
    case PULSETEN_FENCED:
      return ("FENCED");
    case PULSETEN_OUTCOME_UNKNOWN:
      return ("OUTCOME_UNKNOWN");
    case PULSETEN_INTERRUPTED:
      return ("INTERRUPTED");
    case PULSETEN_TABLE_NOT_INITIALIZED:
      return ("TABLE_NOT_INITIALIZED");
    case PULSETEN_LOCK_TIMEOUT:
      return ("LOCK_TIMEOUT");
  }

  return ("UNKNOWN");
}

/* ---- Opening and closing --------------------------------------------- */

/** Initialize public options from the database defaults. */
void pulseten_options_init(pulseten_options_t *options) {
  const db::options_t defaults;

  options->m_create_if_missing = defaults.m_create_if_missing;
  options->m_flush_interval_ms = defaults.m_flush_interval_ms;
  options->m_write_lock_timeout_ms = defaults.m_write_lock_timeout_ms;
  options->m_memtable_limit_bytes = defaults.m_memtable_limit_bytes;
  options->m_memtable_flush_percent = defaults.m_memtable_flush_percent;
  options->m_wal_file_size_bytes = defaults.m_wal_file_size_bytes;
  options->m_partition_duration_hours = defaults.m_partition_duration_hours;
  options->m_retention_hours = defaults.m_retention_hours;
  options->m_max_future_skew_seconds = defaults.m_max_future_skew_seconds;
  options->m_wal_sync = defaults.m_wal_sync;
  options->m_duckdb_memory_limit_bytes = defaults.m_duckdb_memory_limit_bytes;
  options->m_duckdb_threads = defaults.m_duckdb_threads;

  return;
}

/** Open a database directory, allowing creation when requested. */
pulseten_status_t pulseten_open(const char *dir,
                                const pulseten_options_t *options,
                                pulseten_db_t **out) {
  if (out == nullptr) {
    return (api_invalid_argument("out must not be NULL"));
  }

  *out = nullptr;

  db::options_t db_options;

  if (options != nullptr) {
    db_options.m_create_if_missing = options->m_create_if_missing != 0;
    db_options.m_flush_interval_ms = options->m_flush_interval_ms;
    db_options.m_write_lock_timeout_ms = options->m_write_lock_timeout_ms;
    db_options.m_memtable_limit_bytes = options->m_memtable_limit_bytes;
    db_options.m_memtable_flush_percent = options->m_memtable_flush_percent;
    db_options.m_wal_file_size_bytes = options->m_wal_file_size_bytes;
    db_options.m_partition_duration_hours = options->m_partition_duration_hours;
    db_options.m_retention_hours = options->m_retention_hours;
    db_options.m_max_future_skew_seconds = options->m_max_future_skew_seconds;
    db_options.m_wal_sync = options->m_wal_sync != 0;
    db_options.m_duckdb_memory_limit_bytes =
        options->m_duckdb_memory_limit_bytes;
    db_options.m_duckdb_threads = options->m_duckdb_threads;
  }

  db *database = nullptr;
  if (const db_status_t err = db_open(dir, &db_options, &database); !err.ok()) {
    return (api_return_status(err));
  }

  *out = reinterpret_cast<pulseten_db_t *>(database);

  return (api_return_status(DB_SUCCESS));
}

/** Delete by path while coordinating with all database openers. */
pulseten_status_t pulseten_drop_database(const char *dir) {
  return (api_return_status(db_drop_database(dir)));
}

/** Close a database. */
void pulseten_close(pulseten_db_t *database) {
  db_close(api_database(database));

  return;
}

/** Default declarations inherit the durable duration and Open retention. */
void pulseten_create_table_options_init(
    pulseten_create_table_options_t *options) {
  options->m_partition_duration_hours = 0;
  options->m_retention_hours = PULSETEN_USE_DEFAULT_RETENTION;
}

/** Declare a table independently of its first write. */
pulseten_status_t pulseten_create_table(
    pulseten_db_t *database, const char *name,
    const pulseten_create_table_options_t *options) {
  if (database == nullptr || name == nullptr) {
    return (api_invalid_argument("db and table name must not be NULL"));
  }

  db::create_table_options_t db_options;
  if (options != nullptr) {
    db_options.m_partition_duration_hours = options->m_partition_duration_hours;

    if (options->m_retention_hours != PULSETEN_USE_DEFAULT_RETENTION) {
      db_options.m_retention_hours = options->m_retention_hours;
    }
  }

  return (api_return_status(
      api_database(database)->create_table(name, db_options)));
}

/** Drop managed data through the coordinated flush and catalog transaction. */
pulseten_status_t pulseten_drop_table(pulseten_db_t *database,
                                      const char *name) {
  if (database == nullptr || name == nullptr) {
    return (api_invalid_argument("db and table name must not be NULL"));
  }

  return (api_return_status(api_database(database)->drop_table(name)));
}

/** Start with an inherited retention policy. */
void pulseten_table_options_init(pulseten_table_options_t *options) {
  options->m_retention_hours = PULSETEN_USE_DEFAULT_RETENTION;
}

/** Persist a replacement retention policy for an existing time-series table. */
pulseten_status_t pulseten_set_table_options(
    pulseten_db_t *database, const char *name,
    const pulseten_table_options_t *options) {
  if (database == nullptr || name == nullptr) {
    return (api_invalid_argument("db and table name must not be NULL"));
  }

  db::table_options_t replacement;
  if (options != nullptr &&
      options->m_retention_hours != PULSETEN_USE_DEFAULT_RETENTION) {
    replacement.m_retention_hours = options->m_retention_hours;
  }

  return (api_return_status(
      api_database(database)->set_table_options(name, replacement)));
}

/** Copy a string for the caller, who frees it with pulseten_free().
@param[out]  copy  NUL-terminated copy
@return DB_SUCCESS or DB_OUT_OF_MEMORY */
static db_status_t api_copy_string(const std::string &text, char **copy) {
  char *out = static_cast<char *>(malloc(text.size() + 1));
  if (out == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  memcpy(out, text.c_str(), text.size() + 1);

  *copy = out;

  return (DB_SUCCESS);
}

/* ---- Writing --------------------------------------------------------- */

/** The points of a write, converted from the public types. The points refer
to the tag and field arrays, so all three live until the write returns. */
class api_points final : private ut_noncopyable {
 public:
  /** Validate public points and build their internal array views. */
  db_status_t init(const pulseten_point_t *points, uint32_t n_points);

  /** Return the converted points; valid until this object is destroyed. */
  const ingest_point_t *points() const { return (m_points.data()); }

 private:
  /** Tags of every point, one point after the other. */
  std::vector<ingest_tag_t> m_tags;

  /** Fields of every point, one point after the other. */
  std::vector<ingest_field_t> m_fields;

  /** The points. */
  std::vector<ingest_point_t> m_points;
};

/** Convert one C field into an ingest value. Its length was checked by
api_validate_points().
@return DB_SUCCESS or DB_INVALID_ARGUMENT */
static db_status_t api_convert_field(const pulseten_field_t &src,
                                     ingest_field_t &dst) {
  dst.m_name = src.m_name;
  dst.m_name_length = src.m_name_length;

  switch (src.m_type) {
    case PULSETEN_TYPE_BOOLEAN: {
      /* Treat every nonzero C boolean as true. */
      dst.m_value.m_data_type = data_type_t::BOOLEAN;
      dst.m_value.m_boolean = src.m_value.m_boolean != 0;

      return (DB_SUCCESS);
    }
    case PULSETEN_TYPE_BIGINT: {
      dst.m_value.m_data_type = data_type_t::BIGINT;
      dst.m_value.m_integer = src.m_value.m_integer;

      return (DB_SUCCESS);
    }
    case PULSETEN_TYPE_DOUBLE: {
      dst.m_value.m_data_type = data_type_t::DOUBLE;
      dst.m_value.m_double = src.m_value.m_double;

      return (DB_SUCCESS);
    }
    case PULSETEN_TYPE_VARCHAR: {
      /* Borrow the input bytes until ingest copies them into the batch. */
      dst.m_value.m_data_type = data_type_t::VARCHAR;
      if (src.m_value.m_string.m_data == nullptr &&
          src.m_value.m_string.m_length > 0) {
        return (db_status_t(DB_INVALID_ARGUMENT, "field value is NULL"));
      }

      dst.m_value.m_string = std::string_view(
          src.m_value.m_string.m_data != nullptr ? src.m_value.m_string.m_data
                                                 : "",
          src.m_value.m_string.m_length);

      return (DB_SUCCESS);
    }
    case PULSETEN_TYPE_TIMESTAMP:
      /* A point supplies its timestamp separately from its fields. */
      break;
    case PULSETEN_TYPE_INVALID:
      /* Not a column type; no field may declare it. */
      break;
  }

  return (db_status_t(DB_INVALID_ARGUMENT,
                      "a field must be BOOLEAN, BIGINT, DOUBLE or VARCHAR"));
}

/** Check what the conversion needs, and count the tags and fields: bounded
arrays to allocate and non-NULL arrays to walk. Everything else is checked by
ingest.
@return DB_SUCCESS, DB_LIMIT_EXCEEDED or DB_INVALID_ARGUMENT */
static db_status_t api_validate_points(const pulseten_point_t *points,
                                       uint32_t n_points, size_t &n_tags,
                                       size_t &n_fields) {
  if (n_points > INGEST_MAX_POINTS) {
    return (db_status_t(DB_LIMIT_EXCEEDED,
                        "batch has more than " +
                            std::to_string(INGEST_MAX_POINTS) + " points"));
  }

  n_tags = 0;
  n_fields = 0;

  uint64_t min_bytes = 0;

  for (uint32_t p = 0; p < n_points; ++p) {
    const pulseten_point_t &in = points[p];

    if ((in.m_tag_count > 0 && in.m_tags == nullptr) ||
        (in.m_field_count > 0 && in.m_fields == nullptr)) {
      return (db_status_t(
          DB_INVALID_ARGUMENT,
          "point " + std::to_string(p) + ": tags or fields are NULL"));
    }

    /* Reject impossible counts before inspecting either input array. */
    if (static_cast<uint64_t>(in.m_tag_count) + in.m_field_count >=
        SCHEMA_MAX_COLUMNS) {
      return (db_status_t(DB_LIMIT_EXCEEDED, "point " + std::to_string(p) +
                                                 ": too many tags and fields"));
    }

    n_tags += in.m_tag_count;
    n_fields += in.m_field_count;

    /* Add a lower-bound estimate of this point's bytes. */
    const uint64_t n_values =
        1 + static_cast<uint64_t>(in.m_tag_count) + in.m_field_count;

    min_bytes += INGEST_ESTIMATED_VALUE_BYTES * n_values;

    for (uint32_t t = 0; t < in.m_tag_count; ++t) {
      /* Tag values add string bytes on top of the fixed per-value estimate. */
      const size_t len = in.m_tags[t].m_value_length;
      if (len > INGEST_MAX_STRING_BYTES) {
        return (db_status_t(DB_LIMIT_EXCEEDED, "tag value is too long"));
      }

      min_bytes += len;
    }

    for (uint32_t f = 0; f < in.m_field_count; ++f) {
      const pulseten_field_t &field = in.m_fields[f];
      if (field.m_type == PULSETEN_TYPE_VARCHAR) {
        /* Count string bytes on top of the fixed per-value estimate. */
        const size_t len = field.m_value.m_string.m_length;
        if (len > INGEST_MAX_STRING_BYTES) {
          return (db_status_t(DB_LIMIT_EXCEEDED, "field value is too long"));
        }

        min_bytes += len;
      }
    }

    /* A batch whose lower-bound estimate exceeds the limit cannot fit. */
    if (min_bytes > INGEST_MAX_BATCH_BYTES) {
      return (db_status_t(DB_LIMIT_EXCEEDED,
                          "batch data exceeds " +
                              std::to_string(INGEST_MAX_BATCH_BYTES) +
                              " bytes"));
    }
  }

  return (DB_SUCCESS);
}

/** Convert a batch from the public types to the ones ingest takes.
@param[in]  points  points to convert; NULL only if n_points is 0
@return DB_SUCCESS, DB_LIMIT_EXCEEDED or DB_INVALID_ARGUMENT */
db_status_t api_points::init(const pulseten_point_t *points,
                             uint32_t n_points) {
  size_t n_tags = 0;
  size_t n_fields = 0;

  if (const db_status_t err =
          api_validate_points(points, n_points, n_tags, n_fields);
      !err.ok()) {
    return (err);
  }

  m_tags.resize(n_tags);
  m_fields.resize(n_fields);
  m_points.resize(n_points);

  ingest_tag_t *tag = m_tags.data();
  ingest_field_t *field = m_fields.data();

  for (uint32_t p = 0; p < n_points; ++p) {
    const pulseten_point_t &in = points[p];
    ingest_point_t &out = m_points[p];

    out.m_time_us = in.m_time_us;
    out.m_tags = in.m_tag_count > 0 ? tag : nullptr;
    out.m_tag_count = in.m_tag_count;
    out.m_fields = in.m_field_count > 0 ? field : nullptr;
    out.m_field_count = in.m_field_count;

    for (uint32_t i = 0; i < in.m_tag_count; ++i, ++tag) {
      tag->m_name = in.m_tags[i].m_name;
      tag->m_name_length = in.m_tags[i].m_name_length;
      tag->m_value = in.m_tags[i].m_value;
      tag->m_value_length = in.m_tags[i].m_value_length;
    }

    for (uint32_t i = 0; i < in.m_field_count; ++i, ++field) {
      if (const db_status_t err = api_convert_field(in.m_fields[i], *field);
          !err.ok()) {
        return (err);
      }
    }
  }

  return (DB_SUCCESS);
}

/** Write a batch of points to a table, creating the table and any new
columns. */
pulseten_status_t pulseten_write(pulseten_db_t *database,
                                 const char *table_name,
                                 const pulseten_point_t *points,
                                 uint32_t n_points) {
  if (database == nullptr || table_name == nullptr ||
      (points == nullptr && n_points > 0)) {
    return (api_invalid_argument("db, table and points must not be NULL"));
  }

  api_points converted_points;
  if (const db_status_t err = converted_points.init(points, n_points);
      !err.ok()) {
    /* Return validation or conversion errors before submitting the write. */
    return (api_return_status(err));
  }

  const db_status_t err = api_database(database)->write(
      table_name, strlen(table_name), converted_points.points(), n_points);

  return (api_return_status(err));
}

/* ---- Tables ---------------------------------------------------------- */

/** Account for each C array before allocating its backing storage. */
bool api_catalog::reserve(size_t count, size_t width, size_t alignment,
                          size_t &offset) {
  const size_t maximum = std::numeric_limits<size_t>::max();
  const size_t padding = (alignment - m_bytes % alignment) % alignment;
  if (padding > maximum - m_bytes) {
    return (false);
  }

  m_bytes += padding;
  if (count > (maximum - m_bytes) / width) {
    return (false);
  }

  offset = m_bytes;
  m_bytes += count * width;

  return (true);
}

/** Copy a NUL-terminated name and advance the catalog buffer position. */
const char *api_catalog::copy_name(char *&position, const std::string &name) {
  char *copy = position;
  memcpy(copy, name.c_str(), name.size() + 1);
  position += name.size() + 1;

  return (copy);
}

/** Copy metadata into a C catalog independent of builder and database. */
db_status_t api_catalog::init(db &database) {
  /* Take one snapshot so sizing and copying can run outside the locks. */
  std::vector<db_table_info_t> tables;
  database.collect_tables(tables);

  /* Size one allocation: table array, column arrays, then all names. */
  const schema_t empty;
  size_t table_offset = 0;
  if (!reserve(tables.size(), sizeof(pulseten_table_t),
               alignof(pulseten_table_t), table_offset)) {
    return (DB_OUT_OF_MEMORY);
  }

  std::vector<size_t> column_offsets(tables.size());
  for (size_t t = 0; t < tables.size(); ++t) {
    const schema_t &schema = tables[t].m_schema ? *tables[t].m_schema : empty;
    if (!reserve(schema.m_columns.size(), sizeof(pulseten_column_t),
                 alignof(pulseten_column_t), column_offsets[t])) {
      return (DB_OUT_OF_MEMORY);
    }
  }

  const size_t names_offset = m_bytes;
  size_t unused = 0;
  for (const db_table_info_t &table : tables) {
    if (!reserve(table.m_name.size() + 1, 1, 1, unused)) {
      return (DB_OUT_OF_MEMORY);
    }

    const schema_t &schema = table.m_schema ? *table.m_schema : empty;
    for (const schema_column_t &column : schema.m_columns) {
      if (!reserve(column.m_name.size() + 1, 1, 1, unused)) {
        return (DB_OUT_OF_MEMORY);
      }
    }
  }

  m_buffer = malloc(m_bytes);
  if (m_buffer == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  /* Aligned arrays come first; names follow in the same allocation. */
  unsigned char *buffer = static_cast<unsigned char *>(m_buffer);
  m_table_count = static_cast<uint32_t>(tables.size());
  m_tables = tables.empty()
                 ? nullptr
                 : reinterpret_cast<pulseten_table_t *>(buffer + table_offset);
  char *name = reinterpret_cast<char *>(buffer + names_offset);

  for (size_t t = 0; t < tables.size(); ++t) {
    const db_table_info_t &table = tables[t];
    const schema_t &schema = table.m_schema ? *table.m_schema : empty;
    pulseten_column_t *columns =
        schema.m_columns.empty()
            ? nullptr
            : reinterpret_cast<pulseten_column_t *>(buffer + column_offsets[t]);

    for (size_t c = 0; c < schema.m_columns.size(); ++c) {
      columns[c].m_name = copy_name(name, schema.m_columns[c].m_name);
      columns[c].m_kind = static_cast<pulseten_column_kind_t>(
          schema.m_columns[c].m_column_type);
      columns[c].m_type =
          static_cast<pulseten_type_t>(schema.m_columns[c].m_data_type);
    }

    m_tables[t].m_name = copy_name(name, table.m_name);
    m_tables[t].m_initialized = table.m_schema != nullptr;
    m_tables[t].m_partition_duration_hours = table.m_partition_duration_hours;
    m_tables[t].m_retention_hours =
        table.m_retention_hours.value_or(PULSETEN_USE_DEFAULT_RETENTION);
    m_tables[t].m_column_count = static_cast<uint32_t>(schema.m_columns.size());
    m_tables[t].m_columns = columns;
  }

  ut_a(name == reinterpret_cast<char *>(buffer + m_bytes));

  return (DB_SUCCESS);
}

/** Transfer the completed catalog allocation to the caller. */
pulseten_catalog_t *api_catalog::release() {
  pulseten_catalog_t *catalog = static_cast<pulseten_catalog_t *>(m_buffer);
  catalog->m_table_count = m_table_count;
  catalog->m_tables = m_tables;

  m_buffer = nullptr;
  m_table_count = 0;
  m_tables = nullptr;

  return (catalog);
}

/** Create an owned copy of the database's table schemas. */
pulseten_status_t pulseten_catalog_snapshot(pulseten_db_t *database,
                                            pulseten_catalog_t **out) {
  if (out == nullptr) {
    return (api_invalid_argument("catalog must not be NULL"));
  }

  *out = nullptr;

  if (database == nullptr) {
    return (api_invalid_argument("db must not be NULL"));
  }

  api_catalog catalog;
  if (const db_status_t err = catalog.init(*api_database(database));
      !err.ok()) {
    return (api_return_status(err));
  }

  *out = catalog.release();

  return (api_return_status(DB_SUCCESS));
}

/** Free table and column metadata. */
void pulseten_catalog_destroy(pulseten_catalog_t *catalog) {
  free(catalog);

  return;
}

/* ---- Querying -------------------------------------------------------- */

/** Make a NULL parameter. */
pulseten_param_t pulseten_param_null(void) {
  pulseten_param_t param{};
  param.m_is_null = 1;

  return (param);
}

/** Make a BOOLEAN parameter. */
pulseten_param_t pulseten_param_boolean(int value) {
  pulseten_param_t param{};
  param.m_type = PULSETEN_TYPE_BOOLEAN;
  param.m_value.m_boolean = value;

  return (param);
}

/** Make a BIGINT parameter. */
pulseten_param_t pulseten_param_bigint(int64_t value) {
  pulseten_param_t param{};
  param.m_type = PULSETEN_TYPE_BIGINT;
  param.m_value.m_integer = value;

  return (param);
}

/** Make a DOUBLE parameter. */
pulseten_param_t pulseten_param_double(double value) {
  pulseten_param_t param{};
  param.m_type = PULSETEN_TYPE_DOUBLE;
  param.m_value.m_double = value;

  return (param);
}

/** Make a TIMESTAMP parameter. */
pulseten_param_t pulseten_param_timestamp(int64_t time_us) {
  pulseten_param_t param{};
  param.m_type = PULSETEN_TYPE_TIMESTAMP;
  param.m_value.m_integer = time_us;

  return (param);
}

/** Make a VARCHAR parameter that refers to the caller's string. */
pulseten_param_t pulseten_param_varchar(const char *text) {
  if (text == nullptr) {
    return (pulseten_param_null());
  }

  pulseten_param_t param{};
  param.m_type = PULSETEN_TYPE_VARCHAR;
  param.m_value.m_string.m_data = text;
  param.m_value.m_string.m_length = strlen(text);

  return (param);
}

/** Convert one C parameter, copying its string.
@return DB_SUCCESS, DB_INVALID_ARGUMENT or DB_LIMIT_EXCEEDED */
static db_status_t api_convert_param(const pulseten_param_t &src,
                                     query_param_t &dst) {
  query_value_t &value = dst.m_value;
  if (src.m_is_null != 0) {
    value.m_is_null = true;

    return (DB_SUCCESS);
  }

  value.m_is_null = false;

  switch (src.m_type) {
    case PULSETEN_TYPE_BOOLEAN:
      /* Treat every nonzero C boolean as true. */
      dst.m_data_type = data_type_t::BOOLEAN;
      value.m_boolean = src.m_value.m_boolean != 0;

      return (DB_SUCCESS);
    case PULSETEN_TYPE_BIGINT:
      dst.m_data_type = data_type_t::BIGINT;
      value.m_integer = src.m_value.m_integer;

      return (DB_SUCCESS);
    case PULSETEN_TYPE_DOUBLE:
      dst.m_data_type = data_type_t::DOUBLE;
      value.m_double = src.m_value.m_double;

      return (DB_SUCCESS);
    case PULSETEN_TYPE_TIMESTAMP:
      if (src.m_value.m_integer < QUERY_MIN_PARAM_TIME_US) {
        return (db_status_t(DB_INVALID_ARGUMENT, "time is out of range"));
      }

      dst.m_data_type = data_type_t::TIMESTAMP;
      value.m_integer = src.m_value.m_integer;

      return (DB_SUCCESS);
    case PULSETEN_TYPE_VARCHAR: {
      const char *data = src.m_value.m_string.m_data;
      const size_t len = src.m_value.m_string.m_length;

      if (data == nullptr && len > 0) {
        return (db_status_t(DB_INVALID_ARGUMENT, "string is NULL"));
      }

      if (len > INGEST_MAX_STRING_BYTES) {
        return (db_status_t(DB_LIMIT_EXCEEDED, "string is too long"));
      }

      if (!ingest_validate_utf8(data, len)) {
        return (db_status_t(DB_INVALID_ARGUMENT, "string is not valid UTF-8"));
      }

      dst.m_data_type = data_type_t::VARCHAR;
      value.m_string.assign(data != nullptr ? data : "", len);

      return (DB_SUCCESS);
    }
    case PULSETEN_TYPE_INVALID:
      /* Not a column type; no parameter may declare it. */
      break;
  }

  return (db_status_t(DB_INVALID_ARGUMENT, "unknown type"));
}

/** Convert the parameters of a call.
@return DB_SUCCESS, DB_INVALID_ARGUMENT or DB_LIMIT_EXCEEDED */
static db_status_t api_convert_params(const pulseten_param_t *src,
                                      uint32_t count, query_params_t &dst) {
  if (src == nullptr && count > 0) {
    return (db_status_t(DB_INVALID_ARGUMENT, "params must not be NULL"));
  }

  dst.resize(count);

  for (uint32_t i = 0; i < count; ++i) {
    if (const db_status_t err = api_convert_param(src[i], dst[i]); !err.ok()) {
      return (err.with_context("parameter $" + std::to_string(i + 1)));
    }
  }

  return (DB_SUCCESS);
}

/** Execute SQL and preserve the diagnostic for the calling thread. */
pulseten_status_t pulseten_exec(pulseten_db_t *database, const char *sql) {
  return (pulseten_exec_with_params(database, sql, nullptr, 0, nullptr));
}

/** Execute SQL with parameter values and cancellation attached to its
connection. */
pulseten_status_t pulseten_exec_with_params(pulseten_db_t *database,
                                            const char *sql,
                                            const pulseten_param_t *params,
                                            uint32_t param_count,
                                            pulseten_cancel_t *cancel) {
  if (database == nullptr || sql == nullptr) {
    return (api_invalid_argument("db and sql must not be NULL"));
  }

  query_params_t values;
  if (const db_status_t err = api_convert_params(params, param_count, values);
      !err.ok()) {
    return (api_return_status(err));
  }

  return (api_return_status(api_database(database)->exec(
      sql, cancel != nullptr ? &cancel->m_cancel : nullptr,
      std::move(values))));
}

/** Start a SELECT over one consistent snapshot of every write so far. */
db_status_t api_query_result::open(db &database, const char *sql,
                                   query_cancel *cancel,
                                   query_params_t params) {
  return (
      database.open_cursor(sql, false, &m_cursor, cancel, std::move(params)));
}

/** Start a query without cancellation; see pulseten_query_with_params(). */
pulseten_status_t pulseten_query(pulseten_db_t *database, const char *sql,
                                 pulseten_result_t **out) {
  return (pulseten_query_with_params(database, sql, nullptr, 0, nullptr, out));
}

/** Allocate a request state independently of the query's connection. */
pulseten_status_t pulseten_cancel_create(pulseten_cancel_t **out) {
  if (out == nullptr) {
    return (api_invalid_argument("cancel must not be NULL"));
  }

  *out = ut_new<pulseten_cancel_t>();

  return (api_return_status(*out != nullptr ? DB_SUCCESS : DB_OUT_OF_MEMORY));
}

/** Request cancellation without racing connection destruction. */
void pulseten_cancel_request(pulseten_cancel_t *cancel) {
  if (cancel != nullptr) {
    cancel->m_cancel.request();
  }

  return;
}

/** Release a handle no longer used by an opening query or request thread. */
void pulseten_cancel_destroy(pulseten_cancel_t *cancel) {
  ut_delete(cancel);

  return;
}

/** Start a SELECT with parameter values, with cancellation available before a
result exists. */
pulseten_status_t pulseten_query_with_params(
    pulseten_db_t *database, const char *sql, const pulseten_param_t *params,
    uint32_t param_count, pulseten_cancel_t *cancel, pulseten_result_t **out) {
  if (out == nullptr) {
    return (api_invalid_argument("result must not be NULL"));
  }

  *out = nullptr;

  if (database == nullptr || sql == nullptr) {
    return (api_invalid_argument("db and sql must not be NULL"));
  }

  query_params_t values;
  if (const db_status_t err = api_convert_params(params, param_count, values);
      !err.ok()) {
    return (api_return_status(err));
  }

  pulseten_result_t *result = ut_new<pulseten_result_t>();
  if (result == nullptr) {
    return (api_return_status(DB_OUT_OF_MEMORY));
  }

  if (const db_status_t err = result->m_result.open(
          *api_database(database), sql,
          cancel != nullptr ? &cancel->m_cancel : nullptr, std::move(values));
      !err.ok()) {
    pulseten_result_destroy(result);

    return (api_return_status(err));
  }

  *out = result;

  return (api_return_status(DB_SUCCESS));
}

/** Return the result column count, or zero for a NULL result. */
uint32_t pulseten_result_column_count(pulseten_result_t *result) {
  return (result != nullptr ? result->m_result.column_count() : 0);
}

/** Return a column name, or NULL if the index is invalid. */
const char *api_query_result::column_name(uint32_t col) const {
  const std::vector<query_column_t> &columns = m_cursor->columns();
  if (col >= columns.size()) {
    return (nullptr);
  }

  return (columns[col].m_name.c_str());
}

/** Expose a result column name through the C API. */
const char *pulseten_result_column_name(pulseten_result_t *result,
                                        uint32_t col) {
  return (result != nullptr ? result->m_result.column_name(col) : nullptr);
}

/** Convert a result column's data type to its public C representation. */
pulseten_type_t api_query_result::column_type(uint32_t col) const {
  const std::vector<query_column_t> &columns = m_cursor->columns();
  if (col >= columns.size()) {
    return (PULSETEN_TYPE_INVALID);
  }

  return (static_cast<pulseten_type_t>(columns[col].m_data_type));
}

/** Expose a result column's data type through the C API. */
pulseten_type_t pulseten_result_column_type(pulseten_result_t *result,
                                            uint32_t col) {
  return (result != nullptr ? result->m_result.column_type(col)
                            : PULSETEN_TYPE_INVALID);
}

/** Read the next chunk of rows, replacing the previous one. */
db_status_t api_query_result::fetch(uint32_t &n_rows) {
  const db_status_t err = m_cursor->fetch(m_rows);
  n_rows = static_cast<uint32_t>(m_rows.size());

  return (err);
}

/** Fetch the next result chunk and record its status for the calling thread. */
pulseten_status_t pulseten_result_fetch(pulseten_result_t *result,
                                        uint32_t *n_rows) {
  if (n_rows != nullptr) {
    *n_rows = 0;
  }

  if (result == nullptr || n_rows == nullptr) {
    return (api_invalid_argument("result and n_rows must not be NULL"));
  }

  return (api_return_status(result->m_result.fetch(*n_rows)));
}

/** Find a non-NULL value of either accepted type in the current chunk.
@param[in]  col     zero-based result column index
@param[in]  row     zero-based row index in the current chunk
@return the value at (col, row) of the current chunk if it exists, is not NULL
  and the column has one of two types; else NULL */
const query_value_t *api_query_result::value(uint32_t col, uint32_t row,
                                             data_type_t type,
                                             data_type_t other) const {
  const std::vector<query_column_t> &columns = m_cursor->columns();
  if (row >= m_rows.size() || col >= columns.size()) {
    return (nullptr);
  }

  const data_type_t col_type = columns[col].m_data_type;
  if (col_type != type && col_type != other) {
    return (nullptr);
  }

  const query_value_t &v = m_rows[row][col];

  return (v.m_is_null ? nullptr : &v);
}

/** Treat an out-of-range cell as NULL. */
bool api_query_result::is_null(uint32_t col, uint32_t row) const {
  const std::vector<query_column_t> &columns = m_cursor->columns();
  if (row >= m_rows.size() || col >= columns.size()) {
    return (true);
  }

  return (m_rows[row][col].m_is_null);
}

/** Check whether a result cell is NULL or unavailable. */
int pulseten_result_is_null(pulseten_result_t *result, uint32_t col,
                            uint32_t row) {
  return (result != nullptr ? result->m_result.is_null(col, row) : true);
}

/** Read a BOOLEAN cell; return zero for NULL or an incompatible cell. */
int pulseten_result_bool(pulseten_result_t *result, uint32_t col,
                         uint32_t row) {
  const query_value_t *v =
      (result != nullptr
           ? result->m_result.value(col, row, data_type_t::BOOLEAN,
                                    data_type_t::BOOLEAN)
           : nullptr);

  return (v != nullptr && v->m_boolean ? 1 : 0);
}

/** Read a BIGINT or TIMESTAMP cell; return zero if unavailable. */
int64_t pulseten_result_int64(pulseten_result_t *result, uint32_t col,
                              uint32_t row) {
  const query_value_t *v =
      (result != nullptr ? result->m_result.value(col, row, data_type_t::BIGINT,
                                                  data_type_t::TIMESTAMP)
                         : nullptr);

  return (v != nullptr ? v->m_integer : 0);
}

/** Read a DOUBLE cell; return zero for NULL or an incompatible cell. */
double pulseten_result_double(pulseten_result_t *result, uint32_t col,
                              uint32_t row) {
  const query_value_t *v =
      (result != nullptr ? result->m_result.value(col, row, data_type_t::DOUBLE,
                                                  data_type_t::DOUBLE)
                         : nullptr);

  return (v != nullptr ? v->m_double : 0);
}

/** Return a VARCHAR cell and its byte length; valid until the next fetch or
close. */
const char *pulseten_result_varchar(pulseten_result_t *result, uint32_t col,
                                    uint32_t row, size_t *len) {
  const query_value_t *v =
      (result != nullptr
           ? result->m_result.value(col, row, data_type_t::VARCHAR,
                                    data_type_t::VARCHAR)
           : nullptr);

  if (len != nullptr) {
    *len = v != nullptr ? v->m_string.size() : 0;
  }

  return (v != nullptr ? v->m_string.c_str() : nullptr);
}

/** Request interruption of an active query from another thread. */
void pulseten_result_interrupt(pulseten_result_t *result) {
  if (result != nullptr) {
    result->m_result.interrupt();
  }

  return;
}

/** Release a result and its cursor; NULL is accepted. */
void pulseten_result_destroy(pulseten_result_t *result) {
  if (result == nullptr) {
    return;
  }

  ut_delete(result);

  return;
}

/** Copy a query plan into caller-owned memory. */
pulseten_status_t pulseten_explain(pulseten_db_t *database, const char *sql,
                                   char **plan) {
  return (pulseten_explain_with_params(database, sql, nullptr, 0, plan));
}

/** Copy the plan of a SELECT with parameter values. */
pulseten_status_t pulseten_explain_with_params(pulseten_db_t *database,
                                               const char *sql,
                                               const pulseten_param_t *params,
                                               uint32_t param_count,
                                               char **plan) {
  if (plan == nullptr) {
    return (api_invalid_argument("plan must not be NULL"));
  }

  *plan = nullptr;

  if (database == nullptr || sql == nullptr) {
    return (api_invalid_argument("db and sql must not be NULL"));
  }

  query_params_t values;
  if (const db_status_t err = api_convert_params(params, param_count, values);
      !err.ok()) {
    return (api_return_status(err));
  }

  std::string text;
  if (const db_status_t err =
          api_database(database)->explain(sql, text, std::move(values));
      !err.ok()) {
    return (api_return_status(err));
  }

  return (api_return_status(api_copy_string(text, plan)));
}

/** Read the message of the latest failed background flush, WAL cleanup or
expiry. */
pulseten_status_t pulseten_copy_background_error(pulseten_db_t *database,
                                                 char **message) {
  if (message == nullptr) {
    return (api_invalid_argument("message must not be NULL"));
  }

  *message = nullptr;

  if (database == nullptr) {
    return (api_invalid_argument("db must not be NULL"));
  }

  const db_status_t background = api_database(database)->background_status();
  const std::string &text = background.message();

  if (text.empty()) {
    return (api_return_status(DB_SUCCESS));
  }

  return (api_return_status(api_copy_string(text, message)));
}

/** Release memory returned by the C API. */
void pulseten_free(void *p) {
  free(p);

  return;
}

/* ---- Statistics ------------------------------------------------------ */

/** Copy database counters into their public C representation. */
void pulseten_stats(pulseten_db_t *database, pulseten_stats_t *stats) {
  if (stats == nullptr) {
    return;
  }

  memset(stats, 0, sizeof(*stats));

  if (database != nullptr) {
    db::stats_t db_stats;

    api_database(database)->stats(db_stats);

    stats->m_flushed_seq = db_stats.m_flushed_seq;
    stats->m_visible_seq = db_stats.m_visible_seq;
    stats->m_memtable_bytes = db_stats.m_memtable_bytes;
    stats->m_wal_file_count = db_stats.m_wal_file_count;
    stats->m_background_flushes = db_stats.m_background_flushes;
    stats->m_background_errors = db_stats.m_background_errors;
    stats->m_throttled_writes = db_stats.m_throttled_writes;
    stats->m_expired_partitions = db_stats.m_expired_partitions;
    stats->m_duckdb_memory_limit_bytes = db_stats.m_duckdb_memory_limit_bytes;
    stats->m_duckdb_threads = db_stats.m_duckdb_threads;
  }

  return;
}
