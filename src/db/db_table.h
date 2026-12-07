/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * db_table.h
 *    Time-series table objects and their S/X locks.
 *
 * storage maps each normalized name to one db_table, created on first use
 * and retained after publication. A slot can be unused, declared without
 * columns, or initialized by a first write.
 *
 * A table's S/X lock orders operations: writes to existing columns and
 * queries take S; adding columns takes X. Each schema version is immutable
 * and is retained for its table incarnation, so batches under an older version
 * remain readable after the table grows.
 *
 *-------------------------------------------------------------------------
 */

#ifndef db_table_h
#define db_table_h

#include <atomic>
#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "db_schema.h"
#include "ut.h"

/** Forward declarations. */
class storage;
class db_table_lock_guard;
class memtable;
struct ingest_plan_t;
class query_cancel;

/** Access required by a table operation. */
enum class db_table_lock_mode_t {
  /** Concurrent access to existing columns. */
  SHARED,

  /** Exclusive access while adding columns. */
  EXCLUSIVE
};

/** Metadata for one table in a catalog snapshot. */
struct db_table_info_t {
  /** Normalized time-series table name. */
  std::string m_name;

  /** Retained immutable schema. NULL until the columns are initialized. */
  schema_ref_t m_schema;

  /** Fixed duration of each partition in hours. */
  uint32_t m_partition_duration_hours{0};

  /** Retention override in hours. An empty value inherits the database
  default. Zero keeps all data. */
  std::optional<uint32_t> m_retention_hours;
};

/** A table object retained until database close once published.
A slot can be unused, declared without columns, or initialized.
An empty schema does not imply that a SQL table exists. */
class db_table final : private ut_noncopyable {
 public:
  /** Retain the current immutable time-series schema.
  @return the schema, or NULL before its columns are initialized */
  schema_ref_t schema() const {
    ut_lock_guard_t lock(m_latest_schema_mutex);

    return (m_latest_schema);
  }

  /** Check whether this slot names a declared or initialized table. */
  bool exists() const { return (m_declared.load() || schema() != nullptr); }

  /** In-memory incarnation of this name; advances after a committed drop. */
  uint64_t generation() const { return (m_generation.load()); }

  /** Resolve a registered schema version; NULL if it is unknown. */
  schema_ref_t schema(schema_version_t version) const;

 private:
  friend class storage;

  /** Guards own the table lock through each operation. */
  friend class db_table_lock_guard;

#ifdef PT_TESTING
  friend class storage_test_access;
#endif /* PT_TESTING */

  /** Check the batch and schema change against the retained schema. */
  static bool validate_plan(const ingest_plan_t &plan, const schema_t *current);

  /** Validate a write and prepare its immutable schema without publishing it.
  Caller serializes writes to this table through acceptance.
  @return DB_SUCCESS, DB_CORRUPTION or DB_OUT_OF_MEMORY */
  db_status_t prepare_schema(const ingest_plan_t &plan,
                             schema_ref_t &out) const;

  /** Reserve the batch and register its immutable schema before WAL I/O. */
  db_status_t reserve_write(memtable *mt, batch_seq_t seq, ingest_plan_t &plan,
                            uint64_t &data_bytes);

  void register_schema(schema_ref_t schema);

  /** Publish the highest registered version under the directory lock.
  Schema writers hold table X through publication; recovery runs alone. */
  void publish_latest_schema();

  /** Replace the latest published schema. The replaced one is released after
  m_latest_schema_mutex, when the parameter is destroyed. */
  void store_latest_schema(schema_ref_t schema);

  /* ================= Table operation serialization ================== */

  /** Serializes operations and schema changes; acquired before write and
  schema mutexes. */
  ut_rwlock m_table_lock;

  /* ======================== Schema versions ========================= */

  /** Protects this group. Never held while entering the memtable. */
  mutable std::mutex m_schema_mutex;

  /** At most SCHEMA_MAX_COLUMNS versions per incarnation; owned references
  remain valid after the table is dropped. */
  std::map<schema_version_t, schema_ref_t> m_versions;

  /* ======================== Published schema ======================== */

  /** Guards m_latest_schema only. A leaf: held just to copy or swap it, since
  libc++ has no std::atomic<std::shared_ptr>. */
  mutable ut_mutex_t m_latest_schema_mutex;

  /** Latest published schema. Readers copy it without a table lock. */
  schema_ref_t m_latest_schema;

  /** Publish a new incarnation only after clearing the previous table state. */
  std::atomic<uint64_t> m_generation{0};

  /** A persisted declaration reserves the name before schema initialization. */
  std::atomic<bool> m_declared{false};

  /** Fixed at declaration, recovery or first write publication. Read under the
  table or directory lock. */
  uint32_t m_partition_duration_hours{0};

  /** Retention override, published under table, storage and directory X. */
  std::optional<uint32_t> m_retention_hours;

  /* ========== Slot claims, protected by storage::m_tables_mutex ========== */

  /** Outstanding guard claims on this slot. The last release reclaims a slot
  that was never declared or published. Installed slots keep a zero count and
  do not participate in claim-based reclamation. */
  size_t m_slot_claim_count{0};
};

/** Own one table lock, shared or exclusive, until release or scope exit.
The table must outlive this guard. Acquisition starts from an empty guard;
changing modes requires releasing it first, then revalidating protected state.
*/
class db_table_lock_guard final : private ut_noncopyable {
 public:
  /** Release the currently held mode. */
  ~db_table_lock_guard() { release(); }

  /** Acquire a table lock, observing database failure and query cancellation.
  No database or table state mutex remains held during the wait.
  @param[in]  cancel      optional request state, alive until acquisition
                          returns
  @param[in]  timeout_ms  wait limit; 0 waits without a deadline
  @return DB_SUCCESS with the lock held; DB_FENCED, DB_INTERRUPTED or
  DB_LOCK_TIMEOUT leaves this guard empty */
  db_status_t acquire(storage *st, db_table &table, db_table_lock_mode_t mode,
                      const query_cancel *cancel = nullptr,
                      uint32_t timeout_ms = 0);

  /** Release the held mode, retaining the slot across an upgrade. */
  void unlock_mode();

  /** Release the held mode; an empty guard needs no action. */
  void release();

  /** Return the locked table, or NULL if no lock is held. */
  db_table *table() const { return (m_table); }

  /** Check whether this guard holds the given table. */
  bool holds(const db_table &table) const { return (m_table == &table); }

  /** Check whether this guard holds an exclusive lock. */
  bool exclusive() const {
    return (m_table != nullptr && m_mode == db_table_lock_mode_t::EXCLUSIVE);
  }

 private:
  /** The directory records slot claims on the guard. */
  friend class storage;

  /** Directory holding this guard's slot claim; NULL without a claim. */
  storage *m_storage{nullptr};

  /** Name of the claimed slot; the map key, stable while the slot lives. */
  const std::string *m_slot_name{nullptr};

  /** Held table; NULL while empty or waiting. */
  db_table *m_table{nullptr};

  /** Mode of the held lock; meaningful only when m_table is non-NULL. */
  db_table_lock_mode_t m_mode{db_table_lock_mode_t::SHARED};
};

#endif /* db_table_h */
