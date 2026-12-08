/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * test_storage_access.h
 *    White-box storage lifecycle checks.
 *
 *-------------------------------------------------------------------------
 */

#ifndef test_storage_access_h
#define test_storage_access_h

#ifndef PT_TESTING
#error "test_storage_access.h requires the PulseTen test library"
#endif

#include "storage.h"
#include "ut.h"

/** Test-only access to storage state and lifecycle. */
class storage_test_access final {
 public:
  storage_test_access() = delete;

  /** Inspect visible rows and bytes awaiting the next flush. */
  static storage::write_counts_t pending_flush(const storage &st) {
    return (storage::write_counts_t{
        st.m_pending_flush.m_rows.load(std::memory_order_relaxed),
        st.m_pending_flush.m_bytes.load(std::memory_order_relaxed)});
  }

  /** Run one wait on a due storage instance before its worker starts. */
  static bool consume_due_notification(storage &st) {
    return (st.flusher_wait(false) &&
            !st.m_flusher_event.wait_for(std::chrono::nanoseconds::zero()));
  }

  /** Observe the row/byte trigger independently of elapsed time. */
  static bool size_flush_due(const storage &st) {
    return (st.m_pending_flush.m_deadline.load(std::memory_order_relaxed) ==
            std::chrono::steady_clock::time_point::min());
  }

  /** Inspect table lock state in concurrency tests. */
  static ut_rwlock &lock(db_table &table) { return (table.m_table_lock); }

  /** Count stable name slots while holding the cache structure lock. */
  static size_t table_slot_count(const storage &st) {
    ut_read_lock<> lock(st.m_tables_mutex);

    return (st.m_tables.size());
  }

  /** Inspect a live slot's claim count under the directory lock. */
  static size_t table_slot_claim_count(const storage &st,
                                       const db_table &table) {
    ut_read_lock<> lock(st.m_tables_mutex);

    return (table.m_slot_claim_count);
  }

  /** Retain each initialized table's immutable schema in name order. */
  static void collect_schemas(const storage &st,
                              std::vector<schema_ref_t> &schemas) {
    schemas.clear();
    ut_read_lock<> lock(st.m_tables_mutex);

    for (const auto &[name, table] : st.m_tables) {
      schema_ref_t schema = table->schema();
      if (schema != nullptr) {
        schemas.push_back(std::move(schema));
      }
    }
  }

  static db_table *find_table_slot(storage &st, const std::string &name) {
    return (st.find_table_slot(name));
  }

  static db_status_t install_table_slot(storage &st, const std::string &name,
                                        db_table *&table) {
    return (st.install_table_slot(name, table));
  }

  static db_status_t acquire_table_slot(storage &st, const std::string &name,
                                        db_table *&table,
                                        db_table_lock_guard &guard) {
    return (st.acquire_table_slot(name, table, guard));
  }

  static db_status_t restore_declared(storage &st, const std::string &name) {
    db_table *table = nullptr;
    return (st.restore_declared(name, table));
  }

  static db_status_t restore_schema(storage &st, const schema_t &schema) {
    db_table *table = nullptr;
    return (st.restore_schema(schema, table));
  }

  static db_status_t restore_write(storage &st, db_table &table, memtable *mt,
                                   batch_seq_t seq, ingest_plan_t &plan,
                                   uint32_t default_partition_hours) {
    uint64_t data_bytes;
    return (st.restore_write(table, mt, seq, plan, default_partition_hours,
                             data_bytes));
  }

  /** Exercise idempotent cleanup without changing the production interface. */
  static void close(storage &st);

  /** Hold the storage transaction lock across test operations. */
  static ut_unique_lock_t lock_flush(storage &st);

  /** Pause publication and new query snapshots for a test. */
  static ut_write_lock<> lock_snapshot(storage &st);

  /** Store test batches without setting up the WAL and memtable. */
  static db_status_t append(storage &st, batch_seq_t base_seq,
                            const storage_write_t *writes, size_t n);

  /** Inspect candidates while the test holds the flush lock. */
  static void collect_expired_partitions(
      storage &st, int64_t now_us, uint32_t default_retention_hours,
      std::vector<storage_partition_key_t> &expired_partitions);

  /** Expire selected partitions while the test holds the flush lock. */
  static db_status_t expire_partitions(
      storage &st,
      const std::vector<storage_partition_key_t> &expired_partitions);
};

#endif /* test_storage_access_h */
