/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * test_memtable.h
 *    Helpers for tests that read the memtable directly.
 *
 *-------------------------------------------------------------------------
 */

#ifndef test_memtable_h
#define test_memtable_h

#include <map>
#include <string>
#include <vector>

#include "db_schema.h"
#include "db_table.h"
#include "memtable.h"
#include "storage.h"
#include "test_storage_access.h"
#include "test_util.h"
#include "ut.h"

/** Resolve snapshot versions through the database-owned table directory. */
static inline std::vector<schema_ref_t> snapshot_schemas(
    const memtable::snapshot_t &snapshot, const storage &tables) {
  std::vector<schema_ref_t> current;
  storage_test_access::collect_schemas(tables, current);

  std::vector<std::string> names;

  for (const schema_ref_t &schema : current) {
    names.push_back(schema->m_name);
  }

  std::map<std::string, schema_version_t> versions;
  snapshot.m_memtable->schema_versions(snapshot, names, versions);

  std::vector<schema_ref_t> schemas;

  for (const auto &[name, version] : versions) {
    schemas.push_back(tables.find_table(name)->schema(version));
  }

  return (schemas);
}

/** Read one table's schema within the protected interval. */
static inline schema_ref_t snapshot_schema(const memtable::snapshot_t &snapshot,
                                           const storage &tables,
                                           const std::string &name) {
  std::map<std::string, schema_version_t> versions;
  snapshot.m_memtable->schema_versions(snapshot, {name}, versions);

  return (versions.empty()
              ? nullptr
              : tables.find_table(name)->schema(versions.at(name)));
}

/** A standalone test owns its table directory separately from its memtable.
Production uses the same storage reservation and version-resolution paths. */
class test_memtable final : private ut_noncopyable {
 public:
  typedef memtable::snapshot_t snapshot_t;
  typedef memtable::stats_t stats_t;

  /** Create independent table metadata and batch storage for a test. */
  static db_status_t create(batch_seq_t seq, uint64_t limit,
                            test_memtable **out) {
    *out = nullptr;
    test_memtable *test = ut_new<test_memtable>();
    if (test == nullptr) {
      return (DB_OUT_OF_MEMORY);
    }

    const db_status_t err = memtable::create(seq, limit, &test->m_memtable);
    if (!err.ok()) {
      ut_delete(test);

      return (err);
    }

    *out = test;

    return (DB_SUCCESS);
  }

  /** Destroy batches before the fixture's schema directory is released. */
  ~test_memtable() { memtable::destroy(m_memtable); }

  /** Delete a memtable fixture; NULL is accepted. */
  static void destroy(test_memtable *mt) { ut_delete(mt); }

  /** Return the underlying memtable. */
  operator memtable &() { return (*m_memtable); }

  /** Return the schema directory associated with this memtable. */
  const storage &tables() const { return (m_storage); }

  /** Retain a table's current schema, or return NULL if absent. */
  schema_ref_t find_schema(const std::string &name) const {
    const db_table *table = m_storage.find_table(name);

    return (table == nullptr ? nullptr : table->schema());
  }

  /** Restore a schema in the fixture's table directory. */
  db_status_t restore_schema(const schema_t &schema) {
    return (storage_test_access::restore_schema(m_storage, schema));
  }

  /** Retain the current schema of every initialized table. */
  void collect_schemas(std::vector<schema_ref_t> &schemas) const {
    storage_test_access::collect_schemas(m_storage, schemas);
  }

  /** Reserve a batch together with its table-owned schema version. */
  db_status_t reserve(batch_seq_t seq, ingest_plan_t &plan) {
    db_table *table = nullptr;
    if (const db_status_t err = storage_test_access::find_or_create_table(
            m_storage, plan.m_batch.m_table_name, table);
        !err.ok()) {
      return (err);
    }

    return (storage_test_access::restore_write(
        m_storage, *table, m_memtable, seq, plan,
        STORAGE_DEFAULT_PARTITION_HOURS));
  }

  /** Make the reserved prefix visible through the given sequence. */
  void publish(batch_seq_t seq) { m_memtable->publish(seq); }

  /** Mark the prefix as flushed and reclaim batches not pinned by snapshots. */
  void retire(batch_seq_t seq) { m_memtable->retire(seq); }

  /** Read the underlying memtable's sequence and memory counters. */
  void stats(stats_t &out) { m_memtable->stats(out); }

  /** Check whether the memtable is below its capacity threshold. */
  bool has_space() { return (m_memtable->has_space()); }

  /** Collect visible batches that have not yet been flushed. */
  batch_seq_t collect_unflushed(std::vector<const batch_t *> &entries) {
    return (m_memtable->collect_unflushed(entries));
  }

  /** Pin the currently visible, unflushed batches. */
  void pin_snapshot(snapshot_t &snapshot) {
    m_memtable->pin_snapshot(snapshot);
  }

  /** Release a pinned interval and allow its batches to be reclaimed. */
  void release_snapshot(snapshot_t &snapshot) {
    m_memtable->release_snapshot(snapshot);
  }

  /** Resolve schema versions for the requested tables in a snapshot. */
  void snapshot_schemas(const snapshot_t &snapshot,
                        const std::vector<std::string> &names,
                        std::vector<schema_ref_t> &schemas) {
    std::map<std::string, schema_version_t> versions;
    m_memtable->schema_versions(snapshot, names, versions);
    schemas.clear();

    for (const auto &[name, version] : versions) {
      schemas.push_back(m_storage.find_table(name)->schema(version));
    }
  }

  /** Read a bounded set of a table's batches from a pinned interval. */
  size_t scan_batches(const snapshot_t &snapshot, const std::string &name,
                      batch_seq_t &seq, const batch_t **out, size_t capacity) {
    return (m_memtable->scan_batches(snapshot, name, seq, out, capacity));
  }

 private:
  /** Own schema versions before and after individual batches are retired. */
  storage m_storage;

  /** Batch storage, destroyed before the table directory. */
  memtable *m_memtable{nullptr};
};

/** Resolve a snapshot's schemas through the fixture's table directory. */
static inline std::vector<schema_ref_t> snapshot_schemas(
    const test_memtable &mt, const memtable::snapshot_t &snapshot) {
  return (snapshot_schemas(snapshot, mt.tables()));
}

/** Resolve one table's schema at the snapshot boundary. */
static inline schema_ref_t snapshot_schema(const test_memtable &mt,
                                           const memtable::snapshot_t &snapshot,
                                           const std::string &name) {
  return (snapshot_schema(snapshot, mt.tables(), name));
}

/** Read a table through the same bounded interval access as the scanner.
@return batch pointers valid until the snapshot is released */
static inline std::vector<const batch_t *> snapshot_batches(
    const memtable::snapshot_t &snapshot, const std::string &table_name) {
  std::vector<const batch_t *> result;
  batch_seq_t seq = snapshot.m_flushed_seq;

  while (seq < snapshot.m_visible_seq) {
    const batch_t *batches[7];
    const size_t count =
        snapshot.m_memtable->scan_batches(snapshot, table_name, seq, batches,
                                          sizeof(batches) / sizeof(batches[0]));
    result.insert(result.end(), batches, batches + count);
  }

  return (result);
}

#endif /* test_memtable_h */
