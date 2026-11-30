/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * test_db_access.cc
 *    Database test access, kept outside production objects.
 *
 *-------------------------------------------------------------------------
 */

#include "test_db_access.h"

#include "test_storage_access.h"
#include "ut.h"

/** Return the database's memtable. */
memtable &db_test_access::memtable_handle(db &database) {
  return (*database.m_storage->m_memtable);
}

/** Return the database's storage. */
storage &db_test_access::storage_handle(db &database) {
  return (*database.m_storage);
}

/** Retain the schemas so tests can check them after later writes or close. */
void db_test_access::collect_schemas(db &database,
                                     std::vector<schema_ref_t> &schemas) {
  storage_test_access::collect_schemas(*database.m_storage, schemas);
}

/** Coordinate namespace wait deadlines without a long-running SQL fixture. */
ut_rwlock &db_test_access::namespace_lock(db &database) {
  return (database.m_namespace_lock);
}

/** Wake background maintenance. */
void db_test_access::wake_flusher(db &database) {
  database.m_storage->m_flusher_event.set();

  return;
}

/** Inspect the WAL groups selected by database leaders. */
void db_test_access::wal_stats(db &database, wal::stats_t &stats) {
  database.m_storage->m_wal->stats(stats);

  return;
}

/** Test-only clock control; ordinary callers rely on background retention. */
db_status_t db_test_access::expire(db &database, int64_t now_us) {
  return (database.m_storage->expire(now_us));
}

/** Run WAL cleanup directly so tests can inspect its result. */
db_status_t db_test_access::purge_wal(db &database) {
  return (database.m_storage->purge_wal());
}

/** Stop background work before a test inspects or injects storage state. */
void db_test_access::stop_flusher(db &database) {
  database.m_storage->stop_flusher();
}
