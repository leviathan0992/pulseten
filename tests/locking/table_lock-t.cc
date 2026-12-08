/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * table_lock-t.cc
 *    Tests for table locks: stable table entries, S/X modes and writer
 *    preference, timeouts and cancelled waits, and the lock order of queries
 *    and writes.
 *
 * Covers: src/db/db_table.cc, src/db/db.cc
 *
 *-------------------------------------------------------------------------
 */

#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "db.h"
#include "db_table.h"
#include "test_db.h"
#include "test_db_access.h"
#include "test_fixture.h"
#include "test_point.h"
#include "test_storage.h"
#include "test_storage_access.h"
#include "test_util.h"
#include "ut.h"

/** One guard releases the right mode across reuse and scope exit. */
static void test_table_lock_guard() {
  storage st;
  db_table table;

  {
    db_table_lock_guard lock;
    CHECK(lock.acquire(&st, table, db_table_lock_mode_t::SHARED).ok());
    CHECK(lock.holds(table));
    CHECK(!lock.exclusive());

    {
      db_table_lock_guard reader;
      CHECK(reader.acquire(&st, table, db_table_lock_mode_t::SHARED).ok());
    }

    CHECK(!storage_test_access::lock(table).try_lock());

    lock.release();
    lock.release();
    CHECK(!lock.holds(table));
    CHECK(lock.acquire(&st, table, db_table_lock_mode_t::EXCLUSIVE).ok());
    CHECK(lock.exclusive());
    CHECK(!storage_test_access::lock(table).try_lock_shared());
  }

  db_table_lock_guard reader;
  CHECK(reader.acquire(&st, table, db_table_lock_mode_t::SHARED).ok());

  reader.release();

  {
    db_table_lock_guard writer;
    CHECK(writer.acquire(&st, table, db_table_lock_mode_t::EXCLUSIVE).ok());
  }

  return;
}

/** First users converge on one object; later insertions never invalidate it. */
static void test_concurrent_creation() {
  storage tables;
  const size_t workers = 16;
  std::vector<db_table *> results(workers, nullptr);
  std::vector<std::thread> threads;
  std::atomic<bool> start{false};

  for (size_t i = 0; i < workers; ++i) {
    threads.emplace_back([&, i] {
      while (!start.load()) {
        std::this_thread::yield();
      }

      if (!storage_test_access::install_table_slot(tables, "cpu", results[i])
               .ok()) {
        return;
      }

      for (size_t n = 0; n < 100; ++n) {
        db_table *table = nullptr;
        if (!storage_test_access::install_table_slot(
                 tables, "table_" + std::to_string(i * 100 + n), table)
                 .ok()) {
          results[i] = nullptr;

          return;
        }
      }
    });
  }

  start = true;

  for (std::thread &thread : threads) {
    thread.join();
  }

  CHECK(results[0] != nullptr);

  for (const db_table *table : results) {
    CHECK(table == results[0]);
  }

  CHECK(tables.find_table("cpu") == results[0]);
  CHECK(storage_test_access::table_slot_count(tables) == workers * 100 + 1);

  return;
}

/** A busy table does not prevent lookup of its stable cache entry. */
static void test_shared_lookup() {
  storage tables;
  db_table *original = nullptr;
  CHECK(storage_test_access::install_table_slot(tables, "cpu", original).ok());

  std::atomic<bool> done{false};
  db_table *found = nullptr;

  ut_write_lock<ut_rwlock> held(storage_test_access::lock(*original));
  std::thread lookup([&] {
    done = storage_test_access::install_table_slot(tables, "cpu", found).ok();
  });
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  while (!done.load() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }

  CHECK(done.load());

  held.unlock();
  lookup.join();
  CHECK(found == original);

  return;
}

/** Empty slots remain stable and can later receive a time-series schema. */
static void test_slot_lifetime() {
  storage tables;
  db_table *first = nullptr;
  CHECK(storage_test_access::install_table_slot(tables, "first", first).ok());
  CHECK(first->schema() == nullptr);

  for (size_t i = 0; i < 1000; ++i) {
    db_table *other = nullptr;
    CHECK(storage_test_access::install_table_slot(
              tables, "slot_" + std::to_string(i), other)
              .ok());
  }

  db_table *again = nullptr;
  CHECK(storage_test_access::install_table_slot(tables, "first", again).ok());
  CHECK(again == first);

  schema_t schema;
  schema.m_name = "first";

  schema_column_t time;
  time.m_name = SCHEMA_TIME_COLUMN_NAME;
  time.m_column_type = column_type_t::TIME;
  time.m_data_type = data_type_t::TIMESTAMP;
  schema.m_columns.push_back(time);
  CHECK(storage_test_access::restore_schema(tables, schema).ok());
  CHECK(tables.find_table("first")->schema()->m_name == "first");
  CHECK(storage_test_access::table_slot_count(tables) == 1001);

  return;
}

/** Multiple claims retain a provisional slot until the last guard exits. */
static void test_slot_claim_recycles() {
  storage tables;

  {
    db_table_lock_guard first;
    db_table *table = nullptr;
    REQUIRE(storage_test_access::acquire_table_slot(tables, "cpu", table, first)
                .ok());
    CHECK(storage_test_access::table_slot_claim_count(tables, *table) == 1);
    CHECK(tables.find_table("cpu") == nullptr);
    CHECK(storage_test_access::table_slot_count(tables) == 1);

    db_table_lock_guard second;
    db_table *joined = nullptr;
    REQUIRE(
        storage_test_access::acquire_table_slot(tables, "cpu", joined, second)
            .ok());
    CHECK(joined == table);
    CHECK(storage_test_access::table_slot_claim_count(tables, *joined) == 2);

    first.release();
    first.release();
    REQUIRE(storage_test_access::table_slot_count(tables) == 1);
    CHECK(storage_test_access::table_slot_claim_count(tables, *joined) == 1);
    CHECK(tables.find_table("cpu") == nullptr);
  }

  CHECK(storage_test_access::table_slot_count(tables) == 0);

  /* Once the last claim is gone, the name can be installed and retained. */
  db_table *installed = nullptr;
  REQUIRE(
      storage_test_access::install_table_slot(tables, "cpu", installed).ok());
  CHECK(tables.find_table("cpu") == installed);
  CHECK(storage_test_access::table_slot_claim_count(tables, *installed) == 0);
  CHECK(storage_test_access::table_slot_count(tables) == 1);

  return;
}

/** Recovered declarations need no acquisition claim and survive guard exit. */
static void test_declared_slot_without_claim() {
  storage tables;
  REQUIRE(storage_test_access::restore_declared(tables, "cpu").ok());

  const db_table *declared = tables.find_table("cpu");
  REQUIRE(declared != nullptr);
  CHECK(storage_test_access::table_slot_claim_count(tables, *declared) == 0);

  {
    db_table_lock_guard guard;
    db_table *found = nullptr;
    REQUIRE(storage_test_access::acquire_table_slot(tables, "cpu", found, guard)
                .ok());
    CHECK(found == declared);
    CHECK(storage_test_access::table_slot_claim_count(tables, *found) == 0);
  }

  CHECK(tables.find_table("cpu") == declared);
  CHECK(storage_test_access::table_slot_count(tables) == 1);

  return;
}

/** Empty installed slots remain stable and unclaimed across locks and reuse. */
static void test_installed_slot_without_claim() {
  storage tables;
  db_table *installed = nullptr;
  REQUIRE(
      storage_test_access::install_table_slot(tables, "cpu", installed).ok());
  CHECK(!installed->exists());
  CHECK(installed->generation() == 0);
  CHECK(storage_test_access::table_slot_claim_count(tables, *installed) == 0);

  for (size_t i = 0; i < 3; ++i) {
    {
      db_table_lock_guard guard;
      db_table *found = nullptr;
      REQUIRE(
          storage_test_access::acquire_table_slot(tables, "cpu", found, guard)
              .ok());
      CHECK(found == installed);
      CHECK(storage_test_access::table_slot_claim_count(tables, *found) == 0);
      REQUIRE(
          guard.acquire(&tables, *found, db_table_lock_mode_t::SHARED).ok());
      guard.release();
      REQUIRE(storage_test_access::table_slot_count(tables) == 1);
      REQUIRE(
          guard.acquire(&tables, *found, db_table_lock_mode_t::EXCLUSIVE).ok());
    }

    REQUIRE(tables.find_table("cpu") == installed);
    CHECK(storage_test_access::table_slot_count(tables) == 1);
    CHECK(storage_test_access::table_slot_claim_count(tables, *installed) == 0);

    db_table *again = nullptr;
    REQUIRE(storage_test_access::install_table_slot(tables, "cpu", again).ok());
    CHECK(again == installed);
  }

  return;
}

/** Installing an actively claimed slot must abort, including release builds. */
static void test_install_requires_unclaimed_slot() {
  const pid_t pid = fork();
  REQUIRE(pid >= 0);
  if (pid == 0) {
    alarm(5);
    storage tables;
    db_table_lock_guard guard;
    db_table *table = nullptr;
    if (!storage_test_access::acquire_table_slot(tables, "cpu", table, guard)
             .ok()) {
      _exit(1);
    }

    static_cast<void>(
        storage_test_access::install_table_slot(tables, "cpu", table));
    _exit(0);
  }

  int status = 0;
  REQUIRE(waitpid(pid, &status, 0) == pid);
  CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);

  return;
}

/** Versions survive batch reclamation, and replay reconstructs their identities
without storing process-local identifiers in the WAL. */
static void test_schema_versions() {
  constexpr uint32_t partition_hours = STORAGE_DEFAULT_PARTITION_HOURS;
  storage tables;
  memtable *mt = nullptr;
  CHECK(memtable::create(0, 0, &mt).ok());

  ingest_field_t first[] = {field_int("a", 1)};

  ingest_point_t point1 = point(TEST_BASE_TIME_US, nullptr, 0, first, 1);
  ingest_plan_t plan;
  CHECK(plan_for(nullptr, "m", &point1, 1, plan).ok());

  ingest_plan_t replay_first = plan;
  db_table *table = nullptr;
  REQUIRE(storage_test_access::install_table_slot(tables, "m", table).ok());
  CHECK(storage_test_access::restore_write(tables, *table, mt, 1, plan,
                                           partition_hours)
            .ok());

  mt->publish(1);

  const schema_ref_t v2 = table->schema(2);
  CHECK(v2 != nullptr && table->schema() == v2);

  ingest_field_t second[] = {field_int("a", 2), field_double("b", 3)};

  ingest_point_t point2 = point(TEST_BASE_TIME_US, nullptr, 0, second, 2);
  CHECK(plan_for(v2.get(), "m", &point2, 1, plan).ok());

  ingest_plan_t replay_second = plan;
  CHECK(storage_test_access::restore_write(tables, *table, mt, 2, plan,
                                           partition_hours)
            .ok());

  mt->publish(2);
  CHECK(table->schema(2) == v2);
  CHECK(table->schema(3) == table->schema());
  CHECK(table->schema(0) == nullptr && table->schema(4) == nullptr);

  std::vector<const batch_t *> entries;
  mt->collect_unflushed(entries);
  CHECK(entries.size() == 2);
  CHECK(entries[0]->m_schema_version == 2 && entries[1]->m_schema_version == 3);

  mt->retire(2);
  CHECK(table->schema(2) == v2);
  CHECK(storage_test_access::restore_write(tables, *table, mt, 3, replay_first,
                                           partition_hours)
            .code() == DB_CORRUPTION);
  CHECK(table->schema() == table->schema(3));

  memtable::destroy(mt);

  storage recovered;
  CHECK(memtable::create(0, 0, &mt).ok());
  db_table *restored = nullptr;
  REQUIRE(
      storage_test_access::install_table_slot(recovered, "m", restored).ok());
  CHECK(storage_test_access::restore_write(recovered, *restored, mt, 1,
                                           replay_first, partition_hours)
            .ok());
  CHECK(storage_test_access::restore_write(recovered, *restored, mt, 2,
                                           replay_second, partition_hours)
            .ok());
  CHECK(restored->schema(2)->m_columns[1].m_name == "a");
  CHECK(restored->schema(3)->m_columns[2].m_name == "b");

  memtable::destroy(mt);
}

/** Shared readers coexist, X excludes both modes, and release may change
threads. */
static void test_table_lock_modes() {
  db_table table;
  storage_test_access::lock(table).lock_shared();

  bool shared = false;
  bool exclusive = true;

  std::thread reader([&] {
    shared = storage_test_access::lock(table).try_lock_shared();
    if (shared) {
      storage_test_access::lock(table).unlock_shared();
    }

    exclusive = storage_test_access::lock(table).try_lock();
    if (exclusive) {
      storage_test_access::lock(table).unlock();
    }
  });

  reader.join();
  CHECK(shared && !exclusive);

  std::thread closer([&] { storage_test_access::lock(table).unlock_shared(); });
  closer.join();
  CHECK(storage_test_access::lock(table).try_lock());

  bool blocked = false;

  std::thread other([&] {
    const bool read = storage_test_access::lock(table).try_lock_shared();
    if (read) {
      storage_test_access::lock(table).unlock_shared();
    }

    const bool write = storage_test_access::lock(table).try_lock();
    if (write) {
      storage_test_access::lock(table).unlock();
    }

    blocked = !read && !write;
    storage_test_access::lock(table).unlock();
  });

  other.join();
  CHECK(blocked);
  CHECK(storage_test_access::lock(table).try_lock_shared());

  storage_test_access::lock(table).unlock_shared();

  return;
}

/** A queued writer excludes later readers until it has completed. */
static void test_writer_progress() {
  db_table table;
  storage_test_access::lock(table).lock_shared();

  std::atomic<bool> entered{false};
  std::atomic<bool> finish{false};

  std::thread writer([&] {
    storage_test_access::lock(table).lock();
    entered = true;

    while (!finish.load()) {
      std::this_thread::yield();
    }

    storage_test_access::lock(table).unlock();
  });

  bool queued = false;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  while (std::chrono::steady_clock::now() < deadline) {
    if (!storage_test_access::lock(table).try_lock_shared()) {
      queued = true;
      break;
    }

    storage_test_access::lock(table).unlock_shared();

    std::this_thread::yield();
  }

  CHECK(queued);
  CHECK(!entered.load());

  storage_test_access::lock(table).unlock_shared();

  while (!entered.load() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }

  CHECK(entered.load());

  const bool unexpected_reader =
      storage_test_access::lock(table).try_lock_shared();
  CHECK(!unexpected_reader);

  if (unexpected_reader) {
    storage_test_access::lock(table).unlock_shared();
  }

  finish = true;
  writer.join();
  CHECK(storage_test_access::lock(table).try_lock_shared());

  storage_test_access::lock(table).unlock_shared();

  return;
}

/** The caller holds S, so a refused reader reveals a queued X request. */
static bool wait_for_schema_writer(db_table &table,
                                   const std::atomic<bool> &done) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  while (!done.load() && std::chrono::steady_clock::now() < deadline) {
    if (!storage_test_access::lock(table).try_lock_shared()) {
      return (true);
    }

    storage_test_access::lock(table).unlock_shared();

    std::this_thread::yield();
  }

  return (false);
}

/** A cursor allows existing-column writes but delays new columns until close.
Waiting for X must not prevent another table from writing and flushing. */
static void test_write_lock_modes() {
  test_dir_t dir;
  db::options_t options;
  options.m_flush_interval_ms = 24 * 60 * 60 * 1000;

  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, &options, &database).ok());

  CHECK(write_id(*database, 1).ok());

  db_cursor *cursor = nullptr;
  CHECK(database->open_cursor("SELECT id FROM k", false, &cursor).ok());
  CHECK(write_id(*database, 2).ok());

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "k");
  CHECK(table != nullptr);

  const schema_ref_t schema = table->schema();
  const ingest_field_t field = field_int("extra", 30);
  const ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
  db_status_t status = DB_ERROR;
  std::atomic<bool> done{false};

  std::thread writer([&] {
    status = database->write("k", 1, &p, 1);
    done = true;
  });

  CHECK(wait_for_schema_writer(*table, done));
  CHECK(!done.load());
  CHECK(table->schema() == schema);

  db_status_t other_status = DB_ERROR;
  db_status_t flush_status = DB_ERROR;
  std::atomic<bool> other_done{false};

  std::thread other([&] {
    other_status = database->write("other", 5, &p, 1);

    db::flush_info_t info;
    flush_status = database->flush(info);
    other_done = true;
  });

  CHECK(test_wait_for_worker(other_done));

  query_rows_t rows;
  CHECK(cursor->fetch(rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 1);

  db_cursor::destroy(cursor);
  writer.join();
  other.join();
  CHECK(status.ok());
  CHECK(other_status.ok() && flush_status.ok());

  db_close(database);
  CHECK(db_open(dir.m_path, &options, &database).ok());

  test_query_t result;
  CHECK(query_all(*database, "SELECT count(*), count(extra), max(extra) FROM k",
                  result)
            .ok());
  CHECK(result.m_rows.size() == 1);

  if (result.m_rows.size() == 1) {
    CHECK(result.m_rows[0][0].m_integer == 3);
    CHECK(result.m_rows[0][1].m_integer == 1);
    CHECK(result.m_rows[0][2].m_integer == 30);
  }

  db_close(database);

  return;
}

/** First writes need X too; concurrent creators resolve the latest column ids.
Each row omits the columns introduced by the other creators. */
static void test_creation_lock() {
  test_dir_t dir;
  db::options_t options;
  options.m_flush_interval_ms = 24 * 60 * 60 * 1000;

  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, &options, &database).ok());

  db_table *table = nullptr;
  CHECK(storage_test_access::install_table_slot(
            db_test_access::storage_handle(*database), "created", table)
            .ok());

  ut_read_lock<ut_rwlock> held(storage_test_access::lock(*table));
  const size_t count = 4;
  std::vector<db_status_t> statuses(count, DB_ERROR);
  std::vector<std::thread> writers;
  std::atomic<size_t> completed{0};
  std::atomic<bool> done{false};

  for (size_t i = 0; i < count; ++i) {
    writers.emplace_back([&, i] {
      const std::string name = "v" + std::to_string(i);
      const ingest_field_t field = field_int(name.c_str(), i + 1);
      const ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
      statuses[i] = database->write("created", 7, &p, 1);

      if (++completed == count) {
        done = true;
      }
    });
  }

  CHECK(wait_for_schema_writer(*table, done));
  CHECK(completed.load() == 0);
  CHECK(table->schema() == nullptr);

  held.unlock();

  for (std::thread &writer : writers) {
    writer.join();
  }

  for (size_t i = 0; i < count; ++i) {
    CHECK(statuses[i].ok());
  }

  const schema_ref_t schema = table->schema();
  CHECK(schema != nullptr && schema->m_columns.size() == count + 1);

  if (schema != nullptr) {
    for (size_t i = 0; i < schema->m_columns.size(); ++i) {
      CHECK(schema->m_columns[i].m_id == i);
    }
  }

  db_close(database);
  CHECK(db_open(dir.m_path, &options, &database).ok());

  test_query_t result;
  CHECK(query_all(*database,
                  "SELECT count(*), sum(v0), sum(v1), sum(v2), sum(v3) "
                  "FROM created",
                  result)
            .ok());
  CHECK(result.m_rows.size() == 1);

  if (result.m_rows.size() == 1) {
    CHECK(result.m_rows[0][0].m_integer == count);

    for (size_t i = 0; i < count; ++i) {
      CHECK(result.m_rows[0][i + 1].m_integer == static_cast<int64_t>(i + 1));
    }
  }

  db_close(database);

  return;
}

/** Write one field to a named table, creating it when absent. */
static db_status_t write_table_value(db &database, const char *name,
                                     const char *column) {
  const ingest_field_t field = field_int(column, 1);
  const ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);

  return (database.write(name, strlen(name), &p, 1));
}

/** A failed database rejects writes without waiting for an existing cursor.
@param[in] fail_before_wait fail before starting the write, or while it waits */
static void test_failed_schema_write(bool fail_before_wait) {
  test_dir_t dir;
  db::options_t options = *deferred_flush_options();
  options.m_wal_sync = true;

  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, &options, &database).ok());

  CHECK(write_table_value(*database, "m", "v").ok());

  db_cursor *cursor = nullptr;
  CHECK(database->open_cursor("SELECT v FROM m", false, &cursor).ok());

  if (fail_before_wait) {
    ut_debug_global().arm("wal.sync", DB_IO_ERROR);
    CHECK(write_table_value(*database, "m", "v").code() == DB_OUTCOME_UNKNOWN);
  }

  const ingest_field_t added = field_int("extra", 2);
  const ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &added, 1);
  db_status_t result;
  std::atomic<bool> done{false};

  std::thread writer([&] {
    result = database->write("m", 1, &p, 1);
    done = true;
  });

  if (!fail_before_wait) {
    db_table *table = storage_test_access::find_table_slot(
        db_test_access::storage_handle(*database), "m");
    CHECK(wait_for_schema_writer(*table, done));

    ut_debug_global().arm("storage.rollback", DB_ERROR);
    ut_debug_global().arm("storage.append", DB_ERROR);

    db::flush_info_t info;
    CHECK(database->flush(info).code() == DB_OUTCOME_UNKNOWN);
  }

  /* Keep the S holder alive: failure, not cursor close, must unblock X. */
  CHECK(test_wait_for_worker(done));

  query_rows_t rows;
  CHECK(cursor->fetch(rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 1);

  db_cursor::destroy(cursor);
  writer.join();
  CHECK(result.code() == DB_FENCED);

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "m");

  for (const bool exclusive : {false, true}) {
    db_table_lock_guard lock;
    const db_status_t rejected =
        lock.acquire(&db_test_access::storage_handle(*database), *table,
                     exclusive ? db_table_lock_mode_t::EXCLUSIVE
                               : db_table_lock_mode_t::SHARED);
    CHECK(rejected.code() == DB_FENCED);
    CHECK(rejected.message() == result.message());
    CHECK(!lock.holds(*table));
    CHECK(!lock.exclusive());

    lock.release();
  }

  const bool reusable = storage_test_access::lock(*table).try_lock();
  CHECK(reusable);

  if (reusable) {
    storage_test_access::lock(*table).unlock();
  }

  db_close(database);

  return;
}

/** Wait for an observed synchronization state, with a bounded deadline. */
template <typename Predicate>
static bool wait_for_state(Predicate ready) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);

  while (std::chrono::steady_clock::now() < deadline) {
    if (ready()) {
      return (true);
    }

    std::this_thread::yield();
  }

  return (false);
}

/** Fail promptly if a regression leaves threads that cannot be joined. */
static void require_progress(bool ready) {
  CHECK(ready);

  if (!ready) {
    std::abort();
  }

  return;
}

/** Publish only after the mixed snapshot is fixed; WAL failure must still
finish while that snapshot is paused. */
static void test_mixed_snapshot_publication(bool stored, bool fail_wal) {
  test_dir_t dir;
  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, deferred_flush_options(), &database).ok());
  db_test_access::stop_flusher(*database);

  REQUIRE(write_id(*database, 0).ok());
  REQUIRE(database
              ->exec("CREATE TABLE ordinary_state(v BIGINT); "
                     "INSERT INTO ordinary_state VALUES (0)")
              .ok());

  db::flush_info_t flushed;
  if (stored) {
    REQUIRE(database->flush(flushed).ok());
  }

  wal::stats_t before;
  db_test_access::wal_stats(*database, before);

  std::atomic<bool> pinned{false};
  ut_event_t resume_snapshot;
  ut_debug_global().set(
      "db.after_snapshot_pin",
      [&] {
        pinned = true;
        resume_snapshot.wait();
      },
      1);

  const char *sql =
      "SELECT count(k.id), s.v FROM k "
      "CROSS JOIN ordinary_state s GROUP BY s.v";
  db_cursor *cursor = nullptr;
  db_status_t opened;
  std::atomic<bool> reader_done{false};
  std::thread reader([&] {
    opened = database->open_cursor(sql, false, &cursor);
    reader_done = true;
  });
  require_progress(test_wait_for_worker(pinned));

  if (fail_wal) {
    ut_debug_global().arm("wal.partial_write", DB_IO_ERROR);
  }

  db_status_t written, updated;
  ut_event_t writer_finished;
  std::atomic<bool> writer_done{false};
  std::thread writer([&] {
    written = write_id(*database, 1);
    if (written.ok()) {
      updated = database->exec("UPDATE ordinary_state SET v = 1");
    }

    writer_done = true;
    writer_finished.set();
  });

  if (fail_wal) {
    require_progress(test_wait_for_worker(writer_done));
  } else {
    /* WAL I/O finishes without waiting for the snapshot or holding write. */
    require_progress(wait_for_state([&] {
      wal::stats_t current;
      db_test_access::wal_stats(*database, current);

      return (current.m_records == before.m_records + 1);
    }));
    CHECK(!writer_finished.wait_for(std::chrono::milliseconds(30)));

    memtable::stats_t current;
    db_test_access::memtable_handle(*database).stats(current);
    CHECK_EQ(current.m_visible_seq, 1);
  }

  resume_snapshot.set();
  require_progress(test_wait_for_worker(reader_done));
  require_progress(test_wait_for_worker(writer_done));
  reader.join();
  writer.join();
  ut_debug_global().clear("db.after_snapshot_pin");

  CHECK(opened.ok());
  if (fail_wal) {
    CHECK(written.code() == DB_OUTCOME_UNKNOWN);
    CHECK(write_id(*database, 2).code() == DB_FENCED);
  } else {
    CHECK(written.ok());
    CHECK(updated.ok());

    /* Keeping the result open must not prevent later writes or flushes. */
    CHECK(write_id(*database, 2).ok());
    CHECK(database->exec("UPDATE ordinary_state SET v = 2").ok());
    CHECK(database->flush(flushed).ok());
    CHECK_EQ(test_flushed_seq(*database), batch_seq_t{3});
  }

  if (opened.ok()) {
    query_rows_t rows;
    CHECK(cursor->fetch(rows).ok());
    CHECK(rows.size() == 1 && rows[0][0].m_integer == 1 &&
          rows[0][1].m_integer == 0);
    CHECK(cursor->fetch(rows).ok());
    CHECK(rows.empty());
  }

  db_cursor::destroy(cursor);
  db_close(database);

  /* The successful prefix and SQL-table version agree after recovery. */
  REQUIRE(db_open(dir.m_path, deferred_flush_options(), &database).ok());
  db_test_access::stop_flusher(*database);
  test_query_t recovered;
  CHECK(query_all(*database, sql, recovered).ok());
  CHECK(recovered.m_rows.size() == 1 &&
        recovered.m_rows[0][0].m_integer == (fail_wal ? 1 : 3) &&
        recovered.m_rows[0][1].m_integer == (fail_wal ? 0 : 2));
  db_close(database);
}

/** A late-created table must restart the complete sorted lock acquisition.
Two queries and two schema writers formerly formed a four-operation cycle. */
static void test_query_lock_order() {
  test_dir_t dir;
  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, deferred_flush_options(), &database).ok());

  CHECK(write_table_value(*database, "b", "v").ok());

  db_table *b = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "b");

  std::atomic<bool> snapshot_waiting{false};
  ut_event_t resume_snapshot;
  ut_debug_global().set(
      "db.before_query_snapshot",
      [&] {
        snapshot_waiting = true;
        resume_snapshot.wait();
      },
      1);

  const char *sql = "SELECT count(*) FROM a CROSS JOIN b";
  db_status_t statuses[4];
  test_query_t results[2];

  std::atomic<size_t> completed{0};
  std::atomic<bool> b_done{false};
  std::atomic<bool> a_done{false};

  std::thread first([&] {
    statuses[0] = query_all(*database, sql, results[0]);
    ++completed;
  });

  require_progress(test_wait_for_worker(snapshot_waiting));

  db_status_t created;
  std::thread creator(
      [&] { created = write_table_value(*database, "a", "v"); });
  creator.join();
  CHECK(created.ok());

  db_table *a = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "a");

  std::thread write_b([&] {
    statuses[2] = write_table_value(*database, "b", "extra");
    b_done = true;
    ++completed;
  });

  require_progress(wait_for_schema_writer(*b, b_done));

  std::thread second([&] {
    statuses[1] = query_all(*database, sql, results[1]);
    ++completed;
  });

  require_progress(wait_for_state([&] {
    if (!storage_test_access::lock(*a).try_lock()) {
      return (true);
    }

    storage_test_access::lock(*a).unlock();

    return (false);
  }));

  std::thread write_a([&] {
    statuses[3] = write_table_value(*database, "a", "extra");
    a_done = true;
    ++completed;
  });

  require_progress(wait_for_schema_writer(*a, a_done));

  resume_snapshot.set();
  require_progress(wait_for_state([&] { return (completed.load() == 4); }));
  first.join();
  second.join();
  write_a.join();
  write_b.join();
  ut_debug_global().clear("db.before_query_snapshot");

  for (const db_status_t &status : statuses) {
    CHECK(status.ok());
  }

  CHECK(results[0].m_rows.size() == 1 &&
        results[0].m_rows[0][0].m_integer == 4);
  CHECK(results[1].m_rows.size() == 1 &&
        results[1].m_rows[0][0].m_integer == 2);

  db_close(database);

  return;
}

/** Cancellation releases waiter accounting, preserving writer preference.
The predicate also reenters the lock API to verify it runs outside state locks.
@param[in] exclusive cancel an X waiter, or an S waiter */
static void test_cancelled_table_wait(bool exclusive) {
  db_table table;

  if (exclusive) {
    storage_test_access::lock(table).lock_shared();
  } else {
    storage_test_access::lock(table).lock();
  }

  std::atomic<bool> allowed{true};
  std::atomic<size_t> checks{0};
  std::atomic<bool> done{false};
  bool acquired = true;

  std::thread waiter([&] {
    auto keep_waiting = [&] {
      const bool shared = storage_test_access::lock(table).try_lock_shared();
      if (shared) {
        storage_test_access::lock(table).unlock_shared();
      }

      ++checks;

      return (allowed.load());
    };

    acquired =
        exclusive
            ? storage_test_access::lock(table).lock_while(keep_waiting)
            : storage_test_access::lock(table).lock_shared_while(keep_waiting);

    if (acquired) {
      if (exclusive) {
        storage_test_access::lock(table).unlock();
      } else {
        storage_test_access::lock(table).unlock_shared();
      }
    }

    done = true;
  });

  require_progress(wait_for_state([&] { return (checks.load() >= 2); }));

  if (exclusive) {
    const bool bypassed = storage_test_access::lock(table).try_lock_shared();
    CHECK(!bypassed);

    if (bypassed) {
      storage_test_access::lock(table).unlock_shared();
    }
  }

  allowed = false;
  require_progress(test_wait_for_worker(done));
  waiter.join();
  CHECK(!acquired);

  if (exclusive) {
    const bool released = storage_test_access::lock(table).try_lock_shared();
    CHECK(released);

    if (released) {
      storage_test_access::lock(table).unlock_shared();
    }

    storage_test_access::lock(table).unlock_shared();
  } else {
    storage_test_access::lock(table).unlock();
  }

  const bool reusable = storage_test_access::lock(table).try_lock();
  CHECK(reusable);

  if (reusable) {
    storage_test_access::lock(table).unlock();
  }

  return;
}

/** Table and snapshot waits both end on cancellation while the blocker still
holds its lock. */
static void test_cancelled_query_open(bool snapshot_wait) {
  test_dir_t dir;
  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, nullptr, &database).ok());

  CHECK(write_table_value(*database, "m", "v").ok());

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "m");
  ut_write_lock<> storage_write;

  if (snapshot_wait) {
    storage_write = storage_test_access::lock_snapshot(
        db_test_access::storage_handle(*database));
  } else {
    storage_test_access::lock(*table).lock();
  }

  query_cancel cancel;
  db_cursor *cursor = nullptr;

  db_status_t status;
  std::atomic<bool> started{false};
  std::atomic<bool> done{false};

  std::thread reader([&] {
    started = true;
    status = database->open_cursor("SELECT v FROM m", false, &cursor, &cancel);
    done = true;
  });

  CHECK(test_wait_for_worker(started));

  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  CHECK(!done.load());

  cancel.request();
  CHECK(test_wait_for_worker(done));
  if (snapshot_wait) {
    storage_write.unlock();
  } else {
    storage_test_access::lock(*table).unlock();
  }

  reader.join();
  CHECK(status.code() == DB_INTERRUPTED);
  CHECK(cursor == nullptr);

  db_cursor::destroy(cursor);

  CHECK(database->open_cursor("SELECT v FROM m", false, &cursor).ok());

  db_cursor::destroy(cursor);

  db_close(database);
}

/** A cursor holder can reject a schema write and retry after closing it. */
static void test_cursor_write_timeout() {
  test_dir_t dir;
  db::options_t options;
  options.m_flush_interval_ms = 3600000;
  options.m_write_lock_timeout_ms = 20;

  db *database = nullptr;
  REQUIRE(db_open(dir.m_path, &options, &database).ok());

  CHECK(write_id(*database, 1).ok());

  db_cursor *cursor = nullptr;
  CHECK(database->open_cursor("SELECT id FROM k", false, &cursor).ok());

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "k");
  const schema_ref_t before = table->schema();
  const ingest_field_t field = field_int("extra", 30);
  const ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
  const db_status_t status = database->write("k", 1, &p, 1);
  CHECK(status.code() == DB_LOCK_TIMEOUT);
  CHECK(status.message().find("20 ms") != std::string::npos);
  CHECK(table->schema() == before);

  db::stats_t stats;
  database->stats(stats);
  CHECK(stats.m_visible_seq == 1);

  /* The rejected X waiter must not keep excluding shared operations. */
  CHECK(write_id(*database, 2).ok());

  db_cursor *other = nullptr;
  CHECK(database->open_cursor("SELECT id FROM k", false, &other).ok());
  db_cursor::destroy(other);

  query_rows_t rows;
  CHECK(cursor->fetch(rows).ok());
  CHECK(rows.size() == 1 && rows[0][0].m_integer == 1);
  db_cursor::destroy(cursor);

  CHECK(database->write("k", 1, &p, 1).ok());
  database->stats(stats);
  CHECK(stats.m_visible_seq == 3);

  db_close(database);

  return;
}

/** Both lock modes leave an empty guard when their wait expires. */
static void test_table_lock_timeout() {
  storage st;
  db_table table;
  db_table_lock_guard holder;
  CHECK(holder.acquire(&st, table, db_table_lock_mode_t::EXCLUSIVE).ok());
  for (const auto mode :
       {db_table_lock_mode_t::SHARED, db_table_lock_mode_t::EXCLUSIVE}) {
    db_table_lock_guard waiter;
    CHECK(waiter.acquire(&st, table, mode, nullptr, 10).code() ==
          DB_LOCK_TIMEOUT);
    CHECK(waiter.table() == nullptr);
  }

  holder.release();
  CHECK(holder.acquire(&st, table, db_table_lock_mode_t::SHARED).ok());

  return;
}

/** Open with maintenance stopped so declarations and WAL-only schemas stay
distinct. */
static db *open_declarations(test_dir_t &dir, const db::options_t &options) {
  db *database = nullptr;
  ut_a(db_open(dir.m_path, &options, &database).ok());
  db_test_access::stop_flusher(*database);

  return (database);
}

/** Write a valid current point, optionally with a second field. */
static db_status_t write_declared(db &database, const char *name,
                                  int64_t time) {
  ingest_field_t f = field_int("v", 1);
  ingest_point_t p = point(time, nullptr, 0, &f, 1);

  return (database.write(name, strlen(name), &p, 1));
}

/** A reserved column becomes visible with its WAL group, including on replay.
 */
static void test_schema_publication(bool fail_wal) {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db::options_t options = daily_partition_options();
  options.m_wal_file_size_bytes = 64;  // Rotate before the second write.
  db *database = open_declarations(dir, options);
  REQUIRE(write_table_value(*database, "m", "a").ok());

  auto check_columns = [&](bool extended) {
    std::vector<db_table_info_t> tables;
    database->collect_tables(tables);
    REQUIRE(tables.size() == 1 && tables[0].m_schema != nullptr);
    const auto &columns = tables[0].m_schema->m_columns;
    REQUIRE(columns.size() == (extended ? 3U : 2U));
    CHECK(columns.back().m_name == (extended ? "b" : "a"));
  };

  ut_event_t reserved, resume;
  ut_debug_global().set(
      "db.before_wal",
      [&] {
        reserved.set();
        resume.wait();
      },
      1);
  db_status_t written;
  std::thread writer([&] { written = write_table_value(*database, "m", "b"); });
  require_progress(reserved.wait_for(std::chrono::seconds(5)));
  check_columns(false);
  if (fail_wal) {
    ut_debug_global().arm("wal.write_header", DB_IO_ERROR);
  }
  resume.set();
  writer.join();
  CHECK(written.code() == (fail_wal ? DB_IO_ERROR : DB_SUCCESS));
  check_columns(!fail_wal);
  db_close(database);
  database = open_declarations(dir, options);
  check_columns(!fail_wal);
  db_close(database);
}

/** Only a cursor reading hot batches should retain them across flush. */
static void test_cursor_pin_lifetime() {
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_declared(*database, "cold", ut_now_us()).ok());
  db::flush_info_t info;
  REQUIRE(database->flush(info).ok());
  REQUIRE(write_declared(*database, "hot", ut_now_us()).ok());
  REQUIRE(database->exec("CREATE TABLE ordinary(v BIGINT)").ok());
  db_cursor *constant = nullptr, *ordinary = nullptr, *cold = nullptr,
            *hot = nullptr;
  REQUIRE(database->open_cursor("SELECT 1", false, &constant).ok());
  REQUIRE(
      database->open_cursor("SELECT v FROM ordinary", false, &ordinary).ok());
  REQUIRE(database->open_cursor("SELECT v FROM cold", false, &cold).ok());
  REQUIRE(database->open_cursor("SELECT v FROM hot", false, &hot).ok());
  REQUIRE(database->flush(info).ok());
  memtable::stats_t stats;
  memtable &mt = db_test_access::memtable_handle(*database);
  mt.stats(stats);
  CHECK_EQ(stats.m_retired_write_count, 1);
  db_cursor::destroy(hot);
  mt.stats(stats);
  CHECK_EQ(stats.m_retired_write_count, 0);
  db_cursor::destroy(cold);
  db_cursor::destroy(ordinary);
  db_cursor::destroy(constant);
  db_close(database);
}

/** Each rejected first write gives back its provisional name. */
static void test_rejected_name_slots() {
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  storage &tables = db_test_access::storage_handle(*database);
  const size_t baseline = storage_test_access::table_slot_count(tables);
  const ingest_point_t invalid = point(ut_now_us(), nullptr, 0, nullptr, 0);
  for (unsigned i = 0; i < 64; ++i) {
    const std::string name = "bad_" + std::to_string(i);
    CHECK(database->write(name.data(), name.size(), &invalid, 1).code() ==
          DB_INVALID_ARGUMENT);
    CHECK_EQ(storage_test_access::table_slot_count(tables), baseline);
  }
  storage &st = db_test_access::storage_handle(*database);
  db_table_lock_guard guard;
  query_cancel cancel;
  cancel.request();
  CHECK(st.lock_table("cancelled", db_table_lock_mode_t::SHARED, guard, &cancel)
            .code() == DB_INTERRUPTED);
  CHECK(storage_test_access::table_slot_count(tables) == baseline);
  CHECK(st.lock_table("another", db_table_lock_mode_t::SHARED, guard).ok());
  guard.release();
  CHECK(storage_test_access::table_slot_count(tables) == baseline);
  db_close(database);
}

/** A rejected first write shares the slot with a concurrent schema upgrade. */
static void test_rejected_name_during_upgrade() {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  storage &tables = db_test_access::storage_handle(*database);
  ut_event_t upgrading, resume;
  ut_debug_global().set(
      "db.before_write_schema_lock",
      [&] {
        upgrading.set();
        resume.wait();
      },
      1);
  db_status_t written;
  std::thread writer(
      [&] { written = write_declared(*database, "fresh", ut_now_us()); });
  require_progress(upgrading.wait_for(std::chrono::seconds(5)));
  const ingest_point_t invalid = point(ut_now_us(), nullptr, 0, nullptr, 0);
  CHECK(database->write("fresh", 5, &invalid, 1).code() == DB_INVALID_ARGUMENT);
  CHECK(storage_test_access::table_slot_count(tables) == 1);
  resume.set();
  writer.join();
  CHECK(written.ok());
  CHECK(tables.find_table("fresh") != nullptr);
  db_close(database);
}

/** Cancel after the DuckDB transaction begins, or in the serialized retry. */
static void test_cancelled_snapshot_retry(bool fallback) {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());
  storage &st = db_test_access::storage_handle(*database);
  ut_event_t reached, resume, done;
  if (fallback) {
    /* Change the visible sequence after each of the two optimistic reads. */
    ut_debug_global().set(
        "db.after_snapshot_transaction",
        [&] { CHECK(write_id(*database, 2).ok()); }, 2);
  }
  ut_debug_global().set(
      fallback ? "db.before_snapshot_flush_lock"
               : "db.after_snapshot_transaction",
      [&] {
        reached.set();
        resume.wait();
      },
      1);
  query_cancel cancel;
  db_status_t opened;
  db_cursor *cursor = nullptr;
  std::thread reader([&] {
    opened = database->open_cursor("SELECT id FROM k", false, &cursor, &cancel);
    done.set();
  });
  require_progress(reached.wait_for(std::chrono::seconds(5)));
  auto cancel_while_locked = [&] {
    resume.set();
    cancel.request();
    CHECK(done.wait_for(std::chrono::seconds(5)));
  };
  if (fallback) {
    const ut_unique_lock_t lock = storage_test_access::lock_flush(st);
    cancel_while_locked();
  } else {
    const ut_write_lock<> lock = storage_test_access::lock_snapshot(st);
    cancel_while_locked();
  }
  reader.join();
  CHECK(opened.code() == DB_INTERRUPTED && cursor == nullptr);
  db_cursor::destroy(cursor);
  db_close(database);
}

/** Declarations survive reopening; schema initialization occurs on accepted
writes. */
static void test_explicit_table_lifecycle() {
  test_dir_t dir;
  db::options_t options = daily_partition_options();
  db *database = open_declarations(dir, options);
  CHECK(database->create_table("CPU", {5, 1}).ok());
  CHECK(database->create_table("pending", {}).ok());

  std::vector<db_table_info_t> tables;
  database->collect_tables(tables);
  REQUIRE(tables.size() == 2);
  CHECK(tables[0].m_name == "cpu" && tables[0].m_schema == nullptr);
  CHECK_EQ(tables[0].m_partition_duration_hours, uint32_t{5});
  CHECK(tables[0].m_retention_hours == 1);
  CHECK(tables[1].m_name == "pending" && !tables[1].m_retention_hours);
  CHECK_EQ(tables[1].m_partition_duration_hours, uint32_t{24});

  const storage_catalog_t &catalog =
      db_test_access::storage_handle(*database).catalog();
  CHECK_EQ(catalog.m_flushed_seq, batch_seq_t{0});
  CHECK_EQ(catalog.m_time_series_tables.size(), size_t{2});
  CHECK(catalog.m_time_series_tables.at("cpu").m_partitions.empty());
  CHECK(catalog.m_time_series_tables.at("pending").m_partitions.empty());
  CHECK(!catalog.m_time_series_tables.at("cpu").initialized());
  CHECK(catalog.m_time_series_tables.at("cpu").m_schema.m_columns.empty());

  db_cursor *cursor = nullptr;
  CHECK(database->open_cursor("SELECT * FROM cpu", false, &cursor).code() ==
        DB_TABLE_NOT_INITIALIZED);
  CHECK(cursor == nullptr);

  std::string plan;
  CHECK(database->explain("SELECT * FROM cpu", plan).code() ==
        DB_TABLE_NOT_INITIALIZED);
  CHECK(database->open_cursor("SELECT * FROM missing", false, &cursor).code() ==
        DB_ERROR);

  test_query_t result;
  CHECK(
      query_all(*database, "WITH cpu AS (SELECT 9 v) SELECT v FROM cpu", result)
          .ok());
  REQUIRE(result.m_rows.size() == 1);
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{9});
  for (const char *sql :
       {"CREATE TABLE cpu(v INT)", "CREATE OR REPLACE TABLE cpu(v INT)",
        "CREATE VIEW cpu AS SELECT 1", "DROP TABLE cpu"}) {
    CHECK(!database->exec(sql).ok());
  }

  CHECK(database->write("cpu", 3, nullptr, 0).code() == DB_INVALID_ARGUMENT);
  CHECK(write_declared(*database, "cpu", ut_now_us() - 2 * UT_HOUR_US).code() ==
        DB_INVALID_ARGUMENT);
  database->collect_tables(tables);
  CHECK(tables[0].m_schema == nullptr);
  CHECK(database->set_table_options("cpu", {0}).ok());
  CHECK(write_declared(*database, "cpu", TEST_BASE_TIME_US).ok());
  database->collect_tables(tables);
  REQUIRE(tables[0].m_schema != nullptr);
  CHECK_EQ(tables[0].m_schema->m_columns.size(), size_t{2});
  CHECK(!catalog.m_time_series_tables.at("cpu").initialized());
  CHECK_EQ(catalog.m_flushed_seq, batch_seq_t{0});
  CHECK(database->create_table("cpu", {1, 24}).code() == DB_INVALID_ARGUMENT);

  db_close(database);

  /* A new Open value never changes the durable default or declared table
  durations. */
  options.m_partition_duration_hours = 1;
  database = open_declarations(dir, options);
  database->collect_tables(tables);
  REQUIRE(tables.size() == 2);
  CHECK(tables[0].m_schema != nullptr && tables[1].m_schema == nullptr);
  CHECK_EQ(tables[0].m_partition_duration_hours, uint32_t{5});
  CHECK(tables[0].m_retention_hours == 0);
  CHECK_EQ(tables[1].m_partition_duration_hours, uint32_t{24});
  CHECK(database->create_table("inherited", {}).ok());
  CHECK_EQ(db_test_access::storage_handle(*database)
               .catalog()
               .m_time_series_tables.at("inherited")
               .m_partition_duration_hours,
           uint32_t{24});

  db::flush_info_t info;
  ut_debug_global().arm("storage.append", DB_OUT_OF_MEMORY);
  CHECK(database->flush(info).code() == DB_OUT_OF_MEMORY);
  CHECK(!db_test_access::storage_handle(*database)
             .catalog()
             .m_time_series_tables.at("cpu")
             .initialized());
  CHECK(database->flush(info).ok());
  CHECK(db_test_access::storage_handle(*database)
            .catalog()
            .m_time_series_tables.at("cpu")
            .initialized());
  CHECK(database->set_table_options("cpu", {1}).ok());

  CHECK(db_test_access::expire(*database, ut_now_us()).ok());
  db::stats_t stats;
  database->stats(stats);
  CHECK(stats.m_expired_partitions >= 1);
  CHECK(query_all(*database, "SELECT count(*) FROM cpu", result).ok());
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{0});

  db_close(database);
  database = open_declarations(dir, options);
  CHECK(query_all(*database, "SELECT count(*) FROM cpu", result).ok());
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{0});
  CHECK(database->open_cursor("SELECT * FROM pending", false, &cursor).code() ==
        DB_TABLE_NOT_INITIALIZED);

  db_close(database);
}

/** Rejections reserve neither names nor schema, and creation never flushes
other rows. */
static void test_create_validation() {
  test_dir_t dir;
  db::options_t options = daily_partition_options();
  options.m_write_lock_timeout_ms = 20;

  db *database = open_declarations(dir, options);

  for (const char *name : {"", "_pt_hidden", "bad.name"}) {
    CHECK(database->create_table(name, {}).code() == DB_INVALID_ARGUMENT);
  }

  CHECK(database->create_table("bad_span", {STORAGE_MAX_PARTITION_HOURS + 1, 0})
            .code() == DB_INVALID_ARGUMENT);
  CHECK(
      database
          ->create_table("bad_retention", {1, STORAGE_MAX_RETENTION_HOURS + 1})
          .code() == DB_INVALID_ARGUMENT);
  CHECK(database->create_table("wide_window", {1, 5000}).ok());
  CHECK(database->exec("CREATE TABLE ordinary(v INT)").ok());
  CHECK(database->create_table("ordinary", {}).code() == DB_INVALID_ARGUMENT);
  CHECK(write_declared(*database, "auto_table", ut_now_us()).ok());
  CHECK(database->create_table("AUTO_TABLE", {1, 0}).code() ==
        DB_INVALID_ARGUMENT);
  CHECK(database->create_table("declared", {1, 1}).ok());
  CHECK(database->create_table("declared", {24, 0}).code() ==
        DB_INVALID_ARGUMENT);

  const storage_catalog_t &catalog =
      db_test_access::storage_handle(*database).catalog();
  CHECK_EQ(catalog.m_flushed_seq, batch_seq_t{0});
  CHECK(catalog.m_time_series_tables.count("auto_table") == 0);
  CHECK(catalog.m_time_series_tables.at("declared").m_retention_hours == 1);
  CHECK_EQ(
      catalog.m_time_series_tables.at("declared").m_partition_duration_hours,
      uint32_t{1});

  db_table *slot = nullptr;
  CHECK(storage_test_access::install_table_slot(
            db_test_access::storage_handle(*database), "wait", slot)
            .ok());

  db_table_lock_guard holder;
  CHECK(holder
            .acquire(&db_test_access::storage_handle(*database), *slot,
                     db_table_lock_mode_t::SHARED)
            .ok());

  db_status_t timeout;
  std::thread waiter([&] { timeout = database->create_table("wait", {}); });
  waiter.join();
  CHECK(timeout.code() == DB_LOCK_TIMEOUT);
  CHECK(!slot->exists());
  holder.release();
  CHECK(database->create_table("wait", {}).ok());

  db_close(database);
}

/** Rollback leaves an unused slot reusable; uncertain metadata outcomes fence
the database. */
static void test_create_failures() {
  for (int failure = 0; failure < 3; ++failure) {
    ut_debug_scope debug_scope;

    test_dir_t dir;
    db::options_t options = daily_partition_options();
    db *database = open_declarations(dir, options);

    if (failure == 1) {
      ut_debug_global().arm("storage.commit", DB_IO_ERROR);
    } else {
      ut_debug_global().arm("storage.table_options", DB_IO_ERROR);
    }

    if (failure == 2) {
      ut_debug_global().arm("storage.rollback", DB_IO_ERROR);
    }

    const db_status_t err = database->create_table("m", {5, 1});
    CHECK(err.code() == (failure == 0 ? DB_IO_ERROR : DB_OUTCOME_UNKNOWN));
    CHECK(db_test_access::storage_handle(*database)
              .catalog()
              .m_time_series_tables.empty());

    std::vector<db_table_info_t> tables;
    database->collect_tables(tables);
    CHECK(tables.empty());

    if (failure == 0) {
      CHECK(database->exec("CREATE TABLE m(v INT)").ok());
      CHECK(database->exec("DROP TABLE m").ok());
      CHECK(database->create_table("m", {5, 1}).ok());
    } else {
      CHECK(database->create_table("next", {}).code() == DB_FENCED);
      CHECK(write_declared(*database, "m", ut_now_us()).code() == DB_FENCED);
    }

    db_close(database);
    database = open_declarations(dir, options);
    database->collect_tables(tables);
    CHECK_EQ(tables.size(), failure == 0 ? size_t{1} : size_t{0});

    if (failure != 0) {
      CHECK(database->create_table("m", {5, 1}).ok());
    }

    CHECK(write_declared(*database, "m", ut_now_us()).ok());

    db_close(database);
  }
}

/** A create waiting on storage must observe a fence set by that writer. */
static void test_create_waits_for_storage() {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());

  ut_event_t prepared, resume_flush, flushed, created;
  ut_debug_global().set(
      "storage.append.before_commit",
      [&] {
        prepared.set();
        resume_flush.wait();
      },
      1);

  db_status_t flush_status, create_status;
  std::thread flusher([&] {
    db::flush_info_t info;
    flush_status = database->flush(info);
    flushed.set();
  });
  require_progress(prepared.wait_for(std::chrono::seconds(5)));

  db_table *pending_slot = nullptr;
  REQUIRE(
      storage_test_access::install_table_slot(
          db_test_access::storage_handle(*database), "pending", pending_slot)
          .ok());
  std::thread creator([&] {
    create_status = database->create_table("pending", {});
    created.set();
  });
  require_progress(wait_for_state([&] {
    db_table *table = storage_test_access::find_table_slot(
        db_test_access::storage_handle(*database), "pending");
    if (table == nullptr) {
      return (false);
    }

    ut_rwlock &lock = storage_test_access::lock(*table);
    if (!lock.try_lock_shared()) {
      return (true);
    }

    lock.unlock_shared();

    return (false);
  }));
  CHECK(!created.wait_for(std::chrono::milliseconds(30)));

  ut_debug_global().arm("storage.commit", DB_IO_ERROR);
  resume_flush.set();
  require_progress(flushed.wait_for(std::chrono::seconds(5)));
  require_progress(created.wait_for(std::chrono::seconds(5)));
  flusher.join();
  creator.join();

  CHECK(flush_status.code() == DB_OUTCOME_UNKNOWN);
  CHECK(create_status.code() == DB_FENCED);
  CHECK(db_test_access::storage_handle(*database)
            .catalog()
            .m_time_series_tables.empty());
  db_close(database);
}

/** Catalog reads remain available while a cursor delays a pending Set. */
static void test_catalog_with_waiting_set() {
  test_dir_t dir;
  db::options_t options = daily_partition_options();
  options.m_write_lock_timeout_ms = 5000;

  db *database = open_declarations(dir, options);
  CHECK(database->create_table("m", {5, 0}).ok());
  CHECK(write_declared(*database, "m", ut_now_us()).ok());

  db_cursor *cursor = nullptr;
  REQUIRE(database->open_cursor("SELECT * FROM m", false, &cursor).ok());

  std::atomic<bool> done{false};
  db_status_t set;

  std::thread setter([&] {
    set = database->set_table_options("m", {1});
    done = true;
  });

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "m");
  CHECK(wait_for_schema_writer(*table, done));

  std::vector<db_table_info_t> tables;
  database->collect_tables(tables);
  CHECK(!done.load());
  CHECK(tables.size() == 1);

  if (!tables.empty()) {
    CHECK(tables[0].m_schema != nullptr && tables[0].m_retention_hours == 0);
  }

  db_cursor::destroy(cursor);
  setter.join();
  CHECK(set.ok());
  database->collect_tables(tables);
  CHECK(tables[0].m_retention_hours == 1);

  db_close(database);
}

/** A paused snapshot lets flush prepare but prevents it from committing.
An open cursor still reads the same rows after they have been flushed. */
static void test_flush_catalog_snapshot() {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());
  db::flush_info_t info;
  REQUIRE(database->flush(info).ok());

  const ingest_field_t field = field_int("id", 2);
  const ingest_point_t p =
      point(TEST_BASE_TIME_US + 24 * UT_HOUR_US, nullptr, 0, &field, 1);
  REQUIRE(database->write("k", 1, &p, 1).ok());

  ut_event_t pinned, resume_snapshot, prepared, committing, flushed;
  ut_debug_global().set(
      "db.after_snapshot_pin",
      [&] {
        pinned.set();
        resume_snapshot.wait();
      },
      1);
  ut_debug_global().set(
      "storage.append.before_commit", [&] { prepared.set(); }, 1);
  ut_debug_global().set(
      "storage.append.committing", [&] { committing.set(); }, 1);

  db_cursor *cursor = nullptr;
  db_status_t query_status, flush_status;
  std::thread reader([&] {
    query_status =
        database->open_cursor("SELECT id FROM k ORDER BY id", false, &cursor);
  });
  require_progress(pinned.wait_for(std::chrono::seconds(5)));

  std::thread writer([&] {
    flush_status = database->flush(info);
    flushed.set();
  });
  require_progress(prepared.wait_for(std::chrono::seconds(5)));
  CHECK(!committing.wait_for(std::chrono::milliseconds(30)));

  resume_snapshot.set();
  require_progress(committing.wait_for(std::chrono::seconds(5)));
  require_progress(flushed.wait_for(std::chrono::seconds(5)));
  reader.join();
  writer.join();

  REQUIRE(query_status.ok());
  REQUIRE(flush_status.ok());
  CHECK_EQ(test_flushed_seq(*database), batch_seq_t{2});

  query_rows_t rows;
  REQUIRE(cursor->fetch(rows).ok());
  REQUIRE(rows.size() == 2);
  CHECK_EQ(rows[0][0].m_integer, int64_t{1});
  CHECK_EQ(rows[1][0].m_integer, int64_t{2});
  db_cursor::destroy(cursor);

  CHECK(all_ids(*database) == std::vector<int64_t>({1, 2}));

  db_close(database);
}

/** Queries can take snapshots and writes can publish while flush prepares. */
static void test_snapshot_during_flush_prepare() {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());

  db::flush_info_t info;
  REQUIRE(database->flush(info).ok());
  REQUIRE(write_id(*database, 2).ok());

  ut_event_t prepared, resume_flush, operations_done, flushed;
  ut_debug_global().set(
      "storage.append.before_commit",
      [&] {
        prepared.set();
        resume_flush.wait();
      },
      1);

  db_status_t flush_status;
  std::thread flusher([&] {
    flush_status = database->flush(info);
    flushed.set();
  });
  require_progress(prepared.wait_for(std::chrono::seconds(5)));

  db_cursor *cursor = nullptr;
  db_status_t query_status, write_status;
  std::thread client([&] {
    query_status =
        database->open_cursor("SELECT id FROM k ORDER BY id", false, &cursor);
    write_status = write_id(*database, 3);
    operations_done.set();
  });
  require_progress(operations_done.wait_for(std::chrono::seconds(5)));
  client.join();

  resume_flush.set();
  require_progress(flushed.wait_for(std::chrono::seconds(5)));
  flusher.join();

  REQUIRE(query_status.ok());
  REQUIRE(write_status.ok());
  REQUIRE(flush_status.ok());
  CHECK_EQ(info.m_writes, 1);
  CHECK_EQ(test_flushed_seq(*database), batch_seq_t{2});

  query_rows_t rows;
  REQUIRE(cursor->fetch(rows).ok());
  REQUIRE(rows.size() == 2);
  CHECK_EQ(rows[0][0].m_integer, int64_t{1});
  CHECK_EQ(rows[1][0].m_integer, int64_t{2});
  db_cursor::destroy(cursor);

  CHECK(all_ids(*database) == std::vector<int64_t>({1, 2, 3}));
  REQUIRE(database->flush(info).ok());
  CHECK_EQ(info.m_writes, 1);
  CHECK_EQ(test_flushed_seq(*database), batch_seq_t{3});
  CHECK(all_ids(*database) == std::vector<int64_t>({1, 2, 3}));

  db_close(database);
}

/** New writes publish while COMMIT runs. Snapshots wait for the complete
prefix publication or the fence, including an optimistic reader already
starting its DuckDB transaction when COMMIT became visible. */
static void test_snapshot_during_flush_commit(bool fail) {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());

  ut_event_t reader_ready, start_transaction, paused, resume_flush, waiting;
  if (!fail) {
    ut_debug_global().set(
        "db.before_snapshot_transaction",
        [&] {
          reader_ready.set();
          start_transaction.wait();
        },
        1);
  }
  ut_debug_global().set(
      fail ? "storage.append.committing" : "storage.append.before_publish",
      [&] {
        paused.set();
        resume_flush.wait();
      },
      1);
  ut_debug_global().set(
      "db.before_snapshot_flush_lock", [&] { waiting.set(); }, 1);

  db_status_t flush_status, query_status;
  db_cursor *cursor = nullptr;
  const auto query = [&] {
    query_status =
        database->open_cursor("SELECT id FROM k ORDER BY id", false, &cursor);
  };
  std::thread reader;
  if (!fail) {
    reader = std::thread(query);
    require_progress(reader_ready.wait_for(std::chrono::seconds(5)));
  }
  db::flush_info_t info;
  std::thread flusher([&] { flush_status = database->flush(info); });
  require_progress(paused.wait_for(std::chrono::seconds(5)));

  if (fail) {
    reader = std::thread(query);
  } else {
    start_transaction.set();
  }
  require_progress(waiting.wait_for(std::chrono::seconds(5)));

  ut_event_t published;
  db_status_t written;
  std::thread writer([&] {
    written = write_id(*database, 2);
    published.set();
  });
  require_progress(published.wait_for(std::chrono::seconds(5)));
  writer.join();
  CHECK(written.ok());

  if (fail) {
    ut_debug_global().arm("storage.commit", DB_IO_ERROR);
  }
  resume_flush.set();
  reader.join();
  flusher.join();
  if (fail) {
    CHECK_EQ(flush_status.code(), DB_OUTCOME_UNKNOWN);
    CHECK_EQ(query_status.code(), DB_FENCED);
    CHECK(cursor == nullptr);
    db_close(database);
    database = open_declarations(dir, daily_partition_options());
  } else {
    REQUIRE(flush_status.ok());
    CHECK_EQ(info.m_writes, 1);
    REQUIRE(query_status.ok());
    query_rows_t rows;
    REQUIRE(cursor->fetch(rows).ok());
    REQUIRE(rows.size() == 2);
    CHECK_EQ(rows[0][0].m_integer, int64_t{1});
    CHECK_EQ(rows[1][0].m_integer, int64_t{2});
    db_cursor::destroy(cursor);
  }
  CHECK(all_ids(*database) == std::vector<int64_t>({1, 2}));
  db_close(database);
}

/** A forced checkpoint cannot stop an open flush from reaching COMMIT. */
static void test_snapshot_with_force_checkpoint() {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());

  db::flush_info_t info;
  REQUIRE(database->flush(info).ok());
  REQUIRE(write_id(*database, 2).ok());

  ut_event_t taking_snapshot, resume_reader, prepared, resume_flush;
  ut_event_t reader_done, flush_done, checkpoint_started, checkpoint_done;
  ut_debug_global().set(
      "db.before_snapshot_transaction",
      [&] {
        taking_snapshot.set();
        resume_reader.wait();
      },
      1);
  ut_debug_global().set(
      "storage.append.before_commit",
      [&] {
        prepared.set();
        resume_flush.wait();
      },
      1);

  db_cursor *cursor = nullptr;
  db_status_t query_status, flush_status, checkpoint_status;
  std::thread reader([&] {
    query_status =
        database->open_cursor("SELECT id FROM k ORDER BY id", false, &cursor);
    reader_done.set();
  });
  require_progress(taking_snapshot.wait_for(std::chrono::seconds(5)));

  std::thread flusher([&] {
    flush_status = database->flush(info);
    flush_done.set();
  });
  require_progress(prepared.wait_for(std::chrono::seconds(5)));

  std::thread checkpointer([&] {
    checkpoint_started.set();
    checkpoint_status = database->exec("FORCE CHECKPOINT");
    checkpoint_done.set();
  });
  require_progress(checkpoint_started.wait_for(std::chrono::seconds(5)));
  CHECK(!checkpoint_done.wait_for(std::chrono::milliseconds(100)));

  resume_reader.set();
  CHECK(!reader_done.wait_for(std::chrono::milliseconds(30)));
  resume_flush.set();

  require_progress(flush_done.wait_for(std::chrono::seconds(5)));
  require_progress(checkpoint_done.wait_for(std::chrono::seconds(5)));
  require_progress(reader_done.wait_for(std::chrono::seconds(5)));
  flusher.join();
  checkpointer.join();
  reader.join();

  REQUIRE(flush_status.ok());
  REQUIRE(checkpoint_status.ok());
  REQUIRE(query_status.ok());
  CHECK_EQ(test_flushed_seq(*database), batch_seq_t{2});

  query_rows_t rows;
  REQUIRE(cursor->fetch(rows).ok());
  REQUIRE(rows.size() == 2);
  CHECK_EQ(rows[0][0].m_integer, int64_t{1});
  CHECK_EQ(rows[1][0].m_integer, int64_t{2});
  db_cursor::destroy(cursor);
  db_close(database);
}

/** Changes after the DuckDB read invalidate the old attempt even at the same
flushed sequence. Two successive publications exercise the serialized path. */
static void test_snapshot_version_retry(bool catalog_change) {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  REQUIRE(write_id(*database, 1).ok());
  REQUIRE(database
              ->exec("CREATE TABLE ordinary_state(v BIGINT); "
                     "INSERT INTO ordinary_state VALUES (0)")
              .ok());

  db::flush_info_t info;
  REQUIRE(database->flush(info).ok());
  CHECK_EQ(test_flushed_seq(*database), batch_seq_t{1});

  const unsigned changes = catalog_change ? 1 : 2;
  ut_event_t read[2], resume[2], opened;
  unsigned attempts = 0;
  ut_debug_global().set("db.after_snapshot_transaction", [&] {
    const unsigned attempt = attempts++;
    if (attempt < changes) {
      read[attempt].set();
      resume[attempt].wait();
    }
  });

  db_cursor *cursor = nullptr;
  db_status_t query_status;
  std::thread reader([&] {
    query_status = database->open_cursor(
        "SELECT count(k.id), s.v FROM k CROSS JOIN ordinary_state s "
        "GROUP BY s.v",
        false, &cursor);
    opened.set();
  });

  for (unsigned i = 0; i < changes; ++i) {
    require_progress(read[i].wait_for(std::chrono::seconds(5)));
    if (catalog_change) {
      CHECK(database->create_table("other", {}).ok());
    } else {
      CHECK(write_id(*database, i + 2).ok());
      CHECK(database->exec("UPDATE ordinary_state SET v = v + 1").ok());
    }
    CHECK_EQ(test_flushed_seq(*database), batch_seq_t{1});
    resume[i].set();
  }

  require_progress(opened.wait_for(std::chrono::seconds(5)));
  reader.join();
  CHECK_EQ(attempts, 2);
  REQUIRE(query_status.ok());

  query_rows_t rows;
  REQUIRE(cursor->fetch(rows).ok());
  REQUIRE(rows.size() == 1);
  CHECK_EQ(rows[0][0].m_integer, int64_t{catalog_change ? 1 : 3});
  CHECK_EQ(rows[0][1].m_integer, int64_t{catalog_change ? 0 : 2});
  db_cursor::destroy(cursor);
  db_close(database);
}

/** Duplicate declarations and first writes serialize on the same stable
slot. */
static void test_create_races() {
  test_dir_t dir;
  db::options_t options = daily_partition_options();
  options.m_write_lock_timeout_ms = 5000;

  db *database = open_declarations(dir, options);
  std::atomic<bool> start{false};
  std::atomic<int> created{0}, duplicates{0}, errors{0};
  std::vector<std::thread> workers;

  for (int i = 0; i < 8; ++i) {
    workers.emplace_back([&] {
      while (!start.load()) {
        std::this_thread::yield();
      }

      const db_status_t err = database->create_table("same", {5, 0});
      if (err.ok()) {
        ++created;
      } else if (err.code() == DB_INVALID_ARGUMENT) {
        ++duplicates;
      } else {
        ++errors;
      }
    });
  }

  start = true;

  for (auto &worker : workers) {
    worker.join();
  }

  CHECK_EQ(created.load(), 1);
  CHECK_EQ(duplicates.load(), 7);
  CHECK_EQ(errors.load(), 0);

  for (int i = 0; i < 6; ++i) {
    const std::string name = "race" + std::to_string(i);
    db_status_t declared, written, flushed;

    std::thread creator(
        [&] { declared = database->create_table(name, {5, 0}); });

    std::thread writer([&] {
      written = write_declared(*database, name.c_str(), ut_now_us());
    });

    std::thread storage([&] {
      db::flush_info_t info;
      flushed = database->flush(info);
    });
    creator.join();
    writer.join();
    storage.join();
    CHECK(written.ok() && flushed.ok());
    CHECK(declared.ok() || declared.code() == DB_INVALID_ARGUMENT);

    std::vector<db_table_info_t> tables;
    database->collect_tables(tables);

    for (const auto &table : tables) {
      if (table.m_name == name) {
        CHECK(table.m_schema != nullptr);
        CHECK_EQ(table.m_partition_duration_hours,
                 declared.ok() ? uint32_t{5} : uint32_t{24});
      }
    }
  }

  db_close(database);

  for (int i = 0; i < 4; ++i) {
    test_dir_t ordinary_dir;
    database = open_declarations(ordinary_dir, options);
    db_status_t declared, ordinary;

    std::thread creator(
        [&] { declared = database->create_table("conflict", {}); });

    std::thread ddl(
        [&] { ordinary = database->exec("CREATE TABLE conflict(v INT)"); });
    creator.join();
    ddl.join();
    CHECK(declared.ok() != ordinary.ok());

    db_close(database);
    database = open_declarations(ordinary_dir, options);

    db_close(database);
  }
}

/** Write the same column count with a different type after recreating a
name. */
static db_status_t write_replacement(db &database, const char *name,
                                     int64_t time) {
  ingest_field_t f = field_str("v", "new");
  ingest_point_t p = point(time, nullptr, 0, &f, 1);

  return (database.write(name, strlen(name), &p, 1));
}

/** Drop flushes old WAL rows; a pinned unrelated snapshot cannot leak them
back. */
static void test_drop_recreate() {
  test_dir_t dir;
  db::options_t options = *deferred_flush_options();
  options.m_partition_duration_hours = 1;

  db *database = open_declarations(dir, options);
  CHECK(database->create_table("M", {1, 0}).ok());
  CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());

  db::flush_info_t flushed;
  CHECK(database->flush(flushed).ok());

  const uint64_t old_id = db_test_access::storage_handle(*database)
                              .catalog()
                              .m_time_series_tables.at("m")
                              .m_table_id;
  CHECK(write_declared(*database, "m", TEST_BASE_TIME_US + UT_HOUR_US).ok());
  CHECK(
      write_declared(*database, "m", TEST_BASE_TIME_US + 2 * UT_HOUR_US).ok());
  CHECK(write_declared(*database, "other", TEST_BASE_TIME_US).ok());

  std::vector<schema_ref_t> old_schemas;
  db_test_access::collect_schemas(*database, old_schemas);

  db_cursor *other = nullptr;
  REQUIRE(database->open_cursor("SELECT v FROM other", false, &other).ok());
  CHECK(database->drop_table("M").ok());

  const storage_catalog_t &catalog =
      db_test_access::storage_handle(*database).catalog();
  CHECK_EQ(catalog.m_flushed_seq, batch_seq_t{4});
  CHECK(catalog.m_time_series_tables.count("m") == 0);

  db_cursor *missing = nullptr;
  CHECK(database->open_cursor("SELECT * FROM m", false, &missing).code() ==
        DB_ERROR);
  CHECK(missing == nullptr);
  CHECK(database->set_table_options("m", {1}).code() == DB_INVALID_ARGUMENT);
  CHECK(database->create_table("m", {5, 0}).ok());
  CHECK(write_replacement(*database, "m", TEST_BASE_TIME_US).ok());
  CHECK(write_replacement(*database, "m", TEST_BASE_TIME_US + 5 * UT_HOUR_US)
            .ok());

  test_query_t result;
  REQUIRE(query_all(*database, "SELECT v FROM m", result).ok());
  CHECK_EQ(result.m_rows.size(), size_t{2});

  for (const auto &row : result.m_rows) {
    CHECK(row[0].m_string == "new");
  }

  CHECK(old_schemas[0]->m_columns[1].m_data_type == data_type_t::BIGINT);

  query_rows_t rows;
  REQUIRE(other->fetch(rows).ok());
  REQUIRE(rows.size() == 1);
  CHECK_EQ(rows[0][0].m_integer, int64_t{1});
  db_cursor::destroy(other);
  CHECK(database->flush(flushed).ok());

  const uint64_t new_id = catalog.m_time_series_tables.at("m").m_table_id;
  CHECK(new_id > old_id);

  int64_t count = -1;
  CHECK(test_storage_query_int(
            db_test_access::storage_handle(*database),
            "SELECT count(*) FROM _pt_columns WHERE table_id=" +
                std::to_string(old_id),
            count)
            .ok());
  CHECK_EQ(count, int64_t{0});
  CHECK(test_storage_query_int(db_test_access::storage_handle(*database),
                               "SELECT count(*) FROM information_schema.tables "
                               "WHERE table_name LIKE '_pt_t" +
                                   std::to_string(old_id) + "_%'",
                               count)
            .ok());
  CHECK_EQ(count, int64_t{0});

  db_close(database);
  database = open_declarations(dir, options);
  REQUIRE(query_all(*database, "SELECT v FROM m", result).ok());
  CHECK_EQ(result.m_rows.size(), size_t{2});
  CHECK(database->drop_table("m").ok());

  /* Automatic recreation uses the database defaults. */
  CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());

  std::vector<db_table_info_t> tables;
  database->collect_tables(tables);
  REQUIRE(tables.size() == 2);
  CHECK_EQ(tables[0].m_partition_duration_hours, uint32_t{1});
  CHECK(!tables[0].m_retention_hours);
  CHECK(tables[0].m_schema->m_columns[1].m_data_type == data_type_t::BIGINT);

  db_close(database);
  database = open_declarations(dir, options);
  REQUIRE(query_all(*database, "SELECT v FROM m", result).ok());
  CHECK_EQ(result.m_rows.size(), size_t{1});
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{1});
  CHECK(database->flush(flushed).ok());
  CHECK(db_test_access::storage_handle(*database)
            .catalog()
            .m_time_series_tables.at("m")
            .m_table_id > new_id);

  db_close(database);
}

/** Uninitialized declarations can be dropped without leaving stale catalog
views. */
static void test_drop_empty_and_validation() {
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  CHECK(database->create_table("empty", {5, 1}).ok());

  db_cursor *cursor = nullptr;
  CHECK(database->open_cursor("SELECT * FROM empty", false, &cursor).code() ==
        DB_TABLE_NOT_INITIALIZED);
  CHECK(database->drop_table("empty").ok());
  CHECK(database->open_cursor("SELECT * FROM empty", false, &cursor).code() ==
        DB_ERROR);

  std::vector<db_table_info_t> tables;
  database->collect_tables(tables);
  CHECK(tables.empty());
  CHECK(database->create_table("empty", {1, 0}).ok());
  CHECK(database->open_cursor("SELECT * FROM empty", false, &cursor).code() ==
        DB_TABLE_NOT_INITIALIZED);
  CHECK(database->drop_table("empty").ok());
  CHECK(database->exec("CREATE TABLE empty(v INT)").ok());
  CHECK(write_declared(*database, "buffered", TEST_BASE_TIME_US).ok());
  for (const char *name :
       {"empty", "missing", "", "_pt_hidden", "main.empty"}) {
    CHECK(database->drop_table(name).code() == DB_INVALID_ARGUMENT);
  }

  CHECK_EQ(db_test_access::storage_handle(*database).catalog().m_flushed_seq,
           batch_seq_t{0});

  test_query_t result;
  CHECK(query_all(*database, "SELECT count(*) FROM empty", result).ok());
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{0});
  CHECK(database->exec("DROP TABLE empty").ok());
  CHECK(write_declared(*database, "empty", TEST_BASE_TIME_US).ok());
  CHECK(database->drop_table("empty").ok());

  db_close(database);
}

/** Readers finish before deletion, while other tables keep accepting writes. */
static void test_drop_reader_wait(bool timeout) {
  test_dir_t dir;
  db::options_t options = daily_partition_options();
  options.m_write_lock_timeout_ms = timeout ? 20 : 5000;

  db *database = open_declarations(dir, options);
  CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());

  db_cursor *cursor = nullptr;
  REQUIRE(database->open_cursor("SELECT v FROM m", false, &cursor).ok());

  std::atomic<bool> done{false};
  db_status_t dropped;

  std::thread worker([&] {
    dropped = database->drop_table("m");
    done = true;
  });

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "m");

  if (timeout) {
    worker.join();
    CHECK(dropped.code() == DB_LOCK_TIMEOUT);
    CHECK_EQ(db_test_access::storage_handle(*database).catalog().m_flushed_seq,
             batch_seq_t{0});
  } else {
    CHECK(wait_for_schema_writer(*table, done));
    CHECK(write_declared(*database, "other", TEST_BASE_TIME_US).ok());
    CHECK(!done.load());
  }

  query_rows_t rows;
  CHECK(cursor->fetch(rows).ok());
  CHECK_EQ(rows.size(), size_t{1});
  db_cursor::destroy(cursor);

  if (!timeout) {
    worker.join();
    CHECK(dropped.ok());
  } else {
    CHECK(database->drop_table("m").ok());
  }

  CHECK(!table->exists());

  db_close(database);
}

/** Flush and catalog failures preserve the old incarnation or fence all
operations. */
static void test_drop_failures() {
  for (int failure = 0; failure < 5; ++failure) {
    ut_debug_scope debug_scope;

    test_dir_t dir;
    db::options_t options = daily_partition_options();
    db *database = open_declarations(dir, options);
    CHECK(database->create_table("m", {5, 0}).ok());
    CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());

    db::flush_info_t flushed;

    if (failure >= 1 && failure <= 3) {
      CHECK(database->flush(flushed).ok());
    }

    db_table *table = storage_test_access::find_table_slot(
        db_test_access::storage_handle(*database), "m");
    const uint64_t generation = table->generation();

    if (failure == 0) {
      ut_debug_global().arm("storage.append", DB_OUT_OF_MEMORY);
    } else if (failure == 2 || failure == 4) {
      ut_debug_global().arm("storage.commit", DB_IO_ERROR);
    } else {
      ut_debug_global().arm("storage.drop_table", DB_IO_ERROR);
    }

    if (failure == 3) {
      ut_debug_global().arm("storage.rollback", DB_IO_ERROR);
    }

    const db_status_t dropped = database->drop_table("m");
    CHECK(dropped.code() == (failure == 0   ? DB_OUT_OF_MEMORY
                             : failure == 1 ? DB_IO_ERROR
                                            : DB_OUTCOME_UNKNOWN));
    CHECK(table->exists());
    CHECK_EQ(table->generation(), generation);

    if (failure < 2) {
      test_query_t result;
      CHECK(query_all(*database, "SELECT count(*) FROM m", result).ok());
      CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{1});
      CHECK(database->drop_table("m").ok());
      CHECK(database->create_table("m", {1, 0}).ok());
      CHECK(write_replacement(*database, "m", TEST_BASE_TIME_US).ok());
    } else {
      CHECK(database->drop_table("m").code() == DB_FENCED);
      CHECK(database->set_table_options("m", {0}).code() == DB_FENCED);
      CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).code() ==
            DB_FENCED);
    }

    db_close(database);
    database = open_declarations(dir, options);

    test_query_t result;
    CHECK(query_all(*database, "SELECT v FROM m", result).ok());
    CHECK_EQ(result.m_rows.size(), size_t{1});

    if (failure < 2) {
      CHECK(result.m_rows[0][0].m_string == "new");
    } else {
      CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{1});
    }

    db_close(database);
  }
}

/** A request selected on an older incarnation cannot touch its replacement. */
static void test_drop_stale_request(int operation, bool ordinary_replacement) {
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());

  const char *hooks[] = {
      "db.before_write_table_lock", "db.before_write_schema_lock",
      "db.before_existing_table_lock", "db.before_existing_table_lock"};

  std::atomic<bool> paused{false}, resume{false};
  ut_debug_global().set(
      hooks[operation],
      [&] {
        paused = true;

        while (!resume.load()) {
          std::this_thread::yield();
        }
      },
      1);

  db_status_t pending;

  std::thread worker([&] {
    if (operation == 0) {
      pending = write_declared(*database, "m", TEST_BASE_TIME_US);
    } else if (operation == 1) {
      pending = write_table_value(*database, "m", "extra");
    } else if (operation == 2) {
      pending = database->set_table_options("m", {1});
    } else {
      pending = database->drop_table("m");
    }
  });
  CHECK(test_wait_for_worker(paused));
  CHECK(database->drop_table("m").ok());

  if (ordinary_replacement) {
    CHECK(database->exec("CREATE TABLE m(v INT)").ok());
  } else {
    CHECK(database->create_table("m", {5, 0}).ok());
    /* Keep the same schema so a stale write needs the generation check. */
    CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());
  }

  resume = true;
  worker.join();
  ut_debug_global().clear(hooks[operation]);
  CHECK(pending.code() == DB_INVALID_ARGUMENT);

  test_query_t result;
  CHECK(query_all(*database, "SELECT count(*) FROM m", result).ok());
  CHECK_EQ(result.m_rows[0][0].m_integer,
           ordinary_replacement ? int64_t{0} : int64_t{1});

  std::vector<db_table_info_t> tables;
  database->collect_tables(tables);

  if (ordinary_replacement) {
    CHECK(tables.empty());
  } else {
    REQUIRE(tables.size() == 1);
    CHECK_EQ(tables[0].m_partition_duration_hours, uint32_t{5});
    CHECK(tables[0].m_retention_hours == 0);
  }

  db_close(database);
}

/** Repeated deletion and recreation serialize with other-table writes and
flushes. */
static void test_drop_under_flush() {
  ut_debug_scope debug_scope;
  test_dir_t dir;
  db *database = open_declarations(dir, daily_partition_options());
  std::atomic<int> errors{0};
  ut_event_t before_drop, first_other_write, other_flushed;

  /* Let another flush run after DROP's preflush and before its deletion. */
  ut_debug_global().set(
      "db.before_drop_table",
      [&] {
        before_drop.set();
        CHECK(other_flushed.wait_for(std::chrono::seconds(5)));
      },
      1);

  std::thread writer([&] {
    require_progress(before_drop.wait_for(std::chrono::seconds(5)));
    for (int i = 0; i < 50; ++i) {
      if (!write_declared(*database, "other", TEST_BASE_TIME_US).ok()) {
        ++errors;
      }

      if (i == 0) {
        first_other_write.set();
      }
    }
  });

  std::thread storage([&] {
    require_progress(first_other_write.wait_for(std::chrono::seconds(5)));
    for (int i = 0; i < 20; ++i) {
      db::flush_info_t f;
      if (!database->flush(f).ok()) {
        ++errors;
      }

      if (i == 0) {
        CHECK(f.m_writes > 0);
        other_flushed.set();
      }
    }
  });

  for (int i = 0; i < 8; ++i) {
    CHECK(database->create_table("m", {5, 0}).ok());
    CHECK(write_declared(*database, "m", TEST_BASE_TIME_US).ok());
    CHECK(database->drop_table("m").ok());
  }

  writer.join();
  storage.join();
  CHECK_EQ(errors.load(), 0);

  test_query_t result;
  CHECK(query_all(*database, "SELECT count(*) FROM other", result).ok());
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{50});

  db_close(database);
  database = open_declarations(dir, daily_partition_options());
  CHECK(query_all(*database, "SELECT count(*) FROM other", result).ok());
  CHECK_EQ(result.m_rows[0][0].m_integer, int64_t{50});

  std::vector<db_table_info_t> tables;
  database->collect_tables(tables);
  CHECK_EQ(tables.size(), size_t{1});

  db_close(database);
}

/** Default table and namespace waits continue until their holders release. */
static void test_default_lock_wait() {
  test_dir_t dir;
  db::options_t options;
  CHECK(options.m_write_lock_timeout_ms == 0);

  db *database = open_declarations(dir, options);
  CHECK(write_id(*database, 1).ok());

  db_cursor *cursor = nullptr;
  REQUIRE(database->open_cursor("SELECT id FROM k", false, &cursor).ok());

  db_table *table = storage_test_access::find_table_slot(
      db_test_access::storage_handle(*database), "k");
  ut_write_lock<ut_rwlock> names(db_test_access::namespace_lock(*database));

  std::atomic<bool> create_started{false};
  std::atomic<bool> create_done{false};
  std::atomic<bool> write_done{false};
  db_status_t created;
  db_status_t written;

  std::thread creator([&] {
    create_started = true;
    created = database->create_table("next", {});
    create_done = true;
  });

  std::thread writer([&] {
    const ingest_field_t field = field_int("extra", 30);
    const ingest_point_t p = point(TEST_BASE_TIME_US, nullptr, 0, &field, 1);
    written = database->write("k", 1, &p, 1);
    write_done = true;
  });

  CHECK(test_wait_for_worker(create_started));
  CHECK(wait_for_schema_writer(*table, write_done));
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));
  CHECK(!create_done.load());
  CHECK(!write_done.load());

  names.unlock();
  db_cursor::destroy(cursor);
  CHECK(test_wait_for_worker(create_done));
  CHECK(test_wait_for_worker(write_done));
  creator.join();
  writer.join();
  CHECK(created.ok());
  CHECK(written.ok());

  db_close(database);
}

/** Create and Drop honor the namespace deadline; Set requires no namespace. */
static void test_namespace_timeout() {
  test_dir_t dir;
  auto options = daily_partition_options();
  options.m_write_lock_timeout_ms = 20;

  db *database = open_declarations(dir, options);
  CHECK(database->create_table("m", {}).ok());
  {
    ut_write_lock<ut_rwlock> names(db_test_access::namespace_lock(*database));

    const db_status_t created = database->create_table("next", {});
    const db_status_t dropped = database->drop_table("m");
    CHECK(created.code() == DB_LOCK_TIMEOUT);
    CHECK(dropped.code() == DB_LOCK_TIMEOUT);
    CHECK(created.message().find("namespace") != std::string::npos);
    CHECK(dropped.message().find("namespace") != std::string::npos);
    CHECK(database->set_table_options("m", {0}).ok());
  }

  CHECK(database->drop_table("m").ok());
  CHECK(database->create_table("next", {}).ok());

  db_close(database);
}

/** Exercise cache lifetime and S/X behavior. */
int main(int argc, char **argv) {
  static const test_case_t cases[] = {
      {"default_lock_wait", test_default_lock_wait},
      {"namespace_timeout", test_namespace_timeout},
      {"drop_recreate", test_drop_recreate},
      {"drop_empty_and_validation", test_drop_empty_and_validation},
      {"drop_reader_wait", [] { test_drop_reader_wait(false); }},
      {"drop_reader_timeout", [] { test_drop_reader_wait(true); }},
      {"drop_failures", test_drop_failures},
      {"drop_stale_write", [] { test_drop_stale_request(0, true); }},
      {"drop_stale_write_recreated", [] { test_drop_stale_request(0, false); }},
      {"drop_stale_upgrade", [] { test_drop_stale_request(1, true); }},
      {"drop_stale_set", [] { test_drop_stale_request(2, false); }},
      {"drop_stale_drop", [] { test_drop_stale_request(3, false); }},
      {"drop_under_flush", test_drop_under_flush},
      {"schema_publication/success", [] { test_schema_publication(false); }},
      {"schema_publication/wal_failure", [] { test_schema_publication(true); }},
      {"cursor_pin_lifetime", test_cursor_pin_lifetime},
      {"rejected_name_slots", test_rejected_name_slots},
      {"rejected_name_during_upgrade", test_rejected_name_during_upgrade},
      {"cancelled_snapshot/reacquire",
       [] { test_cancelled_snapshot_retry(false); }},
      {"cancelled_snapshot/flush", [] { test_cancelled_snapshot_retry(true); }},
      {"explicit_table_lifecycle", test_explicit_table_lifecycle},
      {"create_validation", test_create_validation},
      {"create_failures", test_create_failures},
      {"create_waits_for_storage", test_create_waits_for_storage},
      {"flush_catalog_snapshot", test_flush_catalog_snapshot},
      {"snapshot_during_flush_prepare", test_snapshot_during_flush_prepare},
      {"snapshot_during_flush_commit",
       [] { test_snapshot_during_flush_commit(false); }},
      {"snapshot_waiting_on_failed_flush",
       [] { test_snapshot_during_flush_commit(true); }},
      {"snapshot_with_force_checkpoint", test_snapshot_with_force_checkpoint},
      {"snapshot_version_retry/catalog",
       [] { test_snapshot_version_retry(true); }},
      {"snapshot_version_retry/serialized",
       [] { test_snapshot_version_retry(false); }},
      {"create_races", test_create_races},
      {"catalog_with_waiting_set", test_catalog_with_waiting_set},
      {"table_lock_guard", test_table_lock_guard},
      {"table_lock_timeout", test_table_lock_timeout},
      {"cursor_write_timeout", test_cursor_write_timeout},
      {"cancelled_query_open/table_wait",
       [] { test_cancelled_query_open(false); }},
      {"cancelled_query_open/snapshot_wait",
       [] { test_cancelled_query_open(true); }},

      {"concurrent_creation", test_concurrent_creation},
      {"shared_lookup", test_shared_lookup},
      {"slot_lifetime", test_slot_lifetime},
      {"slot_claim_recycles", test_slot_claim_recycles},
      {"declared_slot_without_claim", test_declared_slot_without_claim},
      {"installed_slot_without_claim", test_installed_slot_without_claim},
      {"install_requires_unclaimed_slot", test_install_requires_unclaimed_slot},
      {"schema_versions", test_schema_versions},

      {"table_lock_modes", test_table_lock_modes},
      {"writer_progress", test_writer_progress},
      {"write_lock_modes", test_write_lock_modes},
      {"creation_lock", test_creation_lock},

      {"failed_schema_write/before_wait",
       [] { test_failed_schema_write(true); }},
      {"failed_schema_write/during_wait",
       [] { test_failed_schema_write(false); }},

      {"query_lock_order", test_query_lock_order},
      {"mixed_snapshot/hot",
       [] { test_mixed_snapshot_publication(false, false); }},
      {"mixed_snapshot/stored",
       [] { test_mixed_snapshot_publication(true, false); }},
      {"mixed_snapshot/wal_failure",
       [] { test_mixed_snapshot_publication(false, true); }},
      {"cancelled_table_wait/exclusive",
       [] { test_cancelled_table_wait(true); }},
      {"cancelled_table_wait/shared", [] { test_cancelled_table_wait(false); }},
  };

  return (test_main("table_lock-t", argc, argv, cases));
}
