/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * db_table.cc
 *    Stable table-cache lookup and insertion.
 *
 *-------------------------------------------------------------------------
 */

#include "db_table.h"

#include <chrono>
#include <mutex>
#include <utility>

#include "ingest.h"
#include "memtable.h"
#include "query.h"
#include "storage.h"
#include "ut.h"

/** Acquire and retain one mode; check database failure outside lock state. */
db_status_t db_table_lock_guard::acquire(storage *st, db_table &table,
                                         db_table_lock_mode_t mode,
                                         const query_cancel *cancel,
                                         uint32_t timeout_ms) {
  ut_a(m_table == nullptr);

  db_status_t err;
  const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

  /* The lock API takes a predicate; capture this operation's diagnostic. */
  auto allowed = [&] {
    if (cancel != nullptr && cancel->requested()) {
      err = DB_INTERRUPTED;
    } else {
      err = st->status();
    }

    if (err.ok() && timeout_ms != 0 &&
        std::chrono::steady_clock::now() >= deadline) {
      err =
          db_status_t(DB_LOCK_TIMEOUT, "table lock wait exceeded " +
                                           std::to_string(timeout_ms) + " ms");
    }

    return (err.ok());
  };

  const bool acquired = mode == db_table_lock_mode_t::EXCLUSIVE
                            ? table.m_table_lock.lock_while(allowed)
                            : table.m_table_lock.lock_shared_while(allowed);
  ut_a(acquired == err.ok());

  if (acquired) {
    m_table = &table;
    m_mode = mode;
  } else {
    release();
  }

  return (err);
}

/** Release exactly the mode this guard acquired, then its slot claim. */
void db_table_lock_guard::release() {
  unlock_mode();

  if (m_storage != nullptr) {
    m_storage->release_table_slot(*m_slot_name);
    m_storage = nullptr;
    m_slot_name = nullptr;
  }

  return;
}

/** Unlock the held mode but keep the slot claim, so an upgrade can reuse it. */
void db_table_lock_guard::unlock_mode() {
  if (m_table == nullptr) {
    return;
  }

  if (m_mode == db_table_lock_mode_t::EXCLUSIVE) {
    m_table->m_table_lock.unlock();
  } else {
    m_table->m_table_lock.unlock_shared();
  }

  m_table = nullptr;
  m_mode = db_table_lock_mode_t::SHARED;

  return;
}

/** Check whether a plan is consistent with the table and schema state.
@return true if the consistency checks pass; allocation may still fail when
  applying the plan */
bool db_table::validate_plan(const ingest_plan_t &plan,
                             const schema_t *current) {
  /* A NULL schema is exactly the case where the plan initializes it. */
  if ((current == nullptr) != plan.initializes_schema()) {
    return (false);
  }

  const size_t n_cols = current != nullptr ? current->m_columns.size() : 0;
  const size_t batch_columns = plan.m_batch.m_columns.size();
  const size_t n_new = plan.m_new_columns.size();
  if (batch_columns == 0 || n_new > batch_columns) {
    return (false);
  }

  /* A batch carries a column prefix. Schema changes must extend the
  current directory, while older batches may omit trailing columns. */
  const size_t base_columns = batch_columns - n_new;
  if (base_columns > n_cols || (n_new != 0 && base_columns != n_cols)) {
    return (false);
  }

  /* A schema change must be based on the current directory, and its columns
  must continue the column ids with new names. */
  if (!plan.m_new_columns.empty()) {
    if (batch_columns > SCHEMA_MAX_COLUMNS) {
      return (false);
    }

    for (size_t i = 0; i < plan.m_new_columns.size(); ++i) {
      const schema_column_t &def = plan.m_new_columns[i];

      if (def.m_id != n_cols + i) {
        return (false);
      }

      if (current != nullptr &&
          schema_find_column(current->m_columns, def.m_name)) {
        return (false);
      }

      for (size_t k = 0; k < i; ++k) {
        if (plan.m_new_columns[k].m_name == def.m_name) {
          return (false);
        }
      }
    }
  }

  for (size_t i = 0; i < batch_columns; ++i) {
    const schema_column_t &column =
        i < n_cols ? current->m_columns[i] : plan.m_new_columns[i - n_cols];
    if (plan.m_batch.m_columns[i].m_data_type != column.m_data_type) {
      return (false);
    }
  }

  return (true);
}

/** Allocate a new version only when this plan adds columns. */
db_status_t db_table::prepare_schema(const ingest_plan_t &plan,
                                     schema_ref_t &out) const {
  schema_ref_t current = schema();
  if (!validate_plan(plan, current.get())) {
    return (DB_CORRUPTION);
  }

  if (plan.m_new_columns.empty()) {
    out = std::move(current);

    return (DB_SUCCESS);
  }

  schema_t *next = ut_new<schema_t>();
  if (next == nullptr) {
    return (DB_OUT_OF_MEMORY);
  }

  if (current != nullptr) {
    *next = *current;
  }

  next->m_name = plan.m_batch.m_table_name;
  next->m_columns.insert(next->m_columns.end(), plan.m_new_columns.begin(),
                         plan.m_new_columns.end());
  out.reset(next);

  return (DB_SUCCESS);
}

/** Retain the version needed to interpret batches after they become visible. */
void db_table::register_schema(schema_ref_t schema) {
  ut_a(schema != nullptr);

  const schema_version_t version =
      static_cast<schema_version_t>(schema->m_columns.size());
  ut_a(version > 0 && version <= SCHEMA_MAX_COLUMNS);

  std::lock_guard<std::mutex> lock(m_schema_mutex);
  const bool inserted = m_versions.emplace(version, std::move(schema)).second;
  ut_a(inserted);
}

void db_table::publish_latest_schema() {
  std::lock_guard<std::mutex> lock(m_schema_mutex);
  ut_a(!m_versions.empty());
  store_latest_schema(m_versions.rbegin()->second);
}

void db_table::store_latest_schema(schema_ref_t schema) {
  ut_lock_guard_t lock(m_latest_schema_mutex);
  m_latest_schema.swap(schema);
}

/** Retain a schema version, or return NULL if it is unknown. */
schema_ref_t db_table::schema(schema_version_t version) const {
  std::lock_guard<std::mutex> lock(m_schema_mutex);
  const auto found = m_versions.find(version);

  return (found == m_versions.end() ? nullptr : found->second);
}

db_status_t db_table::reserve_write(memtable *mt, batch_seq_t seq,
                                    ingest_plan_t &plan, uint64_t &data_bytes) {
  schema_ref_t schema;
  if (const db_status_t err = prepare_schema(plan, schema); !err.ok()) {
    return (err);
  }

  plan.m_batch.m_schema_version =
      static_cast<schema_version_t>(schema->m_columns.size());
  if (const db_status_t err = mt->reserve(seq, plan.m_batch, data_bytes);
      !err.ok()) {
    return (err);
  }

  if (!plan.m_new_columns.empty()) {
    register_schema(std::move(schema));
  }

  return (DB_SUCCESS);
}
