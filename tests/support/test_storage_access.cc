/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * test_storage_access.cc
 *    White-box storage lifecycle checks.
 *
 *-------------------------------------------------------------------------
 */

#include "test_storage_access.h"

/** Close storage handles to exercise subsequent failure paths. */
void storage_test_access::close(storage &st) {
  st.close();

  return;
}

ut_unique_lock_t storage_test_access::lock_flush(storage &st) {
  return (ut_unique_lock_t(st.m_flush_mutex));
}

ut_write_lock<> storage_test_access::lock_snapshot(storage &st) {
  return (ut_write_lock<>(st.m_snapshot_mutex));
}

db_status_t storage_test_access::append(storage &st, batch_seq_t base_seq,
                                        const storage_write_t *writes,
                                        size_t n) {
  const auto flush = lock_flush(st);

  storage_catalog_t next;
  if (const db_status_t err = st.prepare_append(base_seq, writes, n, next);
      !err.ok()) {
    return (err);
  }

  const auto snapshot = lock_snapshot(st);

  if (const db_status_t err = st.m_session.commit(); !err.ok()) {
    return (err);
  }
  st.publish_append(next);

  return (DB_SUCCESS);
}

void storage_test_access::collect_expired_partitions(
    storage &st, int64_t now_us, uint32_t default_retention_hours,
    std::vector<storage_partition_key_t> &expired_partitions) {
  st.collect_expired_partitions(now_us, default_retention_hours,
                                expired_partitions);
}

db_status_t storage_test_access::expire_partitions(
    storage &st,
    const std::vector<storage_partition_key_t> &expired_partitions) {
  return (st.expire_partitions(expired_partitions));
}
