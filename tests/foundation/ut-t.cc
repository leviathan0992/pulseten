/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * ut-t.cc
 *    Tests for the ut module: branch hints, assertions, error codes and
 *    statuses, CRC-32C, and mutex ownership checks.
 *
 * Covers: src/ut/ut.h, src/ut/ut.cc
 *
 *-------------------------------------------------------------------------
 */

#include "ut.h"

#include <chrono>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <signal.h>
#include <string>
#include <thread>
#include <type_traits>

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include "test_util.h"
#include "ut_debug.h"

/** Run fn in a child process and capture its standard error.
@return true if the child was terminated by SIGABRT */
static bool aborts(void (*fn)(), std::string &output) {
  int fds[2];

  if (pipe(fds) != 0) {
    return (false);
  }

  pid_t pid = fork();
  if (pid < 0) {
    return (false);
  }

  if (pid == 0) {
    dup2(fds[1], STDERR_FILENO);
    close(fds[0]);
    close(fds[1]);
    fn();
    _exit(0);
  }

  close(fds[1]);

  char buf[512];

  ssize_t n;
  while ((n = read(fds[0], buf, sizeof(buf))) > 0) {
    output.append(buf, static_cast<size_t>(n));
  }

  close(fds[0]);

  int status = 0;
  waitpid(pid, &status, 0);

  return (WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
}

/** Fail an assertion; run in a child process. */
static void ut_a_false() {
  ut_a(1 + 1 == 3);

  return;
}

/** Pass an assertion. */
static void ut_a_true() {
  ut_a(1 + 1 == 2);

  return;
}

/** Reach ut_error; run in a child process. */
static void ut_error_reached() {
  ut_error;

  return;
}

/** Fail a debug assertion; run in a child process. */
static void ut_ad_false() {
  ut_ad(false);

  return;
}

/** ut_a() aborts with the condition, file and line when false. */
static void test_ut_a() {
  std::string out;
  CHECK(aborts(ut_a_false, out));
  CHECK(out.find("1 + 1 == 3") != std::string::npos);
  CHECK(out.find("ut-t.cc") != std::string::npos);

  out.clear();
  CHECK(!aborts(ut_a_true, out));

  return;
}

/** ut_error aborts and says the code was unreachable. */
static void test_ut_error() {
  std::string out;
  CHECK(aborts(ut_error_reached, out));
  CHECK(out.find("unreachable") != std::string::npos);

  return;
}

/** ut_ad() checks only in debug builds and evaluates nothing otherwise. */
static void test_ut_ad() {
  std::string out;
  int evaluated = 0;
  ut_ad(++evaluated > 0);
#ifdef PT_DEBUG
  CHECK(evaluated == 1);
  CHECK(aborts(ut_ad_false, out));
#else
  CHECK(evaluated == 0);
  CHECK(!aborts(ut_ad_false, out));
#endif /* PT_DEBUG */

  return;
}

/** Branch hints preserve truth values and always produce bool. */
static void test_branch_hint_values() {
  static_assert(std::is_same_v<decltype(UT_LIKELY(2)), bool>);
  static_assert(std::is_same_v<decltype(UT_UNLIKELY(2)), bool>);
  static_assert(UT_LIKELY(true));
  static_assert(!UT_LIKELY(false));
  static_assert(UT_UNLIKELY(true));
  static_assert(!UT_UNLIKELY(false));
  static_assert(!UT_LIKELY(nullptr));
  static_assert(!UT_UNLIKELY(nullptr));

  const int64_t values[] = {0, 1, -1, 2, INT64_MIN};
  for (int64_t value : values) {
    const bool expected = value != 0;
    CHECK_EQ(UT_LIKELY(value), expected);
    CHECK_EQ(UT_UNLIKELY(value), expected);
  }

  CHECK(UT_LIKELY(UINT64_MAX));
  CHECK(UT_UNLIKELY(UINT64_MAX));
  CHECK(UT_LIKELY(0.25));
  CHECK(UT_UNLIKELY(0.25));
  CHECK(!UT_LIKELY(-0.0));
  CHECK(!UT_UNLIKELY(-0.0));

  int value = 1;
  int *pointer = &value;
  CHECK(UT_LIKELY(pointer));
  CHECK(UT_UNLIKELY(pointer));

  pointer = nullptr;
  CHECK(!UT_LIKELY(pointer));
  CHECK(!UT_UNLIKELY(pointer));

  return;
}

/** A condition that counts explicit bool conversions and forbids negation. */
struct branch_condition_t {
  /** Truth value returned by conversion. */
  bool m_value{false};

  /** Number of bool conversions performed. */
  int m_conversions{0};

  /** Convert once per use in a boolean condition. */
  explicit operator bool() {
    ++m_conversions;

    return (m_value);
  }

  /** Branch hints must not depend on overloaded logical negation. */
  bool operator!() const = delete;
};

/** Branch hints evaluate and convert once, preserving short-circuiting. */
static void test_branch_hint_evaluation() {
  int evaluated = 0;
  CHECK(!UT_LIKELY(evaluated++));
  CHECK_EQ(evaluated, 1);
  CHECK(UT_LIKELY(evaluated++));
  CHECK_EQ(evaluated, 2);

  evaluated = 0;
  CHECK(!UT_UNLIKELY(evaluated++));
  CHECK_EQ(evaluated, 1);
  CHECK(UT_UNLIKELY(evaluated++));
  CHECK_EQ(evaluated, 2);

  evaluated = 0;
  CHECK(!(UT_LIKELY(false) && ++evaluated));
  CHECK(UT_UNLIKELY(true) || ++evaluated);
  CHECK(!UT_LIKELY(false && ++evaluated));
  CHECK(UT_UNLIKELY(true || ++evaluated));
  CHECK_EQ(evaluated, 0);

  branch_condition_t condition;
  CHECK(!UT_LIKELY(condition));
  CHECK_EQ(condition.m_conversions, 1);
  CHECK(!UT_UNLIKELY(condition));
  CHECK_EQ(condition.m_conversions, 2);

  condition.m_value = true;
  CHECK(UT_LIKELY(condition));
  CHECK_EQ(condition.m_conversions, 3);
  CHECK(UT_UNLIKELY(condition));
  CHECK_EQ(condition.m_conversions, 4);

  return;
}

/** Event waits leave the business mutex available to the producer. */
static void test_event_wait_releases_mutex() {
  ut_mutex_t mutex;
  ut_event_t event;
  bool ready = false;
  ut_unique_lock_t lock(mutex);
  ut_ad(mutex.is_owned());

  const uint64_t signal_count = event.reset();

  std::thread producer([&] {
    ut_lock_guard_t producer_lock(mutex);
    ut_ad(mutex.is_owned());

    ready = true;
    event.set();
  });

  lock.unlock();
  CHECK(event.wait_for(std::chrono::seconds(5), signal_count));
  lock.lock();
  ut_ad(mutex.is_owned());
  CHECK(ready);

  lock.unlock();
  producer.join();
  ut_ad(!mutex.is_owned());

  return;
}

/** Exclusive locks exclude both modes; shared locks admit another reader. */
static void test_shared_mutex() {
  ut_shared_mutex_t mutex;
  std::unique_lock<ut_shared_mutex_t> writer(mutex);
  ut_ad(mutex.is_owned());
  ut_ad(!mutex.is_owned_shared());

  bool exclusive_blocked = false;
  bool shared_blocked = false;

  std::thread blocked([&] {
    ut_ad(!mutex.is_owned());
    ut_ad(!mutex.is_owned_shared());

    std::unique_lock<ut_shared_mutex_t> other_writer(mutex, std::try_to_lock);
    exclusive_blocked = !other_writer.owns_lock();

    std::shared_lock<ut_shared_mutex_t> other_reader(mutex, std::try_to_lock);
    shared_blocked = !other_reader.owns_lock();
    ut_ad(!mutex.is_owned());
    ut_ad(!mutex.is_owned_shared());
  });

  blocked.join();
  CHECK(exclusive_blocked);
  CHECK(shared_blocked);

  writer.unlock();
  ut_ad(!mutex.is_owned());

  std::shared_lock<ut_shared_mutex_t> reader(mutex);
  ut_ad(!mutex.is_owned());
  ut_ad(mutex.is_owned_shared());

  bool shared_acquired = false;

  std::thread concurrent_reader([&] {
    ut_ad(!mutex.is_owned_shared());

    std::unique_lock<ut_shared_mutex_t> other_writer(mutex, std::try_to_lock);
    exclusive_blocked = !other_writer.owns_lock();

    std::shared_lock<ut_shared_mutex_t> other_reader(mutex);
    shared_acquired = other_reader.owns_lock();
    ut_ad(!mutex.is_owned());
    ut_ad(mutex.is_owned_shared());

    other_reader.unlock();
    ut_ad(!mutex.is_owned_shared());
  });

  concurrent_reader.join();
  CHECK(exclusive_blocked);
  CHECK(shared_acquired);
  ut_ad(mutex.is_owned_shared());

  /* Unlocking one shared mutex must not clear another one's ownership. */
  ut_shared_mutex_t second;
  std::shared_lock<ut_shared_mutex_t> second_reader(second);
  reader.unlock();
  ut_ad(!mutex.is_owned_shared());
  ut_ad(second.is_owned_shared());

  second_reader.unlock();
  ut_ad(!second.is_owned_shared());

  std::shared_lock<ut_shared_mutex_t> try_reader(mutex, std::try_to_lock);
  if (try_reader.owns_lock()) {
    ut_ad(mutex.is_owned_shared());

    try_reader.unlock();
    ut_ad(!mutex.is_owned_shared());
  }

  std::unique_lock<ut_shared_mutex_t> try_writer(mutex, std::try_to_lock);
  if (try_writer.owns_lock()) {
    ut_ad(mutex.is_owned());

    try_writer.unlock();
    ut_ad(!mutex.is_owned());
  }

  return;
}

#ifdef PT_DEBUG
/** The owner is distinguished from another thread while the mutex is locked. */
static void test_mutex_owner() {
  ut_mutex_t mutex;
  CHECK(!mutex.is_owned());

  mutex.lock();
  CHECK(mutex.is_owned());

  std::thread other([&] {
    CHECK(!mutex.is_owned());
    CHECK(!mutex.try_lock());
  });

  other.join();

  CHECK(mutex.is_owned());

  mutex.unlock();
  CHECK(!mutex.is_owned());

  if (mutex.try_lock()) {
    CHECK(mutex.is_owned());

    mutex.unlock();
    CHECK(!mutex.is_owned());
  }

  return;
}

/** Check an unheld lock; run in a child process. */
static void mutex_missing_lock() {
  ut_mutex_t mutex;
  ut_ad(mutex.is_owned());

  return;
}

/** Recursively acquire a non-recursive mutex; run in a child process. */
static void mutex_recursive_lock() {
  ut_mutex_t mutex;
  mutex.lock();
  mutex.lock();

  return;
}

/** Try to unlock from another thread; run in a child process. */
static void mutex_wrong_unlock() {
  ut_mutex_t mutex;
  mutex.lock();

  std::thread other([&] { mutex.unlock(); });
  other.join();

  return;
}

/** Missing ownership, recursive locking and foreign unlocking fail early. */
static void test_mutex_assertions() {
  std::string out;
  CHECK(aborts(mutex_missing_lock, out));
  CHECK(out.find("mutex.is_owned()") != std::string::npos);

  out.clear();
  CHECK(aborts(mutex_recursive_lock, out));

  out.clear();
  CHECK(aborts(mutex_wrong_unlock, out));

  return;
}

/** Reacquire an exclusive lock; run in a child process. */
static void shared_mutex_recursive_writer() {
  ut_shared_mutex_t mutex;
  mutex.lock();
  mutex.lock();

  return;
}

/** Reacquire a shared lock; run in a child process. */
static void shared_mutex_recursive_reader() {
  ut_shared_mutex_t mutex;
  mutex.lock_shared();
  mutex.lock_shared();

  return;
}

/** Upgrade without unlocking; run in a child process. */
static void shared_mutex_upgrade() {
  ut_shared_mutex_t mutex;
  mutex.lock_shared();
  static_cast<void>(mutex.try_lock());

  return;
}

/** Downgrade without unlocking; run in a child process. */
static void shared_mutex_downgrade() {
  ut_shared_mutex_t mutex;
  mutex.lock();
  static_cast<void>(mutex.try_lock_shared());

  return;
}

/** Release another thread's exclusive lock; run in a child process. */
static void shared_mutex_wrong_writer() {
  ut_shared_mutex_t mutex;
  mutex.lock();

  std::thread other([&] { mutex.unlock(); });
  other.join();

  return;
}

/** Release another thread's shared lock; run in a child process. */
static void shared_mutex_wrong_reader() {
  ut_shared_mutex_t mutex;
  mutex.lock_shared();

  std::thread other([&] { mutex.unlock_shared(); });
  other.join();

  return;
}

/** Release a shared lock as exclusive; run in a child process. */
static void shared_mutex_wrong_mode() {
  ut_shared_mutex_t mutex;
  mutex.lock_shared();
  mutex.unlock();

  return;
}

/** Invalid ownership and mode transitions abort before reaching the OS lock. */
static void test_shared_mutex_assertions() {
  void (*cases[])() = {
      shared_mutex_recursive_writer, shared_mutex_recursive_reader,
      shared_mutex_upgrade,          shared_mutex_downgrade,
      shared_mutex_wrong_writer,     shared_mutex_wrong_reader,
      shared_mutex_wrong_mode};

  for (void (*fn)() : cases) {
    std::string out;
    CHECK(aborts(fn, out));
    CHECK(out.find("ut.cc") != std::string::npos);
  }

  return;
}
#else
static_assert(std::is_same<ut_mutex_t, std::mutex>::value,
              "release mutex must remain the standard type");
static_assert(std::is_same<ut_shared_mutex_t, std::shared_mutex>::value,
              "release shared mutex must remain the standard type");
#endif /* PT_DEBUG */

/** Every error code has its own non-empty description. */
static void test_strerr() {
  const dberr_t codes[] = {DB_SUCCESS,
                           DB_ERROR,
                           DB_OUT_OF_MEMORY,
                           DB_IO_ERROR,
                           DB_CORRUPTION,
                           DB_INVALID_ARGUMENT,
                           DB_FENCED,
                           DB_LOCKED,
                           DB_SCHEMA_CONFLICT,
                           DB_LIMIT_EXCEEDED,
                           DB_OUTCOME_UNKNOWN,
                           DB_INTERRUPTED,
                           DB_TABLE_NOT_INITIALIZED,
                           DB_LOCK_TIMEOUT};

  std::set<std::string> seen;

  for (size_t i = 0; i < sizeof(codes) / sizeof(codes[0]); ++i) {
    const char *text = ut_strerr(codes[i]);
    CHECK(text != nullptr && text[0] != '\0');
    CHECK(seen.insert(text).second);
    CHECK(strcmp(text, "unknown error") != 0);
  }

  return;
}

/** Status values own their diagnostics, copy safely and keep code and message
together. */
static void test_status() {
  const db_status_t success;
  CHECK(success.ok());
  CHECK(success.code() == DB_SUCCESS);
  CHECK(success.message().empty());
  CHECK(success.with_context("ignored").ok());

  const db_status_t generic = DB_IO_ERROR;
  CHECK(!generic.ok());
  CHECK(generic.message() == ut_strerr(DB_IO_ERROR));

  std::string text = "original cause";
  const db_status_t original(DB_IO_ERROR, text);
  text = "changed by caller";

  const db_status_t copy = original;
  CHECK(copy.message() == "original cause");

  db_status_t transferred;

  std::thread worker([&] {
    const db_status_t local = original.with_context("write WAL");
    transferred = local;
  });

  worker.join();
  CHECK(transferred.code() == DB_IO_ERROR);
  CHECK(transferred.message() == "write WAL: original cause");
  CHECK(original.message() == "original cause");

  const db_status_t rejected = transferred.with_code(DB_FENCED);
  CHECK(rejected.code() == DB_FENCED);
  CHECK(rejected.message() == transferred.message());
  CHECK(rejected.with_code(DB_SUCCESS).message().empty());
  CHECK(db_status_t(DB_SUCCESS, "ignored").message().empty());
  CHECK(db_status_t(DB_CORRUPTION, "").message() == ut_strerr(DB_CORRUPTION));

  return;
}

/** CRC-32C gives the standard check value, also when chained. */
static void test_crc32c() {
  /* Standard check value of CRC-32C. */
  CHECK(ut_crc32c("123456789", 9, 0) == 0xE3069283);
  CHECK(ut_crc32c("", 0, 0) == 0);

  /* Chaining over a split buffer gives the same result. */
  CHECK(ut_crc32c("6789", 4, ut_crc32c("12345", 5, 0)) == 0xE3069283);

  /* An unaligned buffer with full words and a tail, using a nonzero seed. */
  alignas(uint64_t) const char input[] = "x1234567890123456789012345";
  const char *data = input + 1;
  constexpr size_t len = sizeof(input) - 2;

  for (size_t split = 0; split <= len; ++split) {
    const uint32_t prefix = ut_crc32c(data, split, 0x13579BDF);
    CHECK(ut_crc32c(data + split, len - split, prefix) == 0xF816BFBD);
  }

  return;
}

/** UTC literals preserve negative timestamps and microsecond boundaries. */
static void test_timestamp_literals() {
  CHECK_EQ(ut_timestamp_literal(0), "TIMESTAMP '1970-01-01 00:00:00.000000'");
  CHECK_EQ(ut_timestamp_literal(-1), "TIMESTAMP '1969-12-31 23:59:59.999999'");
  CHECK_EQ(ut_timestamp_literal(-UT_HOUR_US),
           "TIMESTAMP '1969-12-31 23:00:00.000000'");
  CHECK_EQ(ut_timestamp_literal(UT_DAY_US + UT_HOUR_US + 123456),
           "TIMESTAMP '1970-01-02 01:00:00.123456'");

  return;
}

/** Production macros discard unavailable names and all side effects. */
static void test_debug_macros_disabled() {
  int evaluated = 0;

  CHECK(UT_DEBUG_FAULT(++evaluated).ok());
  UT_DEBUG_SYNC(++evaluated);

  CHECK(UT_DEBUG_FAULT(unavailable_name).ok());
  UT_DEBUG_SYNC(unavailable_name);

  CHECK_EQ(evaluated, 0);

  return;
}

/** Run diagnostics, encoding, time and synchronization tests. */
int main(int argc, char **argv) {
  static const test_case_t cases[] = {
      {"debug_macros_disabled", test_debug_macros_disabled},
      {"timestamp_literals", test_timestamp_literals},
      {"ut_a", test_ut_a},
      {"ut_error", test_ut_error},
      {"ut_ad", test_ut_ad},
      {"branch_hint_values", test_branch_hint_values},
      {"branch_hint_evaluation", test_branch_hint_evaluation},
      {"event_wait_releases_mutex", test_event_wait_releases_mutex},
      {"shared_mutex", test_shared_mutex},
#ifdef PT_DEBUG
      {"mutex_owner", test_mutex_owner},
      {"mutex_assertions", test_mutex_assertions},
      {"shared_mutex_assertions", test_shared_mutex_assertions},
#endif /* PT_DEBUG */
      {"strerr", test_strerr},
      {"status", test_status},
      {"crc32c", test_crc32c},
  };

  return (test_main("ut-t", argc, argv, cases));
}
