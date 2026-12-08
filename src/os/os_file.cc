/*-------------------------------------------------------------------------
 *
 * Copyright (c) 2026, The PulseTen Authors
 * SPDX-License-Identifier: Apache-2.0
 *
 * os_file.cc
 *    POSIX implementation of the file layer.
 *
 *-------------------------------------------------------------------------
 */

#include "os_file.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <system_error>
#include <vector>

#include "ut.h"
#include "ut_debug.h"

/** Record the error captured at the failed system call.
@param[in]  error_number  errno of the failed call; 0 for an unexpected EOF
@return DB_IO_ERROR */
static db_status_t os_error(int error_number) {
  if (error_number == 0) {
    return (db_status_t(DB_IO_ERROR, "unexpected end of file"));
  }

  return (db_status_t(
      DB_IO_ERROR,
      std::error_code(error_number, std::generic_category()).message()));
}

/** fsync() retried on EINTR.
@return 0, or -1 with errno set */
static int os_fsync(int fd) {
  int ret;

  do {
    ret = fsync(fd);
  } while (ret != 0 && errno == EINTR);

  return (ret);
}

/** Generate a random nonzero identity for a database and its WAL. */
db_status_t os_generate_uid(uint64_t &uid) {
  uid = 0;

  while (uid == 0) {
    int ret;
    do {
      ret = getentropy(&uid, sizeof(uid));
    } while (ret != 0 && errno == EINTR);
    if (ret != 0) {
      uid = 0;

      return (os_error(errno));
    }
  }

  return (DB_SUCCESS);
}

/** Open a file with the requested creation policy, retrying EINTR. */
db_status_t os_file_open(const char *path, os_file_open_mode_t mode,
                         os_file_t &file) {
  file = OS_FILE_CLOSED;

  int flags = O_RDWR | O_CLOEXEC;
  if (mode == os_file_open_mode_t::OS_FILE_CREATE) {
    flags |= O_CREAT | O_EXCL;
  } else if (mode == os_file_open_mode_t::OS_FILE_OPEN_OR_CREATE) {
    flags |= O_CREAT;
  }

  int fd;
  do {
    fd = open(path, flags, 0644);
  } while (fd < 0 && errno == EINTR);

  if (fd < 0) {
    return (os_error(errno).with_context("cannot open file '" +
                                         std::string(path) + "'"));
  }

  file = fd;

  return (DB_SUCCESS);
}

/** Close a descriptor once and reset it even if close reports an error. */
db_status_t os_file_close(os_file_t &file) {
  if (file == OS_FILE_CLOSED) {
    return (DB_SUCCESS);
  }

  /* Never retry close(): on EINTR the descriptor is already released. */
  const int ret = close(file);
  file = OS_FILE_CLOSED;

  return (ret == 0 ? DB_SUCCESS : os_error(errno));
}

/** Write the whole buffer at an offset, retrying partial writes and EINTR. */
db_status_t os_file_write(os_file_t file, const void *buf, size_t n,
                          uint64_t offset) {
  const char *p = static_cast<const char *>(buf);

  while (n > 0) {
    const ssize_t ret = pwrite(file, p, n, static_cast<off_t>(offset));

    if (ret < 0) {
      if (errno == EINTR) {
        continue;
      }

      return (os_error(errno));
    }

    if (ret == 0) {
      return (os_error(EIO));
    }

    p += ret;
    n -= static_cast<size_t>(ret);
    offset += static_cast<uint64_t>(ret);
  }

  return (DB_SUCCESS);
}

/** Read the complete buffer at an offset; an early EOF is an error. */
db_status_t os_file_read(os_file_t file, void *buf, size_t n, uint64_t offset) {
  char *p = static_cast<char *>(buf);

  while (n > 0) {
    const ssize_t ret = pread(file, p, n, static_cast<off_t>(offset));

    if (ret < 0) {
      if (errno == EINTR) {
        continue;
      }

      return (os_error(errno));
    }

    if (ret == 0) {
      /* End of file before n bytes. */
      return (os_error(0));
    }

    p += ret;
    n -= static_cast<size_t>(ret);
    offset += static_cast<uint64_t>(ret);
  }

  return (DB_SUCCESS);
}

/** Sync file data and size using the platform's supported operation. */
db_status_t os_file_sync(os_file_t file) {
#ifdef PT_TESTING
  if (const db_status_t err = UT_DEBUG_FAULT("os_file.sync"); !err.ok()) {
    return (err);
  }
#endif
  int ret;

#if defined(__APPLE__)
  do {
    ret = fcntl(file, F_FULLFSYNC);
  } while (ret != 0 && errno == EINTR);

  if (ret == 0) {
    return (DB_SUCCESS);
  }

  /* Some file systems do not support F_FULLFSYNC; fall back to fsync. */
  if (errno != ENOTSUP && errno != EINVAL) {
    return (os_error(errno));
  }

  ret = os_fsync(file);

#elif defined(__linux__)
  do {
    ret = fdatasync(file);
  } while (ret != 0 && errno == EINTR);

#else
  ret = os_fsync(file);
#endif /* defined(__APPLE__) */

  return (ret == 0 ? DB_SUCCESS : os_error(errno));
}

/** Read the file size through its open descriptor. */
db_status_t os_file_size(os_file_t file, uint64_t &size) {
  size = 0;
  struct stat st;

  if (fstat(file, &st) != 0) {
    return (os_error(errno));
  }

  size = static_cast<uint64_t>(st.st_size);

  return (DB_SUCCESS);
}

/** Truncate a file to the requested size, retrying EINTR. */
db_status_t os_file_truncate(os_file_t file, uint64_t size) {
  int ret;

  do {
    ret = ftruncate(file, static_cast<off_t>(size));
  } while (ret != 0 && errno == EINTR);

  return (ret == 0 ? DB_SUCCESS : os_error(errno));
}

/** Acquire an exclusive advisory file lock without waiting. */
db_status_t os_file_try_lock(os_file_t file) {
  int ret;

  do {
    ret = flock(file, LOCK_EX | LOCK_NB);
  } while (ret != 0 && errno == EINTR);

  if (ret == 0) {
    return (DB_SUCCESS);
  }

  if (errno == EWOULDBLOCK) {
    return (os_error(errno).with_code(DB_LOCKED));
  }

  return (os_error(errno));
}

/** Inspect the directory entry itself, without following a symbolic link. */
db_status_t os_file_is_regular(const char *path, bool &regular) {
  struct stat info{};
  int ret;
  do {
    ret = lstat(path, &info);
  } while (ret != 0 && errno == EINTR);

  if (ret != 0) {
    return (os_error(errno).with_context("cannot inspect file '" +
                                         std::string(path) + "'"));
  }

  regular = S_ISREG(info.st_mode);

  return (DB_SUCCESS);
}

/** Remove a file, accepting an already absent path. */
db_status_t os_file_delete_if_exists(const char *path) {
  if (unlink(path) != 0 && errno != ENOENT) {
    return (os_error(errno).with_context("cannot remove file '" +
                                         std::string(path) + "'"));
  }

  return (DB_SUCCESS);
}

/** Publish a new name without replacing an existing file. */
db_status_t os_file_rename_noreplace(const char *from, const char *to) {
  /* link() fails with EEXIST instead of replacing the target. */
  if (link(from, to) != 0) {
    return (os_error(errno).with_context(
        "cannot publish file '" + std::string(from) + "' as '" + to + "'"));
  }

  if (unlink(from) != 0) {
    return (os_error(errno).with_context("cannot remove temporary file '" +
                                         std::string(from) + "'"));
  }

  return (DB_SUCCESS);
}

/** Read every entry of an open stream except "." and "..".
@return 0, or the errno of the failed readdir() */
static int os_dir_read(DIR *dir, std::vector<std::string> &names) {
  for (;;) {
    errno = 0;
    const struct dirent *entry = readdir(dir);
    if (entry == nullptr) {
      return (errno);
    }

    if (strcmp(entry->d_name, ".") != 0 && strcmp(entry->d_name, "..") != 0) {
      names.push_back(entry->d_name);
    }
  }
}

/** List a directory's entries, without "." and "..". */
db_status_t os_dir_list(const char *path, std::vector<std::string> &names) {
  ut_a(names.empty());

  DIR *dir = opendir(path);
  if (dir == nullptr) {
    return (os_error(errno).with_context("cannot list directory '" +
                                         std::string(path) + "'"));
  }

  const int error = os_dir_read(dir, names);
  closedir(dir);

  if (error != 0) {
    return (os_error(error).with_context("cannot list directory '" +
                                         std::string(path) + "'"));
  }

  return (DB_SUCCESS);
}

/** Open a relative name without following links or blocking on FIFOs. */
os_file_t os_file_openat(os_file_t dir, const char *name, int flags) {
  int fd;
  do {
    fd = openat(dir, name, flags | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0644);
  } while (fd < 0 && errno == EINTR);

  return (fd < 0 ? OS_FILE_CLOSED : fd);
}

/** List an open directory; reopening "." gives the stream its own offset. */
db_status_t os_dir_list_open(os_file_t dir, std::vector<std::string> &names) {
  ut_a(names.empty());

  os_file_t copy = os_file_openat(dir, ".", O_RDONLY | O_DIRECTORY);
  if (copy == OS_FILE_CLOSED) {
    return (os_error(errno).with_context("cannot list directory"));
  }

  DIR *stream = fdopendir(copy);
  if (stream == nullptr) {
    const int error = errno;
    static_cast<void>(os_file_close(copy));

    return (os_error(error).with_context("cannot list directory"));
  }

  /* closedir() also closes the copied descriptor. */
  const int error = os_dir_read(stream, names);
  closedir(stream);

  if (error != 0) {
    return (os_error(error).with_context("cannot list directory"));
  }

  return (DB_SUCCESS);
}

/** Create a directory and make its entry durable by syncing the parent. */
db_status_t os_dir_create(const char *path) {
  /* Prepare the parent path before creating anything. Ignore trailing
  slashes when finding the directory entry's containing directory. */
  std::string parent = path;

  while (parent.size() > 1 && parent.back() == '/') {
    parent.pop_back();
  }

  const size_t slash = parent.find_last_of('/');
  if (slash == std::string::npos) {
    parent.assign(1, '.');
  } else {
    parent.resize(slash == 0 ? 1 : slash);
  }

  if (mkdir(path, 0755) != 0) {
    if (errno != EEXIST) {
      return (os_error(errno).with_context("cannot create directory '" +
                                           std::string(path) + "'"));
    }

    /* Something exists there; it must be a directory. */
    struct stat st;
    if (stat(path, &st) != 0) {
      return (os_error(errno).with_context("cannot create directory '" +
                                           std::string(path) + "'"));
    }

    if (!S_ISDIR(st.st_mode)) {
      return (os_error(ENOTDIR).with_context("cannot create directory '" +
                                             std::string(path) + "'"));
    }
  }

  /* Sync even if it already existed: a previous create may have failed
  here, leaving a directory whose entry was not made durable. */
  return (os_dir_sync(parent.c_str()));
}

/** Resolve a directory before storing paths for later file operations. */
db_status_t os_dir_resolve(const char *path, std::string &resolved) {
  ut_a(resolved.empty());

  if (path == nullptr || path[0] == '\0') {
    return (DB_INVALID_ARGUMENT);
  }

  char *absolute;
  do {
    absolute = realpath(path, nullptr);
  } while (absolute == nullptr && errno == EINTR);
  if (absolute == nullptr) {
    return (errno == ENOMEM
                ? DB_OUT_OF_MEMORY
                : os_error(errno).with_context("cannot resolve directory '" +
                                               std::string(path) + "'"));
  }

  resolved = absolute;
  free(absolute);

  return (DB_SUCCESS);
}

/** Sync directory entries after file creation, removal or renaming. */
db_status_t os_dir_sync(const char *path) {
  int fd;
  do {
    fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  } while (fd < 0 && errno == EINTR);

  if (fd < 0) {
    return (os_error(errno).with_context("cannot sync directory '" +
                                         std::string(path) + "'"));
  }

  /* Close on either outcome; a sync failure stays the result. */
  os_file_t dir = fd;
  const db_status_t err = os_dir_sync_open(dir).with_context(
      "cannot sync directory '" + std::string(path) + "'");
  const db_status_t close_err = os_file_close(dir);

  if (!err.ok()) {
    return (err);
  }

  return (close_err);
}

#ifdef __APPLE__
#ifdef PT_TESTING
thread_local int (*os_test_dir_fullsync)(int) = nullptr;
#endif

static int os_dir_fullsync(os_file_t dir) {
#ifdef PT_TESTING
  if (os_test_dir_fullsync != nullptr) {
    return (os_test_dir_fullsync(dir));
  }
#endif
  return (fcntl(dir, F_FULLFSYNC));
}
#endif

/** Sync an open directory, retrying EINTR. On macOS, fsync() leaves the entry
in the drive's cache, so ask for F_FULLFSYNC as file syncs do. */
db_status_t os_dir_sync_open(os_file_t dir) {
  int ret;

#if defined(__APPLE__)
  do {
    ret = os_dir_fullsync(dir);
  } while (ret != 0 && errno == EINTR);

  if (ret == 0) {
    return (DB_SUCCESS);
  }

  /* Some file systems do not support F_FULLFSYNC; fall back to fsync. */
  if (errno != ENOTSUP && errno != EINVAL) {
    return (os_error(errno));
  }
#endif /* defined(__APPLE__) */

  ret = os_fsync(dir);

  return (ret == 0 ? DB_SUCCESS : os_error(errno));
}
