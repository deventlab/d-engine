// Test-only, loaded only in lazyfs runs (LAZYFS=1). After a simulated power loss
// lazyfs 0.2.0 returns no data for a direct read of a file that is no longer in
// its cache, although the file is intact on disk, and d-engine's RocksDB reads
// with O_DIRECT. Clearing O_DIRECT when a file is opened keeps those reads
// working. fsync still reaches the disk, so durability is tested the same way.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdarg.h>
#include <sys/types.h>

static int needs_mode(int flags) {
  return (flags & O_CREAT) || ((flags & O_TMPFILE) == O_TMPFILE);
}

#define WRAP_OPEN(name)                                                  \
  int name(const char *path, int flags, ...) {                           \
    static int (*real)(const char *, int, ...);                          \
    mode_t mode = 0;                                                     \
    if (needs_mode(flags)) {                                             \
      va_list ap;                                                        \
      va_start(ap, flags);                                               \
      mode = va_arg(ap, mode_t);                                         \
      va_end(ap);                                                        \
    }                                                                    \
    if (!real) real = dlsym(RTLD_NEXT, #name);                           \
    return real(path, flags & ~O_DIRECT, mode);                          \
  }

#define WRAP_OPENAT(name)                                                \
  int name(int dirfd, const char *path, int flags, ...) {                \
    static int (*real)(int, const char *, int, ...);                     \
    mode_t mode = 0;                                                     \
    if (needs_mode(flags)) {                                             \
      va_list ap;                                                        \
      va_start(ap, flags);                                               \
      mode = va_arg(ap, mode_t);                                         \
      va_end(ap);                                                        \
    }                                                                    \
    if (!real) real = dlsym(RTLD_NEXT, #name);                           \
    return real(dirfd, path, flags & ~O_DIRECT, mode);                   \
  }

WRAP_OPEN(open)
WRAP_OPEN(open64)
WRAP_OPENAT(openat)
WRAP_OPENAT(openat64)
