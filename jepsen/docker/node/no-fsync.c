// Test-only: a deliberately broken disk sync for the Raft log, used to check that
// the Jepsen durability scenarios catch a lost acknowledged write. A sync of a
// raft-engine log file (*.raftlog) reports success without syncing, so the log's
// writes stay in lazyfs's cache and are dropped on a simulated power loss, while
// the node still acknowledges them. Every other sync, the state machine's RocksDB
// and the log directory itself included, still reaches the disk: the node must
// restart and serve after the power loss, so the run shows the missing writes
// instead of failing to start. Loaded into demo through LD_PRELOAD only when a
// run passes --no-fsync (make ... NO_FSYNC=1); a normal run never loads it.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <limits.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

static const char LOG_SUFFIX[] = ".raftlog";

// True when fd is a raft-engine log file. Its path comes from /proc/self/fd.
static int is_raft_log(int fd) {
  char link[64], path[PATH_MAX];
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, path, sizeof path - 1);
  if (n <= 0) return 0;
  path[n] = '\0';
  size_t suffix = sizeof LOG_SUFFIX - 1;
  return (size_t)n >= suffix && strcmp(path + n - suffix, LOG_SUFFIX) == 0;
}

int fsync(int fd) {
  static int (*real)(int);
  if (is_raft_log(fd)) return 0;
  if (!real) real = dlsym(RTLD_NEXT, "fsync");
  return real(fd);
}

int fdatasync(int fd) {
  static int (*real)(int);
  if (is_raft_log(fd)) return 0;
  if (!real) real = dlsym(RTLD_NEXT, "fdatasync");
  return real(fd);
}
