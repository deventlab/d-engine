// Test-only: a deliberately broken disk sync, used to check that the Jepsen
// durability scenarios can fail. Every fsync-family call reports success without
// syncing, so a node's writes stay in lazyfs's cache and are dropped on a
// simulated power loss. Loaded into demo through LD_PRELOAD only when a run
// passes --no-fsync (make ... NO_FSYNC=1); a normal run never loads it.
#include <stddef.h>

int fsync(int fd) { (void)fd; return 0; }
int fdatasync(int fd) { (void)fd; return 0; }
int msync(void *addr, size_t len, int flags) { (void)addr; (void)len; (void)flags; return 0; }
