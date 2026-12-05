# What d-engine guarantees

> DRAFT for review. Statuses below come from the v0.2.5 Jepsen runs. Each one
> must be earned again on the commit named here before this file is merged.

Applies to d-engine v0.3.0, tested on commit `<sha>`.

## How to read this

- A promise is stated in terms of what a client sees: the replies it gets and
  the data it reads back. How d-engine achieves it is not part of the promise.
- Each promise has four parts: **Claim**, **Conditions**, **Evidence**, **Limits**.
- A passing test is evidence, not proof. It can find bugs; it cannot show there
  are none.
- **Verified**: tested, no violation found. **Observed**: no violation seen, but
  the test could not catch one. **Not yet verified**: promised, no evidence yet.
  **Known issue**: a limit we know about.

## Overview

| ID | Promise | Status |
| --- | --- | --- |
| C-1 | Acknowledged writes are never lost | Verified, partly |
| C-2 | Reads and writes are linearizable (default read policy) | Verified |
| C-3 | Lease reads are linearizable | Known issue |
| C-4 | Eventually consistent reads only return committed data | Not yet verified |
| C-5 | The cluster serves again once a majority is back | Not yet verified |
| C-6 | The cluster recovers after a restart | Not yet verified |
| C-7 | A single node can grow into a cluster | Not yet verified |
| C-8 | Learners never affect availability | Observed |
| C-9 | Promotable learners become voters on their own | Verified |
| C-10 | Read-only learners never vote | Verified |
| C-11 | Promotion never creates two leaders | Observed |
| C-12 | A learner that cannot be promoted is removed | Verified, partly |
| C-13 | Watch events arrive in commit order | Verified, with a known gap |
| C-14 | Scan then watch misses nothing and invents nothing | Verified |
| C-15 | A new node can join | Not yet verified |

Scenario names below are defined in [jepsen/README.md](jepsen/README.md#scenarios).

## Safety

### C-1 Acknowledged writes are never lost
- **Claim**: once a client is told a write succeeded, the write is still there
  after any node crashes or loses power, at the same position in the log.
- **Conditions**: 3 voters; the leader and one other node lose their unsynced
  data and restart, again and again. 5 voters; a minority is killed.
- **Evidence**: `durability`, `register-kill-5v`.
- **Limits**: all nodes losing power at once is not tested yet. A write that
  timed out or failed may or may not have been applied.

### C-2 Reads and writes are linearizable
- **Claim**: a read sees every write acknowledged before the read started, even
  right after a leader change. Writes take effect in commit order.
- **Conditions**: 5 voters; kills, an isolated leader, a frozen leader.
- **Evidence**: `register` under each fault.
- **Limits**: clock faults are not injected.

### C-3 Lease reads are linearizable
- **Claim**: the same as C-2, for the lease read policy.
- **Conditions**: clock drift between nodes is bounded, and the lease is shorter
  than the election timeout.
- **Evidence**: `register` with an isolated leader.
- **Limits**: a late heartbeat reply can stretch the lease by up to one heartbeat
  interval. Not reproduced, not ruled out.

### C-4 Eventually consistent reads only return committed data
- **Claim**: a read never returns a value that was not committed, and one client
  never reads older data than it already saw.
- **Conditions**: none.
- **Evidence**: none yet.
- **Limits**: whether a client moving to a node that is further behind can read
  older data has not been checked.

## Availability

"Within a bounded time" means within 10 election timeouts after the condition holds.

### C-5 The cluster serves again once a majority is back
- **Claim**: once a majority of voters are up and can reach each other, a leader
  is elected and writes and linearizable reads succeed within a bounded time.
- **Conditions**: the other nodes may still be down.
- **Evidence**: none yet. Recovery time is measured but not checked against the bound (#31).
- **Limits**: none known.

(C-6 to C-15 follow the same four parts; drafted after this shape is approved.)

## Not promised

- Surviving the loss of a majority of voters' disks at the same time.
- Telling the client whether a timed-out or failed write was applied.
- The original node staying leader after the cluster grows.

## Assumptions

- Disks do what fdatasync says: once it returns, the data survives power loss.
