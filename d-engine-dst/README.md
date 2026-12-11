# Deterministic simulation testing (DST)

One seed drives a whole d-engine cluster: the network, the clock, the disks and every
random choice. After every step, every node's state and the client's view are checked
against Raft's safety rules and d-engine's promises. A failing run is replayed exactly
from its seed. Long-term work, tracked in #473.

## How to read this

- This file is the full picture: what DST will cover, what it covers today, and the
  ticket for every gap.
- **Done**: built, with a test that shows it can fail. **In progress**: being built,
  with a ticket. **Not started**: a known gap, with a ticket. **Accepted limit**: a gap
  we chose not to close, with the reason and when to revisit it.
- A passing run is evidence, not proof: it can find bugs, it cannot show there are none.

## The final picture

Three layers, each replaceable without touching the other two:

1. **What happens**: a driver loop. Each step the seed picks one action: deliver one
   message, inject one fault, or advance simulated time.
2. **How it happens**: fake components that carry out an action. A network that holds
   every message until the driver delivers it, a disk that loses unsynced writes on
   power loss, a state machine that records what it applied.
3. **What is checked**: node checks after every step, read checks on every client read,
   final checks once the run ends. They do not know how the cluster was simulated.

Real d-engine code runs between the fakes: the Raft loop, the node, the embedded engine.
Only the gRPC layer is replaced.

## Overview

| ID | Dimension | Covered | Not covered yet | Status | Tickets |
| --- | --- | --- | --- | --- | --- |
| D-1 | Network | Delay, loss, reordering, partitions | The gRPC layer itself (accepted limit, below) | In progress | #485 |
| D-2 | Time | One simulated clock for the whole cluster | Clocks that drift apart per node (#505) | In progress | #485 |
| D-3 | Disk | Power loss drops writes not yet synced | Late, stalled or out-of-order fsync; slow apply; corrupted or half-written data (#506) | In progress | #485 |
| D-4 | Crashes | Crash and restart between two steps | Quick restarts and long outages; crash inside a step (#506) | In progress | #485 |
| D-5 | Scheduling | One thread, seeded runtime | Task interleavings inside a node that pass no fake (accepted limit, below) | In progress | #485 |
| D-6 | Client workload | Writes with their own ids; linearizable, lease and eventually consistent reads | Lease reads under clock drift (#505); watch and scan-then-watch (#507) | In progress | #485 |
| D-7 | Cluster changes | None | Snapshots, log purge, membership changes between 3 and 7 voters | Not started | #502 |
| D-8 | Determinism | None | Same seed twice gives the same trace, in CI; no build without the seeded runtime | In progress | #485 |

## Checks

| Check | Rule | Status | Tickets |
| --- | --- | --- | --- |
| 1 | Committed on quorum | Done | |
| 2 | Committed entries never change | Done | |
| 3 | Log matching | Done | |
| 4 | Leader completeness | Done | |
| 5 | Election safety | Done | |
| 6 | Term and vote never go backwards | Done | |
| 7 | State machine safety | Done | |
| 8 | Applied never goes backwards (across restarts: in progress) | Done | #485 |
| 9 | Commit never goes backwards while running | Done | |
| 10 | Leader append-only | Done | |
| 11 | State ordering | Done | |
| 12 | One (term, index), one entry, across crashes | Not started | #485 |
| 13 | State machine keys only move forward | Not started | #485 |
| 14 | No node panics | Not started | #485 |
| R-1 | No stale read | Not started | #485 |
| R-2 | No invented value | Not started | #485 |
| R-3 | Monotonic reads | Not started | #485 |
| C-1 | At the end: no acknowledged or observed write is lost, same position everywhere | Done | #485 |
| L-1 | At the end: with faults removed, the cluster converges, then serves | Not started | #485 |

None of the checks runs against a live cluster until the driver loop lands (#485).

## Which promises it backs

Every promise in `GUARANTEES.md`, and the DST evidence for it:

| Promise | DST evidence | Status | Tickets |
| --- | --- | --- | --- |
| C-1 Acknowledged writes are never lost | C-1, 12 | In progress | #485 |
| C-2 Linearizable reads and writes | R-1, R-2 | In progress | #485 |
| C-3 Lease reads | R-1, R-2 on one shared clock; under clock drift: not yet | In progress | #485, #505 |
| C-4 Eventually consistent reads only return committed data | R-2, R-3, and no value read is lost (C-1) | In progress | #485 |
| C-5 Serves again once a majority is back | L-1, but only once every fault is removed | In progress | #485 |
| C-6 Recovers after a restart | L-1 after power loss | In progress | #485 |
| C-7 A single node can grow into a cluster | None yet | Not started | #502 |
| C-8 Learners never affect availability | None yet | Not started | #502 |
| C-9 Promotable learners become voters on their own | None yet | Not started | #502 |
| C-10 Read-only learners never vote | None yet | Not started | #502 |
| C-11 Promotion never creates two leaders | None yet; check 5 once membership changes run | Not started | #502 |
| C-12 A learner that cannot be promoted is removed | None yet | Not started | #502 |
| C-13 Watch events arrive in commit order | None yet | Not started | #507 |
| C-14 Scan then watch misses nothing and invents nothing | None yet | Not started | #507 |
| C-15 A new node can join | None yet | Not started | #502 |

## Accepted limits

- **D-1, the gRPC layer.** Messages are handed over as Raft requests, not over a
  simulated TCP connection; the Jepsen tests cover the gRPC layer on real networks.
  Revisit if a bug is found there that DST could not have caught.
- **D-5, scheduling inside a node.** Tasks inside one node are interleaved only where a
  task waits on a fake component. Revisit if a bug found elsewhere cannot be reproduced
  here across many seeds.

## Keeping this file true

- The PR that closes a gap updates its row in the same PR.
- A new gap gets a row and a ticket before work starts.
- A new check or fault is proven by reverting a fixed bug (for example #444 or #445) and
  catching it within a fixed number of seeds.
- A bug found by a seed becomes a named regression test with its steps written out.
  Seeds alone may stop replaying after a dependency upgrade.

## Running

To be written once the driver loop runs (#485).
