# Deterministic simulation testing (DST)

One seed drives a whole d-engine cluster: the network, the clock, the disks and every
random choice. After every step, every node's state and the client's view are checked
against Raft's safety rules and d-engine's promises. A failing run is replayed exactly
from its seed.

## Today

- 3 voters on one simulated clock. Each step delivers or loses one message, or none when
  nothing is pending; then 1 ms passes.
- Each seed loses its own share of messages, between 0 and 30%.
- After every step, checks 1 to 11 run on every node, and a panic in any node fails the step.
- Not yet: crashes, power loss, partitions, a client sending writes and reads (#485).

## Running

```sh
# Seeds 1 to 100, as every pull request runs them (about 80 s).
cargo nextest run -p d-engine-dst --all-features test_driver_lossy_seeds_break_no_rule

# Replay one seed, for example one a nightly run reported.
DST_SEED_START=<seed> DST_SEEDS=1 cargo nextest run -p d-engine-dst --all-features \
  test_driver_lossy_seeds_break_no_rule
```

A failure lists every failed seed with the step and the broken rule, for example
`seed 4 (loss 0.218): step 751: ...`.

## How to read this

- This file is the full picture: what DST will cover, what it covers today, and the
  ticket for every gap. Which promises DST backs is listed in `GUARANTEES.md`.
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

## What DST does to the cluster

| ID | Dimension | Covered | Not covered yet | Status | Tickets |
| --- | --- | --- | --- | --- | --- |
| D-1 | Network | Loss, delay, reordering between connections | Partitions (#485); the gRPC layer itself (accepted limit, below) | In progress | #485 |
| D-2 | Time | One simulated clock for the whole cluster | Heartbeat and election timeout drawn per seed (#485); clocks that drift apart per node (#505) | In progress | #485 |
| D-3 | Disk | None in a run yet; the fake disk can already lose unsynced writes | Power loss during a run (#485); late, stalled or out-of-order fsync; slow apply; corrupted or half-written data (#506) | In progress | #485 |
| D-4 | Crashes | None | Crash and restart between two steps (#485); quick restarts and long outages; crash inside a step (#506) | Not started | #485 |
| D-5 | Scheduling | One thread, seeded runtime | Task interleavings inside a node that pass no fake (accepted limit, below) | In progress | #485 |
| D-6 | Client workload | None | Writes with their own ids; linearizable, lease and eventually consistent reads (#485); lease reads under clock drift (#505); watch and scan-then-watch (#507) | Not started | #485 |
| D-7 | Cluster changes | None | Snapshots, log purge, membership changes between 3 and 7 voters | Not started | #502 |
| D-8 | Determinism | None | Same seed twice gives the same trace, in CI; no build without the seeded runtime | In progress | #485 |

## What must stay true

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
| 14 | No node panics | Done | |
| R-1 | No stale read | Not started | #485 |
| R-2 | No invented value | Not started | #485 |
| R-3 | Monotonic reads | Not started | #485 |
| F-1 | At the end: no acknowledged or observed write is lost, same position everywhere | Done, not run yet: needs a client | #485 |
| F-2 | At the end: with faults removed, the cluster converges, then serves | Not started | #485 |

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
