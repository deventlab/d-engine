# Deterministic simulation testing (DST)

One seed drives a whole d-engine cluster: the network, the clock, the disks and every random
choice. After every step we check every node against Raft's safety rules. A failing seed
replays exactly, step by step. Which d-engine promises it backs, and how far: `GUARANTEES.md`.

## Where we are (as of #531)

- **Runs today:** 3 voters, client writes, 0 to 30% message loss.
- **Not yet:** crashes, power loss, partitions, reads, snapshots, membership changes.
- **Next, in order:**
  1. Crash and restart, power loss (#485)
  2. Partitions (#485)
  3. Reads, and the read checks R-1 to R-3 (#485)
  4. Heartbeat and election timeout ranges drawn per seed (#485)
  5. Snapshots, log purge, membership changes (#502)

## Numbers

| What | Value | Source |
| --- | --- | --- |
| Seeds on every pull request | 100 | `src/driver_test.rs` |
| Seeds every night, new each night | 2000 | `.github/workflows/dst.yml` |
| Steps per seed | 20,000, then up to 5,000 to settle | `src/driver.rs` |
| Time for 100 seeds on a laptop | about 130 s | measured on #531 |
| Time for 2000 seeds on CI | not measured yet | |

## Bugs DST found

| Issue | Bug | Caught by | How often |
| --- | --- | --- | --- |
| #516 | A follower changed its vote in a term after a split vote | Check 6 | 20 of 800 runs, one with no loss |
| #523 | A follower's commit index went backwards | Checks 9 and 11 | 95 of 100 seeds |
| #524 | The apply worker ran on its own thread, so a seed did not replay | Replay test | every replay |

Found some other way: #517 (code review), #528 (Jepsen). DST could not have caught #528
yet: it needs power loss and snapshots.

## One run

1. **Chaos, 20,000 steps.** Each step sends a client write, or delivers or loses one
   message. Then 1 ms passes.
2. **Heal.** No more loss, no new writes.
3. **Settle.** Wait until every write has an answer, there is one leader and every node
   has applied everything committed.
4. **Check every acknowledged write.** It must be on every node, once, at the same index,
   with the value the client sent.

Every step also runs checks 1 to 11. A panic anywhere fails the step. The fake disk and
state machine panic when the engine breaks their contract, for example a log write with a
gap or one index applied twice.

Clients: 1 to 10 per seed, one write in flight each, timeout 10 to 2000 ms per seed. Each
write has its own key, so no write can hide another.

## What DST does to the cluster

| ID | Area | Covered | Not yet | Status | Tickets |
| --- | --- | --- | --- | --- | --- |
| D-1 | Network | Loss 0 to 30% per seed, delay, reordering | Partitions; the gRPC layer (limit, below) | In progress | #485 |
| D-2 | Time | One simulated clock; each node draws its election timeouts from the seed | Timeout ranges and heartbeat drawn per seed (#485); clocks that drift apart (#505) | In progress | #485 |
| D-3 | Disk | None during a run; the fake disk can drop unsynced writes | Power loss during a run (#485); slow, stalled or reordered fsync; corrupt data (#506) | In progress | #485 |
| D-4 | Crashes | None | Crash and restart between steps (#485); crash inside a step (#506) | Not started | #485 |
| D-5 | Scheduling | One thread, seeded runtime | Interleavings inside a node (limit, below) | In progress | #485 |
| D-6 | Clients | Writes, each with its own key | Reads (#485); lease reads under clock drift (#505); watch (#507) | In progress | #485 |
| D-7 | Cluster changes | None | Snapshots, log purge, 3 to 7 voters | Not started | #502 |
| D-8 | Determinism | The same seed twice takes the same steps, in CI | Refuse to build without the seeded runtime | In progress | #485 |

## What must stay true

| Check | Rule | Status | Tickets |
| --- | --- | --- | --- |
| 1 | Committed on quorum * | Done | #530 |
| 2 | Committed entries never change * | Done | #530 |
| 3 | Log matching | Done | |
| 4 | Leader completeness | Done | |
| 5 | Election safety | Done | |
| 6 | Term and vote never go backwards | Done | |
| 7 | State machine safety | Done | |
| 8 | Applied never goes backwards (across restarts: not yet) | Done | #485 |
| 9 | Commit never goes backwards while running | Done | |
| 10 | Leader append-only | Done | |
| 11 | State ordering | Done | |
| 12 | One (term, index), one entry, across crashes | Not started | #485 |
| 13 | State machine keys only move forward | Not started | #485 |
| 14 | No node panics | Done | |
| R-1 | No stale read | Not started | #485 |
| R-2 | No invented value | Not started | #485 |
| R-3 | Monotonic reads | Not started | #485 |
| F-1 | At the end: no acknowledged write is lost, same index and value everywhere | Done | |
| F-2 | At the end: with faults removed, the cluster catches up, then serves | Catches up: done. Serves: not yet | #485 |

\* For speed, checks 1 and 2 read only newly committed entries, and all of them every 100
steps and at the end of a run. A change that appears and heals between two full checks is
missed (#530).

## What DST does not simulate

- **The gRPC layer.** Nodes pass Raft requests directly. Jepsen covers real networks.
- **Real disks.** fsync is simulated. Jepsen and the storage tests cover real ones.
- **Interleavings inside a node.** Tasks switch only where they wait on a fake. Revisit if a
  bug found elsewhere cannot be reproduced here.
- **Clients on the network.** Clients call nodes directly, so their requests are never lost.

## Design

Three layers. Each can change without touching the other two.

1. **Driver.** Each step the seed picks one action: send a write, deliver or lose a message,
   inject a fault, or let time pass.
2. **Fakes.** A network, a disk and a state machine carry the action out. Real d-engine code
   runs between them: the Raft loop, the node, the embedded engine. Only gRPC is replaced.
3. **Checks.** They read a snapshot of the cluster after each step and at the end of a run,
   and do not know how the cluster was simulated. Once reads are simulated (#485), read
   checks will run on every read.

## Running

```sh
# Seeds 1 to 100, as every pull request runs them.
cargo nextest run -p d-engine-dst --all-features test_driver_lossy_seeds_break_no_rule

# Replay one seed, for example one a nightly run reported.
DST_SEED_START=<seed> DST_SEEDS=1 cargo nextest run -p d-engine-dst --all-features \
  test_driver_lossy_seeds_break_no_rule
```

A failure names the seed, the step and the broken rule, for example
`seed 4 (loss 0.218): step 751: ...`.

## Keeping this file true

- **Done** means built, with a test that shows it can fail. A passing run finds bugs; it
  cannot prove there are none.
- The PR that closes a gap updates its row in the same PR. A new gap gets a row and a ticket
  first.
- A new check or fault is proven by reverting a fixed bug (for example #516 or #523) and
  catching it within a fixed number of seeds.
- A bug a seed finds becomes a named regression test. Seeds may stop replaying after a
  dependency upgrade.
