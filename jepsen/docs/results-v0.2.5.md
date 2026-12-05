# Results on v0.2.5

These runs were made before the harness moved into this repo. They are kept as a
record; [GUARANTEES.md](../../GUARANTEES.md) states which promises they support.
Each scenario ran 3 times, which carries little statistical weight. The node images
recorded `v0.1.2-63-g327938f` (durability, five voters) and `v0.1.2-59-ge0242b1`
(three-voter scenarios, lock, recovery time); both are the same source tree.

## Results

| Scenario | Voters | Faults | Runs | Result |
| --- | --- | --- | --- | --- |
| `durability` (`append`, lazyfs, 300 s) | 3 | leader and one node lose unsynced data | 3 | 3 PASS |
| `register-partition-pause-5v` | 5 | partition, pause | 3 | 3 PASS |
| `register-kill-5v` | 5 | kill | 3 | 3 PASS |
| `bank-5v` | 5 | partition | 3 | 3 PASS |
| `append-5v` | 5 | partition | 3 | 3 PASS |
| `register-leader-partition-5v` | 5 | leader and one follower cut off | 3 | 3 PASS |
| `register-lease-leader-partition-5v` | 5 | leader and one follower cut off | 3 | 3 PASS |
| `register-lease-leader-pause-5v` | 5 | leader frozen | 3 | 3 PASS |
| `register-kill` | 3 | kill | 3 | 3 PASS |
| `bank` | 3 | partition | 3 | 3 PASS |
| `set` | 3 | partition | 3 | 3 PASS |
| `append` | 3 | partition | 3 | 3 PASS |
| `watch` | 3 | partition | 3 | 3 PASS |
| `scan-watch` | 3 | partition | 3 | 3 PASS |
| `membership-promotable` | 3 to 5 | partition | 3 | 3 PASS |
| `membership-readonly` | 3 to 5 | partition | 3 | 3 PASS |
| `membership-single-learner` (420 s) | 3 to 4 | none | 3 | 3 PASS |
| `lock` (120 s) | 3 | partition, kill | 3 | 3 PASS |

## Configuration

- Docker containers on one host. Election timeout 1000 to 2000 ms on every node.
- `lease_duration_ms` differs per node: 500 on node1 (and node4, node5), 100 on
  node2 and node3. Only the leader's value matters, so it depends on who leads.
  The values were never unified.
- Each client call has a 5 s deadline and is retried on other nodes.
- 10 ops/s, a fault every 10 s, 60 s per run, unless the row says otherwise.
  `durability` used 200 ops/s and a fault every 5 s.
- Jepsen 0.3.5. Checkers: Knossos, Elle, set-full, and our own for watch,
  scan-watch, membership, bank and recovery time.

## Recovery time (measured, not promised)

Time from the end of a fault to the first successful write, as a client saw it.
It includes the client's 5 s timeout and retries, so it is longer than the time
the cluster itself needed.

| Faults | Runs | Fault ends measured | Slowest |
| --- | --- | --- | --- |
| `partition,kill` | 1 | 5 | 1.8 s |
| `partition,kill,pause` (pause freezes every node) | 3 | 7 to 12 per run | 22.5 s, 28.3 s, 29.0 s |

## The lock scenario

A lock built from compare-and-swap was never held by two threads at once
(119 to 207 acquires per run). Two limits: an acquire that may have succeeded but
was not confirmed counts as a failure, so a second holder at that moment would not
show; and a release always counts as done, because a retried release can answer
"not swapped" after the first attempt already applied. d-engine has no lock API,
so this backs no promise.

## Earlier

Runs on v0.2.4 (a 6-hour `set` soak with all faults, snapshot catch-up, membership
and scan-watch) predate the #423 fixes. No promise rests on them.
