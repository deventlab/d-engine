# Jepsen tests for d-engine

These are black-box tests. A cluster of d-engine nodes runs in Docker, a
[Jepsen](https://jepsen.io/) control node sends client requests over gRPC while it
breaks the network, kills and freezes processes and simulates power loss, and a
checker then decides whether the history the clients saw is allowed. They are the
evidence behind [GUARANTEES.md](../GUARANTEES.md).

Jepsen drives real processes over a real network stack, so a run cannot be
replayed exactly. Failures that need to be replayed belong in the deterministic
simulation tests.

The nodes run `examples/three-nodes-standalone`, built from this checkout.
This directory is not part of the Cargo workspace.

## Quick start

You need Docker with Docker Compose. From `jepsen/`:

```bash
make build                               # builds both images from this checkout
make run-workload WORKLOAD=register FAULTS=kill
make test                                # every scenario below, one after another
```

A run prints `PASS` or `FAIL` at the end. [Running the tests](docs/running.md)
lists every option, including `ENGINE=rocksdb` to test the RocksDB log store.

## Scenarios

Each scenario is a make target or a `run-workload` call. The last column names the
promise in [GUARANTEES.md](../GUARANTEES.md) it is evidence for.

| Scenario | Voters | Workload | Faults | Promise |
| --- | --- | --- | --- | --- |
| `durability` | 3 | append | leader + one node lose unsynced data | C-1 |
| `register-kill` | 3 | register | kill | C-1, C-2 |
| `register-kill-5v` | 5 | register | kill | C-1, C-2 |
| `register-partition-pause-5v` | 5 | register | partition, pause | C-2 |
| `register-leader-partition-5v` | 5 | register | leader + one follower cut off | C-2 |
| `register-lease-leader-partition-5v` | 5 | register, lease reads | leader + one follower cut off | C-3 |
| `register-lease-leader-pause-5v` | 5 | register, lease reads | leader frozen | C-3 |
| `bank`, `bank-5v` | 3, 5 | bank | partition | C-2 |
| `set` | 3 | set | partition | C-2 |
| `append`, `append-5v` | 3, 5 | append | partition | C-2 |
| `watch` | 3 | watch | partition | C-13 |
| `scan-watch` | 3 | scan-watch | partition | C-14 |
| `membership-promotable` | 3 to 5 | membership | partition | C-8, C-9, C-11 |
| `membership-readonly` | 3 to 5 | membership | partition | C-10 |
| `membership-single-learner` | 3 to 4 | membership | none | C-12 |
| `lock` | 3 | lock built on compare-and-swap | partition, kill | none |

`durability` is `make test-durability`; the others are listed in the `Makefile`
under `three-voter-scenarios` and `five-voter-scenarios`.

## Reading a result

- **PASS**: the checker found no violation. This is evidence, not proof.
- **FAIL**: the checker found a history d-engine promised could not happen.
- **UNKNOWN**: the checker could not finish, or the run did not do what its name
  says (for example, no leader was cut off). It is never counted as a pass.

Every run also checks the node logs for panics and fatal errors, and that all
nodes ran the same commit. The commit is recorded in the run's `results.edn`
and printed by CI. Results are under `jepsen/store/latest/`.

A pass only means something if the test can fail. Two checks show it can:
`register-lease` returned stale reads in 5 of 5 runs before #423 fixed them, and
`make test-durability NO_FSYNC=1` runs the nodes with a disk sync that does
nothing and must FAIL.

## Findings

| Finding | Found by | Status |
| --- | --- | --- |
| An isolated leader returned stale values under lease reads | `register-lease-leader-partition-5v` | Fixed in #423 |
| A late heartbeat reply can stretch the read lease by up to one heartbeat interval | Code review | Open, not reproduced |

## Not covered

- Clock faults (#28).
- All nodes losing power at once.
- A disk that ignores fsync; faults are simulated on one host with iptables and lazyfs.
- Snapshot catch-up of a far-behind follower, and membership eviction under faults.
- More than five voters.

Results of earlier versions are in [docs/results-v0.2.5.md](docs/results-v0.2.5.md).
