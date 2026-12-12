# Running the tests

All commands run from `jepsen/`.

## How it fits together

```
        control node (Jepsen, Clojure)
          |  SSH: start, kill, pause, partition, lose unsynced data
          |  gRPC: client reads and writes
   +------+------+------+------+
   v      v      v      v      v
 node1  node2  node3  node4  node5      one d-engine process each
```

The node containers only run sshd. Jepsen starts every d-engine process itself,
wipes its data at the start of a test and stops it at the end. node4 and node5 are
only used by five-voter and membership runs.

## Build

```bash
make build                  # nodes keep the Raft log in raft-engine (default)
make build ENGINE=rocksdb   # nodes use d-engine's stock RocksDB WAL
```

The first build compiles RocksDB and takes about ten minutes; later builds only
recompile what changed. `make build` also creates a test-only SSH key pair in
`sshkeys/`, which is never committed. Delete it and rebuild to get a new pair.

## Run one workload

```bash
make run-workload WORKLOAD=set FAULTS=kill,partition TIME_LIMIT=120 RATE=20
```

| Parameter | Default | Meaning |
| --- | --- | --- |
| `WORKLOAD` | `register` | `register`, `register-lease`, `set`, `append`, `watch`, `scan-watch`, `membership` |
| `FAULTS` | `partition` | Comma-separated, see below |
| `TIME_LIMIT` | `60` | Seconds of client load |
| `RATE` | `10` | Client operations per second |
| `NEMESIS_INTERVAL` | `10` | Seconds between faults |
| `FIVE` | unset | `1` runs five voters from the start |
| `LAZYFS` | unset | `1` mounts each node's data under [lazyfs](https://github.com/dsrhaslab/lazyfs), so a kill also drops writes that were never synced |
| `ALL_NODES` | unset | `1` (with `test-durability`) cuts power to every node at once, and fails the run when a write takes longer than 10 election timeouts after the restart |
| `NO_FSYNC` | unset | `1` (with `LAZYFS=1`) makes the Raft log's disk sync do nothing and cuts power to every node at once. Once at least one power loss has happened, the run must FAIL: the RPO check reports the acknowledged writes that were lost |

| Fault | What it does |
| --- | --- |
| `partition` | Splits the network with iptables: majority/minority, or around the leader |
| `kill` | SIGKILL on a minority of nodes. With `LAZYFS=1`: the leader and one other node, or every node with `ALL_NODES=1`, which also lose their unsynced data |
| `pause` | SIGSTOP and SIGCONT on every node at once |
| `leader-partition` | Cuts the leader and one follower off from the other three (five voters) |
| `leader-pause` | Freezes only the leader, so the others elect a new one (five voters) |
| `all` | `partition`, `kill` and `pause` together |

## Other targets

```bash
make test                         # every scenario CI runs, then a summary (about 2 hours)
make test-five-voters             # only the five-voter scenarios
make test-durability              # append + lazyfs + leader-and-one kill, 200 ops/s, 300 s
make test-durability ALL_NODES=1  # the same, with power cut to every node at once
make test-scan-watch              # scan-then-watch reconnection
make test-membership              # node4 and node5 join and are promoted
make test-membership-readonly     # node4 and node5 join read-only, never promoted
make test-membership-single TIME_LIMIT=420
make test-membership-single SINGLE_FAULTS=partition TIME_LIMIT=420  # a known failure (#504)
make view                         # open the latest linearizability report
make clean                        # remove test output
```

`make test` runs the same scenarios as CI and judges them the same way: a negative
control passes when the checker it names catches the broken build, and a known failure
shows as KNOWN while it fails for exactly its known reason.

`test-durability` is a statistical test: a lost write only shows up if a backlog
of unsynced writes exists when the kill lands, so one pass says little. Run it
repeatedly or for longer (`RATE=500 TIME_LIMIT=600`).

## Results

- `jepsen/store/latest/results.edn`: the verdict, including the commit the nodes ran.
- `jepsen/store/latest/independent/0/linear/linear.html`: the linearizability report.
- `jepsen/store/latest/nodeN/d.log`: each node's log, copied at the end of the run.

## By hand

```bash
make restart-stack                # starts the containers; make build does not
docker exec -it d-engine-jepsen-jepsen-1 bash
eval $(ssh-agent -s) && ssh-add /root/.ssh/id_rsa
lein run test --node node1 --node node2 --node node3 \
  --endpoints http://node1:9081,http://node2:9082,http://node3:9083 \
  --time-limit 60 --workload register --faults kill
```

The Java gRPC stubs in `java-src/` are generated from `d-engine-proto` and
committed. After changing the client protocol, run `make proto-gen`.
