# What d-engine guarantees

Applies to d-engine v0.3.0, tested on commit `b9d7acca`.

## How to read this

- A promise only describes what a client can see: the answer it gets back, and
  the data it reads later. How d-engine keeps the promise is not part of it.
- Each promise has four parts: **Claim**, **Conditions**, **Evidence**, **Limits**.
- A passing test is evidence, not proof. It can find bugs; it cannot show there
  are none.
- **Verified**: tested, no violation found. **Observed**: no violation seen, but
  the test could not have caught one. **Not yet verified**: promised, no evidence
  yet. **Known issue**: a limit we know about.
- Evidence names a scenario from [jepsen/README.md](jepsen/README.md#scenarios).
- **DST** says whether the deterministic simulation
  ([d-engine-dst/README.md](d-engine-dst/README.md)) backs the promise yet, and which
  ticket will make it. Today it sends client writes under message loss and checks that
  every acknowledged write survives. It has no crashes or power loss yet, so it backs
  C-1 only in part, and no other promise.
- A negative control runs a deliberately broken build that the test must catch,
  which shows the test can fail. C-1 and C-6 have one; the others will get theirs
  once failpoints can break d-engine at chosen points (#492).

## Overview

| ID | Promise | Status | DST | Tickets |
| --- | --- | --- | --- | --- |
| C-1 | Acknowledged writes are never lost | Verified | In part: message loss only, no crashes or power loss yet, [#485](https://github.com/deventlab/d-engine/issues/485) | |
| C-2 | Reads and writes are linearizable (the default read policy) | Verified | Not yet, [#485](https://github.com/deventlab/d-engine/issues/485) | |
| C-3 | Lease reads are linearizable | Known issue | Not yet, [#485](https://github.com/deventlab/d-engine/issues/485), [#505](https://github.com/deventlab/d-engine/issues/505) | [#405](https://github.com/deventlab/d-engine/issues/405) |
| C-4 | Eventually consistent reads only return committed data | Not yet verified | Not yet, [#485](https://github.com/deventlab/d-engine/issues/485) | [#501](https://github.com/deventlab/d-engine/issues/501) |
| C-5 | The cluster serves again once a majority is back | Not yet verified | Not yet, [#485](https://github.com/deventlab/d-engine/issues/485) | [#493](https://github.com/deventlab/d-engine/issues/493) |
| C-6 | The cluster recovers after a restart | Verified | Not yet, [#485](https://github.com/deventlab/d-engine/issues/485) | |
| C-7 | A single node can grow into a cluster | Not yet verified | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | [#501](https://github.com/deventlab/d-engine/issues/501) |
| C-8 | Learners never affect availability | Verified, for a stopped learner | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | [#501](https://github.com/deventlab/d-engine/issues/501) |
| C-9 | Promotable learners become voters on their own | Verified | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | |
| C-10 | Read-only learners never vote | Verified | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | |
| C-11 | Promotion never creates two leaders | Verified, with a known gap | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | [#482](https://github.com/deventlab/d-engine/issues/482) |
| C-12 | A learner that cannot be promoted is removed | Known issue | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | [#504](https://github.com/deventlab/d-engine/issues/504) |
| C-13 | Watch events arrive in commit order | Verified, with a known gap | Not yet, [#507](https://github.com/deventlab/d-engine/issues/507) | [#483](https://github.com/deventlab/d-engine/issues/483) |
| C-14 | Scan then watch misses nothing and invents nothing | Verified | Not yet, [#507](https://github.com/deventlab/d-engine/issues/507) | |
| C-15 | A new node can join | Not yet verified | Not yet, [#502](https://github.com/deventlab/d-engine/issues/502) | [#501](https://github.com/deventlab/d-engine/issues/501), [#500](https://github.com/deventlab/d-engine/issues/500) |

## Safety

### C-1 Acknowledged writes are never lost

- **Claim**: once a client is told a write succeeded, the write is still there after
  any nodes crash or lose power, all of them at once included, at the same
  position in the log.
- **Conditions**: a majority of voters keep their disks.
- **Evidence**: `durability` (3 voters; the leader and one other node lose every
  write they had not synced, again and again), `durability-all-nodes` (every node
  loses power at once, again and again), `register-kill`, `register-kill-5v`.
  `durability-no-fsync` runs the same test with a Raft log sync that does nothing
  and every node losing power at once, and must fail: the RPO check finds the
  acknowledged writes missing, which shows the test can catch a lost write.
  The deterministic simulation checks every acknowledged write on every node at the
  end of each run, with message loss only.
- **Limits**: a write that timed out or failed may or may not have been applied;
  the client cannot tell.

### C-2 Reads and writes are linearizable

- **Claim**: every write takes effect at one moment between its request and its
  reply, in commit order: a write sent after another one was acknowledged comes
  after it. A compare-and-swap compares against the latest committed value. A
  linearizable read sees every write acknowledged before the read started, even
  right after a leader change, and even when the old leader still thinks it leads.
- **Conditions**: none.
- **Evidence**: `register-kill`, `register-kill-5v`, `register-partition-pause-5v`,
  `register-leader-partition-5v`, `set`, `append`, `append-5v`.
- **Limits**: clock faults are not injected.

### C-3 Lease reads are linearizable

- **Claim**: the same as C-2, for reads that use the lease read policy.
- **Conditions**: clock drift between nodes is bounded, and the lease is shorter
  than the election timeout.
- **Evidence**: `register-lease-leader-partition-5v`, `register-lease-leader-pause-5v`.
- **Limits**: a late heartbeat reply can be counted toward the leader's newest
  heartbeat round, which can stretch the lease by up to one heartbeat interval.
  Whether the configuration's safety margin absorbs this is not measured, and no
  test has reproduced it (#405). Clock faults are not injected.

### C-4 Eventually consistent reads only return committed data

- **Claim**: a read returns only values that were committed, and one client never
  reads older data than it has already seen, even when it moves to another node.
- **Conditions**: none.
- **Evidence**: none yet.
- **Limits**: whether a client that moves to a node further behind can read older
  data has not been checked.

## Availability

These promises start once their condition holds; while it does not (for example,
before a majority is back), an unavailable cluster is expected. "Within a bounded
time" means within 10 election timeouts after the condition holds, counting the
configured upper bound of the timeout. Ten, not fewer, leaves room for the rare
case where several nodes start an election at once and split the votes.
These bounds also assume that a message round trip between voters and a disk
sync each take a small fraction of the minimum election timeout. A network or
disk slower than that counts as not connected.

### C-5 The cluster serves again once a majority is back

- **Claim**: once a majority of voters are up and can reach each other, a leader is
  elected and writes and linearizable reads succeed within a bounded time. The
  other nodes may still be down.
- **Conditions**: a majority of voters are up and connected.
- **Evidence**: none yet. Recovery time is measured, but not yet checked against
  this bound (#493).
- **Limits**: none known.

### C-6 The cluster recovers after a restart

- **Claim**: after any nodes restart, all of them at once included, the cluster
  serves again within a bounded time of a majority finishing its restart, with the
  same members as before and every acknowledged write (C-1).
- **Conditions**: a majority of voters finish restarting and can reach each other.
- **Evidence**: `durability-all-nodes`: every node loses power at once, again and
  again, and each time the cluster must take a write within the bound after the
  nodes restart, and come back with the voters it started with. The timer starts
  once every node has been started; all of them start at the same moment, so a
  majority is back at that point too. Every acknowledged
  write survives (C-1). `liveness-control` stops every node instead and must fail,
  which shows the check can catch a cluster that does not come back.
- **Limits**: none known.

### C-7 A single node can grow into a cluster

- **Claim**: a one-node cluster reads and writes normally. Without faults, adding
  nodes does not change the leader and does not interrupt reads or writes.
- **Conditions**: no faults while nodes join.
- **Evidence**: none yet.
- **Limits**: the original node is not promised to stay leader: if it fails,
  another node must take over.

## Membership

A learner is a node that receives the log without voting. A `PROMOTABLE` learner
becomes a voter once it has caught up; a `READ_ONLY` learner never does.

### C-8 Learners never affect availability

- **Claim**: learners do not count toward a majority. A slow, failed or
  disconnected learner does not affect reads or writes.
- **Conditions**: none.
- **Evidence**: `membership-promotable` runs reads and writes while learners join
  under network partitions. `membership-readonly` stops a learner, and writes must
  keep succeeding while it is down.
- **Limits**: a slow or disconnected learner is not tested yet, only a stopped one.

### C-9 Promotable learners become voters on their own

- **Claim**: a `PROMOTABLE` learner that has caught up with the leader becomes a
  voter within a bounded time, with no operator action, as long as the number of
  voters stays odd. Otherwise it waits for another learner to catch up, and both
  are promoted together.
- **Conditions**: the learner is within `learner_catchup_threshold` of the leader.
- **Evidence**: `membership-promotable`.
- **Limits**: none known.

### C-10 Read-only learners never vote

- **Claim**: a `READ_ONLY` learner is never promoted, never votes and never counts
  toward a majority.
- **Conditions**: none.
- **Evidence**: `membership-readonly`.
- **Limits**: none known.

### C-11 Promotion never creates two leaders

- **Claim**: at any moment during an automatic promotion, each term has at most
  one leader.
- **Conditions**: none.
- **Evidence**: `membership-promotable` promotes learners under network partitions.
  Every scenario, this one included, reads from each node's log which node became
  leader in which term, and fails when two nodes led the same term.
- **Limits**: three voters with two promotable learners are promoted to five in
  one step. That the old and new majorities always overlap in that step is not
  proven yet (#482).

### C-12 A learner that cannot be promoted is removed

- **Claim**: a learner that has caught up but has waited longer than
  `stale_learner_threshold` (5 minutes by default) without being promoted, usually
  because no second learner arrives to keep the voter count odd, is removed from
  the cluster without ever having been a voter.
- **Conditions**: none.
- **Evidence**: `membership-single-learner` (no faults).
- **Limits**: under network partitions that keep changing the leader, the learner is
  never removed: each new leader starts the wait from zero.
  `membership-single-learner-partition` shows it and runs as a known failure until
  it is fixed (#504).

### C-15 A new node can join

- **Claim**: while a majority of voters are up and connected, a new node that can
  reach any one voter joins the cluster within a bounded time of starting, even
  when its picture of the cluster is out of date: a missing node, an old address,
  or the wrong leader.
- **Conditions**: the new node's own configuration is correct.
- **Evidence**: none yet.
- **Limits**: none known.

## Watch

### C-13 Watch events arrive in commit order

- **Claim**: within one watch stream, events arrive in strictly increasing commit
  order, with no duplicates and no gaps. When events cannot be delivered, the
  stream is cancelled rather than events being dropped silently, so the client
  knows to scan and watch again.
- **Conditions**: none.
- **Evidence**: `watch`: events must arrive in commit order, and none of the
  acknowledged writes between two events of a stream may be missing.
- **Limits**: when the dispatcher falls behind, it is suspected to log the problem
  without cancelling the affected streams (#483). Found by reading the code, not
  reproduced.

### C-14 Scan then watch misses nothing and invents nothing

- **Claim**: a client that opens a watch, then scans, then takes only the events
  newer than the scan's revision misses no change and sees no change that did not
  happen, with revisions that only increase.
- **Conditions**: none.
- **Evidence**: `scan-watch`: every PUT writes a value of its own, so each change
  can be told apart. Deletes are checked too: one that is missing, and one that no
  DELETE could have caused.
- **Limits**: none known.

## Not promised

- Surviving the loss of a majority of voters' disks at the same time: with three
  voters and two disks lost, the remaining node may not hold a write.
- Telling the client whether a write that timed out or failed was applied.
- Availability before a promise's condition holds, for example while a majority of
  voters cannot reach each other.
- The original node staying leader after the cluster grows.
- A new node joining when it cannot reach any voter, or when its own configuration
  is wrong (its id, listen address, learner type, or its own entry in
  `initial_cluster`). Such a node should report the error and exit.

## Assumptions

- Disks do what fdatasync says: once it returns, the data survives power loss.
- Lease reads (C-3 only) assume bounded clock drift between nodes.
