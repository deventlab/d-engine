# What d-engine guarantees

> DRAFT for review. The statuses are what the Jepsen runs on the commit below are
> expected to show; they are confirmed or corrected once that CI run finishes.

Applies to d-engine v0.3.0, tested on commit `4d507dab`.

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

## Overview

| ID | Promise | Status |
| --- | --- | --- |
| C-1 | Acknowledged writes are never lost | Verified, partly |
| C-2 | Reads and writes are linearizable (the default read policy) | Verified |
| C-3 | Lease reads are linearizable | Known issue |
| C-4 | Eventually consistent reads only return committed data | Not yet verified |
| C-5 | The cluster serves again once a majority is back | Not yet verified |
| C-6 | The cluster recovers after a restart | Not yet verified |
| C-7 | A single node can grow into a cluster | Not yet verified |
| C-8 | Learners never affect availability | Observed |
| C-9 | Promotable learners become voters on their own | Verified |
| C-10 | Read-only learners never vote | Verified |
| C-11 | Promotion never creates two leaders | Observed |
| C-12 | A learner that cannot be promoted is removed | Verified, without faults |
| C-13 | Watch events arrive in commit order | Verified, with a known gap |
| C-14 | Scan then watch misses nothing and invents nothing | Verified |
| C-15 | A new node can join | Not yet verified |

## Safety

### C-1 Acknowledged writes are never lost

- **Claim**: once a client is told a write succeeded, the write is still there after
  any nodes crash or lose power, all of them at once included, at the same
  position in the log.
- **Conditions**: a majority of voters keep their disks.
- **Evidence**: `durability` (3 voters; the leader and one other node lose every
  write they had not synced, again and again), `register-kill`, `register-kill-5v`.
  `durability-no-fsync` runs the same test with a disk sync that does nothing and
  must fail, which shows the test can catch a lost write.
- **Limits**: all nodes losing power at once is not tested yet. A write that timed
  out or failed may or may not have been applied; the client cannot tell.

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
  test has reproduced it. Clock faults are not injected.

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
- **Evidence**: none yet. Scenarios that kill a minority restart it, but restarting
  every node at once is not tested.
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
  under network partitions.
- **Limits**: no scenario checks availability while a learner is down, hence
  **Observed**.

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
- **Evidence**: `membership-promotable` promotes learners under network partitions
  and checks the membership the cluster reports. It does not look for two leaders
  directly, hence **Observed**.
- **Limits**: three voters with two promotable learners are promoted to five in
  one step. That the old and new majorities always overlap in that step is not
  proven yet.

### C-12 A learner that cannot be promoted is removed

- **Claim**: a learner that has caught up but has waited longer than
  `stale_learner_threshold` (5 minutes by default) without being promoted, usually
  because no second learner arrives to keep the voter count odd, is removed from
  the cluster without ever having been a voter.
- **Conditions**: none.
- **Evidence**: `membership-single-learner`.
- **Limits**: only tested without faults.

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
- **Evidence**: `watch`.
- **Limits**: when the dispatcher falls behind, it is suspected to log the problem
  without cancelling the affected streams (#483). Found by reading the code, not
  reproduced.

### C-14 Scan then watch misses nothing and invents nothing

- **Claim**: a client that opens a watch, then scans, then takes only the events
  newer than the scan's revision misses no change and sees no change that did not
  happen, with revisions that only increase.
- **Conditions**: none.
- **Evidence**: `scan-watch`.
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
