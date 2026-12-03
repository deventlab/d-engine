# Read Consistency Guide

**Quick decision**: Use `get_linearizable()` (the server default) unless you need lower read latency. Use `get_lease()` only when your nodes meet its clock requirements.

---

## Quick Decision (30 seconds)

```rust,ignore
// Default: strongest consistency
let value = client.get_linearizable(b"key").await?;

// Lower latency: requires bounded clock drift between nodes
let data = client.get_lease(b"key").await?;

// Dashboards/analytics (best performance, stale OK)
let stats = client.get_eventual(b"metrics").await?;
```

**Decision tree**:

```text
Need absolute latest value?
├─ YES → get_linearizable() (strongest consistency, server default)
│
└─ NO → Can tolerate ~100ms staleness?
    ├─ YES → get_eventual() (20x faster, e.g., dashboards)
    └─ NO → get_lease() (7x faster, requires bounded clock drift)
```

---

## Three Policies

### 1. LinearizableRead (Strongest, Default)

**API**: `client.get_linearizable(key)`

**Guarantee**: Always returns the **most recent** committed value across the cluster.

**Performance**: ~2ms (requires network round-trip to verify quorum)

**Use when**: Critical operations requiring strongest consistency (e.g., financial transactions, inventory updates)

```rust,ignore
let value = client.get_linearizable(b"critical_data").await?;
```

---

### 2. LeaseRead

**API**: `client.get_lease(key)`

**Guarantee**: Same as LinearizableRead (includes every write acknowledged before the read started), as long as the clock requirements below hold. If they do not, a read may return an older value.

**Performance**: ~0.3ms (7x faster than LinearizableRead)

**Use when**:

- Read-heavy workloads that need lower latency and can meet the clock requirements below

**Requirements**: Clocks on all nodes must run at nearly the same rate, and the leader process must not stall (for example, a VM freeze) between checking its lease and serving the read. Wall-clock time does not need to match across nodes: leases are measured on each node's monotonic clock. See "LeaseRead Clock Requirements" under Advanced Topics.

```rust,ignore
let user = client.get_lease(b"user:123").await?;
```

---

### 3. EventualConsistency (Fastest)

**API**: `client.get_eventual(key)`

**Guarantee**: Returns valid committed state, may be slightly behind the latest write.

**Performance**: ~0.1ms (20x faster than LinearizableRead)

**Use when**:

- Dashboard metrics
- Analytics queries
- Monitoring data

> **Any node**: EventualConsistency is served by the local ReadActor on whichever node the client connects to — leader or follower. No lease is required. Follower reads may return slightly stale data (expected for this policy).

```rust,ignore
let stats = client.get_eventual(b"dashboard_stats").await?;
```

---

## Server Default Policy

If you use `client.get(key)` without specifying a policy, the server's default is used:

```rust,ignore
// Uses server's default policy (configured in server's d-engine.toml)
let value = client.get(b"key").await?;
```

**Server configuration** (d-engine.toml):

```toml
[raft.read_consistency]
default_policy = "LinearizableRead"    # Used when client doesn't specify (built-in default)
allow_client_override = true           # Allow client to override (default: true)
```

**Why does server have a default?**

- **Centralized control**: Operators can enforce consistency requirements across all clients
- **Client simplicity**: Clients don't need to specify policy for every read
- **Flexibility**: Clients can override when needed (if `allow_client_override = true`)

**Example scenario**:

- Server keeps the built-in `default_policy = "LinearizableRead"`
- Most clients use `client.get(key)` → gets LinearizableRead
- Latency-sensitive reads use `client.get_lease(key)` → overrides to LeaseRead

---

## Performance Comparison

| Policy              | Latency | Throughput | Network RTT | Serves From |
| ------------------- | ------- | ---------- | ----------- | ----------- |
| LinearizableRead    | ~2ms    | Baseline   | 1 RTT       | Leader only |
| LeaseRead           | ~0.3ms  | ~7x        | 0 RTT       | Leader only |
| EventualConsistency | ~0.1ms  | ~20x       | 0 RTT       | Any node    |

_Measured on 3-node cluster, AWS same-region_

**Why 0 RTT for Eventual/LeaseRead (v0.3.0+)**: These policies are served by a dedicated ReadActor that reads directly from the state machine — bypassing the Raft command channel entirely. The leader's read lease is validated atomically; if it expires or the node steps down, ReadActor falls back to the Raft path automatically.

**Important**: All policies return **correct** committed data. Difference is whether you get the **latest** or **slightly older** committed state.

---

## Common Patterns

### Mixed Consistency

```rust,ignore
// Strongest consistency (latest value required)
let critical = client.get_linearizable(b"critical_key").await?;

// Balanced (slight staleness acceptable)
let data = client.get_lease(b"key").await?;

// Fast read (stale OK)
let stats = client.get_eventual(b"metrics").await?;
```

### Fallback on Timeout

```rust,ignore
use tokio::time::{timeout, Duration};

// Try linearizable first, fallback to lease on timeout
let value = match timeout(Duration::from_millis(100),
                         client.get_linearizable(b"key")).await {
    Ok(result) => result?,
    Err(_) => client.get_lease(b"key").await?,  // Fallback
};
```

---

## Key Takeaways

1.  **LinearizableRead is the default**: `get()` and `get_linearizable()` include every write acknowledged before the read started
2.  **Use LeaseRead** (`get_lease()`) when you need lower read latency and can bound clock drift between nodes
3.  **Use EventualConsistency** (`get_eventual()`) for analytics/dashboards
4.  **All policies are safe** - return valid committed data, never corrupted
5.  **Server default applies** when you use `get()` without specifying policy

---

## Advanced Topics

### LeaseRead Clock Requirements

LeaseRead relies on **bounded clock drift**: during one lease, the leader's clock and each follower's clock must not drift apart by more than the safety margin `election_timeout_min - lease_duration_ms - network_rtt_p99_ms / 2`. `RaftConfig::validate()` rejects configurations where this margin is not positive.

Running NTP (or your cloud provider's time sync) on every node keeps clock rates accurate. If you cannot bound clock drift or leader stalls, use LinearizableRead.

### EventualConsistency Staleness

Maximum staleness ≈ ~100ms (typical).

### Server Configuration & Tuning

For detailed server-side configuration (lease duration tuning, monitoring metrics, deployment scenarios), see:

**[Server Guide: Consistency Tuning](crate::docs::server_guide::consistency_tuning)**

---

## Troubleshooting

### "Leadership verification failed"

**Cause**: Network partition or leader lost quorum.

**Solution**: Check network connectivity, or try `get_lease()` for better availability.

### LeaseRead requires NTP

**Solution**: Install NTP (`sudo apt install ntp`), or use `get_linearizable()` if NTP unavailable.
