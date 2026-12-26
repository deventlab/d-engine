//! The interface every invariant check implements.

use crate::snapshot::ClusterSnapshot;

/// Every this many steps, incremental checks read every committed entry again, not only new ones.
/// Exact recheck on rewrite: #530.
pub const FULL_CHECK_EVERY: u64 = 100;

/// One invariant check. The harness calls `check` once per step, in step order.
///
/// A check may keep memory between calls (for example the term it saw last time), which is why
/// `check` takes `&mut self`. A check that needs no memory simply ignores it.
pub trait Check {
    /// Name used in error messages, e.g. "committed on quorum".
    fn name(&self) -> &'static str;

    /// Returns `Err` with a readable description of the first violation found.
    fn check(
        &mut self,
        snapshot: &ClusterSnapshot,
    ) -> Result<(), String>;
}
