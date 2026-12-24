//! C-1, No acknowledged write is lost. Checked once, at the end of a run.
//!
//! C-1: a write the client was told succeeded survives any crash or power loss, of any node or of
//! all nodes at once, and keeps its position in the log. A write that timed out or failed has an
//! unknown outcome: it may or may not be there, and either is fine.
//!
//! The client gives every write a number before sending it, and never sends the same number twice
//! (a retry after a timeout gets a new number). The success reply does not say where the write
//! landed, so the position is checked by comparing nodes: once the cluster has healed and gone
//! quiet, every acknowledged write must be in every node's state machine, exactly once, at the
//! same log index on every node.
//!
//! Inputs, taken once at the end of the run:
//! - `acked`: the numbers of the writes the client was told succeeded.
//! - `applied`: per node, what its state machine applied: log index -> write number. Only client
//!   writes are listed; entries the engine writes itself (for example a new leader's first entry)
//!   are not.
//!
//! This is the last net. The invariant checks catch most bugs at the step they happen; this one
//! catches what they miss, judged only by what the client was promised.

use std::collections::{BTreeMap, BTreeSet};

/// Checks that every acknowledged write is on every node, exactly once, at the same log index.
///
/// - `acked`: the numbers of the writes the client was told succeeded.
/// - `applied`: node id -> (log index -> write number), what each node's state machine applied.
///   Only client writes are listed, not entries the engine writes itself.
///
/// # Errors
/// One line for every acknowledged write that is missing, duplicated or at different indexes on
/// different nodes.
pub fn check_acked_writes(
    acked: &BTreeSet<u64>,
    applied: &BTreeMap<u32, BTreeMap<u64, u64>>,
) -> Result<(), String> {
    let mut errors = Vec::new();
    for ack in acked {
        // The first node found holding this write exactly once, and where: the others must agree.
        let mut position = None;
        for (node_id, writes) in applied {
            let indexes: Vec<u64> =
                writes.iter().filter(|&(_, w)| w == ack).map(|(&index, _)| index).collect();
            match indexes.as_slice() {
                [] => errors.push(format!("write {ack}: missing on node {node_id}")),
                [index] => match position {
                    Some((first_node, first_index)) if first_index != *index => {
                        errors.push(format!(
                            "write {ack}: at index {index} on node {node_id}, but at index \
                             {first_index} on node {first_node}"
                        ))
                    }
                    Some(_) => {}
                    None => position = Some((*node_id, *index)),
                },
                _ => errors.push(format!(
                    "write {ack}: applied {} times on node {node_id}, at indexes {indexes:?}",
                    indexes.len()
                )),
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n"))
    }
}
