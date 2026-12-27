//! Snapshot files on disk: building, receiving and sending them, the record of which snapshot is
//! current, and when to take the next one. Nothing here changes the state machine.

mod assembler;
pub(crate) mod catalog;
mod policy;
pub(crate) mod transfer;
pub(crate) mod utils;

pub(crate) use assembler::*;
pub use policy::*;
pub use transfer::*;
pub(crate) use utils::path_manager::*;

#[cfg(test)]
mod assembler_test;
#[cfg(test)]
mod transfer_test;
