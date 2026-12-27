//! Snapshot files on disk: building, receiving and sending them, the record of which snapshot is
//! current, and when to take the next one. Nothing here changes the state machine.

pub(crate) mod archive;
mod assembler;
pub(crate) mod atomic_file;
mod path_manager;
mod policy;
pub(crate) mod store;
pub(crate) mod transfer;

pub(crate) use assembler::*;
pub(crate) use path_manager::*;
pub use policy::*;
pub use transfer::*;

#[cfg(test)]
mod archive_test;
#[cfg(test)]
mod assembler_test;
#[cfg(test)]
mod path_manager_test;
#[cfg(test)]
mod transfer_test;
