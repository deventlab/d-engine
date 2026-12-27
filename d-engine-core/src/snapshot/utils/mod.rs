//! Helpers the snapshot module uses: writing a file safely, packing a directory into an archive,
//! and the names of snapshot files.

pub(crate) mod archive;
pub(crate) mod atomic_file;
pub(crate) mod path_manager;

#[cfg(test)]
mod archive_test;
#[cfg(test)]
mod path_manager_test;
