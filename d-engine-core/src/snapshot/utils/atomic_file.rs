use std::fs::File;
use std::io;
use std::path::Path;

use tempfile::NamedTempFile;

#[cfg(test)]
use mockall::automock;

use crate::TEMP_PREFIX;

/// How a published file is made durable.
#[cfg_attr(test, automock)]
pub(crate) trait Disk {
    fn sync_file(
        &self,
        file: &File,
    ) -> io::Result<()>;
    fn sync_dir(
        &self,
        dir: &Path,
    ) -> io::Result<()>;
}

/// Syncs to the device.
pub(crate) struct RealDisk;

impl Disk for RealDisk {
    fn sync_file(
        &self,
        file: &File,
    ) -> io::Result<()> {
        file.sync_all()
    }

    fn sync_dir(
        &self,
        dir: &Path,
    ) -> io::Result<()> {
        File::open(dir)?.sync_all()
    }
}

/// A file written under a temporary name and moved to its final name only when complete.
pub(crate) struct AtomicFile {
    temp: NamedTempFile,
}

impl AtomicFile {
    /// Creates the temporary file in `dir`, the directory of the final file.
    pub(crate) fn create_in(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        Ok(Self {
            temp: tempfile::Builder::new().prefix(TEMP_PREFIX).tempfile_in(dir)?,
        })
    }

    /// The file to write to.
    pub(crate) fn file_mut(&mut self) -> &mut File {
        self.temp.as_file_mut()
    }

    /// Syncs the file, renames it to `dest`, and syncs the directory.
    pub(crate) fn publish(
        self,
        dest: &Path,
    ) -> io::Result<()> {
        self.publish_with(dest, &RealDisk)
    }

    fn publish_with<D: Disk>(
        self,
        dest: &Path,
        disk: &D,
    ) -> io::Result<()> {
        disk.sync_file(self.temp.as_file())?;
        self.temp.persist(dest).map_err(|e| e.error)?;
        if let Some(dir) = dest.parent() {
            disk.sync_dir(dir)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "atomic_file_test.rs"]
mod tests;
