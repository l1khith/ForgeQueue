use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use crate::error::{ForgeError, ForgeResult};

pub const INDEX_ENTRY_SIZE: usize = 16; // 8 bytes offset + 8 bytes file position

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexEntry {
    pub offset: u64,
    pub position: u64,
}

/// Contiguous, binary-searchable index for a segment file.
/// Maps logical message offset to physical byte position in the log file.
pub struct SegmentIndex {
    path: PathBuf,
    writer: BufWriter<File>,
    entries: Vec<IndexEntry>,
}

impl SegmentIndex {
    /// Opens or creates an index file at the given path.
    /// Recovers all existing entries from disk into a contiguous memory buffer.
    pub fn open(path: &Path) -> ForgeResult<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;

        let metadata = file.metadata()?;
        let file_len = metadata.len() as usize;

        if file_len % INDEX_ENTRY_SIZE != 0 {
            return Err(ForgeError::Storage(format!(
                "Index file '{}' length {} is not aligned to 16 bytes",
                path.display(),
                file_len
            )));
        }

        let entry_count = file_len / INDEX_ENTRY_SIZE;
        let mut entries = Vec::with_capacity(entry_count);

        if entry_count > 0 {
            let mut reader = BufReader::new(&file);
            let mut buf = [0u8; INDEX_ENTRY_SIZE];

            for _ in 0..entry_count {
                reader.read_exact(&mut buf)?;
                let mut offset_bytes = [0u8; 8];
                let mut pos_bytes = [0u8; 8];

                offset_bytes.copy_from_slice(&buf[0..8]);
                pos_bytes.copy_from_slice(&buf[8..16]);

                let offset = u64::from_be_bytes(offset_bytes);
                let position = u64::from_be_bytes(pos_bytes);

                entries.push(IndexEntry { offset, position });
            }
        }

        let writer = BufWriter::new(file);

        Ok(Self {
            path: path.to_path_buf(),
            writer,
            entries,
        })
    }

    /// Appends a new (offset, position) entry to the index file and in-memory cache.
    pub fn append(&mut self, offset: u64, position: u64) -> ForgeResult<()> {
        let entry = IndexEntry { offset, position };

        let mut buf = [0u8; INDEX_ENTRY_SIZE];
        buf[0..8].copy_from_slice(&offset.to_be_bytes());
        buf[8..16].copy_from_slice(&position.to_be_bytes());

        self.writer.write_all(&buf)?;
        self.entries.push(entry);
        Ok(())
    }

    /// Flushes buffered index writes to disk.
    pub fn flush(&mut self) -> ForgeResult<()> {
        self.writer.flush()?;
        Ok(())
    }

    /// Performs binary search to find the nearest index entry at or before `target_offset`.
    /// Returns $O(\log N)$ lookup without disk seeks.
    pub fn lookup(&self, target_offset: u64) -> Option<IndexEntry> {
        if self.entries.is_empty() {
            return None;
        }

        match self.entries.binary_search_by_key(&target_offset, |e| e.offset) {
            Ok(idx) => Some(self.entries[idx]),
            Err(idx) => {
                if idx == 0 {
                    // Target is before first recorded index entry
                    Some(self.entries[0])
                } else {
                    // Preceding entry closest to target
                    Some(self.entries[idx - 1])
                }
            }
        }
    }

    /// Total count of indexed entries.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the index is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Path to the index file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_index_append_and_binary_search() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let index_path = dir.path().join("test.index");

        {
            let mut index = SegmentIndex::open(&index_path)?;
            index.append(0, 0)?;
            index.append(10, 450)?;
            index.append(20, 920)?;
            index.append(30, 1400)?;
            index.flush()?;
        }

        // Reopen to verify disk persistence and recovery
        let index = SegmentIndex::open(&index_path)?;
        assert_eq!(index.len(), 4);

        // Exact match
        let exact = index.lookup(20);
        assert_eq!(exact, Some(IndexEntry { offset: 20, position: 920 }));

        // Nearest preceding match
        let between = index.lookup(25);
        assert_eq!(between, Some(IndexEntry { offset: 20, position: 920 }));

        // Before first
        let before = index.lookup(0);
        assert_eq!(before, Some(IndexEntry { offset: 0, position: 0 }));

        // Beyond last
        let after = index.lookup(50);
        assert_eq!(after, Some(IndexEntry { offset: 30, position: 1400 }));

        Ok(())
    }
}
