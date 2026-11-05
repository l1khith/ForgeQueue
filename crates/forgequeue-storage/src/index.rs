use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use forgequeue_core::{ForgeError, ForgeResult};

pub const INDEX_ENTRY_SIZE: usize = 16; // 8 bytes offset + 8 bytes file position
pub const DEFAULT_INDEX_STRIDE_BYTES: u64 = 4096; // Sparse stride (4 KB)

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexEntry {
    pub offset: u64,
    pub position: u64,
}

/// Contiguous, binary-searchable sparse index for a segment file.
/// Maps logical message offset to physical byte position in the log file.
pub struct SegmentIndex {
    path: PathBuf,
    writer: BufWriter<File>,
    entries: Vec<IndexEntry>,
    stride_bytes: u64,
    last_indexed_position: u64,
}

impl SegmentIndex {
    /// Opens or creates an index file at the given path.
    /// Recovers all existing entries from disk into a contiguous memory buffer.
    pub fn open(path: &Path) -> ForgeResult<Self> {
        Self::open_with_stride(path, DEFAULT_INDEX_STRIDE_BYTES)
    }

    /// Opens an index with a configurable sparse indexing stride in bytes.
    pub fn open_with_stride(path: &Path, stride_bytes: u64) -> ForgeResult<Self> {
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

        let last_indexed_position = entries.last().map_or(0, |e| e.position);
        let mut writer = BufWriter::new(file);
        writer.seek(SeekFrom::End(0))?;

        Ok(Self {
            path: path.to_path_buf(),
            writer,
            entries,
            stride_bytes,
            last_indexed_position,
        })
    }

    /// Appends a new (offset, position) entry to the index file unconditionally.
    pub fn append(&mut self, offset: u64, position: u64) -> ForgeResult<()> {
        let entry = IndexEntry { offset, position };

        let mut buf = [0u8; INDEX_ENTRY_SIZE];
        buf[0..8].copy_from_slice(&offset.to_be_bytes());
        buf[8..16].copy_from_slice(&position.to_be_bytes());

        self.writer.write_all(&buf)?;
        self.entries.push(entry);
        self.last_indexed_position = position;
        Ok(())
    }

    /// Appends an index entry only if the written log bytes since last index exceed stride.
    pub fn append_sparse(&mut self, offset: u64, position: u64) -> ForgeResult<bool> {
        if self.entries.is_empty() || (position >= self.last_indexed_position + self.stride_bytes) {
            self.append(offset, position)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Truncates the index to remove any entries pointing beyond `max_position` (crash recovery).
    pub fn truncate_to_position(&mut self, max_position: u64) -> ForgeResult<()> {
        let original_len = self.entries.len();
        self.entries.retain(|e| e.position <= max_position);

        if self.entries.len() != original_len {
            self.flush()?;
            let new_file_len = (self.entries.len() * INDEX_ENTRY_SIZE) as u64;
            self.writer.get_ref().set_len(new_file_len)?;
            self.writer.seek(SeekFrom::Start(new_file_len))?;
            self.last_indexed_position = self.entries.last().map_or(0, |e| e.position);
        }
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

        match self
            .entries
            .binary_search_by_key(&target_offset, |e| e.offset)
        {
            Ok(idx) => Some(self.entries[idx]),
            Err(idx) => {
                if idx == 0 {
                    Some(self.entries[0])
                } else {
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
        assert_eq!(
            exact,
            Some(IndexEntry {
                offset: 20,
                position: 920
            })
        );

        // Nearest preceding match
        let between = index.lookup(25);
        assert_eq!(
            between,
            Some(IndexEntry {
                offset: 20,
                position: 920
            })
        );

        // Before first
        let before = index.lookup(0);
        assert_eq!(
            before,
            Some(IndexEntry {
                offset: 0,
                position: 0
            })
        );

        // Beyond last
        let after = index.lookup(50);
        assert_eq!(
            after,
            Some(IndexEntry {
                offset: 30,
                position: 1400
            })
        );

        Ok(())
    }

    #[test]
    fn test_index_truncation() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let index_path = dir.path().join("trunc.index");

        let mut index = SegmentIndex::open(&index_path)?;
        index.append(0, 0)?;
        index.append(1, 100)?;
        index.append(2, 200)?;
        index.append(3, 300)?;
        index.flush()?;

        assert_eq!(index.len(), 4);

        // Truncate back to position 150
        index.truncate_to_position(150)?;
        assert_eq!(index.len(), 2);
        assert_eq!(
            index.lookup(2),
            Some(IndexEntry {
                offset: 1,
                position: 100
            })
        );

        Ok(())
    }
}
