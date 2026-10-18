use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::error::{ForgeError, ForgeResult};
use crate::storage::index::SegmentIndex;
use crate::storage::record::Record;

/// Represents an immutable or active append-only log segment and its corresponding sparse index.
pub struct Segment {
    base_offset: u64,
    next_offset: u64,
    log_path: PathBuf,
    log_writer: BufWriter<File>,
    read_file: parking_lot::Mutex<File>,
    index: SegmentIndex,
    size_bytes: u64,
    max_size_bytes: u64,
}

impl Segment {
    /// Opens an existing segment or creates a new one at the given directory and base offset.
    pub fn open_or_create(dir: &Path, base_offset: u64, max_size_bytes: u64) -> ForgeResult<Self> {
        let file_stem = format!("{:020}", base_offset);
        let log_path = dir.join(format!("{}.log", file_stem));
        let index_path = dir.join(format!("{}.idx", file_stem));

        let log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&log_path)?;

        let initial_size = log_file.metadata()?.len();
        let mut index = SegmentIndex::open(&index_path)?;

        // Scan and repair existing log: truncates partial tail writes and syncs index
        let (next_offset, validated_size) = if initial_size > 0 {
            Self::recover_and_repair(&log_path, &mut index, base_offset, initial_size)?
        } else {
            (base_offset, 0)
        };

        let read_file = OpenOptions::new().read(true).open(&log_path)?;
        let mut log_writer = BufWriter::new(log_file);
        log_writer.seek(SeekFrom::Start(validated_size))?;

        Ok(Self {
            base_offset,
            next_offset,
            log_path,
            log_writer,
            read_file: parking_lot::Mutex::new(read_file),
            index,
            size_bytes: validated_size,
            max_size_bytes,
        })
    }

    /// Recovers next offset from disk, checks CRCs, truncates torn tail writes, and rebuilds index if necessary.
    fn recover_and_repair(
        log_path: &Path,
        index: &mut SegmentIndex,
        base_offset: u64,
        file_size: u64,
    ) -> ForgeResult<(u64, u64)> {
        let file = OpenOptions::new().read(true).write(true).open(log_path)?;
        let mut reader = BufReader::new(&file);
        let mut position = 0u64;
        let mut highest_offset = base_offset;
        let mut has_records = false;
        let mut last_valid_position = 0u64;

        let need_rebuild_index = index.is_empty();

        while position < file_size {
            let mut len_buf = [0u8; 4];
            match reader.read_exact(&mut len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    // Torn write at tail -> stop and truncate
                    break;
                }
                Err(e) => return Err(ForgeError::Io(e)),
            }

            let frame_len = u32::from_be_bytes(len_buf) as usize;
            let mut data_buf = vec![0u8; frame_len];
            if let Err(e) = reader.read_exact(&mut data_buf) {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    // Truncated tail -> stop and truncate
                    break;
                }
                return Err(ForgeError::Io(e));
            }

            // Verify CRC32 and record framing
            match Record::decode(Bytes::from(data_buf)) {
                Ok((rec, _)) => {
                    if need_rebuild_index {
                        index.append_sparse(rec.offset, position)?;
                    }
                    highest_offset = rec.offset;
                    has_records = true;
                    position += (4 + frame_len) as u64;
                    last_valid_position = position;
                }
                Err(_) => {
                    // Corrupted record encountered at tail -> truncate back to last valid position
                    break;
                }
            }
        }

        // Truncate file back to last valid position if a torn write occurred
        if last_valid_position < file_size {
            file.set_len(last_valid_position)?;
            index.truncate_to_position(last_valid_position)?;
        }

        if need_rebuild_index {
            index.flush()?;
        }

        let next_off = if has_records {
            highest_offset + 1
        } else {
            base_offset
        };

        Ok((next_off, last_valid_position))
    }

    /// Appends a new record to the segment and sparse index.
    pub fn append(&mut self, record: &mut Record) -> ForgeResult<u64> {
        let offset = self.next_offset;
        record.offset = offset;

        let encoded = record.encode();
        let frame_len = encoded.len() as u32;
        let record_pos = self.size_bytes;

        self.log_writer.write_all(&frame_len.to_be_bytes())?;
        self.log_writer.write_all(&encoded)?;
        self.index.append_sparse(offset, record_pos)?;

        self.size_bytes += (4 + encoded.len()) as u64;
        self.next_offset += 1;

        Ok(offset)
    }

    /// Reads up to `max_records` starting from `start_offset`.
    pub fn read_from(
        &self,
        start_offset: u64,
        max_records: usize,
    ) -> ForgeResult<Vec<Record>> {
        if max_records == 0 || start_offset >= self.next_offset {
            return Ok(Vec::new());
        }

        let start_pos = match self.index.lookup(start_offset) {
            Some(entry) => entry.position,
            None => 0,
        };

        let mut file = self.read_file.lock();
        file.seek(SeekFrom::Start(start_pos))?;
        let mut reader = BufReader::new(&mut *file);

        let mut records = Vec::with_capacity(max_records.min(512));
        let mut current_pos = start_pos;

        while current_pos < self.size_bytes && records.len() < max_records {
            let mut len_buf = [0u8; 4];
            match reader.read_exact(&mut len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(ForgeError::Io(e)),
            }

            let frame_len = u32::from_be_bytes(len_buf) as usize;
            let mut data_buf = vec![0u8; frame_len];
            match reader.read_exact(&mut data_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(ForgeError::Io(e)),
            }

            current_pos += (4 + frame_len) as u64;

            let (rec, _) = Record::decode(Bytes::from(data_buf))?;

            if rec.offset >= start_offset {
                records.push(rec);
            }
        }

        Ok(records)
    }

    /// High-throughput zero-copy raw slice read directly from segment for BatchFetch.
    pub fn read_raw_slice(
        &self,
        start_offset: u64,
        max_bytes: usize,
    ) -> ForgeResult<Bytes> {
        if max_bytes == 0 || start_offset >= self.next_offset {
            return Ok(Bytes::new());
        }

        let start_pos = match self.index.lookup(start_offset) {
            Some(entry) => entry.position,
            None => 0,
        };

        if start_pos >= self.size_bytes {
            return Ok(Bytes::new());
        }

        let available = (self.size_bytes - start_pos) as usize;
        let to_read = max_bytes.min(available);

        let mut file = self.read_file.lock();
        file.seek(SeekFrom::Start(start_pos))?;
        let mut buf = vec![0u8; to_read];
        file.read_exact(&mut buf)?;

        Ok(Bytes::from(buf))
    }

    /// Flushes buffered writes to OS page cache.
    pub fn flush(&mut self) -> ForgeResult<()> {
        self.log_writer.flush()?;
        self.index.flush()?;
        Ok(())
    }

    /// Synchronizes all OS buffers to physical disk (`fsync` for AckLevel::Flushed).
    pub fn sync_all(&mut self) -> ForgeResult<()> {
        self.flush()?;
        self.log_writer.get_ref().sync_all()?;
        Ok(())
    }

    /// Base offset this segment starts at.
    #[inline]
    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }

    /// Next offset that will be assigned in this segment.
    #[inline]
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Current size in bytes of the log file.
    #[inline]
    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    /// Returns true if this segment has reached its size limit and should rotate.
    #[inline]
    pub fn is_full(&self) -> bool {
        self.size_bytes >= self.max_size_bytes
    }

    /// Deletes the underlying log and index files from disk.
    pub fn delete_files(&self) -> ForgeResult<()> {
        if self.log_path.exists() {
            let _ = std::fs::remove_file(&self.log_path);
        }
        let index_path = self.log_path.with_extension("idx");
        if index_path.exists() {
            let _ = std::fs::remove_file(&index_path);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_segment_append_and_read() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let mut segment = Segment::open_or_create(dir.path(), 0, 1024 * 1024)?;

        let mut rec1 = Record::new(0, None, Bytes::from_static(b"message 1"));
        let mut rec2 = Record::new(0, Some(Bytes::from_static(b"k2")), Bytes::from_static(b"message 2"));

        let off1 = segment.append(&mut rec1)?;
        let off2 = segment.append(&mut rec2)?;
        segment.flush()?;

        assert_eq!(off1, 0);
        assert_eq!(off2, 1);
        assert_eq!(segment.next_offset(), 2);

        // Read all
        let read_all = segment.read_from(0, 10)?;
        assert_eq!(read_all.len(), 2);
        assert_eq!(read_all[0].payload, Bytes::from_static(b"message 1"));
        assert_eq!(read_all[1].payload, Bytes::from_static(b"message 2"));

        Ok(())
    }

    #[test]
    fn test_segment_tail_torn_write_repair() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let log_file_path = dir.path().join("00000000000000000000.log");

        {
            let mut segment = Segment::open_or_create(dir.path(), 0, 1024 * 1024)?;
            let mut rec = Record::new(0, None, Bytes::from_static(b"valid message 1"));
            segment.append(&mut rec)?;
            segment.flush()?;
        }

        // Simulate crash with partial write: append 7 bytes of garbage at the tail
        {
            let mut file = OpenOptions::new().append(true).open(&log_file_path)?;
            file.write_all(b"partial")?;
            file.flush()?;
        }

        // Reopen segment: should detect torn tail, truncate, and recover cleanly
        let segment = Segment::open_or_create(dir.path(), 0, 1024 * 1024)?;
        assert_eq!(segment.next_offset(), 1);

        let read = segment.read_from(0, 10)?;
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].payload, Bytes::from_static(b"valid message 1"));

        Ok(())
    }

    #[test]
    fn test_segment_index_auto_rebuild() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let index_file_path = dir.path().join("00000000000000000000.idx");

        // Populate segment with multiple records
        {
            let mut segment = Segment::open_or_create(dir.path(), 0, 1024 * 1024)?;
            for i in 0..5 {
                let mut rec = Record::new(0, None, Bytes::from(format!("payload-{}", i)));
                segment.append(&mut rec)?;
            }
            segment.flush()?;
        }

        // Delete the index file completely (simulating index loss or corruption)
        if index_file_path.exists() {
            std::fs::remove_file(&index_file_path)?;
        }

        // Reopen segment: should detect missing index and rebuild entries from log
        let segment = Segment::open_or_create(dir.path(), 0, 1024 * 1024)?;
        assert_eq!(segment.next_offset(), 5);

        // Verify lookup by reading records
        let records = segment.read_from(0, 10)?;
        assert_eq!(records.len(), 5);
        assert_eq!(records[0].payload, Bytes::from_static(b"payload-0"));
        assert_eq!(records[4].payload, Bytes::from_static(b"payload-4"));

        // Verify index file was re-created on disk
        assert!(index_file_path.exists());

        Ok(())
    }
}
