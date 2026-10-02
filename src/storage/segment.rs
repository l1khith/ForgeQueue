use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::error::{ForgeError, ForgeResult};
use crate::storage::index::SegmentIndex;
use crate::storage::record::Record;

/// Represents an immutable or active append-only log segment and its corresponding index.
pub struct Segment {
    base_offset: u64,
    next_offset: u64,
    log_path: PathBuf,
    log_writer: BufWriter<File>,
    index: SegmentIndex,
    size_bytes: u64,
    max_size_bytes: u64,
}

impl Segment {
    /// Opens an existing segment or creates a new one at the given directory and base offset.
    pub fn open_or_create(dir: &Path, base_offset: u64, max_size_bytes: u64) -> ForgeResult<Self> {
        let file_stem = format!("{:020}", base_offset);
        let log_path = dir.join(format!("{}.log", file_stem));
        let index_path = dir.join(format!("{}.index", file_stem));

        let log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&log_path)?;

        let initial_size = log_file.metadata()?.len();
        let mut index = SegmentIndex::open(&index_path)?;

        // Scan existing log to determine next_offset and rebuild index if needed
        let next_offset = if initial_size > 0 {
            Self::recover_next_offset(&log_path, &mut index, base_offset, initial_size)?
        } else {
            base_offset
        };

        let mut log_writer = BufWriter::new(log_file);
        // Seek writer to the end for appending
        log_writer.seek(SeekFrom::End(0))?;

        Ok(Self {
            base_offset,
            next_offset,
            log_path,
            log_writer,
            index,
            size_bytes: initial_size,
            max_size_bytes,
        })
    }

    /// Recovers next offset from disk, checks CRCs, and rebuilds index if necessary.
    fn recover_next_offset(
        log_path: &Path,
        index: &mut SegmentIndex,
        base_offset: u64,
        file_size: u64,
    ) -> ForgeResult<u64> {
        let file = File::open(log_path)?;
        let mut reader = BufReader::new(file);
        let mut position = 0u64;
        let mut highest_offset = base_offset;
        let mut has_records = false;

        let need_rebuild_index = index.is_empty();

        while position < file_size {
            let mut len_buf = [0u8; 4];
            match reader.read_exact(&mut len_buf) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(ForgeError::Io(e)),
            }

            let frame_len = u32::from_be_bytes(len_buf) as usize;
            let mut data_buf = vec![0u8; frame_len];
            if let Err(e) = reader.read_exact(&mut data_buf) {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    break;
                }
                return Err(ForgeError::Io(e));
            }

            let (rec, _) = Record::decode(Bytes::from(data_buf))?;

            if need_rebuild_index {
                index.append(rec.offset, position)?;
            }

            highest_offset = rec.offset;
            has_records = true;
            position += (4 + frame_len) as u64;
        }

        if need_rebuild_index {
            index.flush()?;
        }

        if has_records {
            Ok(highest_offset + 1)
        } else {
            Ok(base_offset)
        }
    }

    /// Appends a new record to the segment and its index.
    /// Sets the record's offset monotonically and flushes buffer if needed.
    pub fn append(&mut self, record: &mut Record) -> ForgeResult<u64> {
        let offset = self.next_offset;
        record.offset = offset;

        let encoded = record.encode();
        let frame_len = encoded.len() as u32;
        let record_pos = self.size_bytes;

        self.log_writer.write_all(&frame_len.to_be_bytes())?;
        self.log_writer.write_all(&encoded)?;
        self.index.append(offset, record_pos)?;

        self.size_bytes += (4 + encoded.len()) as u64;
        self.next_offset += 1;

        Ok(offset)
    }

    /// Reads up to `max_records` starting from `start_offset`.
    /// Pre-allocates vectors with capacity to minimize allocation overhead.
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

        let file = File::open(&self.log_path)?;
        let mut reader = BufReader::new(file);
        reader.seek(SeekFrom::Start(start_pos))?;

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

    /// Flushes both log writer and index writer to disk.
    pub fn flush(&mut self) -> ForgeResult<()> {
        self.log_writer.flush()?;
        self.index.flush()?;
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

        // Read from offset 1
        let read_one = segment.read_from(1, 10)?;
        assert_eq!(read_one.len(), 1);
        assert_eq!(read_one[0].offset, 1);

        Ok(())
    }

    #[test]
    fn test_segment_recovery_after_restart() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        {
            let mut segment = Segment::open_or_create(dir.path(), 100, 1024 * 1024)?;
            let mut rec = Record::new(0, None, Bytes::from_static(b"persisted data"));
            segment.append(&mut rec)?;
            segment.flush()?;
        }

        // Reopen same directory with base offset 100
        let segment = Segment::open_or_create(dir.path(), 100, 1024 * 1024)?;
        assert_eq!(segment.next_offset(), 101);

        let records = segment.read_from(100, 5)?;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].payload, Bytes::from_static(b"persisted data"));

        Ok(())
    }
}
