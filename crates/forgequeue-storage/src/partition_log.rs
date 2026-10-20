use std::fs;
use std::path::{Path, PathBuf};

use bytes::Bytes;

use forgequeue_core::{AckLevel, ForgeError, ForgeResult};
use forgequeue_core::ProducerStateManager;
use forgequeue_core::Record;
use crate::segment::Segment;

pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 10 * 1024 * 1024; // 10MB per segment

/// Represents the append-only commit log for a single topic partition.
/// Manages segment rotation, producer idempotence, and sparse index lookups.
pub struct PartitionLog {
    partition_dir: PathBuf,
    partition_id: u32,
    segments: Vec<Segment>,
    max_segment_bytes: u64,
    producer_state: ProducerStateManager,
}

impl PartitionLog {
    /// Opens an existing partition log from disk or initializes a new one.
    /// Recovers producer idempotence sessions from persisted segments.
    pub fn open(
        partition_dir: &Path,
        partition_id: u32,
        max_segment_bytes: u64,
    ) -> ForgeResult<Self> {
        fs::create_dir_all(partition_dir)?;

        let mut base_offsets = Vec::new();

        // Scan directory for all .log files
        for entry_res in fs::read_dir(partition_dir)? {
            let entry = entry_res?;
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("log") {
                if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                    if let Ok(base_offset) = stem.parse::<u64>() {
                        base_offsets.push(base_offset);
                    }
                }
            }
        }

        base_offsets.sort_unstable();

        let mut segments = Vec::with_capacity(base_offsets.len().max(1));

        if base_offsets.is_empty() {
            // First time initialization: create segment starting at offset 0
            let initial_segment = Segment::open_or_create(partition_dir, 0, max_segment_bytes)?;
            segments.push(initial_segment);
        } else {
            for base_offset in base_offsets {
                let segment = Segment::open_or_create(partition_dir, base_offset, max_segment_bytes)?;
                segments.push(segment);
            }
        }

        // Recover active producer sessions by reading recent records from the last segment
        let mut producer_state = ProducerStateManager::new();
        if let Some(active_seg) = segments.last() {
            let start = active_seg.base_offset();
            if let Ok(records) = active_seg.read_from(start, 5000) {
                for rec in records {
                    if rec.producer_id != 0 {
                        producer_state.update(
                            rec.producer_id,
                            rec.producer_epoch,
                            rec.sequence_number,
                            rec.offset,
                        );
                    }
                }
            }
        }

        Ok(Self {
            partition_dir: partition_dir.to_path_buf(),
            partition_id,
            segments,
            max_segment_bytes,
            producer_state,
        })
    }

    /// Appends a message to the partition log with idempotence validation.
    pub fn append_idempotent(
        &mut self,
        key: Option<Bytes>,
        payload: Bytes,
        producer_id: u64,
        producer_epoch: u32,
        sequence_number: u64,
        ack_level: AckLevel,
    ) -> ForgeResult<u64> {
        // Validate producer sequence & detect duplicates
        if let Some(existing_offset) = self.producer_state.check_sequence(
            producer_id,
            producer_epoch,
            sequence_number,
        )? {
            // Duplicate message detected; return previous offset without re-writing
            return Ok(existing_offset);
        }

        self.maybe_rotate_segment()?;

        let active_seg = match self.segments.last_mut() {
            Some(seg) => seg,
            None => {
                return Err(ForgeError::Storage(
                    "Partition log has no active segments".to_string(),
                ));
            }
        };

        let mut record = Record::with_producer(
            0,
            producer_id,
            producer_epoch,
            sequence_number,
            key,
            payload,
        );
        let offset = active_seg.append(&mut record)?;

        match ack_level {
            AckLevel::None => {}
            AckLevel::Appended => {
                active_seg.flush()?;
            }
            AckLevel::Flushed | AckLevel::Replicated => {
                active_seg.sync_all()?;
            }
        }

        self.producer_state.update(
            producer_id,
            producer_epoch,
            sequence_number,
            offset,
        );

        Ok(offset)
    }

    /// Convenience append method for anonymous non-idempotent producers.
    pub fn append(&mut self, key: Option<Bytes>, payload: Bytes) -> ForgeResult<u64> {
        self.append_idempotent(key, payload, 0, 0, 0, AckLevel::Appended)
    }

    /// Appends a batch of records with configurable ACK and durability flush semantics.
    pub fn append_batch_with_ack(
        &mut self,
        items: Vec<(Option<Bytes>, Bytes)>,
        ack_level: AckLevel,
    ) -> ForgeResult<Vec<u64>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }

        let mut assigned_offsets = Vec::with_capacity(items.len());

        for (key, payload) in items {
            self.maybe_rotate_segment()?;

            let active_seg = match self.segments.last_mut() {
                Some(seg) => seg,
                None => {
                    return Err(ForgeError::Storage(
                        "Partition log has no active segments".to_string(),
                    ));
                }
            };

            let mut record = Record::new(0, key, payload);
            let offset = active_seg.append(&mut record)?;
            assigned_offsets.push(offset);
        }

        // Apply requested durability flush once at batch conclusion
        if let Some(active_seg) = self.segments.last_mut() {
            match ack_level {
                AckLevel::None => {}
                AckLevel::Appended => {
                    active_seg.flush()?;
                }
                AckLevel::Flushed | AckLevel::Replicated => {
                    active_seg.sync_all()?;
                }
            }
        }

        Ok(assigned_offsets)
    }

    /// Appends a batch of records with default AckLevel::Appended flush at the end.
    pub fn append_batch(
        &mut self,
        items: Vec<(Option<Bytes>, Bytes)>,
    ) -> ForgeResult<Vec<u64>> {
        self.append_batch_with_ack(items, AckLevel::Appended)
    }

    /// Checks if active segment is full and rotates to a new segment if necessary.
    fn maybe_rotate_segment(&mut self) -> ForgeResult<()> {
        let should_rotate = match self.segments.last() {
            Some(seg) => seg.is_full(),
            None => true,
        };

        if should_rotate {
            let next_base_offset = match self.segments.last_mut() {
                Some(seg) => {
                    seg.flush()?;
                    seg.next_offset()
                }
                None => 0,
            };

            let new_seg = Segment::open_or_create(
                &self.partition_dir,
                next_base_offset,
                self.max_segment_bytes,
            )?;
            self.segments.push(new_seg);
        }

        Ok(())
    }

    /// Reads up to `max_records` starting at `start_offset`.
    /// Performs binary search over segment base offsets to locate the target segment instantly.
    pub fn read(&self, start_offset: u64, max_records: usize) -> ForgeResult<Vec<Record>> {
        if max_records == 0 || self.segments.is_empty() {
            return Ok(Vec::new());
        }

        let latest = self.latest_offset();
        if start_offset >= latest {
            return Ok(Vec::new());
        }

        let earliest = self.earliest_offset();
        if start_offset < earliest {
            return Err(ForgeError::OffsetOutOfRange {
                requested: start_offset,
                min: earliest,
                max: latest,
            });
        }

        // Find the segment index where base_offset <= start_offset
        let seg_idx = match self
            .segments
            .binary_search_by_key(&start_offset, |s| s.base_offset())
        {
            Ok(idx) => idx,
            Err(idx) => {
                if idx > 0 {
                    idx - 1
                } else {
                    0
                }
            }
        };

        let mut collected = Vec::with_capacity(max_records.min(512));
        let mut cur_idx = seg_idx;

        while cur_idx < self.segments.len() && collected.len() < max_records {
            let needed = max_records - collected.len();
            let seg_records = self.segments[cur_idx].read_from(start_offset, needed)?;
            collected.extend(seg_records);
            cur_idx += 1;
        }

        Ok(collected)
    }

    /// Reads up to `max_bytes` of raw record payload bytes directly from disk segments without record deserialization.
    pub fn read_raw_slice(&self, start_offset: u64, max_bytes: usize) -> ForgeResult<Bytes> {
        if max_bytes == 0 || self.segments.is_empty() {
            return Ok(Bytes::new());
        }

        if start_offset < self.earliest_offset() {
            return Err(ForgeError::OffsetOutOfRange {
                requested: start_offset,
                min: self.earliest_offset(),
                max: self.latest_offset(),
            });
        }

        let seg_idx = match self
            .segments
            .binary_search_by_key(&start_offset, |s| s.base_offset())
        {
            Ok(idx) => idx,
            Err(idx) => {
                if idx > 0 {
                    idx - 1
                } else {
                    0
                }
            }
        };

        if seg_idx < self.segments.len() {
            self.segments[seg_idx].read_raw_slice(start_offset, max_bytes)
        } else {
            Ok(Bytes::new())
        }
    }

    /// Earliest offset available in this partition.
    #[inline]
    pub fn earliest_offset(&self) -> u64 {
        self.segments
            .first()
            .map_or(0, |s| s.base_offset())
    }

    /// Latest monotonic offset (next offset to be assigned) in this partition.
    #[inline]
    pub fn latest_offset(&self) -> u64 {
        self.segments
            .last()
            .map_or(0, |s| s.next_offset())
    }

    /// Total number of segments currently maintained by this partition.
    #[inline]
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Partition ID.
    #[inline]
    pub fn partition_id(&self) -> u32 {
        self.partition_id
    }

    /// Prunes inactive segments to enforce maximum partition storage bytes (INV-15).
    /// Always retains at least the active (last) segment.
    pub fn truncate_segments_by_size(&mut self, max_partition_bytes: u64) -> ForgeResult<usize> {
        let mut total_bytes: u64 = self.segments.iter().map(|s| s.size_bytes()).sum();
        let mut purged_count = 0;

        while self.segments.len() > 1 && total_bytes > max_partition_bytes {
            let removed = self.segments.remove(0);
            total_bytes = total_bytes.saturating_sub(removed.size_bytes());
            removed.delete_files()?;
            purged_count += 1;
        }

        Ok(purged_count)
    }

    /// Prunes inactive segments whose newest record is older than `retention_ms`.
    /// Always retains at least the active (last) segment.
    pub fn truncate_segments_by_age(&mut self, retention_ms: u64) -> ForgeResult<usize> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let cutoff = now.saturating_sub(retention_ms);
        let mut purged_count = 0;

        while self.segments.len() > 1 {
            let should_purge = {
                let first_seg = &self.segments[0];
                // Read last record of first segment to find its latest timestamp
                let start = first_seg.base_offset();
                if let Ok(records) = first_seg.read_from(start, 5000) {
                    if let Some(last_rec) = records.last() {
                        last_rec.timestamp_ms < cutoff
                    } else {
                        true
                    }
                } else {
                    false
                }
            };

            if should_purge {
                let removed = self.segments.remove(0);
                removed.delete_files()?;
                purged_count += 1;
            } else {
                break;
            }
        }

        Ok(purged_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_partition_log_idempotence() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let mut log = PartitionLog::open(dir.path(), 0, 1024 * 1024)?;

        // Produce message seq 0
        let off0 = log.append_idempotent(
            Some(Bytes::from_static(b"k1")),
            Bytes::from_static(b"p0"),
            1001,
            1,
            0,
            AckLevel::Appended,
        )?;
        assert_eq!(off0, 0);

        // Retry duplicate seq 0 -> returns off 0 without writing
        let off0_retry = log.append_idempotent(
            Some(Bytes::from_static(b"k1")),
            Bytes::from_static(b"p0"),
            1001,
            1,
            0,
            AckLevel::Appended,
        )?;
        assert_eq!(off0_retry, 0);
        assert_eq!(log.latest_offset(), 1);

        // Produce message seq 1 -> assigns off 1
        let off1 = log.append_idempotent(
            Some(Bytes::from_static(b"k1")),
            Bytes::from_static(b"p1"),
            1001,
            1,
            1,
            AckLevel::Appended,
        )?;
        assert_eq!(off1, 1);
        assert_eq!(log.latest_offset(), 2);

        // Out of order seq 3 -> rejected
        assert!(log
            .append_idempotent(
                None,
                Bytes::from_static(b"p3"),
                1001,
                1,
                3,
                AckLevel::Appended
            )
            .is_err());

        Ok(())
    }

    #[test]
    fn test_partition_log_rotation_and_retention() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        // Small segment size (120 bytes) to force rotation after every ~1-2 messages
        let mut log = PartitionLog::open(dir.path(), 0, 120)?;

        let p1 = Bytes::from_static(b"large_payload_padding_data_1");
        let p2 = Bytes::from_static(b"large_payload_padding_data_2");
        let p3 = Bytes::from_static(b"large_payload_padding_data_3");

        log.append(None, p1)?;
        log.append(None, p2)?;
        log.append(None, p3)?;

        // Verify rotation happened
        assert!(log.segment_count() >= 2);
        assert_eq!(log.earliest_offset(), 0);
        assert_eq!(log.latest_offset(), 3);

        // Retention by size: purge oldest segments
        let purged = log.truncate_segments_by_size(100)?;
        assert!(purged >= 1);
        assert!(log.earliest_offset() > 0);

        // Reading purged offset 0 must return OffsetOutOfRange (INV-15)
        let read_err = log.read(0, 10);
        assert!(read_err.is_err());
        match read_err {
            Err(ForgeError::OffsetOutOfRange { requested, min, .. }) => {
                assert_eq!(requested, 0);
                assert_eq!(min, log.earliest_offset());
            }
            _ => panic!("Expected OffsetOutOfRange error"),
        }

        // Reading available earliest offset must succeed
        let available = log.read(log.earliest_offset(), 10)?;
        assert!(!available.is_empty());

        Ok(())
    }
}
