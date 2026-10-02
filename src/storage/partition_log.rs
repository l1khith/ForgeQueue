use std::fs;
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::error::{ForgeError, ForgeResult};
use crate::storage::record::Record;
use crate::storage::segment::Segment;

pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 10 * 1024 * 1024; // 10MB per segment

/// Represents the append-only commit log for a single topic partition.
/// Manages segment rotation, sequential writes, and binary search segment lookups.
pub struct PartitionLog {
    partition_dir: PathBuf,
    partition_id: u32,
    segments: Vec<Segment>,
    max_segment_bytes: u64,
}

impl PartitionLog {
    /// Opens an existing partition log from disk or initializes a new one.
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

        Ok(Self {
            partition_dir: partition_dir.to_path_buf(),
            partition_id,
            segments,
            max_segment_bytes,
        })
    }

    /// Appends a single message record to the partition log.
    /// Handles automatic segment rotation if current active segment is full.
    pub fn append(&mut self, key: Option<Bytes>, payload: Bytes) -> ForgeResult<u64> {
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
        active_seg.flush()?;

        Ok(offset)
    }

    /// Appends a batch of records with a single flush at the end for maximum throughput.
    pub fn append_batch(
        &mut self,
        items: Vec<(Option<Bytes>, Bytes)>,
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

        // Flush active segment once at batch conclusion
        if let Some(active_seg) = self.segments.last_mut() {
            active_seg.flush()?;
        }

        Ok(assigned_offsets)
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_partition_log_append_and_rotation() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        // Small segment limit to force rotation (e.g., 200 bytes)
        let mut log = PartitionLog::open(dir.path(), 0, 200)?;

        let mut offsets = Vec::new();
        for i in 0..10 {
            let payload = Bytes::from(format!("payload-number-{}", i));
            let off = log.append(None, payload)?;
            offsets.push(off);
        }

        assert_eq!(offsets.len(), 10);
        assert_eq!(offsets[0], 0);
        assert_eq!(offsets[9], 9);
        assert_eq!(log.latest_offset(), 10);
        // Ensure segment rotation occurred
        assert!(log.segment_count() > 1);

        // Read across segment boundaries
        let all = log.read(0, 10)?;
        assert_eq!(all.len(), 10);
        for (i, rec) in all.iter().enumerate() {
            assert_eq!(rec.offset, i as u64);
            assert_eq!(rec.payload, Bytes::from(format!("payload-number-{}", i)));
        }

        // Read subset
        let subset = log.read(5, 3)?;
        assert_eq!(subset.len(), 3);
        assert_eq!(subset[0].offset, 5);
        assert_eq!(subset[2].offset, 7);

        Ok(())
    }

    #[test]
    fn test_partition_log_batch_append() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let mut log = PartitionLog::open(dir.path(), 1, 1024 * 1024)?;

        let batch = vec![
            (None, Bytes::from_static(b"batch-1")),
            (Some(Bytes::from_static(b"k2")), Bytes::from_static(b"batch-2")),
            (None, Bytes::from_static(b"batch-3")),
        ];

        let offsets = log.append_batch(batch)?;
        assert_eq!(offsets, vec![0, 1, 2]);
        assert_eq!(log.latest_offset(), 3);

        let read = log.read(0, 5)?;
        assert_eq!(read.len(), 3);
        assert_eq!(read[1].key, Some(Bytes::from_static(b"k2")));

        Ok(())
    }
}
