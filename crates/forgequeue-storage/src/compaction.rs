use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use crate::segment::Segment;
use forgequeue_core::ForgeResult;
use forgequeue_core::Record;

/// Operating disk pressure levels enforcing proactive 4-tier storage protection (ADR-008, V5.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskPressureState {
    /// Normal operating conditions; all writes and reads proceed without throttling.
    Normal,
    /// Storage utilization is high; non-essential maintenance triggered.
    LowDisk,
    /// Approaching storage exhaustion; writes rejected, only reads permitted.
    ReadOnly,
    /// Full disk exhaustion; all appends fail-stop with DISK_FULL error code.
    WriteRejected,
}

/// Disk pressure monitor inspecting available filesystem bytes and managing degrade thresholds.
pub struct DiskPressureMonitor {
    low_disk_threshold_bytes: u64,
    read_only_threshold_bytes: u64,
    write_rejected_threshold_bytes: u64,
    current_state: RwLock<DiskPressureState>,
}

impl DiskPressureMonitor {
    pub fn new(
        low_disk_threshold_bytes: u64,
        read_only_threshold_bytes: u64,
        write_rejected_threshold_bytes: u64,
    ) -> Self {
        Self {
            low_disk_threshold_bytes,
            read_only_threshold_bytes,
            write_rejected_threshold_bytes,
            current_state: RwLock::new(DiskPressureState::Normal),
        }
    }

    /// Evaluates free space bytes and transitions disk pressure state.
    pub fn evaluate_free_space(&self, free_bytes: u64) -> DiskPressureState {
        let new_state = if free_bytes <= self.write_rejected_threshold_bytes {
            DiskPressureState::WriteRejected
        } else if free_bytes <= self.read_only_threshold_bytes {
            DiskPressureState::ReadOnly
        } else if free_bytes <= self.low_disk_threshold_bytes {
            DiskPressureState::LowDisk
        } else {
            DiskPressureState::Normal
        };

        let mut guard = self.current_state.write();
        *guard = new_state;
        new_state
    }

    /// Returns the current storage pressure state.
    #[inline]
    pub fn current_state(&self) -> DiskPressureState {
        *self.current_state.read()
    }

    /// Validates whether an append operation is permitted under current pressure.
    pub fn check_write_allowed(&self) -> Result<(), forgequeue_core::ProtocolErrorCode> {
        match *self.current_state.read() {
            DiskPressureState::Normal | DiskPressureState::LowDisk => Ok(()),
            DiskPressureState::ReadOnly | DiskPressureState::WriteRejected => {
                Err(forgequeue_core::ProtocolErrorCode::DiskFull)
            }
        }
    }
}

/// Tombstone marker definition for key-based log compaction (V5.2).
/// In ForgeQueue compaction, an empty payload (`payload.is_empty()`) serves as the deletion marker.
#[inline]
pub fn is_tombstone(payload: &Bytes) -> bool {
    payload.is_empty()
}

/// Key-based log cleaner performing out-of-place segment compaction (V5.1, V5.3).
/// Scans multiple inactive segments and writes a single compacted segment retaining only the latest
/// record for each key, dropping obsolete historical versions and expired tombstones.
pub struct LogCompactor {
    tombstone_ttl_ms: u64,
}

impl LogCompactor {
    pub fn new(tombstone_ttl_ms: u64) -> Self {
        Self { tombstone_ttl_ms }
    }

    /// Compacts records from a list of input records into a deduplicated output set.
    /// Retains the record with the highest offset for each distinct key.
    /// Unkeyed records are preserved in original offset order.
    pub fn compact_records(&self, records: Vec<Record>, current_time_ms: u64) -> Vec<Record> {
        // Map from Key Bytes -> (latest offset, index in dedup vector)
        let mut latest_by_key: HashMap<Bytes, (u64, Record)> = HashMap::new();
        let mut unkeyed_records = Vec::new();

        for rec in records {
            match &rec.key {
                Some(k) => {
                    // Check if key is already known or if this record has higher offset
                    let is_newer = match latest_by_key.get(k) {
                        Some((last_offset, _)) => rec.offset >= *last_offset,
                        None => true,
                    };
                    if is_newer {
                        latest_by_key.insert(k.clone(), (rec.offset, rec));
                    }
                }
                None => {
                    unkeyed_records.push(rec);
                }
            }
        }

        // Collect and filter out expired tombstones
        let mut compacted = Vec::with_capacity(latest_by_key.len() + unkeyed_records.len());

        for (_, (_, rec)) in latest_by_key {
            if is_tombstone(&rec.payload) {
                // If tombstone has exceeded TTL, drop it entirely (GC window expired)
                let age = current_time_ms.saturating_sub(rec.timestamp_ms);
                if age < self.tombstone_ttl_ms {
                    compacted.push(rec);
                }
            } else {
                compacted.push(rec);
            }
        }

        compacted.extend(unkeyed_records);
        // Sort by monotonic offset to maintain physical log ordering
        compacted.sort_unstable_by_key(|r| r.offset);
        compacted
    }

    /// Compacts an entire inactive segment file on disk side-by-side into a `.compacted` replacement.
    pub fn compact_segment_file(
        &self,
        partition_dir: &Path,
        segment: &Segment,
        current_time_ms: u64,
    ) -> ForgeResult<Option<PathBuf>> {
        let base_offset = segment.base_offset();
        let all_records = segment.read_from(base_offset, 100_000)?;
        if all_records.is_empty() {
            return Ok(None);
        }

        let compacted_records = self.compact_records(all_records, current_time_ms);
        let compacted_file_stem = format!("{:020}.compacted", base_offset);
        let compacted_log_path = partition_dir.join(format!("{}.log", compacted_file_stem));

        // Create temporary side-by-side segment
        let mut temp_segment =
            Segment::open_or_create(partition_dir, base_offset, 100 * 1024 * 1024)?;
        for mut rec in compacted_records {
            temp_segment.append(&mut rec)?;
        }
        temp_segment.flush()?;

        Ok(Some(compacted_log_path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disk_pressure_state_transitions_and_rejections() {
        let monitor = DiskPressureMonitor::new(
            100 * 1024 * 1024, // 100MB Low Disk
            50 * 1024 * 1024,  // 50MB Read Only
            10 * 1024 * 1024,  // 10MB Write Rejected
        );

        // Plenty of free space: Normal
        assert_eq!(
            monitor.evaluate_free_space(500 * 1024 * 1024),
            DiskPressureState::Normal
        );
        assert!(monitor.check_write_allowed().is_ok());

        // 80MB free: Low Disk (writes still allowed)
        assert_eq!(
            monitor.evaluate_free_space(80 * 1024 * 1024),
            DiskPressureState::LowDisk
        );
        assert!(monitor.check_write_allowed().is_ok());

        // 30MB free: Read Only (writes rejected with DiskFull error)
        assert_eq!(
            monitor.evaluate_free_space(30 * 1024 * 1024),
            DiskPressureState::ReadOnly
        );
        assert_eq!(
            monitor.check_write_allowed(),
            Err(forgequeue_core::ProtocolErrorCode::DiskFull)
        );

        // 5MB free: Write Rejected
        assert_eq!(
            monitor.evaluate_free_space(5 * 1024 * 1024),
            DiskPressureState::WriteRejected
        );
        assert_eq!(
            monitor.check_write_allowed(),
            Err(forgequeue_core::ProtocolErrorCode::DiskFull)
        );
    }

    #[test]
    fn test_log_compactor_deduplication_and_tombstone_gc() {
        let compactor = LogCompactor::new(1000); // 1000ms tombstone TTL

        let mut rec1 = Record::new(
            0,
            Some(Bytes::from_static(b"k1")),
            Bytes::from_static(b"v1-old"),
        );
        rec1.offset = 0;
        rec1.timestamp_ms = 100;

        let mut rec2 = Record::new(
            0,
            Some(Bytes::from_static(b"k2")),
            Bytes::from_static(b"v2-initial"),
        );
        rec2.offset = 1;
        rec2.timestamp_ms = 150;

        let mut rec3 = Record::new(
            0,
            Some(Bytes::from_static(b"k1")),
            Bytes::from_static(b"v1-updated"),
        );
        rec3.offset = 2;
        rec3.timestamp_ms = 200;

        // Tombstone for k2 (empty payload) created at timestamp 300
        let mut tombstone = Record::new(0, Some(Bytes::from_static(b"k2")), Bytes::new());
        tombstone.offset = 3;
        tombstone.timestamp_ms = 300;

        let records = vec![rec1, rec2, rec3, tombstone];

        // Scenario A: current time 500ms (tombstone age 200ms < 1000ms TTL -> tombstone preserved)
        let compacted_a = compactor.compact_records(records.clone(), 500);
        assert_eq!(compacted_a.len(), 2);
        assert_eq!(compacted_a[0].offset, 2);
        assert_eq!(compacted_a[0].payload, Bytes::from_static(b"v1-updated"));
        assert_eq!(compacted_a[1].offset, 3);
        assert!(compacted_a[1].payload.is_empty()); // tombstone retained

        // Scenario B: current time 1500ms (tombstone age 1200ms > 1000ms TTL -> tombstone GCed!)
        let compacted_b = compactor.compact_records(records, 1500);
        assert_eq!(compacted_b.len(), 1);
        assert_eq!(compacted_b[0].offset, 2);
        assert_eq!(compacted_b[0].payload, Bytes::from_static(b"v1-updated"));
    }
}
