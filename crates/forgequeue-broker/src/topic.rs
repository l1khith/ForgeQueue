use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use bytes::Bytes;
use parking_lot::RwLock;

use forgequeue_core::{ForgeError, ForgeResult};
use forgequeue_storage::partition_log::{PartitionLog, DEFAULT_MAX_SEGMENT_BYTES};
use forgequeue_core::Record;

/// Metadata describing a partition.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PartitionMetadata {
    pub partition_id: u32,
    pub earliest_offset: u64,
    pub latest_offset: u64,
    pub segment_count: usize,
}

/// Metadata describing a topic and all its partitions.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TopicMetadata {
    pub name: Arc<str>,
    pub partition_count: u32,
    pub partitions: Vec<PartitionMetadata>,
}

/// Represents a topic with sharded, independently synchronized partitions.
pub struct Topic {
    name: Arc<str>,
    partitions: Vec<Arc<RwLock<PartitionLog>>>,
    rr_counter: AtomicUsize,
}

impl Topic {
    /// Opens or initializes a topic directory with the given number of partitions.
    pub fn open_or_create(
        topics_dir: &Path,
        name: &str,
        partition_count: u32,
        max_segment_bytes: Option<u64>,
    ) -> ForgeResult<Self> {
        if partition_count == 0 {
            return Err(ForgeError::InvalidConfig(
                "Partition count must be at least 1".to_string(),
            ));
        }

        let seg_bytes = match max_segment_bytes {
            Some(s) => s,
            None => DEFAULT_MAX_SEGMENT_BYTES,
        };
        let topic_dir = topics_dir.join(name);
        std::fs::create_dir_all(&topic_dir)?;

        let mut partitions = Vec::with_capacity(partition_count as usize);

        for p_id in 0..partition_count {
            let part_dir = topic_dir.join(format!("partition-{}", p_id));
            let log = PartitionLog::open(&part_dir, p_id, seg_bytes)?;
            partitions.push(Arc::new(RwLock::new(log)));
        }

        Ok(Self {
            name: Arc::from(name),
            partitions,
            rr_counter: AtomicUsize::new(0),
        })
    }

    /// Returns the topic name as an `Arc<str>` (cheap clone of pointer, zero heap string copy).
    pub fn name(&self) -> Arc<str> {
        Arc::clone(&self.name)
    }

    /// Number of partitions for this topic.
    pub fn partition_count(&self) -> u32 {
        self.partitions.len() as u32
    }

    /// Deterministically routes a key to a partition, or uses round-robin if no key is provided.
    pub fn route_partition(&self, key: Option<&[u8]>) -> u32 {
        let count = self.partitions.len();
        if count == 1 {
            return 0;
        }

        match key {
            Some(k) => {
                let hash = Self::hash_key(k);
                (hash % count as u64) as u32
            }
            None => {
                let next = self.rr_counter.fetch_add(1, Ordering::Relaxed);
                (next % count) as u32
            }
        }
    }

    /// Fast FNV-1a 64-bit hash for deterministic partition routing without external crypto overhead.
    #[inline]
    fn hash_key(bytes: &[u8]) -> u64 {
        let mut hash: u64 = 0xcbf29ce484222325;
        for &byte in bytes {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }

    /// Appends an idempotent message to a specific partition or auto-routed partition.
    pub fn append_idempotent(
        &self,
        key: Option<Bytes>,
        payload: Bytes,
        explicit_partition: Option<u32>,
        producer_id: u64,
        producer_epoch: u32,
        sequence_number: u64,
        ack_level: forgequeue_protocol::messages::AckLevel,
    ) -> ForgeResult<(u32, u64)> {
        let partition_id = match explicit_partition {
            Some(p) => {
                if (p as usize) >= self.partitions.len() {
                    return Err(ForgeError::PartitionNotFound {
                        topic: self.name.to_string(),
                        partition: p,
                    });
                }
                p
            }
            None => self.route_partition(key.as_deref()),
        };

        let part_lock = &self.partitions[partition_id as usize];
        let offset = {
            let mut log = part_lock.write();
            log.append_idempotent(
                key,
                payload,
                producer_id,
                producer_epoch,
                sequence_number,
                ack_level,
            )?
        };

        Ok((partition_id, offset))
    }

    /// Appends a message to a specific partition or auto-routed partition (anonymous producer).
    pub fn append(
        &self,
        key: Option<Bytes>,
        payload: Bytes,
        explicit_partition: Option<u32>,
    ) -> ForgeResult<(u32, u64)> {
        self.append_idempotent(
            key,
            payload,
            explicit_partition,
            0,
            0,
            0,
            forgequeue_protocol::messages::AckLevel::Appended,
        )
    }

    /// Appends a batch of messages to a specific partition with explicit AckLevel.
    pub fn append_batch_with_ack(
        &self,
        partition_id: u32,
        messages: Vec<(Option<Bytes>, Bytes)>,
        ack_level: forgequeue_protocol::messages::AckLevel,
    ) -> ForgeResult<Vec<u64>> {
        if (partition_id as usize) >= self.partitions.len() {
            return Err(ForgeError::PartitionNotFound {
                topic: self.name.to_string(),
                partition: partition_id,
            });
        }

        let part_lock = &self.partitions[partition_id as usize];
        let offsets = {
            let mut log = part_lock.write();
            log.append_batch_with_ack(messages, ack_level)?
        };

        Ok(offsets)
    }

    /// Appends a batch of messages to a specific partition with default page-cache flush.
    pub fn append_batch(
        &self,
        partition_id: u32,
        messages: Vec<(Option<Bytes>, Bytes)>,
    ) -> ForgeResult<Vec<u64>> {
        self.append_batch_with_ack(
            partition_id,
            messages,
            forgequeue_protocol::messages::AckLevel::Appended,
        )
    }

    /// Reads up to `limit` records starting at `offset` from `partition_id`.
    pub fn read(
        &self,
        partition_id: u32,
        offset: u64,
        limit: usize,
    ) -> ForgeResult<Vec<Record>> {
        if (partition_id as usize) >= self.partitions.len() {
            return Err(ForgeError::PartitionNotFound {
                topic: self.name.to_string(),
                partition: partition_id,
            });
        }

        let part_lock = &self.partitions[partition_id as usize];
        let log = part_lock.read();
        log.read(offset, limit)
    }

    /// Reads up to `max_bytes` of raw zero-copy bytes starting at `offset` from `partition_id`.
    pub fn read_raw_slice(
        &self,
        partition_id: u32,
        offset: u64,
        max_bytes: usize,
    ) -> ForgeResult<Bytes> {
        if (partition_id as usize) >= self.partitions.len() {
            return Err(ForgeError::PartitionNotFound {
                topic: self.name.to_string(),
                partition: partition_id,
            });
        }

        let part_lock = &self.partitions[partition_id as usize];
        let log = part_lock.read();
        log.read_raw_slice(offset, max_bytes)
    }

    /// Fetches live topic metadata across all partitions.
    pub fn metadata(&self) -> TopicMetadata {
        let mut partitions_meta = Vec::with_capacity(self.partitions.len());

        for (p_id, part_lock) in self.partitions.iter().enumerate() {
            let log = part_lock.read();
            partitions_meta.push(PartitionMetadata {
                partition_id: p_id as u32,
                earliest_offset: log.earliest_offset(),
                latest_offset: log.latest_offset(),
                segment_count: log.segment_count(),
            });
        }

        TopicMetadata {
            name: Arc::clone(&self.name),
            partition_count: self.partitions.len() as u32,
            partitions: partitions_meta,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_topic_creation_and_routing() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let topic = Topic::open_or_create(dir.path(), "orders", 3, None)?;

        assert_eq!(topic.partition_count(), 3);
        assert_eq!(topic.name().as_ref(), "orders");

        // Keyed routing is deterministic
        let p1 = topic.route_partition(Some(b"customer-123"));
        let p2 = topic.route_partition(Some(b"customer-123"));
        assert_eq!(p1, p2);

        // Appending without explicit partition routes properly
        let (part_id, off) = topic.append(
            Some(Bytes::from_static(b"k1")),
            Bytes::from_static(b"payload-1"),
            None,
        )?;
        assert!(part_id < 3);
        assert_eq!(off, 0);

        // Read back
        let records = topic.read(part_id, 0, 10)?;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].payload, Bytes::from_static(b"payload-1"));

        Ok(())
    }
}
