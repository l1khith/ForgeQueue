use bytes::Bytes;
use parking_lot::RwLock;
use serde::Serialize;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Semaphore;

use crate::group::{ConsumerGroupCoordinator, GroupOffsetInfo};
use crate::topic::{Topic, TopicMetadata};
use forgequeue_core::Record;
use forgequeue_core::{ForgeError, ForgeResult};
use forgequeue_storage::partition_log::DEFAULT_MAX_SEGMENT_BYTES;

pub const DEFAULT_MAX_INFLIGHT: usize = 10_000;
pub const DEFAULT_PARTITION_COUNT: u32 = 3;

#[derive(Debug, Clone, Serialize)]
pub struct PublishResult {
    pub topic: Arc<str>,
    pub partition: u32,
    pub offset: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct BatchPublishResult {
    pub topic: Arc<str>,
    pub partition: u32,
    pub offsets: Vec<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PollResult {
    pub topic: Arc<str>,
    pub partition: u32,
    pub records: Vec<Record>,
    pub next_offset: u64,
}

/// The core broker coordinating topics, partitions, consumer groups, and backpressure.
pub struct BrokerEngine {
    topics_dir: PathBuf,
    topics: RwLock<HashMap<Arc<str>, Arc<Topic>>>,
    groups: Arc<ConsumerGroupCoordinator>,
    default_partitions: u32,
    max_segment_bytes: u64,
    backpressure_semaphore: Arc<Semaphore>,
}

impl BrokerEngine {
    /// Initializes and starts the broker engine from the specified storage directory.
    pub fn start(
        storage_dir: &Path,
        default_partitions: u32,
        max_segment_bytes: Option<u64>,
        max_inflight: Option<usize>,
    ) -> ForgeResult<Arc<Self>> {
        fs::create_dir_all(storage_dir)?;

        let topics_dir = storage_dir.join("topics");
        fs::create_dir_all(&topics_dir)?;

        let groups = Arc::new(ConsumerGroupCoordinator::open(storage_dir)?);
        let seg_bytes = match max_segment_bytes {
            Some(s) => s,
            None => DEFAULT_MAX_SEGMENT_BYTES,
        };
        let inflight = match max_inflight {
            Some(i) => i,
            None => DEFAULT_MAX_INFLIGHT,
        };

        let mut topics = HashMap::new();

        // Scan topics directory and restore existing topics
        for entry_res in fs::read_dir(&topics_dir)? {
            let entry = entry_res?;
            let path = entry.path();
            if path.is_dir() {
                if let Some(name_str) = path.file_name().and_then(|s| s.to_str()) {
                    let partition_count = Self::count_partitions_in_dir(&path);
                    let actual_partitions = if partition_count == 0 {
                        default_partitions
                    } else {
                        partition_count
                    };

                    let topic = Topic::open_or_create(
                        &topics_dir,
                        name_str,
                        actual_partitions,
                        Some(seg_bytes),
                    )?;

                    let name_arc: Arc<str> = Arc::from(name_str);
                    topics.insert(name_arc, Arc::new(topic));
                }
            }
        }

        Ok(Arc::new(Self {
            topics_dir,
            topics: RwLock::new(topics),
            groups,
            default_partitions,
            max_segment_bytes: seg_bytes,
            backpressure_semaphore: Arc::new(Semaphore::new(inflight)),
        }))
    }

    fn count_partitions_in_dir(topic_dir: &Path) -> u32 {
        let mut count = 0;
        if let Ok(entries) = fs::read_dir(topic_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                if let Some(s) = name.to_str() {
                    if s.starts_with("partition-") && entry.path().is_dir() {
                        count += 1;
                    }
                }
            }
        }
        count
    }

    /// Creates a new topic or fails if it already exists.
    pub fn create_topic(&self, name: &str, partitions: Option<u32>) -> ForgeResult<Arc<Topic>> {
        let name_arc: Arc<str> = Arc::from(name);

        {
            let map = self.topics.read();
            if map.contains_key(&name_arc) {
                return Err(ForgeError::TopicAlreadyExists(name.to_string()));
            }
        }

        let p_count = match partitions {
            Some(p) => p,
            None => self.default_partitions,
        };

        let topic = Arc::new(Topic::open_or_create(
            &self.topics_dir,
            name,
            p_count,
            Some(self.max_segment_bytes),
        )?);

        {
            let mut map = self.topics.write();
            map.insert(Arc::clone(&name_arc), Arc::clone(&topic));
        }

        Ok(topic)
    }

    /// Looks up a topic by name. Returns `TopicNotFound` if it does not exist.
    pub fn get_topic(&self, name: &str) -> ForgeResult<Arc<Topic>> {
        let map = self.topics.read();
        let name_key: Arc<str> = Arc::from(name);
        match map.get(&name_key) {
            Some(t) => Ok(Arc::clone(t)),
            None => Err(ForgeError::TopicNotFound(name.to_string())),
        }
    }

    /// Gets or creates a topic automatically if it does not exist.
    pub fn get_or_create_topic(&self, name: &str) -> ForgeResult<Arc<Topic>> {
        match self.get_topic(name) {
            Ok(topic) => Ok(topic),
            Err(ForgeError::TopicNotFound(_)) => self.create_topic(name, None),
            Err(e) => Err(e),
        }
    }

    /// Lists metadata for all registered topics.
    pub fn list_topics(&self) -> Vec<TopicMetadata> {
        let map = self.topics.read();
        let mut list = Vec::with_capacity(map.len());
        for topic in map.values() {
            list.push(topic.metadata());
        }
        list
    }

    /// Publishes an idempotent message with explicit producer sequence validation.
    pub async fn publish_idempotent(
        &self,
        topic_name: &str,
        key: Option<Bytes>,
        payload: Bytes,
        partition: Option<u32>,
        producer_id: u64,
        producer_epoch: u32,
        sequence_number: u64,
        ack_level: forgequeue_protocol::messages::AckLevel,
    ) -> ForgeResult<PublishResult> {
        // Enforce backpressure limit
        let _permit = match self.backpressure_semaphore.acquire().await {
            Ok(permit) => permit,
            Err(_) => {
                return Err(ForgeError::Internal(
                    "Backpressure semaphore closed".to_string(),
                ));
            }
        };

        let topic = self.get_or_create_topic(topic_name)?;

        // Run the disk append in a blocking worker pool so Tokio async workers are never stalled
        let res = tokio::task::spawn_blocking(move || {
            topic.append_idempotent(
                key,
                payload,
                partition,
                producer_id,
                producer_epoch,
                sequence_number,
                ack_level,
            )
        })
        .await??;

        Ok(PublishResult {
            topic: Arc::from(topic_name),
            partition: res.0,
            offset: res.1,
        })
    }

    /// Publishes a message to a topic (anonymous non-idempotent producer).
    pub async fn publish(
        &self,
        topic_name: &str,
        key: Option<Bytes>,
        payload: Bytes,
        partition: Option<u32>,
    ) -> ForgeResult<PublishResult> {
        self.publish_idempotent(
            topic_name,
            key,
            payload,
            partition,
            0,
            0,
            0,
            forgequeue_protocol::messages::AckLevel::Appended,
        )
        .await
    }

    /// Publishes a batch of messages to a specific partition with explicit AckLevel.
    pub async fn publish_batch_with_ack(
        &self,
        topic_name: &str,
        partition: u32,
        messages: Vec<(Option<Bytes>, Bytes)>,
        ack_level: forgequeue_protocol::messages::AckLevel,
    ) -> ForgeResult<BatchPublishResult> {
        let _permit = match self.backpressure_semaphore.acquire().await {
            Ok(permit) => permit,
            Err(_) => {
                return Err(ForgeError::Internal(
                    "Backpressure semaphore closed".to_string(),
                ));
            }
        };

        let topic = self.get_topic(topic_name)?;

        let offsets = tokio::task::spawn_blocking(move || {
            topic.append_batch_with_ack(partition, messages, ack_level)
        })
        .await??;

        Ok(BatchPublishResult {
            topic: Arc::from(topic_name),
            partition,
            offsets,
        })
    }

    /// Publishes a batch of messages to a specific partition with default page-cache flush.
    pub async fn publish_batch(
        &self,
        topic_name: &str,
        partition: u32,
        messages: Vec<(Option<Bytes>, Bytes)>,
    ) -> ForgeResult<BatchPublishResult> {
        self.publish_batch_with_ack(
            topic_name,
            partition,
            messages,
            forgequeue_protocol::messages::AckLevel::Appended,
        )
        .await
    }

    /// Reads up to `limit` records starting at `offset` from a topic partition.
    pub async fn read(
        &self,
        topic_name: &str,
        partition: u32,
        offset: u64,
        limit: usize,
    ) -> ForgeResult<Vec<Record>> {
        let topic = self.get_topic(topic_name)?;

        tokio::task::spawn_blocking(move || topic.read(partition, offset, limit)).await?
    }

    /// Reads up to `max_bytes` of raw zero-copy bytes from a topic partition.
    pub async fn read_raw_slice(
        &self,
        topic_name: &str,
        partition: u32,
        offset: u64,
        max_bytes: usize,
    ) -> ForgeResult<Bytes> {
        let topic = self.get_topic(topic_name)?;

        tokio::task::spawn_blocking(move || topic.read_raw_slice(partition, offset, max_bytes))
            .await?
    }

    /// Commits consumer group offset.
    pub fn commit_offset(
        &self,
        group: &str,
        topic: &str,
        partition: u32,
        offset: u64,
    ) -> ForgeResult<()> {
        self.groups.commit_offset(group, topic, partition, offset)
    }

    /// Fetches committed offset for consumer group.
    pub fn get_offset(&self, group: &str, topic: &str, partition: u32) -> Option<u64> {
        self.groups.get_offset(group, topic, partition)
    }

    /// Lists all consumer group offsets.
    pub fn list_consumer_offsets(&self) -> Vec<GroupOffsetInfo> {
        self.groups.list_all_offsets()
    }

    /// Polls messages for a consumer group from a partition, auto-advancing offsets if requested.
    pub async fn poll(
        &self,
        group: &str,
        topic_name: &str,
        partition: u32,
        limit: usize,
        auto_commit: bool,
    ) -> ForgeResult<PollResult> {
        let topic = self.get_topic(topic_name)?;

        let start_offset = match self.get_offset(group, topic_name, partition) {
            Some(off) => off,
            None => {
                let meta = topic.metadata();
                match meta.partitions.get(partition as usize) {
                    Some(p) => p.earliest_offset,
                    None => 0,
                }
            }
        };

        let records = self
            .read(topic_name, partition, start_offset, limit)
            .await?;

        let next_offset = match records.last() {
            Some(last_rec) => last_rec.offset + 1,
            None => start_offset,
        };

        if auto_commit && !records.is_empty() {
            self.commit_offset(group, topic_name, partition, next_offset)?;
        }

        Ok(PollResult {
            topic: Arc::from(topic_name),
            partition,
            records,
            next_offset,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_broker_engine_publish_and_poll() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let broker = BrokerEngine::start(dir.path(), 2, None, None)?;

        // Create topic
        broker.create_topic("payments", Some(2))?;

        // Publish to partition 0
        let p_res = broker
            .publish(
                "payments",
                Some(Bytes::from_static(b"k0")),
                Bytes::from_static(b"payment-payload-1"),
                Some(0),
            )
            .await?;

        assert_eq!(p_res.partition, 0);
        assert_eq!(p_res.offset, 0);

        // Poll without auto-commit
        let poll1 = broker
            .poll("billing-group", "payments", 0, 10, false)
            .await?;
        assert_eq!(poll1.records.len(), 1);
        assert_eq!(poll1.next_offset, 1);
        assert_eq!(broker.get_offset("billing-group", "payments", 0), None);

        // Poll with auto-commit
        let poll2 = broker
            .poll("billing-group", "payments", 0, 10, true)
            .await?;
        assert_eq!(poll2.records.len(), 1);
        assert_eq!(broker.get_offset("billing-group", "payments", 0), Some(1));

        // Poll again after commit: should yield no new messages
        let poll3 = broker
            .poll("billing-group", "payments", 0, 10, false)
            .await?;
        assert_eq!(poll3.records.len(), 0);

        Ok(())
    }
}
