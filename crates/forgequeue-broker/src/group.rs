use parking_lot::RwLock;
use serde::Serialize;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use forgequeue_core::{ForgeError, ForgeResult};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OffsetKey {
    group: Arc<str>,
    topic: Arc<str>,
    partition: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupOffsetInfo {
    pub group: Arc<str>,
    pub topic: Arc<str>,
    pub partition: u32,
    pub offset: u64,
}

/// Tracks committed offsets for consumer groups with durable append-only checkpointing.
pub struct ConsumerGroupCoordinator {
    offsets: RwLock<HashMap<OffsetKey, u64>>,
    checkpoint_file: RwLock<File>,
    checkpoint_path: PathBuf,
}

impl ConsumerGroupCoordinator {
    /// Opens the consumer group coordinator, recovering persisted offsets from disk.
    pub fn open(storage_dir: &Path) -> ForgeResult<Self> {
        let checkpoint_dir = storage_dir.join("consumer_offsets");
        std::fs::create_dir_all(&checkpoint_dir)?;

        let checkpoint_path = checkpoint_dir.join("offsets.log");
        let mut initial_offsets = HashMap::new();

        if checkpoint_path.exists() {
            let file = File::open(&checkpoint_path)?;
            let reader = BufReader::new(file);

            for line_res in reader.lines() {
                let line = line_res?;
                let parts: Vec<&str> = line.split('\t').collect();
                if parts.len() == 4 {
                    let group: Arc<str> = Arc::from(parts[0]);
                    let topic: Arc<str> = Arc::from(parts[1]);
                    if let (Ok(partition), Ok(offset)) =
                        (parts[2].parse::<u32>(), parts[3].parse::<u64>())
                    {
                        initial_offsets.insert(
                            OffsetKey {
                                group,
                                topic,
                                partition,
                            },
                            offset,
                        );
                    }
                }
            }
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&checkpoint_path)?;

        Ok(Self {
            offsets: RwLock::new(initial_offsets),
            checkpoint_file: RwLock::new(file),
            checkpoint_path,
        })
    }

    /// Commits a specific offset for a given consumer group, topic, and partition.
    /// Enforces monotonic progress (INV-09): committed offsets cannot move backwards.
    pub fn commit_offset(
        &self,
        group: &str,
        topic: &str,
        partition: u32,
        offset: u64,
    ) -> ForgeResult<()> {
        let key = OffsetKey {
            group: Arc::from(group),
            topic: Arc::from(topic),
            partition,
        };

        // 1. Update in-memory state with monotonicity check
        {
            let mut map = self.offsets.write();
            if let Some(&existing_offset) = map.get(&key) {
                if offset < existing_offset {
                    // Do not allow backwards regression without explicit administrative intervention
                    return Err(ForgeError::Storage(format!(
                        "Invalid offset commit: requested {} is behind currently committed offset {} (INV-09 violation)",
                        offset, existing_offset
                    )));
                }
            }
            map.insert(key, offset);
        }

        // 2. Persist append-only log record
        let record_line = format!("{}\t{}\t{}\t{}\n", group, topic, partition, offset);
        {
            let mut file = self.checkpoint_file.write();
            file.write_all(record_line.as_bytes())?;
            file.flush()?;
        }

        Ok(())
    }

    /// Retrieves the current committed offset for a given group, topic, and partition.
    pub fn get_offset(&self, group: &str, topic: &str, partition: u32) -> Option<u64> {
        let map = self.offsets.read();
        let key = OffsetKey {
            group: Arc::from(group),
            topic: Arc::from(topic),
            partition,
        };
        map.get(&key).copied()
    }

    /// Lists all consumer group committed offsets.
    pub fn list_all_offsets(&self) -> Vec<GroupOffsetInfo> {
        let map = self.offsets.read();
        let mut list = Vec::with_capacity(map.len());

        for (k, &offset) in map.iter() {
            list.push(GroupOffsetInfo {
                group: Arc::clone(&k.group),
                topic: Arc::clone(&k.topic),
                partition: k.partition,
                offset,
            });
        }

        list
    }

    /// Path to the checkpoint log file.
    pub fn checkpoint_path(&self) -> &Path {
        &self.checkpoint_path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_consumer_group_coordinator_persistence() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        {
            let coord = ConsumerGroupCoordinator::open(dir.path())?;
            coord.commit_offset("group-a", "clicks", 0, 150)?;
            coord.commit_offset("group-a", "clicks", 1, 300)?;
            coord.commit_offset("group-b", "orders", 0, 42)?;
            assert_eq!(coord.get_offset("group-a", "clicks", 0), Some(150));
        }

        // Reopen from disk to verify recovery
        let coord2 = ConsumerGroupCoordinator::open(dir.path())?;
        assert_eq!(coord2.get_offset("group-a", "clicks", 0), Some(150));
        assert_eq!(coord2.get_offset("group-a", "clicks", 1), Some(300));
        assert_eq!(coord2.get_offset("group-b", "orders", 0), Some(42));
        assert_eq!(coord2.get_offset("group-b", "orders", 1), None);

        let list = coord2.list_all_offsets();
        assert_eq!(list.len(), 3);

        Ok(())
    }

    #[test]
    fn test_consumer_offset_monotonic_enforcement() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempdir()?;
        let coord = ConsumerGroupCoordinator::open(dir.path())?;

        // Initial commit
        coord.commit_offset("group-1", "events", 0, 100)?;
        assert_eq!(coord.get_offset("group-1", "events", 0), Some(100));

        // Advance forward -> OK
        coord.commit_offset("group-1", "events", 0, 150)?;
        assert_eq!(coord.get_offset("group-1", "events", 0), Some(150));

        // Regress backward -> Rejected (INV-09)
        let err = coord.commit_offset("group-1", "events", 0, 120);
        assert!(err.is_err());
        assert_eq!(coord.get_offset("group-1", "events", 0), Some(150));

        Ok(())
    }
}
