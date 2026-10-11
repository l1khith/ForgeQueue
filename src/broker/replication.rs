use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use parking_lot::RwLock;

use crate::error::ForgeResult;
use crate::protocol::errors::ProtocolErrorCode;

/// Tracking state for a single replica follower within a partition.
#[derive(Debug, Clone)]
pub struct ReplicaState {
    pub replica_id: u32,
    pub match_offset: u64,
    pub last_fetch_time: Instant,
    pub leader_epoch: u32,
}

/// Dynamic In-Sync Replica (ISR) coordinator for a single partition.
/// Manages high-watermark progression, replica lag pruning, and leader epoch fencing.
pub struct PartitionReplicationTracker {
    partition_id: u32,
    leader_id: RwLock<u32>,
    leader_epoch: RwLock<u32>,
    high_watermark: RwLock<u64>,
    replica_states: RwLock<HashMap<u32, ReplicaState>>,
    in_sync_replicas: RwLock<HashSet<u32>>,
    min_isr: usize,
    replica_max_lag_duration: Duration,
}

impl PartitionReplicationTracker {
    /// Creates a new replication tracker for a partition with initial leader epoch.
    pub fn new(
        partition_id: u32,
        leader_id: u32,
        leader_epoch: u32,
        follower_ids: &[u32],
        min_isr: usize,
        replica_max_lag_duration: Duration,
    ) -> Self {
        let mut replica_states = HashMap::new();
        let mut in_sync_replicas = HashSet::new();

        // Leader is inherently part of the ISR
        in_sync_replicas.insert(leader_id);

        for &fid in follower_ids {
            replica_states.insert(
                fid,
                ReplicaState {
                    replica_id: fid,
                    match_offset: 0,
                    last_fetch_time: Instant::now(),
                    leader_epoch,
                },
            );
            in_sync_replicas.insert(fid);
        }

        Self {
            partition_id,
            leader_id: RwLock::new(leader_id),
            leader_epoch: RwLock::new(leader_epoch),
            high_watermark: RwLock::new(0),
            replica_states: RwLock::new(replica_states),
            in_sync_replicas: RwLock::new(in_sync_replicas),
            min_isr,
            replica_max_lag_duration,
        }
    }

    /// Partition ID.
    #[inline]
    pub fn partition_id(&self) -> u32 {
        self.partition_id
    }

    /// Validates an incoming replica fetch request against the current leader epoch (fencing).
    pub fn validate_replica_request(
        &self,
        request_epoch: u32,
    ) -> Result<(), ProtocolErrorCode> {
        let current_epoch = *self.leader_epoch.read();
        if request_epoch < current_epoch {
            Err(ProtocolErrorCode::StaleLeaderEpoch)
        } else {
            Ok(())
        }
    }

    /// Records follower replica progress and updates dynamic ISR and high-watermark.
    pub fn record_follower_fetch(
        &self,
        replica_id: u32,
        fetch_offset: u64,
        leader_end_offset: u64,
    ) -> ForgeResult<u64> {
        let now = Instant::now();

        // 1. Update replica state
        {
            let mut states = self.replica_states.write();
            if let Some(state) = states.get_mut(&replica_id) {
                state.match_offset = fetch_offset;
                state.last_fetch_time = now;
            } else {
                states.insert(
                    replica_id,
                    ReplicaState {
                        replica_id,
                        match_offset: fetch_offset,
                        last_fetch_time: now,
                        leader_epoch: *self.leader_epoch.read(),
                    },
                );
            }
        }

        // 2. Recompute dynamic ISR set based on replica lag timeout
        self.prune_lagging_replicas(now);

        // 3. Advance high-watermark based on ISR quorum
        let new_hw = self.recompute_high_watermark(leader_end_offset);
        Ok(new_hw)
    }

    /// Prunes replicas that have not issued a fetch within `replica_max_lag_duration`.
    pub fn prune_lagging_replicas(&self, now: Instant) {
        let states = self.replica_states.read();
        let mut isr = self.in_sync_replicas.write();

        for (&rid, state) in states.iter() {
            if now.duration_since(state.last_fetch_time) > self.replica_max_lag_duration {
                // Do not drop below min_isr if avoidable, but mark as lagged
                if isr.len() > self.min_isr {
                    isr.remove(&rid);
                }
            } else {
                // Re-admit replica to ISR if it caught up
                isr.insert(rid);
            }
        }
    }

    /// Recomputes high-watermark as the lowest match offset among all current ISR members.
    fn recompute_high_watermark(&self, leader_end_offset: u64) -> u64 {
        let isr = self.in_sync_replicas.read();
        let states = self.replica_states.read();

        let mut isr_offsets = Vec::with_capacity(isr.len());
        // Leader offset is the partition local log end offset
        isr_offsets.push(leader_end_offset);

        let current_leader = *self.leader_id.read();
        for &rid in isr.iter() {
            if rid != current_leader {
                if let Some(state) = states.get(&rid) {
                    isr_offsets.push(state.match_offset);
                }
            }
        }

        isr_offsets.sort_unstable();
        // The high watermark is the minimum match_offset across all ISR members
        let new_hw = isr_offsets.first().copied().unwrap_or(0);

        let mut hw_guard = self.high_watermark.write();
        if new_hw > *hw_guard {
            *hw_guard = new_hw;
        }

        *hw_guard
    }

    /// Increments leader epoch on failover / election, fencing previous leaders.
    pub fn step_up_leader(&self, new_leader_id: u32) -> u32 {
        let mut leader = self.leader_id.write();
        *leader = new_leader_id;
        let mut epoch = self.leader_epoch.write();
        *epoch += 1;
        *epoch
    }

    /// Returns current high-watermark (durable commit point across ISR).
    #[inline]
    pub fn high_watermark(&self) -> u64 {
        *self.high_watermark.read()
    }

    /// Returns current active In-Sync Replica member IDs.
    pub fn in_sync_replicas(&self) -> HashSet<u32> {
        self.in_sync_replicas.read().clone()
    }

    /// Returns current leader epoch.
    #[inline]
    pub fn leader_epoch(&self) -> u32 {
        *self.leader_epoch.read()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_high_watermark_advancement_across_isr() {
        let tracker = PartitionReplicationTracker::new(
            0,
            1, // Leader ID 1
            1, // Epoch 1
            &[2, 3], // Followers 2 and 3
            2, // min_isr
            Duration::from_millis(1500),
        );

        assert_eq!(tracker.high_watermark(), 0);
        assert_eq!(tracker.in_sync_replicas().len(), 3);

        // Leader produced up to offset 10, followers have not fetched yet
        tracker.record_follower_fetch(2, 5, 10).unwrap();
        // Follower 3 still at 0 -> HW should remain 0
        assert_eq!(tracker.high_watermark(), 0);

        // Follower 3 fetches up to 7 -> min(10, 5, 7) = 5
        let hw = tracker.record_follower_fetch(3, 7, 10).unwrap();
        assert_eq!(hw, 5);
        assert_eq!(tracker.high_watermark(), 5);

        // Follower 2 catches up to 10 -> min(10, 10, 7) = 7
        let hw2 = tracker.record_follower_fetch(2, 10, 10).unwrap();
        assert_eq!(hw2, 7);
    }

    #[test]
    fn test_stale_leader_epoch_fencing() {
        let tracker = PartitionReplicationTracker::new(
            0,
            1,
            2, // Current Epoch 2
            &[2],
            1,
            Duration::from_millis(500),
        );

        // Request with epoch 1 < 2 should be rejected
        assert_eq!(
            tracker.validate_replica_request(1),
            Err(ProtocolErrorCode::StaleLeaderEpoch)
        );

        // Request with epoch 2 should be accepted
        assert!(tracker.validate_replica_request(2).is_ok());
    }
}
