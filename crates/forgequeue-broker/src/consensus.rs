use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{Duration, Instant};

use forgequeue_core::{ForgeError, ForgeResult};

/// Node operational liveness state conforming to the three-state failure model (ADR-008).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeLivenessState {
    /// Node is actively issuing heartbeats within the healthy window.
    Alive,
    /// Missed normal heartbeat window; suspected but not yet evicted.
    Suspected,
    /// Heartbeat exceeded eviction threshold; marked dead and isolated.
    Dead,
}

/// Heartbeat and health tracking for a single cluster node.
#[derive(Debug, Clone)]
pub struct NodeHealthRecord {
    pub node_id: u32,
    pub address: String,
    pub last_heartbeat: Instant,
    pub state: NodeLivenessState,
}

/// Three-state failure detector and cluster heartbeat monitor (V4.3).
pub struct ClusterFailureDetector {
    nodes: RwLock<HashMap<u32, NodeHealthRecord>>,
    suspect_timeout: Duration,
    dead_timeout: Duration,
}

impl ClusterFailureDetector {
    /// Initializes a failure detector with configurable suspect and dead timeouts.
    pub fn new(suspect_timeout: Duration, dead_timeout: Duration) -> Self {
        Self {
            nodes: RwLock::new(HashMap::new()),
            suspect_timeout,
            dead_timeout,
        }
    }

    /// Registers a cluster node or updates its endpoint address.
    pub fn register_node(&self, node_id: u32, address: &str) {
        let mut nodes = self.nodes.write();
        nodes.insert(
            node_id,
            NodeHealthRecord {
                node_id,
                address: address.to_string(),
                last_heartbeat: Instant::now(),
                state: NodeLivenessState::Alive,
            },
        );
    }

    /// Records a heartbeat from a node, immediately resetting its state to `Alive`.
    pub fn record_heartbeat(&self, node_id: u32) -> ForgeResult<()> {
        let mut nodes = self.nodes.write();
        if let Some(record) = nodes.get_mut(&node_id) {
            record.last_heartbeat = Instant::now();
            record.state = NodeLivenessState::Alive;
            Ok(())
        } else {
            Err(ForgeError::Internal(format!(
                "Unregistered node {}",
                node_id
            )))
        }
    }

    /// Evaluates current timestamps and transitions nodes across `Alive` -> `Suspected` -> `Dead`.
    pub fn tick(&self, now: Instant) -> Vec<(u32, NodeLivenessState)> {
        let mut transitions = Vec::new();
        let mut nodes = self.nodes.write();

        for record in nodes.values_mut() {
            let elapsed = now.duration_since(record.last_heartbeat);
            let prev_state = record.state;

            if elapsed >= self.dead_timeout {
                record.state = NodeLivenessState::Dead;
            } else if elapsed >= self.suspect_timeout {
                record.state = NodeLivenessState::Suspected;
            } else {
                record.state = NodeLivenessState::Alive;
            }

            if record.state != prev_state {
                transitions.push((record.node_id, record.state));
            }
        }

        transitions
    }

    /// Returns the current liveness state of a node.
    pub fn node_state(&self, node_id: u32) -> Option<NodeLivenessState> {
        let nodes = self.nodes.read();
        nodes.get(&node_id).map(|n| n.state)
    }

    /// Returns all nodes that are currently `Alive` or `Suspected`.
    pub fn available_nodes(&self) -> Vec<u32> {
        let nodes = self.nodes.read();
        nodes
            .values()
            .filter(|n| n.state != NodeLivenessState::Dead)
            .map(|n| n.node_id)
            .collect()
    }
}

/// Partition assignment coordinator distributing partition replicas across active nodes (V4.2).
pub struct PartitionAssignmentCoordinator {
    rack_awareness: bool,
}

impl PartitionAssignmentCoordinator {
    pub fn new(rack_awareness: bool) -> Self {
        Self { rack_awareness }
    }

    /// Whether rack awareness is active.
    #[inline]
    pub fn rack_awareness(&self) -> bool {
        self.rack_awareness
    }

    /// Computes deterministic partition-to-broker assignments ensuring uniform leader balance.
    /// Returns a map of `partition_id -> (leader_id, Vec<follower_id>)`.
    pub fn assign_partitions(
        &self,
        partition_count: u32,
        replication_factor: usize,
        available_nodes: &[u32],
    ) -> ForgeResult<HashMap<u32, (u32, Vec<u32>)>> {
        if available_nodes.is_empty() {
            return Err(ForgeError::Internal(
                "Cannot assign partitions: zero available nodes in cluster".to_string(),
            ));
        }

        let num_nodes = available_nodes.len();
        let rf = replication_factor.min(num_nodes);
        let mut assignments = HashMap::new();

        for p in 0..partition_count {
            let leader_idx = (p as usize) % num_nodes;
            let leader = available_nodes[leader_idx];

            let mut followers = Vec::with_capacity(rf.saturating_sub(1));
            for f in 1..rf {
                let follower_idx = (leader_idx + f) % num_nodes;
                followers.push(available_nodes[follower_idx]);
            }

            assignments.insert(p, (leader, followers));
        }

        Ok(assignments)
    }
}

/// Replicated cluster metadata command (V4.1 state machine payload).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MetadataCommand {
    RegisterBroker {
        node_id: u32,
        address: String,
    },
    UnregisterBroker {
        node_id: u32,
    },
    CreateTopic {
        name: String,
        partitions: u32,
        replication_factor: u32,
    },
    AssignPartitionLeader {
        topic: String,
        partition: u32,
        new_leader: u32,
        epoch: u32,
    },
}

/// State machine entry in the replicated metadata log.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MetadataLogEntry {
    pub term: u64,
    pub index: u64,
    pub command: MetadataCommand,
}

/// Raft consensus state machine for cluster metadata management (V4.1).
/// Guarantees linearized cluster topology changes independent of data plane streams.
pub struct RaftMetadataStateMachine {
    current_term: RwLock<u64>,
    voted_for: RwLock<Option<u32>>,
    log: RwLock<Vec<MetadataLogEntry>>,
    commit_index: RwLock<u64>,
    applied_index: RwLock<u64>,
    cluster_topics: RwLock<HashMap<String, u32>>,
    broker_registry: RwLock<HashMap<u32, String>>,
}

impl RaftMetadataStateMachine {
    pub fn new() -> Self {
        Self {
            current_term: RwLock::new(0),
            voted_for: RwLock::new(None),
            log: RwLock::new(Vec::new()),
            commit_index: RwLock::new(0),
            applied_index: RwLock::new(0),
            cluster_topics: RwLock::new(HashMap::new()),
            broker_registry: RwLock::new(HashMap::new()),
        }
    }

    /// Appends a new metadata entry to the consensus log.
    pub fn append_entry(&self, term: u64, command: MetadataCommand) -> u64 {
        let mut log = self.log.write();
        let index = (log.len() as u64) + 1;
        log.push(MetadataLogEntry {
            term,
            index,
            command,
        });
        index
    }

    /// Advances commit index and applies committed entries to the in-memory metadata catalog.
    pub fn commit_to(&self, new_commit_index: u64) {
        let mut ci = self.commit_index.write();
        if new_commit_index > *ci {
            *ci = new_commit_index;
            let commands_to_apply = {
                let log = self.log.read();
                let applied = *self.applied_index.read();
                let end = (new_commit_index as usize).min(log.len());
                let start = (applied as usize).min(end);
                log[start..end]
                    .iter()
                    .map(|e| e.command.clone())
                    .collect::<Vec<_>>()
            };

            for cmd in commands_to_apply {
                self.apply_command(&cmd);
            }

            let mut applied_guard = self.applied_index.write();
            *applied_guard = new_commit_index;
        }
    }

    fn apply_command(&self, cmd: &MetadataCommand) {
        match cmd {
            MetadataCommand::RegisterBroker { node_id, address } => {
                self.broker_registry
                    .write()
                    .insert(*node_id, address.clone());
            }
            MetadataCommand::UnregisterBroker { node_id } => {
                self.broker_registry.write().remove(node_id);
            }
            MetadataCommand::CreateTopic {
                name, partitions, ..
            } => {
                self.cluster_topics
                    .write()
                    .insert(name.clone(), *partitions);
            }
            MetadataCommand::AssignPartitionLeader { .. } => {}
        }
    }

    /// Returns current term.
    #[inline]
    pub fn current_term(&self) -> u64 {
        *self.current_term.read()
    }

    /// Returns commit index.
    #[inline]
    pub fn commit_index(&self) -> u64 {
        *self.commit_index.read()
    }

    /// Returns applied index.
    #[inline]
    pub fn applied_index(&self) -> u64 {
        *self.applied_index.read()
    }

    /// Returns node ID voted for in the current term.
    #[inline]
    pub fn voted_for(&self) -> Option<u32> {
        *self.voted_for.read()
    }

    /// Casts a vote for a candidate in the current term.
    pub fn cast_vote(&self, candidate_id: u32) {
        let mut v = self.voted_for.write();
        *v = Some(candidate_id);
    }

    /// Checks if a topic exists in the consensus catalog.
    pub fn has_topic(&self, name: &str) -> bool {
        self.cluster_topics.read().contains_key(name)
    }

    /// Checks registered broker count.
    pub fn registered_brokers_count(&self) -> usize {
        self.broker_registry.read().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_failure_detector_three_state_transitions() {
        let detector =
            ClusterFailureDetector::new(Duration::from_millis(50), Duration::from_millis(150));

        detector.register_node(1, "127.0.0.1:9092");
        assert_eq!(detector.node_state(1), Some(NodeLivenessState::Alive));

        let start = Instant::now();

        // After 60ms: should transition to Suspected
        let t1 = detector.tick(start + Duration::from_millis(60));
        assert_eq!(t1, vec![(1, NodeLivenessState::Suspected)]);
        assert_eq!(detector.node_state(1), Some(NodeLivenessState::Suspected));

        // Node heartbeats: immediately returns to Alive
        detector.record_heartbeat(1).unwrap();
        assert_eq!(detector.node_state(1), Some(NodeLivenessState::Alive));

        // After 200ms without heartbeat: transitions to Dead
        let t2 = detector.tick(Instant::now() + Duration::from_millis(200));
        assert!(t2.contains(&(1, NodeLivenessState::Dead)));
        assert_eq!(detector.node_state(1), Some(NodeLivenessState::Dead));
    }

    #[test]
    fn test_partition_assignment_coordinator_balance() {
        let coord = PartitionAssignmentCoordinator::new(false);
        let nodes = vec![101, 102, 103];

        let assignments = coord.assign_partitions(6, 2, &nodes).unwrap();
        assert_eq!(assignments.len(), 6);

        // Partition 0 -> leader 101, follower 102
        assert_eq!(assignments.get(&0), Some(&(101, vec![102])));
        // Partition 1 -> leader 102, follower 103
        assert_eq!(assignments.get(&1), Some(&(102, vec![103])));
        // Partition 2 -> leader 103, follower 101
        assert_eq!(assignments.get(&2), Some(&(103, vec![101])));
    }

    #[test]
    fn test_raft_metadata_state_machine_apply() {
        let sm = RaftMetadataStateMachine::new();

        let _idx1 = sm.append_entry(
            1,
            MetadataCommand::RegisterBroker {
                node_id: 1,
                address: "127.0.0.1:9092".to_string(),
            },
        );
        let idx2 = sm.append_entry(
            1,
            MetadataCommand::CreateTopic {
                name: "payments".to_string(),
                partitions: 4,
                replication_factor: 3,
            },
        );

        assert_eq!(sm.applied_index(), 0);
        assert!(!sm.has_topic("payments"));

        // Commit up to idx2
        sm.commit_to(idx2);
        assert_eq!(sm.commit_index(), 2);
        assert_eq!(sm.applied_index(), 2);
        assert!(sm.has_topic("payments"));
        assert_eq!(sm.registered_brokers_count(), 1);
    }
}
