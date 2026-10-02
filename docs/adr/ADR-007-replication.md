# ADR-007: Replication Architecture (V3 Roadmap)

## Status
Accepted (Architectural Blueprint for V3)

## Context
A single node partition log satisfies local durability but cannot survive physical hardware failure. Distributed durability requires partition replication across independent broker nodes.

## Decision
1. **Leader-Follower Partition Log Replication**:
   - Each partition assigns one broker as the `Leader` and $N-1$ brokers as `Followers`.
   - The Leader accepts all produce requests, appends locally, and coordinates replication.
2. **In-Sync Replicas (ISR) & Commit Index**:
   - Followers replicate by pulling batches using the native TCP fetch protocol.
   - The Leader tracks follower replica offsets. Replicas within `replica_max_lag_ms` form the active ISR set.
   - The `high_watermark` / commit position advances only when a message has been persisted across the minimum ISR quorum.
3. **Leader Epochs & Fencing**:
   - Every leader election increments a monotonic `leader_epoch: u32`.
   - Stale leaders attempting to append or replicate are fenced immediately upon encountering a higher epoch.

## DDIA & Database Internals Mapping
- **DDIA Ch. 5 (Replication)**: Primary-backup replication with dynamic sync-replica quorums and high-watermark visibility fencing.
