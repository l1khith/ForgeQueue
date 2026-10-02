# ADR-004: Offset Semantics & Consumer Progress

## Status
Accepted

## Context
Offsets in ForgeQueue denote the logical position of a record within a single partition. They represent both the unique immutable identity of a stored record and the watermark of consumer progress.

## Problem
Ambiguous offset models in distributed queues lead to skipped messages, phantom updates, and race conditions during partition rebalances.

## Decision
1. **Partition-Local Monotonicity**: Offsets are 64-bit unsigned integers assigned sequentially by the partition leader upon append: $O_{i+1} = O_i + 1$.
2. **Commit Watermark vs High Watermark**:
   - `high_watermark`: The greatest offset that has satisfied the partition's replication durability requirements.
   - `consumer_committed_offset`: The next offset the consumer expects to read ($last\_processed + 1$).
3. **Monotonic Commits**: Offset commits within a consumer group generation must never move backward unless an explicit administrative seek/reset operation is issued.

## DDIA & Database Internals Mapping
- **DDIA Ch. 11 (Stream Processing & Consumer Offsets)**: Log-based message brokers track progress via consumer position bookmarks rather than destructive per-message acknowledgement queues.
- **DB Internals (LSN & Checkpoints)**: Consumer offset commits mirror database savepoints and checkpoint log markers.
