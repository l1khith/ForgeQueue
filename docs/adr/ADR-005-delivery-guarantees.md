# ADR-005: Delivery & Durability Guarantees

## Status
Accepted

## Context
Distributed messaging systems often advertise "exactly-once" processing without specifying the boundaries where guarantees apply. ForgeQueue explicitly decouples transport delivery, partition-boundary idempotence, and end-to-end application effects.

## Decision
1. **Producer Idempotence (At Partition Boundary)**:
   - Each producer registers a unique `producer_id: u64` and monotonically increasing `producer_epoch: u32`.
   - Each message in a session carries a zero-based contiguous sequence number: `sequence_number: u64`.
   - The partition shard maintains a `ProducerStateManager`:
     - If `incoming_seq == last_seq`: deduplicated; broker returns existing offset without re-appending.
     - If `incoming_seq == last_seq + 1`: valid; message appended, sequence updated.
     - If `incoming_seq > last_seq + 1`: rejected with `OUT_OF_ORDER_SEQUENCE` (indicates dropped in-flight batch).
     - If `incoming_epoch < last_epoch`: rejected with `INVALID_PRODUCER_EPOCH` (fences stale zombie producers).
2. **Acknowledgement Levels**:
   - `AckLevel::None (0)`: Fire and forget. No guarantee.
   - `AckLevel::Appended (1)`: Written to OS page cache buffer. Survives process crash if OS remains healthy.
   - `AckLevel::Flushed (2)`: Physical storage sync (`fsync`). Survives sudden power failure.
   - `AckLevel::Replicated (3)`: Replicated across quorum of In-Sync Replicas (V3+).

## DDIA & Database Internals Mapping
- **DDIA Ch. 11 (Idempotent Producers)**: Deduplication at the log ingestion boundary transforms at-least-once transport retries into effectively exactly-once partition entry.
- **DDIA Ch. 8 (Fencing Tokens)**: Producer epochs prevent split-brain / zombie producers from interleaving stale data.
