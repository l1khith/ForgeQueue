# ForgeQueue Master Invariant Table

This document establishes the non-negotiable invariants governing ForgeQueue. Every implementation change and code review must preserve these invariants.

| Invariant ID | Invariant Statement | Subsystem / Enforcement | DDIA / DB Internals Foundation |
| :--- | :--- | :--- | :--- |
| **INV-01** | **Offset Monotonicity**: Offsets within a partition form a strictly monotonically increasing contiguous 64-bit sequence ($O_{i+1} = O_i + 1$). | `PartitionLog::append` | DDIA Ch. 11 (Ordered Logs), DB Internals (LSN / Log Sequence Numbers) |
| **INV-02** | **Offset Uniqueness**: No two distinct messages within the same partition shall ever share the same offset. | `PartitionLog::append` | DDIA Ch. 6 (Partitioning), DB Internals (Unique Page / Record Addressing) |
| **INV-03** | **Immutable Closed Segments**: Once rotated, historical segment `.log` and `.idx` files are read-only and immutable. Writes only ever occur at the active segment tail. | `Segment` state machine | DB Internals (Immutable SSTables / Append-Only Segments) |
| **INV-04** | **Data Integrity / Zero Corruption Exposure**: Records with invalid CRC32 checksums are rejected on append and never served to consumers. | CRC32 verification on decode and recovery | DB Internals (Page Checksums, Torn-Write Detection) |
| **INV-05** | **Deterministic Crash Recovery**: Crash recovery terminates cleanly at the last uncorrupted record and truncates partial tail writes without inventing records. | `Segment::recover_and_repair` | DDIA Ch. 3 (Crash Recovery), DB Internals (Write-Ahead Logging / Tail Repair) |
| **INV-06** | **Producer Idempotence**: A duplicate sequence number from the same producer ID and epoch is never appended twice to the log. | `ProducerStateManager` | DDIA Ch. 11 (Idempotent Producers / Deduplication) |
| **INV-07** | **Producer Epoch Fencing**: Requests carrying a producer epoch strictly less than the partition's recorded epoch are immediately rejected (`INVALID_PRODUCER_EPOCH`). | `ProducerStateManager` | DDIA Ch. 8 (Fencing Tokens) |
| **INV-08** | **Bounded Memory & Backpressure**: No network buffer, partition write queue, or fetch buffer can grow unbounded. Saturated resources reject or throttle upstream callers. | `Semaphore`, TCP Frame Reader | DDIA Ch. 1 (Reliability & Scalability), DB Internals (Buffer Pool Sizing) |
| **INV-09** | **Consumer Progress Monotonicity**: Committed consumer offsets within a generation never move backward unless explicitly issued via an administrative reset. | `ConsumerGroupCoordinator` | DDIA Ch. 11 (Consumer Offset Management) |
| **INV-10** | **Partition Lock Sharding**: Partition-level state mutations are isolated per partition shard; no global broker lock exists across distinct partitions. | `Topic::partitions` sharded `RwLock` | DDIA Ch. 6 (Partitioning & Scalability) |
| **INV-11** | **Commit Visibility**: Consumers can only read messages up to the partition's validated high watermark (committed position). | `PartitionLog::read` | DDIA Ch. 7 & 9 (Read Committed, Watermarks) |
| **INV-12** | **Explicit Durability Semantics**: Acknowledgement levels (`RECEIVED`, `APPENDED`, `FLUSHED`) strictly reflect actual physical storage state. | Broker produce handler | DB Internals (fsync vs Page Cache Durability) |
| **INV-13** | **Bounded Frame Protocol**: Frames exceeding `MAX_FRAME_SIZE` (16 MB) are rejected during header parsing before allocating payload buffers. | `FrameDecoder` incremental state machine | DDIA Ch. 4 (Encoding & Robust Framing) |
| **INV-14** | **Deterministic Sparse Indexing**: Index entries strictly record true byte offsets in the log file, providing $O(\log N)$ binary search seek bounds. | `SparseOffsetIndex` | DB Internals (Sparse Indexing, Monotonic Key B-Trees) |
| **INV-15** | **Zero Undefined State on Retention**: Requests for offsets older than the earliest retained segment return explicit `OFFSET_OUT_OF_RANGE`. | `PartitionLog::read` | DDIA Ch. 11 (Retention & Log Truncation) |
