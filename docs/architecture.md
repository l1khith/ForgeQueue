# ForgeQueue Architecture

ForgeQueue is a high-performance event broker built around partitioned, durable, append-only commit logs. It is designed from first principles with foundational concepts from **Designing Data-Intensive Applications (DDIA)** and **Database Internals**.

```text
                                CLIENTS
                                /     \
                               /       \
                         PRODUCE       FETCH
                            |            |
                            v            v
                     +-------------------------+
                     |      TCP DATA PLANE     |  (Binary Framed Protocol, Port 9092)
                     +------------+------------+
                                  |
                                  v
                           REQUEST ROUTER
                                  |
                                  v
                           PARTITION SHARD
                             /           \
                            v             v
                      LOG ENGINE      PRODUCER STATE
                       /    |               |
                      v     v               v
                  SEGMENTS INDEX        IDEMPOTENCE & DEDUP
                      |       |             |
                      v       v             v
                     STORAGE ENGINE    WATERMARK / COMMIT
                         \            /
                          \          /
                           v        v
                         CONSUMER PROGRESS
                               |
                               v
                        CONSUMER GROUP COORDINATOR

                        CONTROL PLANE (Axum HTTP, Port 3000)
                             |
                +------------+-------------+
                |            |             |
             Metadata      Topics       Metrics
```

---

## The Core Broker Equation

$$\text{Broker} = \text{Network Framing} + \text{Ordering} + \text{Storage} + \text{Replication} + \text{Consumer Progress} + \text{Failure Recovery}$$

Every subsystem maps directly to this equation:

1. **Network Framing**: Strongly versioned binary framing protocol with an incremental 6-state decoder state machine that handles half frames, coalesced frames, and enforces strict bounded memory allocations.
2. **Ordering**: Partitions assign contiguous, strictly monotonic 64-bit offsets ($O_{i+1} = O_i + 1$).
3. **Storage**: Segmented append-only files with sparse offset indexing, IEEE CRC32 data integrity verification, and tail crash recovery.
4. **Replication**: Leader-follower replication with In-Sync Replicas (ISR) and leader epoch fencing (V3).
5. **Consumer Progress**: Consumer group coordinators track monotonic committed progress checkpoints.
6. **Failure Recovery**: Deterministic startup scans that detect torn writes, repair corrupted segment tails, and rebuild sparse indexes.

---

## Data Plane vs Control Plane

ForgeQueue strictly separates high-throughput message I/O from administrative operations:

* **Data Plane (TCP Binary Protocol)**: Handles `PRODUCE`, `FETCH`, `ACK`, `OFFSET_COMMIT`, `OFFSET_FETCH`, and `HEARTBEAT` over persistent TCP streams with zero-copy buffer slicing.
* **Control Plane (Axum HTTP REST & Console)**: Handles administrative APIs (`/api/v1/topics`, `/health`, `/metrics`) and the developer dashboard.

---

## DDIA & Database Internals Foundation

* **Reliability, Scalability, Maintainability (DDIA Ch. 1)**: Partition sharding ensures that independent topics and partitions scale linearly across CPU cores without global lock contention.
* **Storage and Retrieval (DDIA Ch. 3)**: Sequential append-only disk logging with sparse indexes reduces random I/O and maximizes disk bandwidth.
* **Crash Recovery (Database Internals)**: Log tail inspection and verification guarantees atomic recovery without data fabrication.
* **Idempotence & Fencing (DDIA Ch. 8 & 11)**: Producer IDs, sequence numbers, and epochs provide deduplication at the partition boundary and protect against zombie split-brain writes.

---

## Detailed Design Specifications

For exhaustive technical blueprints, refer to:
* [**High-Level Design (HLD)**](file:///c:/Users/ailik/funProjects/rustProjects/rust-axum-server/docs/high-level-design.md): System topology, physics budgets for 10+ GB/s, distributed replication, and consensus.
* [**Low-Level Design (LLD)**](file:///c:/Users/ailik/funProjects/rustProjects/rust-axum-server/docs/low-level-design.md): Detailed crate-by-crate breakdown, structs, method signatures, binary codecs, and invariants across all 6 workspace crates.
