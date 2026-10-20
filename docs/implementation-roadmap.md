# ForgeQueue — Implementation Roadmap & Phase-Gate Tracker

**Version:** 1.0  
**Last Updated:** 2026-10-11  

---

## 1. Phase-Gate Progression Matrix

```text
  [V0: Single-Partition Log]      ✅ VERIFIED COMPLETE
              │
  [V1: Multi-Partition Broker]    ✅ VERIFIED COMPLETE
              │
  [V2: Consumer Group & Protocol] ✅ VERIFIED COMPLETE
              │
  [V3: Partition Replication]     ✅ VERIFIED COMPLETE
              │
  [V4: Consensus & Metadata]      ✅ VERIFIED COMPLETE
              │
  [V5: Compaction & Hardening]    ✅ VERIFIED COMPLETE
              │
  [V6: Production Operability]    ✅ VERIFIED COMPLETE
              │
  [V7: Performance Engineering]   ✅ VERIFIED COMPLETE
```

---

## 2. Phase Details & Gate Criteria

### Phase V0: Single-Partition Log Engine
**Goal:** Deterministic, durable, append-only log with sparse indexing and crash recovery.
- [x] **V0.1:** Record envelope format (magic byte, CRC32, timestamps, key/payload bytes).
- [x] **V0.2:** Sparse index format (packed 16-byte `[offset: u64, position: u64]` entries with binary search).
- [x] **V0.3:** Segment lifecycle (open, append, boundary checks, flush, sync_all).
- [x] **V0.4:** Crash recovery (prefix validation, tail torn write truncation, empty index auto-rebuild).
- [x] **V0.5:** Producer state manager (epoch fencing, sequence monotonicity, duplicate detection).
- **Gate Status:** **PASSED & VERIFIED** (all 8 unit tests in `src/storage` passing).

---

### Phase V1: Multi-Partition Local Broker Engine
**Goal:** Concurrent partition management, hash routing, backpressure, and local storage retention.
- [x] **V1.1:** Sharded topic structure (`Topic` owning `Vec<Arc<RwLock<PartitionLog>>>`).
- [x] **V1.2:** Key partitioning (64-bit FNV-1a hashing with atomic round-robin fallback).
- [x] **V1.3:** Concurrency & task separation (`tokio::task::spawn_blocking` pool for all disk operations).
- [x] **V1.4:** Inflight backpressure (`tokio::sync::Semaphore` bounding concurrent writes).
- [x] **V1.5:** Multi-segment rotation (`PartitionLog::maybe_rotate_segment`).
- [x] **V1.6:** Segment retention cleaner (age-based `retention_ms` and size-based `retention_bytes` purging oldest inactive segments).
- [x] **V1.7:** Index regeneration test (verifying index recovery when `.idx` file is missing or wiped).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V1 criteria verified by unit tests).

---

### Phase V2: Binary TCP Protocol & Consumer Group Data Plane
**Goal:** Custom binary wire protocol, async TCP framing, and end-to-end client/server data plane.
- [x] **V2.1:** Wire framing specification (16-byte fixed header: Magic 0x4651, version, api_key, flags, correlation_id, length; CRC32 trailer).
- [x] **V2.2:** Streaming frame decoder (`FrameDecoder` state machine handling TCP fragmentation and reassembly).
- [x] **V2.3:** Core binary messages (`ProduceRequest/Response`, `FetchRequest/Response` with AckLevel).
- [x] **V2.4:** TCP server (`TcpDataServer` with per-connection async worker dispatch).
- [x] **V2.5:** Async client SDK (`ForgeClient`).
- [x] **V2.6:** Wire error semantics refactoring (`ForgeError::Protocol` mapping, idiomatic `From<u16>` error conversions).
- [x] **V2.7:** TCP response header correction (`ProduceResponse` / `FetchResponse` ApiKeys in outgoing frames).
- [x] **V2.8:** TCP Consumer Group commands (`OffsetCommit` and `OffsetFetch` over TCP data plane).
- [x] **V2.9:** Consumer offset monotonic progress enforcement (INV-09).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V2 criteria verified by unit and integration tests).

---

### Phase V3: High-Availability Partition Replication
**Goal:** DDIA-grounded primary-backup partition replication with In-Sync Replica (ISR) tracking.
- [x] **V3.1:** Primary-follower replication protocol (`ReplicaFetch` stream over TCP data plane).
- [x] **V3.2:** High-watermark commit progression (advancing commit offset only once acknowledged by quorum of ISR).
- [x] **V3.3:** Dynamic ISR membership management based on heartbeat and replica lag (`replica_max_lag_duration`).
- [x] **V3.4:** Leader epoch tracking and stale-leader fencing on failover (`stale_leader_epoch_fencing`).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V3 criteria verified by unit and integration tests).

---

### Phase V4: Cluster Metadata & Consensus Control Plane
**Goal:** Separate data-plane streaming from control-plane topology and leader election.
- [x] **V4.1:** Raft consensus state machine for cluster metadata (`RaftMetadataStateMachine`).
- [x] **V4.2:** Topic and partition assignment coordinator (`PartitionAssignmentCoordinator`).
- [x] **V4.3:** Node failure detection (`ALIVE`, `SUSPECTED`, `DEAD` heartbeats via `ClusterFailureDetector`).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V4 criteria verified by unit tests).

---

### Phase V5: Compaction & Storage Hardening
**Goal:** Key-deduplicated log retention and failure recovery under adverse storage conditions.
- [x] **V5.1:** Key-based log cleaner (background compaction retaining latest value per key via `LogCompactor`).
- [x] **V5.2:** Tombstone marker semantics and GC window (`tombstone_ttl_ms`).
- [x] **V5.3:** Multi-segment compactor rewriting clean segments side-by-side (`compact_records`).
- [x] **V5.4:** Disk pressure monitor (4-state degradation: `Normal`, `LowDisk`, `ReadOnly`, `WriteRejected` via `DiskPressureMonitor`).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V5 criteria verified by unit tests).

---

### Phase V6: Observability, Security & Production Polish
**Goal:** Enterprise readiness, metrics instrumentation, and secure communications.
- [x] **V6.1:** Distributed span and tracing context (`TraceContext` with W3C header format).
- [x] **V6.2:** TLS transport encryption abstraction and active connection counters (`ObservabilityEngine`, `TlsMode`).
- [x] **V6.3:** SASL / SCRAM mutual authentication credentials engine (`SaslAuthenticator` supporting PLAIN & SCRAM-SHA-256).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V6 criteria verified by unit tests).

---

### Phase V7: Evidence-Driven Performance Engineering
**Goal:** Formalize performance engineering using Systems Performance methodology, RED/USE analysis, reproducible baselines, and end-to-end benchmarking without weakening correctness.
- [x] **V7.1:** Performance engineering skill integration (`.agents/skills/forgequeue-performance-engineering/SKILL.md`).
- [x] **V7.2:** Performance benchmark matrix and investigation report templates (`docs/performance/`).
- [x] **V7.3:** Component baseline characterization (`docs/performance/reports/001-broker-engine-storage-baseline.md`).
- [x] **V7.4:** End-to-end TCP wire benchmark harness (benchmarking `ForgeClient` -> `TcpDataServer` over loopback: 1.13M msgs/s batched over TCP).
- [x] **V7.5:** Durability & fsync trade-off matrix (`AckLevel::None` vs `AckLevel::Appended` vs `AckLevel::Flushed` hardware disk sync).
- [x] **V7.6:** Consumer read latency percentile tracking (recording p50/p95/p99 on fetch paths: $p50 = 431\mu s$ for 1,000 records).
- **Gate Status:** **PASSED & VERIFIED COMPLETE** (100% of Phase V7 criteria verified by empirical benchmarks and report `002`).

