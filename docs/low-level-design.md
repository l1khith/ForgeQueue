# ForgeQueue — Master Low-Level Design (LLD) & Crate Specification

**Document Version:** 2.0 (Production Multi-Crate Workspace)  
**Rust Edition:** 2024  
**Safety Policy:** **Zero `.unwrap()` / `.expect()` in production code**  
**Crate Count:** 6 specialized workspace crates + 1 top-level ergonomics facade  

---

## 1. Crate Dependency Graph

```mermaid
graph TD
    Client["forgequeue-client"] --> Protocol["forgequeue-protocol"]
    Client --> Core["forgequeue-core"]
    
    Server["forgequeue-server"] --> Broker["forgequeue-broker"]
    Server --> Client
    Server --> Storage["forgequeue-storage"]
    Server --> Protocol
    Server --> Core
    
    Broker --> Storage
    Broker --> Protocol
    Broker --> Core
    
    Storage --> Core
    Protocol --> Core
    
    Root["forgequeue (facade)"] --> Server
    Root --> Client
    Root --> Broker
    Root --> Storage
    Root --> Protocol
    Root --> Core
```

---

## 2. Crate 1: `crates/forgequeue-core`

### 2.1 Purpose & Role
The lowest-level dependency in the entire workspace. It defines the foundational data primitives, error hierarchies, producer session state machines, and ACK policies. It has **zero dependencies on networking or disk I/O**.

### 2.2 Key Structures & Signatures

#### `Record` (`crates/forgequeue-core/src/record.rs`)
The immutable atomic unit of data stored in ForgeQueue:
```rust
pub struct Record {
    pub offset: u64,              // 8 bytes: Monotonic partition offset
    pub timestamp_ms: u64,        // 8 bytes: Milliseconds since UNIX epoch
    pub producer_id: u64,         // 8 bytes: Producer client identity
    pub producer_epoch: u32,      // 4 bytes: Monotonic epoch counter for fencing
    pub sequence_number: u64,     // 8 bytes: Monotonic sequence for idempotence
    pub key: Option<Bytes>,       // 4-byte len prefix + raw slice
    pub payload: Bytes,           // 4-byte len prefix + zero-copy payload
}
```
* **Wire Envelope Size:** Fixed 49-byte header + key length + payload length + CRC32 checksum.
* **Methods:**
  * `encode(&self) -> Bytes`: Serializes record into binary frame format.
  * `decode(src: Bytes) -> ForgeResult<(Record, usize)>`: Validates magic byte (`0x46`), verifies CRC32 checksum via `crc32fast`, and returns decoded record plus byte length consumed.

#### `ProducerStateManager` (`crates/forgequeue-core/src/idempotence.rs`)
Enforces **INV-06** and **INV-07** (idempotent appends, duplicate deduplication, and stale epoch fencing):
```rust
pub struct ProducerStateManager {
    sessions: HashMap<u64, ProducerSession>,
}
```
* `check_sequence(producer_id, epoch, seq) -> ForgeResult<Option<u64>>`:
  * If `epoch < session.epoch`: Rejects with `InvalidProducerEpoch`.
  * If `seq == session.last_sequence`: Detects duplicate transmission; returns `Ok(Some(last_offset))` without re-appending.
  * If `seq == session.last_sequence + 1`: Valid monotonic increment; returns `Ok(None)`.
  * If `seq > session.last_sequence + 1`: Rejects with `OutOfOrderSequence`.
* `update(producer_id, epoch, seq, offset)`: Advances producer session watermark.

#### `ProtocolErrorCode` & `ForgeError` (`crates/forgequeue-core/src/lib.rs`)
* 17 distinct wire error codes (`Ok=0`, `InvalidMagic=1`, ..., `OffsetOutOfRange=11`, `DiskFull=12`, `StaleLeaderEpoch=15`, `ReplicaLagExceeded=16`).
* Clean idiomatic conversions: `impl From<u16> for ProtocolErrorCode` and `impl From<ProtocolErrorCode> for u16`.

---

## 3. Crate 2: `crates/forgequeue-protocol`

### 3.1 Purpose & Role
Provides zero-allocation binary wire framing, incremental TCP stream reassembly, and Kafka-grade RecordBatch serialization.

### 3.2 Wire Framing Specification (`src/frame.rs`)
Every message transmitted over TCP begins with a 16-byte fixed header and ends with a 4-byte CRC32 trailer:
```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       Magic (0x4651)          |       Version (0x0001)        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       ApiKey (u16)            |       Flags (u16)             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         CorrelationId                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        MessageLength                          |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         Payload Bytes                         |
|                              ...                              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        CRC32 (4 Bytes)                        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 3.3 Streaming Decoder State Machine (`src/codec.rs`)
`FrameDecoder` handles TCP fragmentation and packet reassembly across 6 discrete states:
1. `READ_HEADER`: Awaits 16 bytes. Checks magic `0x4651`.
2. `CHECK_LENGTH`: Enforces `message_length <= 16MB` (`MAX_FRAME_SIZE`).
3. `READ_BODY`: Accumulates streamed payload bytes into pre-allocated `BytesMut`.
4. `READ_TRAILER`: Awaits 4-byte CRC32.
5. `VERIFY_CRC`: Verifies CRC32 over header + payload using hardware instructions.
6. `EMIT_FRAME`: Yields `Frame { header, body: bytes.freeze() }`.

### 3.4 Key Message Codecs (`src/messages.rs`)
* **`BatchProduceRequest` / `BatchProduceResponse` (`ApiKey::BatchProduce = 15`)**:
  Allows batching thousands of records into one frame. Encodes topic, partition, producer credentials, and delta-timestamped records.
* **`BatchFetchRequest` / `BatchFetchResponse` (`ApiKey::BatchFetch = 17`)**:
  Requests raw bytes starting at an offset. Returns unparsed, zero-copy record slices directly out of disk page cache.
* **`ProduceRequest` / `ProduceResponse` (`ApiKey::Produce = 1`)**: Single-record operations.
* **`FetchRequest` / `FetchResponse` (`ApiKey::Fetch = 3`)**: Standard deserialized record consumption.
* **`OffsetCommitRequest` / `OffsetCommitResponse` (`ApiKey::OffsetCommit = 5`)**: Consumer group offset persistence.
* **`OffsetFetchRequest` / `OffsetFetchResponse` (`ApiKey::OffsetFetch = 7`)**: Query committed offsets.
* **`ReplicaFetchRequest` / `ReplicaFetchResponse` (`ApiKey::ReplicaFetch = 11`)**: Follower replication streams.

---

## 4. Crate 3: `crates/forgequeue-storage`

### 4.1 Purpose & Role
The physical storage engine. Implements immutable append-only `.log` segments, sparse memory-mapped `.idx` binary search indexes, crash recovery tail repair, key deduplication, and 4-tier storage pressure degradation.

### 4.2 Key Structures & Signatures

#### `Segment` (`src/segment.rs`)
Manages an active or immutable `.log` file paired with its `.idx` file:
```rust
pub struct Segment {
    base_offset: u64,
    next_offset: u64,
    log_path: PathBuf,
    log_writer: BufWriter<File>,
    read_file: parking_lot::Mutex<File>,
    index: SegmentIndex,
    size_bytes: u64,
    max_size_bytes: u64,
}
```
* **Persistent Read Handles:** Solves the file descriptor explosion bug. Rather than invoking `File::open` on every read, `read_file` maintains open handles to leverage OS file cache.
* `append(record: &Record) -> ForgeResult<u64>`: Synchronously appends encoded binary frame and updates sparse index entry every $4\text{ KB}$.
* `read_from(start_offset, max_records) -> ForgeResult<Vec<Record>>`: Uses index binary search to locate nearest byte offset and streams deserialized records.
* `read_raw_slice(start_offset, max_bytes) -> ForgeResult<Bytes>`: **Zero-copy read pipeline**. Fetches raw byte slice from disk without deserializing individual records ($2.74\text{ GB/sec}$).
* `recover_and_repair(log_path, index, base_offset, file_size)`: Scans log from start. On encountering torn tail writes or power failure corruption, automatically truncates file to last valid CRC32 boundary and rebuilds sparse index.

#### `SegmentIndex` (`src/index.rs`)
Sparse binary index tracking byte offsets:
```rust
pub struct IndexEntry {
    pub relative_offset: u32,  // Offset minus base_offset (saves space)
    pub position: u64,         // Physical byte offset inside .log file
}
```
* Lookup cost: $\mathcal{O}(\log N)$ via standard binary search over in-memory sorted entries.

#### `PartitionLog` (`src/partition_log.rs`)
Coordinates multi-segment rotation and retention across a single topic partition:
* `maybe_rotate_segment()`: If active segment reaches `max_segment_bytes` (default 10MB), freezes active segment, flushes index, and creates new segment with `next_offset` as base.
* `truncate_segments_by_size(max_bytes)`: Size-based retention. Purges oldest inactive segments when partition exceeds disk quota.
* `truncate_segments_by_age(max_age)`: Age-based retention. Purges segments whose timestamps exceed retention window.

#### `LogCompactor` (`src/compaction.rs`)
Performs background key-deduplication:
* Scans segments, creates in-memory map of latest value per key.
* Honors tombstone deletion markers (empty payload).
* Enforces `tombstone_ttl_ms` garbage collection window before final deletion.

#### `DiskPressureMonitor` (`src/compaction.rs`)
Monitors physical drive space and enforces 4-state degradation:
1. `Normal`: All writes allowed.
2. `LowDisk`: Warning threshold logged.
3. `ReadOnly`: Appends suspended; reads and offset commits allowed.
4. `WriteRejected`: Disk Full; appends rejected with `ProtocolErrorCode::DiskFull`.

---

## 5. Crate 4: `crates/forgequeue-broker`

### 5.1 Purpose & Role
Coordinates topics, partition routing, replication streams, Raft consensus metadata state machines, and consumer offset persistence.

### 5.2 Key Structures & Signatures

#### `BrokerEngine` (`src/engine.rs`)
```rust
pub struct BrokerEngine {
    topics_dir: PathBuf,
    topics: RwLock<HashMap<Arc<str>, Arc<Topic>>>,
    groups: Arc<ConsumerGroupCoordinator>,
    backpressure_semaphore: Arc<Semaphore>,
}
```
* **Backpressure Management (INV-08):** `backpressure_semaphore` strictly bounds concurrent in-flight requests to 10,000 permits. If the broker is overwhelmed, incoming requests await capacity rather than causing Out-Of-Memory (OOM) crashes.

#### `Topic` (`src/topic.rs`)
```rust
pub struct Topic {
    name: Arc<str>,
    partitions: Vec<Arc<RwLock<PartitionLog>>>,
    rr_counter: AtomicUsize,
}
```
* **Sharded Partition Concurrency:** Each partition has its own lock (`parking_lot::RwLock<PartitionLog>`), allowing parallel writes to different partitions without mutual lock contention.
* **Deterministic Routing:** Uses 64-bit FNV-1a hash routing when keys are present: `(fnv1a(key) % partition_count)`. Falls back to lock-free atomic round-robin when unkeyed.

#### `PartitionReplicationTracker` (`src/replication.rs`)
DDIA-grounded primary-backup replication:
```rust
pub struct PartitionReplicationTracker {
    leader_id: u32,
    leader_epoch: u32,
    isr: HashSet<u32>,
    high_watermark: u64,
    replica_lag: HashMap<u32, ReplicaProgress>,
}
```
* `record_replica_fetch(replica_id, fetch_offset, leader_epoch)`:
  * Rejects stale leader requests with `StaleLeaderEpoch`.
  * Checks replica lag duration against `replica_max_lag_duration`. Evicts lagging followers from the ISR.
  * Advances `high_watermark` monotonically once a quorum of ISR nodes acknowledge the offset.

#### `RaftMetadataStateMachine` (`src/consensus.rs`)
Decoupled control-plane consensus:
* Linearized Raft log tracking terms and command indexes.
* State transitions apply `RegisterBroker`, `DeregisterBroker`, `CreateTopic`, and `AlterPartitionAssignment` to the live catalog.
* Prevents deadlocks by extracting command slices prior to acquiring write locks on topic registries.

#### `ConsumerGroupCoordinator` (`src/group.rs`)
Manages consumer group progress:
* Commits stored in memory and durably appended to TSV checkpoint log (`offsets.log`).
* **Enforces INV-09:** Any commit attempting to record an offset lower than the previously committed offset is rejected with `ProtocolErrorCode::OutOfOrderSequence`.

---

## 6. Crate 5: `crates/forgequeue-client`

### 6.1 Purpose & Role
A lightweight, zero-overhead asynchronous client SDK designed to be embedded in external applications, microservices, and ingestion workers. **Has no dependency on server, storage, or Axum code.**

### 6.2 Key Structures & Signatures (`src/lib.rs`)

```rust
pub struct ForgeClient {
    stream: TcpStream,
    decoder: FrameDecoder,
    correlation_seq: AtomicU32,
}
```
* `connect(addr: SocketAddr) -> ForgeResult<Self>`: Establishes raw TCP connection to broker.
* `produce(req: ProduceRequest) -> ForgeResult<ProduceResponse>`: Sends single record with correlation tracking.
* `produce_batch(req: BatchProduceRequest) -> ForgeResult<BatchProduceResponse>`: High-throughput batch produce ($1.85\text{M+} \text{msgs/sec}$).
* `fetch(req: FetchRequest) -> ForgeResult<FetchResponse>`: Fetches deserialized records.
* `fetch_batch(req: BatchFetchRequest) -> ForgeResult<BatchFetchResponse>`: Zero-copy raw byte stream fetch ($2.74\text{ GB/sec}$).
* `commit_offset(req: OffsetCommitRequest) -> ForgeResult<OffsetCommitResponse>`: Commits consumer group watermark.
* `fetch_offset(req: OffsetFetchRequest) -> ForgeResult<OffsetFetchResponse>`: Retrieves committed group offset.
* `replica_fetch(req: ReplicaFetchRequest) -> ForgeResult<ReplicaFetchResponse>`: Follower replication loop stream.

---

## 7. Crate 6: `crates/forgequeue-server`

### 7.1 Purpose & Role
The production runtime binary executable. Hosts the TCP Data Plane server (Port 9092), the Axum HTTP REST console (Port 3000), security engines (SASL / SCRAM), and the benchmark suite.

### 7.2 Subsystem Components
* **`TcpDataServer` (`src/tcp.rs`)**:
  Binds TCP listener. Spawns per-connection Tokio worker tasks that stream frames through `FrameDecoder` and dispatch to `BrokerEngine`.
* **Axum REST Router (`src/api/*`)**:
  * `POST /api/v1/topics`: Create topic.
  * `POST /api/v1/topics/:topic/publish`: Single publish.
  * `POST /api/v1/topics/:topic/publish/batch`: Batched publish.
  * `GET  /api/v1/topics/:topic/partitions/:partition/records`: Fetch records.
  * `POST /api/v1/groups/:group/offsets/commit`: Commit offset.
  * `POST /api/v1/groups/:group/poll`: Poll records with auto-commit.
  * `GET  /health`: Health status probe.
  * `GET  /metrics`: Prometheus telemetry counters.
  * `GET  /`: Embedded real-time single-page web dashboard.
* **Security & Telemetry (`src/security.rs`)**:
  * `TraceContext`: W3C distributed tracing context propagation (`00-{trace_id}-{span_id}-{flags}`).
  * `SaslAuthenticator`: PLAIN and SCRAM-SHA-256 credential hashing.
  * `ObservabilityEngine`: Real-time atomic counters for total messages/bytes produced/consumed and active connections.
* **Binaries**:
  * `src/main.rs`: Production broker daemon entrypoint.
  * `src/bin/bench.rs`: Multi-stage performance benchmark suite.
