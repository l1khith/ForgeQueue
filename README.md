# ForgeQueue

> High-performance persistent, sharded, append-only message broker written from scratch in Rust.

```text
                    Producers
                 /      |      \
                /       |       \
               ▼        ▼        ▼
        ┌─────────────────────────────┐
        │         ForgeQueue          │
        │                             │
        │  Topics & Sharded Partitions│
        │  Append-Only Commit Logs    │
        │  Monotonic 64-bit Offsets   │
        │  CRC32 Frame Integrity      │
        │  Binary Search Sparse Index │
        │  Consumer Group Offsets     │
        │  Backpressure Semaphore     │
        │  Axum REST & Polling Engine │
        └──────────────┬──────────────┘
                       │
             ┌─────────┼─────────┐
             ▼         ▼         ▼
         Consumer A Consumer B Consumer C
```

---

## ⚡ Performance Highlights & Engineering

Performance investigations and optimizations follow the evidence-driven [ForgeQueue Performance Engineering Skill](.agents/skills/forgequeue-performance-engineering/SKILL.md). See [`docs/performance/performance-benchmark-matrix.md`](docs/performance/performance-benchmark-matrix.md) and [`docs/benchmarking.md`](docs/benchmarking.md) for methodology.

Tested with `cargo run -p forgequeue-server --bin forgequeue-bench --release`:

```text
+----------------------------------------------------------------------+
|                         BENCHMARK RESULTS                            |
+--------------------------+--------------------+----------------------+
| Metric                   | Ingestion (Single) | Ingestion (Batched)  |
+--------------------------+--------------------+----------------------+
| Messages Processed       | 25,000             | 100,000              |
| Total Elapsed Time       | 0.736 s            | 0.069 s              |
| Throughput (msgs/sec)    | 33,974.7           | 1,451,220.8          |
| Throughput (MB/sec)      | 5.09               | 217.29               |
| p50 Latency              | 25 µs              | 241 µs (0.48 µs/msg) |
| p95 Latency              | 57 µs              | 410 µs               |
| p99 Latency              | 92 µs              | 870 µs               |
| Consumer Read Throughput | -                  | 1,419,664.1 msgs/sec |
+--------------------------+--------------------+----------------------+
```

* **Batched Ingestion**: Over **1.45 Million msgs/sec** with sustained write speeds of **217 MB/sec** (in-memory write-back buffer).
* **p50 Latency**: **25 microseconds** for single sequential fsync appends; **0.48 microseconds/message** for batching.
* **Consumer Sequential Reads**: Over **1.41 Million msgs/sec** directly parsed from disk segments; **2.74 GB/sec** zero-copy raw slice streaming.

---

## 🏗 Architecture & Workspace Layout

The repository is structured as a high-performance multi-crate Cargo workspace under `crates/`:

### 1. Storage Engine (`crates/forgequeue-storage/`)

* **Binary Frame Layout**:
  ```text
  [frame_len: u32]
  [magic_byte: u8 (0x46 'F')]
  [crc32: u32]
  [offset: u64]
  [timestamp_ms: u64]
  [key_len: u32]
  [key: bytes]
  [payload_len: u32]
  [payload: bytes]
  ```
* **Binary Search Index (`.index`)**:
  Contiguous 16-byte packed entries `[offset: u64, position: u64]`. Yields $O(\log N)$ seeks without random disk head travel.
* **Segment Rotation**:
  Segments automatically rotate once they reach `max_segment_size` (e.g. 10MB default), archiving sealed segments and instantiating a new segment named after its base offset:
  `00000000000000000000.log`, `00000000000000100000.log`, etc.
* **Crash Recovery & Checkpointing**:
  On startup, segments scan valid records up to EOF, verify IEEE CRC32 checksums, and rebuild or recover index pointers automatically.

### 2. Broker Core (`crates/forgequeue-broker/`)

* **Sharded Partition Concurrency**:
  Each topic partitions state into independent `RwLock<PartitionLog>` instances. Writing to partition 0 never contends with partition 1.
* **Deterministic Routing**:
  FNV-1a 64-bit hashing for keyed messages (`hash(key) % partition_count`), and round-robin fallback for keyless messages.
* **Consumer Groups**:
  Durable offset checkpoint log (`consumer_offsets/offsets.log`) with atomic in-memory index. Supports explicit commit and auto-advancing consumer group poll.

### 3. Server, TCP Data Plane & HTTP API (`crates/forgequeue-server/`)

* `POST /api/v1/topics` — Create new topic with configurable partition count
* `GET /api/v1/topics` — List topic metadata and offset watermarks
* `POST /api/v1/topics/:topic/publish` — Publish single message (key, payload, optional partition)
* `POST /api/v1/topics/:topic/publish/batch` — High-throughput batch publishing
* `GET /api/v1/topics/:topic/partitions/:partition/messages?offset=X&limit=Y` — Read partition messages
* `POST /api/v1/consumer-groups/:group/offsets/commit` — Commit consumed offsets
* `GET /api/v1/consumer-groups/:group/offsets` — Fetch committed group offsets
* `POST /api/v1/consumer-groups/:group/poll` — Auto-advancing consumer poll
* `GET /health` & `GET /metrics` — Broker health and statistics

---

## 🛡 Strict Rust Idioms & Zero Anti-Patterns

1. **Zero `.unwrap()` Calls**:
   The entire codebase contains 0 instances of `.unwrap()`, `.expect()`, or panics. All errors are unified under `ForgeError` and mapped to HTTP status codes with Axum's `IntoResponse`.
2. **Zero Unnecessary Heap Copies**:
   - `bytes::Bytes` is used for payloads and keys, enabling $O(1)$ zero-copy slicing and reference counting.
   - `Arc<str>` is used for topic names and consumer group IDs, avoiding `String` allocations on every request.
3. **No Accidental Allocations in Hot Paths**:
   - Capacity planning via `Vec::with_capacity` in batch ingestion, index recovery, and reading.
   - Contiguous memory layout for index entries for L1/L2 CPU cache locality.
4. **No Giant Global Locks**:
   - Independent lock granularity per partition.
   - Lock critical sections are minimal and never held across async boundaries or I/O.
5. **No Async Blocking Hazards**:
   - Disk operations run inside `tokio::task::spawn_blocking` to avoid stalling Tokio's worker threads.
   - Backpressure enforced via bounded `tokio::sync::Semaphore`.

---

## 🚀 Running ForgeQueue

### Run the Server
```bash
cargo run --release
```
Server launches on `http://127.0.0.1:3000`.

### Run All Tests
```bash
cargo test
```

### Run Performance Benchmarks
```bash
cargo run --release --bin forgequeue-bench
```
