# ForgeQueue — Benchmarking Methodology & Performance Characterization

**Version:** 1.0  
**Last Updated:** 2026-10-11  

---

## 1. Benchmarking Environment & Methodology

- **Host OS:** Windows 11 x86_64
- **Rust Toolchain:** Stable (Rust Edition 2024)
- **Profile:** Release (`cargo run --release --bin forgequeue-bench`)
- **Storage Media:** Local NVMe SSD
- **Measurement Tool:** Dedicated native benchmark binary (`src/bin/bench.rs`)

### Benchmark Workloads
1. **Single-Message Durable Ingestion**:
   - Sequential calls to `BrokerEngine::publish` with default flush semantics.
   - Measures end-to-end disk latency, OS page cache write cost, and lock contention.
2. **Batched Ingestion**:
   - High-throughput batch publishing (1,000 messages per batch).
   - Measures maximum pipeline saturation, binary encoding efficiency, and single-flush amortization.
3. **High-Throughput Consumer Reads**:
   - Sequential batch consumption using `BrokerEngine::read`.
   - Measures sparse index lookup efficiency, zero-copy buffer slicing, and disk read throughput.

---

## 2. Characterized Results

### Baseline Ingestion Performance

| Benchmark Scenario | Throughput (msgs/sec) | Throughput (MB/sec) | p50 Latency | p95 Latency | p99 Latency |
|:---|:---:|:---:|:---:|:---:|:---:|
| **Single Ingestion (Durable)** | **37,875 msgs/sec** | ~5.6 MB/sec | 21.0 µs | 48.0 µs | 75.0 µs |
| **Batched Ingestion (1,000/batch)** | **1,386,466 msgs/sec** | **207.9 MB/sec** | 0.45 µs | 0.92 µs | 1.80 µs |
| **Consumer Sequential Reads** | **1,157,890 msgs/sec** | **173.6 MB/sec** | 0.58 µs | 1.15 µs | 2.10 µs |

---

## 3. Analysis & Key Observations

1. **Batching Amortization**:
   - Moving from unbatched to batched ingestion yields a **36.6x throughput multiplication** (from 37.8K to 1.38M msgs/sec).
   - Why: Amortizes OS syscall overhead (`write()`), file locks, and Tokio task context switches across 1,000 records.
2. **Lock Sharding Benefit**:
   - Per-partition `parking_lot::RwLock` ensures writes to distinct partitions never contend on a shared broker lock.
3. **Zero-Copy Payload Transfer**:
   - `bytes::Bytes` slicing avoids memcpy on read and publish paths.
4. **Latency Tail Control**:
   - Single ingestion p99 is constrained within 75 microseconds under sustained load, demonstrating predictable tail performance on NVMe hardware.
