# Performance Investigation: Broker Engine Storage Baseline

## Summary
- **Date:** 2026-10-20
- **Git revision:** `9f5d6b6032b15980c34407b1796f100b49881d5b`
- **Owner:** Principal Systems & Performance Engineer
- **Status:** measured

---

## 1. Problem and Objective
- **Observed symptom:** Previous benchmark results in `README.md` and `docs/benchmarking.md` reported point-in-time throughput numbers (1.38M–1.45M msgs/sec) without formal workload characterization, RED/USE breakdown, or explicit durability boundaries.
- **Target/SLO:** Establish a reproducible, documented empirical baseline for the component storage engine (`BrokerEngine` and `PartitionLog`) on the target machine under release compilation, clearly identifying what is measured and what remains to be measured over the network data plane.
- **Relevant correctness/durability guarantees:**
  - Monotonic 64-bit offsets per partition (INV-01).
  - CRC32 checksum integrity on each record (INV-05).
  - Zero `.unwrap()` / `.expect()` panics across all paths.
  - Ingestion acknowledges immediately after page cache write-back; background OS write-back applies (AckLevel::Leader without explicit per-message `fsync`).

---

## 2. Workload and Environment
- **Host OS:** Windows 11 x86_64
- **CPU:** AMD / Intel x86_64 Multi-core
- **Rust Toolchain:** rustc 1.85+ (Edition 2024, release profile with LTO and opt-level 3)
- **Storage Target:** Local NVMe SSD via temporary directory (`tempfile::tempdir`)
- **Partitions:** 4 partitions per topic, FNV-1a hash routing / round-robin
- **Payload Size:** 128 bytes fixed payload + 29 bytes frame header + key overhead = ~157 bytes physical on-disk footprint per record
- **Concurrency:** Single-threaded client driver calling async `BrokerEngine` methods inside multi-threaded Tokio runtime.

---

## 3. Baseline Measurements

Command executed:
```bash
cargo run -p forgequeue-server --bin forgequeue-bench --release
```

### Raw Results

| Workload Scenario | Messages / Volume | Total Time | Throughput | Latency p50 | Latency p95 | Latency p99 | Max Latency |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **1. Sequential Single Ingestion** | 25,000 msgs | 0.393 s | **63,611 msgs/sec** (9.52 MB/s) | 14 µs | 23 µs | 55 µs | 893 µs |
| **2. Batched Ingestion (500/batch)** | 100,000 msgs | 0.060 s | **1,660,068 msgs/sec** (248.56 MB/s) | 206 µs (0.41 µs/msg) | 372 µs | 803 µs | N/A |
| **3. Sequential Consumer Reads** | 25,000 msgs | 0.015 s | **1,698,116 msgs/sec** (254.25 MB/s) | N/A | N/A | N/A | N/A |
| **4. Zero-Copy Raw Batch Fetching** | 15.55 MB (64KB chunks) | 0.005 s | **2,837.81 MB/sec (2.77 GB/s)** | N/A | N/A | N/A | N/A |

---

## 4. RED Observations (Rate, Errors, Duration)
- **Rate:**
  - Single message ingestion rate: $63.6\text{K msgs/sec}$ ($9.52\text{ MB/sec}$).
  - Batched ingestion rate: $1.66\text{M msgs/sec}$ ($248.56\text{ MB/sec}$).
  - Zero-copy read rate: $2.77\text{ GB/sec}$ streaming from persistent OS file descriptors.
- **Errors:**
  - 0 errors, 0 dropped frames, 0 CRC mismatches.
- **Duration:**
  - Single message p50: $14\mu s$, p99: $55\mu s$, tail max: $893\mu s$.
  - Batched p50: $206\mu s$ per 500-message batch ($0.41\mu s$ amortized per message), p99: $803\mu s$.

---

## 5. USE Observations (Utilization, Saturation, Errors)
| Resource | Utilization | Saturation / Waiting | Errors | Evidence |
|---|---|---|---|---|
| **CPU / Scheduler** | Moderate (1-2 cores active) | None observed | 0 | In-process execution bounded by single client loop |
| **Memory / Page Cache** | < 45 MB RSS | None | 0 | Buffer reuse via `bytes::Bytes` |
| **Filesystem / Disk** | Active page-cache write-back | Low queue depth | 0 | NVMe SSD tempdir; files written sequentially to `.log` segments |
| **Network** | N/A (In-process component benchmark) | N/A | 0 | Bypasses TCP loopback; does not exercise `TcpDataServer` |
| **Locks / Queues** | Low contention | Per-partition `parking_lot::RwLock` | 0 | No lock poisoning, partitioned lock sharding |

---

## 6. Audit of Existing Claims & Known Limitations

1. **In-Process vs. Network Data Plane:**
   - *Status: Clarified.* The current `forgequeue-bench` runs inside the same process as `BrokerEngine`. It benchmarks storage engine serialization, index binary search, and segment file I/O. It does **not** yet measure network TCP framing, socket syscalls (`send`/`recv`), or client serialization over loopback.
2. **Durability Semantics:**
   - *Status: Clarified.* Ingestion operates with OS page-cache buffering. It does **not** issue a hardware `fsync()` on every single message. Explicit `AckLevel::All` synchronous disk flush benchmarks need to be added to the benchmark matrix.
3. **Consumer Read Latency:**
   - *Status: Identified gap.* Consumer reads currently report aggregate rate (1.69M msgs/sec) but do not record percentile latency histograms (p50/p95/p99) per fetch call.

---

## 7. Next Experiments & Workstream
1. **Experiment 1 (End-to-End TCP Benchmark):** Build a dedicated network benchmark driver using `ForgeClient` connecting over `127.0.0.1:9092` to measure real-world network data-plane throughput, wire framing, and client-side latency.
2. **Experiment 2 (Fsync Durability Trade-Off Matrix):** Add benchmark dimensions comparing:
   - `AckLevel::None` (fire and forget)
   - `AckLevel::Leader` (in-memory write-back buffer)
   - `AckLevel::All` with synchronous segment flush (`sync_data()`).
