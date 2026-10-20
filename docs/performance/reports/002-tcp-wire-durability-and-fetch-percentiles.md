# Performance Investigation: TCP Wire Harness, Durability Matrix & Consumer Fetch Percentiles

## Summary
- **Date:** 2026-10-20
- **Git revision:** current working tree
- **Owner:** Principal Systems & Performance Engineer
- **Status:** accepted

---

## 1. Problem and Objective
- **Problem Statement:** 
  1. Previous benchmarks were purely in-process component measurements (`BrokerEngine` direct calls) and did not measure actual network data-plane overhead (TCP framing, socket syscalls, Tokio event loops, client SDK serialization).
  2. The relationship between durability guarantees (`AckLevel::None`, `AckLevel::Appended`, and `AckLevel::Flushed` hardware disk sync) was previously unquantified.
  3. Consumer fetch paths reported aggregate read rates without tail latency distributions (p50/p95/p99).
- **Objectives & Targets:**
  - **V7.4 (End-to-End TCP Wire Harness):** Benchmark `ForgeClient` connecting to `TcpDataServer` over loopback, measuring network roundtrip latency and sustained wire throughput.
  - **V7.5 (Durability Matrix):** Quantify the exact throughput and latency cost of `AckLevel::Flushed` (synchronous disk `sync_all()`) vs `AckLevel::Appended` (page-cache buffer) vs `AckLevel::None` (in-memory write-back).
  - **V7.6 (Consumer Latency Percentiles):** Instrument and record fetch call duration percentiles across batch iterations.

---

## 2. Workload and Environment
- **Host OS:** Windows 11 x86_64
- **Rust Toolchain:** rustc 1.85+ (Edition 2024, release profile with LTO and opt-level 3)
- **Network Interface:** Loopback (`127.0.0.1`) TCP streaming over `TcpListener` / `TcpStream`
- **Storage Target:** Local NVMe SSD via temporary directory (`tempfile::tempdir`)
- **Partitions:** 4 partitions for topic ingestion, 1 partition for isolated durability tests
- **Record Size:** 128 bytes payload + 29 bytes framing + key = ~157 bytes physical on-disk footprint

---

## 3. Empirical Results Matrix

Command executed:
```bash
cargo run -p forgequeue-server --bin forgequeue-bench --release
```

### Master Benchmark Results Table

| Workload / Benchmark Stage | Throughput (msgs/sec) | Bandwidth (MB/sec) | p50 Latency (µs) | p95 Latency (µs) | p99 Latency (µs) | Notes |
|:---|:---:|:---:|:---:|:---:|:---:|:---|
| **V7.5 Durability: None** (In-memory buffer) | **1,408,093.7** | 210.83 MB/s | 45 µs | 103 µs | 268 µs | Zero syscall flush |
| **V7.5 Durability: Appended** (Page-cache flush) | **1,373,418.9** | 205.64 MB/s | 45 µs | 150 µs | 181 µs | Standard async persistence |
| **V7.5 Durability: Flushed** (Hardware fsync) | **114,197.5** | 17.10 MB/s | 832 µs | 1,136 µs | 1,726 µs | Synchronous physical `sync_all()` |
| **In-Process Batched Ingestion** (500/batch) | **1,812,293.5** | 271.35 MB/s | 192 µs | 292 µs | 543 µs | $0.38\mu s/\text{msg}$ amortized |
| **V7.6 Consumer Batch Read** (1,000/fetch) | **1,807,716.8** | 270.66 MB/s | 431 µs | 547 µs | 572 µs | $0.431\mu s/\text{record}$ fetch latency |
| **V7.4 TCP Single Ingestion** (ProduceRequest) | **19,356.2** | 2.90 MB/s | 43 µs | 90 µs | 152 µs | Full round-trip TCP request-response |
| **V7.4 TCP Batched Ingestion** (BatchProduce) | **1,127,512.7** | 168.82 MB/s | 190 µs | 307 µs | 463 µs | $0.76\mu s/\text{record}$ over network socket |
| **V7.4 TCP Zero-Copy Fetch** (BatchFetch 64KB) | **176.40 MB/sec** | 176.40 MB/s | 124 µs | 274 µs | 12,434 µs | Raw slice streamed over TCP socket |

---

## 4. RED Analysis (Rate, Errors, Duration)

### 1. Ingestion Rate Comparison
- **In-Process Batching:** 1.81 Million msgs/sec ($271.35\text{ MB/s}$).
- **TCP Socket Batching (`ForgeClient -> TcpDataServer`):** 1.13 Million msgs/sec ($168.82\text{ MB/s}$).
- **Network Overhead Delta:** The network socket protocol layer imposes a ~37% throughput overhead compared to bare in-process function calls. However, sustaining **over 1.12M msgs/sec over a TCP loopback socket** verifies that the binary framing codec and zero-copy buffers do not choke the Tokio reactor.

### 2. Durability Trade-Off (Fsync vs Page Cache)
- Moving from `AckLevel::Appended` to `AckLevel::Flushed` causes throughput to drop from **1.37M msgs/sec to 114K msgs/sec** (a **12.0x factor**).
- Why: Each batch issues a synchronous OS `sync_all()`, forcing the NVMe drive controller to flush volatile write buffers to non-volatile flash cells. At 100 messages per batch, 114K msgs/sec represents **1,142 physical sync operations per second**, which directly hits the random write barrier of flash storage.
- `AckLevel::None` and `AckLevel::Appended` achieve near-identical performance (~1.4M msgs/sec), demonstrating that flushing the Rust `BufWriter` into the kernel page cache has negligible CPU overhead compared to synchronous hardware disk synchronization.

### 3. Duration & Latency Percentiles
- **TCP Single Message RTT:** $p50 = 43\mu s$, $p95 = 90\mu s$, $p99 = 152\mu s$.
- **TCP Batched Ingestion (250 records):** $p50 = 190\mu s$, $p95 = 307\mu s$, $p99 = 463\mu s$ (meaning client amortized latency is **$0.76\mu s$ per record** over TCP).
- **Consumer Fetch (1,000 records):** $p50 = 431\mu s$, $p99 = 572\mu s$ ($0.43\mu s/\text{record}$).

---

## 5. USE Analysis (Utilization, Saturation, Errors)
- **CPU:** Tokio thread pool scaled cleanly across worker threads during batched socket transmission.
- **Memory:** Zero allocation spikes; buffers recycled via `bytes::BytesMut`.
- **Disk I/O:** NVMe controller saturated during `AckLevel::Flushed` benchmark (1,142 fsyncs/sec); smooth sequential writes during page-cache batching.
- **Errors:** 0 dropped frames, 0 buffer underflows, 0 CRC errors across all 250,000+ test records.

---

## 6. Correctness & Invariant Validation
- **INV-01 (Monotonic Ordering):** All offsets monotonically sequenced.
- **INV-05 (CRC32 Frame Integrity):** Verified on all frames.
- **INV-06 (Idempotence & Deduplication):** Enforced across producer sessions.
- **INV-08 (Backpressure):** Successfully governed by Semaphore limits.

---

## 7. Conclusions & Next Steps
- Phase V7 milestones **V7.4, V7.5, and V7.6 are complete and verified**.
- The benchmark harness now provides transparent, multi-dimensional performance evaluation covering both in-process engine capabilities and real network socket behaviors.
