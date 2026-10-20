# ForgeQueue Performance Benchmark Matrix

Use only cases relevant to the current implementation. Keep durability/ACK semantics equal when comparing throughput or latency.

| Dimension | Cases to consider | Why it matters |
|---|---|---|
| Payload | small / typical / large / mixed | Framing, copying, bandwidth and allocation effects |
| Batch | single-record / moderate / large | Amortized syscalls and request overhead versus added latency/memory |
| Producer concurrency | 1 / moderate / saturation | Parallelism, contention, connection handling |
| Consumer concurrency | 1 / multiple / slow | Fetch throughput, lag and backpressure |
| Partitions | 1 / several / many supported | Parallelism and per-partition overhead |
| Key distribution | uniform / skewed / hot key | Partition imbalance and hot spots |
| Durability | each implemented ACK/flush policy | Makes performance-versus-guarantee trade-offs explicit |
| Cache state | warm / cold or first-read where reproducible | Page-cache sensitivity |
| I/O | memory-only diagnostic / actual persistent log | Separates CPU path from storage path; memory-only is not a durability comparison |
| Load profile | ramp / steady / burst / overload / recovery | Saturation, queueing and recovery behavior |
| Fault case | restart / slow consumer / disk pressure where safe | Reliability and degraded performance |
| Duration | short smoke / repeated statistical runs / soak when needed | Detects startup effects, variance and long-run degradation |

## Reporting rules

- Record Git revision, build profile, command, host, OS/kernel, storage, toolchain, container limits and configuration.
- Check generator saturation and avoid uncontrolled background load.
- Repeat runs and report distributions and variation.
- Record records/sec, bytes/sec, p50/p95/p99 latency, failures, CPU, memory, disk and network measurements where available.
- Validate expected record counts, ordering, duplicates, recovery and bounded memory.
- Never compare different durability semantics as if they are equivalent.
- Store raw outputs and scripts so results can be reproduced.
