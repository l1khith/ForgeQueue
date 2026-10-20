# Agent Guidelines for ForgeQueue

This repository contains **ForgeQueue**, a distributed, high-performance event-streaming platform written in Rust.

## Architecture & Code Conventions

1. **Multi-Crate Workspace**: All production logic lives in specialized crates under `crates/`:
   - `forgequeue-core`: Core types, records, error codes, producer state.
   - `forgequeue-protocol`: Binary codecs, framing, and wire message definitions.
   - `forgequeue-storage`: Log segments, sparse indexes, partition logs, disk pressure, and compactor.
   - `forgequeue-broker`: Partition routing, consensus state machine, replication, and consumer groups.
   - `forgequeue-client`: Standalone async client SDK.
   - `forgequeue-server`: TCP data plane, Axum HTTP console/API, security, and CLI binaries.
   - `src/lib.rs`: Minimal re-export facade.
2. **Robustness & Invariants**:
   - Zero `.unwrap()` / `.expect()` calls in production code paths. Handle all errors through `ForgeResult` and `ForgeError`.
   - Zero compiler warnings under `cargo check` and `cargo test`.
   - Thread safety, explicit error mapping, and monotonic offset guarantees must be preserved.

## Performance Engineering Skill

For any performance investigation, profiling, performance tuning, benchmark changes, latency/throughput regressions, resource usage, or scaling work:
- Refer to and follow the **[forgequeue-performance-engineering skill](.agents/skills/forgequeue-performance-engineering/SKILL.md)**.
- Document investigations using **[`docs/performance/performance-report-template.md`](docs/performance/performance-report-template.md)**.
- Plan workloads using **[`docs/performance/performance-benchmark-matrix.md`](docs/performance/performance-benchmark-matrix.md)**.

### Performance Policy
Every performance change requires:
- A stated objective/SLO and workload characterization.
- RED (Rate, Errors, Duration) and USE (Utilization, Saturation, Errors) analysis.
- A falsifiable hypothesis and reproducible baseline before making changes.
- Profiling evidence appropriate to the measured bottleneck.
- One controlled change at a time.
- Equal durability, ordering, idempotence, and semantic guarantees in before/after comparisons.
- No unverified performance claims or marketing numbers.
