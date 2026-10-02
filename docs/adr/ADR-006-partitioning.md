# ADR-006: Partitioning & Sharding Concurrency

## Status
Accepted

## Context
A message broker's scalability is constrained by contention on shared synchronization primitives. A global broker mutex creates a serialization bottleneck that collapses throughput across multi-core systems.

## Decision
1. **Sharded Partition Concurrency**:
   - Each partition log is independently owned and locked (`RwLock<PartitionLog>`).
   - Requests targeting Partition 0 never acquire locks or synchronize against Partition 1.
2. **Deterministic & Extensible Key Partitioning**:
   - `partition = FNV1a(key) % partition_count` for keyed messages.
   - Lock-free atomic round-robin `fetch_add` for keyless messages.
3. **Partition as the Unit of Scalability**:
   - Order guarantees exist strictly within a partition.
   - High partition counts introduce open file descriptors and metadata overhead; partition sizing must be driven by workload benchmarks rather than arbitrary over-provisioning.

## DDIA & Database Internals Mapping
- **DDIA Ch. 6 (Partitioning)**: Hash-based horizontal sharding isolates contention boundaries and enables linear scalability across independent worker cores.
