# ForgeQueue Performance Investigation

## Summary
- Date:
- Git revision:
- Owner:
- Status: hypothesis / in progress / measured / accepted / rejected

## Problem and objective
- Observed symptom:
- Target/SLO:
- Relevant correctness/durability guarantees:

## Workload and environment
- Produce/fetch mix:
- Record/batch size distribution:
- Producer/consumer count and concurrency:
- Partitions and key distribution:
- Durability/ACK/replication settings:
- CPU/RAM/storage/filesystem/OS/kernel:
- Runtime/toolchain/build mode:
- Container limits or background load:

## Baseline
- Exact command/configuration:
- Warm-up and trial count:
- Throughput (records/s and bytes/s):
- Latency p50/p95/p99/p99.9 where supported:
- Error rate:
- CPU/memory/disk/network measurements:
- Raw output/artifact links:

## RED observations
- Rate:
- Errors:
- Duration/latency distribution:

## USE observations
| Resource | Utilization | Saturation/waiting | Errors | Evidence |
|---|---|---|---|---|
| CPU/scheduler | | | | |
| Memory/page cache | | | | |
| Filesystem/disk | | | | |
| Network | | | | |
| Locks/queues/runtime | | | | |

## Hypothesis and test
- Hypothesis:
- Competing explanations:
- Measurement/tool:
- Expected result:
- Falsification criteria:

## Change
- Files/functions changed:
- Reason:
- Invariant protected:
- Trade-off:

## After measurements
| Metric | Baseline | After | Difference | Trial count/uncertainty |
|---|---:|---:|---:|---|
| Records/s | | | | |
| Bytes/s | | | | |
| p50 latency | | | | |
| p95 latency | | | | |
| p99 latency | | | | |
| Error rate | | | | |
| CPU | | | | |
| Memory | | | | |
| Disk/network metric | | | | |

## Correctness validation
- Unit/integration tests:
- Failure/recovery tests:
- Record counts/order/duplicate checks:
- Durability/ACK semantics unchanged? How verified?

## Decision
- Accepted/rejected/deferred:
- Why:
- Reproduction instructions:
- Known limitations:
- Next experiment:
