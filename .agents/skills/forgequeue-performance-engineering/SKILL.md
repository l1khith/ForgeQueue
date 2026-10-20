---
name: forgequeue-performance-engineering
description: Evidence-driven performance engineering for ForgeQueue. Use when profiling, benchmarking, diagnosing latency or throughput, tuning Rust/Tokio, storage logs, batching, indexes, network I/O, memory, consumer lag, replication, or resource usage. Requires workload characterization, a baseline, a measurable hypothesis, correctness checks, and a reproducible report before accepting optimizations.
---

# ForgeQueue Performance Engineering

## Mission

Improve ForgeQueue's throughput, latency, resource efficiency, and scalability **without weakening correctness, durability, ordering, security, or failure guarantees**.

Treat performance as an evidence-driven investigation, not a search for clever code. Never optimize based only on intuition, source appearance, a single benchmark run, or a headline messages-per-second number.

The governing workflow is:

```text
Problem and SLO
  -> characterize workload
  -> observe service and resource behavior
  -> form competing hypotheses
  -> establish/validate a baseline
  -> profile the suspected bottleneck
  -> change one meaningful variable
  -> run correctness tests
  -> benchmark comparable workloads
  -> compare distributions and resource costs
  -> document decision and keep monitoring
```

Conceptual grounding: the uploaded *Systems Performance: Enterprise and the Cloud*, 2nd Edition knowledge graph. Use the graph's organizing concepts—methodology, workload characterization, RED, USE, latency and percentiles, queueing theory, CPU and off-CPU analysis, memory and page cache, filesystem and disk behavior, network analysis, capacity planning, benchmarking, `perf`, ftrace, and BPF—as a checklist. Do not copy book passages. Apply concepts to the actual code and host environment.

## 1. Always inspect the real repository first

Before proposing or making performance changes:

1. Inspect the current working tree and preserve uncommitted changes.
2. Identify the workspace, crates, runtime, hot paths, storage model, protocol, batching, indexes, producer/consumer paths, metrics, and existing tests/benchmarks.
3. Read current architecture docs, invariants, ADRs, and project-status documents when present.
4. Identify the actual supported OS/toolchain and available profiling tools. Do not assume Linux/BPF tools are present on Windows or other hosts.
5. Run the existing build/tests and existing benchmarks where practical. Record command results rather than assuming they pass.
6. Do not rewrite a module before demonstrating the actual bottleneck or correctness defect.

If the repository's current performance behavior cannot be reproduced, first make the benchmark or diagnostic path reproducible.

## 2. Define the performance problem before measuring

Every investigation must state:

- What user-visible or operational problem is observed?
- Which workload is affected?
- What target matters: throughput, p95/p99 latency, recovery time, CPU per message, memory per connection/partition, storage bandwidth, or another measurable objective?
- Under what durability, replication, and acknowledgement settings?
- What is the current baseline and expected acceptable range?
- What correctness guarantees must not change?

Do not optimize an undefined goal. “Make it faster” is not a sufficient problem statement.

### ForgeQueue workload dimensions

Characterize at least the dimensions relevant to the issue:

- Record and batch size distribution, including small, typical, and large payloads.
- Produce/fetch mix and bytes in/out.
- Producer count, consumer count, connections, in-flight requests, and concurrency.
- Partition count, key distribution, hot-key/skew behavior, and partition ownership.
- Batch size, linger/wait policy, compression and flush/synchronization policy.
- Durability/ACK mode and replication factor/ISR settings if supported.
- Consumer processing speed, fetch size, and commit frequency.
- Retention/index/segment layout and warm versus cold page-cache conditions.
- Host CPU, RAM, storage type/filesystem, kernel, network, container limits, and competing load.
- Steady load, ramping load, bursts, saturation, recovery and restart workloads.

A benchmark must not mix different durability or semantic guarantees and then report the result as a fair comparison.

## 3. Use RED for service behavior and USE for resources

### RED: Rate, Errors, Duration

For request-serving paths, inspect:

- **Rate:** produce/fetch operations and bytes per second.
- **Errors:** protocol rejection, timeout, append/flush failure, retry, overload and internal errors.
- **Duration:** latency distributions for end-to-end request, append, flush, fetch and relevant stages.

Measure histogram distributions and report p50, p90/p95, p99, and p99.9 when sample volume makes them meaningful. Do not infer tail latency from averages.

### USE: Utilization, Saturation, Errors

For each relevant resource, ask:

- **Utilization:** how busy is it?
- **Saturation:** how much work is waiting or queued beyond available capacity?
- **Errors:** are operations failing or degrading?

Investigate the resource classes that exist on the host:

- CPU and scheduler/run queue.
- Memory, allocations, page faults, resident set, page cache, swapping and pressure.
- Filesystem and disk throughput, operations, queue depth, latency and synchronization.
- Network throughput, socket queues, retransmissions, backlog, connection churn and latency.
- Locks, channels, task scheduling, per-partition queues and other internal contention points.

Do not use CPU utilization alone to conclude that the application is CPU-bound. A process can be latency-bound by off-CPU waiting, disk synchronization, lock contention, queueing or network behavior.

## 4. Form hypotheses and use controlled experiments

Before editing performance-sensitive code, write a falsifiable hypothesis. Example:

> Hypothesis: p99 produce latency rises under high concurrency because each record forces a synchronization operation. If group commit is the cause, a controlled batch/flush experiment should reduce synchronization operations per record and improve throughput, while preserving the configured durability acknowledgement contract.

For each hypothesis define:

1. Evidence that motivated it.
2. Competing explanations.
3. A measurement or profile that can distinguish them.
4. The smallest experiment.
5. Expected result if the hypothesis is correct.
6. Results that would falsify it.
7. Correctness tests required before and after the change.

Change one major variable per experiment. Keep all other settings as comparable as practical. Record negative results too.

## 5. Establish a trustworthy benchmark baseline

Use the existing benchmark harness if one exists; improve it rather than automatically creating a competing one.

A useful benchmark suite should separate:

- Microbenchmarks: encoding/decoding, checksum, index lookup, record iteration, allocation/copy costs, and other isolated primitives.
- Component benchmarks: log append, flush/group commit, sparse-index lookup, batch construction, protocol encode/decode, fetch path.
- End-to-end benchmarks: producer -> broker -> storage/ACK and broker -> fetch -> consumer progress.
- Scaling tests: varying concurrency, partitions, connections, producers/consumers and payload sizes.
- Stress tests: increasing load until saturation, bounded overload, slow consumers and resource pressure.
- Recovery tests: restart and log-recovery time at increasing retained-data sizes.

Benchmark controls:

- Use release/optimized builds and record the exact command and Git revision.
- Include warm-up when appropriate; distinguish cold-cache and warm-cache runs.
- Use repeated trials; report sample count and dispersion, not just the best run.
- Record hardware, OS/kernel, filesystem/storage, toolchain, build flags, container CPU/memory limits, configuration, payload distribution and workload generator.
- Avoid running unrelated CPU/disk/network-heavy workloads during measurements, or document them.
- Validate that the load generator is not the bottleneck. Where practical, run it on a separate host and measure client saturation.
- Use ramping load and steady-state windows. Include overload/recovery runs when diagnosing saturation.
- Keep the durability/ACK policy identical in comparisons. If it changes, label that as a semantic trade-off, not a pure performance improvement.
- Sanity-check output: expected record counts, no silent losses, no unexpected duplicates, stable offsets, bounded memory, and successful recovery.
- Do not infer production capacity from a tiny microbenchmark.

Report throughput as both records/sec and bytes/sec. Include p50/p95/p99 latency, error rate, CPU, memory, storage/network metrics, configuration and correctness results.

## 6. Profile the layer that evidence points to

Choose tools based on the hypothesis and available OS:

- CPU hot path: Rust profiling, Linux `perf`/`perf stat`, flame graphs, compiler/build inspection where useful.
- Off-CPU delay, scheduling, run queues and lock contention: thread/task traces, off-CPU tools, `pidstat`, `vmstat`, `sar`, `runqlat`/`runqlen`, ftrace or BPF tools when supported.
- System-call overhead: `strace` or equivalent, used for diagnosis and not as the unqualified final performance benchmark.
- Disk and filesystem behavior: `iostat`, `fio` against a safe dedicated test target, `ioping`, `biolatency`, `biosnoop`, filesystem and synchronization measurements.
- TCP/network behavior: `ss`, `nstat`, `ip`, `iperf`/`netperf`, packet capture or Wireshark when needed.
- Memory pressure and allocations: RSS/working set, allocator profiles, page faults, `pmap`, PSI, NUMA tools where relevant.
- Application-level latency: stage timings and tracing spans that correlate request lifecycle without logging payloads or adding excessive hot-path overhead.

Check privileges, platform support, tool overhead, and whether a tool is appropriate for the host. Do not fabricate profiler findings or imply a tool ran when it did not.

Use lightweight metrics to detect the shape of the issue, then use deeper profiling to explain the cause. Remove or disable intrusive diagnostic overhead for final benchmarks unless explicitly measuring that overhead.

## 7. ForgeQueue-specific performance review areas

Inspect these areas only when they exist in the current implementation or are relevant to the measured issue.

### Protocol and network

- Per-request allocations and payload copies.
- Frame parsing and validation cost.
- Buffer reuse and batching.
- Connection reuse, socket backlog and in-flight limits.
- Encoding/decoding and checksum cost.
- Backpressure across network -> request handling -> partition/storage.

### Producer and append path

- Batch formation and flush/linger trade-offs.
- Per-record vs per-batch overhead.
- Sequence/deduplication-state lookup cost.
- Lock/channel contention and ordering constraints.
- Sync operations per record and group-commit behavior.
- Queue depth and time spent waiting for storage/replication.

### Storage

- Sequential I/O versus random reads.
- Page-cache behavior and write-back.
- Segment size/rollover overhead.
- Sparse-index stride and scan length.
- Index rebuild and startup recovery time.
- Bytes copied, allocation count, checksum and compression costs.
- Disk queueing, IOPS, throughput and sync latency.
- Retention/compaction I/O interference, if implemented.

### Consumer path

- Fetch batch sizes, read patterns and copy costs.
- Consumer processing vs broker delivery rate.
- Current/committed offset handling costs.
- In-flight bytes/records and queue saturation.
- Consumer lag growth and recovery after a slow period.

### Concurrency and scalability

- Per-partition ownership and synchronization.
- Global locks, hot atomics, contended channels and shared indexes.
- Tokio task creation, wakeups, blocking work on async runtime threads, and context switches.
- Partition skew/hot keys.
- Throughput and latency as concurrency increases.
- Contention/coherency penalties when scaling workers/threads.

### Replication and administration

Only if present: replication bandwidth, follower fetch behavior, commit wait, network fan-out, leader-change/recovery cost, metrics cardinality, and monitoring overhead.

Do not assume any of these is a bottleneck before measuring it.

## 8. Apply models carefully

Use models to structure reasoning, not as substitutes for evidence:

- Queueing theory: increased utilization near saturation can sharply increase waiting time; inspect queue lengths and wait times as well as service time.
- Amdahl's Law: speeding up one fraction of the request path has a bounded overall effect if other stages remain unchanged.
- Universal Scalability Law: use it to reason about contention and coordination costs as concurrency increases, with enough quality measurements to support the fit.
- Capacity planning: estimate CPU, memory, disk, network and partition constraints using a characterized workload and explicit headroom.

Do not fit sophisticated scalability models to noisy or inadequate data. State assumptions and confidence.

## 9. Performance optimization guardrails

Every optimization must preserve the relevant correctness contract:

- Record order and offset behavior.
- Producer idempotence/deduplication semantics.
- ACK and durability semantics.
- Consumer progress and replay behavior.
- Replication/commit visibility, if implemented.
- Resource bounds and graceful overload behavior.
- Protocol compatibility and error contracts.

Never obtain an apparent win by silently weakening durability, skipping validation, dropping errors, omitting replication work, using unrealistically small messages, disabling checksums, hiding failed requests, or measuring only the producer's enqueue time instead of completion semantics.

For potentially invasive changes:

1. Add regression tests first.
2. Record a baseline.
3. Change one primary factor.
4. Run correctness tests and failure tests.
5. Rerun the same benchmark matrix.
6. Compare medians/distributions and resource consumption.
7. Revert or reconsider changes with no clear gain or unacceptable trade-offs.
8. Record the decision and limitations.

## 10. Metrics and alerts

Prefer low-overhead, bounded-cardinality metrics.

Expose, where the architecture supports them:

- Produce/fetch request and error rates.
- Records and bytes in/out.
- p50/p95/p99 latency histograms for relevant stages.
- Append and sync latency.
- Batch size and synchronization operations per record.
- Active connections and in-flight requests.
- Per-partition and per-stage queue depth.
- Buffer/memory consumption and backpressure events.
- Log size, segment count, recovery/index rebuild duration.
- Consumer position, committed offset and lag.
- Replication lag, commit delay and leadership transitions when applicable.

Avoid message IDs and unbounded client/user identifiers as metric labels. Metrics should reveal where work is waiting and which resource is saturated.

Use RED for service panels and USE for resource panels. Tie alerts to user-visible SLOs or meaningful exhaustion/failure conditions rather than selecting arbitrary thresholds.

## 11. Required performance investigation report

For each substantial investigation, create or update a report under the repository's existing performance documentation convention; otherwise use `docs/performance/`.

Include:

1. Problem and SLO.
2. Workload description and environment.
3. Current architecture/path exercised.
4. Baseline commands, revision, configuration and raw result locations.
5. RED and USE observations.
6. Hypotheses and why each was accepted/rejected.
7. Profiler/tool output and limitations.
8. Change made and rationale.
9. Before/after table with repetitions, p50/p95/p99, throughput, errors and resource use.
10. Correctness and recovery test results.
11. Trade-offs and regressions.
12. Reproduction commands.
13. Final decision and follow-up questions.

Never fabricate values. Mark unavailable measurements as not measured and failed commands explicitly.

## 12. Definition of done

A performance task is complete only if:

- The original problem is measurable.
- A credible baseline exists.
- The cause is supported by evidence, or the uncertainty is stated.
- The change is justified and scoped.
- Relevant correctness tests pass.
- Before/after benchmarks are comparable and repeatable.
- Resource trade-offs and regressions are reported.
- Documentation and the project progress tracker are updated.

If evidence does not support a performance change, do not change the code just to produce a diff. Improve instrumentation or design the next experiment instead.

## Reference map from the supplied Systems Performance knowledge graph

Use these topics as the investigation path:

- Chapters 1–2: systems-performance framing, workload characterization, methodology, RED/USE, latency, queueing, statistics, and capacity planning.
- Chapters 3–4: OS behavior and observability sources.
- Chapter 5: application hot paths, I/O, buffering, concurrency, syscalls, and off-CPU analysis.
- Chapters 6–7: CPU scheduling/profiling, caches, allocation, working sets, memory pressure and NUMA where relevant.
- Chapters 8–9: filesystem/page-cache effects, sequential versus random I/O, synchronization, disk queueing and I/O benchmarking.
- Chapter 10: TCP, socket queues, network latency, congestion and packet analysis.
- Chapter 11: cloud/container resource constraints and virtualization overhead.
- Chapter 12: benchmark design, workload replay/ramping, sanity checks and statistical comparison.
- Chapters 13–15: `perf`, ftrace and BPF for deeper diagnosis when supported.
- Chapter 16: integrate the entire evidence-based diagnosis workflow.

This mapping is a navigation aid derived from the supplied knowledge graph, not a reproduction of the book. The skill must apply concepts to ForgeQueue's actual implementation and measurements.
