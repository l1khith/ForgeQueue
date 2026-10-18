# ForgeQueue — Product Vision & Strategic Thesis

**Document Version:** 1.0.0  
**Status:** PROPOSED & UNDER CONTINUOUS VALIDATION  
**Product Category:** High-Performance Distributed Event Streaming Platform  

---

## 1. Product Thesis

> **ForgeQueue is a Rust-native, operationally transparent distributed event-streaming platform designed for dependable storage, predictable resource consumption, and straightforward self-hosted operations.**

### Why ForgeQueue Exists: The Problem Space

Modern data-intensive infrastructure platforms face a sharp divide between complex heavyweight streaming engines and lightweight message queues:

1. **The Heavyweight Tax (Apache Kafka):**
   * Running Kafka requires significant JVM heap tuning, garbage-collection pauses, complex thread pooling, external or KRaft metadata coordination with heavy memory footprints, and opaque operational maintenance.
   * Self-hosting small-to-medium clusters (1–10 nodes) imposes disproportionate memory and operational overhead.
2. **The C++ / Engine Complexity (Redpanda):**
   * While avoiding the JVM via C++ and Seastar, thread-per-core architectures introduce hard affinity requirements, high idle CPU usage, and opaque internal state inspection.
3. **The Traditional Queue Mismatch (RabbitMQ / NATS):**
   * RabbitMQ excels at transient task distribution but struggles with long-term partitioned event retention, offset replay, and multi-gigabyte sequential streaming.

### The Problem ForgeQueue Solves Better

ForgeQueue delivers **predictable, low-latency partitioned streaming with radical operational transparency**:
* **Zero JVM / Zero GC Pauses:** Pure Rust implementation with strict compile-time memory safety, deterministic allocations, and zero runtime garbage collection latency spikes.
* **Deterministic Resource Bounding:** Hard in-flight request limits (bounded semaphores), 4-tier physical disk pressure degradation (`Normal` $\to$ `LowDisk` $\to$ `ReadOnly` $\to$ `WriteRejected`), and predictable memory ceilings.
* **Day-Two Operational Simplicity:** Dual-plane architecture with a built-in single-binary HTTP management console, Prometheus telemetry, and unambiguous crash-recovery semantics.

---

## 2. Target Persona & Initial Workload

### 2.1 Primary User
* **Infrastructure & Platform Engineers** deploying self-hosted, private-cloud, edge, or on-premises event backbones.
* **Backend Systems Developers** building real-time telemetry ingestion, financial auditing trails, or event-driven microservices requiring predictable sub-millisecond tail latency ($p99 \le 1.5\text{ms}$).

### 2.2 Target Workloads
* **Durable Telemetry & Event Ingestion:** Ingesting $100\text{K}\text{ to } 2\text{M+} \text{msgs/sec}$ of structured log or telemetry records with durable append guarantees.
* **Point-in-Time Event Replay:** Consumers rewinding offsets to reprocess events or train machine learning pipelines without modifying broker state.
* **Constrained Node Deployments:** Edge gateways or mid-tier bare-metal instances where reserving 16GB+ of RAM for a broker daemon is unacceptable.

---

## 3. Scope & Explicit Non-Goals

### What ForgeQueue Intentionally Supports
* Durable, partitioned, append-only log storage with crash-consistent recovery.
* Consumer groups with monotonic offset tracking and replay.
* High-throughput RecordBatch wire framing with hardware-accelerated CRC32 checksums.
* High-availability partition replication with In-Sync Replica (ISR) tracking and leader epoch fencing.
* Operational transparency via native HTTP REST APIs, embedded UI dashboard, and Prometheus metrics.

### Explicit Initial Non-Goals (What ForgeQueue Does NOT Support)
1. **Full AMQP / RabbitMQ Transient Queue Semantics:** ForgeQueue does not implement transient destructive pops, routing exchanges, or per-message ACKs initially. It is a partitioned log platform.
2. **Global Two-Phase Commit Distributed Transactions:** While idempotent producer sessions with epoch fencing are enforced, multi-partition atomic transactions are deferred to a later phase.
3. **Mandatory Kubernetes Orchestration:** ForgeQueue must run reliably as a bare-metal binary, systemd service, or Docker container before mandating Kubernetes operator abstractions.
