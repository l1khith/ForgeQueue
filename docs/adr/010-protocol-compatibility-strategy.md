# ADR-010: Wire Protocol & Client Compatibility Strategy

* **Status:** APPROVED  
* **Date:** 2026-10-18  
* **Deciders:** Principal Systems Engineer, Platform Lead  

---

## 1. Context & Problem Statement

For an adopter-facing event streaming platform, protocol design dictates client adoption, tooling integration, and operational maintenance. We evaluate three distinct architectural strategies:

* **Strategy A:** Exclusive Native Protocol (Custom framing and binary codec).
* **Strategy B:** Full Apache Kafka Protocol Emulation.
* **Strategy C:** Hybrid Strategy — High-Performance Native Protocol + Documented Kafka Wire Compatibility Gateway.

---

## 2. Decision Matrix

| Evaluation Dimension | Strategy A: Native Only | Strategy B: Full Kafka Clone | Strategy C: Hybrid Layered Protocol (Selected) |
| :--- | :---: | :---: | :---: |
| **Ingestion Performance** | **Maximum ($\ge 1.85\text{M msgs/sec}$)** | Medium (Constrained by legacy Kafka framing & v0-v2 versions) | **Maximum** on native port (`9092`), **High** on Kafka translation port |
| **Client Adoption** | Low (Requires writing bespoke clients in every language) | High (Existing `kafka-python`, `librdkafka` work immediately) | **High** (Standard Kafka clients connect via gateway; Rust SDK uses native) |
| **Protocol Maintenance Burden** | Low (Lean, 18 API keys, clean enum mappings) | Extremely High (60+ API keys, dozens of schema versions) | **Controlled** (Target documented subset: ApiVersions, Metadata, Produce, Fetch) |
| **Zero-Copy Optimization** | Natural & clean (native memory mapping) | Complex (Kafka envelope transformations required) | **Preserved** on storage engine; translation layer handles mapping |

---

## 3. Decision

We adopt **Strategy C (Hybrid Layered Protocol)**:

1. **Native Data Plane (`forgequeue-protocol` & `forgequeue-client`):**
   * Operates as the primary, highest-speed transport layer ($1.85\text{M+} \text{msgs/sec}$, $2.74\text{ GB/sec}$).
   * Features clean, unbloated 16-byte fixed headers, hardware CRC32 checksums, and zero-allocation streaming decoders.
2. **Kafka Wire Compatibility Adapter (`crates/forgequeue-server/src/kafka_compat/`):**
   * Listens on configurable port or auto-detects Kafka magic bytes.
   * Implements the core documented Kafka protocol subset:
     * `ApiVersions (Key 18, v0-v3)`: Handshake and supported API discovery.
     * `Metadata (Key 3, v0-v9)`: Cluster broker discovery, topics, and partition leader assignment.
     * `Produce (Key 0, v2-v8)`: Ingests Kafka `RecordBatch` streams into `BrokerEngine`.
     * `Fetch (Key 1, v4-v11)`: Streams records to standard Kafka consumers.
     * `OffsetCommit (Key 8)` / `OffsetFetch (Key 9)`: Manages consumer group progress.
3. **HTTP REST Plane (Port `3000`):**
   * Accessible by standard HTTP clients (`curl`, Python `requests`, Go, Web UI) for operations and microservices without binary client dependencies.

---

## 4. Consequences

### Positive
* Existing tools (`kcat`, Kafka CLI, Python/Go Kafka libraries) can connect to ForgeQueue clusters out of the box.
* The internal storage engine remains decoupled from Kafka wire quirks, maintaining pure sequential I/O performance.
* High-performance Rust services can use the native SDK (`forgequeue-client`) for maximum throughput.

### Trade-offs & Mitigations
* Requires implementing Kafka request/response codecs for the supported subset.
* *Mitigation:* Explicit conformance tests will validate every supported Kafka API key against real network client invocations.
