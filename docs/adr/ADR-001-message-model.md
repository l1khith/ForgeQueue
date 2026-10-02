# ADR-001: Message Model

## Status
Accepted

## Context
ForgeQueue is a high-performance event broker designed around durable partitioned append-only logs. A message in ForgeQueue must satisfy two distinct roles:
1. An efficient binary format for high-throughput serialization, transmission over TCP, and zero-copy append to disk.
2. A flexible application abstraction providing opaque payloads, optional partitioning keys, broker-assigned monotonic offsets, deterministic timestamps, and arbitrary key-value headers.

## Problem
Many message brokers enforce schema constraints (e.g., mandatory JSON or Avro) or intertwine internal broker serialization with client-facing formats, causing severe CPU serialization overhead, excessive memory allocation, and tight coupling.

## Constraints
- **Zero Serialization Lock-in**: The broker must treat payloads as opaque bytes.
- **Zero-Copy Memory**: In-flight payloads must avoid heap buffer cloning when moving between network frames, buffer pools, and disk pages.
- **Idempotence Metadata**: The message envelope must preserve producer identification (`producer_id`, `producer_epoch`, `sequence_number`) to enforce exactly-once delivery semantics at the partition boundary.

## Decision
We define the message model with explicit broker metadata, optional headers, and an opaque payload backed by `bytes::Bytes`:
```text
Message {
    offset: u64,
    timestamp_ms: u64,
    producer_id: u64,
    producer_epoch: u32,
    sequence_number: u64,
    key: Option<Bytes>,
    headers: Vec<(String, Bytes)>,
    payload: Bytes,
}
```

## Why This Decision
- Using `bytes::Bytes` leverages atomic reference-counted buffer slicing: network read frames can be partitioned into records without copying payload byte arrays.
- Including `producer_id`, `producer_epoch`, and `sequence_number` directly in the message envelope establishes the basis for producer deduplication and epoch fencing.
- Arbitrary key-value headers allow metadata propagation (e.g., distributed tracing IDs, content-type) without inspecting or modifying opaque application payloads.

## Trade-offs
- Adding 20 bytes of producer identity (`u64 + u32 + u64`) increases minimum envelope wire size from 29 bytes to 49 bytes per message. In batch mode, this is amortized across batches or offset by zero-copy slicing.

## Failure Modes
- **Torn or Corrupt Payloads**: Guarded by an IEEE CRC32 checksum computed across the message body and checked prior to append and during fetch.
- **Outsized Payloads**: Controlled by `MAX_MESSAGE_BYTES` (default 4 MB) enforced at the protocol decoder boundary.

## DDIA & Database Internals Mapping
- **DDIA Ch. 4 (Encoding and Evolution)**: Clean separation between broker framing and application payload encoding; explicit wire protocol versioning.
- **DB Internals (Record Formats)**: Slotted record / variable-length field layout with length-prefixed key, headers, and payload.

## Consequences
- Single-node storage and network protocol layers speak the identical canonical record layout.
- Clients can transmit arbitrary binary payloads (Protobuf, FlatBuffers, JSON, raw bytes).
