# ADR-002: Binary Protocol & Incremental Framing Decoder

## Status
Accepted

## Context
High-throughput message brokers cannot rely on HTTP/1.1 or HTTP/2 textual / chunked framing on the data path due to header parsing overhead, connection allocation costs, and lack of fine-grained TCP flow control. ForgeQueue requires a custom, strongly versioned binary protocol for its data plane.

## Problem
TCP is an unformatted streaming byte transport. A single `read()` call may deliver a partial frame, multiple coalesced frames, a frame header without body, or corrupted bytes. Naive decoders allocate unbounded memory or crash on fragmented packets.

## Constraints
- Explicit magic bytes (`0x4651` = 'FQ') and protocol versioning.
- Strict length validation before allocating any buffer to prevent denial-of-service via corrupted length fields.
- Incremental state machine decoder that pauses safely when bytes are incomplete and resumes without backtracking.

## Decision
We implement a custom binary framing protocol and an incremental 6-state decoder state machine:
```text
State Transitions:
[READ_HEADER (8 bytes: Magic u16, Version u16, ApiKey u16, Flags u16)]
    ↓
[VALIDATE_LENGTH (Read 4-byte frame_len, assert <= 16 MB)]
    ↓
[READ_BODY (Accumulate frame_len bytes in bounded buffer)]
    ↓
[VERIFY_CRC (Compute and compare CRC32)]
    ↓
[DECODE_REQUEST (Deserialize typed command)]
    ↓
[DISPATCH (Route to partition shard)]
```

## Why This Decision
- Bounded pre-allocation: Frames declaring `frame_len > 16 MB` are immediately rejected with `FRAME_TOO_LARGE` before any heap allocation occurs.
- State preservation across chunk boundaries: Zero buffer copying when TCP chunks arrive fragmented.
- Clear separation between the custom TCP data plane (ports 9092+) and the Axum HTTP admin plane (port 3000).

## Trade-offs
- Writing custom TCP clients is required for native binary transport, while HTTP clients require only standard REST tooling. (We provide a native Rust client in `src/server/client.rs` alongside the Axum admin API).

## Failure Modes
- Connection reset mid-frame: Discard partial state and free bounded connection buffers.
- Magic byte mismatch: Connection immediately terminated with `INVALID_MAGIC`.

## DDIA & Database Internals Mapping
- **DDIA Ch. 4 (Data Encoding)**: Versioned binary protocols outperform general-purpose text serialization by up to 2 orders of magnitude in CPU utilization and bandwidth.
- **DB Internals (Communication Protocols)**: Explicit binary protocol frames mirroring database network protocols (PostgreSQL, MySQL, Cassandra CQL).
