# ForgeQueue — Testing Strategy & Verification Protocol

**Version:** 1.0  
**Last Updated:** 2026-10-11  

---

## 1. Testing Philosophy

ForgeQueue adheres to the testing principles of **Database Internals** and **DDIA**:
1. **Deterministic Verification First**: Every storage invariant (INV-01 through INV-15) must have reproducible, deterministic test assertions.
2. **Crash & Fault Simulation**: Storage components must be explicitly subjected to torn writes, truncated files, CRC corruption, and mid-write crashes.
3. **No Mocks for Storage**: File system tests must execute against actual temporary directory paths (`tempfile::tempdir()`) exercising true OS file handles.
4. **Zero-Panic Policy**: No code path may panic under untrusted input or corrupted disk state.

---

## 2. Test Suite Architecture

```text
tests/
  ├── api_integration_tests.rs   # End-to-end Axum HTTP Control Plane test suite
  └── tcp_integration_tests.rs   # End-to-end Binary TCP Data Plane test suite

src/
  ├── storage/
  │     ├── record.rs            # CRC32 verification, roundtrip codec, bit-flip corruption
  │     ├── index.rs             # Sparse index entry packing, binary search, prefix truncation
  │     ├── segment.rs           # Append, read, tail torn-write recovery, CRC repair
  │     ├── partition_log.rs     # Idempotent producer append, monotonic offset assignment
  │     └── idempotence.rs       # Sequence monotonicity, epoch fencing, duplicate detection
  ├── protocol/
  │     └── codec.rs             # Frame framing, TCP chunk fragmentation, CRC validation
  └── broker/
        ├── topic.rs             # Sharded partitions, FNV-1a hash routing, round-robin
        ├── engine.rs            # Broker publish, batching, polling, backpressure
        └── group.rs             # Consumer group offset commit and checkpoint recovery
```

---

## 3. Current Test Coverage Inventory

| Module | Test Name | Invariant Tested | Description |
|:---|:---|:---:|:---|
| `storage::record` | `test_record_encode_decode_roundtrip` | INV-02 | Verifies field serialization fidelity and CRC32 match. |
| `storage::record` | `test_record_crc_corruption_detection` | INV-05 | Injects byte corruption into serialized payload and verifies CRC error. |
| `storage::index` | `test_index_append_and_binary_search` | INV-03 | Verifies $O(\log N)$ binary search across sparse index positions. |
| `storage::index` | `test_index_truncation` | INV-03 | Verifies clean prefix truncation for crash recovery. |
| `storage::segment` | `test_segment_append_and_read` | INV-01 | Verifies single-segment appends and zero-copy byte reads. |
| `storage::segment` | `test_segment_tail_torn_write_repair` | INV-10 | Appends valid records, appends partial garbage bytes, recovers cleanly. |
| `storage::partition_log` | `test_partition_log_idempotence` | INV-06, INV-07 | Verifies duplicate retry deduplication and out-of-order rejection. |
| `storage::idempotence` | `test_producer_idempotence_and_deduplication` | INV-06, INV-07 | Stale epoch rejection, duplicate sequence deduplication. |
| `protocol::codec` | `test_codec_encode_decode_roundtrip` | INV-01 | Header, flags, correlation ID, body roundtrip. |
| `protocol::codec` | `test_codec_handles_fragmented_tcp_chunks` | Wire Spec | Validates frame state machine reassembly across packet split boundaries. |
| `protocol::codec` | `test_codec_rejects_corrupted_crc` | Wire Spec | Frame trailer CRC failure rejection. |
| `broker::topic` | `test_topic_creation_and_routing` | Partitioning | Keyed FNV-1a deterministic partition assignment and round-robin. |
| `broker::engine` | `test_broker_engine_publish_and_poll` | Pipeline | End-to-end broker publish, poll, and consumer offset advancement. |
| `broker::group` | `test_consumer_group_coordinator_persistence` | Checkpoint | Offset commit and restart recovery from TSV checkpoint log. |
| `tests/api` | `test_axum_api_full_lifecycle` | Control Plane | Exercises all HTTP REST endpoints, duplicate topic collisions, poll loops. |
| `tests/tcp` | `test_tcp_data_plane_end_to_end` | Data Plane | Live socket client-server produce, fetch, idempotence, sequence fencing. |

---

## 4. Required New Tests (Immediate Implementation Plan)

1. **Protocol Message Roundtrips**:
   - `test_produce_request_roundtrip`
   - `test_fetch_request_roundtrip`
   - `test_produce_response_roundtrip`
   - `test_fetch_response_roundtrip`
2. **Storage Index Auto-Rebuild**:
   - `test_segment_rebuilds_missing_index`: Delete the `.idx` file of a populated `.log` segment and verify `Segment::open_or_create` rebuilds the index from the log contents.
3. **Consumer Offset Monotonicity**:
   - `test_consumer_offset_monotonic_enforcement`: Verify that attempting to commit an offset earlier than the currently committed offset is rejected (or handled monotonically).
4. **Partition Log Retention**:
   - `test_partition_log_retention_purge`: Append records across multiple rotated segments, trigger retention cleanup, and verify that oldest segments are unlinked while `earliest_offset` advances.
