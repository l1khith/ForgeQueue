# ForgeQueue Binary Wire Protocol Specification

## 1. Frame Layout

All communication on the TCP data plane uses explicit binary framing. Numbers are encoded in **big-endian (network byte order)**.

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          Magic (0x4651)       |        Protocol Version       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|           API Key             |             Flags             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Correlation ID                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Message Length                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
|                        Body (Length Bytes)                    |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                            CRC32                              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### Fixed Header Fields (16 bytes):
- **Magic Byte (2 bytes)**: Fixed `0x4651` ('FQ').
- **Protocol Version (2 bytes)**: Version identifier (currently `1`).
- **API Key (2 bytes)**: Operation code:
  - `1`: `Produce`
  - `2`: `Fetch`
  - `3`: `OffsetCommit`
  - `4`: `OffsetFetch`
  - `5`: `Heartbeat`
- **Flags (2 bytes)**: Bitmask for frame options (compression, tracing).
- **Correlation ID (4 bytes)**: Request-response matching identifier.
- **Message Length (4 bytes)**: Unsigned 32-bit length of the body payload (maximum 16 MB).

### Trailer:
- **CRC32 (4 bytes)**: IEEE 802.3 CRC32 computed across header + body.

---

## 2. API Commands

### ProduceRequest (`API Key = 1`)
- `topic`: length-prefixed string
- `partition`: u32
- `ack_level`: u8 (`0` = None, `1` = Appended, `2` = Flushed, `3` = Replicated)
- `producer_id`: u64
- `producer_epoch`: u32
- `sequence_number`: u64
- `key`: optional length-prefixed bytes
- `payload`: length-prefixed bytes

### ProduceResponse
- `status_code`: u16
- `offset`: u64
- `timestamp_ms`: u64

### FetchRequest (`API Key = 2`)
- `topic`: length-prefixed string
- `partition`: u32
- `offset`: u64
- `max_bytes`: u32

### FetchResponse
- `status_code`: u16
- `high_watermark`: u64
- `records`: encoded record batch

---

## 3. Incremental State Machine Decoder

The TCP decoder implements an incremental state machine handling fragmented packets, coalesced frames, and bounded memory:

```text
[READ_HEADER (16 bytes)]
       ↓
[VALIDATE_LENGTH (Assert length <= 16 MB)]
       ↓
[READ_BODY (Accumulate frame body)]
       ↓
[VERIFY_CRC (Compute IEEE CRC32)]
       ↓
[DECODE_COMMAND]
       ↓
[DISPATCH_TO_PARTITION]
```
