# ForgeQueue Storage Engine Specification

## 1. Physical Layout

Each topic partition is represented on disk as an isolated directory:
```text
data/
└── topics/
    └── <topic_name>/
        ├── partition-0/
        │   ├── 00000000000000000000.log
        │   ├── 00000000000000000000.idx
        │   ├── 00000000001000000000.log
        │   └── 00000000001000000000.idx
        └── partition-1/
            └── ...
```

---

## 2. Record On-Disk Format

Every record inside a `.log` segment file is binary framed:

```text
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Frame Length (4B)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   Magic (0x46)  |                 CRC32 (4B)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Offset (8B)                          |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Timestamp MS (8B)                       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Producer ID (8B)                        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       Producer Epoch (4B)     |     Sequence Number (8B)      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         Key Length (4B)                       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        Key Bytes (...)                        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Payload Length (4B)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Payload Bytes (...)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

---

## 3. Sparse Offset Index (`.idx`)

Index files consist of contiguous 16-byte binary entries:
```text
[Offset (8B)] [File Position (8B)]
```
- **Stride**: Configured to 4,096 bytes. An entry is appended only when log bytes written since the last index entry exceed 4 KB.
- **Search**: In-memory binary search returns the entry immediately preceding the target offset. The reader seeks directly to `entry.file_position` and scans sequentially.

---

## 4. Producer Idempotence (`ProducerStateManager`)

To guarantee deduplication across retries, each partition tracks active producers:
- `producer_id -> (last_epoch, last_sequence, last_offset)`
- Deduplication: incoming sequence == last sequence returns existing offset without disk write.
- Monotonicity: incoming sequence == last sequence + 1 appends record and updates state.
- Out-of-order rejection: incoming sequence > last sequence + 1 returns `OUT_OF_ORDER_SEQUENCE`.
- Stale producer fencing: incoming epoch < last epoch returns `INVALID_PRODUCER_EPOCH`.

---

## 5. Crash Recovery & Tail Repair

On broker boot, the recovery manager scans the active segment:
1. Reads frames sequentially, verifying length and CRC32.
2. If EOF is reached cleanly, the segment is marked valid.
3. If an incomplete frame or torn write is encountered at the tail:
   - The file is truncated to the position of the last valid record.
   - The index is truncated to match.
   - Tail truncation guarantees clean recovery without data fabrication.
