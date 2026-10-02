# ADR-003: Log / Segment Format & Sparse Indexing

## Status
Accepted

## Context
A partition in ForgeQueue represents a single, ordered append-only commit log. The physical storage engine must deliver sequential disk I/O, fast random access by offset, deterministic crash recovery, and bounded file sizes for rotation and retention.

## Problem
Single monolithic files for a partition suffer from unbounded file growth, impossible retention management, and slow recovery scans. Conversely, creating one file per message creates inode exhaustion, random I/O thrashing, and OS file descriptor starvation.

## Constraints
- Append-only sequential writes to the active segment.
- Sealed segments become strictly immutable.
- Fast $O(\log N)$ seeks without loading the entire log file into memory.
- Recovery must repair torn tails without data fabrication.

## Decision
1. **Segmented Log Files**:
   Each partition directory contains pairs of segment files formatted as 20-digit zero-padded base offsets:
   - `<base_offset>.log`: Data segment containing contiguous length-prefixed records.
   - `<base_offset>.idx`: Sparse offset index file.
2. **Sparse Offset Index**:
   Rather than indexing every record, ForgeQueue writes an index entry `(offset: u64, file_position: u64)` every $K$ bytes (stride = 4,096 bytes).
   - Lookup algorithm: Binary search the in-memory/mmap index entries to find the greatest index entry where `entry.offset <= target_offset`, seek the file to `entry.file_position`, and scan forward sequentially.
3. **Crash Recovery & Tail Truncation**:
   On startup, the active segment is scanned record by record. If EOF is reached cleanly, the segment is valid. If a partial or corrupted record is detected at the tail (torn write), the file is truncated back to the last valid record boundary.

## Why This Decision
- Sparse indexing reduces index memory consumption by >99% compared to dense indexing while retaining microsecond seek times due to sequential disk read-ahead buffers.
- Tail truncation guarantees that incomplete writes from system crashes never corrupt downstream reads.

## DDIA & Database Internals Mapping
- **DDIA Ch. 3 (Storage & Retrieval)**: Segmented logs with sparse in-memory indexes (the fundamental principle underlying Kafka, LSM commit logs, and Bitcask).
- **DB Internals (WAL & Segments)**: Monotonically increasing LSN addressing, pre-allocated active segments, and physical page boundary alignment.
