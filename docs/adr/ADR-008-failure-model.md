# ADR-008: Failure Model & Partial Failure Reasoning

## Status
Accepted

## Context
Distributed systems cannot assume that timeouts imply process death. Network pauses, garbage collection/runtime stalls, packet drops, and slow disks mimic node crashes.

## Decision
1. **Three-State Failure Detection**:
   - Replicas and consumers exist in one of three states: `ALIVE`, `SUSPECTED`, `DEAD`.
   - Heartbeat expiration transitions a peer to `SUSPECTED`. Removal from active ISR or consumer group rebalance triggers only after exceeding the eviction window.
2. **Storage Exhaustion & Disk Pressure**:
   - The broker enforces 4 storage states: `NORMAL` -> `LOW_DISK` (throttled) -> `READ_ONLY` -> `WRITE_REJECTED`.
   - Running out of disk space cleanly rejects incoming produce requests with structured error `DISK_FULL` rather than causing an unhandled panic.

## DDIA & Database Internals Mapping
- **DDIA Ch. 8 (The Trouble with Distributed Systems)**: Unreliable networks, partial failures, clock skew, and imperfect failure detectors.
