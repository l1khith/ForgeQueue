# ADR-009: Consensus & Metadata Control Plane (V4 Roadmap)

## Status
Accepted (Architectural Blueprint for V4)

## Context
Data plane traffic (millions of messages per second) must not share execution paths or consensus overhead with control plane metadata changes (topic creation, partition reassignment, leader election).

## Decision
1. **Control Plane / Data Plane Separation**:
   - High-throughput message traffic flows directly to partition shard leaders via the custom binary TCP protocol.
   - Cluster metadata (broker membership, partition assignments, leader epochs) is managed by the control plane.
2. **Consensus Scope**:
   - Heavyweight consensus (Raft or equivalent metadata quorum) applies strictly to metadata and partition leadership decisions, never to individual message writes.
   - The partition log remains the primary durable history of message data.

## DDIA & Database Internals Mapping
- **DDIA Ch. 9 (Consistency & Consensus)**: Decoupling consensus-backed linearizable control planes from primary-backup replicated streaming data planes.
