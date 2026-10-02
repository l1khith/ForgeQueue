use std::collections::HashMap;

use crate::error::{ForgeError, ForgeResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerSession {
    pub producer_id: u64,
    pub epoch: u32,
    pub last_sequence: u64,
    pub last_offset: u64,
}

/// Tracks producer sessions per partition to enforce idempotence, deduplication, and epoch fencing.
#[derive(Debug, Default)]
pub struct ProducerStateManager {
    sessions: HashMap<u64, ProducerSession>,
}

impl ProducerStateManager {
    pub fn new() -> Self {
        Self {
            sessions: HashMap::new(),
        }
    }

    /// Validates an incoming message's producer identity against partition state.
    /// Returns:
    /// - `Ok(Some(existing_offset))` if this sequence number is an exact duplicate (deduplication).
    /// - `Ok(None)` if this sequence number is valid and should be appended.
    /// - `Err` if the request violates epoch fencing or sequence monotonicity.
    pub fn check_sequence(
        &self,
        producer_id: u64,
        epoch: u32,
        seq: u64,
    ) -> ForgeResult<Option<u64>> {
        // Producer ID 0 is reserved for non-idempotent anonymous producers (bypass check)
        if producer_id == 0 {
            return Ok(None);
        }

        if let Some(session) = self.sessions.get(&producer_id) {
            // 1. Epoch fencing
            if epoch < session.epoch {
                return Err(ForgeError::Storage(format!(
                    "INVALID_PRODUCER_EPOCH: incoming epoch {} is superseded by active epoch {}",
                    epoch, session.epoch
                )));
            }

            if epoch > session.epoch {
                // New epoch starts sequence from 0
                if seq != 0 {
                    return Err(ForgeError::Storage(format!(
                        "OUT_OF_ORDER_SEQUENCE: new epoch {} must start at sequence 0, found {}",
                        epoch, seq
                    )));
                }
                return Ok(None);
            }

            // Same epoch: verify sequence monotonicity
            if seq == session.last_sequence {
                // Exact duplicate! Return previously assigned offset
                return Ok(Some(session.last_offset));
            } else if seq == session.last_sequence + 1 {
                // Valid next sequence
                return Ok(None);
            } else if seq > session.last_sequence + 1 {
                return Err(ForgeError::Storage(format!(
                    "OUT_OF_ORDER_SEQUENCE: expected sequence {}, found {}",
                    session.last_sequence + 1,
                    seq
                )));
            } else {
                return Err(ForgeError::Storage(format!(
                    "DUPLICATE_SEQUENCE: sequence {} already superseded by last sequence {}",
                    seq, session.last_sequence
                )));
            }
        }

        // Brand new producer session
        if seq != 0 {
            return Err(ForgeError::Storage(format!(
                "OUT_OF_ORDER_SEQUENCE: initial sequence for producer {} must be 0, found {}",
                producer_id, seq
            )));
        }

        Ok(None)
    }

    /// Updates the session state after a record is successfully written to the log.
    pub fn update(
        &mut self,
        producer_id: u64,
        epoch: u32,
        seq: u64,
        offset: u64,
    ) {
        if producer_id == 0 {
            return;
        }

        self.sessions.insert(
            producer_id,
            ProducerSession {
                producer_id,
                epoch,
                last_sequence: seq,
                last_offset: offset,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_producer_idempotence_and_deduplication() -> Result<(), Box<dyn std::error::Error>> {
        let mut manager = ProducerStateManager::new();

        // 1. Initial message (seq 0)
        assert_eq!(manager.check_sequence(100, 1, 0)?, None);
        manager.update(100, 1, 0, 42);

        // 2. Duplicate retry (seq 0) -> returns existing offset 42
        assert_eq!(manager.check_sequence(100, 1, 0)?, Some(42));

        // 3. Next message (seq 1) -> valid
        assert_eq!(manager.check_sequence(100, 1, 1)?, None);
        manager.update(100, 1, 1, 43);

        // 4. Out of order (seq 3 instead of 2) -> rejected
        assert!(manager.check_sequence(100, 1, 3).is_err());

        // 5. Stale epoch (epoch 0 vs active 1) -> fenced
        assert!(manager.check_sequence(100, 0, 0).is_err());

        // 6. New epoch bump (epoch 2, seq 0) -> valid
        assert_eq!(manager.check_sequence(100, 2, 0)?, None);

        Ok(())
    }
}
