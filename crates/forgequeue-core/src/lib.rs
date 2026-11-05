use serde::{Deserialize, Serialize};
use thiserror::Error;

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProtocolErrorCode {
    Ok = 0,
    InvalidMagic = 1,
    UnsupportedVersion = 2,
    InvalidFrame = 3,
    FrameTooLarge = 4,
    CorruptRecord = 5,
    UnknownTopic = 6,
    UnknownPartition = 7,
    InvalidProducerEpoch = 8,
    DuplicateSequence = 9,
    OutOfOrderSequence = 10,
    OffsetOutOfRange = 11,
    DiskFull = 12,
    InternalError = 13,
    NotLeaderOrFollower = 14,
    StaleLeaderEpoch = 15,
    ReplicaLagExceeded = 16,
}

impl From<u16> for ProtocolErrorCode {
    fn from(val: u16) -> Self {
        match val {
            0 => Self::Ok,
            1 => Self::InvalidMagic,
            2 => Self::UnsupportedVersion,
            3 => Self::InvalidFrame,
            4 => Self::FrameTooLarge,
            5 => Self::CorruptRecord,
            6 => Self::UnknownTopic,
            7 => Self::UnknownPartition,
            8 => Self::InvalidProducerEpoch,
            9 => Self::DuplicateSequence,
            10 => Self::OutOfOrderSequence,
            11 => Self::OffsetOutOfRange,
            12 => Self::DiskFull,
            13 => Self::InternalError,
            14 => Self::NotLeaderOrFollower,
            15 => Self::StaleLeaderEpoch,
            16 => Self::ReplicaLagExceeded,
            _ => Self::InternalError,
        }
    }
}

impl From<ProtocolErrorCode> for u16 {
    fn from(code: ProtocolErrorCode) -> Self {
        code as u16
    }
}

impl ProtocolErrorCode {
    pub fn from_u16(val: u16) -> Self {
        Self::from(val)
    }
}

#[derive(Debug, Error)]
pub enum ForgeError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Corrupted record: expected CRC32 {expected:#010x}, found {found:#010x}")]
    CorruptedRecord { expected: u32, found: u32 },

    #[error("Invalid magic byte: expected {expected:#04x}, found {found:#04x}")]
    InvalidMagicByte { expected: u8, found: u8 },

    #[error("Topic not found: {0}")]
    TopicNotFound(String),

    #[error("Topic already exists: {0}")]
    TopicAlreadyExists(String),

    #[error("Partition {partition} not found for topic '{topic}'")]
    PartitionNotFound { topic: String, partition: u32 },

    #[error("Consumer group not found: {0}")]
    GroupNotFound(String),

    #[error("Offset out of range: requested {requested}, available range [{min}, {max}]")]
    OffsetOutOfRange { requested: u64, min: u64, max: u64 },

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Protocol error ({code:?}): {message}")]
    Protocol {
        code: ProtocolErrorCode,
        message: String,
    },

    #[error("Internal engine error: {0}")]
    Internal(String),

    #[error("Task join error: {0}")]
    Join(#[from] tokio::task::JoinError),
}

pub type ForgeResult<T> = Result<T, ForgeError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AckLevel {
    None = 0,
    Appended = 1,
    Flushed = 2,
    Replicated = 3,
}

impl From<u8> for AckLevel {
    fn from(val: u8) -> Self {
        match val {
            0 => AckLevel::None,
            1 => AckLevel::Appended,
            2 => AckLevel::Flushed,
            3 => AckLevel::Replicated,
            _ => AckLevel::Appended,
        }
    }
}

pub mod idempotence;
pub mod record;

pub use idempotence::ProducerStateManager;
pub use record::Record;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_protocol_error_code_conversions() {
        assert_eq!(ProtocolErrorCode::from(0u16), ProtocolErrorCode::Ok);
        assert_eq!(
            ProtocolErrorCode::from(1u16),
            ProtocolErrorCode::InvalidMagic
        );
        assert_eq!(ProtocolErrorCode::from(12u16), ProtocolErrorCode::DiskFull);
        assert_eq!(
            ProtocolErrorCode::from(999u16),
            ProtocolErrorCode::InternalError
        );
        assert_eq!(u16::from(ProtocolErrorCode::OutOfOrderSequence), 10u16);
    }
}
