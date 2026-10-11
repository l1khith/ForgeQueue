#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_protocol_error_code_conversions() {
        assert_eq!(ProtocolErrorCode::from(0u16), ProtocolErrorCode::Ok);
        assert_eq!(ProtocolErrorCode::from(1u16), ProtocolErrorCode::InvalidMagic);
        assert_eq!(ProtocolErrorCode::from(12u16), ProtocolErrorCode::DiskFull);
        assert_eq!(ProtocolErrorCode::from(999u16), ProtocolErrorCode::InternalError);
        assert_eq!(u16::from(ProtocolErrorCode::OutOfOrderSequence), 10u16);
    }
}
