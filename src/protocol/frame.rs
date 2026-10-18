use bytes::Bytes;

pub const MAGIC_BYTES: u16 = 0x4651; // 'FQ'
pub const PROTOCOL_VERSION_1: u16 = 1;
pub const HEADER_SIZE: usize = 16;
pub const TRAILER_SIZE: usize = 4;
pub const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024; // 16 MB

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiKey {
    Produce = 1,
    ProduceResponse = 2,
    Fetch = 3,
    FetchResponse = 4,
    OffsetCommit = 5,
    OffsetCommitResponse = 6,
    OffsetFetch = 7,
    OffsetFetchResponse = 8,
    Heartbeat = 9,
    HeartbeatResponse = 10,
    ReplicaFetch = 11,
    ReplicaFetchResponse = 12,
    Metadata = 13,
    MetadataResponse = 14,
    BatchProduce = 15,
    BatchProduceResponse = 16,
    BatchFetch = 17,
    BatchFetchResponse = 18,
    Unknown = 65535,
}

impl From<u16> for ApiKey {
    fn from(val: u16) -> Self {
        match val {
            1 => ApiKey::Produce,
            2 => ApiKey::ProduceResponse,
            3 => ApiKey::Fetch,
            4 => ApiKey::FetchResponse,
            5 => ApiKey::OffsetCommit,
            6 => ApiKey::OffsetCommitResponse,
            7 => ApiKey::OffsetFetch,
            8 => ApiKey::OffsetFetchResponse,
            9 => ApiKey::Heartbeat,
            10 => ApiKey::HeartbeatResponse,
            11 => ApiKey::ReplicaFetch,
            12 => ApiKey::ReplicaFetchResponse,
            13 => ApiKey::Metadata,
            14 => ApiKey::MetadataResponse,
            15 => ApiKey::BatchProduce,
            16 => ApiKey::BatchProduceResponse,
            17 => ApiKey::BatchFetch,
            18 => ApiKey::BatchFetchResponse,
            _ => ApiKey::Unknown,
        }
    }
}

/// Fixed 16-byte protocol header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub magic: u16,
    pub version: u16,
    pub api_key: ApiKey,
    pub flags: u16,
    pub correlation_id: u32,
    pub message_length: u32,
}

/// Complete in-memory protocol frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub header: FrameHeader,
    pub body: Bytes,
}
