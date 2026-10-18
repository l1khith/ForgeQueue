use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::{ForgeError, ForgeResult};
use crate::protocol::errors::ProtocolErrorCode;
use crate::storage::record::Record;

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

/// Request to produce a single record to a topic partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest {
    pub topic: String,
    pub partition: u32,
    pub ack_level: AckLevel,
    pub producer_id: u64,
    pub producer_epoch: u32,
    pub sequence_number: u64,
    pub key: Option<Bytes>,
    pub payload: Bytes,
}

impl ProduceRequest {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let key_len = self.key.as_ref().map_or(0, |k| k.len());
        let total_size = 2 + topic_bytes.len() + 4 + 1 + 8 + 4 + 8 + 4 + key_len + 4 + self.payload.len();
        let mut buf = BytesMut::with_capacity(total_size);

        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u8(self.ack_level as u8);
        buf.put_u64(self.producer_id);
        buf.put_u32(self.producer_epoch);
        buf.put_u64(self.sequence_number);

        match &self.key {
            Some(k) => {
                buf.put_u32(k.len() as u32);
                buf.put_slice(k);
            }
            None => buf.put_u32(0xFFFF_FFFF),
        }

        buf.put_u32(self.payload.len() as u32);
        buf.put_slice(&self.payload);

        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 {
            return Err(ForgeError::Storage("Truncated produce request".to_string()));
        }

        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len {
            return Err(ForgeError::Storage("Truncated topic name".to_string()));
        }
        let topic_slice = src.split_to(topic_len);
        let topic = String::from_utf8(topic_slice.to_vec())
            .map_err(|e| ForgeError::Storage(e.to_string()))?;

        if src.remaining() < 4 + 1 + 8 + 4 + 8 + 4 {
            return Err(ForgeError::Storage("Truncated produce header".to_string()));
        }

        let partition = src.get_u32();
        let ack_level = AckLevel::from(src.get_u8());
        let producer_id = src.get_u64();
        let producer_epoch = src.get_u32();
        let sequence_number = src.get_u64();

        let key_len_raw = src.get_u32();
        let key = if key_len_raw == 0xFFFF_FFFF {
            None
        } else {
            let key_len = key_len_raw as usize;
            if src.remaining() < key_len {
                return Err(ForgeError::Storage("Truncated key".to_string()));
            }
            Some(src.split_to(key_len))
        };

        if src.remaining() < 4 {
            return Err(ForgeError::Storage("Truncated payload length".to_string()));
        }
        let payload_len = src.get_u32() as usize;
        if src.remaining() < payload_len {
            return Err(ForgeError::Storage("Truncated payload".to_string()));
        }
        let payload = src.split_to(payload_len);

        Ok(Self {
            topic,
            partition,
            ack_level,
            producer_id,
            producer_epoch,
            sequence_number,
            key,
            payload,
        })
    }
}

/// Response returned from a produce request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponse {
    pub error_code: ProtocolErrorCode,
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
    pub timestamp_ms: u64,
}

impl ProduceResponse {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + 2 + topic_bytes.len() + 4 + 8 + 8);
        buf.put_u16(self.error_code as u16);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.offset);
        buf.put_u64(self.timestamp_ms);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Storage("Truncated produce response".to_string()));
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 8 {
            return Err(ForgeError::Storage("Truncated produce response body".to_string()));
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec())
            .map_err(|e| ForgeError::Storage(e.to_string()))?;
        let partition = src.get_u32();
        let offset = src.get_u64();
        let timestamp_ms = src.get_u64();

        Ok(Self {
            error_code,
            topic,
            partition,
            offset,
            timestamp_ms,
        })
    }
}

/// Request to fetch messages starting from an offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
    pub max_records: u32,
}

impl FetchRequest {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + topic_bytes.len() + 4 + 8 + 4);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.offset);
        buf.put_u32(self.max_records);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 {
            return Err(ForgeError::Storage("Truncated fetch request".to_string()));
        }
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 4 {
            return Err(ForgeError::Storage("Truncated fetch body".to_string()));
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec())
            .map_err(|e| ForgeError::Storage(e.to_string()))?;
        let partition = src.get_u32();
        let offset = src.get_u64();
        let max_records = src.get_u32();

        Ok(Self {
            topic,
            partition,
            offset,
            max_records,
        })
    }
}

/// Response returned from a fetch request containing records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponse {
    pub error_code: ProtocolErrorCode,
    pub topic: String,
    pub partition: u32,
    pub high_watermark: u64,
    pub records: Vec<Record>,
}

impl FetchResponse {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(512);
        buf.put_u16(self.error_code as u16);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.high_watermark);

        buf.put_u32(self.records.len() as u32);
        for record in &self.records {
            let encoded_rec = record.encode();
            buf.put_u32(encoded_rec.len() as u32);
            buf.put_slice(&encoded_rec);
        }

        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Storage("Truncated fetch response".to_string()));
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 4 {
            return Err(ForgeError::Storage("Truncated fetch response body".to_string()));
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec())
            .map_err(|e| ForgeError::Storage(e.to_string()))?;
        let partition = src.get_u32();
        let high_watermark = src.get_u64();

        let count = src.get_u32() as usize;
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            if src.remaining() < 4 {
                return Err(ForgeError::Storage("Truncated record length".to_string()));
            }
            let rec_len = src.get_u32() as usize;
            if src.remaining() < rec_len {
                return Err(ForgeError::Storage("Truncated record in batch".to_string()));
            }
            let rec_bytes = src.split_to(rec_len);
            let (rec, _) = Record::decode(rec_bytes)?;
            records.push(rec);
        }

        Ok(Self {
            error_code,
            topic,
            partition,
            high_watermark,
            records,
        })
    }
}

/// Request to commit a consumer group offset for a topic partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitRequest {
    pub group: String,
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
}

impl OffsetCommitRequest {
    pub fn encode(&self) -> Bytes {
        let group_bytes = self.group.as_bytes();
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + group_bytes.len() + 2 + topic_bytes.len() + 4 + 8);
        buf.put_u16(group_bytes.len() as u16);
        buf.put_slice(group_bytes);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.offset);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated offset commit request".to_string(),
            });
        }
        let group_len = src.get_u16() as usize;
        if src.remaining() < group_len + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated group in commit request".to_string(),
            });
        }
        let group_bytes = src.split_to(group_len);
        let group = String::from_utf8(group_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated topic in commit request".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let partition = src.get_u32();
        let offset = src.get_u64();

        Ok(Self {
            group,
            topic,
            partition,
            offset,
        })
    }
}

/// Response returned from an offset commit request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResponse {
    pub error_code: ProtocolErrorCode,
    pub group: String,
    pub topic: String,
    pub partition: u32,
    pub committed_offset: u64,
}

impl OffsetCommitResponse {
    pub fn encode(&self) -> Bytes {
        let group_bytes = self.group.as_bytes();
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + 2 + group_bytes.len() + 2 + topic_bytes.len() + 4 + 8);
        buf.put_u16(self.error_code as u16);
        buf.put_u16(group_bytes.len() as u16);
        buf.put_slice(group_bytes);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.committed_offset);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated offset commit response".to_string(),
            });
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let group_len = src.get_u16() as usize;
        if src.remaining() < group_len + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated group in commit response".to_string(),
            });
        }
        let group_bytes = src.split_to(group_len);
        let group = String::from_utf8(group_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated topic in commit response".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let partition = src.get_u32();
        let committed_offset = src.get_u64();

        Ok(Self {
            error_code,
            group,
            topic,
            partition,
            committed_offset,
        })
    }
}

/// Request to fetch committed offset for a consumer group, topic, and partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchRequest {
    pub group: String,
    pub topic: String,
    pub partition: u32,
}

impl OffsetFetchRequest {
    pub fn encode(&self) -> Bytes {
        let group_bytes = self.group.as_bytes();
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + group_bytes.len() + 2 + topic_bytes.len() + 4);
        buf.put_u16(group_bytes.len() as u16);
        buf.put_slice(group_bytes);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated offset fetch request".to_string(),
            });
        }
        let group_len = src.get_u16() as usize;
        if src.remaining() < group_len + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated group in offset fetch request".to_string(),
            });
        }
        let group_bytes = src.split_to(group_len);
        let group = String::from_utf8(group_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated topic in offset fetch request".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let partition = src.get_u32();

        Ok(Self {
            group,
            topic,
            partition,
        })
    }
}

/// Response returned from an offset fetch request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchResponse {
    pub error_code: ProtocolErrorCode,
    pub group: String,
    pub topic: String,
    pub partition: u32,
    pub offset: Option<u64>,
}

impl OffsetFetchResponse {
    pub fn encode(&self) -> Bytes {
        let group_bytes = self.group.as_bytes();
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + 2 + group_bytes.len() + 2 + topic_bytes.len() + 4 + 9);
        buf.put_u16(self.error_code as u16);
        buf.put_u16(group_bytes.len() as u16);
        buf.put_slice(group_bytes);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        match self.offset {
            Some(off) => {
                buf.put_u8(1);
                buf.put_u64(off);
            }
            None => {
                buf.put_u8(0);
                buf.put_u64(0);
            }
        }
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated offset fetch response".to_string(),
            });
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let group_len = src.get_u16() as usize;
        if src.remaining() < group_len + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated group in offset fetch response".to_string(),
            });
        }
        let group_bytes = src.split_to(group_len);
        let group = String::from_utf8(group_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 1 + 8 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated topic in offset fetch response".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let partition = src.get_u32();
        let has_offset = src.get_u8() != 0;
        let raw_offset = src.get_u64();
        let offset = if has_offset { Some(raw_offset) } else { None };

        Ok(Self {
            error_code,
            group,
            topic,
            partition,
            offset,
        })
    }
}

/// Request sent by a follower replica to pull records from the partition leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaFetchRequest {
    pub replica_id: u32,
    pub topic: String,
    pub partition: u32,
    pub fetch_offset: u64,
    pub leader_epoch: u32,
    pub max_bytes: u32,
}

impl ReplicaFetchRequest {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(4 + 2 + topic_bytes.len() + 4 + 8 + 4 + 4);
        buf.put_u32(self.replica_id);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.fetch_offset);
        buf.put_u32(self.leader_epoch);
        buf.put_u32(self.max_bytes);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 4 + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated replica fetch request".to_string(),
            });
        }
        let replica_id = src.get_u32();
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 4 + 4 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated replica fetch request body".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;
        let partition = src.get_u32();
        let fetch_offset = src.get_u64();
        let leader_epoch = src.get_u32();
        let max_bytes = src.get_u32();

        Ok(Self {
            replica_id,
            topic,
            partition,
            fetch_offset,
            leader_epoch,
            max_bytes,
        })
    }
}

/// Response returned by the partition leader to a follower replica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaFetchResponse {
    pub error_code: ProtocolErrorCode,
    pub topic: String,
    pub partition: u32,
    pub leader_epoch: u32,
    pub high_watermark: u64,
    pub records: Vec<Record>,
}

impl ReplicaFetchResponse {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(512);
        buf.put_u16(self.error_code as u16);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u32(self.leader_epoch);
        buf.put_u64(self.high_watermark);

        buf.put_u32(self.records.len() as u32);
        for record in &self.records {
            let encoded_rec = record.encode();
            buf.put_u32(encoded_rec.len() as u32);
            buf.put_slice(&encoded_rec);
        }

        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated replica fetch response".to_string(),
            });
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 4 + 8 + 4 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated replica fetch response body".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;
        let partition = src.get_u32();
        let leader_epoch = src.get_u32();
        let high_watermark = src.get_u64();

        let count = src.get_u32() as usize;
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            if src.remaining() < 4 {
                return Err(ForgeError::Protocol {
                    code: ProtocolErrorCode::InvalidFrame,
                    message: "Truncated record length in replica fetch response".to_string(),
                });
            }
            let rec_len = src.get_u32() as usize;
            if src.remaining() < rec_len {
                return Err(ForgeError::Protocol {
                    code: ProtocolErrorCode::InvalidFrame,
                    message: "Truncated record payload in replica fetch response".to_string(),
                });
            }
            let rec_bytes = src.split_to(rec_len);
            let (rec, _) = Record::decode(rec_bytes)?;
            records.push(rec);
        }

        Ok(Self {
            error_code,
            topic,
            partition,
            leader_epoch,
            high_watermark,
            records,
        })
    }
}

/// Single item within a high-throughput RecordBatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchRecord {
    pub key: Option<Bytes>,
    pub payload: Bytes,
    pub timestamp_delta_ms: u32,
}

/// High-throughput batched produce request (thousands of records per single network frame).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchProduceRequest {
    pub topic: String,
    pub partition: u32,
    pub ack_level: AckLevel,
    pub producer_id: u64,
    pub producer_epoch: u32,
    pub base_sequence: u64,
    pub base_timestamp_ms: u64,
    pub records: Vec<BatchRecord>,
}

impl BatchProduceRequest {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut est_len = 2 + topic_bytes.len() + 4 + 1 + 8 + 4 + 8 + 8 + 4;
        for r in &self.records {
            est_len += 4 + r.key.as_ref().map_or(0, |k| k.len()) + 4 + r.payload.len() + 4;
        }
        let mut buf = BytesMut::with_capacity(est_len);

        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u8(self.ack_level as u8);
        buf.put_u64(self.producer_id);
        buf.put_u32(self.producer_epoch);
        buf.put_u64(self.base_sequence);
        buf.put_u64(self.base_timestamp_ms);

        buf.put_u32(self.records.len() as u32);
        for r in &self.records {
            match &r.key {
                Some(k) => {
                    buf.put_u32(k.len() as u32);
                    buf.put_slice(k);
                }
                None => buf.put_u32(0xFFFF_FFFF),
            }
            buf.put_u32(r.payload.len() as u32);
            buf.put_slice(&r.payload);
            buf.put_u32(r.timestamp_delta_ms);
        }

        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch produce request".to_string(),
            });
        }
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 1 + 8 + 4 + 8 + 8 + 4 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch produce header".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;

        let partition = src.get_u32();
        let ack_level = AckLevel::from(src.get_u8());
        let producer_id = src.get_u64();
        let producer_epoch = src.get_u32();
        let base_sequence = src.get_u64();
        let base_timestamp_ms = src.get_u64();

        let count = src.get_u32() as usize;
        let mut records = Vec::with_capacity(count);

        for _ in 0..count {
            if src.remaining() < 4 {
                return Err(ForgeError::Protocol {
                    code: ProtocolErrorCode::InvalidFrame,
                    message: "Truncated batch record key length".to_string(),
                });
            }
            let key_len_raw = src.get_u32();
            let key = if key_len_raw == 0xFFFF_FFFF {
                None
            } else {
                let k_len = key_len_raw as usize;
                if src.remaining() < k_len {
                    return Err(ForgeError::Protocol {
                        code: ProtocolErrorCode::InvalidFrame,
                        message: "Truncated batch record key".to_string(),
                    });
                }
                Some(src.split_to(k_len))
            };

            if src.remaining() < 4 {
                return Err(ForgeError::Protocol {
                    code: ProtocolErrorCode::InvalidFrame,
                    message: "Truncated batch record payload length".to_string(),
                });
            }
            let payload_len = src.get_u32() as usize;
            if src.remaining() < payload_len + 4 {
                return Err(ForgeError::Protocol {
                    code: ProtocolErrorCode::InvalidFrame,
                    message: "Truncated batch record payload/timestamp".to_string(),
                });
            }
            let payload = src.split_to(payload_len);
            let timestamp_delta_ms = src.get_u32();

            records.push(BatchRecord {
                key,
                payload,
                timestamp_delta_ms,
            });
        }

        Ok(Self {
            topic,
            partition,
            ack_level,
            producer_id,
            producer_epoch,
            base_sequence,
            base_timestamp_ms,
            records,
        })
    }
}

/// Response returned from a BatchProduce request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchProduceResponse {
    pub error_code: ProtocolErrorCode,
    pub topic: String,
    pub partition: u32,
    pub base_offset: u64,
    pub count: u32,
    pub timestamp_ms: u64,
}

impl BatchProduceResponse {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + 2 + topic_bytes.len() + 4 + 8 + 4 + 8);
        buf.put_u16(self.error_code as u16);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.base_offset);
        buf.put_u32(self.count);
        buf.put_u64(self.timestamp_ms);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch produce response".to_string(),
            });
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 4 + 8 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch produce response body".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;
        let partition = src.get_u32();
        let base_offset = src.get_u64();
        let count = src.get_u32();
        let timestamp_ms = src.get_u64();

        Ok(Self {
            error_code,
            topic,
            partition,
            base_offset,
            count,
            timestamp_ms,
        })
    }
}

/// Request to fetch raw record bytes starting from an offset with zero-copy transmission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchFetchRequest {
    pub topic: String,
    pub partition: u32,
    pub offset: u64,
    pub max_bytes: u32,
}

impl BatchFetchRequest {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + topic_bytes.len() + 4 + 8 + 4);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.offset);
        buf.put_u32(self.max_bytes);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch fetch request".to_string(),
            });
        }
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 4 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch fetch body".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;
        let partition = src.get_u32();
        let offset = src.get_u64();
        let max_bytes = src.get_u32();

        Ok(Self {
            topic,
            partition,
            offset,
            max_bytes,
        })
    }
}

/// Response returned from a BatchFetch containing raw zero-copy record payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchFetchResponse {
    pub error_code: ProtocolErrorCode,
    pub topic: String,
    pub partition: u32,
    pub high_watermark: u64,
    pub raw_records: Bytes,
}

impl BatchFetchResponse {
    pub fn encode(&self) -> Bytes {
        let topic_bytes = self.topic.as_bytes();
        let mut buf = BytesMut::with_capacity(2 + 2 + topic_bytes.len() + 4 + 8 + 4 + self.raw_records.len());
        buf.put_u16(self.error_code as u16);
        buf.put_u16(topic_bytes.len() as u16);
        buf.put_slice(topic_bytes);
        buf.put_u32(self.partition);
        buf.put_u64(self.high_watermark);
        buf.put_u32(self.raw_records.len() as u32);
        buf.put_slice(&self.raw_records);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> ForgeResult<Self> {
        if src.remaining() < 2 + 2 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch fetch response".to_string(),
            });
        }
        let error_code = ProtocolErrorCode::from_u16(src.get_u16());
        let topic_len = src.get_u16() as usize;
        if src.remaining() < topic_len + 4 + 8 + 4 {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated batch fetch response header".to_string(),
            });
        }
        let topic_bytes = src.split_to(topic_len);
        let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| ForgeError::Protocol {
            code: ProtocolErrorCode::InvalidFrame,
            message: e.to_string(),
        })?;
        let partition = src.get_u32();
        let high_watermark = src.get_u64();
        let raw_len = src.get_u32() as usize;
        if src.remaining() < raw_len {
            return Err(ForgeError::Protocol {
                code: ProtocolErrorCode::InvalidFrame,
                message: "Truncated raw records in batch fetch response".to_string(),
            });
        }
        let raw_records = src.split_to(raw_len);

        Ok(Self {
            error_code,
            topic,
            partition,
            high_watermark,
            raw_records,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ack_level_roundtrip() {
        assert_eq!(AckLevel::from(0), AckLevel::None);
        assert_eq!(AckLevel::from(1), AckLevel::Appended);
        assert_eq!(AckLevel::from(2), AckLevel::Flushed);
        assert_eq!(AckLevel::from(3), AckLevel::Replicated);
    }

    #[test]
    fn test_produce_request_roundtrip() {
        let req = ProduceRequest {
            topic: "events.audit".to_string(),
            partition: 2,
            ack_level: AckLevel::Flushed,
            producer_id: 42,
            producer_epoch: 1,
            sequence_number: 100,
            key: Some(Bytes::from_static(b"user-1")),
            payload: Bytes::from_static(b"login_success"),
        };

        let encoded = req.encode();
        let decoded = ProduceRequest::decode(encoded).expect("decode should succeed");

        assert_eq!(decoded.topic, "events.audit");
        assert_eq!(decoded.partition, 2);
        assert_eq!(decoded.ack_level, AckLevel::Flushed);
        assert_eq!(decoded.producer_id, 42);
        assert_eq!(decoded.producer_epoch, 1);
        assert_eq!(decoded.sequence_number, 100);
        assert_eq!(decoded.key, Some(Bytes::from_static(b"user-1")));
        assert_eq!(decoded.payload, Bytes::from_static(b"login_success"));
    }

    #[test]
    fn test_produce_response_roundtrip() {
        let resp = ProduceResponse {
            error_code: ProtocolErrorCode::Ok,
            topic: "telemetry".to_string(),
            partition: 0,
            offset: 12345,
            timestamp_ms: 1700000000000,
        };

        let encoded = resp.encode();
        let decoded = ProduceResponse::decode(encoded).expect("decode should succeed");

        assert_eq!(decoded.error_code, ProtocolErrorCode::Ok);
        assert_eq!(decoded.topic, "telemetry");
        assert_eq!(decoded.partition, 0);
        assert_eq!(decoded.offset, 12345);
        assert_eq!(decoded.timestamp_ms, 1700000000000);
    }

    #[test]
    fn test_fetch_request_roundtrip() {
        let req = FetchRequest {
            topic: "orders".to_string(),
            partition: 1,
            offset: 500,
            max_records: 100,
        };

        let encoded = req.encode();
        let decoded = FetchRequest::decode(encoded).expect("decode should succeed");

        assert_eq!(decoded.topic, "orders");
        assert_eq!(decoded.partition, 1);
        assert_eq!(decoded.offset, 500);
        assert_eq!(decoded.max_records, 100);
    }

    #[test]
    fn test_fetch_response_roundtrip() {
        let mut rec1 = Record::new(10, Some(Bytes::from_static(b"k1")), Bytes::from_static(b"v1"));
        rec1.offset = 10;
        let mut rec2 = Record::new(11, None, Bytes::from_static(b"v2"));
        rec2.offset = 11;

        let resp = FetchResponse {
            error_code: ProtocolErrorCode::Ok,
            topic: "orders".to_string(),
            partition: 1,
            high_watermark: 12,
            records: vec![rec1, rec2],
        };

        let encoded = resp.encode();
        let decoded = FetchResponse::decode(encoded).expect("decode should succeed");

        assert_eq!(decoded.error_code, ProtocolErrorCode::Ok);
        assert_eq!(decoded.topic, "orders");
        assert_eq!(decoded.partition, 1);
        assert_eq!(decoded.high_watermark, 12);
        assert_eq!(decoded.records.len(), 2);
        assert_eq!(decoded.records[0].offset, 10);
        assert_eq!(decoded.records[1].offset, 11);
    }

    #[test]
    fn test_offset_commit_roundtrip() {
        let req = OffsetCommitRequest {
            group: "analytics-group".to_string(),
            topic: "page_views".to_string(),
            partition: 3,
            offset: 49201,
        };

        let encoded = req.encode();
        let decoded = OffsetCommitRequest::decode(encoded).expect("commit req decode should succeed");
        assert_eq!(decoded.group, "analytics-group");
        assert_eq!(decoded.topic, "page_views");
        assert_eq!(decoded.partition, 3);
        assert_eq!(decoded.offset, 49201);

        let resp = OffsetCommitResponse {
            error_code: ProtocolErrorCode::Ok,
            group: "analytics-group".to_string(),
            topic: "page_views".to_string(),
            partition: 3,
            committed_offset: 49201,
        };

        let encoded_resp = resp.encode();
        let decoded_resp = OffsetCommitResponse::decode(encoded_resp).expect("commit resp decode should succeed");
        assert_eq!(decoded_resp.error_code, ProtocolErrorCode::Ok);
        assert_eq!(decoded_resp.group, "analytics-group");
        assert_eq!(decoded_resp.topic, "page_views");
        assert_eq!(decoded_resp.partition, 3);
        assert_eq!(decoded_resp.committed_offset, 49201);
    }

    #[test]
    fn test_offset_fetch_roundtrip() {
        let req = OffsetFetchRequest {
            group: "analytics-group".to_string(),
            topic: "page_views".to_string(),
            partition: 3,
        };

        let encoded = req.encode();
        let decoded = OffsetFetchRequest::decode(encoded).expect("fetch req decode should succeed");
        assert_eq!(decoded.group, "analytics-group");
        assert_eq!(decoded.topic, "page_views");
        assert_eq!(decoded.partition, 3);

        let resp = OffsetFetchResponse {
            error_code: ProtocolErrorCode::Ok,
            group: "analytics-group".to_string(),
            topic: "page_views".to_string(),
            partition: 3,
            offset: Some(49201),
        };

        let encoded_resp = resp.encode();
        let decoded_resp = OffsetFetchResponse::decode(encoded_resp).expect("fetch resp decode should succeed");
        assert_eq!(decoded_resp.error_code, ProtocolErrorCode::Ok);
        assert_eq!(decoded_resp.group, "analytics-group");
        assert_eq!(decoded_resp.topic, "page_views");
        assert_eq!(decoded_resp.partition, 3);
        assert_eq!(decoded_resp.offset, Some(49201));
    }

    #[test]
    fn test_batch_produce_and_fetch_roundtrip() {
        let req = BatchProduceRequest {
            topic: "events".to_string(),
            partition: 1,
            ack_level: AckLevel::Appended,
            producer_id: 888,
            producer_epoch: 2,
            base_sequence: 1000,
            base_timestamp_ms: 1700000000,
            records: vec![
                BatchRecord {
                    key: Some(Bytes::from_static(b"k1")),
                    payload: Bytes::from_static(b"v1"),
                    timestamp_delta_ms: 0,
                },
                BatchRecord {
                    key: None,
                    payload: Bytes::from_static(b"v2"),
                    timestamp_delta_ms: 5,
                },
            ],
        };

        let encoded = req.encode();
        let decoded = BatchProduceRequest::decode(encoded).expect("batch produce decode");
        assert_eq!(decoded.topic, "events");
        assert_eq!(decoded.partition, 1);
        assert_eq!(decoded.records.len(), 2);
        assert_eq!(decoded.records[0].key, Some(Bytes::from_static(b"k1")));
        assert_eq!(decoded.records[0].payload, Bytes::from_static(b"v1"));
        assert_eq!(decoded.records[1].key, None);
        assert_eq!(decoded.records[1].payload, Bytes::from_static(b"v2"));

        let fetch_req = BatchFetchRequest {
            topic: "events".to_string(),
            partition: 1,
            offset: 0,
            max_bytes: 65536,
        };
        let encoded_fetch = fetch_req.encode();
        let decoded_fetch = BatchFetchRequest::decode(encoded_fetch).expect("batch fetch decode");
        assert_eq!(decoded_fetch.topic, "events");
        assert_eq!(decoded_fetch.partition, 1);
        assert_eq!(decoded_fetch.max_bytes, 65536);

        let fetch_resp = BatchFetchResponse {
            error_code: ProtocolErrorCode::Ok,
            topic: "events".to_string(),
            partition: 1,
            high_watermark: 200,
            raw_records: Bytes::from_static(b"raw-unparsed-stream-bytes"),
        };
        let encoded_resp = fetch_resp.encode();
        let decoded_resp = BatchFetchResponse::decode(encoded_resp).expect("batch fetch resp decode");
        assert_eq!(decoded_resp.raw_records, Bytes::from_static(b"raw-unparsed-stream-bytes"));
        assert_eq!(decoded_resp.high_watermark, 200);
    }
}
