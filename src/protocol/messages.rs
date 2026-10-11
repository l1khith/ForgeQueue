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
}
