use std::time::{SystemTime, UNIX_EPOCH};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crc32fast::Hasher;
use serde::{Deserialize, Serialize};

use crate::error::{ForgeError, ForgeResult};

pub const RECORD_MAGIC_BYTE: u8 = 0x46; // 'F' for Forge
pub const NO_KEY_MARKER: u32 = 0xFFFF_FFFF;

/// In-memory representation of an individual commit log record.
/// Preserves producer idempotence metadata and uses `Bytes` for zero-copy payload handling.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Record {
    pub offset: u64,
    pub timestamp_ms: u64,
    pub producer_id: u64,
    pub producer_epoch: u32,
    pub sequence_number: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<Bytes>,
    pub payload: Bytes,
}

impl Record {
    /// Creates a new record with default non-idempotent producer identity (id=0, epoch=0, seq=0).
    pub fn new(offset: u64, key: Option<Bytes>, payload: Bytes) -> Self {
        let timestamp_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as u64,
            Err(_) => 0,
        };

        Self {
            offset,
            timestamp_ms,
            producer_id: 0,
            producer_epoch: 0,
            sequence_number: 0,
            key,
            payload,
        }
    }

    /// Creates an idempotent record with explicit producer tracking parameters.
    pub fn with_producer(
        offset: u64,
        producer_id: u64,
        producer_epoch: u32,
        sequence_number: u64,
        key: Option<Bytes>,
        payload: Bytes,
    ) -> Self {
        let timestamp_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as u64,
            Err(_) => 0,
        };

        Self {
            offset,
            timestamp_ms,
            producer_id,
            producer_epoch,
            sequence_number,
            key,
            payload,
        }
    }

    /// Calculate the serialized binary size of this record in bytes.
    #[inline]
    pub fn wire_size(&self) -> usize {
        // magic (1) + crc (4) + offset (8) + timestamp (8) + prod_id (8) + epoch (4) + seq (8) + key_len (4) + key + payload_len (4) + payload
        let key_bytes = self.key.as_ref().map_or(0, |k| k.len());
        1 + 4 + 8 + 8 + 8 + 4 + 8 + 4 + key_bytes + 4 + self.payload.len()
    }

    /// Serializes this record into a binary buffer with CRC32 integrity check.
    /// Allocates capacity upfront to avoid intermediate vector reallocations.
    pub fn encode(&self) -> Bytes {
        let total_size = self.wire_size();
        let mut buf = BytesMut::with_capacity(total_size);

        // 1. Magic byte
        buf.put_u8(RECORD_MAGIC_BYTE);

        // 2. Reserve 4 bytes for CRC32 (filled later)
        let crc_placeholder_pos = buf.len();
        buf.put_u32(0);

        // 3. Body: offset, timestamp, producer identity, key, payload
        let body_start_pos = buf.len();
        buf.put_u64(self.offset);
        buf.put_u64(self.timestamp_ms);
        buf.put_u64(self.producer_id);
        buf.put_u32(self.producer_epoch);
        buf.put_u64(self.sequence_number);

        match &self.key {
            Some(k) => {
                buf.put_u32(k.len() as u32);
                buf.put_slice(k);
            }
            None => {
                buf.put_u32(NO_KEY_MARKER);
            }
        }

        buf.put_u32(self.payload.len() as u32);
        buf.put_slice(&self.payload);

        // Compute CRC32 over the body bytes
        let body_slice = &buf[body_start_pos..];
        let mut hasher = Hasher::new();
        hasher.update(body_slice);
        let checksum = hasher.finalize();

        // Write computed CRC into reserved placeholder
        buf[crc_placeholder_pos..crc_placeholder_pos + 4].copy_from_slice(&checksum.to_be_bytes());

        buf.freeze()
    }

    /// Decodes a single record from a `Bytes` slice, slicing payload directly
    /// without reallocating underlying byte arrays.
    pub fn decode(mut src: Bytes) -> ForgeResult<(Self, usize)> {
        let total_len = src.len();
        if total_len < 49 {
            return Err(ForgeError::Storage(
                "Buffer too short for record header (minimum 49 bytes)".to_string(),
            ));
        }

        let magic = src.get_u8();
        if magic != RECORD_MAGIC_BYTE {
            return Err(ForgeError::InvalidMagicByte {
                expected: RECORD_MAGIC_BYTE,
                found: magic,
            });
        }

        let stored_crc = src.get_u32();

        // Offset (8) + Timestamp (8) + ProducerId (8) + Epoch (4) + Seq (8) + Key Len (4) = 40 bytes
        if src.remaining() < 40 {
            return Err(ForgeError::Storage("Truncated record header".to_string()));
        }

        let offset = src.get_u64();
        let timestamp_ms = src.get_u64();
        let producer_id = src.get_u64();
        let producer_epoch = src.get_u32();
        let sequence_number = src.get_u64();
        let key_len_raw = src.get_u32();

        let key = if key_len_raw == NO_KEY_MARKER {
            None
        } else {
            let key_len = key_len_raw as usize;
            if src.remaining() < key_len {
                return Err(ForgeError::Storage("Truncated record key".to_string()));
            }
            Some(src.split_to(key_len))
        };

        if src.remaining() < 4 {
            return Err(ForgeError::Storage("Truncated payload length".to_string()));
        }

        let payload_len = src.get_u32() as usize;
        if src.remaining() < payload_len {
            return Err(ForgeError::Storage("Truncated record payload".to_string()));
        }

        let payload = src.split_to(payload_len);

        // Verify CRC32
        let mut hasher = Hasher::new();
        hasher.update(&offset.to_be_bytes());
        hasher.update(&timestamp_ms.to_be_bytes());
        hasher.update(&producer_id.to_be_bytes());
        hasher.update(&producer_epoch.to_be_bytes());
        hasher.update(&sequence_number.to_be_bytes());
        hasher.update(&key_len_raw.to_be_bytes());
        if let Some(ref k) = key {
            hasher.update(k);
        }
        hasher.update(&(payload_len as u32).to_be_bytes());
        hasher.update(&payload);

        let computed_crc = hasher.finalize();
        if stored_crc != computed_crc {
            return Err(ForgeError::CorruptedRecord {
                expected: stored_crc,
                found: computed_crc,
            });
        }

        let consumed = total_len - src.remaining();
        Ok((
            Self {
                offset,
                timestamp_ms,
                producer_id,
                producer_epoch,
                sequence_number,
                key,
                payload,
            },
            consumed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_record_encode_decode_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
        let payload = Bytes::from_static(b"hello world payload");
        let key = Some(Bytes::from_static(b"order-key-123"));
        let record = Record::with_producer(42, 999, 2, 10, key.clone(), payload.clone());

        let encoded = record.encode();
        let (decoded, consumed) = Record::decode(encoded.clone())?;

        assert_eq!(decoded.offset, 42);
        assert_eq!(decoded.producer_id, 999);
        assert_eq!(decoded.producer_epoch, 2);
        assert_eq!(decoded.sequence_number, 10);
        assert_eq!(decoded.key, key);
        assert_eq!(decoded.payload, payload);
        assert_eq!(consumed, encoded.len());
        Ok(())
    }

    #[test]
    fn test_record_crc_corruption_detection() {
        let payload = Bytes::from_static(b"important transaction data");
        let record = Record::new(100, None, payload);
        let mut encoded = BytesMut::from(record.encode().as_ref());

        // Corrupt one payload byte at the end
        let last_idx = encoded.len() - 1;
        encoded[last_idx] ^= 0xFF;

        let result = Record::decode(encoded.freeze());
        assert!(matches!(result, Err(ForgeError::CorruptedRecord { .. })));
    }
}
