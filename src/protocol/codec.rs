use bytes::{Buf, BufMut, Bytes, BytesMut};
use crc32fast::Hasher;

use crate::error::{ForgeError, ForgeResult};
use crate::protocol::frame::{
    ApiKey, Frame, FrameHeader, HEADER_SIZE, MAGIC_BYTES, MAX_FRAME_SIZE, PROTOCOL_VERSION_1,
    TRAILER_SIZE,
};

/// Incremental streaming state machine for decoding binary frames from a TCP byte stream.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buffer: BytesMut,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self {
            buffer: BytesMut::with_capacity(64 * 1024),
        }
    }

    /// Appends incoming TCP stream chunk to the internal accumulation buffer.
    pub fn push_bytes(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    /// Attempts to parse the next complete frame from the accumulation buffer.
    /// Returns `Ok(Some(frame))` if a complete valid frame is decoded,
    /// `Ok(None)` if more bytes are needed, or `Err` if a fatal protocol violation occurs.
    pub fn decode_next(&mut self) -> ForgeResult<Option<Frame>> {
        // State 1: READ_HEADER
        if self.buffer.len() < HEADER_SIZE {
            return Ok(None);
        }

        // Peek header fields without advancing buffer cursor yet
        let mut header_slice = &self.buffer[..HEADER_SIZE];
        let magic = header_slice.get_u16();
        if magic != MAGIC_BYTES {
            return Err(ForgeError::Protocol {
                code: crate::protocol::errors::ProtocolErrorCode::InvalidMagic,
                message: format!(
                    "Invalid protocol magic byte: expected 0x{:04x}, found 0x{:04x}",
                    MAGIC_BYTES, magic
                ),
            });
        }

        let version = header_slice.get_u16();
        if version != PROTOCOL_VERSION_1 {
            return Err(ForgeError::Protocol {
                code: crate::protocol::errors::ProtocolErrorCode::UnsupportedVersion,
                message: format!("Unsupported protocol version: {}", version),
            });
        }

        let api_key_raw = header_slice.get_u16();
        let api_key = ApiKey::from(api_key_raw);
        let flags = header_slice.get_u16();
        let correlation_id = header_slice.get_u32();
        let message_length = header_slice.get_u32();

        // State 2: VALIDATE_LENGTH
        if message_length as usize > MAX_FRAME_SIZE {
            return Err(ForgeError::Protocol {
                code: crate::protocol::errors::ProtocolErrorCode::FrameTooLarge,
                message: format!(
                    "Frame length {} exceeds maximum allowed {}",
                    message_length, MAX_FRAME_SIZE
                ),
            });
        }

        let total_frame_size = HEADER_SIZE + message_length as usize + TRAILER_SIZE;

        // State 3: READ_BODY
        if self.buffer.len() < total_frame_size {
            // Incomplete frame, await more bytes from TCP socket
            return Ok(None);
        }

        // Split off the entire validated frame buffer
        let mut frame_bytes = self.buffer.split_to(total_frame_size);

        // State 4: VERIFY_CRC
        let crc_start = HEADER_SIZE + message_length as usize;
        let stored_crc = u32::from_be_bytes([
            frame_bytes[crc_start],
            frame_bytes[crc_start + 1],
            frame_bytes[crc_start + 2],
            frame_bytes[crc_start + 3],
        ]);

        let payload_for_crc = &frame_bytes[..crc_start];
        let mut hasher = Hasher::new();
        hasher.update(payload_for_crc);
        let computed_crc = hasher.finalize();

        if stored_crc != computed_crc {
            return Err(ForgeError::CorruptedRecord {
                expected: stored_crc,
                found: computed_crc,
            });
        }

        // State 5: DECODE_REQUEST / Extract body
        frame_bytes.advance(HEADER_SIZE);
        let body = frame_bytes.split_to(message_length as usize).freeze();

        let header = FrameHeader {
            magic,
            version,
            api_key,
            flags,
            correlation_id,
            message_length,
        };

        // State 6: DISPATCH
        Ok(Some(Frame { header, body }))
    }

    /// Encodes a complete frame with header and CRC32 trailer into an immutable `Bytes` object.
    pub fn encode(
        api_key: ApiKey,
        correlation_id: u32,
        flags: u16,
        body: Bytes,
    ) -> Bytes {
        let message_length = body.len() as u32;
        let total_size = HEADER_SIZE + body.len() + TRAILER_SIZE;
        let mut buf = BytesMut::with_capacity(total_size);

        // Header
        buf.put_u16(MAGIC_BYTES);
        buf.put_u16(PROTOCOL_VERSION_1);
        buf.put_u16(api_key as u16);
        buf.put_u16(flags);
        buf.put_u32(correlation_id);
        buf.put_u32(message_length);

        // Body
        buf.put_slice(&body);

        // CRC32 trailer computed over header + body
        let mut hasher = Hasher::new();
        hasher.update(&buf[..]);
        let checksum = hasher.finalize();
        buf.put_u32(checksum);

        buf.freeze()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_codec_encode_decode_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
        let mut decoder = FrameDecoder::new();
        let payload = Bytes::from_static(b"forgequeue-protocol-body");

        let encoded = FrameDecoder::encode(ApiKey::Produce, 101, 0, payload.clone());

        decoder.push_bytes(&encoded);
        let frame = decoder.decode_next()?.ok_or("Expected complete frame")?;

        assert_eq!(frame.header.magic, MAGIC_BYTES);
        assert_eq!(frame.header.api_key, ApiKey::Produce);
        assert_eq!(frame.header.correlation_id, 101);
        assert_eq!(frame.body, payload);

        // Subsequent decode yields None (empty)
        assert_eq!(decoder.decode_next()?, None);
        Ok(())
    }

    #[test]
    fn test_codec_handles_fragmented_tcp_chunks() -> Result<(), Box<dyn std::error::Error>> {
        let mut decoder = FrameDecoder::new();
        let payload = Bytes::from_static(b"long-payload-chunk-streaming");
        let encoded = FrameDecoder::encode(ApiKey::Fetch, 202, 0, payload.clone());

        // Feed half of the frame
        let half = encoded.len() / 2;
        decoder.push_bytes(&encoded[..half]);
        assert_eq!(decoder.decode_next()?, None);

        // Feed second half
        decoder.push_bytes(&encoded[half..]);
        let frame = decoder.decode_next()?.ok_or("Expected complete frame")?;
        assert_eq!(frame.header.correlation_id, 202);
        assert_eq!(frame.body, payload);

        Ok(())
    }

    #[test]
    fn test_codec_rejects_corrupted_crc() {
        let mut decoder = FrameDecoder::new();
        let payload = Bytes::from_static(b"data");
        let mut encoded = BytesMut::from(
            FrameDecoder::encode(ApiKey::Produce, 303, 0, payload).as_ref(),
        );

        // Corrupt one body byte
        let idx = HEADER_SIZE + 1;
        encoded[idx] ^= 0xFF;

        decoder.push_bytes(&encoded);
        let result = decoder.decode_next();
        assert!(matches!(result, Err(ForgeError::CorruptedRecord { .. })));
    }
}
