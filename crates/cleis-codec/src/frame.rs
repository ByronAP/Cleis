//! Frame encoding and decoding for the CleisBin wire protocol.
//!
//! Provides the [`Frame`] type representing a single protocol message and the
//! [`FrameCodec`] implementing tokio's `Encoder`/`Decoder` traits for
//! streaming frame I/O over TCP or QUIC connections.

use bytes::{BufMut, Bytes, BytesMut};
use cleis_core::{CodecError, TxnId};
use tokio_util::codec::{Decoder, Encoder};

/// CleisBin protocol magic bytes identifying a valid frame.
pub const MAGIC: u16 = 0xC1E1;
/// Current CleisBin protocol version.
pub const VERSION: u8 = 0x01;
/// Fixed header size in bytes (magic + version + flags + corr_id + code + reserved + payload_len).
pub const HEADER_SIZE: usize = 20;
/// Default maximum payload size: 64 MiB.
pub const DEFAULT_MAX_PAYLOAD: u32 = 64 * 1024 * 1024;

// ── Header field offsets ─────────────────────────────────────────────
/// Byte offset of the protocol magic in the header.
const OFFSET_MAGIC: usize = 0;
/// Byte offset of the protocol version byte.
const OFFSET_VERSION: usize = 2;
/// Byte offset of the flags byte.
const OFFSET_FLAGS: usize = 3;
/// Byte offset of the 8-byte correlation ID.
const OFFSET_CORRELATION_ID: usize = 4;
/// Byte offset of the 2-byte command/response code.
const OFFSET_CODE: usize = 12;
/// Byte offset of the 4-byte payload length.
const OFFSET_PAYLOAD_LEN: usize = 16;
/// Size of the TxnId prepended to payload when the TXN flag is set.
const TXN_ID_SIZE: usize = 8;

bitflags::bitflags! {
    /// Frame flags in the CleisBin header.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    pub struct FrameFlags: u8 {
        /// This frame is part of a streaming sequence (live query, replication).
        const STREAM   = 0x01;
        /// Payload is lz4-frame-compressed after MessagePack encoding.
        const COMPRESS = 0x02;
        /// 8-byte TxnId is prepended to payload.
        const TXN      = 0x04;
        /// Final frame in a streaming sequence.
        const LAST     = 0x08;
        /// Request synchronous replication ack before responding.
        /// When set on a write (SET/DELETE/MSET), the server waits for
        /// peer quorum confirmation. Without this flag, replication is
        /// fire-and-forget regardless of the server's configured sync tier.
        const SYNC_ACK = 0x10;
    }
}

/// A single CleisBin protocol frame.
#[derive(Debug, Clone)]
pub struct Frame {
    pub correlation_id: u64,
    pub flags: FrameFlags,
    /// Command code (request) or response code (response).
    pub code: u16,
    /// Transaction ID, present if FLAG_TXN is set.
    pub txn_id: Option<TxnId>,
    /// Raw MessagePack payload (decompressed).
    pub payload: Bytes,
}

impl Frame {
    /// Create a response frame with the given payload.
    pub fn response<T: serde::Serialize>(
        correlation_id: u64,
        code: u16,
        payload: &T,
    ) -> Result<Self, CodecError> {
        let data = rmp_serde::to_vec_named(payload)
            .map_err(|e| CodecError::MsgpackEncode(e.to_string()))?;

        Ok(Frame {
            correlation_id,
            flags: FrameFlags::empty(),
            code,
            txn_id: None,
            payload: Bytes::from(data),
        })
    }

    /// Create a request frame with the given command code and payload.
    pub fn request<T: serde::Serialize>(
        correlation_id: u64,
        code: u16,
        payload: &T,
    ) -> Result<Self, CodecError> {
        let data = rmp_serde::to_vec_named(payload)
            .map_err(|e| CodecError::MsgpackEncode(e.to_string()))?;

        Ok(Frame {
            correlation_id,
            flags: FrameFlags::empty(),
            code,
            txn_id: None,
            payload: Bytes::from(data),
        })
    }

    /// Create a simple response with an empty payload.
    pub fn empty_response(correlation_id: u64, code: u16) -> Self {
        Frame {
            correlation_id,
            flags: FrameFlags::empty(),
            code,
            txn_id: None,
            payload: Bytes::new(),
        }
    }
}

/// tokio_util Codec for CleisBin frame encode/decode.
///
/// Decodes frames from a byte stream according to the 20-byte fixed header format.
/// Encodes frames by writing the header followed by the (optionally compressed) payload.
pub struct FrameCodec {
    /// Maximum payload size (bytes). Frames exceeding this are rejected.
    max_payload_size: u32,
}

impl FrameCodec {
    /// Create a new codec with the default maximum payload size (64 MiB).
    pub fn new() -> Self {
        FrameCodec {
            max_payload_size: DEFAULT_MAX_PAYLOAD,
        }
    }

    /// Create a new codec with a custom maximum payload size in bytes.
    pub fn with_max_payload(max: u32) -> Self {
        FrameCodec {
            max_payload_size: max,
        }
    }
}

impl Default for FrameCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, CodecError> {
        // Need at least the header
        if src.len() < HEADER_SIZE {
            return Ok(None);
        }

        // Peek at the header without consuming
        let magic = u16::from_le_bytes([src[OFFSET_MAGIC], src[OFFSET_MAGIC + 1]]);
        if magic != MAGIC {
            return Err(CodecError::BadMagic(magic));
        }

        let version = src[OFFSET_VERSION];
        if version != VERSION {
            return Err(CodecError::UnsupportedVersion(version));
        }

        let flags = FrameFlags::from_bits_truncate(src[OFFSET_FLAGS]);
        let correlation_id = u64::from_le_bytes(
            src[OFFSET_CORRELATION_ID..OFFSET_CORRELATION_ID + 8]
                .try_into()
                .unwrap(),
        );
        let code = u16::from_le_bytes([src[OFFSET_CODE], src[OFFSET_CODE + 1]]);
        let payload_len = u32::from_le_bytes(
            src[OFFSET_PAYLOAD_LEN..OFFSET_PAYLOAD_LEN + 4]
                .try_into()
                .unwrap(),
        );

        if payload_len > self.max_payload_size {
            return Err(CodecError::PayloadTooLarge {
                size: payload_len,
                max: self.max_payload_size,
            });
        }

        let total_len = HEADER_SIZE + payload_len as usize;
        if src.len() < total_len {
            // Reserve space for the full frame
            src.reserve(total_len - src.len());
            return Ok(None);
        }

        // Consume the frame
        let frame_bytes = src.split_to(total_len);
        let mut payload_buf = &frame_bytes[HEADER_SIZE..];

        // Extract TxnId if FLAG_TXN is set (8 bytes prepended to payload)
        let txn_id = if flags.contains(FrameFlags::TXN) {
            if payload_buf.len() < TXN_ID_SIZE {
                return Err(CodecError::MsgpackDecode(format!(
                    "TXN flag set but payload too short ({} < {} bytes)",
                    payload_buf.len(),
                    TXN_ID_SIZE
                )));
            }
            let id = u64::from_le_bytes(payload_buf[..TXN_ID_SIZE].try_into().unwrap());
            payload_buf = &payload_buf[TXN_ID_SIZE..];
            Some(TxnId::new(id))
        } else {
            None
        };

        // Decompress if FLAG_COMPRESS is set
        let payload = if flags.contains(FrameFlags::COMPRESS) {
            let decompressed = lz4_flex::decompress_size_prepended(payload_buf)
                .map_err(|e| CodecError::DecompressFailed(e.to_string()))?;
            Bytes::from(decompressed)
        } else {
            Bytes::copy_from_slice(payload_buf)
        };

        Ok(Some(Frame {
            correlation_id,
            flags,
            code,
            txn_id,
            payload,
        }))
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = CodecError;

    fn encode(&mut self, frame: Frame, dst: &mut BytesMut) -> Result<(), CodecError> {
        let mut flags = frame.flags;

        // Build the raw payload body
        let mut body = Vec::new();

        // Prepend TxnId if present
        if let Some(txn_id) = frame.txn_id {
            flags |= FrameFlags::TXN;
            body.extend_from_slice(&txn_id.as_u64().to_le_bytes());
        }

        // Optionally compress the MessagePack payload
        if flags.contains(FrameFlags::COMPRESS) {
            let compressed = lz4_flex::compress_prepend_size(&frame.payload);
            body.extend_from_slice(&compressed);
        } else {
            body.extend_from_slice(&frame.payload);
        }

        let payload_len = body.len() as u32;
        if payload_len > self.max_payload_size {
            return Err(CodecError::PayloadTooLarge {
                size: payload_len,
                max: self.max_payload_size,
            });
        }

        // Write header
        dst.reserve(HEADER_SIZE + body.len());
        dst.put_u16_le(MAGIC);
        dst.put_u8(VERSION);
        dst.put_u8(flags.bits());
        dst.put_u64_le(frame.correlation_id);
        dst.put_u16_le(frame.code);
        dst.put_u16_le(0x0000); // reserved
        dst.put_u32_le(payload_len);

        // Write payload
        dst.extend_from_slice(&body);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_roundtrip_simple() {
        let frame = Frame {
            correlation_id: 42,
            flags: FrameFlags::empty(),
            code: 0x0001,
            txn_id: None,
            payload: Bytes::from(vec![0x92, 0xa3, 0x66, 0x6f, 0x6f]),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(frame.clone(), &mut buf).unwrap();

        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.correlation_id, 42);
        assert_eq!(decoded.code, 0x0001);
        assert_eq!(decoded.txn_id, None);
        assert_eq!(decoded.payload, frame.payload);
    }

    #[test]
    fn test_roundtrip_with_txn() {
        let frame = Frame {
            correlation_id: 99,
            flags: FrameFlags::TXN,
            code: 0x0023,
            txn_id: Some(TxnId::new(12345)),
            payload: Bytes::from(vec![0x91, 0x01]),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(frame.clone(), &mut buf).unwrap();

        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.correlation_id, 99);
        assert_eq!(decoded.code, 0x0023);
        assert_eq!(decoded.txn_id, Some(TxnId::new(12345)));
        assert_eq!(decoded.payload, frame.payload);
    }

    #[test]
    fn test_roundtrip_compressed() {
        let payload_data = vec![0xAA; 1024]; // highly compressible
        let frame = Frame {
            correlation_id: 7,
            flags: FrameFlags::COMPRESS,
            code: 0x0002,
            txn_id: None,
            payload: Bytes::from(payload_data.clone()),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(frame, &mut buf).unwrap();

        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.correlation_id, 7);
        assert_eq!(decoded.payload, Bytes::from(payload_data));
    }

    #[test]
    fn test_bad_magic() {
        let mut data = vec![0u8; 20];
        data[0] = 0x00;
        data[1] = 0x00;
        data[2] = 0x01;
        let mut buf = BytesMut::from(&data[..]);
        let mut codec = FrameCodec::new();
        assert!(codec.decode(&mut buf).is_err());
    }

    #[test]
    fn test_incomplete_header() {
        let mut buf = BytesMut::from(&[0xE1, 0xC1][..]); // only 2 bytes
        let mut codec = FrameCodec::new();
        assert!(codec.decode(&mut buf).unwrap().is_none());
    }

    #[test]
    fn test_payload_too_large() {
        let mut codec = FrameCodec::with_max_payload(100);
        let mut buf = BytesMut::new();
        buf.put_u16_le(MAGIC);
        buf.put_u8(VERSION);
        buf.put_u8(0);
        buf.put_u64_le(1); // corr id
        buf.put_u16_le(0x0001); // cmd
        buf.put_u16_le(0); // reserved
        buf.put_u32_le(200); // payload len > max
        buf.extend_from_slice(&[0; 200]);
        assert!(codec.decode(&mut buf).is_err());
    }

    #[test]
    fn test_roundtrip_with_stream_and_last() {
        let frame = Frame {
            correlation_id: 111,
            flags: FrameFlags::STREAM | FrameFlags::LAST,
            code: 0x00A1,
            txn_id: None,
            payload: Bytes::from(vec![1, 2, 3]),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(frame.clone(), &mut buf).unwrap();

        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.correlation_id, 111);
        assert_eq!(decoded.flags, FrameFlags::STREAM | FrameFlags::LAST);
        assert_eq!(decoded.payload, frame.payload);
    }

    #[test]
    fn test_roundtrip_with_sync_ack() {
        let frame = Frame {
            correlation_id: 222,
            flags: FrameFlags::SYNC_ACK,
            code: 0x00A2,
            txn_id: None,
            payload: Bytes::from(vec![4, 5, 6]),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(frame.clone(), &mut buf).unwrap();

        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(decoded.correlation_id, 222);
        assert_eq!(decoded.flags, FrameFlags::SYNC_ACK);
        assert_eq!(decoded.payload, frame.payload);
    }
}
