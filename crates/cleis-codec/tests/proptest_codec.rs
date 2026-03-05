//! Property tests for the CleisBin wire protocol codec.
//!
//! Tests Frame encode/decode roundtrips, Command code roundtrips, and
//! ResponseCode roundtrips using randomly generated values.

use bytes::BytesMut;
use cleis_codec::{Command, Frame, FrameCodec, FrameFlags, ResponseCode};
use proptest::prelude::*;
use tokio_util::codec::{Decoder, Encoder};

/// Strategy for generating valid FrameFlags combinations.
fn arb_flags() -> impl Strategy<Value = FrameFlags> {
    prop::bits::u8::ANY.prop_map(|bits| {
        // Mask to only valid flag bits (STREAM=1, COMPRESS=2, TXN=4, LAST=8, SYNC_ACK=16)
        FrameFlags::from_bits_truncate(bits)
    })
}

/// Strategy for generating random payloads (0..256 bytes).
fn arb_payload() -> impl Strategy<Value = Vec<u8>> {
    prop::collection::vec(any::<u8>(), 0..256)
}

/// All valid command codes.
fn all_command_codes() -> Vec<u16> {
    vec![
        0x0001, 0x0002, 0x0003, 0x0004, // Get, Set, Delete, Exists
        0x0010, 0x0011,                   // MGet, MSet
        0x0020, 0x0021, 0x0022, 0x0023, 0x0024, 0x0025, 0x0026, // Txn*
        0x0030, 0x0031, 0x0032,           // Query, Subscribe, Unsubscribe
        0x00F0, 0x00F1, 0x00F2, 0x00F3,   // Ping, Info, Auth, ClusterInfo
    ]
}

/// All valid response codes.
fn all_response_codes() -> Vec<u16> {
    vec![
        0x0000, 0x0001, 0x0002, 0x0003, 0x0004, // Ok..AlreadyExists
        0x0010, 0x0011, 0x0012,                   // Auth*
        0x0020, 0x0021,                           // BadRequest, SyntaxError
        0x00FE, 0x00FF,                           // ServerBusy, InternalError
    ]
}

proptest! {
    /// Frame roundtrip: encode then decode should yield an identical frame.
    /// We skip COMPRESS flag since that changes payload contents (compression).
    /// We also skip TXN flag to avoid needing to embed a txn_id.
    #[test]
    fn frame_roundtrip(
        corr_id in any::<u64>(),
        code in prop::sample::select(vec![0x0000u16, 0x0001, 0x0002, 0x00FF]),
        payload in arb_payload(),
    ) {
        let frame = Frame {
            correlation_id: corr_id,
            flags: FrameFlags::empty(),
            code,
            txn_id: None,
            payload: bytes::Bytes::from(payload.clone()),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();

        codec.encode(frame.clone(), &mut buf).unwrap();
        let decoded = codec.decode(&mut buf).unwrap().expect("should decode a frame");

        prop_assert_eq!(decoded.correlation_id, corr_id);
        prop_assert_eq!(decoded.code, code);
        prop_assert_eq!(&decoded.payload[..], &payload[..]);
    }

    /// Frame roundtrip with STREAM and LAST flags.
    #[test]
    fn frame_roundtrip_with_flags(
        corr_id in any::<u64>(),
        flags_bits in 0u8..32,
        payload in arb_payload(),
    ) {
        // Only use non-COMPRESS, non-TXN flags for simple roundtrip
        let flags = FrameFlags::from_bits_truncate(flags_bits)
            & !(FrameFlags::COMPRESS | FrameFlags::TXN);

        let frame = Frame {
            correlation_id: corr_id,
            flags,
            code: 0x0000,
            txn_id: None,
            payload: bytes::Bytes::from(payload.clone()),
        };

        let mut codec = FrameCodec::new();
        let mut buf = BytesMut::new();

        codec.encode(frame.clone(), &mut buf).unwrap();
        let decoded = codec.decode(&mut buf).unwrap().expect("should decode a frame");

        prop_assert_eq!(decoded.correlation_id, corr_id);
        prop_assert_eq!(decoded.flags, flags);
        prop_assert_eq!(&decoded.payload[..], &payload[..]);
    }

    /// Command code roundtrip: code() -> from_code() should be identity.
    #[test]
    fn command_roundtrip(
        idx in 0usize..100,
    ) {
        let codes = all_command_codes();
        let code = codes[idx % codes.len()];
        let cmd = Command::from_code(code).unwrap();
        prop_assert_eq!(cmd.code(), code);
    }

    /// ResponseCode roundtrip: code() -> from_code() should be identity.
    #[test]
    fn response_code_roundtrip(
        idx in 0usize..100,
    ) {
        let codes = all_response_codes();
        let code = codes[idx % codes.len()];
        let rc = ResponseCode::from_code(code).unwrap();
        prop_assert_eq!(rc.code(), code);
    }

    /// Invalid command codes should fail gracefully.
    #[test]
    fn invalid_command_code_is_err(
        code in 0x1000u16..0xFFFF,
    ) {
        let result = Command::from_code(code);
        prop_assert!(result.is_err());
    }

    /// Invalid response codes should fail gracefully.
    #[test]
    fn invalid_response_code_is_err(
        code in 0x0100u16..0xFFFF,
    ) {
        // Skip valid codes in low range
        let valid = all_response_codes();
        if !valid.contains(&code) {
            let result = ResponseCode::from_code(code);
            prop_assert!(result.is_err());
        }
    }
}
