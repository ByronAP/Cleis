//! Fuzz target: CleisBin frame decoding.
//!
//! Feeds arbitrary bytes into [`FrameCodec::decode`] to exercise header
//! validation, payload length checks, LZ4 decompression, and TXN-prefix
//! handling. Any panic or memory-safety violation is a bug.

#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use tokio_util::codec::Decoder;

fuzz_target!(|data: &[u8]| {
    let mut codec = cleis_codec::FrameCodec::new();
    let mut buf = BytesMut::from(data);

    // Try decoding repeatedly — the codec may consume partial frames and
    // leave a remainder, which is valid behaviour.
    loop {
        match codec.decode(&mut buf) {
            Ok(Some(_frame)) => {
                // Successfully decoded a frame; try for another one.
                continue;
            }
            Ok(None) => {
                // Need more data — stop.
                break;
            }
            Err(_) => {
                // Protocol error (bad magic, CRC mismatch, etc.) — expected.
                break;
            }
        }
    }
});
