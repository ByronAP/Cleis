//! CleisBin wire protocol codec for the Cleis data engine.
//!
//! This crate provides the binary [`Frame`] format, [`Command`] request codes,
//! [`ResponseCode`]s, and the tokio [`FrameCodec`] (Encoder/Decoder) for
//! length-delimited framing over TCP and QUIC connections.
//!
//! # Wire Format
//!
//! Each frame has a 20-byte fixed header followed by a variable-length payload:
//!
//! ```text
//! Offset  Size  Field
//! ──────  ────  ─────────────────────
//!  0      2     Magic (0xC1E1 LE)
//!  2      1     Protocol version
//!  3      1     Flags (STREAM|COMPRESS|TXN|LAST)
//!  4      8     Correlation ID (LE)
//! 12      2     Command/Response code (LE)
//! 14      2     Reserved (0x0000)
//! 16      4     Payload length (LE)
//! 20      N     Payload (MessagePack, optionally LZ4-compressed)
//! ```
//!
//! See [`FrameFlags`] for flag semantics and [`Command`]/[`ResponseCode`] for code tables.

pub mod command;
pub mod frame;

pub use command::{Command, ResponseCode};
pub use frame::{Frame, FrameCodec, FrameFlags};
