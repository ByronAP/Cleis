//! Fuzz target: WAL record parsing.
//!
//! Feeds arbitrary bytes into [`WalBackend::parse_wal_records`] to exercise
//! the framed record format: 4-byte length prefix, bincode deserialization,
//! and CRC32 integrity verification. Any panic is a bug.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // parse_wal_records is a pub associated function that takes &[u8] and a closure.
    // We simply collect entries (or ignore them) — the point is exercising the parser.
    let _ = cleis_storage::WalBackend::parse_wal_records(data, |_entry| Ok(()));
});
