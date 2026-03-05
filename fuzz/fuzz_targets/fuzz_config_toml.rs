//! Fuzz target: TOML configuration deserialization.
//!
//! Feeds arbitrary strings into `toml::from_str::<ServerConfig>()` to exercise
//! the full deserialization surface including all optional sections (server,
//! engine, memory, cluster, storage, logging). `Err` results are tolerated;
//! panics are bugs.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(input) = std::str::from_utf8(data) else {
        return;
    };

    let _ = toml::from_str::<cleis_server::ServerConfig>(input);
    // Err is expected for fuzz input; panic is a bug.
});
