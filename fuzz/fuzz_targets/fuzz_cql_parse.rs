//! Fuzz target: CQL lexer + parser pipeline.
//!
//! Feeds arbitrary strings through [`cleis_cql::lex`] → [`cleis_cql::parse`]
//! to exercise token recognition, recursive-descent parsing, and all
//! statement/predicate/expression branches. `Err` results are tolerated
//! (invalid syntax is expected); panics are bugs.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Only valid UTF-8 can be lexed.
    let Ok(input) = std::str::from_utf8(data) else {
        return;
    };

    // Phase 1: lex
    let tokens = match cleis_cql::lex(input) {
        Ok(t) => t,
        Err(_) => return, // Lexer rejected — expected for fuzz input.
    };

    // Phase 2: parse
    let _ = cleis_cql::parse(&tokens);
    // Err is fine; panic is not.
});
