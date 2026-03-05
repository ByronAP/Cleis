# Cleis Client Conformance Test Suite

This directory contains the language-agnostic conformance test suite that every
Cleis client SDK must pass before release. Tests are defined in TOML spec files
and run against a real Cleis server instance.

## Structure

```
tests/conformance/
  README.md             — This file
  specs/                — TOML test definitions
    kv.toml             — GET, SET, DELETE, EXISTS
    batch.toml          — MGET, MSET
    transactions.toml   — TXN_BEGIN through TXN_ABORT
    query.toml          — QUERY, SUBSCRIBE, UNSUBSCRIBE
    admin.toml          — PING, INFO, AUTH, CLUSTER_INFO
    errors.toml         — Error handling (BadRequest, AuthRequired, etc.)
    edge_cases.toml     — Large payloads, compression, concurrent requests
```

## Test Spec Format

Each test is a TOML table with:

```toml
[[test]]
name = "set_and_get"
description = "SET stores a value that GET retrieves"
transport = "all"                  # "all", "cleisbin", "grpc"

[[test.steps]]
action = "SET"
key = "test:hello"
value = "world"
expect_code = "Ok"

[[test.steps]]
action = "GET"
key = "test:hello"
expect_code = "Ok"
expect_value = "world"
```

## Running

Each client SDK provides a conformance runner that:
1. Starts a Cleis server (via Docker or binary)
2. Connects via each transport (CleisBin/TCP, gRPC/HTTP2, gRPC/QUIC)
3. Executes every test spec file
4. Reports pass/fail per test per transport

All 3 transports × all tests must pass for a client to be considered complete.
