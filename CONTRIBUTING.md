# Contributing to Cleis

Thank you for your interest in contributing to Cleis! This document provides
guidelines and instructions for contributing.

## Getting Started

1. Fork the repository and clone your fork
2. Install Rust 1.85+ via [rustup](https://rustup.rs/)
3. Build the workspace: `cargo build --workspace`
4. Run tests: `cargo test --workspace`

## Development Workflow

### Building

```bash
cargo build --workspace                    # debug build
cargo build --workspace --release          # release build (native CPU opts)
```

### Testing

```bash
cargo test --workspace                     # all tests
cargo test -p cleis-mvcc                   # single crate
cargo test -p cleis-mvcc test_write_conflict  # single test function
cargo clippy --workspace                   # lints (must pass)
cargo fmt --all -- --check                 # format check
```

### Code Style

- Run `cargo fmt --all` before committing
- Run `cargo clippy --workspace` and fix all warnings
- Add `//!` module-level doc comments to every `.rs` file
- Add `///` doc comments to all public types, methods, and functions
- Use named constants instead of magic numbers
- Keep functions focused (single responsibility)
- Follow the workspace layer constraints (see [docs/architecture.md](docs/architecture.md))

### Architecture Constraints

- Lower-layer crates must **never** depend on higher-layer crates
- Shards never cross threads
- MVCC reads must be zero-lock (use `ArcSwap`, not `Mutex`)
- The `ShardMap` must use `ArcSwap` for atomic replacement
- CleisBin is the only data protocol; gRPC is used for admin monitoring and cluster-internal RPCs only

### Testing Requirements

- `proptest` for all codec round-trips and MVCC invariants
- Integration tests use real server instances
- Benchmarks use `criterion` with p50/p99 measurements

## Pull Request Process

1. Create a feature branch from `main`
2. Make your changes with clear, focused commits
3. Ensure all tests pass: `cargo test --workspace`
4. Ensure no lint warnings: `cargo clippy --workspace`
5. Ensure formatting: `cargo fmt --all`
6. Open a pull request with a clear description

## Reporting Issues

Please use GitHub Issues to report bugs or request features. Include:
- Cleis version and Rust version
- Operating system and architecture
- Steps to reproduce (for bugs)
- Expected vs actual behavior

## License

By contributing, you agree that your contributions will be licensed under the
MIT License.
