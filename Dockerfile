# =============================================================================
# Cleis Multi-Stage Dockerfile (Full Variant)
# =============================================================================
# Legacy Debian-based build for backward compatibility (~80+ MB).
#
# RECOMMENDED: For production deployments, use Dockerfile.slim instead
# (scratch-based, ~10–15 MB, multi-arch). For debugging, use Dockerfile.debug
# (Alpine-based, ~15–20 MB, includes shell + curl).
#
# Build all variants at once:  docker buildx bake
#
# Build:  docker build -t cleis .
# Run:    docker run -p 6380:6380 -p 6381:6381 -p 6382:6382 cleis
#
# Ports:
#   6380 - CleisBin protocol (TCP) and QUIC transport (UDP)
#   6381 - gRPC API
#   6382 - Admin dashboard and Prometheus metrics
#   6383 - SWIM gossip protocol (UDP, cluster mode only)
#   6390 - Raft consensus (TCP, cluster mode only)
# =============================================================================

# ---------------------------------------------------------------------------
# Stage 1: Build
# ---------------------------------------------------------------------------
# Uses the full Rust toolchain image with Debian Bookworm as base.
# Installs protobuf-compiler (required by tonic-build for gRPC codegen)
# and cmake (required by some native dependency build scripts).
# ---------------------------------------------------------------------------
FROM rust:bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        protobuf-compiler \
        cmake \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/cleis

# Copy source and build all workspace crates in release mode.
# Note: For better layer caching in CI, consider splitting dependency
# fetching (cargo fetch) from compilation in a future optimization.
COPY . .
RUN cargo build --workspace --release

# ---------------------------------------------------------------------------
# Stage 2: Runtime
# ---------------------------------------------------------------------------
# Minimal Debian slim image with only the compiled binaries.
# No Rust toolchain, no source code, no build artifacts.
# ---------------------------------------------------------------------------
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

# Copy the three user-facing binaries from the builder stage.
COPY --from=builder /usr/src/cleis/target/release/cleis-server /usr/local/bin/cleis-server
COPY --from=builder /usr/src/cleis/target/release/cleis-cli /usr/local/bin/cleis-cli
COPY --from=builder /usr/src/cleis/target/release/cleis-benchmark /usr/local/bin/cleis-benchmark

# Health check via admin HTTP endpoint.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:6382/health || exit 1

# Expose all Cleis network ports.
# 6380: CleisBin TCP + QUIC UDP
# 6381: gRPC API
# 6382: Admin dashboard and Prometheus /metrics
# 6383: SWIM gossip (UDP, cluster mode only)
# 6390: Raft consensus (TCP, cluster mode only)
EXPOSE 6380/tcp 6380/udp 6381/tcp 6382/tcp 6383/udp 6390/tcp

ENTRYPOINT ["cleis-server"]
