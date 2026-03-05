# Protocol Strategy: CleisBin-First Architecture

## Status

Accepted

## Context

Cleis currently defines two wire protocols:

- **CleisBin** — custom binary protocol over TCP/TLS with a 20-byte fixed header, MessagePack payloads, and built-in support for streaming, compression, transactions, and correlation IDs.
- **gRPC** — via tonic/prost, exposing the same commands through protobuf-defined services over HTTP/2.

Both protocols route through a shared `CommandDispatcher`, ensuring identical behavior regardless of wire format. However, maintaining two protocol stacks for the data path introduces complexity with limited benefit.

## Decision

**Drop gRPC from the data path. Retain gRPC only for admin/management APIs.**

All client-facing commands (GET, SET, DELETE, CQL queries, transactions, subscriptions) will use CleisBin exclusively. Administrative operations (cluster management, metrics, node operations, dashboard) will continue to use gRPC via `cleis-admin`.

## Rationale

### Why CleisBin-only for the data path

1. **Purpose-built for Cleis.** The CleisBin protocol was designed specifically for this system — 20-byte fixed header, MessagePack payload, streaming flags (`STREAM`, `LAST`), transaction correlation (`TXN` flag + `corr_id`), and optional compression (`COMPRESS`). gRPC's generic HTTP/2 framing adds overhead without providing features CleisBin doesn't already have.

2. **One protocol = simpler system.** A single data-path protocol means one code path to optimize, test, fuzz, and debug. No need to ensure behavioral parity across two serialization formats (MessagePack vs protobuf) for every new command.

3. **Reduced dependency weight.** Dropping tonic and prost from `cleis-server` eliminates a significant dependency chain and improves compile times. These dependencies remain in `cleis-admin` where the trade-off is justified.

4. **Database clients use dedicated libraries.** Users of key-value stores connect through purpose-built client libraries, not generic HTTP tools. Nobody connects to Redis, ScyllaDB, or FoundationDB with curl. The same applies here — a Cleis client library will speak CleisBin natively.

5. **Full control over the hot path.** Owning the entire protocol stack means we can optimize framing, batching, and backpressure behavior without working around HTTP/2 constraints or tonic's abstractions.

### Why keep gRPC for admin

1. **Operational ergonomics.** Tools like `grpcurl`, Postman, and Bloom make it easy for ops teams to inspect and manage clusters without building custom tooling.

2. **Dashboard integration.** The embedded Svelte admin dashboard can use gRPC-web, which is well-supported and avoids needing a separate REST layer.

3. **Self-documenting schemas.** Protobuf service definitions serve as living documentation for management operations, and codegen produces typed clients in any language.

4. **Low-frequency operations.** Admin calls (node join/leave, shard rebalance, config updates) are infrequent. The overhead of HTTP/2 framing is irrelevant here, and the developer experience benefits outweigh the costs.

## What changes

| Component | Before | After |
|---|---|---|
| `cleis-server` | TCP/TLS listener (CleisBin) + gRPC service (tonic) | TCP/TLS listener (CleisBin) only |
| `cleis-admin` | Admin gRPC + metrics + dashboard | No change |
| `cleis-proto` | Shared protobuf definitions for both server and admin | Admin-only protobuf definitions |
| `CommandDispatcher` | Called by both CleisBin handler and gRPC handler | Called by CleisBin handler only |
| `cleis-cli` | Could use either protocol | CleisBin only |
| Client libraries | Need to support both protocols | CleisBin only |

## Migration steps

1. Remove gRPC service definitions for data commands from `cleis-proto` (keep admin services).
2. Remove the gRPC command handler from `cleis-server`.
3. Remove tonic/prost dependencies from `cleis-server`'s `Cargo.toml`.
4. Update `cleis-server` configuration to remove gRPC listener settings (port, TLS) from the `[server]` section. Admin gRPC config moves entirely under `[admin]`.
5. Update `cleis-cli` to use CleisBin exclusively if it had a gRPC fallback path.
6. Update documentation (`protocol-guide.md`, `user-guide.md`, `config-guide.md`) to reflect the single-protocol data path.
7. Update integration tests that exercised the gRPC data path.

## Consequences

- **Client library authors (which is us)** only need to implement CleisBin. This is simpler but means they cannot rely on existing gRPC codegen — they must implement the binary framing and MessagePack serialization.
- **Monitoring/observability** for the data path must be built into CleisBin handling (connection metrics, command latency, etc.) rather than relying on gRPC interceptors.
- **Future protocol evolution** is fully under our control, with no need to maintain protobuf backward compatibility for data commands.
