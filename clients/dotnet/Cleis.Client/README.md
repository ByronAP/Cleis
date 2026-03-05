# Cleis.Client

Official .NET client for the [Cleis](https://github.com/cleis-db/cleis) distributed key-value store.

## Features

- **3 Transport Options**
  - `UseCleisBin()` — Binary protocol over TCP, sub-millisecond latency
  - `UseGrpc()` — gRPC over HTTP/2, load-balancer friendly
  - `UseQuic()` — gRPC over HTTP/3 (QUIC), ideal for WAN/mobile
- Full KV operations (GET, SET, DELETE, EXISTS, MGET, MSET)
- MVCC transactions with snapshot isolation
- CQL queries and live subscriptions
- TLS everywhere, connection pooling
- Async/await throughout

## Quick Start

```csharp
using Cleis.Client;

// Build a client — pick your transport
var client = CleisClient.CreateBuilder()
    .WithEndpoint("https://127.0.0.1:6380")
    .UseCleisBin()  // or .UseGrpc() or .UseQuic()
    .Build();

await client.ConnectAsync();

// Key-Value
await client.Kv.SetAsync("user:1", "alice"u8.ToArray());
var result = await client.Kv.GetAsync("user:1");

// Transactions
await using var txn = await client.Txn.BeginAsync();
await txn.SetAsync("balance:alice", "100"u8.ToArray());
await txn.SetAsync("balance:bob", "200"u8.ToArray());
await txn.CommitAsync();

// CQL Queries
var rows = await client.Kv.QueryAsync("SELECT * WHERE key STARTS WITH 'user:'");
```

## Requirements

- .NET 8.0+ (LTS) or .NET 9.0+
- Cleis server v0.1.0+

## License

MIT
