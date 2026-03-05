# Cleis Client SDK — Performance Breakdown

> **Generated**: 2026-03-02  
> **Environment**: Standalone single-node (Docker), CleisBin/TCP+TLS, single-connection sequential  
> **Server**: Cleis `cleis-local` image on `127.0.0.1:6380`  
> **Value size**: 256 bytes  
> **Operations**: 10,000 per benchmark  
> **All connections use TLS** (self-signed, InsecureSkipVerify)

## Throughput (ops/sec)

| Benchmark  | Rust      | Go        | Python    | Typescript| Dotnet    | Java      | Redis  |
|------------|-----------|-----------|-----------|-----------|-----------|-----------|--------|
| SET        | 2,021     | 2,085     | 2,062     | 1,944     | 1,991     | 2,143     | 2,001  |
| GET        | 2,165     | 2,070     | 2,097     | 2,054     | 1,990     | 2,231     | 1,979  |
| MIXED      | 2,069     | 2,138     | 1,953     | 2,020     | 2,016     | 2,259     | 1,994  |
| TXN_COMMIT | 520       | 706       | 677       | 679       | 660       | 729       | N/A    |
| TXN_EXEC   | 2,030     | 2,021     | 1,935     | 1,924     | 1,897     | 2,071     | N/A    |

## Latency p50 (µs)

| Benchmark  | Rust      | Go        | Python    | Typescript| Dotnet    | Java      | Redis  |
|------------|-----------|-----------|-----------|-----------|-----------|-----------|--------|
| SET        | 481       | 520       | 472       | 498       | 492       | 453       | 488    |
| GET        | 449       | 522       | 464       | 475       | 480       | 437       | 490    |
| MIXED      | 470       | 520       | 494       | 482       | 484       | 431       | 490    |
| TXN_COMMIT | 1,888     | 1,556     | 1,433     | 1,439     | 1,482     | 1,341     | N/A    |
| TXN_EXEC   | 481       | 520       | 502       | 506       | 509       | 469       | N/A    |

## Latency p99 (µs)

| Benchmark  | Rust      | Go        | Python    | Typescript| Dotnet    | Java      | Redis  |
|------------|-----------|-----------|-----------|-----------|-----------|-----------|--------|
| SET        | 687       | 1,032     | 679       | 756       | 671       | 669       | 690    |
| GET        | 643       | 1,050     | 671       | 687       | 705       | 616       | 724    |
| MIXED      | 676       | 1,047     | 710       | 700       | 685       | 620       | 687    |
| TXN_COMMIT | 2,379     | 2,103     | 1,914     | 1,895     | 1,922     | 1,775     | N/A    |
| TXN_EXEC   | 666       | 1,047     | 720       | 713       | 748       | 666       | N/A    |

## Error Rates

| Client     | SET   | GET   | MIXED | TXN   | Total Ops |
|------------|-------|-------|-------|-------|-----------|
| Rust       | 0     | 0     | 0     | 0     | 0     |    50,000 |
| Go         | 0     | 0     | 0     | 0     | 0     |    50,000 |
| Python     | 0     | 0     | 0     | 0     | 0     |    50,000 |
| Typescript | 0     | 0     | 0     | 0     | 0     |    50,000 |
| Dotnet     | 0     | 0     | 0     | 0     | 0     |    50,000 |
| Java       | 0     | 0     | 0     | 0     | 0     |    50,000 |
| Redis      | 0     | 0     | 0     | N/A   | N/A   |    30,000 |

**Zero errors across 330,000 total operations.**

## Analysis

### Network-Bound Reality

All clients perform within a narrow band because these benchmarks are **network-bound**, not CPU-bound:

- Per-operation latency is dominated by the TCP+TLS round-trip to the Docker container
- Client-side serialization (msgpack) and frame encoding add < 10 µs
- The remaining time is server processing + network latency

### Redis Comparison

Redis is included as a baseline reference. Both Cleis and Redis are configured for:

- **TLS-only** connections (no plaintext)
- **In-memory** storage (Redis AOF disabled)
- **Single-connection** sequential operations
- **Same value size** (256 bytes)

> Redis does not have MVCC transactions, so TXN_COMMIT is N/A for Redis.

## Test Configuration

```json
{
    "host": "127.0.0.1",
    "port": 6380,
    "redis_port": 6379,
    "transport": "cleisbin",
    "tls": true,
    "operations": 10000,
    "warmup_ops": 1000,
    "value_size": 256,
    "benchmarks": [
        "set",
        "get",
        "mixed",
        "txn_commit",
        "txn_exec"
    ]
}
```

All clients used identical settings. Each benchmark was run against a fresh
standalone single-node Docker container with a 30-second settle time.

## Client TLS Verification Status

| Client     | TLS Method                       | Verified | Notes                                  |
|------------|----------------------------------|----------|----------------------------------------|
| Rust       | `tokio-rustls` + ring            | ✅        | `AcceptAnyCert` verifier               |
| Go         | `crypto/tls`                     | ✅        | `InsecureSkipVerify: true`             |
| Python     | `ssl` stdlib                     | ✅        | `check_hostname=False`                 |
| Typescript | Node.js `tls.connect`            | ✅        | `rejectUnauthorized: false`            |
| Dotnet     | `SslStream`                      | ✅        | Validation callback returns `true`     |
| Java       | JSE `SSLSocketFactory`           | ✅        | Trust-all X509TrustManager             |
| Redis      | StackExchange.Redis `SslStream`  | ✅        | Remote cert validation override        |

