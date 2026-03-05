# Cleis Benchmark Suite

Standardized benchmarks for measuring client SDK performance across all
languages and transports.

## Quick Start

```bash
# Run all benchmarks (need a running Cleis server)
python run_benchmarks.py --host 127.0.0.1 --port 6380

# Single client
python run_benchmarks.py --client python --ops 50000

# Compare transports
python run_benchmarks.py --client python --transport all
```

## What's Measured

| Benchmark | Description |
|---|---|
| **SET** | Sequential key writes |
| **GET** | Sequential key reads (pre-populated) |
| **Mixed** | 50% SET / 50% GET alternating |
| **Txn Commit** | Begin → Set → Commit cycle |

Each reports: **ops/sec**, **avg**, **p50**, **p99**, **p999** latency.

## Drivers

| Language | Driver File | Status |
|---|---|---|
| Python | `drivers/python_bench.py` | ✅ Ready |
| TypeScript | `drivers/ts_bench.js` | ✅ Ready (build TS client first) |
| Rust | `rust-bench/` | ✅ Cargo crate |
| Go | `drivers/go_bench` | Needs Go toolchain |
| Java | `drivers/java_bench.jar` | Needs build |
| .NET | `drivers/dotnet_bench/` | Needs build |

## Output

Results are saved as JSON in `results/benchmark_YYYYMMDD_HHMMSS.json` and
displayed as a formatted comparison table in the terminal.
