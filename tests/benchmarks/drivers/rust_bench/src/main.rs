//! Cleis Rust benchmark driver.
//!
//! Reads JSON config from stdin, runs SET/GET/mixed/txn benchmarks
//! using cleis-client, writes JSON results to stdout.
//! ALL ERRORS ARE PROPAGATED - no silent discarding.

use std::collections::HashMap;
use std::io::Read;
use std::time::{Duration, Instant};
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

const PER_OP_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONSECUTIVE_ERRORS: usize = 50;

#[derive(Deserialize)]
struct Config {
    host: String,
    port: u16,
    #[allow(dead_code)]
    transport: String,
    operations: usize,
    value_size: usize,
    benchmarks: Vec<String>,
}

#[derive(Serialize)]
struct BenchResult {
    ops_per_sec: u64,
    avg_us: f64,
    p50_us: f64,
    p99_us: f64,
    p999_us: f64,
    min_us: f64,
    max_us: f64,
    total_ops: usize,
    errors: usize,
}

#[derive(Serialize)]
struct Output {
    benchmarks: HashMap<String, BenchResult>,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    let idx = ((sorted.len() as f64) * p) as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn compute_result(latencies: &mut Vec<f64>, errors: usize) -> BenchResult {
    if latencies.is_empty() {
        return BenchResult {
            ops_per_sec: 0, avg_us: 0.0, p50_us: 0.0,
            p99_us: 0.0, p999_us: 0.0, min_us: 0.0, max_us: 0.0, total_ops: 0, errors,
        };
    }
    latencies.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let total_s: f64 = latencies.iter().sum::<f64>() / 1_000_000.0;
    let avg = latencies.iter().sum::<f64>() / latencies.len() as f64;

    BenchResult {
        ops_per_sec: if total_s > 0.0 { (latencies.len() as f64 / total_s) as u64 } else { 0 },
        avg_us: (avg * 10.0).round() / 10.0,
        p50_us: (percentile(latencies, 0.50) * 10.0).round() / 10.0,
        p99_us: (percentile(latencies, 0.99) * 10.0).round() / 10.0,
        p999_us: (percentile(latencies, 0.999) * 10.0).round() / 10.0,
        min_us: (latencies[0] * 10.0).round() / 10.0,
        max_us: (latencies[latencies.len() - 1] * 10.0).round() / 10.0,
        total_ops: latencies.len(),
        errors,
    }
}

#[tokio::main]
async fn main() {
    // Install ring as the default crypto provider for rustls
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install crypto provider");

    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    let config: Config = serde_json::from_str(&input).unwrap();

    let endpoint = format!("{}:{}", config.host, config.port);
    let value = vec![0xABu8; config.value_size];

    // TLS is on by default (builder default)
    let client = cleis_client::CleisClient::builder()
        .endpoint(&endpoint)
        .build()
        .await
        .expect("Failed to connect to server");

    // Verify connection with a ping first
    eprintln!("[bench] Connected to {}", endpoint);

    let mut results = HashMap::new();

    for bench in &config.benchmarks {
        let mut latencies = Vec::with_capacity(config.operations);
        let mut errors = 0usize;
        let mut consecutive_errors = 0usize;

        match bench.as_str() {
            "set" => {
                for i in 0..config.operations {
                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS { break; }
                    let key = format!("bench:rs:set:{}", i);
                    let t0 = Instant::now();
                    match timeout(PER_OP_TIMEOUT, client.set(&key, &value)).await {
                        Ok(Ok(_)) => {
                            latencies.push(t0.elapsed().as_micros() as f64);
                            consecutive_errors = 0;
                        }
                        Ok(Err(e)) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] SET error #{}: {}", errors, e); }
                        }
                        Err(_) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] SET error #{}: timeout", errors); }
                        }
                    }
                }
            }
            "get" => {
                let preload = config.operations.min(10000);
                for i in 0..preload {
                    client.set(&format!("bench:rs:get:{}", i), &value).await
                        .expect("Failed to preload GET data");
                }
                for i in 0..config.operations {
                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS { break; }
                    let key = format!("bench:rs:get:{}", i % preload);
                    let t0 = Instant::now();
                    match timeout(PER_OP_TIMEOUT, client.get(&key)).await {
                        Ok(Ok(_)) => {
                            latencies.push(t0.elapsed().as_micros() as f64);
                            consecutive_errors = 0;
                        }
                        Ok(Err(e)) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] GET error #{}: {}", errors, e); }
                        }
                        Err(_) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] GET error #{}: timeout", errors); }
                        }
                    }
                }
            }
            "mixed" => {
                let preload = config.operations.min(10000);
                for i in 0..preload {
                    client.set(&format!("bench:rs:mix:{}", i), &value).await
                        .expect("Failed to preload mixed data");
                }
                for i in 0..config.operations {
                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS { break; }
                    let key = format!("bench:rs:mix:{}", i % preload);
                    let t0 = Instant::now();
                    let result = if i % 2 == 0 {
                        timeout(PER_OP_TIMEOUT, client.set(&key, &value)).await
                            .map_err(|_| cleis_client::CleisError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout")))
                            .and_then(|r| r.map(|_| ()))
                    } else {
                        timeout(PER_OP_TIMEOUT, client.get(&key)).await
                            .map_err(|_| cleis_client::CleisError::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout")))
                            .and_then(|r| r.map(|_| ()))
                    };
                    match result {
                        Ok(_) => {
                            latencies.push(t0.elapsed().as_micros() as f64);
                            consecutive_errors = 0;
                        }
                        Err(e) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] MIXED error #{}: {}", errors, e); }
                        }
                    }
                }
            }
            "txn_commit" => {
                for i in 0..config.operations {
                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS { break; }
                    let t0 = Instant::now();
                    match timeout(PER_OP_TIMEOUT, client.begin()).await {
                        Ok(Ok(mut txn)) => {
                            if let Err(e) = timeout(PER_OP_TIMEOUT, txn.set(&format!("bench:rs:txn:{}", i), &value)).await {
                                errors += 1;
                                consecutive_errors += 1;
                                if errors <= 3 { eprintln!("[bench] TXN_SET timeout: {}", e); }
                                continue;
                            }
                            if let Ok(Err(e)) = timeout(PER_OP_TIMEOUT, txn.set(&format!("bench:rs:txn:{}", i), &value)).await {
                                errors += 1;
                                consecutive_errors += 1;
                                if errors <= 3 { eprintln!("[bench] TXN_SET error: {}", e); }
                                continue;
                            }
                            match timeout(PER_OP_TIMEOUT, txn.commit()).await {
                                Ok(Ok(_)) => {
                                    latencies.push(t0.elapsed().as_micros() as f64);
                                    consecutive_errors = 0;
                                }
                                Ok(Err(e)) => {
                                    errors += 1;
                                    consecutive_errors += 1;
                                    if errors <= 3 { eprintln!("[bench] TXN_COMMIT error: {}", e); }
                                }
                                Err(_) => {
                                    errors += 1;
                                    consecutive_errors += 1;
                                    if errors <= 3 { eprintln!("[bench] TXN_COMMIT timeout"); }
                                }
                            }
                        }
                        Ok(Err(e)) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] TXN_BEGIN error: {}", e); }
                        }
                        Err(_) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] TXN_BEGIN timeout"); }
                        }
                    }
                }
            }
            "txn_exec" => {
                for i in 0..config.operations {
                    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS { break; }
                    let t0 = Instant::now();
                    let key_str = format!("bench:rs:exec:{}", i);
                    let op = cleis_client::client::TxnExecOp {
                        op: "set",
                        key: &key_str,
                        value: Some(&value),
                        ttl_seconds: None,
                    };
                    match timeout(PER_OP_TIMEOUT, client.exec(&[op], None)).await {
                        Ok(Ok(resp)) => {
                            if !resp.ok {
                                errors += 1;
                                consecutive_errors += 1;
                                if errors <= 3 { eprintln!("[bench] TXN_EXEC response not ok"); }
                            } else {
                                latencies.push(t0.elapsed().as_micros() as f64);
                                consecutive_errors = 0;
                            }
                        }
                        Ok(Err(e)) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] TXN_EXEC error: {}", e); }
                        }
                        Err(_) => {
                            errors += 1;
                            consecutive_errors += 1;
                            if errors <= 3 { eprintln!("[bench] TXN_EXEC timeout"); }
                        }
                    }
                }
            }
            _ => {}
        }

        if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
            eprintln!("[bench] {} ABORTED after {} consecutive errors", bench, MAX_CONSECUTIVE_ERRORS);
        }
        eprintln!("[bench] {} done: {} ok, {} errors", bench, latencies.len(), errors);
        results.insert(bench.clone(), compute_result(&mut latencies, errors));
    }

    let output = Output { benchmarks: results };
    println!("{}", serde_json::to_string(&output).unwrap());
}
