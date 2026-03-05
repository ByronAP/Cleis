//! cleis-benchmark — native benchmark tool for Cleis.
//!
//! Equivalent to redis-benchmark: connects directly to Cleis using the CleisBin
//! binary protocol, runs GET/SET/PING operations with configurable pipelining,
//! connection count, and TLS support.
//!
//! Usage:
//!   cleis-benchmark -h 127.0.0.1 -p 6380 -c 30 -n 1000000 -P 50 -t set,get
//!   cleis-benchmark --tls --insecure -c 50 -P 100

use clap::Parser;
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// === CleisBin protocol constants ===
const MAGIC: u16 = 0xC1E1;
const VERSION: u8 = 0x01;
const HEADER_SIZE: usize = 20;

const CMD_GET: u16 = 0x0001;
const CMD_SET: u16 = 0x0002;
const CMD_PING: u16 = 0x00F0;

// === Protocol message types ===
#[derive(Serialize)]
struct GetRequest {
    key: String,
}

#[derive(Serialize)]
struct SetRequest {
    key: String,
    value: Vec<u8>,
}

// === CLI ===
#[derive(Parser)]
#[command(name = "cleis-benchmark", about = "Benchmark tool for Cleis")]
struct Args {
    /// Server hostname
    #[arg(short = 'H', long, default_value = "127.0.0.1")]
    hostname: String,

    /// Server port
    #[arg(short = 'p', long, default_value_t = 6380)]
    port: u16,

    /// Number of parallel connections
    #[arg(short = 'c', long, default_value_t = 50)]
    clients: usize,

    /// Total number of requests
    #[arg(short = 'n', long, default_value_t = 100000)]
    requests: u64,

    /// Pipeline N requests per batch
    #[arg(short = 'P', long, default_value_t = 1)]
    pipeline: usize,

    /// Tests to run (comma separated: set,get,ping)
    #[arg(short = 't', long, default_value = "set,get")]
    tests: String,

    /// Data size in bytes for SET values
    #[arg(short = 'd', long, default_value_t = 32)]
    datasize: usize,

    /// Keyspace length (random keys from 0..N)
    #[arg(short = 'r', long, default_value_t = 100000)]
    keyspace: u64,

    /// Quiet mode — just show query/sec
    #[arg(short = 'q', long)]
    quiet: bool,

    /// Use TLS
    #[arg(long)]
    tls: bool,

    /// Skip TLS certificate verification
    #[arg(long)]
    insecure: bool,
}

// === Frame encoding (zero-alloc where possible) ===
fn encode_frame(buf: &mut Vec<u8>, cmd: u16, corr_id: u64, payload: &[u8]) {
    buf.extend_from_slice(&MAGIC.to_le_bytes());
    buf.push(VERSION);
    buf.push(0); // flags
    buf.extend_from_slice(&corr_id.to_le_bytes());
    buf.extend_from_slice(&cmd.to_le_bytes());
    buf.extend_from_slice(&0u16.to_le_bytes()); // reserved
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
}

/// Pre-encode N pipeline frames for a specific test.
fn build_pipeline_batch(
    test: &str,
    pipeline: usize,
    keyspace: u64,
    datasize: usize,
) -> Vec<Vec<u8>> {
    let mut batches = Vec::new();
    // Pre-build a large batch of frames; we'll rotate through them
    let batch_size = std::cmp::max(pipeline, 256);
    let mut rng_state: u64 = 0xdeadbeef;

    for _ in 0..batch_size {
        // Simple xorshift RNG for key generation
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        let key_id = rng_state % keyspace;

        let mut buf = Vec::with_capacity(HEADER_SIZE + 64);
        match test {
            "set" => {
                let req = SetRequest {
                    key: format!("key:{:012}", key_id),
                    value: vec![b'x'; datasize],
                };
                let payload = rmp_serde::to_vec_named(&req).unwrap();
                encode_frame(&mut buf, CMD_SET, 1, &payload);
            }
            "get" => {
                let req = GetRequest {
                    key: format!("key:{:012}", key_id),
                };
                let payload = rmp_serde::to_vec_named(&req).unwrap();
                encode_frame(&mut buf, CMD_GET, 1, &payload);
            }
            "ping" => {
                encode_frame(&mut buf, CMD_PING, 1, &[]);
            }
            _ => panic!("Unknown test: {}", test),
        }
        batches.push(buf);
    }
    batches
}

/// Connect to Cleis, return split reader/writer.
/// Retries up to 5 times with 1s backoff on TCP or TLS handshake failures.
async fn connect(
    addr: &str,
    tls: bool,
    insecure: bool,
) -> (
    Box<dyn tokio::io::AsyncRead + Unpin + Send>,
    Box<dyn tokio::io::AsyncWrite + Unpin + Send>,
) {
    const MAX_RETRIES: u32 = 5;
    const RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(1);

    for attempt in 1..=MAX_RETRIES {
        // TCP connect
        let stream = match TcpStream::connect(addr).await {
            Ok(s) => s,
            Err(e) => {
                if attempt == MAX_RETRIES {
                    eprintln!(
                        "ERROR: Failed to connect to {} after {} attempts: {}",
                        addr, MAX_RETRIES, e
                    );
                    std::process::exit(1);
                }
                eprintln!(
                    "Connection to {} failed (attempt {}/{}): {}, retrying in {:?}...",
                    addr, attempt, MAX_RETRIES, e, RETRY_DELAY
                );
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        stream.set_nodelay(true).ok();

        if tls {
            let config = if insecure {
                rustls::ClientConfig::builder()
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(InsecureVerifier))
                    .with_no_client_auth()
            } else {
                let mut root_store = rustls::RootCertStore::empty();
                root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                rustls::ClientConfig::builder()
                    .with_root_certificates(root_store)
                    .with_no_client_auth()
            };

            let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
            let domain = rustls_pki_types::ServerName::try_from("localhost").unwrap();
            match connector.connect(domain, stream).await {
                Ok(tls_stream) => {
                    let (r, w) = tokio::io::split(tls_stream);
                    return (Box::new(r), Box::new(w));
                }
                Err(e) => {
                    if attempt == MAX_RETRIES {
                        eprintln!(
                            "ERROR: TLS handshake with {} failed after {} attempts: {}",
                            addr, MAX_RETRIES, e
                        );
                        std::process::exit(1);
                    }
                    eprintln!(
                        "TLS handshake with {} failed (attempt {}/{}): {}, retrying in {:?}...",
                        addr, attempt, MAX_RETRIES, e, RETRY_DELAY
                    );
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
            }
        } else {
            let (r, w) = stream.into_split();
            return (Box::new(r), Box::new(w));
        }
    }

    // Should never reach here, but just in case
    eprintln!("ERROR: Failed to connect to {}", addr);
    std::process::exit(1);
}

/// Skip TLS certificate verification (for self-signed certs).
#[derive(Debug)]
struct InsecureVerifier;

impl rustls::client::danger::ServerCertVerifier for InsecureVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls_pki_types::CertificateDer<'_>,
        _intermediates: &[rustls_pki_types::CertificateDer<'_>],
        _server_name: &rustls_pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Run a single test (e.g., "set" or "get") and return (ops, elapsed).
async fn run_test(addr: &str, args: &Args, test: &str) -> (u64, std::time::Duration) {
    let total = Arc::new(AtomicU64::new(0));
    let target = args.requests;
    let pipeline = args.pipeline;
    let clients = args.clients;

    // Pre-encode frames for each client
    let pre_encoded: Vec<Vec<Vec<u8>>> = (0..clients)
        .map(|_| build_pipeline_batch(test, pipeline, args.keyspace, args.datasize))
        .collect();

    let start = Instant::now();

    let mut handles = Vec::with_capacity(clients);
    for frames_batch in &pre_encoded {
        let addr = addr.to_string();
        let total = total.clone();
        let frames = frames_batch.clone();
        let tls = args.tls;
        let insecure = args.insecure;

        handles.push(tokio::spawn(async move {
            let (mut reader, mut writer) = connect(&addr, tls, insecure).await;

            let batch_count = frames.len();
            let mut frame_idx = 0usize;

            // Writer: fire pipeline batches
            let total_w = total.clone();
            let writer_handle = tokio::spawn(async move {
                let mut write_buf = Vec::with_capacity(pipeline * 128);
                loop {
                    let done_so_far = total_w.load(Ordering::Relaxed);
                    if done_so_far >= target {
                        break;
                    }

                    write_buf.clear();
                    for _ in 0..pipeline {
                        write_buf.extend_from_slice(&frames[frame_idx % batch_count]);
                        frame_idx += 1;
                    }
                    if writer.write_all(&write_buf).await.is_err() {
                        break;
                    }
                    if writer.flush().await.is_err() {
                        break;
                    }
                }
            });

            // Reader: parse responses and count
            let total_r = total.clone();
            let reader_handle = tokio::spawn(async move {
                let mut header = [0u8; HEADER_SIZE];
                loop {
                    let done_so_far = total_r.load(Ordering::Relaxed);
                    if done_so_far >= target {
                        break;
                    }

                    // Read 20-byte header
                    if reader.read_exact(&mut header).await.is_err() {
                        break;
                    }

                    // Parse payload length (bytes 16..20, LE u32)
                    let payload_len =
                        u32::from_le_bytes([header[16], header[17], header[18], header[19]]);

                    // Skip payload
                    if payload_len > 0 {
                        let mut remaining = payload_len as usize;
                        let mut skip_buf = vec![0u8; std::cmp::min(remaining, 8192)];
                        while remaining > 0 {
                            let to_read = std::cmp::min(remaining, skip_buf.len());
                            match reader.read_exact(&mut skip_buf[..to_read]).await {
                                Ok(_) => remaining -= to_read,
                                Err(_) => return,
                            }
                        }
                    }

                    total_r.fetch_add(1, Ordering::Relaxed);
                }
            });

            let _ = tokio::join!(writer_handle, reader_handle);
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    let elapsed = start.elapsed();
    let ops = total.load(Ordering::Relaxed);
    (ops, elapsed)
}

#[tokio::main]
async fn main() {
    // Install ring as the default crypto provider
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install ring crypto provider");

    let args = Args::parse();
    let addr = format!("{}:{}", args.hostname, args.port);

    // Verify connectivity
    {
        let (r, w) = connect(&addr, args.tls, args.insecure).await;
        drop(r);
        drop(w);
    }

    let tls_label = if args.tls { " (TLS)" } else { "" };
    if !args.quiet {
        println!("cleis-benchmark — Cleis native benchmark tool");
        println!("==============================================");
        println!("  Server:    {}{}", addr, tls_label);
        println!("  Clients:   {}", args.clients);
        println!("  Requests:  {}", args.requests);
        println!("  Pipeline:  {}", args.pipeline);
        println!("  Data size: {} bytes", args.datasize);
        println!("  Keyspace:  {}", args.keyspace);
        println!();
    }

    let tests: Vec<&str> = args.tests.split(',').map(|s| s.trim()).collect();

    for test in &tests {
        let (ops, elapsed) = run_test(&addr, &args, test).await;
        let secs = elapsed.as_secs_f64();
        let tps = ops as f64 / secs;

        if args.quiet {
            println!("{}: {:.2} requests per second", test.to_uppercase(), tps);
        } else {
            println!("====== {} ======", test.to_uppercase());
            println!("  {} requests completed in {:.3} seconds", ops, secs);
            println!("  {} parallel clients", args.clients);
            println!("  {} bytes payload", args.datasize);
            println!();
            println!("  {:.2} requests per second", tps);
            println!();
        }
    }
}
