//! Cleis server binary entry point.
//!
//! Parses CLI arguments, loads configuration, initializes the engine,
//! and starts TCP/gRPC/admin listeners.

use clap::Parser;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "cleis-server",
    about = "Cleis high-performance key-value store"
)]
struct Cli {
    /// Path to configuration file
    #[arg(short, long)]
    config: Option<String>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse().unwrap()))
        .init();

    // Initialize rustls process-wide default crypto provider (required by rustls 0.22/0.23+)
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let config = cleis_server::ServerConfig::load(cli.config.as_deref());

    // Determine worker thread count.
    // Config value > 0 takes priority, else auto-detect from cgroup memory.
    let worker_threads = if config.server.worker_threads > 0 {
        config.server.worker_threads
    } else {
        auto_detect_threads()
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()?;

    runtime.block_on(async {
        tracing::info!(
            "Starting Cleis server on {}:{} ({} worker threads)",
            config.server.bind_address,
            config.server.port,
            worker_threads,
        );

        cleis_server::run(config).await
    })
}

/// Auto-detect the optimal number of tokio worker threads.
///
/// In containers, the host may expose many CPUs (e.g. 24) but the memory
/// limit may be small (256 MB). Each tokio worker thread consumes ~2 MB
/// of stack space. We cap threads to: `min(num_cpus, max(2, cgroup_mb / 64))`.
///
/// Outside containers (no cgroup limit), we use the standard `num_cpus` default.
fn auto_detect_threads() -> usize {
    let num_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);

    // Try to read cgroup memory limit
    let cgroup_limit_mb = read_cgroup_limit_mb();

    match cgroup_limit_mb {
        Some(mb) => {
            // In a container: cap threads to avoid stack overhead eating into data budget
            let mem_based = std::cmp::max(2, mb / 64);
            let capped = std::cmp::min(num_cpus, mem_based);
            tracing::info!(
                "Auto-detected {} worker threads (cgroup: {} MB, {} CPUs visible)",
                capped,
                mb,
                num_cpus,
            );
            capped
        }
        None => {
            // Not in a container: use all CPUs
            tracing::info!(
                "Auto-detected {} worker threads ({} CPUs)",
                num_cpus,
                num_cpus
            );
            num_cpus
        }
    }
}

/// Read the cgroup v2 or v1 memory limit in MB.
fn read_cgroup_limit_mb() -> Option<usize> {
    // cgroup v2
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        let s = s.trim();
        if s != "max"
            && let Ok(bytes) = s.parse::<u64>()
        {
            return Some((bytes / (1024 * 1024)) as usize);
        }
    }
    // cgroup v1
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        && let Ok(bytes) = s.trim().parse::<u64>()
    {
        // v1 reports a very large number when unlimited
        if bytes < 1 << 50 {
            return Some((bytes / (1024 * 1024)) as usize);
        }
    }
    None
}
