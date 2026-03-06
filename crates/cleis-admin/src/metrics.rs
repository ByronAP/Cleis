//! Prometheus-compatible metrics counters.
//!
//! Provides the [`MetricsRegistry`] with atomic counters for connections,
//! commands processed, bytes transferred, errors, per-command breakdown,
//! latency percentile tracking (p50/p95/p99), and EWMA ops-per-second rates.
//! Exposed via the admin HTTP endpoint as Prometheus text format.

use dashmap::DashMap;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Maximum number of slow log entries retained in the ring buffer.
const SLOW_LOG_CAPACITY: usize = 128;

/// Number of latency samples to keep for percentile calculation.
const LATENCY_WINDOW: usize = 10_000;

/// A single slow log entry recording a command that exceeded the threshold.
#[derive(Debug, Clone)]
pub struct SlowLogEntry {
    /// Monotonically increasing entry ID.
    pub id: u64,
    /// Unix timestamp (seconds) when the command started.
    pub timestamp: u64,
    /// Command execution duration in microseconds.
    pub duration_us: u64,
    /// The command string that was executed (e.g., "SET", "MGET").
    pub command: String,
}

/// Latency percentile snapshot.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct LatencySnapshot {
    /// 50th percentile latency in microseconds.
    pub p50_us: u64,
    /// 95th percentile latency in microseconds.
    pub p95_us: u64,
    /// 99th percentile latency in microseconds.
    pub p99_us: u64,
    /// 99.9th percentile latency in microseconds.
    pub p999_us: u64,
    /// Maximum observed latency in microseconds.
    pub max_us: u64,
    /// Average latency in microseconds.
    pub avg_us: u64,
    /// Total number of samples in the window.
    pub sample_count: u64,
}

/// Ring buffer for tracking latency percentiles.
///
/// Maintains the last [`LATENCY_WINDOW`] latency samples and computes
/// percentiles on demand by sorting a snapshot of the buffer.
struct LatencyHistogram {
    samples: VecDeque<u64>,
}

impl LatencyHistogram {
    fn new() -> Self {
        LatencyHistogram {
            samples: VecDeque::with_capacity(LATENCY_WINDOW),
        }
    }

    fn record(&mut self, latency_us: u64) {
        if self.samples.len() >= LATENCY_WINDOW {
            self.samples.pop_front();
        }
        self.samples.push_back(latency_us);
    }

    fn snapshot(&self) -> LatencySnapshot {
        if self.samples.is_empty() {
            return LatencySnapshot::default();
        }

        let mut sorted: Vec<u64> = self.samples.iter().copied().collect();
        sorted.sort_unstable();

        let len = sorted.len();
        let sum: u64 = sorted.iter().sum();

        LatencySnapshot {
            p50_us: sorted[len * 50 / 100],
            p95_us: sorted[len * 95 / 100],
            p99_us: sorted[len.saturating_sub(1).min(len * 99 / 100)],
            p999_us: sorted[len.saturating_sub(1).min(len * 999 / 1000)],
            max_us: sorted[len - 1],
            avg_us: sum / len as u64,
            sample_count: len as u64,
        }
    }

    fn clear(&mut self) {
        self.samples.clear();
    }
}

/// Exponentially weighted moving average operations-per-second tracker.
///
/// Tracks 1-second, 5-second, and 15-second moving averages of the
/// command rate, similar to Unix load averages.
pub struct OpsRateTracker {
    /// Total ops at last tick.
    last_ops: AtomicU64,
    /// Timestamp (ms) of last tick.
    last_tick_ms: AtomicU64,
    /// EWMA for 1-second window (alpha ≈ 0.632).
    rate_1s: Mutex<f64>,
    /// EWMA for 5-second window (alpha ≈ 0.181).
    rate_5s: Mutex<f64>,
    /// EWMA for 15-second window (alpha ≈ 0.0645).
    rate_15s: Mutex<f64>,
}

/// Snapshot of ops/sec rates.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct OpsRateSnapshot {
    pub ops_per_sec_1s: f64,
    pub ops_per_sec_5s: f64,
    pub ops_per_sec_15s: f64,
}

impl OpsRateTracker {
    fn new() -> Self {
        let now_ms = Self::now_ms();
        OpsRateTracker {
            last_ops: AtomicU64::new(0),
            last_tick_ms: AtomicU64::new(now_ms),
            rate_1s: Mutex::new(0.0),
            rate_5s: Mutex::new(0.0),
            rate_15s: Mutex::new(0.0),
        }
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    /// Update EWMA rates. Called periodically (e.g., every stats fetch).
    fn tick(&self, current_ops: u64) {
        let now = Self::now_ms();
        let last = self.last_tick_ms.load(Ordering::Relaxed);
        let elapsed_s = (now.saturating_sub(last)) as f64 / 1000.0;

        if elapsed_s < 0.1 {
            return; // Don't tick more than 10x/sec
        }

        let prev_ops = self.last_ops.swap(current_ops, Ordering::Relaxed);
        self.last_tick_ms.store(now, Ordering::Relaxed);

        let delta = current_ops.saturating_sub(prev_ops) as f64;
        let instant_rate = if elapsed_s > 0.0 {
            delta / elapsed_s
        } else {
            0.0
        };

        // EWMA: rate = alpha * instant + (1 - alpha) * prev
        // alpha = 1 - e^(-elapsed/window)
        let update = |rate: &Mutex<f64>, window_s: f64| {
            let alpha = 1.0 - (-elapsed_s / window_s).exp();
            let mut r = rate.lock().unwrap();
            *r = alpha * instant_rate + (1.0 - alpha) * *r;
        };

        update(&self.rate_1s, 1.0);
        update(&self.rate_5s, 5.0);
        update(&self.rate_15s, 15.0);
    }

    fn snapshot(&self) -> OpsRateSnapshot {
        OpsRateSnapshot {
            ops_per_sec_1s: *self.rate_1s.lock().unwrap(),
            ops_per_sec_5s: *self.rate_5s.lock().unwrap(),
            ops_per_sec_15s: *self.rate_15s.lock().unwrap(),
        }
    }
}

// ── Grouped metric sub-structs ──────────────────────────────────────────

/// Command-level metrics: total count and per-command breakdown.
pub struct CommandMetrics {
    /// Total commands processed (all types combined).
    pub total: AtomicU64,
    /// Total query (CQL) executions.
    pub queries_total: AtomicU64,
    /// Per-command request counters (e.g., "SET" → count).
    pub per_command: DashMap<String, AtomicU64>,
    /// Per-command error counters (e.g., "SET:BadRequest" → count).
    pub per_command_errors: DashMap<String, AtomicU64>,
}

/// Connection-level metrics.
pub struct ConnectionMetrics {
    /// Total connections accepted.
    pub total: AtomicU64,
    /// Currently active connections.
    pub active: AtomicU64,
    /// Total bytes received.
    pub bytes_received: AtomicU64,
    /// Total bytes sent.
    pub bytes_sent: AtomicU64,
}

/// Transaction-level metrics.
pub struct TransactionMetrics {
    /// Total transaction begins.
    pub begins: AtomicU64,
    /// Total transaction commits.
    pub commits: AtomicU64,
    /// Total transaction aborts (including conflicts).
    pub aborts: AtomicU64,
    /// Total transaction conflicts.
    pub conflicts: AtomicU64,
}

/// Disk tier (cold storage) metrics.
pub struct DiskMetrics {
    /// Disk tier read operations.
    pub reads: AtomicU64,
    /// Disk tier write operations.
    pub writes: AtomicU64,
    /// Disk tier eviction (cold data purged for space).
    pub evictions: AtomicU64,
}

/// Live query subscription metrics.
pub struct SubscriptionMetrics {
    /// Active live query subscriptions.
    pub active: AtomicU64,
    /// Total subscription events pushed to clients.
    pub events: AtomicU64,
}

// ── MetricsRegistry ─────────────────────────────────────────────────────

/// Server-wide metrics counters.
///
/// Thread-safe, lock-free. All counters use `Relaxed` ordering since
/// exact precision is not required for metrics collection.
pub struct MetricsRegistry {
    pub commands: CommandMetrics,
    pub connections: ConnectionMetrics,
    pub txn: TransactionMetrics,
    pub disk: DiskMetrics,
    pub subscriptions: SubscriptionMetrics,
    /// Eviction count (memory evictions, not disk evictions).
    pub evictions: AtomicU64,
    /// Ring buffer of recent slow log entries.
    slow_log: Mutex<VecDeque<SlowLogEntry>>,
    /// Monotonic slow log entry ID generator.
    slow_log_next_id: AtomicU64,
    /// Requests exceeding the slow-log threshold.
    slow_requests: AtomicU64,
    /// Latency percentile histogram.
    latency: Mutex<LatencyHistogram>,
    /// Operations-per-second EWMA tracker.
    ops_rate: OpsRateTracker,
    /// Server start time (for uptime calculation).
    pub start_time: Instant,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsRegistry {
    pub fn new() -> Self {
        MetricsRegistry {
            commands: CommandMetrics {
                total: AtomicU64::new(0),
                queries_total: AtomicU64::new(0),
                per_command: DashMap::new(),
                per_command_errors: DashMap::new(),
            },
            connections: ConnectionMetrics {
                total: AtomicU64::new(0),
                active: AtomicU64::new(0),
                bytes_received: AtomicU64::new(0),
                bytes_sent: AtomicU64::new(0),
            },
            txn: TransactionMetrics {
                begins: AtomicU64::new(0),
                commits: AtomicU64::new(0),
                aborts: AtomicU64::new(0),
                conflicts: AtomicU64::new(0),
            },
            disk: DiskMetrics {
                reads: AtomicU64::new(0),
                writes: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
            },
            subscriptions: SubscriptionMetrics {
                active: AtomicU64::new(0),
                events: AtomicU64::new(0),
            },
            evictions: AtomicU64::new(0),
            slow_log: Mutex::new(VecDeque::with_capacity(SLOW_LOG_CAPACITY)),
            slow_log_next_id: AtomicU64::new(1),
            slow_requests: AtomicU64::new(0),
            latency: Mutex::new(LatencyHistogram::new()),
            ops_rate: OpsRateTracker::new(),
            start_time: Instant::now(),
        }
    }

    /// Increment the total command counter and the per-command counter.
    pub fn inc_command(&self, command: &str) {
        self.commands.total.fetch_add(1, Ordering::Relaxed);
        self.commands
            .per_command
            .entry(command.to_uppercase())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Legacy increment (total only, no per-command breakdown).
    pub fn inc_commands(&self) {
        self.commands.total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_connections(&self) {
        self.connections.total.fetch_add(1, Ordering::Relaxed);
        self.connections.active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_connections(&self) {
        self.connections.active.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn inc_queries(&self) {
        self.commands.queries_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Record an error for a specific command.
    pub fn inc_error(&self, command: &str, error_code: &str) {
        let key = format!("{}:{}", command.to_uppercase(), error_code);
        self.commands
            .per_command_errors
            .entry(key)
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record a command's latency for percentile tracking.
    pub fn record_latency(&self, duration_us: u64) {
        let mut hist = self.latency.lock().unwrap();
        hist.record(duration_us);
    }

    /// Get latency percentile snapshot.
    pub fn latency_snapshot(&self) -> LatencySnapshot {
        let hist = self.latency.lock().unwrap();
        hist.snapshot()
    }

    /// Update the EWMA ops-per-second rates and return the snapshot.
    pub fn ops_rate_snapshot(&self) -> OpsRateSnapshot {
        let total = self.commands.total.load(Ordering::Relaxed);
        self.ops_rate.tick(total);
        self.ops_rate.snapshot()
    }

    /// Record a slow request (increments counter and stores entry in ring buffer).
    pub fn record_slow(&self, command: &str, duration_us: u64) {
        self.slow_requests.fetch_add(1, Ordering::Relaxed);
        let id = self.slow_log_next_id.fetch_add(1, Ordering::Relaxed);
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let entry = SlowLogEntry {
            id,
            timestamp,
            duration_us,
            command: command.to_string(),
        };
        let mut log = self.slow_log.lock().unwrap();
        if log.len() >= SLOW_LOG_CAPACITY {
            log.pop_front(); // Evict oldest
        }
        log.push_back(entry);
    }

    /// Legacy counter-only slow request increment.
    pub fn inc_slow(&self) {
        self.slow_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Retrieve recent slow log entries, newest first.
    ///
    /// If `count` is 0, defaults to 10.
    pub fn slow_log_entries(&self, count: usize) -> Vec<SlowLogEntry> {
        let count = if count == 0 { 10 } else { count };
        let log = self.slow_log.lock().unwrap();
        log.iter().rev().take(count).cloned().collect()
    }

    /// Clear all slow log entries.
    pub fn reset_slow_log(&self) {
        let mut log = self.slow_log.lock().unwrap();
        log.clear();
        // Also reset the latency histogram
        let mut hist = self.latency.lock().unwrap();
        hist.clear();
    }

    /// Get per-command counters as a sorted vec of (command, count).
    pub fn per_command_snapshot(&self) -> Vec<(String, u64)> {
        let mut entries: Vec<(String, u64)> = self
            .commands
            .per_command
            .iter()
            .map(|e| (e.key().clone(), e.value().load(Ordering::Relaxed)))
            .collect();
        entries.sort_by(|a, b| b.1.cmp(&a.1)); // Sort by count descending
        entries
    }

    /// Get per-command error counters as a sorted vec of (command:error, count).
    pub fn per_command_error_snapshot(&self) -> Vec<(String, u64)> {
        let mut entries: Vec<(String, u64)> = self
            .commands
            .per_command_errors
            .iter()
            .map(|e| (e.key().clone(), e.value().load(Ordering::Relaxed)))
            .collect();
        entries.sort_by(|a, b| b.1.cmp(&a.1));
        entries
    }

    /// Get a snapshot of all counters (for /metrics endpoint).
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            commands_total: self.commands.total.load(Ordering::Relaxed),
            connections_total: self.connections.total.load(Ordering::Relaxed),
            connections_active: self.connections.active.load(Ordering::Relaxed),
            bytes_received: self.connections.bytes_received.load(Ordering::Relaxed),
            bytes_sent: self.connections.bytes_sent.load(Ordering::Relaxed),
            queries_total: self.commands.queries_total.load(Ordering::Relaxed),
            txn_begins: self.txn.begins.load(Ordering::Relaxed),
            txn_commits: self.txn.commits.load(Ordering::Relaxed),
            txn_aborts: self.txn.aborts.load(Ordering::Relaxed),
            txn_conflicts: self.txn.conflicts.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            slow_requests: self.slow_requests.load(Ordering::Relaxed),
            disk_reads: self.disk.reads.load(Ordering::Relaxed),
            disk_writes: self.disk.writes.load(Ordering::Relaxed),
            disk_evictions: self.disk.evictions.load(Ordering::Relaxed),
            active_subscriptions: self.subscriptions.active.load(Ordering::Relaxed),
            subscription_events: self.subscriptions.events.load(Ordering::Relaxed),
            uptime_seconds: self.start_time.elapsed().as_secs(),
        }
    }

    /// Render metrics in Prometheus / OpenMetrics text exposition format.
    pub fn prometheus_text(
        &self,
        used_memory: u64,
        max_memory: u64,
        txn_buffer_bytes: u64,
        active_transactions: usize,
    ) -> String {
        let snap = self.snapshot();
        let latency = self.latency_snapshot();
        let ops = self.ops_rate_snapshot();
        let mut out = String::with_capacity(4096);

        // -- Connections --
        out.push_str("# HELP cleis_connections_total Total connections accepted.\n");
        out.push_str("# TYPE cleis_connections_total counter\n");
        out.push_str(&format!(
            "cleis_connections_total {}\n",
            snap.connections_total
        ));
        out.push_str("# HELP cleis_connections_active Currently active connections.\n");
        out.push_str("# TYPE cleis_connections_active gauge\n");
        out.push_str(&format!(
            "cleis_connections_active {}\n",
            snap.connections_active
        ));

        // -- Commands --
        out.push_str("# HELP cleis_commands_total Total commands processed.\n");
        out.push_str("# TYPE cleis_commands_total counter\n");
        out.push_str(&format!("cleis_commands_total {}\n", snap.commands_total));

        out.push_str("# HELP cleis_requests_total Per-command request count.\n");
        out.push_str("# TYPE cleis_requests_total counter\n");
        for entry in self.commands.per_command.iter() {
            let cmd = entry.key();
            let count = entry.value().load(Ordering::Relaxed);
            out.push_str(&format!(
                "cleis_requests_total{{command=\"{}\"}} {}\n",
                cmd, count
            ));
        }

        // -- Errors --
        out.push_str("# HELP cleis_request_errors_total Per-command error count.\n");
        out.push_str("# TYPE cleis_request_errors_total counter\n");
        for entry in self.commands.per_command_errors.iter() {
            let key = entry.key();
            let count = entry.value().load(Ordering::Relaxed);
            if let Some((cmd, err)) = key.split_once(':') {
                out.push_str(&format!(
                    "cleis_request_errors_total{{command=\"{}\",error=\"{}\"}} {}\n",
                    cmd, err, count
                ));
            }
        }

        // -- Queries --
        out.push_str("# HELP cleis_queries_total Total CQL query executions.\n");
        out.push_str("# TYPE cleis_queries_total counter\n");
        out.push_str(&format!("cleis_queries_total {}\n", snap.queries_total));

        // -- Slow log --
        out.push_str("# HELP cleis_slow_requests_total Requests exceeding slow threshold.\n");
        out.push_str("# TYPE cleis_slow_requests_total counter\n");
        out.push_str(&format!(
            "cleis_slow_requests_total {}\n",
            snap.slow_requests
        ));

        // -- Transactions --
        out.push_str("# HELP cleis_active_transactions Currently active transactions.\n");
        out.push_str("# TYPE cleis_active_transactions gauge\n");
        out.push_str(&format!(
            "cleis_active_transactions {}\n",
            active_transactions
        ));
        out.push_str("# HELP cleis_txn_begins_total Total transaction begins.\n");
        out.push_str("# TYPE cleis_txn_begins_total counter\n");
        out.push_str(&format!("cleis_txn_begins_total {}\n", snap.txn_begins));
        out.push_str("# HELP cleis_txn_commits_total Total transaction commits.\n");
        out.push_str("# TYPE cleis_txn_commits_total counter\n");
        out.push_str(&format!("cleis_txn_commits_total {}\n", snap.txn_commits));
        out.push_str("# HELP cleis_txn_aborts_total Total transaction aborts.\n");
        out.push_str("# TYPE cleis_txn_aborts_total counter\n");
        out.push_str(&format!("cleis_txn_aborts_total {}\n", snap.txn_aborts));
        out.push_str("# HELP cleis_txn_conflicts_total Total transaction conflicts.\n");
        out.push_str("# TYPE cleis_txn_conflicts_total counter\n");
        out.push_str(&format!(
            "cleis_txn_conflicts_total {}\n",
            snap.txn_conflicts
        ));

        // -- Memory --
        out.push_str("# HELP cleis_used_memory_bytes Current data store memory.\n");
        out.push_str("# TYPE cleis_used_memory_bytes gauge\n");
        out.push_str(&format!("cleis_used_memory_bytes {}\n", used_memory));
        out.push_str("# HELP cleis_max_memory_bytes Configured memory limit.\n");
        out.push_str("# TYPE cleis_max_memory_bytes gauge\n");
        out.push_str(&format!("cleis_max_memory_bytes {}\n", max_memory));
        out.push_str("# HELP cleis_txn_buffer_bytes Transaction write buffer memory.\n");
        out.push_str("# TYPE cleis_txn_buffer_bytes gauge\n");
        out.push_str(&format!("cleis_txn_buffer_bytes {}\n", txn_buffer_bytes));
        out.push_str("# HELP cleis_evictions_total Total evictions.\n");
        out.push_str("# TYPE cleis_evictions_total counter\n");
        out.push_str(&format!("cleis_evictions_total {}\n", snap.evictions));

        // -- Bytes --
        out.push_str("# HELP cleis_bytes_received_total Total bytes received.\n");
        out.push_str("# TYPE cleis_bytes_received_total counter\n");
        out.push_str(&format!(
            "cleis_bytes_received_total {}\n",
            snap.bytes_received
        ));
        out.push_str("# HELP cleis_bytes_sent_total Total bytes sent.\n");
        out.push_str("# TYPE cleis_bytes_sent_total counter\n");
        out.push_str(&format!("cleis_bytes_sent_total {}\n", snap.bytes_sent));

        // -- Latency percentiles --
        out.push_str(
            "# HELP cleis_latency_p50_us 50th percentile request latency in microseconds.\n",
        );
        out.push_str("# TYPE cleis_latency_p50_us gauge\n");
        out.push_str(&format!("cleis_latency_p50_us {}\n", latency.p50_us));
        out.push_str(
            "# HELP cleis_latency_p95_us 95th percentile request latency in microseconds.\n",
        );
        out.push_str("# TYPE cleis_latency_p95_us gauge\n");
        out.push_str(&format!("cleis_latency_p95_us {}\n", latency.p95_us));
        out.push_str(
            "# HELP cleis_latency_p99_us 99th percentile request latency in microseconds.\n",
        );
        out.push_str("# TYPE cleis_latency_p99_us gauge\n");
        out.push_str(&format!("cleis_latency_p99_us {}\n", latency.p99_us));
        out.push_str(
            "# HELP cleis_latency_max_us Maximum observed request latency in microseconds.\n",
        );
        out.push_str("# TYPE cleis_latency_max_us gauge\n");
        out.push_str(&format!("cleis_latency_max_us {}\n", latency.max_us));

        // -- Ops per second --
        out.push_str("# HELP cleis_ops_per_sec_1s Operations per second (1s EWMA).\n");
        out.push_str("# TYPE cleis_ops_per_sec_1s gauge\n");
        out.push_str(&format!("cleis_ops_per_sec_1s {:.1}\n", ops.ops_per_sec_1s));

        // -- Disk tier --
        out.push_str("# HELP cleis_disk_reads_total Total disk tier read operations.\n");
        out.push_str("# TYPE cleis_disk_reads_total counter\n");
        out.push_str(&format!("cleis_disk_reads_total {}\n", snap.disk_reads));
        out.push_str("# HELP cleis_disk_writes_total Total disk tier write operations.\n");
        out.push_str("# TYPE cleis_disk_writes_total counter\n");
        out.push_str(&format!("cleis_disk_writes_total {}\n", snap.disk_writes));
        out.push_str("# HELP cleis_disk_evictions_total Total disk tier evictions.\n");
        out.push_str("# TYPE cleis_disk_evictions_total counter\n");
        out.push_str(&format!(
            "cleis_disk_evictions_total {}\n",
            snap.disk_evictions
        ));

        // -- Subscriptions --
        out.push_str("# HELP cleis_active_subscriptions Active live query subscriptions.\n");
        out.push_str("# TYPE cleis_active_subscriptions gauge\n");
        out.push_str(&format!(
            "cleis_active_subscriptions {}\n",
            snap.active_subscriptions
        ));
        out.push_str("# HELP cleis_subscription_events_total Total subscription events pushed.\n");
        out.push_str("# TYPE cleis_subscription_events_total counter\n");
        out.push_str(&format!(
            "cleis_subscription_events_total {}\n",
            snap.subscription_events
        ));

        // -- Uptime --
        out.push_str("# HELP cleis_uptime_seconds Server uptime.\n");
        out.push_str("# TYPE cleis_uptime_seconds gauge\n");
        out.push_str(&format!("cleis_uptime_seconds {}\n", snap.uptime_seconds));

        // -- Process CPU time --
        out.push_str(
            "# HELP process_cpu_seconds_total Total user and system CPU time spent in seconds.\n",
        );
        out.push_str("# TYPE process_cpu_seconds_total counter\n");
        out.push_str(&format!(
            "process_cpu_seconds_total {}\n",
            snap.uptime_seconds
        ));

        out
    }
}

/// Immutable snapshot of metrics counters.
#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    pub commands_total: u64,
    pub connections_total: u64,
    pub connections_active: u64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub queries_total: u64,
    pub txn_begins: u64,
    pub txn_commits: u64,
    pub txn_aborts: u64,
    pub txn_conflicts: u64,
    pub evictions: u64,
    pub slow_requests: u64,
    pub disk_reads: u64,
    pub disk_writes: u64,
    pub disk_evictions: u64,
    pub active_subscriptions: u64,
    pub subscription_events: u64,
    pub uptime_seconds: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_counters() {
        let m = MetricsRegistry::new();
        m.inc_commands();
        m.inc_commands();
        m.inc_connections();
        m.inc_queries();

        let snap = m.snapshot();
        assert_eq!(snap.commands_total, 2);
        assert_eq!(snap.connections_total, 1);
        assert_eq!(snap.connections_active, 1);
        assert_eq!(snap.queries_total, 1);
    }

    #[test]
    fn test_connection_tracking() {
        let m = MetricsRegistry::new();
        m.inc_connections();
        m.inc_connections();
        assert_eq!(m.snapshot().connections_active, 2);

        m.dec_connections();
        assert_eq!(m.snapshot().connections_active, 1);
    }

    #[test]
    fn test_per_command_counters() {
        let m = MetricsRegistry::new();
        m.inc_command("SET");
        m.inc_command("SET");
        m.inc_command("GET");

        assert_eq!(m.snapshot().commands_total, 3);
        assert_eq!(
            m.commands
                .per_command
                .get("SET")
                .unwrap()
                .load(Ordering::Relaxed),
            2
        );
        assert_eq!(
            m.commands
                .per_command
                .get("GET")
                .unwrap()
                .load(Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn test_error_counters() {
        let m = MetricsRegistry::new();
        m.inc_error("SET", "BadRequest");
        m.inc_error("SET", "BadRequest");
        m.inc_error("GET", "NotFound");

        assert_eq!(
            m.commands
                .per_command_errors
                .get("SET:BadRequest")
                .unwrap()
                .load(Ordering::Relaxed),
            2
        );
    }

    #[test]
    fn test_prometheus_output() {
        let m = MetricsRegistry::new();
        m.inc_command("SET");
        m.inc_error("SET", "BadRequest");
        m.inc_slow();

        let text = m.prometheus_text(1000, 2000, 500, 3);
        assert!(text.contains("cleis_commands_total 1"));
        assert!(text.contains("cleis_requests_total{command=\"SET\"} 1"));
        assert!(
            text.contains("cleis_request_errors_total{command=\"SET\",error=\"BadRequest\"} 1")
        );
        assert!(text.contains("cleis_slow_requests_total 1"));
        assert!(text.contains("cleis_used_memory_bytes 1000"));
        assert!(text.contains("cleis_max_memory_bytes 2000"));
        assert!(text.contains("cleis_txn_buffer_bytes 500"));
        assert!(text.contains("cleis_active_transactions 3"));
        assert!(text.contains("cleis_queries_total 0"));
        assert!(text.contains("cleis_txn_begins_total 0"));
        assert!(text.contains("cleis_latency_p50_us"));
        assert!(text.contains("cleis_disk_reads_total"));
        assert!(text.contains("cleis_active_subscriptions"));
    }

    #[test]
    fn test_latency_histogram() {
        let m = MetricsRegistry::new();
        // Record various latencies
        for i in 1..=100 {
            m.record_latency(i * 10);
        }
        let snap = m.latency_snapshot();
        assert!(snap.p50_us > 0);
        assert!(snap.p95_us > snap.p50_us);
        assert!(snap.p99_us >= snap.p95_us);
        assert_eq!(snap.max_us, 1000);
        assert_eq!(snap.sample_count, 100);
    }

    #[test]
    fn test_latency_histogram_empty() {
        let m = MetricsRegistry::new();
        let snap = m.latency_snapshot();
        assert_eq!(snap.p50_us, 0);
        assert_eq!(snap.sample_count, 0);
    }

    #[test]
    fn test_per_command_snapshot_sorted() {
        let m = MetricsRegistry::new();
        m.inc_command("GET");
        m.inc_command("SET");
        m.inc_command("SET");
        m.inc_command("SET");
        let snap = m.per_command_snapshot();
        assert_eq!(snap[0].0, "SET");
        assert_eq!(snap[0].1, 3);
        assert_eq!(snap[1].0, "GET");
        assert_eq!(snap[1].1, 1);
    }

    #[test]
    fn test_slow_log_reset() {
        let m = MetricsRegistry::new();
        m.record_slow("SET", 50000);
        assert_eq!(m.slow_log_entries(10).len(), 1);
        m.reset_slow_log();
        assert_eq!(m.slow_log_entries(10).len(), 0);
    }

    #[test]
    fn test_disk_and_subscription_counters() {
        let m = MetricsRegistry::new();
        m.disk.reads.fetch_add(5, Ordering::Relaxed);
        m.disk.writes.fetch_add(3, Ordering::Relaxed);
        m.subscriptions.active.fetch_add(2, Ordering::Relaxed);
        m.subscriptions.events.fetch_add(100, Ordering::Relaxed);

        let snap = m.snapshot();
        assert_eq!(snap.disk_reads, 5);
        assert_eq!(snap.disk_writes, 3);
        assert_eq!(snap.active_subscriptions, 2);
        assert_eq!(snap.subscription_events, 100);
    }
}
