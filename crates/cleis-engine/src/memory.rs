//! Memory tracking and eviction policy management.
//!
//! The [`MemoryManager`] tracks total memory usage across all shards and
//! triggers eviction when the configured memory limit is approached.
//!
//! When `max_memory` is configured as 0 (unlimited), the manager auto-detects
//! the available system RAM and uses that as the effective ceiling. This ensures
//! pressure checks and eviction always function, preventing silent OOM kills.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use crate::message::{ShardHandle, ShardMessage};
use cleis_core::Key;

/// Memory tracking and eviction policy.
pub struct MemoryManager {
    /// Effective memory limit in bytes (with headroom deducted). Always > 0.
    /// If the user configured 0 (unlimited), this is resolved to system RAM.
    pub max_memory: u64,
    /// Raw cgroup/container memory limit in bytes (no headroom deducted).
    /// Used for checking actual process RSS against the real container ceiling.
    /// 0 if not running in a cgroup.
    pub cgroup_limit: u64,
    /// Bytes reserved for runtime overhead (tokio threads, allocator, etc.).
    pub headroom: u64,
    /// Whether max_memory was auto-detected from the system.
    pub auto_detected: bool,
    /// Current total memory across all shards (approximate).
    pub used_memory: AtomicU64,
    /// Active eviction policy.
    pub eviction_policy: EvictionPolicy,
    /// Shared counter tracking total bytes used by all transaction write buffers.
    /// Owned by TransactionManager, observed here for limit checks.
    pub txn_buffer_bytes: Arc<AtomicU64>,
    /// Last warning threshold crossed (0=none, 80=80%, 95=95%). Prevents log spam.
    last_warning_threshold: AtomicU8,
}

/// Eviction policy when memory limit is reached.
#[derive(Clone, Debug)]
pub enum EvictionPolicy {
    /// Do not evict. Return ServerBusy error when memory is full.
    NoEviction,
    /// Evict keys with TTL set, starting with nearest expiry.
    VolatileTtl,
    /// Evict least-recently-used keys (approximated via random sampling).
    AllKeysLru { sample_size: usize },
    /// Evict least-frequently-used keys (approximated via random sampling).
    AllKeysLfu { sample_size: usize },
}

/// Fraction of detected memory reserved for runtime overhead (tokio, TLS,
/// shard channels, DashMaps, connection buffers, sled disk-tier cache,
/// replication buffers, etc.). The tracked `used_memory` only counts
/// data-store values, so we must leave headroom for everything else.
const RUNTIME_HEADROOM_FRACTION: f64 = 0.25;

/// Minimum absolute headroom in bytes (160 MB). Even on small containers,
/// the runtime needs at least this much (includes sled cache + replication).
const RUNTIME_HEADROOM_MIN: u64 = 160 * 1024 * 1024;

/// Detect available memory for data storage, respecting cgroup limits.
///
/// Strategy:
/// 1. Read **available** system RAM (not total) via sysinfo — this accounts
///    for memory already in use by other processes and the OS.
/// 2. On Linux, also check the cgroup limit (Docker/K8s). If a cgroup limit
///    is set, compute available-in-cgroup = limit − current_usage.
/// 3. Take the minimum of (1) and (2).
/// 4. Subtract runtime headroom (20% or 128 MB, whichever is larger) so the
///    data budget leaves room for the process's own allocations.
fn detect_system_memory() -> u64 {
    use sysinfo::System;
    let sys = System::new_with_specifics(
        sysinfo::RefreshKind::new().with_memory(sysinfo::MemoryRefreshKind::everything()),
    );

    // Use available memory — accounts for what other processes are using
    let sys_available = sys.available_memory();
    let sys_total = sys.total_memory();

    // On Linux, check cgroup limits (Docker / Kubernetes)
    let cgroup = read_cgroup_available();

    // Take the most restrictive limit
    let raw_limit = match cgroup {
        Some((cg_limit, cg_available)) => {
            tracing::info!(
                "Memory detection: system total={} MB, system available={} MB, \
                 cgroup limit={} MB, cgroup available={} MB",
                sys_total / (1024 * 1024),
                sys_available / (1024 * 1024),
                cg_limit / (1024 * 1024),
                cg_available / (1024 * 1024),
            );
            // In a container: use cgroup limit as the ceiling
            cg_limit
        }
        None => {
            tracing::info!(
                "Memory detection: system total={} MB, system available={} MB (no cgroup)",
                sys_total / (1024 * 1024),
                sys_available / (1024 * 1024),
            );
            // Not in a container: use system available RAM
            if sys_available > 0 {
                sys_available
            } else if sys_total > 0 {
                sys_total
            } else {
                tracing::warn!("Could not detect system memory, defaulting to 256 MB");
                return 256 * 1024 * 1024;
            }
        }
    };

    // Reserve headroom for runtime — the tracked used_memory only counts
    // data values, not thread stacks, tokio, TLS, channels, DashMaps, etc.
    //
    // Adaptive headroom accounts for actual thread count:
    //   headroom = max(fraction-based, min-floor, thread-based)
    let num_threads = std::thread::available_parallelism()
        .map(|n| n.get() as u64)
        .unwrap_or(4);
    let thread_based = num_threads * 2 * 1024 * 1024 + 32 * 1024 * 1024; // 2MB/thread + 32MB baseline
    let fraction_based = (raw_limit as f64 * RUNTIME_HEADROOM_FRACTION) as u64;
    let headroom = std::cmp::max(
        std::cmp::max(fraction_based, RUNTIME_HEADROOM_MIN),
        thread_based,
    );
    let effective = raw_limit.saturating_sub(headroom);

    tracing::info!(
        "Effective data budget: {} MB (raw {} MB − {} MB headroom [{} threads × 2MB + 32MB baseline])",
        effective / (1024 * 1024),
        raw_limit / (1024 * 1024),
        headroom / (1024 * 1024),
        num_threads,
    );

    // Minimum 16 MB — anything less is unusable
    std::cmp::max(effective, 16 * 1024 * 1024)
}

/// Read cgroup memory limit and current usage from the filesystem.
///
/// Returns `Some((limit, available))` if running inside a cgroup with a
/// memory limit set. Supports both cgroup v2 and v1.
#[cfg(target_os = "linux")]
fn read_cgroup_available() -> Option<(u64, u64)> {
    // --- cgroup v2 (modern Docker, Kubernetes) ---
    if let Ok(max_content) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        let trimmed = max_content.trim();
        if trimmed != "max" {
            if let Ok(limit) = trimmed.parse::<u64>() {
                let current = std::fs::read_to_string("/sys/fs/cgroup/memory.current")
                    .ok()
                    .and_then(|s| s.trim().parse::<u64>().ok())
                    .unwrap_or(0);
                return Some((limit, limit.saturating_sub(current)));
            }
        }
    }

    // --- cgroup v1 (legacy Docker) ---
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
        let trimmed = content.trim();
        if let Ok(limit) = trimmed.parse::<u64>() {
            // cgroup v1 reports a very large number (like 2^63) when unlimited
            if limit < (1u64 << 62) {
                let current =
                    std::fs::read_to_string("/sys/fs/cgroup/memory/memory.usage_in_bytes")
                        .ok()
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .unwrap_or(0);
                return Some((limit, limit.saturating_sub(current)));
            }
        }
    }

    None
}

/// Non-Linux fallback — no cgroup support.
#[cfg(not(target_os = "linux"))]
fn read_cgroup_available() -> Option<(u64, u64)> {
    None
}

/// Read the raw cgroup memory limit (the container ceiling).
/// Returns 0 if not in a cgroup or on non-Linux.
#[cfg(target_os = "linux")]
fn read_cgroup_limit() -> u64 {
    // cgroup v2
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        let trimmed = content.trim();
        if trimmed != "max" {
            if let Ok(limit) = trimmed.parse::<u64>() {
                return limit;
            }
        }
    }
    // cgroup v1
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
        if let Ok(limit) = content.trim().parse::<u64>() {
            if limit < (1u64 << 62) {
                return limit;
            }
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
fn read_cgroup_limit() -> u64 {
    0
}

/// Read the ACTUAL current cgroup memory usage from the kernel.
///
/// Prefers **anonymous RSS** from `memory.stat` (cgroup v2) because it
/// excludes file-backed page cache that the kernel can reclaim before
/// OOM-killing. This prevents sled's disk-tier writes (which inflate
/// page cache) from falsely triggering the memory gate.
///
/// Falls back to `memory.current` / `memory.usage_in_bytes` if `memory.stat`
/// is not available.
#[cfg(target_os = "linux")]
fn read_live_cgroup_usage() -> Option<u64> {
    // cgroup v2: prefer anonymous RSS from memory.stat
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory.stat") {
        for line in content.lines() {
            if let Some(val) = line.strip_prefix("anon ") {
                if let Ok(anon_bytes) = val.trim().parse::<u64>() {
                    return Some(anon_bytes);
                }
            }
        }
    }
    // cgroup v1: try for rss from memory.stat
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.stat") {
        for line in content.lines() {
            if let Some(val) = line.strip_prefix("total_rss ") {
                if let Ok(rss) = val.trim().parse::<u64>() {
                    return Some(rss);
                }
            }
        }
    }
    // Fallback: total usage (includes page cache)
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory.current") {
        if let Ok(usage) = content.trim().parse::<u64>() {
            return Some(usage);
        }
    }
    if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.usage_in_bytes") {
        if let Ok(usage) = content.trim().parse::<u64>() {
            return Some(usage);
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn read_live_cgroup_usage() -> Option<u64> {
    None
}

impl MemoryManager {
    pub fn new(max_memory: u64, policy: EvictionPolicy) -> Self {
        Self::with_txn_counter(max_memory, policy, Arc::new(AtomicU64::new(0)))
    }

    /// Create a MemoryManager that includes transaction buffer memory in limit checks.
    ///
    /// If `max_memory` is 0, auto-detects system RAM and uses it as the limit.
    pub fn with_txn_counter(
        max_memory: u64,
        policy: EvictionPolicy,
        txn_buffer_bytes: Arc<AtomicU64>,
    ) -> Self {
        let system_ram = detect_system_memory();
        let system_mb = system_ram / (1024 * 1024);

        let (effective, auto_detected) = if max_memory == 0 {
            // Check for container environment first
            let cgroup_mem = read_cgroup_limit();
            if cgroup_mem > 0 {
                // In a container: reserve 25% for process overhead (tokio,
                // TLS, allocator fragmentation, network buffers). The cgroup
                // RSS gate now reads anonymous RSS only (not page cache), so
                // sled's disk writes don't inflate the reading.
                let budget = cgroup_mem * 3 / 4;
                let cg_mb = cgroup_mem / (1024 * 1024);
                let budget_mb = budget / (1024 * 1024);
                tracing::info!(
                    "max_memory not set — container cgroup {} MB detected, using {} MB (75%) as data budget",
                    cg_mb,
                    budget_mb
                );
                (budget, true)
            } else {
                tracing::info!(
                    "max_memory not set — auto-detected {} MB system RAM, using as limit",
                    system_mb
                );
                (system_ram, true)
            }
        } else if max_memory > system_ram {
            let configured_mb = max_memory / (1024 * 1024);
            tracing::warn!(
                "max_memory ({} MB) exceeds available system RAM ({} MB) — capping at system RAM",
                configured_mb,
                system_mb
            );
            (system_ram, false)
        } else {
            let mb = max_memory / (1024 * 1024);
            tracing::info!("max_memory configured: {} MB", mb);
            (max_memory, false)
        };

        let cgroup_limit = read_cgroup_limit();
        if cgroup_limit > 0 {
            let cg_mb = cgroup_limit / (1024 * 1024);
            tracing::info!(
                "Container cgroup limit detected: {} MB (live RSS checks enabled)",
                cg_mb
            );
        }

        // Compute headroom: difference between cgroup limit and effective data budget
        let headroom = if cgroup_limit > 0 {
            cgroup_limit.saturating_sub(effective)
        } else {
            0
        };

        MemoryManager {
            max_memory: effective,
            cgroup_limit,
            headroom,
            auto_detected,
            used_memory: AtomicU64::new(0),
            eviction_policy: policy,
            txn_buffer_bytes,
            last_warning_threshold: AtomicU8::new(0),
        }
    }

    /// Check if memory limit has been reached (data store + txn buffers).
    pub fn is_over_limit(&self) -> bool {
        self.total_used() > self.max_memory
    }

    /// Check if allocating `additional_bytes` would push the process near
    /// or past the container's hard memory limit.
    ///
    /// Uses anonymous RSS (not page cache) as the baseline. Returns `true` if:
    /// - Current RSS + additional_bytes would exceed the cgroup limit, OR
    /// - Current RSS alone exceeds 80% of the limit (extreme pressure)
    ///
    /// This prevents the TOCTOU race where writing large values (e.g. 64 MB)
    /// pushes RSS past the cgroup limit between the gate check and allocation.
    pub fn is_process_near_limit(&self, additional_bytes: u64) -> bool {
        if self.cgroup_limit == 0 {
            return false; // Not in a cgroup, can't check
        }
        if let Some(usage) = read_live_cgroup_usage() {
            // Reject if current usage + requested write would exceed the limit
            if usage + additional_bytes >= self.cgroup_limit {
                return true;
            }
            // Also reject if already under extreme pressure (>80% of limit)
            let pressure_threshold = self.cgroup_limit * 4 / 5;
            usage >= pressure_threshold
        } else {
            false
        }
    }

    /// Atomically try to reserve `bytes` of memory for a pending write.
    ///
    /// Two-level gate:
    /// 1. Check live process RSS (cgroup) + write size — catches network buffers,
    ///    allocator overhead, and prevents TOCTOU OOM from large writes.
    /// 2. Atomic `fetch_add` on our tracked data counter — prevents the
    ///    TOCTOU race where N connections pass the check simultaneously.
    ///
    /// Both must pass for the reservation to succeed.
    pub fn try_reserve(&self, bytes: u64) -> bool {
        if self.max_memory == 0 {
            return true; // No limit
        }
        // Gate 1: live process RSS check (write-size-aware)
        if self.is_process_near_limit(bytes) {
            return false;
        }
        // Gate 2: atomic reservation on tracked data
        self.try_reserve_tracked_only(bytes)
    }

    /// Reserve bytes using ONLY the tracked data counter (skip cgroup RSS gate).
    ///
    /// Used after eviction: the engine has freed tracked memory, but process RSS
    /// may still be high because the disk tier (sled) uses memory-mapped files
    /// that inflate RSS. Skipping the RSS gate prevents a catch-22 where
    /// evicting to disk keeps RSS high, which blocks all writes forever.
    pub fn try_reserve_tracked_only(&self, bytes: u64) -> bool {
        if self.max_memory == 0 {
            return true;
        }
        let prev = self.used_memory.fetch_add(bytes, Ordering::AcqRel);
        let new_total = prev
            .saturating_add(bytes)
            .saturating_add(self.txn_buffer_used());
        if new_total > self.max_memory {
            // Over limit — roll back the reservation
            let _ = self
                .used_memory
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| {
                    Some(v.saturating_sub(bytes))
                });
            false
        } else {
            true
        }
    }

    /// Release a reservation that was made by `try_reserve` but whose
    /// write was ultimately rejected or the dispatch layer decided not
    /// to proceed.
    pub fn release_reservation(&self, bytes: u64) {
        let _ = self
            .used_memory
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| {
                Some(v.saturating_sub(bytes))
            });
    }

    /// After a write completes, adjust the reservation to match the actual
    /// memory delta. Call this when the actual bytes written differ from
    /// the estimated reservation (e.g. because a key replacement freed
    /// the old value, or exact serialization overhead differed).
    ///
    /// `reserved` is what `try_reserve` reserved.
    /// `actual` is the real memory used by the write.
    pub fn adjust_reservation(&self, reserved: u64, actual: u64) {
        if actual > reserved {
            self.used_memory
                .fetch_add(actual - reserved, Ordering::Relaxed);
        } else if reserved > actual {
            let _ = self
                .used_memory
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                    Some(v.saturating_sub(reserved - actual))
                });
        }
    }

    /// Add to memory usage tracking.
    pub fn track_alloc(&self, bytes: u64) {
        self.used_memory.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Subtract from memory usage tracking.
    pub fn track_free(&self, bytes: u64) {
        let _ = self
            .used_memory
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(bytes))
            });
    }

    /// Current data store memory usage (excludes txn buffers).
    pub fn used(&self) -> u64 {
        self.used_memory.load(Ordering::Relaxed)
    }

    /// Current transaction buffer memory usage.
    pub fn txn_buffer_used(&self) -> u64 {
        self.txn_buffer_bytes.load(Ordering::Relaxed)
    }

    /// Total memory usage (data store + txn buffers).
    pub fn total_used(&self) -> u64 {
        self.used() + self.txn_buffer_used()
    }

    /// Check memory pressure and log warnings at thresholds.
    ///
    /// Call periodically from dispatch. Uses `last_warning_threshold` to
    /// avoid spamming logs — only logs when crossing a threshold boundary.
    pub fn check_pressure(&self) {
        // max_memory is always > 0 (auto-detected if not configured)
        let used = self.total_used();
        let pct = (used as f64 / self.max_memory as f64 * 100.0) as u8;
        let threshold = if pct >= 95 {
            95
        } else if pct >= 80 {
            80
        } else {
            0
        };
        let prev = self
            .last_warning_threshold
            .swap(threshold, Ordering::Relaxed);
        if threshold > prev {
            // Crossing upward: log warning
            let data_mb = self.used() as f64 / 1_048_576.0;
            let txn_mb = self.txn_buffer_used() as f64 / 1_048_576.0;
            let max_mb = self.max_memory as f64 / 1_048_576.0;
            if threshold >= 95 {
                tracing::error!(
                    "Memory pressure CRITICAL: {:.1}% ({:.1} MB data + {:.1} MB txn / {:.1} MB max)",
                    pct,
                    data_mb,
                    txn_mb,
                    max_mb
                );
            } else {
                tracing::warn!(
                    "Memory pressure HIGH: {:.1}% ({:.1} MB data + {:.1} MB txn / {:.1} MB max)",
                    pct,
                    data_mb,
                    txn_mb,
                    max_mb
                );
            }
        }
    }

    /// Try to evict keys to reduce memory pressure.
    ///
    /// Returns the total bytes freed by eviction.
    /// Should be called before every SET when `is_over_limit()` returns true.
    pub async fn try_evict(&self, shards: &[ShardHandle]) -> u64 {
        if !self.is_over_limit() {
            return 0;
        }

        match &self.eviction_policy {
            EvictionPolicy::NoEviction => 0,

            EvictionPolicy::VolatileTtl => {
                // For VolatileTtl, we trigger TTL ticks on all shards
                // which will expire keys with nearest expiry.
                // The actual eviction happens through the TTL wheel.
                for shard in shards {
                    let _ = shard.sender.try_send(ShardMessage::TtlTick);
                }
                0 // Freed bytes tracked via shard stats
            }

            EvictionPolicy::AllKeysLru { sample_size } => {
                self.evict_by_sampling(shards, *sample_size, true).await
            }

            EvictionPolicy::AllKeysLfu { sample_size } => {
                self.evict_by_sampling(shards, *sample_size, false).await
            }
        }
    }

    /// Sample keys from a random shard and evict all sampled keys.
    ///
    /// Previous behavior evicted only the single worst candidate per sample,
    /// which was far too slow under heavy write pressure. Now evicts the entire
    /// batch to keep up with incoming writes.
    async fn evict_by_sampling(
        &self,
        shards: &[ShardHandle],
        sample_size: usize,
        _use_lru: bool,
    ) -> u64 {
        if shards.is_empty() {
            return 0;
        }

        // Pick a shard (round-robin based on usage count)
        let shard_idx = (self.used_memory.load(Ordering::Relaxed) as usize) % shards.len();
        let shard = &shards[shard_idx];

        // Sample keys from the shard
        let (tx, rx) = tokio::sync::oneshot::channel();
        if shard
            .sender
            .try_send(ShardMessage::SampleKeys {
                count: sample_size,
                reply: tx,
            })
            .is_err()
        {
            return 0;
        }

        let samples = match rx.await {
            Ok(s) => s,
            Err(_) => return 0,
        };

        if samples.is_empty() {
            return 0;
        }

        // Evict ALL sampled keys (not just one — need throughput under pressure)
        let evict_keys: Vec<Key> = samples.into_iter().map(|(k, _)| k).collect();

        // Send eviction request for the entire batch
        let (tx, rx) = tokio::sync::oneshot::channel();
        if shard
            .sender
            .try_send(ShardMessage::Evict {
                keys: evict_keys,
                reply: tx,
            })
            .is_err()
        {
            return 0;
        }

        match rx.await {
            Ok(freed) => {
                self.track_free(freed);
                freed
            }
            Err(_) => 0,
        }
    }

    /// Log a complete memory diagnostic snapshot.
    ///
    /// Shows internal counters (data, txn), cgroup RSS, cgroup limit,
    /// and the gap between tracked and actual memory usage.
    pub fn log_diagnostics(&self) {
        let data_mb = self.used() as f64 / 1_048_576.0;
        let txn_mb = self.txn_buffer_used() as f64 / 1_048_576.0;
        let tracked_total_mb = self.total_used() as f64 / 1_048_576.0;
        let max_mb = self.max_memory as f64 / 1_048_576.0;

        let cgroup_rss_mb = read_live_cgroup_usage()
            .map(|u| u as f64 / 1_048_576.0)
            .unwrap_or(0.0);
        let cgroup_limit_mb = self.cgroup_limit as f64 / 1_048_576.0;
        let gap_mb = cgroup_rss_mb - tracked_total_mb;
        let pct_of_limit = if self.cgroup_limit > 0 {
            (read_live_cgroup_usage().unwrap_or(0) as f64 / self.cgroup_limit as f64) * 100.0
        } else {
            0.0
        };

        tracing::info!(
            "MEM_DIAG | tracked: {:.1} MB (data={:.1} txn={:.1}) | max={:.1} MB | cgroup_rss={:.1} MB | cgroup_limit={:.1} MB ({:.0}%) | untracked_gap={:.1} MB",
            tracked_total_mb,
            data_mb,
            txn_mb,
            max_mb,
            cgroup_rss_mb,
            cgroup_limit_mb,
            pct_of_limit,
            gap_mb,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_memory_tracking() {
        let mgr = MemoryManager::new(1_000_000, EvictionPolicy::NoEviction);
        assert!(!mgr.is_over_limit());
        assert_eq!(mgr.used(), 0);

        mgr.track_alloc(500_000);
        assert_eq!(mgr.used(), 500_000);
        assert!(!mgr.is_over_limit());

        mgr.track_alloc(600_000);
        assert_eq!(mgr.used(), 1_100_000);
        assert!(mgr.is_over_limit());

        mgr.track_free(200_000);
        assert_eq!(mgr.used(), 900_000);
        assert!(!mgr.is_over_limit());
    }

    #[test]
    fn test_auto_detect_memory() {
        // max_memory=0 should resolve to system RAM, not zero
        let mgr = MemoryManager::new(0, EvictionPolicy::NoEviction);
        assert!(mgr.max_memory > 0, "auto-detected limit should be > 0");
        assert!(mgr.auto_detected, "should be marked as auto-detected");
        assert!(!mgr.is_over_limit());
    }

    #[test]
    fn test_over_limit_caps_at_system_ram() {
        // If configured value massively exceeds system RAM, it should be capped
        let absurd_limit = 1024 * 1024 * 1024 * 1024; // 1 TB
        let mgr = MemoryManager::new(absurd_limit, EvictionPolicy::NoEviction);
        assert!(
            mgr.max_memory < absurd_limit,
            "should be capped below the absurd 1TB config (got {} MB)",
            mgr.max_memory / (1024 * 1024)
        );
        // Should be reasonable — at least 16 MB (minimum floor)
        assert!(
            mgr.max_memory >= 16 * 1024 * 1024,
            "should be at least 16 MB"
        );
    }
}
