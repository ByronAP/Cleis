//! Hybrid Logical Clock (HLC) timestamp implementation.
//!
//! The HLC combines a physical wall-clock component with a logical counter to
//! provide causal ordering across distributed nodes without requiring tight
//! clock synchronization. Timestamps are packed into a single `u64` for
//! efficient storage and comparison.
//!
//! Layout: `[wall_ms: 48 bits][logical: 16 bits]`

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Maximum tolerated clock drift between nodes (milliseconds).
///
/// If a remote node's wall clock is more than this many milliseconds ahead
/// of local time, the message is rejected to prevent unbounded clock skew
/// from propagating through the cluster.
pub const MAX_CLOCK_DRIFT_MS: u64 = 500;

/// Number of bits reserved for the logical counter in the packed timestamp.
const LOGICAL_BITS: u32 = 16;

/// Bitmask to extract the logical counter from the packed u64.
const LOGICAL_MASK: u64 = (1u64 << LOGICAL_BITS) - 1; // 0xFFFF

/// Hybrid Logical Clock timestamp.
///
/// 48-bit wall-clock milliseconds + 16-bit logical counter packed into a single `u64`.
/// Provides causal ordering across nodes without tight clock synchronization.
///
/// The packed layout ensures that natural `u64` ordering (`Ord`) corresponds
/// to causal ordering: higher wall time always wins, and within the same
/// wall-clock millisecond the logical counter breaks ties.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct HLCTimestamp(u64);

impl HLCTimestamp {
    /// The smallest possible timestamp (time zero, counter zero).
    pub const ZERO: Self = HLCTimestamp(0);

    /// The largest possible timestamp (used as an upper bound sentinel).
    pub const MAX: Self = HLCTimestamp(u64::MAX);

    /// Create a timestamp from wall-clock milliseconds and logical counter.
    #[inline]
    pub fn new(wall_ms: u64, logical: u16) -> Self {
        HLCTimestamp((wall_ms << LOGICAL_BITS) | logical as u64)
    }

    /// Extract the wall-clock millisecond component (upper 48 bits).
    #[inline]
    pub fn wall_ms(self) -> u64 {
        self.0 >> LOGICAL_BITS
    }

    /// Extract the logical counter component (lower 16 bits).
    #[inline]
    pub fn logical(self) -> u16 {
        (self.0 & LOGICAL_MASK) as u16
    }

    /// Raw packed `u64` representation for serialization.
    #[inline]
    pub fn as_u64(self) -> u64 {
        self.0
    }

    /// Construct from a raw packed `u64` (e.g., read from WAL or network).
    #[inline]
    pub fn from_u64(raw: u64) -> Self {
        HLCTimestamp(raw)
    }

    /// Generate a timestamp for the current instant.
    ///
    /// Uses a compare-and-swap loop on the shared `last` clock to guarantee
    /// strict monotonicity: if the wall clock hasn't advanced since the last
    /// timestamp, the logical counter is incremented instead.
    pub fn now(last: &AtomicU64) -> Self {
        let wall = system_time_ms();
        loop {
            let prev = HLCTimestamp(last.load(Ordering::Acquire));
            let next = if wall > prev.wall_ms() {
                // Wall clock advanced -- reset logical counter
                HLCTimestamp::new(wall, 0)
            } else {
                // Wall clock hasn't advanced; increment logical to maintain monotonicity
                HLCTimestamp::new(prev.wall_ms(), prev.logical().wrapping_add(1))
            };
            if last
                .compare_exchange(prev.0, next.0, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return next;
            }
            // CAS failed due to concurrent update -- retry with fresh `prev`
        }
    }

    /// Advance the local clock upon receiving a message from another node.
    ///
    /// Implements the HLC receive algorithm: the local clock is advanced to
    /// `max(local_wall, remote_wall, physical_now)` with the logical counter
    /// set to break ties. If the remote wall clock is more than
    /// [`MAX_CLOCK_DRIFT_MS`] ahead of local physical time, the message is
    /// rejected with a [`ClockDriftError`].
    pub fn advance_on_receive(
        last: &AtomicU64,
        remote: HLCTimestamp,
    ) -> Result<Self, ClockDriftError> {
        let wall = system_time_ms();

        // Reject messages from nodes whose clocks are too far ahead
        if remote.wall_ms() > wall + MAX_CLOCK_DRIFT_MS {
            return Err(ClockDriftError {
                local_ms: wall,
                remote_ms: remote.wall_ms(),
            });
        }

        loop {
            let prev = HLCTimestamp(last.load(Ordering::Acquire));
            let max_wall = wall.max(prev.wall_ms()).max(remote.wall_ms());

            let next = if max_wall > prev.wall_ms() && max_wall > remote.wall_ms() {
                // Physical clock is strictly ahead of both -- reset logical
                HLCTimestamp::new(max_wall, 0)
            } else if max_wall == prev.wall_ms() && max_wall > remote.wall_ms() {
                // Local timestamp ties with max wall -- bump local logical
                HLCTimestamp::new(max_wall, prev.logical().wrapping_add(1))
            } else if max_wall == remote.wall_ms() && max_wall > prev.wall_ms() {
                // Remote timestamp ties with max wall -- use remote logical + 1
                HLCTimestamp::new(max_wall, remote.logical().wrapping_add(1))
            } else {
                // Both prev and remote share the same max wall -- merge logical counters
                let max_logical = prev.logical().max(remote.logical());
                HLCTimestamp::new(max_wall, max_logical.wrapping_add(1))
            };

            if last
                .compare_exchange(prev.0, next.0, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(next);
            }
            // CAS failed due to concurrent update -- retry with fresh `prev`
        }
    }
}

impl std::fmt::Display for HLCTimestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.wall_ms(), self.logical())
    }
}

/// Monotonic wall-clock anchor, captured once at startup.
///
/// By pairing a `SystemTime` reading with an `Instant`, we can derive
/// wall-clock-like timestamps from the monotonic `Instant` clock, which
/// never goes backwards (immune to NTP step corrections, VM suspend/resume,
/// and Docker clock drift).
struct ClockAnchor {
    /// Wall-clock milliseconds since UNIX epoch at anchor time.
    wall_ms: u64,
    /// Monotonic instant captured at the same moment as `wall_ms`.
    instant: std::time::Instant,
}

static CLOCK_ANCHOR: std::sync::OnceLock<ClockAnchor> = std::sync::OnceLock::new();

/// Get a monotonic approximation of wall-clock time in milliseconds since UNIX epoch.
///
/// On the first call, captures both `SystemTime` and `Instant` as anchors.
/// Subsequent calls return `anchor_wall_ms + elapsed_since_anchor`, which is
/// guaranteed monotonic (never goes backwards), while staying close to real
/// wall-clock time.
#[inline]
pub fn system_time_ms() -> u64 {
    let anchor = CLOCK_ANCHOR.get_or_init(|| {
        let wall_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before UNIX epoch")
            .as_millis() as u64;
        ClockAnchor {
            wall_ms,
            instant: std::time::Instant::now(),
        }
    });
    anchor.wall_ms + anchor.instant.elapsed().as_millis() as u64
}

/// Error indicating that a remote node's wall clock exceeds the local clock
/// by more than [`MAX_CLOCK_DRIFT_MS`].
#[derive(Debug, thiserror::Error)]
#[error("clock drift exceeds {MAX_CLOCK_DRIFT_MS}ms: local={local_ms}ms, remote={remote_ms}ms")]
pub struct ClockDriftError {
    /// The local node's wall-clock time in milliseconds.
    pub local_ms: u64,
    /// The remote node's wall-clock time in milliseconds.
    pub remote_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pack_unpack() {
        let ts = HLCTimestamp::new(1234567890, 42);
        assert_eq!(ts.wall_ms(), 1234567890);
        assert_eq!(ts.logical(), 42);
    }

    #[test]
    fn test_ordering() {
        let a = HLCTimestamp::new(100, 0);
        let b = HLCTimestamp::new(100, 1);
        let c = HLCTimestamp::new(101, 0);
        assert!(a < b);
        assert!(b < c);
    }

    #[test]
    fn test_now_monotonic() {
        let clock = AtomicU64::new(0);
        let mut prev = HLCTimestamp::ZERO;
        for _ in 0..1000 {
            let ts = HLCTimestamp::now(&clock);
            assert!(ts > prev, "timestamps must be monotonically increasing");
            prev = ts;
        }
    }

    #[test]
    fn test_advance_on_receive_rejects_drift() {
        let clock = AtomicU64::new(0);
        let _ = HLCTimestamp::now(&clock);
        // Remote is way in the future
        let future = HLCTimestamp::new(system_time_ms() + MAX_CLOCK_DRIFT_MS + 1000, 0);
        assert!(HLCTimestamp::advance_on_receive(&clock, future).is_err());
    }

    #[test]
    fn test_advance_on_receive_accepts_valid() {
        let clock = AtomicU64::new(0);
        let local = HLCTimestamp::now(&clock);
        let remote = HLCTimestamp::new(local.wall_ms(), 5);
        let result = HLCTimestamp::advance_on_receive(&clock, remote);
        assert!(result.is_ok());
        let advanced = result.unwrap();
        assert!(advanced > local);
        assert!(advanced > remote);
    }

    #[test]
    fn test_zero_and_max_constants() {
        assert_eq!(HLCTimestamp::ZERO.as_u64(), 0);
        assert_eq!(HLCTimestamp::MAX.as_u64(), u64::MAX);
        assert!(HLCTimestamp::ZERO < HLCTimestamp::MAX);
    }

    #[test]
    fn test_from_u64_round_trip() {
        let ts = HLCTimestamp::new(999999, 65535);
        let raw = ts.as_u64();
        let recovered = HLCTimestamp::from_u64(raw);
        assert_eq!(recovered.wall_ms(), 999999);
        assert_eq!(recovered.logical(), 65535);
    }

    #[test]
    fn test_display_format() {
        let ts = HLCTimestamp::new(42000, 7);
        assert_eq!(format!("{ts}"), "42000:7");
    }

    #[test]
    fn test_logical_counter_wraps() {
        let ts = HLCTimestamp::new(100, u16::MAX);
        assert_eq!(ts.logical(), u16::MAX);
    }
}
