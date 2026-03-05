//! Time-to-live (TTL) policy for key expiration.
//!
//! Supports two expiration modes:
//! - **Absolute TTL**: the key expires at a fixed wall-clock time.
//! - **Sliding idle timeout**: the expiry is reset to `now + idle_timeout`
//!   on every read access, so the key only expires after a period of inactivity.

use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::HLCTimestamp;

/// Milliseconds per second, used when converting TTL seconds to wall-clock ms.
const MILLIS_PER_SECOND: u64 = 1000;

/// TTL policy for a key.
///
/// When `expires_at` is `Some`, the key is considered expired once the current
/// wall-clock time passes that timestamp. When `idle_timeout` is also set,
/// every read access should call [`refresh()`](TtlPolicy::refresh) to push
/// the expiry forward.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TtlPolicy {
    /// Absolute wall-clock expiry. Key is eligible for deletion after this
    /// HLC wall time. `None` means the key never expires.
    pub expires_at: Option<HLCTimestamp>,

    /// Sliding window duration. When set, [`refresh()`](TtlPolicy::refresh)
    /// resets `expires_at` to `now + idle_timeout` on every read access.
    /// Only meaningful when `expires_at` is also `Some`.
    pub idle_timeout: Option<Duration>,
}

impl TtlPolicy {
    /// Create a policy with no expiration (key lives forever).
    pub fn none() -> Self {
        TtlPolicy {
            expires_at: None,
            idle_timeout: None,
        }
    }

    /// Create a TTL policy with an absolute expiry `seconds` from now.
    ///
    /// The key will expire once the wall clock passes the computed timestamp.
    /// There is no sliding behavior -- reads do not extend the lifetime.
    pub fn with_ttl_seconds(seconds: u64) -> Self {
        let wall_ms = crate::timestamp::system_time_ms() + (seconds * MILLIS_PER_SECOND);
        TtlPolicy {
            expires_at: Some(HLCTimestamp::new(wall_ms, 0)),
            idle_timeout: None,
        }
    }

    /// Create a TTL policy with a sliding idle timeout.
    ///
    /// The initial expiry is set to `now + timeout`. On every read access,
    /// [`refresh()`](TtlPolicy::refresh) should be called to push the expiry
    /// forward by `timeout` again. This means the key only expires after it
    /// has been idle (unread) for the full `timeout` duration.
    pub fn with_idle_timeout(timeout: Duration) -> Self {
        let wall_ms = crate::timestamp::system_time_ms() + timeout.as_millis() as u64;
        TtlPolicy {
            expires_at: Some(HLCTimestamp::new(wall_ms, 0)),
            idle_timeout: Some(timeout),
        }
    }

    /// Check if this TTL has expired based on current wall clock time.
    ///
    /// Returns `false` if `expires_at` is `None` (key never expires).
    pub fn is_expired(&self) -> bool {
        match self.expires_at {
            Some(exp) => exp.wall_ms() <= crate::timestamp::system_time_ms(),
            None => false,
        }
    }

    /// Refresh the sliding window TTL (call on read access).
    ///
    /// Only refreshes if `idle_timeout` is set. When called, `expires_at` is
    /// reset to `now + idle_timeout`, effectively extending the key's lifetime.
    /// This is a no-op for fixed-TTL policies.
    pub fn refresh(&mut self) {
        if let Some(timeout) = self.idle_timeout {
            let wall_ms = crate::timestamp::system_time_ms() + timeout.as_millis() as u64;
            self.expires_at = Some(HLCTimestamp::new(wall_ms, 0));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_none_never_expires() {
        let policy = TtlPolicy::none();
        assert!(policy.expires_at.is_none());
        assert!(policy.idle_timeout.is_none());
        assert!(!policy.is_expired());
    }

    #[test]
    fn test_with_ttl_seconds_sets_expiry() {
        let policy = TtlPolicy::with_ttl_seconds(60);
        assert!(policy.expires_at.is_some());
        assert!(policy.idle_timeout.is_none());
        // Should expire ~60 seconds in the future
        let now_ms = crate::timestamp::system_time_ms();
        let exp_ms = policy.expires_at.unwrap().wall_ms();
        assert!(exp_ms > now_ms);
        assert!(exp_ms <= now_ms + 61_000);
    }

    #[test]
    fn test_with_idle_timeout_sets_both() {
        let policy = TtlPolicy::with_idle_timeout(Duration::from_secs(300));
        assert!(policy.expires_at.is_some());
        assert!(policy.idle_timeout.is_some());
        assert_eq!(policy.idle_timeout.unwrap(), Duration::from_secs(300));
    }

    #[test]
    fn test_is_expired_future() {
        let policy = TtlPolicy::with_ttl_seconds(3600);
        assert!(!policy.is_expired());
    }

    #[test]
    fn test_is_expired_past() {
        let policy = TtlPolicy {
            expires_at: Some(HLCTimestamp::new(0, 0)), // epoch = definitely past
            idle_timeout: None,
        };
        assert!(policy.is_expired());
    }

    #[test]
    fn test_is_expired_none() {
        let policy = TtlPolicy {
            expires_at: None,
            idle_timeout: None,
        };
        assert!(!policy.is_expired());
    }

    #[test]
    fn test_refresh_with_idle_timeout() {
        let mut policy = TtlPolicy::with_idle_timeout(Duration::from_secs(60));
        let original_exp = policy.expires_at.unwrap();
        // Simulate time passing by setting expires_at to a past value
        policy.expires_at = Some(HLCTimestamp::new(1000, 0));
        policy.refresh();
        // After refresh, expires_at should be in the future again
        assert!(policy.expires_at.unwrap() > original_exp.min(HLCTimestamp::new(1000, 0)));
    }

    #[test]
    fn test_refresh_without_idle_timeout_is_noop() {
        let mut policy = TtlPolicy::with_ttl_seconds(60);
        let before = policy.expires_at;
        policy.refresh();
        assert_eq!(
            policy.expires_at.map(|t| t.as_u64()),
            before.map(|t| t.as_u64())
        );
    }
}
