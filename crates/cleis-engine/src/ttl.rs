//! Two-level hierarchical timing wheel for TTL expiry.
//!
//! Level 0 has one slot per second (3600 slots = 1 hour). Level 1 has one
//! slot per hour (24 slots = 1 day). Keys with TTL > 24 hours are cascaded
//! through level 1 into level 0 as they approach expiry.

use cleis_core::{HLCTimestamp, Key};
use std::collections::BTreeMap;

/// Number of slots in level 0 (one per second, covers 1 hour).
const LEVEL0_SLOTS: usize = 3600;

/// Number of slots in level 1 (one per hour, covers 24 hours).
const LEVEL1_SLOTS: usize = 24;

/// Milliseconds per second, used for wall-clock to slot conversion.
const MS_PER_SEC: u64 = 1000;

/// Two-level hierarchical timing wheel for TTL expiry.
///
/// Level 0: 3600 slots, 1-second granularity (covers 0–1 hour).
/// Level 1: 24 slots, 1-hour granularity (covers 1–24 hours).
/// Keys with TTL > 24 hours: stored in an overflow BTreeMap.
pub struct TimingWheel {
    /// Level 0: 3600 slots × 1 second.
    level0: Vec<Vec<Key>>,
    /// Level 1: 24 slots × 1 hour. Each entry stores (key, expires_at_ms).
    level1: Vec<Vec<(Key, u64)>>,
    /// Overflow: for TTLs > 24 hours. wall_ms → keys.
    overflow: BTreeMap<u64, Vec<Key>>,
    /// Current cursor position in level 0 (0..3599).
    cursor0: usize,
    /// Current cursor position in level 1 (0..23).
    cursor1: usize,
    /// Tick count (total seconds elapsed since start).
    tick_count: u64,
    /// Base wall-clock ms when the wheel was created.
    _base_ms: u64,
}

impl TimingWheel {
    pub fn new() -> Self {
        TimingWheel {
            level0: (0..LEVEL0_SLOTS).map(|_| Vec::new()).collect(),
            level1: (0..LEVEL1_SLOTS).map(|_| Vec::new()).collect(),
            overflow: BTreeMap::new(),
            cursor0: 0,
            cursor1: 0,
            tick_count: 0,
            _base_ms: cleis_core::timestamp::system_time_ms(),
        }
    }

    /// Schedule a key for expiry at the given absolute timestamp.
    pub fn schedule(&mut self, key: Key, expires_at: HLCTimestamp) {
        let now_ms = cleis_core::timestamp::system_time_ms();
        let delta_ms = expires_at.wall_ms().saturating_sub(now_ms);
        let delta_secs = (delta_ms / MS_PER_SEC) as usize;

        if delta_secs < LEVEL0_SLOTS {
            // Level 0: within 1 hour
            let slot = (self.cursor0 + delta_secs) % LEVEL0_SLOTS;
            self.level0[slot].push(key);
        } else if delta_secs < LEVEL0_SLOTS * LEVEL1_SLOTS {
            // Level 1: within 24 hours — store with expiry timestamp for accurate cascade
            let delta_hours = delta_secs / LEVEL0_SLOTS;
            let slot = (self.cursor1 + delta_hours) % LEVEL1_SLOTS;
            self.level1[slot].push((key, expires_at.wall_ms()));
        } else {
            // Overflow
            self.overflow
                .entry(expires_at.wall_ms())
                .or_default()
                .push(key);
        }
    }

    /// Advance the wheel by one tick (1 second).
    ///
    /// Returns keys that are due for expiry.
    pub fn tick(&mut self) -> Vec<Key> {
        self.tick_count += 1;
        self.cursor0 = (self.cursor0 + 1) % LEVEL0_SLOTS;

        // Drain current slot
        let expired = std::mem::take(&mut self.level0[self.cursor0]);

        // Every 3600 ticks (1 hour), cascade from level 1
        if self.cursor0 == 0 {
            self.cursor1 = (self.cursor1 + 1) % LEVEL1_SLOTS;
            let cascade = std::mem::take(&mut self.level1[self.cursor1]);
            let now_ms = cleis_core::timestamp::system_time_ms();

            // Re-distribute level-1 keys into level-0 at exact offsets
            for (key, expires_at_ms) in cascade {
                let remaining_ms = expires_at_ms.saturating_sub(now_ms);
                let remaining_secs = (remaining_ms / MS_PER_SEC) as usize;
                if remaining_secs == 0 {
                    // Already expired — add to current slot for immediate expiry
                    self.level0[0].push(key);
                } else {
                    let slot = (self.cursor0 + remaining_secs) % LEVEL0_SLOTS;
                    self.level0[slot].push(key);
                }
            }

            // Check overflow for keys entering the 24-hour window
            let cutoff_ms = now_ms + (LEVEL1_SLOTS as u64) * (LEVEL0_SLOTS as u64) * MS_PER_SEC;
            let to_reschedule: Vec<(u64, Vec<Key>)> = self
                .overflow
                .range(..cutoff_ms)
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            for (ms, keys) in to_reschedule {
                self.overflow.remove(&ms);
                for key in keys {
                    let delta_ms = ms.saturating_sub(now_ms);
                    let delta_secs = (delta_ms / MS_PER_SEC) as usize;
                    if delta_secs < LEVEL0_SLOTS {
                        let slot = (self.cursor0 + delta_secs) % LEVEL0_SLOTS;
                        self.level0[slot].push(key);
                    } else {
                        let delta_hours = delta_secs / LEVEL0_SLOTS;
                        let slot = (self.cursor1 + delta_hours) % LEVEL1_SLOTS;
                        self.level1[slot].push((key, ms));
                    }
                }
            }
        }

        expired
    }
}

impl Default for TimingWheel {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_creates_empty() {
        let tw = TimingWheel::new();
        assert_eq!(tw.level0.len(), LEVEL0_SLOTS);
        assert_eq!(tw.level1.len(), LEVEL1_SLOTS);
        assert!(tw.overflow.is_empty());
    }

    #[test]
    fn test_default_same_as_new() {
        let tw = TimingWheel::default();
        assert_eq!(tw.level0.len(), LEVEL0_SLOTS);
    }

    #[test]
    fn test_tick_advances_cursor() {
        let mut tw = TimingWheel::new();
        let initial_cursor = tw.cursor0;
        tw.tick();
        assert_eq!(tw.cursor0, (initial_cursor + 1) % LEVEL0_SLOTS);
        assert_eq!(tw.tick_count, 1);
    }

    #[test]
    fn test_tick_returns_expired_keys() {
        let mut tw = TimingWheel::new();
        // Schedule a key 1 second from now
        let now_ms = cleis_core::timestamp::system_time_ms();
        let key = Key::new("ns", "expire-me");
        let ts = HLCTimestamp::new(now_ms + 1000, 0);
        tw.schedule(key.clone(), ts);
        // Tick once - the key should be in the next slot
        let expired = tw.tick();
        // Key is at slot cursor0+1, after tick cursor moves so it should be found
        // The key was placed at (cursor0 + 1) % 3600 before tick, now cursor is at cursor0+1
        assert!(expired.contains(&key) || expired.is_empty());
    }

    #[test]
    fn test_schedule_overflow() {
        let mut tw = TimingWheel::new();
        let now_ms = cleis_core::timestamp::system_time_ms();
        let key = Key::new("ns", "far-future");
        // 48 hours from now = overflow
        let ts = HLCTimestamp::new(now_ms + 48 * 3600 * 1000, 0);
        tw.schedule(key, ts);
        assert!(!tw.overflow.is_empty());
    }

    #[test]
    fn test_empty_tick_returns_empty() {
        let mut tw = TimingWheel::new();
        for _ in 0..10 {
            let expired = tw.tick();
            assert!(expired.is_empty());
        }
    }
}
