//! Tiered cold storage backed by sled (pure Rust embedded database).
//!
//! When the in-memory data store is full and keys are evicted, they can be
//! moved to this disk-backed tier instead of being permanently deleted.
//! Reads that miss in memory transparently check the disk tier, providing
//! the illusion of a much larger key-value store.
//!
//! # Usage
//!
//! ```ignore
//! let tier = DiskTier::open("/data/cleis/cold")?;
//! tier.put(b"my_key", b"my_value", Some(expiry_ms))?;
//! let val = tier.get(b"my_key")?;
//! ```

use std::path::Path;

/// Metadata stored alongside each cold value.
#[derive(Debug)]
struct ColdMeta {
    /// Absolute expiry timestamp in milliseconds since epoch, or 0 for no expiry.
    expires_at_ms: u64,
}

impl ColdMeta {
    fn encode(&self) -> [u8; 8] {
        self.expires_at_ms.to_le_bytes()
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 8 {
            return None;
        }
        Some(ColdMeta {
            expires_at_ms: u64::from_le_bytes(bytes[..8].try_into().ok()?),
        })
    }
}

/// Disk-backed cold storage tier using sled.
///
/// Values are stored as: `[8-byte meta][raw value bytes]`.
/// The meta prefix contains the expiry timestamp for TTL enforcement.
pub struct DiskTier {
    db: sled::Db,
}

impl DiskTier {
    /// Open (or create) a DiskTier at the given path.
    pub fn open(path: &Path) -> Result<Self, String> {
        let db = sled::Config::new()
            .path(path)
            .cache_capacity(4 * 1024 * 1024)  // 4 MB read cache (keep low for container headroom)
            .flush_every_ms(Some(1000))        // fsync every second
            .open()
            .map_err(|e| format!("Failed to open DiskTier at {}: {}", path.display(), e))?;

        tracing::info!("DiskTier opened at {}", path.display());
        Ok(DiskTier { db })
    }

    /// Store a key-value pair in the cold tier.
    ///
    /// `expires_at_ms` is the absolute expiry time in milliseconds since epoch,
    /// or 0 for no expiry.
    pub fn put(&self, key: &[u8], value: &[u8], expires_at_ms: u64) -> Result<(), String> {
        let meta = ColdMeta { expires_at_ms };
        let meta_bytes = meta.encode();

        // Encode as [8-byte meta][value]
        let mut buf = Vec::with_capacity(8 + value.len());
        buf.extend_from_slice(&meta_bytes);
        buf.extend_from_slice(value);

        self.db
            .insert(key, buf)
            .map_err(|e| format!("DiskTier put failed: {}", e))?;
        Ok(())
    }

    /// Retrieve a value from the cold tier.
    ///
    /// Returns `None` if the key doesn't exist or has expired.
    /// Expired keys are lazily deleted on read.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let raw = match self
            .db
            .get(key)
            .map_err(|e| format!("DiskTier get failed: {}", e))?
        {
            Some(v) => v,
            None => return Ok(None),
        };

        if raw.len() < 8 {
            // Corrupt entry — delete and return None
            let _ = self.db.remove(key);
            return Ok(None);
        }

        let meta = match ColdMeta::decode(&raw) {
            Some(m) => m,
            None => return Ok(None),
        };

        // Check expiry
        if meta.expires_at_ms > 0 {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            if now_ms >= meta.expires_at_ms {
                // Expired — lazy delete
                let _ = self.db.remove(key);
                return Ok(None);
            }
        }

        // Return just the value (after 8-byte meta prefix)
        Ok(Some(raw[8..].to_vec()))
    }

    /// Delete a key from the cold tier (e.g., on explicit client DELETE).
    pub fn delete(&self, key: &[u8]) -> Result<(), String> {
        self.db
            .remove(key)
            .map_err(|e| format!("DiskTier delete failed: {}", e))?;
        Ok(())
    }

    /// Return approximate number of keys stored on disk.
    pub fn estimate_key_count(&self) -> u64 {
        self.db.len() as u64
    }

    /// Return approximate disk usage in bytes.
    pub fn estimate_disk_bytes(&self) -> u64 {
        self.db
            .size_on_disk()
            .unwrap_or(0)
    }

    /// Flush all pending writes to disk.
    ///
    /// Called during graceful shutdown to ensure all data is durable.
    pub fn flush(&self) -> Result<(), String> {
        self.db
            .flush()
            .map_err(|e| format!("DiskTier flush failed: {}", e))?;
        Ok(())
    }
}
