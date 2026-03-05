//! Authentication and ACL enforcement.
//!
//! Provides Argon2id password-based user authentication and per-command
//! access control lists (ACLs). The configuration is loaded from the
//! server's TOML config file and applied to every incoming request.

use argon2::password_hash::SaltString;
use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use cleis_codec::Command;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// ACL rule controlling which commands and key patterns a user may access.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AclRule {
    /// Username.
    pub username: String,
    /// Argon2id password hash in PHC string format
    /// (e.g., `$argon2id$v=19$m=19456,t=2,p=1$...`).
    /// An empty string means the user is disabled / cannot authenticate.
    pub password_hash: String,
    /// Allowed command patterns ("*" = all, or specific command names).
    pub commands: Vec<String>,
    /// Allowed key patterns ("*" = all keys, "users:*" = prefix match).
    pub key_patterns: Vec<String>,
    /// Whether this user is enabled.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

/// Authentication and access control configuration.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AuthConfig {
    /// Whether authentication is required.
    #[serde(default)]
    pub enabled: bool,
    /// List of user ACL rules.
    #[serde(default)]
    pub users: Vec<AclRule>,
}

/// Runtime ACL manager. Thread-safe, loaded from config.
pub struct AclManager {
    enabled: bool,
    users: HashMap<String, AclRule>,
}

/// Hash a plaintext password using Argon2id with a random salt.
///
/// Returns the PHC-format hash string suitable for storing in config.
/// This function is used for generating hashes during setup / CLI tooling.
pub fn hash_password(password: &str) -> Result<String, argon2::password_hash::Error> {
    let salt = SaltString::generate(&mut argon2::password_hash::rand_core::OsRng);
    let argon2 = Argon2::default();
    let hash = argon2.hash_password(password.as_bytes(), &salt)?;
    Ok(hash.to_string())
}

impl AclManager {
    pub fn new(config: &AuthConfig) -> Self {
        let mut users = HashMap::new();
        for rule in &config.users {
            users.insert(rule.username.clone(), rule.clone());
        }
        AclManager {
            enabled: config.enabled,
            users,
        }
    }

    /// Check if authentication is required.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Authenticate a user by username and password.
    ///
    /// Returns true if auth is disabled or credentials are valid.
    /// Uses Argon2id to verify the password against the stored PHC hash.
    pub fn authenticate(&self, username: &str, password: &str) -> bool {
        if !self.enabled {
            return true;
        }
        match self.users.get(username) {
            Some(rule) if rule.enabled => {
                if rule.password_hash.is_empty() {
                    return false; // No hash = disabled
                }
                // Parse the stored PHC string and verify with Argon2id
                match PasswordHash::new(&rule.password_hash) {
                    Ok(parsed_hash) => Argon2::default()
                        .verify_password(password.as_bytes(), &parsed_hash)
                        .is_ok(),
                    Err(_) => {
                        // Stored hash is not valid PHC format — reject unconditionally.
                        // Pre-release: no plaintext fallback, no backwards compatibility.
                        tracing::error!(
                            user = username,
                            "password_hash is not valid PHC format — rejecting authentication"
                        );
                        false
                    }
                }
            }
            _ => false,
        }
    }

    /// Check if a user is authorized to use a specific command on a key.
    pub fn authorize(&self, username: &str, command: &Command, key: Option<&str>) -> bool {
        if !self.enabled {
            return true;
        }
        let rule = match self.users.get(username) {
            Some(r) if r.enabled => r,
            _ => return false,
        };

        // Check command permission
        let cmd_name = command.name();
        let cmd_allowed = rule
            .commands
            .iter()
            .any(|pat| pat == "*" || pat.eq_ignore_ascii_case(cmd_name));
        if !cmd_allowed {
            return false;
        }

        // Check key pattern
        if let Some(key) = key {
            rule.key_patterns.iter().any(|pat| {
                if pat == "*" {
                    true
                } else if let Some(prefix) = pat.strip_suffix('*') {
                    key.starts_with(prefix)
                } else {
                    pat == key
                }
            })
        } else {
            true // Commands without keys (PING, BEGIN) are always allowed if command passes
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: create a test config with Argon2id hashed passwords.
    fn test_config() -> AuthConfig {
        AuthConfig {
            enabled: true,
            users: vec![
                AclRule {
                    username: "admin".to_string(),
                    password_hash: hash_password("secret").unwrap(),
                    commands: vec!["*".to_string()],
                    key_patterns: vec!["*".to_string()],
                    enabled: true,
                },
                AclRule {
                    username: "readonly".to_string(),
                    password_hash: hash_password("pass").unwrap(),
                    commands: vec!["GET".to_string(), "MGET".to_string(), "PING".to_string()],
                    key_patterns: vec!["public:*".to_string()],
                    enabled: true,
                },
                AclRule {
                    username: "disabled_user".to_string(),
                    password_hash: hash_password("nope").unwrap(),
                    commands: vec!["*".to_string()],
                    key_patterns: vec!["*".to_string()],
                    enabled: false,
                },
            ],
        }
    }

    #[test]
    fn test_auth_disabled() {
        let acl = AclManager::new(&AuthConfig::default());
        assert!(!acl.is_enabled());
        assert!(acl.authenticate("anyone", "anything"));
        assert!(acl.authorize("anyone", &Command::Get, Some("any:key")));
    }

    #[test]
    fn test_admin_full_access() {
        let acl = AclManager::new(&test_config());
        assert!(acl.authenticate("admin", "secret"));
        assert!(acl.authorize("admin", &Command::Get, Some("users:alice")));
        assert!(acl.authorize("admin", &Command::Set, Some("anything")));
        assert!(acl.authorize("admin", &Command::Delete, Some("x")));
    }

    #[test]
    fn test_readonly_restrictions() {
        let acl = AclManager::new(&test_config());
        assert!(acl.authenticate("readonly", "pass"));
        // Can GET public keys
        assert!(acl.authorize("readonly", &Command::Get, Some("public:data")));
        // Cannot SET
        assert!(!acl.authorize("readonly", &Command::Set, Some("public:data")));
        // Cannot access non-public keys
        assert!(!acl.authorize("readonly", &Command::Get, Some("private:secret")));
    }

    #[test]
    fn test_bad_password() {
        let acl = AclManager::new(&test_config());
        assert!(!acl.authenticate("admin", "wrong"));
    }

    #[test]
    fn test_disabled_user() {
        let acl = AclManager::new(&test_config());
        assert!(!acl.authenticate("disabled_user", "nope"));
    }

    #[test]
    fn test_unknown_user() {
        let acl = AclManager::new(&test_config());
        assert!(!acl.authenticate("unknown", "anything"));
    }

    #[test]
    fn test_hash_password_produces_valid_phc() {
        let hash = hash_password("testpassword").unwrap();
        assert!(hash.starts_with("$argon2"));
        // Verify the hash works
        let parsed = PasswordHash::new(&hash).unwrap();
        assert!(
            Argon2::default()
                .verify_password(b"testpassword", &parsed)
                .is_ok()
        );
        assert!(
            Argon2::default()
                .verify_password(b"wrong", &parsed)
                .is_err()
        );
    }

    #[test]
    fn test_plaintext_hash_rejected() {
        // Non-PHC-format hashes must be rejected — no plaintext fallback
        let config = AuthConfig {
            enabled: true,
            users: vec![AclRule {
                username: "legacy".to_string(),
                password_hash: "plaintext_pass".to_string(),
                commands: vec!["*".to_string()],
                key_patterns: vec!["*".to_string()],
                enabled: true,
            }],
        };
        let acl = AclManager::new(&config);
        // Even the correct plaintext password must be rejected
        assert!(!acl.authenticate("legacy", "plaintext_pass"));
        assert!(!acl.authenticate("legacy", "wrong_pass"));
    }

    #[test]
    fn test_empty_hash_disabled() {
        let config = AuthConfig {
            enabled: true,
            users: vec![AclRule {
                username: "nohash".to_string(),
                password_hash: "".to_string(),
                commands: vec!["*".to_string()],
                key_patterns: vec!["*".to_string()],
                enabled: true,
            }],
        };
        let acl = AclManager::new(&config);
        assert!(!acl.authenticate("nohash", "anything"));
    }

    #[test]
    fn test_txn_exec_authorization() {
        let config = AuthConfig {
            enabled: true,
            users: vec![AclRule {
                username: "txnuser".to_string(),
                password_hash: hash_password("txnpass").unwrap(),
                commands: vec!["TXN_EXEC".to_string(), "PING".to_string()],
                key_patterns: vec!["*".to_string()],
                enabled: true,
            }],
        };
        let acl = AclManager::new(&config);
        assert!(acl.authenticate("txnuser", "txnpass"));
        assert!(acl.authorize("txnuser", &Command::TxnExec, None));
        assert!(acl.authorize("txnuser", &Command::Ping, None));
        assert!(!acl.authorize("txnuser", &Command::Set, Some("key")));
    }

    #[test]
    fn test_key_exact_match() {
        let config = AuthConfig {
            enabled: true,
            users: vec![AclRule {
                username: "exact".to_string(),
                password_hash: hash_password("p").unwrap(),
                commands: vec!["*".to_string()],
                key_patterns: vec!["specific:key".to_string()],
                enabled: true,
            }],
        };
        let acl = AclManager::new(&config);
        assert!(acl.authorize("exact", &Command::Get, Some("specific:key")));
        assert!(!acl.authorize("exact", &Command::Get, Some("specific:other")));
    }
}
