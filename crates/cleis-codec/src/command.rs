//! Command and response code enumerations for the CleisBin wire protocol.
//!
//! Each request frame carries a [`Command`] code identifying the operation,
//! and each response frame carries a [`ResponseCode`] indicating the outcome.
//! Codes are encoded as little-endian `u16` in the frame header at offset 12.

use cleis_core::CodecError;
use std::fmt;

/// CleisBin command codes (request direction).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum Command {
    // ── Data operations ──────────────────────────────────────────────
    /// Retrieve a value by key.
    Get = 0x0001,
    /// Store a key-value pair, optionally with TTL.
    Set = 0x0002,
    /// Delete a key (creates a tombstone in MVCC).
    Delete = 0x0003,
    /// Check whether a key exists without returning its value.
    Exists = 0x0004,
    /// Retrieve multiple keys in a single round-trip.
    MGet = 0x0010,
    /// Store multiple key-value pairs atomically.
    MSet = 0x0011,

    // ── Transaction operations ───────────────────────────────────────
    /// Begin a new MVCC snapshot-isolation transaction.
    TxnBegin = 0x0020,
    /// Commit the current transaction (acquire write locks, validate, apply).
    TxnCommit = 0x0021,
    /// Abort the current transaction and discard all write intents.
    TxnAbort = 0x0022,
    /// Read a key within a transaction's snapshot.
    TxnGet = 0x0023,
    /// Buffer a write intent within a transaction.
    TxnSet = 0x0024,
    /// Buffer a delete intent within a transaction.
    TxnDelete = 0x0025,
    /// Execute multiple operations as a single transaction in one round-trip.
    TxnExec = 0x0026,

    // ── CQL operations ───────────────────────────────────────────────
    /// Execute a CQL query (SELECT, GET, SET, DELETE, CREATE INDEX, etc.).
    Query = 0x0030,
    /// Subscribe to live query results (streaming response).
    Subscribe = 0x0031,
    /// Cancel an active live query subscription.
    Unsubscribe = 0x0032,

    // ── Admin / utility ──────────────────────────────────────────────
    /// Connection liveness check.
    Ping = 0x00F0,
    /// Retrieve server information and statistics.
    Info = 0x00F1,
    /// Authenticate the connection with credentials.
    Auth = 0x00F2,
    /// Retrieve cluster topology and node status.
    ClusterInfo = 0x00F3,
    /// Return total key count across all shards.
    DbSize = 0x00F4,
    /// Retrieve recent slow log entries.
    SlowLog = 0x00F5,
    /// Retrieve runtime configuration summary.
    Config = 0x00F6,
    /// Delete all keys (requires admin ACL).
    FlushDb = 0x00F7,
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (0x{:04X})", self.name(), self.code())
    }
}

impl Command {
    /// Parse a command code from a u16.
    pub fn from_code(code: u16) -> Result<Self, CodecError> {
        match code {
            0x0001 => Ok(Command::Get),
            0x0002 => Ok(Command::Set),
            0x0003 => Ok(Command::Delete),
            0x0004 => Ok(Command::Exists),
            0x0010 => Ok(Command::MGet),
            0x0011 => Ok(Command::MSet),
            0x0020 => Ok(Command::TxnBegin),
            0x0021 => Ok(Command::TxnCommit),
            0x0022 => Ok(Command::TxnAbort),
            0x0023 => Ok(Command::TxnGet),
            0x0024 => Ok(Command::TxnSet),
            0x0025 => Ok(Command::TxnDelete),
            0x0026 => Ok(Command::TxnExec),
            0x0030 => Ok(Command::Query),
            0x0031 => Ok(Command::Subscribe),
            0x0032 => Ok(Command::Unsubscribe),
            0x00F0 => Ok(Command::Ping),
            0x00F1 => Ok(Command::Info),
            0x00F2 => Ok(Command::Auth),
            0x00F3 => Ok(Command::ClusterInfo),
            0x00F4 => Ok(Command::DbSize),
            0x00F5 => Ok(Command::SlowLog),
            0x00F6 => Ok(Command::Config),
            0x00F7 => Ok(Command::FlushDb),
            _ => Err(CodecError::UnknownCommand(code)),
        }
    }

    /// Get the u16 code for this command.
    pub fn code(self) -> u16 {
        self as u16
    }

    /// Human-readable name for ACL matching.
    pub fn name(&self) -> &'static str {
        match self {
            Command::Get => "GET",
            Command::Set => "SET",
            Command::Delete => "DELETE",
            Command::Exists => "EXISTS",
            Command::MGet => "MGET",
            Command::MSet => "MSET",
            Command::TxnBegin => "TXN_BEGIN",
            Command::TxnCommit => "TXN_COMMIT",
            Command::TxnAbort => "TXN_ABORT",
            Command::TxnGet => "TXN_GET",
            Command::TxnSet => "TXN_SET",
            Command::TxnDelete => "TXN_DELETE",
            Command::TxnExec => "TXN_EXEC",
            Command::Query => "QUERY",
            Command::Subscribe => "SUBSCRIBE",
            Command::Unsubscribe => "UNSUBSCRIBE",
            Command::Ping => "PING",
            Command::Info => "INFO",
            Command::Auth => "AUTH",
            Command::ClusterInfo => "CLUSTER_INFO",
            Command::DbSize => "DBSIZE",
            Command::SlowLog => "SLOWLOG",
            Command::Config => "CONFIG",
            Command::FlushDb => "FLUSHDB",
        }
    }
}

/// CleisBin response codes (response direction).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ResponseCode {
    /// Operation completed successfully.
    Ok = 0x0000,
    /// Requested key does not exist.
    NotFound = 0x0001,
    /// Transaction aborted due to a write-write conflict.
    TxnConflict = 0x0002,
    /// Key exists but has expired (TTL elapsed).
    Expired = 0x0003,
    /// Key already exists (SET IF NOT EXISTS failed).
    AlreadyExists = 0x0004,
    /// Authentication required before executing commands.
    AuthRequired = 0x0010,
    /// Supplied credentials were invalid.
    AuthFailed = 0x0011,
    /// Authenticated user lacks permission for this operation.
    PermissionDenied = 0x0012,
    /// Malformed request (missing fields, invalid types).
    BadRequest = 0x0020,
    /// CQL syntax error in the query string.
    SyntaxError = 0x0021,
    /// Server is overloaded; shard channel is full. Retry after backoff.
    ServerBusy = 0x00FE,
    /// Unexpected internal server error.
    InternalError = 0x00FF,
}

impl fmt::Display for ResponseCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            ResponseCode::Ok => "OK",
            ResponseCode::NotFound => "NOT_FOUND",
            ResponseCode::TxnConflict => "TXN_CONFLICT",
            ResponseCode::Expired => "EXPIRED",
            ResponseCode::AlreadyExists => "ALREADY_EXISTS",
            ResponseCode::AuthRequired => "AUTH_REQUIRED",
            ResponseCode::AuthFailed => "AUTH_FAILED",
            ResponseCode::PermissionDenied => "PERMISSION_DENIED",
            ResponseCode::BadRequest => "BAD_REQUEST",
            ResponseCode::SyntaxError => "SYNTAX_ERROR",
            ResponseCode::ServerBusy => "SERVER_BUSY",
            ResponseCode::InternalError => "INTERNAL_ERROR",
        };
        write!(f, "{} (0x{:04X})", name, self.code())
    }
}

impl ResponseCode {
    /// Parse a response code from a u16.
    pub fn from_code(code: u16) -> Result<Self, CodecError> {
        match code {
            0x0000 => Ok(ResponseCode::Ok),
            0x0001 => Ok(ResponseCode::NotFound),
            0x0002 => Ok(ResponseCode::TxnConflict),
            0x0003 => Ok(ResponseCode::Expired),
            0x0004 => Ok(ResponseCode::AlreadyExists),
            0x0010 => Ok(ResponseCode::AuthRequired),
            0x0011 => Ok(ResponseCode::AuthFailed),
            0x0012 => Ok(ResponseCode::PermissionDenied),
            0x0020 => Ok(ResponseCode::BadRequest),
            0x0021 => Ok(ResponseCode::SyntaxError),
            0x00FE => Ok(ResponseCode::ServerBusy),
            0x00FF => Ok(ResponseCode::InternalError),
            _ => Err(CodecError::UnknownResponseCode(code)),
        }
    }

    /// Get the u16 code for this response.
    pub fn code(self) -> u16 {
        self as u16
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_command_round_trip_all() {
        let commands = [
            (0x0001, Command::Get),
            (0x0002, Command::Set),
            (0x0003, Command::Delete),
            (0x0004, Command::Exists),
            (0x0010, Command::MGet),
            (0x0011, Command::MSet),
            (0x0020, Command::TxnBegin),
            (0x0021, Command::TxnCommit),
            (0x0022, Command::TxnAbort),
            (0x0023, Command::TxnGet),
            (0x0024, Command::TxnSet),
            (0x0025, Command::TxnDelete),
            (0x0026, Command::TxnExec),
            (0x0030, Command::Query),
            (0x0031, Command::Subscribe),
            (0x0032, Command::Unsubscribe),
            (0x00F0, Command::Ping),
            (0x00F1, Command::Info),
            (0x00F2, Command::Auth),
            (0x00F3, Command::ClusterInfo),
            (0x00F4, Command::DbSize),
            (0x00F5, Command::SlowLog),
            (0x00F6, Command::Config),
            (0x00F7, Command::FlushDb),
        ];
        for (code, expected) in &commands {
            let parsed = Command::from_code(*code).unwrap();
            assert_eq!(parsed, *expected);
            assert_eq!(parsed.code(), *code);
        }
    }

    #[test]
    fn test_command_unknown_code() {
        let result = Command::from_code(0xFFFF);
        assert!(result.is_err());
    }

    #[test]
    fn test_command_name_all() {
        assert_eq!(Command::Get.name(), "GET");
        assert_eq!(Command::Set.name(), "SET");
        assert_eq!(Command::Delete.name(), "DELETE");
        assert_eq!(Command::Exists.name(), "EXISTS");
        assert_eq!(Command::MGet.name(), "MGET");
        assert_eq!(Command::MSet.name(), "MSET");
        assert_eq!(Command::TxnBegin.name(), "TXN_BEGIN");
        assert_eq!(Command::TxnCommit.name(), "TXN_COMMIT");
        assert_eq!(Command::TxnAbort.name(), "TXN_ABORT");
        assert_eq!(Command::TxnGet.name(), "TXN_GET");
        assert_eq!(Command::TxnSet.name(), "TXN_SET");
        assert_eq!(Command::TxnDelete.name(), "TXN_DELETE");
        assert_eq!(Command::TxnExec.name(), "TXN_EXEC");
        assert_eq!(Command::Query.name(), "QUERY");
        assert_eq!(Command::Subscribe.name(), "SUBSCRIBE");
        assert_eq!(Command::Unsubscribe.name(), "UNSUBSCRIBE");
        assert_eq!(Command::Ping.name(), "PING");
        assert_eq!(Command::Info.name(), "INFO");
        assert_eq!(Command::Auth.name(), "AUTH");
        assert_eq!(Command::ClusterInfo.name(), "CLUSTER_INFO");
        assert_eq!(Command::DbSize.name(), "DBSIZE");
        assert_eq!(Command::SlowLog.name(), "SLOWLOG");
        assert_eq!(Command::Config.name(), "CONFIG");
        assert_eq!(Command::FlushDb.name(), "FLUSHDB");
    }

    #[test]
    fn test_response_code_round_trip_all() {
        let codes = [
            (0x0000, ResponseCode::Ok),
            (0x0001, ResponseCode::NotFound),
            (0x0002, ResponseCode::TxnConflict),
            (0x0003, ResponseCode::Expired),
            (0x0004, ResponseCode::AlreadyExists),
            (0x0010, ResponseCode::AuthRequired),
            (0x0011, ResponseCode::AuthFailed),
            (0x0012, ResponseCode::PermissionDenied),
            (0x0020, ResponseCode::BadRequest),
            (0x0021, ResponseCode::SyntaxError),
            (0x00FE, ResponseCode::ServerBusy),
            (0x00FF, ResponseCode::InternalError),
        ];
        for (code, expected) in &codes {
            let parsed = ResponseCode::from_code(*code).unwrap();
            assert_eq!(parsed, *expected);
            assert_eq!(parsed.code(), *code);
        }
    }

    #[test]
    fn test_response_code_unknown() {
        assert!(ResponseCode::from_code(0x9999).is_err());
    }
}
