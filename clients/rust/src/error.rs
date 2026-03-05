//! Error types for the Cleis client.

use cleis_codec::ResponseCode;

/// Errors that can occur during Cleis client operations.
#[derive(Debug, thiserror::Error)]
pub enum CleisError {
    #[error("connection failed: {0}")]
    Connection(String),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("key not found")]
    NotFound,

    #[error("transaction conflict")]
    TxnConflict,

    #[error("key already exists")]
    AlreadyExists,

    #[error("authentication required")]
    AuthRequired,

    #[error("authentication failed")]
    AuthFailed,

    #[error("permission denied")]
    PermissionDenied,

    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("CQL syntax error: {0}")]
    SyntaxError(String),

    #[error("server busy — retry")]
    ServerBusy,

    #[error("server internal error")]
    InternalError,

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("codec error: {0}")]
    Codec(#[from] cleis_core::CodecError),

    #[error("msgpack encode error: {0}")]
    MsgpackEncode(String),

    #[error("msgpack decode error: {0}")]
    MsgpackDecode(String),

    #[error("gRPC error: {0}")]
    Grpc(#[from] tonic::Status),

    #[error("tls error: {0}")]
    Tls(String),

    #[error("timeout")]
    Timeout,
}

impl CleisError {
    /// Convert a CleisBin response code into the appropriate error variant.
    pub fn from_response_code(code: ResponseCode, detail: Option<String>) -> Self {
        match code {
            ResponseCode::NotFound => CleisError::NotFound,
            ResponseCode::TxnConflict => CleisError::TxnConflict,
            ResponseCode::AlreadyExists => CleisError::AlreadyExists,
            ResponseCode::AuthRequired => CleisError::AuthRequired,
            ResponseCode::AuthFailed => CleisError::AuthFailed,
            ResponseCode::PermissionDenied => CleisError::PermissionDenied,
            ResponseCode::BadRequest => CleisError::BadRequest(detail.unwrap_or_default()),
            ResponseCode::SyntaxError => CleisError::SyntaxError(detail.unwrap_or_default()),
            ResponseCode::ServerBusy => CleisError::ServerBusy,
            ResponseCode::InternalError => CleisError::InternalError,
            _ => CleisError::Protocol(format!("unexpected response code: {:?}", code)),
        }
    }
}

/// Alias for `std::result::Result<T, CleisError>`.
pub type Result<T> = std::result::Result<T, CleisError>;
