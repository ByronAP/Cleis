//! # cleis-client
//!
//! Official Rust client for the Cleis distributed key-value store.
//!
//! Supports three transports:
//! - **CleisBin/TCP** — Native binary protocol for sub-millisecond latency
//! - **gRPC/HTTP2** — Standard gRPC for universal compatibility
//! - **gRPC/QUIC** — gRPC over HTTP/3 for WAN and mobile use cases
//!
//! # Quick Start
//!
//! ```no_run
//! use cleis_client::{CleisClient, Transport};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let client = CleisClient::builder()
//!         .endpoint("127.0.0.1:6380")
//!         .transport(Transport::CleisBin)
//!         .build()
//!         .await?;
//!
//!     client.set("user:1", b"alice").await?;
//!     let value = client.get("user:1").await?;
//!
//!     // Transactions
//!     let mut txn = client.begin().await?;
//!     txn.set("balance:alice", b"100").await?;
//!     txn.set("balance:bob", b"200").await?;
//!     txn.commit().await?;
//!
//!     Ok(())
//! }
//! ```

pub mod error;
pub mod transport;
pub mod client;
pub mod builder;
pub mod grpc_transport;

pub use client::CleisClient;
pub use builder::CleisClientBuilder;
pub use error::{CleisError, Result};
pub use transport::Transport;
