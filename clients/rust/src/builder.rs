//! Client builder for constructing [`CleisClient`] instances.

use crate::transport::Transport;
use crate::error::{CleisError, Result};
use std::time::Duration;

/// Builder for configuring and creating a [`CleisClient`](crate::CleisClient).
pub struct CleisClientBuilder {
    endpoint: Option<String>,
    transport: Transport,
    tls: bool,
    timeout: Duration,
}

impl CleisClientBuilder {
    pub fn new() -> Self {
        Self {
            endpoint: None,
            transport: Transport::default(),
            tls: true,
            timeout: Duration::from_secs(30),
        }
    }

    /// Set the server endpoint (host:port).
    pub fn endpoint(mut self, addr: &str) -> Self {
        self.endpoint = Some(addr.to_string());
        self
    }

    /// Select the wire protocol transport.
    pub fn transport(mut self, t: Transport) -> Self {
        self.transport = t;
        self
    }

    /// Disable TLS (not recommended for production).
    pub fn no_tls(mut self) -> Self {
        self.tls = false;
        self
    }

    /// Set the default operation timeout.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }

    /// Build and connect the client.
    pub async fn build(self) -> Result<crate::CleisClient> {
        let endpoint = self.endpoint
            .ok_or_else(|| CleisError::Connection("endpoint not set".into()))?;

        crate::CleisClient::connect(endpoint, self.transport, self.tls, self.timeout).await
    }
}

impl Default for CleisClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}
