//! Transport configuration for the Cleis client.

/// Selects which wire protocol and transport the client uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// CleisBin binary protocol over TCP+TLS.
    /// Highest performance, sub-millisecond latency.
    /// Default port: 6380.
    CleisBin,

    /// gRPC over HTTP/2.
    /// Universal compatibility, load-balancer friendly.
    /// Default port: 6381.
    Grpc,

    /// gRPC over HTTP/3 (QUIC).
    /// Ideal for WAN, mobile, and connection-migration scenarios.
    /// Default port: 6381.
    Quic,
}

impl Default for Transport {
    fn default() -> Self {
        Transport::CleisBin
    }
}
