//! Transport probing for peer-to-peer connections.
//!
//! When `PeerTransport::Auto` is configured, each peer connection probes
//! both TCP and QUIC latency and selects the faster transport. This ensures
//! optimal performance in mixed network environments (datacenter = TCP wins,
//! WAN with packet loss = QUIC wins).
//!
//! ## Resilience
//!
//! - **Retry with backoff**: If both probes fail (e.g. peer not yet up), retries
//!   up to [`MAX_RETRIES`] times with exponential backoff before falling back.
//! - **Periodic re-probe**: A background task re-probes all peers on a
//!   configurable interval and updates their resolved transport if conditions
//!   change. See [`start_periodic_reprobe`].

use crate::peer_mesh::PeerMesh;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

// ============================================================
// Public types
// ============================================================

/// Transport protocol for peer-to-peer communication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PeerTransport {
    /// Auto-detect: probe both TCP and QUIC, pick the fastest.
    #[default]
    Auto,
    /// Force TCP (with TLS) for this peer.
    Tcp,
    /// Force QUIC for this peer.
    Quic,
}

/// Result of a transport probe for a single peer.
#[derive(Debug, Clone)]
pub struct ProbeResult {
    /// Peer address probed.
    pub addr: SocketAddr,
    /// TCP round-trip latency (None if TCP probe failed).
    pub tcp_latency: Option<Duration>,
    /// QUIC round-trip latency (None if QUIC probe failed).
    pub quic_latency: Option<Duration>,
    /// Selected transport based on probe results.
    pub selected: ResolvedTransport,
}

/// The resolved (concrete) transport — Auto has been resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedTransport {
    Tcp,
    Quic,
}

impl std::fmt::Display for ResolvedTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResolvedTransport::Tcp => write!(f, "TCP"),
            ResolvedTransport::Quic => write!(f, "QUIC"),
        }
    }
}

// ============================================================
// Configuration constants
// ============================================================

/// Number of probe pings to send per transport.
const PROBE_COUNT: usize = 5;
/// Timeout for each individual probe attempt.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum retries when both probes fail (e.g. peer still booting).
const MAX_RETRIES: u32 = 3;
/// Initial backoff between retries.
const INITIAL_BACKOFF: Duration = Duration::from_secs(2);
/// Default periodic re-probe interval.
pub const DEFAULT_REPROBE_INTERVAL: Duration = Duration::from_secs(300); // 5 minutes
/// Delay between probing successive peers to avoid bursting all checks at once.
const INTER_PEER_PROBE_DELAY: Duration = Duration::from_secs(2);

// ============================================================
// Single-shot resolve (with retry)
// ============================================================

impl PeerTransport {
    /// Resolve Auto to a concrete transport for a given peer.
    ///
    /// - `Auto`: probes both TCP and QUIC, picks the one with lower latency.
    ///   If both fail, retries up to [`MAX_RETRIES`] times with exponential
    ///   backoff before falling back to TCP.
    /// - `Tcp` / `Quic`: returns the hard-coded choice without probing.
    pub async fn resolve(&self, addr: SocketAddr, quic_port: u16) -> ProbeResult {
        match self {
            PeerTransport::Tcp => ProbeResult {
                addr,
                tcp_latency: None,
                quic_latency: None,
                selected: ResolvedTransport::Tcp,
            },
            PeerTransport::Quic => ProbeResult {
                addr,
                tcp_latency: None,
                quic_latency: None,
                selected: ResolvedTransport::Quic,
            },
            PeerTransport::Auto => {
                // Retry loop with exponential backoff
                let mut backoff = INITIAL_BACKOFF;
                for attempt in 0..=MAX_RETRIES {
                    let result = probe_peer(addr, quic_port).await;

                    // If at least one transport succeeded, return immediately
                    if result.tcp_latency.is_some() || result.quic_latency.is_some() {
                        return result;
                    }

                    // Both failed — retry if we have attempts left
                    if attempt < MAX_RETRIES {
                        info!(
                            "Transport probe {} failed (attempt {}/{}), retrying in {:?}",
                            addr,
                            attempt + 1,
                            MAX_RETRIES + 1,
                            backoff,
                        );
                        tokio::time::sleep(backoff).await;
                        backoff *= 2; // exponential backoff
                    }
                }

                // All retries exhausted — fall back to TCP
                warn!(
                    "Transport probe {} → TCP fallback (all {} attempts failed)",
                    addr,
                    MAX_RETRIES + 1
                );
                ProbeResult {
                    addr,
                    tcp_latency: None,
                    quic_latency: None,
                    selected: ResolvedTransport::Tcp,
                }
            }
        }
    }
}

// ============================================================
// Periodic re-probing background task
// ============================================================

/// Spawn a background task that periodically re-probes all peers and updates
/// their resolved transport if network conditions have changed.
///
/// - `initial_delay`: Time to wait before the first re-probe cycle (allows
///   peers to fully boot).
/// - `interval`: Time between re-probe cycles.
/// - `mesh`: The peer mesh whose connections may be updated.
/// - `transport_mode`: The configured transport mode. If forced (Tcp/Quic),
///   the task does nothing.
/// - `quic_port`: QUIC port used for probing.
///
/// Returns a `JoinHandle` that can be used to cancel the task.
pub fn start_periodic_reprobe(
    initial_delay: Duration,
    interval: Duration,
    mesh: Arc<PeerMesh>,
    transport_mode: PeerTransport,
    quic_port: u16,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Skip if transport is forced
        if transport_mode != PeerTransport::Auto {
            info!(
                "Periodic transport re-probe disabled (transport forced to {:?})",
                transport_mode
            );
            return;
        }

        info!(
            "Periodic transport re-probe starting in {:?}, interval {:?}",
            initial_delay, interval,
        );

        // Wait for cluster to stabilize before first probe
        tokio::time::sleep(initial_delay).await;

        loop {
            // Snapshot current peers
            let peers: Vec<(u64, SocketAddr)> = mesh.peer_addrs().await;

            if peers.is_empty() {
                debug!("No peers to re-probe");
                tokio::time::sleep(interval).await;
                continue;
            }

            info!("Re-probing transport for {} peers", peers.len());

            for (node_id, addr) in &peers {
                let result = probe_peer(*addr, quic_port).await;

                // Only update if we got a valid result
                if result.tcp_latency.is_some() || result.quic_latency.is_some() {
                    let old_transport = mesh.get_peer_transport(*node_id).await;
                    if let Some(old) = old_transport {
                        if old != result.selected {
                            info!(
                                "Transport change for node {}: {} → {} (TCP: {:?}, QUIC: {:?})",
                                node_id,
                                old,
                                result.selected,
                                result.tcp_latency,
                                result.quic_latency,
                            );
                            mesh.update_peer_transport(*node_id, result.selected).await;
                        } else {
                            debug!(
                                "Transport unchanged for node {}: {} (TCP: {:?}, QUIC: {:?})",
                                node_id, result.selected, result.tcp_latency, result.quic_latency,
                            );
                        }
                    }
                } else {
                    debug!(
                        "Re-probe for node {} failed, keeping current transport",
                        node_id
                    );
                }

                // Stagger probes: wait before probing the next peer to avoid
                // bursting all health checks at the same instant.
                tokio::time::sleep(INTER_PEER_PROBE_DELAY).await;
            }

            tokio::time::sleep(interval).await;
        }
    })
}

// ============================================================
// Core probing logic
// ============================================================

/// Probe both TCP and QUIC to a peer and select the faster transport.
async fn probe_peer(tcp_addr: SocketAddr, quic_port: u16) -> ProbeResult {
    let quic_addr = SocketAddr::new(tcp_addr.ip(), quic_port);

    // Probe TCP and QUIC concurrently
    let (tcp_result, quic_result) = tokio::join!(probe_tcp(tcp_addr), probe_quic(quic_addr),);

    let selected = match (&tcp_result, &quic_result) {
        (Some(tcp_lat), Some(quic_lat)) => {
            if tcp_lat <= quic_lat {
                info!(
                    "Transport probe {} → TCP selected (TCP: {:?}, QUIC: {:?})",
                    tcp_addr, tcp_lat, quic_lat
                );
                ResolvedTransport::Tcp
            } else {
                info!(
                    "Transport probe {} → QUIC selected (TCP: {:?}, QUIC: {:?})",
                    tcp_addr, tcp_lat, quic_lat
                );
                ResolvedTransport::Quic
            }
        }
        (Some(tcp_lat), None) => {
            info!(
                "Transport probe {} → TCP (QUIC unavailable, TCP: {:?})",
                tcp_addr, tcp_lat
            );
            ResolvedTransport::Tcp
        }
        (None, Some(quic_lat)) => {
            info!(
                "Transport probe {} → QUIC (TCP unavailable, QUIC: {:?})",
                tcp_addr, quic_lat
            );
            ResolvedTransport::Quic
        }
        (None, None) => {
            // Don't log here — the caller (resolve with retry) handles this
            ResolvedTransport::Tcp
        }
    };

    ProbeResult {
        addr: tcp_addr,
        tcp_latency: tcp_result,
        quic_latency: quic_result,
        selected,
    }
}

/// Probe TCP latency by attempting a connection and measuring time.
///
/// Sends PROBE_COUNT connection attempts and returns the median latency.
async fn probe_tcp(addr: SocketAddr) -> Option<Duration> {
    let mut latencies = Vec::with_capacity(PROBE_COUNT);

    for i in 0..PROBE_COUNT {
        let start = Instant::now();
        match tokio::time::timeout(PROBE_TIMEOUT, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => {
                let elapsed = start.elapsed();
                latencies.push(elapsed);
                drop(stream);
                debug!("TCP probe {} to {} = {:?}", i + 1, addr, elapsed);
            }
            Ok(Err(e)) => {
                debug!("TCP probe {} to {} failed: {}", i + 1, addr, e);
            }
            Err(_) => {
                debug!("TCP probe {} to {} timed out", i + 1, addr);
            }
        }
    }

    if latencies.is_empty() {
        return None;
    }

    latencies.sort();
    // Return median (p50)
    Some(latencies[latencies.len() / 2])
}

/// Probe QUIC latency by attempting a UDP connect and measuring time.
///
/// Since full QUIC handshake requires crypto setup, we probe with UDP
/// connectivity as an approximation. In practice, QUIC adds ~1 RTT for
/// handshake on top of this.
async fn probe_quic(addr: SocketAddr) -> Option<Duration> {
    let mut latencies = Vec::with_capacity(PROBE_COUNT);

    // Bind to the correct address family to match the target peer address.
    // IPv4 targets → bind 0.0.0.0:0, IPv6 targets → bind [::]:0
    let bind_addr: SocketAddr = if addr.is_ipv6() {
        "[::]:0".parse().unwrap()
    } else {
        "0.0.0.0:0".parse().unwrap()
    };

    for i in 0..PROBE_COUNT {
        let start = Instant::now();
        match tokio::net::UdpSocket::bind(bind_addr).await {
            Ok(socket) => match tokio::time::timeout(PROBE_TIMEOUT, socket.connect(addr)).await {
                Ok(Ok(())) => {
                    let probe = b"CLEIS_PROBE";
                    match tokio::time::timeout(PROBE_TIMEOUT, socket.send(probe)).await {
                        Ok(Ok(_)) => {
                            let elapsed = start.elapsed();
                            latencies.push(elapsed);
                            debug!("QUIC probe {} to {} = {:?}", i + 1, addr, elapsed);
                        }
                        _ => {
                            debug!("QUIC probe {} to {} send failed", i + 1, addr);
                        }
                    }
                }
                Ok(Err(e)) => {
                    debug!("QUIC probe {} to {} connect failed: {}", i + 1, addr, e);
                }
                Err(_) => {
                    debug!("QUIC probe {} to {} timed out", i + 1, addr);
                }
            },
            Err(e) => {
                debug!("QUIC probe {} bind failed: {}", i + 1, e);
            }
        }
    }

    if latencies.is_empty() {
        return None;
    }

    latencies.sort();
    // Median latency + small constant for QUIC handshake overhead (~1 RTT)
    let median = latencies[latencies.len() / 2];
    Some(median + Duration::from_millis(5))
}

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_peer_transport_default_is_auto() {
        assert_eq!(PeerTransport::default(), PeerTransport::Auto);
    }

    #[tokio::test]
    async fn test_forced_tcp_skips_probe() {
        let result = PeerTransport::Tcp
            .resolve("127.0.0.1:6380".parse().unwrap(), 6383)
            .await;
        assert_eq!(result.selected, ResolvedTransport::Tcp);
        assert!(result.tcp_latency.is_none()); // No probe performed
    }

    #[tokio::test]
    async fn test_forced_quic_skips_probe() {
        let result = PeerTransport::Quic
            .resolve("127.0.0.1:6380".parse().unwrap(), 6383)
            .await;
        assert_eq!(result.selected, ResolvedTransport::Quic);
        assert!(result.quic_latency.is_none()); // No probe performed
    }

    #[test]
    fn test_resolved_transport_display() {
        assert_eq!(format!("{}", ResolvedTransport::Tcp), "TCP");
        assert_eq!(format!("{}", ResolvedTransport::Quic), "QUIC");
    }
}
