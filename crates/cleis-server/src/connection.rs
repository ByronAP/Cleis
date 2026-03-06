//! Per-connection request/response loop for CleisBin TCP sessions.
//!
//! Handles both TLS and plaintext connections. Manages idle timeouts,
//! transaction lifecycle, and LiveQuery subscription streaming.

use crate::Session;
use crate::dispatch;
use crate::live_query;
use cleis_cluster::SwarmController;
use cleis_codec::FrameCodec;
use cleis_engine::Engine;
use futures::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_util::codec::Framed;
use tracing::{info, warn};

/// Handle a single CleisBin connection (TLS or plaintext).
///
/// Reads frames from the stream, dispatches each to the engine,
/// and sends back the response. Auto-aborts any active transaction
/// when the connection closes.
#[allow(clippy::too_many_arguments)] // Connection handler needs all context; grouping into a struct would add indirection without benefit
pub async fn handle_connection<S>(
    stream: S,
    peer_addr: SocketAddr,
    engine: Arc<Engine>,
    swarm: Option<Arc<SwarmController>>,
    dispatch_ctx: Arc<dispatch::DispatchContext>,
    idle_timeout_secs: u64,
    max_transactions: u64,
    max_frame_size: u32,
) -> Result<(), Box<dyn std::error::Error>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + std::marker::Unpin,
{
    info!("New connection from {}", peer_addr);
    let buf_stream = tokio::io::BufWriter::with_capacity(8192, stream);
    let mut framed = Framed::new(buf_stream, FrameCodec::with_max_payload(max_frame_size));
    let mut session = Session::new();
    session.max_transactions = max_transactions;

    let idle_duration = if idle_timeout_secs > 0 {
        std::time::Duration::from_secs(idle_timeout_secs)
    } else {
        std::time::Duration::from_secs(u64::MAX) // effectively disabled
    };

    loop {
        // If we have an active subscription, select between client frames and subscription events
        if let Some(ref mut sub_rx) = session.subscription_rx {
            tokio::select! {
                result = tokio::time::timeout(idle_duration, framed.next()) => {
                    let frame_result = match result {
                        Ok(Some(r)) => r,
                        Ok(None) => break, // stream ended
                        Err(_) => {
                            warn!(
                                "Idle timeout ({}s) reached for {}",
                                idle_timeout_secs, peer_addr
                            );
                            break;
                        }
                    };

                    let frame = match frame_result {
                        Ok(f) => f,
                        Err(e) => {
                            if e.to_string().contains("I/O error") {
                                tracing::debug!("Connection from {} closed: {}", peer_addr, e);
                            } else {
                                warn!("Decode error from {}: {}", peer_addr, e);
                            }
                            break;
                        }
                    };

                    let was_in_txn = session.active_txn.is_some();
                    let response =
                        dispatch::dispatch(&engine, frame, &mut session, swarm.clone(), &dispatch_ctx).await;
                    let is_in_txn = session.active_txn.is_some();

                    if was_in_txn && !is_in_txn {
                        session.txn_count += 1;
                    }

                    framed.send(response).await?;

                    if max_transactions > 0 && session.txn_count >= max_transactions {
                        warn!(
                            "Per-connection txn limit ({}) reached for {}",
                            max_transactions, peer_addr
                        );
                        break;
                    }
                }
                event = sub_rx.recv() => {
                    match event {
                        Some(write_event) => {
                            let stream_frame = build_stream_event_frame(&write_event);
                            if framed.send(stream_frame).await.is_err() {
                                break; // Client disconnected
                            }
                        }
                        None => {
                            // Subscription channel closed
                            session.subscription_rx = None;
                            session.subscription_id = None;
                        }
                    }
                }
            }
        } else {
            // No active subscription — standard request-response loop
            let result = tokio::time::timeout(idle_duration, framed.next()).await;

            let frame_result = match result {
                Ok(Some(r)) => r,
                Ok(None) => break, // stream ended
                Err(_) => {
                    warn!(
                        "Idle timeout ({}s) reached for {}",
                        idle_timeout_secs, peer_addr
                    );
                    break;
                }
            };

            let frame = match frame_result {
                Ok(f) => f,
                Err(e) => {
                    if e.to_string().contains("I/O error") {
                        tracing::debug!("Connection from {} closed: {}", peer_addr, e);
                    } else {
                        warn!("Decode error from {}: {}", peer_addr, e);
                    }
                    break;
                }
            };

            let was_in_txn = session.active_txn.is_some();
            let response =
                dispatch::dispatch(&engine, frame, &mut session, swarm.clone(), &dispatch_ctx)
                    .await;
            let is_in_txn = session.active_txn.is_some();

            if was_in_txn && !is_in_txn {
                session.txn_count += 1;
            }

            framed.send(response).await?;

            if max_transactions > 0 && session.txn_count >= max_transactions {
                warn!(
                    "Per-connection txn limit ({}) reached for {}",
                    max_transactions, peer_addr
                );
                break;
            }
        }
    }

    // Unregister any active subscription
    if let Some(sub_id) = session.subscription_id.take() {
        dispatch_ctx.live_query.unregister(sub_id);
    }

    // Auto-abort any active transaction on disconnect
    if let Some(txn_id) = session.active_txn.take() {
        warn!(
            "Auto-aborting transaction {:?} on disconnect from {}",
            txn_id, peer_addr
        );
        let _ = engine.txn_mgr.abort(txn_id);
    }

    info!("Connection from {} closed", peer_addr);
    Ok(())
}

/// Build a STREAM frame for a LiveQuery write event pushed to the client.
fn build_stream_event_frame(write_event: &live_query::WriteEvent) -> cleis_codec::Frame {
    #[derive(serde::Serialize)]
    struct StreamEvent {
        event_type: String,
        key: String,
        commit_ts: u64,
    }
    let se = StreamEvent {
        event_type: if write_event.value.is_none() {
            "DELETE".to_string()
        } else {
            "INSERT".to_string()
        },
        key: write_event.key.to_string(),
        commit_ts: write_event.commit_ts,
    };
    let event_payload = rmp_serde::to_vec_named(&se).unwrap_or_default();
    cleis_codec::Frame {
        correlation_id: 0, // unsolicited push
        flags: cleis_codec::FrameFlags::STREAM,
        code: cleis_codec::ResponseCode::Ok.code(),
        txn_id: None,
        payload: bytes::Bytes::from(event_payload),
    }
}
