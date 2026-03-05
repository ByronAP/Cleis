//! Administrative metrics, monitoring, dashboard, and protobuf definitions
//! for Cleis.
//!
//! Provides the [`MetricsRegistry`] which tracks connection counts,
//! command rates, and engine statistics for the admin gRPC API.
//! Also provides the [`admin_http`] module with HTTP endpoints,
//! the [`dashboard`] module with the embedded SPA, and the [`proto`]
//! module with tonic gRPC stubs for admin and cluster services.

pub mod admin_http;
pub mod dashboard;
pub mod metrics;
pub mod proto;

pub use admin_http::{AdminState, ClientInfo, spawn_admin_http};
pub use metrics::{
    LatencySnapshot, MetricsRegistry, MetricsSnapshot, OpsRateSnapshot, SlowLogEntry,
};
