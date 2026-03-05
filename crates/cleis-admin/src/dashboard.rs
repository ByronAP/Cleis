//! Embedded dashboard SPA served via rust-embed.
//!
//! All files under `dashboard/` are compiled into the binary at build time.
//! The dashboard is served from the admin HTTP root (`/`).

use axum::{
    http::{StatusCode, header},
    response::{Html, IntoResponse, Response},
};
use rust_embed::Embed;

#[derive(Embed)]
#[folder = "dashboard/"]
struct DashboardAssets;

/// Serve embedded dashboard files. Falls back to `index.html` for SPA routing.
pub async fn dashboard_handler(uri: axum::http::Uri) -> impl IntoResponse {
    let path = uri.path().trim_start_matches('/');

    // Try exact path first, then fall back to index.html
    let path = if path.is_empty() { "index.html" } else { path };

    match DashboardAssets::get(path) {
        Some(file) => {
            let mime = mime_guess::from_path(path)
                .first_or_octet_stream()
                .to_string();
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime)
                .header(header::CACHE_CONTROL, "public, max-age=3600")
                .body(axum::body::Body::from(file.data.to_vec()))
                .unwrap()
        }
        None => {
            // SPA fallback: serve index.html for unknown routes
            match DashboardAssets::get("index.html") {
                Some(index) => Html(
                    String::from_utf8_lossy(&index.data).into_owned(),
                )
                .into_response(),
                None => (StatusCode::NOT_FOUND, "Dashboard not found").into_response(),
            }
        }
    }
}
