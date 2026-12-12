use crate::storage::Storage;
use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use rust_embed::RustEmbed;
use serde::Serialize;

#[derive(RustEmbed)]
#[folder = "web/dist"]
struct WebAssets;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) storage: Storage,
    pub(crate) watched_path_count: usize,
}

#[derive(Serialize)]
struct StorageHealth {
    engine: &'static str,
    version: String,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    storage: StorageHealth,
    watched_path_count: usize,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/health", get(health_handler))
        .fallback(static_asset_handler)
        .with_state(state)
}

async fn health_handler(State(state): State<AppState>) -> Response {
    let storage = state.storage.clone();
    let result = tokio::task::spawn_blocking(move || storage.duckdb_version()).await;

    match result {
        Ok(Ok(db_version)) => (
            StatusCode::OK,
            Json(HealthResponse {
                status: "ok",
                version: env!("CARGO_PKG_VERSION"),
                storage: StorageHealth {
                    engine: "duckdb",
                    version: db_version,
                },
                watched_path_count: state.watched_path_count,
            }),
        )
            .into_response(),
        Ok(Err(err)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: err.to_string(),
            }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("health check task failed: {err}"),
            }),
        )
            .into_response(),
    }
}

async fn static_asset_handler(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    if path == "api" || path.starts_with("api/") {
        return (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                error: "not found".to_owned(),
            }),
        )
            .into_response();
    }

    let target = if path.is_empty() { "index.html" } else { path };
    if let Some(asset) = WebAssets::get(target) {
        let mime = mime_guess::from_path(target).first_or_octet_stream();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, mime.as_ref())],
            asset.data,
        )
            .into_response();
    }

    if !path.contains('.')
        && let Some(index) = WebAssets::get("index.html")
    {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            index.data,
        )
            .into_response();
    }

    StatusCode::NOT_FOUND.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use serde_json::Value;
    use tower::ServiceExt;

    fn test_app(watched_path_count: usize) -> Router {
        let storage = Storage::open(":memory:").expect("in-memory duckdb should open");
        router(AppState {
            storage,
            watched_path_count,
        })
    }

    #[tokio::test]
    async fn health_endpoint_returns_ok_and_duckdb_version() {
        let app = test_app(2);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["status"], "ok");
        assert_eq!(body["storage"]["engine"], "duckdb");
        assert_ne!(body["storage"]["version"].as_str().unwrap_or(""), "");
        assert_eq!(body["watched_path_count"], 2);
    }

    #[tokio::test]
    async fn unknown_api_route_returns_json_404() {
        let app = test_app(0);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/unknown")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "not found");
    }

    #[tokio::test]
    async fn root_serves_embedded_solid_app() {
        let app = test_app(0);
        let response = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let html = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(html.contains(r#"<div id="root">"#));
    }
}
