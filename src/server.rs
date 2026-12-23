use crate::ingestion::{IngestionMonitor, IngestionSnapshot};
use crate::storage::Storage;
use axum::Json;
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};

const DEFAULT_WINDOW_SECS: u64 = 3600;
const MAX_WINDOW_SECS: u64 = 604_800;
const DEFAULT_SESSIONS_LIMIT: u64 = 50;
const MAX_SESSIONS_LIMIT: u64 = 200;
const DEFAULT_EVENTS_LIMIT: u64 = 100;
const MAX_EVENTS_LIMIT: u64 = 500;
const DEFAULT_CONTEXT_LINES: u64 = 5;
const MAX_CONTEXT_LINES: u64 = 50;

#[derive(RustEmbed)]
#[folder = "web/dist"]
struct WebAssets;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) storage: Storage,
    pub(crate) watched_path_count: usize,
    pub(crate) ingestion_monitor: IngestionMonitor,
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
    ingestion: IngestionSnapshot,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Deserialize)]
struct SummaryQuery {
    window_secs: Option<u64>,
}

#[derive(Deserialize)]
struct PageQuery {
    limit: Option<u64>,
    offset: Option<u64>,
}

#[derive(Deserialize)]
struct EventContextQuery {
    context: Option<u64>,
}

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/health", get(health_handler))
        .route("/api/summary", get(summary_handler))
        .route("/api/sessions", get(sessions_handler))
        .route("/api/sessions/{session_id}", get(session_detail_handler))
        .route("/api/events/{event_id}", get(event_context_handler))
        .fallback(static_asset_handler)
        .with_state(state)
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(ErrorResponse {
            error: message.into(),
        }),
    )
        .into_response()
}

fn validate_range(name: &str, value: u64, min: u64, max: u64) -> Result<u64, String> {
    if (min..=max).contains(&value) {
        Ok(value)
    } else {
        Err(format!("{name} must be between {min} and {max}"))
    }
}

async fn summary_handler(
    State(state): State<AppState>,
    Query(query): Query<SummaryQuery>,
) -> Response {
    let window_secs = match validate_range(
        "window_secs",
        query.window_secs.unwrap_or(DEFAULT_WINDOW_SECS),
        1,
        MAX_WINDOW_SECS,
    ) {
        Ok(v) => v,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, msg),
    };

    match state.storage.summary_async(window_secs).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

async fn sessions_handler(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Response {
    let limit = match validate_range(
        "limit",
        query.limit.unwrap_or(DEFAULT_SESSIONS_LIMIT),
        1,
        MAX_SESSIONS_LIMIT,
    ) {
        Ok(v) => v,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, msg),
    };
    let offset = query.offset.unwrap_or(0);

    match state.storage.sessions_async(limit, offset).await {
        Ok(sessions) => (StatusCode::OK, Json(sessions)).into_response(),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

async fn session_detail_handler(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Response {
    let limit = match validate_range(
        "limit",
        query.limit.unwrap_or(DEFAULT_EVENTS_LIMIT),
        1,
        MAX_EVENTS_LIMIT,
    ) {
        Ok(v) => v,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, msg),
    };
    let offset = query.offset.unwrap_or(0);

    match state
        .storage
        .session_detail_async(session_id, limit, offset)
        .await
    {
        Ok(Some(detail)) => (StatusCode::OK, Json(detail)).into_response(),
        Ok(None) => error_response(StatusCode::NOT_FOUND, "session not found"),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

async fn event_context_handler(
    State(state): State<AppState>,
    Path(event_id): Path<u64>,
    Query(query): Query<EventContextQuery>,
) -> Response {
    let context_lines = match validate_range(
        "context",
        query.context.unwrap_or(DEFAULT_CONTEXT_LINES),
        0,
        MAX_CONTEXT_LINES,
    ) {
        Ok(v) => v,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, msg),
    };

    match state
        .storage
        .event_context_async(event_id, context_lines)
        .await
    {
        Ok(Some(ctx)) => (StatusCode::OK, Json(ctx)).into_response(),
        Ok(None) => error_response(StatusCode::NOT_FOUND, "event not found"),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

async fn health_handler(State(state): State<AppState>) -> Response {
    match state.storage.duckdb_version().await {
        Ok(db_version) => (
            StatusCode::OK,
            Json(HealthResponse {
                status: "ok",
                version: env!("CARGO_PKG_VERSION"),
                storage: StorageHealth {
                    engine: "duckdb",
                    version: db_version,
                },
                watched_path_count: state.watched_path_count,
                ingestion: state.ingestion_monitor.snapshot(),
            }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: err.to_string(),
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
            ingestion_monitor: IngestionMonitor::inert(),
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
        assert_eq!(body["ingestion"]["records_ingested"], 0);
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

    async fn get_json(app: &Router, uri: &str) -> (StatusCode, Value) {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        (status, body)
    }

    #[tokio::test]
    async fn analytics_and_drilldown_endpoints_work_end_to_end() {
        let storage = Storage::open(":memory:").unwrap();
        let cp = crate::storage::FileCheckpoint {
            file_dev: None,
            file_ino: None,
            byte_offset: 10,
        };
        let events = vec![crate::storage::EventRecord {
            file_offset: 10,
            timestamp: None,
            session_id: Some("sess-1".to_owned()),
            event_type: Some("tool_call".to_owned()),
            level: Some("info".to_owned()),
            tool: Some("rg".to_owned()),
            status: Some("ok".to_owned()),
            message: Some("found match".to_owned()),
            duration_ms: Some(15),
            input_tokens: Some(40),
            output_tokens: Some(10),
            exit_code: Some(0),
        }];
        tokio::task::spawn_blocking({
            let storage = storage.clone();
            move || storage.persist_batch(std::path::Path::new("/tmp/api.jsonl"), cp, events)
        })
        .await
        .unwrap()
        .unwrap();

        let app = router(AppState {
            storage,
            watched_path_count: 1,
            ingestion_monitor: IngestionMonitor::inert(),
        });

        let (status, summary) = get_json(&app, "/api/summary?window_secs=3600").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(summary["total_events"], 1);
        assert_eq!(summary["tools"][0]["tool"], "rg");

        let (status, _) = get_json(&app, "/api/summary?window_secs=0").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, sessions) = get_json(&app, "/api/sessions").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sessions[0]["session_id"], "sess-1");

        let (status, detail) = get_json(&app, "/api/sessions/sess-1").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["events"].as_array().unwrap().len(), 1);

        let (status, _) = get_json(&app, "/api/sessions/missing").await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, ctx) = get_json(&app, "/api/events/1?context=2").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ctx["target_event_id"], 1);

        let (status, _) = get_json(&app, "/api/events/999").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
