// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

//! Isolated multi-tenant metering, durable event stream, fleet truth, storage
//! breakdown, and runtime enforcement routes proxied to CubeMaster `/cube/metering/*`.
//!
//! Kept in a standalone module with a single `.merge(...)` hook in `routes.rs`
//! so upstream CubeSandbox updates merge cleanly without conflicts.

use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Router,
};

use crate::{
    error::AppError,
    middleware::{auth::unified_auth, rate_limit::rate_limit},
    state::AppState,
};

/// Build the `/v1/metering/*` router authenticated via CubeAPI's existing
/// `unified_auth` and `rate_limit` middleware.
pub fn build_router(state: &AppState, auth_configured: bool) -> Router<AppState> {
    let routes = Router::new()
        .route("/v1/metering/events", get(proxy_events))
        .route("/v1/metering/fleet", get(proxy_fleet))
        .route("/v1/metering/sandboxes/:sandboxID", get(proxy_get_sandbox))
        .route("/v1/metering/usage/summary", get(proxy_usage_summary))
        .route("/v1/metering/storage", get(proxy_storage))
        .route(
            "/v1/metering/sandboxes/:sandboxID/enforcement",
            post(proxy_sandbox_enforcement),
        )
        .route(
            "/v1/metering/sandboxes/:sandboxID/pause-lock",
            post(proxy_sandbox_pause_lock),
        )
        .route(
            "/v1/metering/sandboxes/:sandboxID/unlock",
            post(proxy_sandbox_unlock),
        )
        .route(
            "/v1/metering/tenants/:tenantID/stop",
            post(proxy_tenant_stop),
        )
        .route("/v1/metering/policies", get(proxy_list_policies))
        .route(
            "/v1/metering/policies/:scopeType/:scopeID",
            get(proxy_get_policy)
                .put(proxy_upsert_policy)
                .delete(proxy_delete_policy),
        )
        .route(
            "/v1/metering/webhooks",
            get(proxy_list_webhooks).post(proxy_create_webhook),
        )
        .route("/v1/metering/webhooks/:webhookID", delete(proxy_delete_webhook));

    if auth_configured {
        routes
            .layer(middleware::from_fn_with_state(state.clone(), rate_limit))
            .layer(middleware::from_fn_with_state(state.clone(), unified_auth))
    } else {
        routes
    }
}

fn validate_segment(raw: &str, name: &str) -> Result<(), AppError> {
    if raw.is_empty()
        || raw.len() > 191
        || raw.contains('/')
        || raw.contains('\\')
        || raw.contains("..")
        || raw.bytes().any(|b| b.is_ascii_control() || b == b'?' || b == b'#')
    {
        return Err(AppError::BadRequest(format!("invalid {name}")));
    }
    Ok(())
}

async fn forward(
    state: &AppState,
    method: Method,
    path: &str,
    query: Option<&str>,
    body: Option<Bytes>,
) -> Result<Response, AppError> {
    let base = state.config.cubemaster_url.trim_end_matches('/');
    let mut url = format!("{base}/cube/metering{path}");
    if let Some(q) = query.filter(|q| !q.is_empty()) {
        url.push('?');
        url.push_str(q);
    }

    let reqwest_method = reqwest::Method::from_bytes(method.as_str().as_bytes())
        .map_err(|e| AppError::Internal(anyhow::anyhow!("invalid http method: {e}")))?;

    let mut headers = reqwest::header::HeaderMap::new();
    crate::telemetry::inject(&mut headers);
    let mut builder = state.http_client.request(reqwest_method, &url).headers(headers);
    if let Some(payload) = body {
        if !payload.is_empty() {
            builder = builder
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(payload);
        }
    }

    let upstream = builder
        .send()
        .await
        .map_err(|e| AppError::Internal(anyhow::anyhow!("metering upstream error: {e}")))?;

    let status = StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

    let mut out_headers = HeaderMap::new();
    for name in ["content-type", "x-next-cursor", "x-latest-seq", "cache-control"] {
        if let Some(val) = upstream.headers().get(name) {
            if let Ok(hv) = HeaderValue::from_bytes(val.as_bytes()) {
                out_headers.insert(
                    axum::http::header::HeaderName::from_static(name),
                    hv,
                );
            }
        }
    }

    let bytes = upstream
        .bytes()
        .await
        .map_err(|e| AppError::Internal(anyhow::anyhow!("read metering upstream body: {e}")))?;

    Ok((status, out_headers, bytes).into_response())
}

async fn proxy_events(State(state): State<AppState>, OriginalUri(uri): OriginalUri) -> Result<Response, AppError> {
    forward(&state, Method::GET, "/events", uri.query(), None).await
}

async fn proxy_fleet(State(state): State<AppState>, OriginalUri(uri): OriginalUri) -> Result<Response, AppError> {
    forward(&state, Method::GET, "/fleet", uri.query(), None).await
}

async fn proxy_get_sandbox(
    State(state): State<AppState>,
    Path(sandbox_id): Path<String>,
) -> Result<Response, AppError> {
    validate_segment(&sandbox_id, "sandboxID")?;
    forward(&state, Method::GET, &format!("/sandboxes/{sandbox_id}"), None, None).await
}

async fn proxy_usage_summary(State(state): State<AppState>, OriginalUri(uri): OriginalUri) -> Result<Response, AppError> {
    forward(&state, Method::GET, "/usage/summary", uri.query(), None).await
}

async fn proxy_storage(State(state): State<AppState>) -> Result<Response, AppError> {
    forward(&state, Method::GET, "/storage", None, None).await
}

async fn proxy_sandbox_enforcement(
    State(state): State<AppState>,
    Path(sandbox_id): Path<String>,
    body: Bytes,
) -> Result<Response, AppError> {
    validate_segment(&sandbox_id, "sandboxID")?;
    forward(
        &state,
        Method::POST,
        &format!("/sandboxes/{sandbox_id}/enforcement"),
        None,
        Some(body),
    )
    .await
}

async fn proxy_sandbox_pause_lock(
    State(state): State<AppState>,
    Path(sandbox_id): Path<String>,
    body: Bytes,
) -> Result<Response, AppError> {
    validate_segment(&sandbox_id, "sandboxID")?;
    forward(
        &state,
        Method::POST,
        &format!("/sandboxes/{sandbox_id}/pause-lock"),
        None,
        Some(body),
    )
    .await
}

async fn proxy_sandbox_unlock(
    State(state): State<AppState>,
    Path(sandbox_id): Path<String>,
) -> Result<Response, AppError> {
    validate_segment(&sandbox_id, "sandboxID")?;
    forward(
        &state,
        Method::POST,
        &format!("/sandboxes/{sandbox_id}/unlock"),
        None,
        None,
    )
    .await
}

async fn proxy_tenant_stop(
    State(state): State<AppState>,
    Path(tenant_id): Path<String>,
    body: Bytes,
) -> Result<Response, AppError> {
    validate_segment(&tenant_id, "tenantID")?;
    forward(
        &state,
        Method::POST,
        &format!("/tenants/{tenant_id}/stop"),
        None,
        Some(body),
    )
    .await
}

async fn proxy_list_policies(State(state): State<AppState>, OriginalUri(uri): OriginalUri) -> Result<Response, AppError> {
    forward(&state, Method::GET, "/policies", uri.query(), None).await
}

async fn proxy_get_policy(
    State(state): State<AppState>,
    Path((scope_type, scope_id)): Path<(String, String)>,
) -> Result<Response, AppError> {
    validate_segment(&scope_type, "scopeType")?;
    validate_segment(&scope_id, "scopeID")?;
    forward(
        &state,
        Method::GET,
        &format!("/policies/{scope_type}/{scope_id}"),
        None,
        None,
    )
    .await
}

async fn proxy_upsert_policy(
    State(state): State<AppState>,
    Path((scope_type, scope_id)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, AppError> {
    validate_segment(&scope_type, "scopeType")?;
    validate_segment(&scope_id, "scopeID")?;
    forward(
        &state,
        Method::PUT,
        &format!("/policies/{scope_type}/{scope_id}"),
        None,
        Some(body),
    )
    .await
}

async fn proxy_delete_policy(
    State(state): State<AppState>,
    Path((scope_type, scope_id)): Path<(String, String)>,
) -> Result<Response, AppError> {
    validate_segment(&scope_type, "scopeType")?;
    validate_segment(&scope_id, "scopeID")?;
    forward(
        &state,
        Method::DELETE,
        &format!("/policies/{scope_type}/{scope_id}"),
        None,
        None,
    )
    .await
}

async fn proxy_list_webhooks(State(state): State<AppState>) -> Result<Response, AppError> {
    forward(&state, Method::GET, "/webhooks", None, None).await
}

async fn proxy_create_webhook(State(state): State<AppState>, body: Bytes) -> Result<Response, AppError> {
    forward(&state, Method::POST, "/webhooks", None, Some(body)).await
}

async fn proxy_delete_webhook(
    State(state): State<AppState>,
    Path(webhook_id): Path<String>,
) -> Result<Response, AppError> {
    validate_segment(&webhook_id, "webhookID")?;
    forward(
        &state,
        Method::DELETE,
        &format!("/webhooks/{webhook_id}"),
        None,
        None,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::ServerConfig, logging::noop::NoopLogger, routes::build_router};
    use axum::{extract::Query, Json};
    use axum_test::TestServer;
    use serde_json::{json, Value};
    use std::{collections::HashMap, sync::Arc};

    async fn mock_cubemaster() -> String {
        let app = Router::new()
            .route(
                "/cube/metering/events",
                get(|Query(params): Query<HashMap<String, String>>| async move {
                    let mut headers = HeaderMap::new();
                    headers.insert("x-next-cursor", HeaderValue::from_static("42"));
                    headers.insert("x-latest-seq", HeaderValue::from_static("42"));
                    (
                        StatusCode::OK,
                        headers,
                        Json(json!({
                            "format": params.get("format").cloned().unwrap_or_else(|| "cloudevents".into()),
                            "after_seq": params.get("after_seq").cloned().unwrap_or_default(),
                            "events": [],
                            "next_cursor": 42,
                            "latest_seq": 42,
                            "has_more": false
                        })),
                    )
                }),
            )
            .route(
                "/cube/metering/tenants/:tenantID/stop",
                post(|Path(tenant_id): Path<String>, Json(body): Json<Value>| async move {
                    Json(json!({
                        "tenant_id": tenant_id,
                        "action": body["action"],
                        "matched": 2,
                        "succeeded": 2,
                        "failed": 0
                    }))
                }),
            )
            .route(
                "/cube/metering/sandboxes/:sandboxID/pause-lock",
                post(|Path(sandbox_id): Path<String>| async move {
                    Json(json!({
                        "sandbox_id": sandbox_id,
                        "pause_locked": true
                    }))
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn metering_routes_require_auth_and_proxy_events_and_enforcement() {
        let cm_url = mock_cubemaster().await;
        let mut cfg = ServerConfig::default();
        cfg.cubemaster_url = cm_url;
        cfg.cube_api_key = Some("test-api-key".to_string());
        let state = AppState::new(cfg, Arc::new(NoopLogger)).await;
        let server = TestServer::new(build_router(state)).unwrap();

        // Unauthenticated request rejected with 401
        let unauth = server.get("/v1/metering/events").await;
        unauth.assert_status(StatusCode::UNAUTHORIZED);

        let api_key_name = axum::http::header::HeaderName::from_static("x-api-key");
        let api_key_val = HeaderValue::from_static("test-api-key");

        // Authenticated events query forwards query params & cursor headers
        let ev = server
            .get("/v1/metering/events")
            .add_query_param("after_seq", "10")
            .add_query_param("format", "openmeter")
            .add_header(api_key_name.clone(), api_key_val.clone())
            .await;
        ev.assert_status_ok();
        assert_eq!(ev.header("x-next-cursor"), "42");
        assert_eq!(ev.header("x-latest-seq"), "42");
        let body: Value = ev.json();
        assert_eq!(body["format"], "openmeter");
        assert_eq!(body["after_seq"], "10");

        // Pause-lock & tenant stop proxy cleanly
        let lock = server
            .post("/v1/metering/sandboxes/sbx-1/pause-lock")
            .add_header(api_key_name.clone(), api_key_val.clone())
            .json(&json!({"reason": "wallet_empty"}))
            .await;
        lock.assert_status_ok();
        assert_eq!(lock.json::<Value>()["pause_locked"], true);

        let stop = server
            .post("/v1/metering/tenants/tenant-9/stop")
            .add_header(api_key_name, api_key_val)
            .json(&json!({"action": "kill", "freeze_new_creates": true}))
            .await;
        stop.assert_status_ok();
        assert_eq!(stop.json::<Value>()["tenant_id"], "tenant-9");
    }
}
