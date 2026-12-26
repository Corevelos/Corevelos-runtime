// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

//! POST /sandboxes/{sandboxID}/resize — live CPU/memory scale-up.

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};

use crate::{
    error::AppResult,
    logging::{LogEvent, LogLevel},
    models::{ApiError, ResizeSandboxRequest, ResizeSandboxResponse},
    state::AppState,
};

#[utoipa::path(
    post,
    path = "/sandboxes/{sandboxID}/resize",
    params(
        ("sandboxID" = String, Path, description = "Sandbox identifier")
    ),
    request_body = ResizeSandboxRequest,
    responses(
        (status = 200, description = "Sandbox resized; the response carries the effective targets", body = ResizeSandboxResponse),
        (status = 400, description = "Invalid resize target", body = ApiError),
        (status = 404, description = "Sandbox not found", body = ApiError),
        (status = 409, description = "Sandbox is paused or busy, the target exceeds its ceiling, or node capacity is insufficient", body = ApiError),
        (status = 500, description = "Unexpected backend error", body = ApiError),
        (status = 503, description = "Backend temporarily unavailable", body = ApiError)
    )
)]
pub async fn resize_sandbox(
    State(state): State<AppState>,
    Path(sandbox_id): Path<String>,
    Json(body): Json<ResizeSandboxRequest>,
) -> AppResult<impl IntoResponse> {
    state
        .logger
        .log(
            LogEvent::new(LogLevel::Debug, "api.request")
                .field("handler", "resize_sandbox")
                .field("sandbox_id", &sandbox_id),
        )
        .await;
    let rsp = state
        .services
        .sandboxes
        .resize_sandbox(&sandbox_id, body)
        .await?;
    tracing::info!(
        sandbox_id = %sandbox_id,
        cpu_count = rsp.cpu_count,
        memory_mb = rsp.memory_mb,
        "resize_sandbox: success"
    );
    state
        .logger
        .log(
            LogEvent::new(LogLevel::Info, "sandbox.resized")
                .field("sandbox_id", &sandbox_id)
                .field_value("cpu_count", rsp.cpu_count)
                .field_value("memory_mb", rsp.memory_mb),
        )
        .await;
    Ok((StatusCode::OK, Json(rsp)))
}
