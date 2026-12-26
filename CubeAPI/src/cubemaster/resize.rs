// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

//! `/cube/sandbox/resize` — live CPU/memory scale-up on a running sandbox.

use serde::{Deserialize, Serialize};

use super::{http_err, parse_response, CubeMasterClient, CubeMasterError, RetCode};

#[derive(Debug, Serialize)]
pub struct SandboxResizeRequest {
    #[serde(rename = "requestID")]
    pub request_id: String,
    #[serde(rename = "sandboxID")]
    pub sandbox_id: String,
    #[serde(rename = "instanceType")]
    pub instance_type: String,
    /// Target in millicores (whole vCPU multiples). Omitted keeps the current CPU.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu: Option<u32>,
    /// Target in MiB. Omitted keeps the current memory.
    #[serde(rename = "memory_mb", skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct SandboxResizeResponse {
    #[serde(rename = "requestID", alias = "RequestID", default)]
    pub request_id: String,
    #[serde(rename = "sandboxID", default)]
    pub sandbox_id: String,
    #[serde(default)]
    pub cpu: u32,
    #[serde(rename = "memory_mb", default)]
    pub memory_mb: u32,
    pub ret: RetCode,
}

impl CubeMasterClient {
    /// POST /cube/sandbox/resize — scale a running sandbox up in place.
    pub async fn resize_sandbox(
        &self,
        req: &SandboxResizeRequest,
    ) -> Result<SandboxResizeResponse, CubeMasterError> {
        let url = format!("{}/cube/sandbox/resize", self.base_url);
        let mut headers = reqwest::header::HeaderMap::new();
        crate::telemetry::inject(&mut headers);
        let resp = self
            .inner
            .post(&url)
            .headers(headers)
            .json(req)
            .send()
            .await
            .map_err(http_err)?;
        parse_response(resp).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_uses_cubemaster_wire_names() {
        let req = SandboxResizeRequest {
            request_id: "req-1".to_string(),
            sandbox_id: "sb-1".to_string(),
            instance_type: "cubebox".to_string(),
            cpu: Some(4000),
            memory_mb: Some(2048),
        };
        let value = serde_json::to_value(req).expect("serialize");
        assert_eq!(value["requestID"], "req-1");
        assert_eq!(value["sandboxID"], "sb-1");
        assert_eq!(value["instanceType"], "cubebox");
        assert_eq!(value["cpu"], 4000);
        assert_eq!(value["memory_mb"], 2048);
    }

    #[test]
    fn omitted_dimensions_are_not_serialized() {
        let req = SandboxResizeRequest {
            request_id: "req-2".to_string(),
            sandbox_id: "sb-2".to_string(),
            instance_type: "cubebox".to_string(),
            cpu: None,
            memory_mb: Some(512),
        };
        let value = serde_json::to_value(req).expect("serialize");
        assert!(value.get("cpu").is_none());
        assert_eq!(value["memory_mb"], 512);
    }
}
