// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Request body for POST /sandboxes/{sandboxID}/resize.
///
/// `cpu` (millicores) and `memory` (MiB) follow the create-time override
/// units. The E2B-style aliases `cpuCount` (whole vCPUs) and `memoryMB` (MiB)
/// are accepted too. At least one dimension is required; supplied values must
/// be positive integers.
#[derive(Debug, Deserialize, ToSchema)]
pub struct ResizeSandboxRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1)]
    pub cpu: Option<u32>,
    #[serde(
        rename = "cpuCount",
        alias = "cpu_count",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[schema(minimum = 1)]
    pub cpu_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1)]
    pub memory: Option<u32>,
    #[serde(
        rename = "memoryMB",
        alias = "memory_mb",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[schema(minimum = 1)]
    pub memory_mb: Option<u32>,
}

/// Effective sandbox resources after a live resize.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ResizeSandboxResponse {
    #[serde(rename = "sandboxID")]
    pub sandbox_id: String,
    #[serde(rename = "cpuCount")]
    pub cpu_count: u32,
    #[serde(rename = "memoryMB")]
    pub memory_mb: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserializes_units_and_aliases() {
        let req: ResizeSandboxRequest =
            serde_json::from_str(r#"{"cpu":4000,"memoryMB":2048}"#).expect("deserialize");
        assert_eq!(req.cpu, Some(4000));
        assert_eq!(req.memory_mb, Some(2048));

        let req: ResizeSandboxRequest =
            serde_json::from_str(r#"{"cpu_count":8,"memory_mb":4096}"#).expect("deserialize");
        assert_eq!(req.cpu_count, Some(8));
        assert_eq!(req.memory, None);
        assert_eq!(req.memory_mb, Some(4096));
    }

    #[test]
    fn response_uses_sdk_field_names() {
        let rsp = ResizeSandboxResponse {
            sandbox_id: "sb-1".to_string(),
            cpu_count: 4,
            memory_mb: 2048,
        };
        let value = serde_json::to_value(rsp).expect("serialize");
        assert_eq!(value["sandboxID"], "sb-1");
        assert_eq!(value["cpuCount"], 4);
        assert_eq!(value["memoryMB"], 2048);
    }
}
