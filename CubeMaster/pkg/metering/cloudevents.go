// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	CloudEventsSpecVersion = "1.0"
	ContentTypeJSON        = "application/json"

	// Canonical CNCF CloudEvents types (OpenMeter / Lago / Flexprice compatible)
	TypeSandboxCreated      = "io.cubesandbox.sandbox.created.v1"
	TypeSandboxPaused       = "io.cubesandbox.sandbox.paused.v1"
	TypeSandboxResumed      = "io.cubesandbox.sandbox.resumed.v1"
	TypeSandboxTerminated   = "io.cubesandbox.sandbox.terminated.v1"
	TypeSandboxCheckpointed = "io.cubesandbox.sandbox.checkpointed.v1"
	TypeSandboxUpdated      = "io.cubesandbox.sandbox.updated.v1"

	TypeUsageCompute = "io.cubesandbox.usage.compute.v1"
	TypeUsageStorage = "io.cubesandbox.usage.storage.v1"
	TypeUsageNetwork = "io.cubesandbox.usage.network.v1"

	TypeEnforcementApplied = "io.cubesandbox.enforcement.applied.v1"

	UnattributedSubject = "unattributed"
)

// CloudEvent follows CNCF CloudEvents v1.0 JSON format and OpenMeter's native
// ingestion schema (POST /api/v1/events) with deterministic idempotency via
// (id, source).
type CloudEvent struct {
	SpecVersion     string         `json:"specversion"`
	ID              string         `json:"id"`
	Source          string         `json:"source"`
	Type            string         `json:"type"`
	Subject         string         `json:"subject"`
	Time            time.Time      `json:"time"`
	DataContentType string         `json:"datacontenttype,omitempty"`
	CubeSandboxID   string         `json:"cubesandboxid,omitempty"`
	CubeTenantID    string         `json:"cubetenantid,omitempty"`
	CubeProjectID   string         `json:"cubeprojectid,omitempty"`
	CubeSeq         int64          `json:"cubeseq,omitempty"`
	Data            map[string]any `json:"data"`
}

// LagoEvent matches Lago's POST /api/v1/events ingestion schema.
type LagoEvent struct {
	TransactionID          string         `json:"transaction_id"`
	ExternalSubscriptionID string         `json:"external_subscription_id"`
	Code                   string         `json:"code"`
	Timestamp              int64          `json:"timestamp"`
	Properties             map[string]any `json:"properties"`
}

// FlexpriceEvent matches Flexprice's usage event ingestion schema.
type FlexpriceEvent struct {
	EventID            string         `json:"event_id"`
	ExternalCustomerID string         `json:"external_customer_id"`
	EventName          string         `json:"event_name"`
	Timestamp          string         `json:"timestamp"`
	Source             string         `json:"source"`
	Properties         map[string]any `json:"properties"`
}

// Attribution identifies tenant/owner/project extracted from sandbox metadata.
type Attribution struct {
	Subject      string
	TenantID     string
	ProjectID    string
	Unattributed bool
}

// IsInternalTemplateBuildSandbox reports whether a sandbox ID or metadata marks
// an ephemeral CubeTemplateCenter build VM (e.g. "tpl-<id>_0") that bypasses
// customer lifecycle hooks and must never appear as an active customer sandbox.
func IsInternalTemplateBuildSandbox(sandboxID string, metadata map[string]string) bool {
	if strings.HasPrefix(sandboxID, "tpl-") {
		if idx := strings.LastIndex(sandboxID, "_"); idx > len("tpl-") && idx < len(sandboxID)-1 {
			allDigits := true
			for _, r := range sandboxID[idx+1:] {
				if r < '0' || r > '9' {
					allDigits = false
					break
				}
			}
			if allDigits {
				return true
			}
		}
	}
	if metadata != nil {
		if strings.EqualFold(strings.TrimSpace(metadata["cube.template.build"]), "true") ||
			strings.EqualFold(strings.TrimSpace(metadata["corevelos.internal"]), "true") {
			return true
		}
	}
	return false
}

// ExtractAttribution deterministically resolves tenant/project identity from
// sandbox user metadata. Operator-owned system/canary probes are attributed to
// `system:<kind>` (Unattributed=false) so health probes never flood unattributed
// anomaly queues, while genuinely missing tenant identity is quarantined as
// Unattributed=true (subject="unattributed") so usage is never silently dropped.
func ExtractAttribution(metadata map[string]string) Attribution {
	get := func(keys ...string) string {
		for _, k := range keys {
			if v := strings.TrimSpace(metadata[k]); v != "" {
				return v
			}
		}
		return ""
	}

	owner := get("corevelos.subject", "corevelos.owner", "subject", "owner")
	tenant := get("corevelos.subject", "corevelos.tenant_id", "corevelos.org_id", "tenant_id", "org_id", "corevelos.owner", "owner")
	project := get("corevelos.project", "corevelos.project_id", "project_id", "workspace_id")

	subject := owner
	if subject == "" {
		subject = tenant
	}
	if subject == "" {
		if sysKind := get("corevelos.system"); sysKind != "" {
			sysSubject := "system:" + strings.ToLower(sysKind)
			return Attribution{
				Subject:      sysSubject,
				TenantID:     sysSubject,
				ProjectID:    project,
				Unattributed: false,
			}
		}
		if strings.EqualFold(get("corevelos.canary"), "true") {
			return Attribution{
				Subject:      "system:canary",
				TenantID:     "system:canary",
				ProjectID:    project,
				Unattributed: false,
			}
		}
		if get("corevelos.probe") != "" {
			// Operator verification scripts tag their VMs with corevelos.probe.
			return Attribution{
				Subject:      "system:probe",
				TenantID:     "system:probe",
				ProjectID:    project,
				Unattributed: false,
			}
		}
		return Attribution{
			Subject:      UnattributedSubject,
			TenantID:     "",
			ProjectID:    project,
			Unattributed: true,
		}
	}
	if tenant == "" {
		tenant = subject
	}
	return Attribution{
		Subject:      subject,
		TenantID:     tenant,
		ProjectID:    project,
		Unattributed: false,
	}
}

// BuildLifecycleEventID creates a deterministic idempotency key for a lifecycle transition.
func BuildLifecycleEventID(sandboxID, transition string, occurredAt time.Time) string {
	return compactID(fmt.Sprintf("lc:%s:%s:%d", sandboxID, transition, occurredAt.UTC().UnixMilli()))
}

// BuildUsageEventID creates a deterministic idempotency key for a metered usage window.
func BuildUsageEventID(dimension, resourceID string, windowStart, windowEnd time.Time) string {
	return compactID(fmt.Sprintf("usage:%s:%s:%d:%d", dimension, resourceID, windowStart.UTC().UnixMilli(), windowEnd.UTC().UnixMilli()))
}

// BuildEnforcementEventID creates a deterministic idempotency key for an enforcement action.
func BuildEnforcementEventID(scopeType, scopeID, action string, occurredAt time.Time) string {
	return compactID(fmt.Sprintf("enf:%s:%s:%s:%d", scopeType, scopeID, action, occurredAt.UTC().UnixMilli()))
}

func compactID(raw string) string {
	if len(raw) <= 180 {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	return raw[:110] + ":" + hex.EncodeToString(sum[:16])
}

// NormalizeFormat normalizes and validates an OSS metering export format.
func NormalizeFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", FormatCloudEvents:
		return FormatCloudEvents, nil
	case FormatOpenMeter:
		return FormatOpenMeter, nil
	case FormatLago:
		return FormatLago, nil
	case FormatFlexprice:
		return FormatFlexprice, nil
	default:
		return "", fmt.Errorf("unsupported format %q (expected cloudevents, openmeter, lago, or flexprice)", raw)
	}
}

// MetricCodeForEventType maps a CloudEvents type to a short billable metric
// code suitable for Lago / Flexprice.
func MetricCodeForEventType(eventType string) string {
	switch eventType {
	case TypeSandboxCreated:
		return "sandbox_created"
	case TypeSandboxPaused:
		return "sandbox_paused"
	case TypeSandboxResumed:
		return "sandbox_resumed"
	case TypeSandboxTerminated:
		return "sandbox_terminated"
	case TypeSandboxCheckpointed:
		return "sandbox_checkpointed"
	case TypeSandboxUpdated:
		return "sandbox_updated"
	case TypeUsageCompute:
		return "sandbox_compute_usage"
	case TypeUsageStorage:
		return "sandbox_storage_usage"
	case TypeUsageNetwork:
		return "sandbox_network_usage"
	case TypeEnforcementApplied:
		return "sandbox_enforcement"
	default:
		s := strings.TrimPrefix(eventType, "io.cubesandbox.")
		s = strings.ReplaceAll(s, ".", "_")
		return s
	}
}

// ProjectEvent converts a persisted MeteringEventRow into the requested OSS format.
func ProjectEvent(row MeteringEventRow, format string) (any, error) {
	var ce CloudEvent
	if err := json.Unmarshal([]byte(row.PayloadJSON), &ce); err != nil {
		return nil, fmt.Errorf("decode event seq=%d: %w", row.Seq, err)
	}
	ce.CubeSeq = row.Seq
	if ce.SpecVersion == "" {
		ce.SpecVersion = CloudEventsSpecVersion
	}
	if ce.Data == nil {
		ce.Data = map[string]any{}
	}

	switch format {
	case "", FormatCloudEvents, FormatOpenMeter:
		return ce, nil
	case FormatLago:
		props := cloneAnyMap(ce.Data)
		props["event_type"] = ce.Type
		props["seq"] = row.Seq
		if ce.CubeSandboxID != "" {
			props["sandbox_id"] = ce.CubeSandboxID
		}
		if ce.CubeTenantID != "" {
			props["tenant_id"] = ce.CubeTenantID
		}
		if ce.CubeProjectID != "" {
			props["project_id"] = ce.CubeProjectID
		}
		return LagoEvent{
			TransactionID:          ce.ID,
			ExternalSubscriptionID: ce.Subject,
			Code:                   MetricCodeForEventType(ce.Type),
			Timestamp:              ce.Time.UTC().Unix(),
			Properties:             props,
		}, nil
	case FormatFlexprice:
		props := cloneAnyMap(ce.Data)
		props["event_type"] = ce.Type
		props["seq"] = row.Seq
		if ce.CubeSandboxID != "" {
			props["sandbox_id"] = ce.CubeSandboxID
		}
		if ce.CubeTenantID != "" {
			props["tenant_id"] = ce.CubeTenantID
		}
		if ce.CubeProjectID != "" {
			props["project_id"] = ce.CubeProjectID
		}
		return FlexpriceEvent{
			EventID:            ce.ID,
			ExternalCustomerID: ce.Subject,
			EventName:          MetricCodeForEventType(ce.Type),
			Timestamp:          ce.Time.UTC().Format(time.RFC3339Nano),
			Source:             ce.Source,
			Properties:         props,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported format %q", format)
	}
}

func cloneAnyMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+4)
	for k, v := range in {
		out[k] = v
	}
	return out
}
