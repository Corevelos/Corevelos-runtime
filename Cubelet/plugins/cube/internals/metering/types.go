// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import "time"

const (
	SchemaVersionV1 = "v1"

	StorageStatusMeasured = "measured"
	StorageStatusPartial  = "partial"
	StorageStatusBlind    = "blind"

	BasisMeasured = "measured"
	BasisDeclared = "declared"

	ExclusiveMethodFIEMAP   = "fiemap"
	ExclusiveMethodStBlocks = "st_blocks"

	NetworkStatusAvailable   = "available"
	NetworkStatusUnavailable = "unavailable"
)

// NodeMeteringSnapshot is the point-in-time multi-tenant telemetry payload
// returned by Cubelet's GET /v1/metering/node endpoint.
type NodeMeteringSnapshot struct {
	SchemaVersion string                  `json:"schema_version"`
	NodeID        string                  `json:"node_id"`
	CollectedAt   time.Time               `json:"collected_at"`
	// InventoryAvailable is true only when Compute was enumerated from the
	// node's authoritative CubeBox store, so an absent sandbox is real evidence
	// of termination rather than a telemetry gap.
	InventoryAvailable bool                    `json:"inventory_available"`
	Compute            []SandboxComputeMetrics `json:"compute"`
	Storage       NodeStorageMetrics      `json:"storage"`
	Network       NodeNetworkMetrics      `json:"network"`
}

// SandboxComputeMetrics carries allocated metadata and separate host_sandbox vs
// guest_workload telemetry domains. The two domains are intentionally separate
// and must never be summed into a single total.
type SandboxComputeMetrics struct {
	SandboxID     string                      `json:"sandbox_id"`
	State         string                      `json:"state"`
	Labels        map[string]string           `json:"labels,omitempty"`
	HostSandbox   *HostSandboxComputeMetrics  `json:"host_sandbox,omitempty"`
	GuestWorkload *GuestWorkloadComputeMetrics `json:"guest_workload,omitempty"`
}

type HostSandboxComputeMetrics struct {
	Availability             string    `json:"availability"`
	CollectedAt              time.Time `json:"collected_at"`
	CPUUsageTotalNS          uint64    `json:"cpu_usage_total_ns"`
	CPUUserTotalNS           uint64    `json:"cpu_user_total_ns"`
	CPUSystemTotalNS         uint64    `json:"cpu_system_total_ns"`
	CPUThrottledTotalNS      uint64    `json:"cpu_throttled_total_ns"`
	CPUPeriodsTotal          uint64    `json:"cpu_periods_total"`
	CPUThrottledPeriodsTotal uint64    `json:"cpu_throttled_periods_total"`
	CPULimitMillicores       *int64    `json:"cpu_limit_millicores,omitempty"`
	MemoryCurrentBytes       uint64    `json:"memory_current_bytes"`
	MemoryLimitBytes         uint64    `json:"memory_limit_bytes,omitempty"`
	MemoryLimitUnlimited     bool      `json:"memory_limit_unlimited,omitempty"`
	MemoryFailuresTotal      uint64    `json:"memory_failures_total"`
}

type GuestWorkloadComputeMetrics struct {
	ContainerID              string     `json:"container_id"`
	Availability             string     `json:"availability"`
	CumulativeAvailable      bool       `json:"cumulative_available"`
	CollectedAt              time.Time  `json:"collected_at"`
	EpochGeneration          uint64     `json:"epoch_generation"`
	EpochStartedAt           *time.Time `json:"epoch_started_at,omitempty"`
	CPUUsageTotalNS          uint64     `json:"cpu_usage_total_ns"`
	CPUUserTotalNS           uint64     `json:"cpu_user_total_ns"`
	CPUSystemTotalNS         uint64     `json:"cpu_system_total_ns"`
	CPUThrottledTotalNS      uint64     `json:"cpu_throttled_total_ns"`
	CPUPeriodsTotal          uint64     `json:"cpu_periods_total"`
	CPUThrottledPeriodsTotal uint64     `json:"cpu_throttled_periods_total"`
	CPULimitMillicores       *int64     `json:"cpu_limit_millicores,omitempty"`
	MemoryCurrentBytes       uint64     `json:"memory_current_bytes"`
	MemoryPeakBytes          uint64     `json:"memory_peak_bytes,omitempty"`
	MemoryLimitBytes         uint64     `json:"memory_limit_bytes,omitempty"`
	MemoryLimitUnlimited     bool       `json:"memory_limit_unlimited,omitempty"`
	MemoryFailuresTotal      uint64     `json:"memory_failures_total"`
}

// NodeStorageMetrics separates every physical storage dimension cleanly so
// shared template blocks and leftover pause images are never double-counted.
type NodeStorageMetrics struct {
	Status          string                          `json:"status"`
	Error           string                          `json:"error,omitempty"`
	Backend         string                          `json:"backend"`
	ExclusiveMethod string                          `json:"exclusive_method,omitempty"`
	Sandboxes       map[string]SandboxStorageUsage  `json:"sandboxes,omitempty"`
	PauseImages     map[string]PauseImageUsage      `json:"pause_images,omitempty"`
	Snapshots       map[string]SnapshotStorageUsage `json:"snapshots,omitempty"`
	Volumes         map[string]VolumeStorageUsage   `json:"volumes,omitempty"`
	Templates       map[string]TemplateStorageUsage `json:"templates,omitempty"`
}

// SandboxStorageUsage measures a sandbox's own ephemeral rootfs/writable layer
// and optional private memory file. Pause images are NOT folded here.
type SandboxStorageUsage struct {
	SandboxID               string   `json:"sandbox_id"`
	EphemeralRootfsBytes    uint64   `json:"ephemeral_rootfs_bytes"`
	EphemeralExclusiveBytes uint64   `json:"ephemeral_exclusive_bytes"`
	EphemeralSharedBytes    uint64   `json:"ephemeral_shared_bytes"`
	MemoryImageBytes        uint64   `json:"memory_image_bytes,omitempty"`
	DeclaredBytes           uint64   `json:"declared_bytes,omitempty"`
	Generations             []string `json:"generations,omitempty"`
	Basis                   string   `json:"basis"`
}

// PauseImageUsage represents a sandbox's RAM-on-disk + rootfs pause snapshot.
// Kept separate from SandboxStorageUsage because Cube may retain pause files
// after resume until kill; the control plane attributes them ONLY while paused.
type PauseImageUsage struct {
	SandboxID      string `json:"sandbox_id"`
	SnapshotID     string `json:"snapshot_id"`
	RootfsBytes    uint64 `json:"rootfs_bytes"`
	MemoryBytes    uint64 `json:"memory_bytes"`
	TotalBytes     uint64 `json:"total_bytes"`
	ExclusiveBytes uint64 `json:"exclusive_bytes"`
	Basis          string `json:"basis"`
}

type SnapshotStorageUsage struct {
	SnapshotID     string `json:"snapshot_id"`
	Mode           string `json:"mode"` // "full" | "fs-only" | "unknown"
	RootfsBytes    uint64 `json:"rootfs_bytes"`
	MemoryBytes    uint64 `json:"memory_bytes"`
	TotalBytes     uint64 `json:"total_bytes"`
	ExclusiveBytes uint64 `json:"exclusive_bytes"`
	Basis          string `json:"basis"`
}

type VolumeStorageUsage struct {
	VolumeID      string `json:"volume_id"`
	MeasuredBytes uint64 `json:"measured_bytes"`
	MountCount    int    `json:"mount_count"`
	Basis         string `json:"basis"`
}

type TemplateStorageUsage struct {
	TemplateID        string `json:"template_id"`
	RootfsBytes       uint64 `json:"rootfs_bytes"`
	MemoryBytes       uint64 `json:"memory_bytes"`
	Ext4ArtifactBytes uint64 `json:"ext4_artifact_bytes,omitempty"`
	TotalBytes        uint64 `json:"total_bytes"`
	Basis             string `json:"basis"`
}

type NodeNetworkMetrics struct {
	Status    string                `json:"status"`
	Error     string                `json:"error,omitempty"`
	Sandboxes []SandboxNetworkUsage `json:"sandboxes,omitempty"`
}

type SandboxNetworkUsage struct {
	SandboxID          string `json:"sandbox_id,omitempty"`
	SandboxIP          string `json:"sandbox_ip"`
	Unattributed       bool   `json:"unattributed,omitempty"`
	IngressBytes       uint64 `json:"ingress_bytes"`
	EgressBytes        uint64 `json:"egress_bytes"`
	IngressPackets     uint64 `json:"ingress_packets"`
	EgressPackets      uint64 `json:"egress_packets"`
	IngressDropBytes   uint64 `json:"ingress_drop_bytes"`
	EgressDropBytes    uint64 `json:"egress_drop_bytes"`
	IngressDropPackets uint64 `json:"ingress_drop_packets"`
	EgressDropPackets  uint64 `json:"egress_drop_packets"`
	SNATAllocFailures  uint64 `json:"snat_alloc_failures,omitempty"`
}
