// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import "time"

const (
	StateRunning    = "running"
	StatePausing    = "pausing"
	StatePaused     = "paused"
	StateResuming   = "resuming"
	StateTerminated = "terminated"

	ScopeSandbox = "sandbox"
	ScopeTenant  = "tenant"
	ScopeProject = "project"

	FormatCloudEvents = "cloudevents"
	FormatOpenMeter   = "openmeter"
	FormatLago        = "lago"
	FormatFlexprice   = "flexprice"

	BasisMeasured = "measured"
	BasisDeclared = "declared"

	StorageStatusMeasured = "measured"
	StorageStatusPartial  = "partial"
	StorageStatusBlind    = "blind"

	NetworkStatusAvailable   = "available"
	NetworkStatusUnavailable = "unavailable"

	DefaultSource = "urn:cubesandbox:master"
)

// MeteringEventRow maps to t_cube_metering_event.
type MeteringEventRow struct {
	Seq          int64     `gorm:"column:seq;primaryKey;autoIncrement" json:"seq"`
	EventID      string    `gorm:"column:event_id;size:191;uniqueIndex:uk_metering_event_id;not null" json:"event_id"`
	EventType    string    `gorm:"column:event_type;size:128;not null" json:"event_type"`
	Source       string    `gorm:"column:source;size:191;not null" json:"source"`
	Subject      string    `gorm:"column:subject;size:191;not null;default:''" json:"subject"`
	TenantID     string    `gorm:"column:tenant_id;size:191;not null;default:''" json:"tenant_id"`
	ProjectID    string    `gorm:"column:project_id;size:191;not null;default:''" json:"project_id"`
	SandboxID    string    `gorm:"column:sandbox_id;size:128;not null;default:''" json:"sandbox_id"`
	ResourceType string    `gorm:"column:resource_type;size:64;not null;default:''" json:"resource_type"`
	ResourceID   string    `gorm:"column:resource_id;size:191;not null;default:''" json:"resource_id"`
	OccurredAt   time.Time `gorm:"column:occurred_at;not null" json:"occurred_at"`
	PayloadJSON  string    `gorm:"column:payload_json;type:text;not null" json:"payload_json"`
	CreatedAt    time.Time `gorm:"column:created_at;not null" json:"created_at"`
}

func (MeteringEventRow) TableName() string { return "t_cube_metering_event" }

// SandboxStateRow maps to t_cube_metering_sandbox_state.
type SandboxStateRow struct {
	SandboxID              string     `gorm:"column:sandbox_id;size:128;primaryKey" json:"sandbox_id"`
	Subject                string     `gorm:"column:subject;size:191;not null;default:''" json:"subject"`
	TenantID               string     `gorm:"column:tenant_id;size:191;not null;default:''" json:"tenant_id"`
	ProjectID              string     `gorm:"column:project_id;size:191;not null;default:''" json:"project_id"`
	Unattributed           bool       `gorm:"column:unattributed;not null;default:false" json:"unattributed"`
	TemplateID             string     `gorm:"column:template_id;size:128;not null;default:''" json:"template_id"`
	InstanceType           string     `gorm:"column:instance_type;size:64;not null;default:''" json:"instance_type"`
	NodeID                 string     `gorm:"column:node_id;size:128;not null;default:''" json:"node_id"`
	NodeIP                 string     `gorm:"column:node_ip;size:64;not null;default:''" json:"node_ip"`
	State                  string     `gorm:"column:state;size:32;not null;default:'running'" json:"state"`
	CPUMilli               int        `gorm:"column:cpu_milli;not null;default:0" json:"cpu_milli"`
	MemoryMB               int        `gorm:"column:memory_mb;not null;default:0" json:"memory_mb"`
	DiskSizeMB             int        `gorm:"column:disk_size_mb;not null;default:0" json:"disk_size_mb"`
	CreatedAt              time.Time  `gorm:"column:created_at;not null" json:"created_at"`
	StartedAt              time.Time  `gorm:"column:started_at;not null" json:"started_at"`
	PausedAt               *time.Time `gorm:"column:paused_at" json:"paused_at,omitempty"`
	ResumedAt              *time.Time `gorm:"column:resumed_at" json:"resumed_at,omitempty"`
	TerminatedAt           *time.Time `gorm:"column:terminated_at" json:"terminated_at,omitempty"`
	LastTransitionAt       time.Time  `gorm:"column:last_transition_at;not null" json:"last_transition_at"`
	TerminationReason      string     `gorm:"column:termination_reason;size:128;not null;default:''" json:"termination_reason,omitempty"`
	HardMaxLifetimeSeconds int        `gorm:"column:hard_max_lifetime_seconds;not null;default:0" json:"hard_max_lifetime_seconds,omitempty"`
	HardDeadlineAt         *time.Time `gorm:"column:hard_deadline_at" json:"hard_deadline_at,omitempty"`
	PauseLocked               bool       `gorm:"column:pause_locked;not null;default:false" json:"pause_locked"`
	PauseLockReason           string     `gorm:"column:pause_lock_reason;size:255;not null;default:''" json:"pause_lock_reason,omitempty"`
	PauseLockedAt             *time.Time `gorm:"column:pause_locked_at" json:"pause_locked_at,omitempty"`
	LastComputeSampledAt      *time.Time `gorm:"column:last_compute_sampled_at" json:"-"`
	LastHostCPUUsageNS        uint64     `gorm:"column:last_host_cpu_usage_ns;not null;default:0" json:"-"`
	HasHostCPUCursor          bool       `gorm:"column:has_host_cpu_cursor;not null;default:false" json:"-"`
	LastGuestCPUUsageNS       uint64     `gorm:"column:last_guest_cpu_usage_ns;not null;default:0" json:"-"`
	LastGuestEpochGen         uint64     `gorm:"column:last_guest_epoch_gen;not null;default:0" json:"-"`
	LastGuestEpochStartedAt   *time.Time `gorm:"column:last_guest_epoch_started_at" json:"-"`
	HasGuestCPUCursor         bool       `gorm:"column:has_guest_cpu_cursor;not null;default:false" json:"-"`
	LastStorageSampledAt      *time.Time `gorm:"column:last_storage_sampled_at" json:"-"`
	LastNetworkSampledAt      *time.Time `gorm:"column:last_network_sampled_at" json:"-"`
	LastNetworkIngressBytes   uint64     `gorm:"column:last_network_ingress_bytes;not null;default:0" json:"-"`
	LastNetworkEgressBytes    uint64     `gorm:"column:last_network_egress_bytes;not null;default:0" json:"-"`
	HasNetworkCursor          bool       `gorm:"column:has_network_cursor;not null;default:false" json:"-"`
	MetadataJSON              string     `gorm:"column:metadata_json;type:text;not null" json:"-"`
	UpdatedAt                 time.Time  `gorm:"column:updated_at;not null" json:"updated_at"`
}

func (SandboxStateRow) TableName() string { return "t_cube_metering_sandbox_state" }

// EnforcementPolicyRow maps to t_cube_metering_enforcement_policy.
type EnforcementPolicyRow struct {
	PolicyKey              string     `gorm:"column:policy_key;size:255;primaryKey" json:"policy_key"`
	ScopeType              string     `gorm:"column:scope_type;size:32;not null" json:"scope_type"`
	ScopeID                string     `gorm:"column:scope_id;size:191;not null" json:"scope_id"`
	FreezeNewCreates       bool       `gorm:"column:freeze_new_creates;not null;default:false" json:"freeze_new_creates"`
	FreezeResumes          bool       `gorm:"column:freeze_resumes;not null;default:false" json:"freeze_resumes"`
	HardMaxLifetimeSeconds int        `gorm:"column:hard_max_lifetime_seconds;not null;default:0" json:"hard_max_lifetime_seconds"`
	Reason                 string     `gorm:"column:reason;size:255;not null;default:''" json:"reason,omitempty"`
	ExpiresAt              *time.Time `gorm:"column:expires_at" json:"expires_at,omitempty"`
	CreatedAt              time.Time  `gorm:"column:created_at;not null" json:"created_at"`
	UpdatedAt              time.Time  `gorm:"column:updated_at;not null" json:"updated_at"`
}

func (EnforcementPolicyRow) TableName() string { return "t_cube_metering_enforcement_policy" }

// WebhookSubscriptionRow maps to t_cube_metering_webhook_subscription.
type WebhookSubscriptionRow struct {
	ID              string     `gorm:"column:id;size:128;primaryKey" json:"id"`
	Name            string     `gorm:"column:name;size:191;not null;default:''" json:"name"`
	URL             string     `gorm:"column:url;size:2048;not null" json:"url"`
	Format          string     `gorm:"column:format;size:32;not null;default:'cloudevents'" json:"format"`
	Secret          string     `gorm:"column:secret;size:255;not null;default:''" json:"-"`
	EventTypesJSON  string     `gorm:"column:event_types_json;type:text;not null" json:"-"`
	HeadersJSON     string     `gorm:"column:headers_json;type:text;not null" json:"-"`
	Enabled         bool       `gorm:"column:enabled;not null;default:true" json:"enabled"`
	LastAckedSeq    int64      `gorm:"column:last_acked_seq;not null;default:0" json:"last_acked_seq"`
	LastError       string     `gorm:"column:last_error;size:512;not null;default:''" json:"last_error,omitempty"`
	LastDeliveredAt *time.Time `gorm:"column:last_delivered_at" json:"last_delivered_at,omitempty"`
	CreatedAt       time.Time  `gorm:"column:created_at;not null" json:"created_at"`
	UpdatedAt       time.Time  `gorm:"column:updated_at;not null" json:"updated_at"`
}

func (WebhookSubscriptionRow) TableName() string { return "t_cube_metering_webhook_subscription" }

// --- Node telemetry wire types (matches Cubelet /v1/metering/node) ---

type NodeMeteringSnapshot struct {
	SchemaVersion string                  `json:"schema_version"`
	NodeID        string                  `json:"node_id"`
	CollectedAt   time.Time               `json:"collected_at"`
	// InventoryAvailable is reported by Cubelet when Compute was enumerated from
	// its authoritative CubeBox store. Older Cubelets omit it (false), which
	// disables absent-sandbox reaping for that node (fail-safe).
	InventoryAvailable bool                    `json:"inventory_available"`
	Compute            []SandboxComputeMetrics `json:"compute"`
	Storage       NodeStorageMetrics      `json:"storage"`
	Network       NodeNetworkMetrics      `json:"network"`
}

type SandboxComputeMetrics struct {
	SandboxID     string                       `json:"sandbox_id"`
	State         string                       `json:"state"`
	Labels        map[string]string            `json:"labels,omitempty"`
	HostSandbox   *HostSandboxComputeMetrics   `json:"host_sandbox,omitempty"`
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
	Mode           string `json:"mode"`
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

// --- Query & Response DTOs ---

type EventQuery struct {
	AfterSeq  int64
	Limit     int
	Subject   string
	TenantID  string
	ProjectID string
	SandboxID string
	EventType string
	Since     *time.Time
	Until     *time.Time
	Format    string
}

type EventStreamResponse struct {
	Format     string `json:"format"`
	Events     []any  `json:"events"`
	NextCursor int64  `json:"next_cursor"`
	LatestSeq  int64  `json:"latest_seq"`
	HasMore    bool   `json:"has_more"`
}

type FleetQuery struct {
	AfterSandboxID    string
	Limit             int
	TenantID          string
	ProjectID         string
	Subject           string
	State             string
	IncludeTerminated bool
}

type FleetSummary struct {
	Total           int64 `json:"total"`
	Active          int64 `json:"active"`
	Running         int64 `json:"running"`
	Pausing         int64 `json:"pausing"`
	Paused          int64 `json:"paused"`
	Resuming        int64 `json:"resuming"`
	PauseLocked     int64 `json:"pause_locked"`
	Terminated      int64 `json:"terminated"`
	Unattributed    int64 `json:"unattributed"`
	AllocatedCPUMil int64 `json:"allocated_cpu_milli"`
	AllocatedMemMB  int64 `json:"allocated_memory_mb"`
}

type SandboxStorageView struct {
	Basis                   string   `json:"basis"`
	AllocatedBytes          uint64   `json:"allocated_bytes"`
	MeasuredRootfsBytes     uint64   `json:"measured_rootfs_bytes"`
	MeasuredExclusiveBytes  uint64   `json:"measured_exclusive_bytes"`
	MeasuredSharedBytes     uint64   `json:"measured_shared_bytes"`
	MeasuredMemoryImageBytes uint64  `json:"measured_memory_image_bytes,omitempty"`
	ActivePauseImageBytes   uint64   `json:"active_pause_image_bytes,omitempty"`
	PauseImageSnapshotID    string   `json:"pause_image_snapshot_id,omitempty"`
	TotalBillableBytes      uint64   `json:"total_billable_bytes"`
	Generations             []string `json:"generations,omitempty"`
}

type SandboxMeteringView struct {
	SandboxID              string                 `json:"sandbox_id"`
	Subject                string                 `json:"subject"`
	TenantID               string                 `json:"tenant_id,omitempty"`
	ProjectID              string                 `json:"project_id,omitempty"`
	Unattributed           bool                   `json:"unattributed,omitempty"`
	TemplateID             string                 `json:"template_id,omitempty"`
	InstanceType           string                 `json:"instance_type,omitempty"`
	NodeID                 string                 `json:"node_id,omitempty"`
	NodeIP                 string                 `json:"node_ip,omitempty"`
	State                  string                 `json:"state"`
	AllocatedCPUMilli      int                    `json:"allocated_cpu_milli"`
	AllocatedMemoryMB      int                    `json:"allocated_memory_mb"`
	DeclaredDiskSizeMB     int                    `json:"declared_disk_size_mb"`
	CreatedAt              time.Time              `json:"created_at"`
	StartedAt              time.Time              `json:"started_at"`
	PausedAt               *time.Time             `json:"paused_at,omitempty"`
	ResumedAt              *time.Time             `json:"resumed_at,omitempty"`
	TerminatedAt           *time.Time             `json:"terminated_at,omitempty"`
	LastTransitionAt       time.Time              `json:"last_transition_at"`
	TerminationReason      string                 `json:"termination_reason,omitempty"`
	HardMaxLifetimeSeconds int                    `json:"hard_max_lifetime_seconds,omitempty"`
	HardDeadlineAt         *time.Time             `json:"hard_deadline_at,omitempty"`
	PauseLocked            bool                   `json:"pause_locked"`
	PauseLockReason        string                 `json:"pause_lock_reason,omitempty"`
	PauseLockedAt          *time.Time             `json:"pause_locked_at,omitempty"`
	Metadata               map[string]string      `json:"metadata,omitempty"`
	Compute                *SandboxComputeMetrics `json:"compute,omitempty"`
	Storage                *SandboxStorageView    `json:"storage,omitempty"`
	Network                *SandboxNetworkUsage   `json:"network,omitempty"`
}

type FleetResponse struct {
	Summary    FleetSummary          `json:"summary"`
	Sandboxes  []SandboxMeteringView `json:"sandboxes"`
	NextCursor string                `json:"next_cursor,omitempty"`
	HasMore    bool                  `json:"has_more"`
	BlindNodes []string              `json:"blind_nodes,omitempty"`
}

type StorageBreakdownResponse struct {
	CollectedAt     time.Time                       `json:"collected_at"`
	Status          string                          `json:"status"`
	BlindNodes      []string                        `json:"blind_nodes,omitempty"`
	EphemeralRootfs map[string]SandboxStorageView   `json:"ephemeral_rootfs"`
	PauseImages     map[string]PauseImageUsage      `json:"pause_images"`
	Snapshots       map[string]SnapshotStorageUsage `json:"snapshots"`
	Volumes         map[string]VolumeStorageUsage   `json:"volumes"`
	Templates       map[string]TemplateStorageUsage `json:"templates"`
}

type UsageSummaryResponse struct {
	CollectedAt              time.Time `json:"collected_at"`
	TenantID                 string    `json:"tenant_id,omitempty"`
	ProjectID                string    `json:"project_id,omitempty"`
	Subject                  string    `json:"subject,omitempty"`
	Fleet                    FleetSummary `json:"fleet"`
	HostCPUUsageTotalNS      uint64    `json:"host_cpu_usage_total_ns"`
	GuestCPUUsageTotalNS     uint64    `json:"guest_cpu_usage_total_ns"`
	HostMemoryCurrentBytes   uint64    `json:"host_memory_current_bytes"`
	GuestMemoryCurrentBytes  uint64    `json:"guest_memory_current_bytes"`
	GuestMemoryPeakBytes     uint64    `json:"guest_memory_peak_bytes"`
	EphemeralStorageBytes    uint64    `json:"ephemeral_storage_bytes"`
	EphemeralExclusiveBytes  uint64    `json:"ephemeral_exclusive_bytes"`
	ActivePauseImageBytes    uint64    `json:"active_pause_image_bytes"`
	NetworkIngressBytes      uint64    `json:"network_ingress_bytes"`
	NetworkEgressBytes       uint64    `json:"network_egress_bytes"`
	BlindNodes               []string  `json:"blind_nodes,omitempty"`
}

// --- Enforcement & Webhook API Requests ---

type EnforcementUpdateRequest struct {
	HardMaxLifetimeSeconds *int       `json:"hard_max_lifetime_seconds,omitempty"`
	HardDeadlineAt         *time.Time `json:"hard_deadline_at,omitempty"`
	PauseLocked            *bool      `json:"pause_locked,omitempty"`
	PauseLockReason        string     `json:"pause_lock_reason,omitempty"`
}

type PauseLockRequest struct {
	Reason string `json:"reason,omitempty"`
}

type TenantStopRequest struct {
	Action           string `json:"action,omitempty"` // "kill" (default) | "pause_lock"
	ProjectID        string `json:"project_id,omitempty"`
	Reason           string `json:"reason,omitempty"`
	FreezeNewCreates bool   `json:"freeze_new_creates,omitempty"`
	FreezeResumes    bool   `json:"freeze_resumes,omitempty"`
}

type TenantStopItemResult struct {
	SandboxID string `json:"sandbox_id"`
	Action    string `json:"action"`
	Status    string `json:"status"` // "applied" | "already_applied" | "failed"
	Error     string `json:"error,omitempty"`
}

type TenantStopResponse struct {
	TenantID         string                 `json:"tenant_id"`
	ProjectID        string                 `json:"project_id,omitempty"`
	Action           string                 `json:"action"`
	FreezeNewCreates bool                   `json:"freeze_new_creates"`
	FreezeResumes    bool                   `json:"freeze_resumes"`
	Matched          int                    `json:"matched"`
	Succeeded        int                    `json:"succeeded"`
	Failed           int                    `json:"failed"`
	Results          []TenantStopItemResult `json:"results"`
}

type PolicyUpsertRequest struct {
	FreezeNewCreates       bool       `json:"freeze_new_creates"`
	FreezeResumes          bool       `json:"freeze_resumes"`
	HardMaxLifetimeSeconds int        `json:"hard_max_lifetime_seconds"`
	Reason                 string     `json:"reason,omitempty"`
	ExpiresAt              *time.Time `json:"expires_at,omitempty"`
}

type WebhookSubscriptionRequest struct {
	ID         string            `json:"id,omitempty"`
	Name       string            `json:"name,omitempty"`
	URL        string            `json:"url"`
	Format     string            `json:"format,omitempty"` // cloudevents | openmeter | lago | flexprice
	Secret     string            `json:"secret,omitempty"`
	EventTypes []string          `json:"event_types,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Enabled    *bool             `json:"enabled,omitempty"`
	StartSeq   *int64            `json:"start_seq,omitempty"`
}

type WebhookSubscriptionView struct {
	ID              string            `json:"id"`
	Name            string            `json:"name"`
	URL             string            `json:"url"`
	Format          string            `json:"format"`
	HasSecret       bool              `json:"has_secret"`
	EventTypes      []string          `json:"event_types,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	Enabled         bool              `json:"enabled"`
	LastAckedSeq    int64             `json:"last_acked_seq"`
	LastError       string            `json:"last_error,omitempty"`
	LastDeliveredAt *time.Time        `json:"last_delivered_at,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
}
