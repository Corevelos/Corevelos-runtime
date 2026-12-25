// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// EnforcementBlockedError is returned when an operation (create or resume) is
// rejected by an active runtime enforcement policy or pause-lock.
type EnforcementBlockedError struct {
	Code    string // "sandbox_pause_locked" | "tenant_frozen" | "hard_max_lifetime_exceeded"
	Reason  string
	Scope   string
	ScopeID string
}

func (e *EnforcementBlockedError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Reason)
	}
	return e.Code
}

// SandboxOperator abstracts CubeMaster sandbox pause/kill/node-list actions so
// metering & enforcement stay completely decoupled from upstream sandbox cycles.
type SandboxOperator interface {
	PauseSandbox(ctx context.Context, sandboxID, instanceType string) error
	KillSandbox(ctx context.Context, sandboxID, instanceType, reason string) error
	ListNodes(ctx context.Context) ([]NodeTarget, error)
}

// NodeTarget represents a compute node whose Cubelet serves /v1/metering/node.
type NodeTarget struct {
	NodeID   string
	NodeIP   string
	HTTPPort int
}

// LifecycleMetaSync synchronizes pause-lock status into the shared Redis
// lifecycle metadata; the metering DB pause_locked state is authoritative for resume checks.
type LifecycleMetaSync interface {
	SetPauseLocked(ctx context.Context, sandboxID string, locked bool) error
}

// CreateRecord captures authoritative metadata at sandbox creation time.
type CreateRecord struct {
	SandboxID              string
	TemplateID             string
	InstanceType           string
	NodeID                 string
	NodeIP                 string
	CPUMilli               int
	MemoryMB               int
	DiskSizeMB             int
	Metadata               map[string]string
	HardMaxLifetimeSeconds int
	OccurredAt             time.Time
}

// ServiceOptions configures a metering Service.
type ServiceOptions struct {
	Source              string
	CollectionInterval  time.Duration
	EnforcementInterval time.Duration
	WebhookPushInterval time.Duration
	NodeMeteringPort    int
	NodeMeteringToken   string
	NodeFetchTimeout    time.Duration
	Store               *Store
	Operator            SandboxOperator
	MetaSync            LifecycleMetaSync
	NodeFetcher         NodeTelemetryFetcher
	Now                 func() time.Time
}

// Service owns real-time metering, durable CloudEvents, fleet truth, and
// runtime enforcement primitives.
type Service struct {
	opts  ServiceOptions
	store *Store
	now   func() time.Time

	mu               sync.RWMutex
	nodeSnaps        map[string]cachedNodeSnapshot // nodeID -> latest snapshot
	blindNodes       map[string]string             // nodeID -> error
	computePrev      map[string]computeDeltaCursor // sandboxID -> last cumulative counters
	networkPrev      map[string]networkDeltaCursor // sandboxID -> last cumulative net bytes
	absentSweepCount map[string]int                // sandboxID -> consecutive clean full-cluster sweeps absent
	webhookPush      *WebhookPusher
}

type cachedNodeSnapshot struct {
	NodeID   string
	NodeIP   string
	Snapshot NodeMeteringSnapshot
	Fetched  time.Time
}

type computeDeltaCursor struct {
	HostCPUUsageNS      uint64
	HasHost             bool
	GuestEpochGen       uint64
	GuestEpochStartedAt time.Time
	GuestCPUUsageNS     uint64
	HasGuest            bool
	SampledAt           time.Time
}

type networkDeltaCursor struct {
	IngressBytes uint64
	EgressBytes  uint64
	SampledAt    time.Time
}

func NewService(opts ServiceOptions) *Service {
	if opts.Source == "" {
		opts.Source = DefaultSource
	}
	if opts.CollectionInterval <= 0 {
		opts.CollectionInterval = 15 * time.Second
	}
	if opts.EnforcementInterval <= 0 {
		opts.EnforcementInterval = 5 * time.Second
	}
	if opts.WebhookPushInterval <= 0 {
		opts.WebhookPushInterval = 2 * time.Second
	}
	if opts.NodeMeteringPort <= 0 {
		opts.NodeMeteringPort = 9998
	}
	if opts.NodeFetchTimeout <= 0 {
		opts.NodeFetchTimeout = 5 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.NodeFetcher == nil {
		opts.NodeFetcher = NewHTTPNodeFetcher(opts.NodeFetchTimeout, opts.NodeMeteringToken)
	}
	svc := &Service{
		opts:             opts,
		store:            opts.Store,
		now:              opts.Now,
		nodeSnaps:        make(map[string]cachedNodeSnapshot),
		blindNodes:       make(map[string]string),
		computePrev:      make(map[string]computeDeltaCursor),
		networkPrev:      make(map[string]networkDeltaCursor),
		absentSweepCount: make(map[string]int),
	}
	svc.webhookPush = NewWebhookPusher(opts.Store, nil, opts.Now)
	return svc
}

func (s *Service) Store() *Store {
	if s == nil {
		return nil
	}
	return s.store
}

// StartBackground launches the telemetry collector, hard-max-lifetime enforcer,
// pause-lock reconciler, and durable webhook delivery worker until ctx is
// cancelled.
func (s *Service) StartBackground(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	go s.runLoop(ctx, s.opts.CollectionInterval, func(c context.Context) {
		_ = s.CollectAllNodesOnce(c)
	})
	go s.runLoop(ctx, s.opts.EnforcementInterval, func(c context.Context) {
		_ = s.EnforceHardDeadlinesOnce(c)
	})
	go s.runLoop(ctx, s.opts.EnforcementInterval, func(c context.Context) {
		_ = s.ReconcilePauseLocksOnce(c)
	})
	go s.runLoop(ctx, s.opts.WebhookPushInterval, func(c context.Context) {
		_ = s.webhookPush.DeliverPendingOnce(c)
	})
}

func (s *Service) runLoop(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn(ctx)
		}
	}
}

// --- Lifecycle Truth Recording ---

func (s *Service) RecordCreate(ctx context.Context, rec CreateRecord) error {
	if s == nil || s.store == nil || strings.TrimSpace(rec.SandboxID) == "" {
		return nil
	}
	if IsInternalTemplateBuildSandbox(rec.SandboxID, rec.Metadata) {
		return nil
	}
	now := rec.OccurredAt
	if now.IsZero() {
		now = s.now().UTC()
	} else {
		now = now.UTC()
	}
	attr := ExtractAttribution(rec.Metadata)

	hardTTL := rec.HardMaxLifetimeSeconds
	if hardTTL <= 0 {
		hardTTL = extractHardMaxLifetimeFromMetadata(rec.Metadata)
	}
	// Apply tenant/project default hard max lifetime if tighter or unset.
	if policies, err := s.store.FindActivePoliciesFor(ctx, rec.SandboxID, attr.TenantID, attr.ProjectID, now); err == nil {
		for _, p := range policies {
			if p.HardMaxLifetimeSeconds > 0 && (hardTTL <= 0 || p.HardMaxLifetimeSeconds < hardTTL) {
				hardTTL = p.HardMaxLifetimeSeconds
			}
		}
	}

	var hardDeadline *time.Time
	if hardTTL > 0 {
		dl := now.Add(time.Duration(hardTTL) * time.Second)
		hardDeadline = &dl
	}

	metaBytes, _ := json.Marshal(rec.Metadata)
	if len(metaBytes) == 0 || string(metaBytes) == "null" {
		metaBytes = []byte("{}")
	}

	row := &SandboxStateRow{
		SandboxID:              rec.SandboxID,
		Subject:                attr.Subject,
		TenantID:               attr.TenantID,
		ProjectID:              attr.ProjectID,
		Unattributed:           attr.Unattributed,
		TemplateID:             rec.TemplateID,
		InstanceType:           rec.InstanceType,
		NodeID:                 rec.NodeID,
		NodeIP:                 rec.NodeIP,
		State:                  StateRunning,
		CPUMilli:               rec.CPUMilli,
		MemoryMB:               rec.MemoryMB,
		DiskSizeMB:             rec.DiskSizeMB,
		CreatedAt:              now,
		StartedAt:              now,
		LastTransitionAt:       now,
		HardMaxLifetimeSeconds: hardTTL,
		HardDeadlineAt:         hardDeadline,
		MetadataJSON:           string(metaBytes),
	}
	if existing, err := s.store.GetSandboxState(ctx, rec.SandboxID); errors.Is(err, ErrNotFound) {
		if err := s.store.UpsertSandboxState(ctx, row); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		// Merge authoritative create spec into a telemetry-discovered or evacuated row
		// so CPU/RAM/disk/tenant/hard-deadline are never permanently zeroed out.
		if !attr.Unattributed {
			if existing.Unattributed || existing.Subject == "" {
				existing.Subject = attr.Subject
			}
			if existing.Unattributed || existing.TenantID == "" {
				existing.TenantID = attr.TenantID
			}
			if attr.ProjectID != "" {
				existing.ProjectID = attr.ProjectID
			}
			existing.Unattributed = false
		}
		if rec.TemplateID != "" {
			existing.TemplateID = rec.TemplateID
		}
		if rec.InstanceType != "" {
			existing.InstanceType = rec.InstanceType
		}
		if rec.NodeID != "" {
			existing.NodeID = rec.NodeID
		}
		if rec.NodeIP != "" {
			existing.NodeIP = rec.NodeIP
		}
		if rec.CPUMilli > 0 {
			existing.CPUMilli = rec.CPUMilli
		}
		if rec.MemoryMB > 0 {
			existing.MemoryMB = rec.MemoryMB
		}
		if rec.DiskSizeMB > 0 {
			existing.DiskSizeMB = rec.DiskSizeMB
		}
		if hardTTL > 0 && (existing.HardMaxLifetimeSeconds <= 0 || hardTTL < existing.HardMaxLifetimeSeconds) {
			existing.HardMaxLifetimeSeconds = hardTTL
			dl := existing.CreatedAt.UTC().Add(time.Duration(hardTTL) * time.Second)
			existing.HardDeadlineAt = &dl
		}
		if len(rec.Metadata) > 0 {
			merged := map[string]string{}
			if existing.MetadataJSON != "" {
				_ = json.Unmarshal([]byte(existing.MetadataJSON), &merged)
			}
			for k, v := range rec.Metadata {
				merged[k] = v
			}
			if b, mErr := json.Marshal(merged); mErr == nil && len(b) > 0 {
				existing.MetadataJSON = string(b)
			}
		}
		if err := s.store.UpsertSandboxState(ctx, existing); err != nil {
			return err
		}
		row = existing
	}

	data := map[string]any{
		"sandbox_id":            rec.SandboxID,
		"template_id":           rec.TemplateID,
		"instance_type":         rec.InstanceType,
		"node_id":               rec.NodeID,
		"node_ip":               rec.NodeIP,
		"state":                 StateRunning,
		"allocated_cpu_milli":   rec.CPUMilli,
		"allocated_memory_mb":   rec.MemoryMB,
		"declared_disk_mb":      rec.DiskSizeMB,
		"declared_disk_size_mb": rec.DiskSizeMB,
		"unattributed":          attr.Unattributed,
		"started_at":            now.Format(time.RFC3339Nano),
	}
	if hardDeadline != nil {
		data["hard_max_lifetime_seconds"] = hardTTL
		data["hard_deadline_at"] = hardDeadline.Format(time.RFC3339Nano)
	}
	if len(rec.Metadata) > 0 {
		data["metadata"] = rec.Metadata
	}

	_, _, err := s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildLifecycleEventID(rec.SandboxID, "created", now),
		Source:        s.opts.Source,
		Type:          TypeSandboxCreated,
		Subject:       attr.Subject,
		Time:          now,
		CubeSandboxID: rec.SandboxID,
		CubeTenantID:  attr.TenantID,
		CubeProjectID: attr.ProjectID,
		Data:          data,
	}, "sandbox", rec.SandboxID)
	return err
}

// flushComputeWindow emits a final partial compute usage CloudEvent covering
// [lastSampledAt, now] when a running sandbox pauses or terminates, so short-lived
// sandboxes (< CollectionInterval) and transition tails are accurately metered.
func (s *Service) flushComputeWindow(ctx context.Context, row *SandboxStateRow, now time.Time, flushReason string) {
	if s == nil || s.store == nil || row == nil {
		return
	}
	s.mu.Lock()
	prev, hadPrev := s.computePrev[row.SandboxID]
	s.mu.Unlock()

	windowStart := row.StartedAt.UTC()
	if row.ResumedAt != nil && row.ResumedAt.UTC().After(windowStart) {
		windowStart = row.ResumedAt.UTC()
	}
	if row.LastComputeSampledAt != nil && row.LastComputeSampledAt.UTC().After(windowStart) {
		windowStart = row.LastComputeSampledAt.UTC()
	}
	if hadPrev && !prev.SampledAt.IsZero() && prev.SampledAt.UTC().After(windowStart) {
		windowStart = prev.SampledAt.UTC()
	}
	if !now.After(windowStart) {
		return
	}
	if row.CPUMilli <= 0 && row.MemoryMB <= 0 {
		ts := now.UTC()
		row.LastComputeSampledAt = &ts
		return
	}
	windowSeconds := now.Sub(windowStart).Seconds()
	if windowSeconds <= 0 {
		return
	}
	ts := now.UTC()
	row.LastComputeSampledAt = &ts

	data := map[string]any{
		"sandbox_id":          row.SandboxID,
		"state":               row.State,
		"node_id":             row.NodeID,
		"window_start":        windowStart.UTC().Format(time.RFC3339Nano),
		"window_end":          now.UTC().Format(time.RFC3339Nano),
		"window_seconds":      windowSeconds,
		"allocated_cpu_milli": row.CPUMilli,
		"allocated_memory_mb": row.MemoryMB,
		"unattributed":        row.Unattributed,
		"flush_reason":        flushReason,
	}
	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildUsageEventID("compute", row.SandboxID, windowStart, now),
		Source:        s.opts.Source,
		Type:          TypeUsageCompute,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: row.SandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", row.SandboxID)
}

func (s *Service) RecordPause(ctx context.Context, sandboxID, source string, occurredAt time.Time) error {
	if s == nil || s.store == nil || sandboxID == "" {
		return nil
	}
	now := normalizeTime(occurredAt, s.now)
	row, err := s.loadOrStubSandboxState(ctx, sandboxID, now)
	if err != nil {
		return err
	}
	prevState := row.State
	if prevState == StateRunning || prevState == StatePausing {
		s.flushComputeWindow(ctx, row, now, "pause")
	}
	// Clear in-memory compute cursor on pause so resuming NEVER computes a window
	// spanning the paused interval.
	s.mu.Lock()
	delete(s.computePrev, sandboxID)
	s.mu.Unlock()

	row.State = StatePaused
	row.PausedAt = &now
	row.LastTransitionAt = now
	ts := now.UTC()
	row.LastComputeSampledAt = &ts
	if err := s.store.UpsertSandboxState(ctx, row); err != nil {
		return err
	}

	data := map[string]any{
		"sandbox_id":            sandboxID,
		"previous_state":        prevState,
		"state":                 StatePaused,
		"source":                source,
		"allocated_cpu_milli":   row.CPUMilli,
		"allocated_memory_mb":   row.MemoryMB,
		"declared_disk_mb":      row.DiskSizeMB,
		"declared_disk_size_mb": row.DiskSizeMB,
		"paused_at":             now.Format(time.RFC3339Nano),
		"pause_locked":          row.PauseLocked,
	}
	_, _, err = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildLifecycleEventID(sandboxID, "paused", now),
		Source:        s.opts.Source,
		Type:          TypeSandboxPaused,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", sandboxID)
	return err
}

func (s *Service) RecordResume(ctx context.Context, sandboxID, source string, occurredAt time.Time) error {
	if s == nil || s.store == nil || sandboxID == "" {
		return nil
	}
	now := normalizeTime(occurredAt, s.now)
	row, err := s.loadOrStubSandboxState(ctx, sandboxID, now)
	if err != nil {
		return err
	}
	prevState := row.State
	row.State = StateRunning
	row.ResumedAt = &now
	row.LastTransitionAt = now
	ts := now.UTC()
	row.LastComputeSampledAt = &ts
	row.HasHostCPUCursor = false
	row.HasGuestCPUCursor = false
	if err := s.store.UpsertSandboxState(ctx, row); err != nil {
		return err
	}

	// Anchor compute delta cursor at the resume instant so the first post-resume
	// tick bills ONLY [resumedAt, tickAt], never the paused interval.
	s.mu.Lock()
	s.computePrev[sandboxID] = computeDeltaCursor{SampledAt: ts}
	s.mu.Unlock()

	data := map[string]any{
		"sandbox_id":            sandboxID,
		"previous_state":        prevState,
		"state":                 StateRunning,
		"source":                source,
		"allocated_cpu_milli":   row.CPUMilli,
		"allocated_memory_mb":   row.MemoryMB,
		"declared_disk_mb":      row.DiskSizeMB,
		"declared_disk_size_mb": row.DiskSizeMB,
		"resumed_at":            now.Format(time.RFC3339Nano),
	}
	_, _, err = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildLifecycleEventID(sandboxID, "resumed", now),
		Source:        s.opts.Source,
		Type:          TypeSandboxResumed,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", sandboxID)
	return err
}

func (s *Service) RecordTerminate(ctx context.Context, sandboxID, reason string, occurredAt time.Time) error {
	if s == nil || s.store == nil || sandboxID == "" {
		return nil
	}
	now := normalizeTime(occurredAt, s.now)
	row, err := s.loadOrStubSandboxState(ctx, sandboxID, now)
	if err != nil {
		return err
	}
	// Idempotency guard: if already terminated (e.g. destroy hook already ran
	// before StopTenant/EnforceHardDeadlinesOnce), avoid emitting duplicate
	// terminated CloudEvents or overwriting TerminatedAt.
	if row.State == StateTerminated {
		if reason != "" && row.TerminationReason == "" {
			row.TerminationReason = reason
			_ = s.store.UpsertSandboxState(ctx, row)
		}
		return nil
	}
	prevState := row.State
	if prevState == StateRunning || prevState == StatePausing || prevState == StateResuming {
		s.flushComputeWindow(ctx, row, now, "terminate")
	}
	row.State = StateTerminated
	row.TerminatedAt = &now
	row.LastTransitionAt = now
	row.PauseLocked = false
	row.PauseLockReason = ""
	if reason != "" {
		row.TerminationReason = reason
	}
	if err := s.store.UpsertSandboxState(ctx, row); err != nil {
		return err
	}

	durationSec := now.Sub(row.StartedAt).Seconds()
	if durationSec < 0 {
		durationSec = 0
	}
	data := map[string]any{
		"sandbox_id":          sandboxID,
		"previous_state":      prevState,
		"state":               StateTerminated,
		"termination_reason":  row.TerminationReason,
		"allocated_cpu_milli": row.CPUMilli,
		"allocated_memory_mb": row.MemoryMB,
		"started_at":          row.StartedAt.UTC().Format(time.RFC3339Nano),
		"terminated_at":       now.Format(time.RFC3339Nano),
		"lifetime_seconds":    durationSec,
	}

	// Clean up in-memory delta cursors on termination.
	s.mu.Lock()
	delete(s.computePrev, sandboxID)
	delete(s.networkPrev, sandboxID)
	delete(s.absentSweepCount, sandboxID)
	s.mu.Unlock()

	_, _, err = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildLifecycleEventID(sandboxID, "terminated", now),
		Source:        s.opts.Source,
		Type:          TypeSandboxTerminated,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", sandboxID)
	return err
}

func (s *Service) RecordCheckpoint(ctx context.Context, sandboxID, snapshotID string, occurredAt time.Time) error {
	if s == nil || s.store == nil || sandboxID == "" {
		return nil
	}
	now := normalizeTime(occurredAt, s.now)
	row, err := s.loadOrStubSandboxState(ctx, sandboxID, now)
	if err != nil {
		return err
	}
	_, _, err = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildLifecycleEventID(sandboxID, "checkpointed:"+snapshotID, now),
		Source:        s.opts.Source,
		Type:          TypeSandboxCheckpointed,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data: map[string]any{
			"sandbox_id":  sandboxID,
			"snapshot_id": snapshotID,
			"state":       row.State,
		},
	}, "snapshot", snapshotID)
	return err
}

func (s *Service) RecordUpdate(ctx context.Context, sandboxID string, endAtMS int64, occurredAt time.Time) error {
	if s == nil || s.store == nil || sandboxID == "" {
		return nil
	}
	now := normalizeTime(occurredAt, s.now)
	row, err := s.loadOrStubSandboxState(ctx, sandboxID, now)
	if err != nil {
		return err
	}
	data := map[string]any{
		"sandbox_id": sandboxID,
		"state":      row.State,
	}
	if endAtMS > 0 {
		data["idle_end_at"] = time.UnixMilli(endAtMS).UTC().Format(time.RFC3339Nano)
	}
	_, _, err = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildLifecycleEventID(sandboxID, "updated", now),
		Source:        s.opts.Source,
		Type:          TypeSandboxUpdated,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", sandboxID)
	return err
}

// --- Runtime Enforcement Gates & Controls ---

// CheckCreateAllowed enforces active tenant/project create-freeze policies.
func (s *Service) CheckCreateAllowed(ctx context.Context, metadata map[string]string) error {
	if s == nil || s.store == nil {
		return nil
	}
	attr := ExtractAttribution(metadata)
	if attr.TenantID == "" && attr.ProjectID == "" {
		return nil
	}
	policies, err := s.store.FindActivePoliciesFor(ctx, "", attr.TenantID, attr.ProjectID, s.now().UTC())
	if err != nil {
		return fmt.Errorf("check create enforcement policy: %w", err)
	}
	for _, p := range policies {
		if p.FreezeNewCreates {
			return &EnforcementBlockedError{
				Code:    "tenant_frozen",
				Reason:  defaultReason(p.Reason, "sandbox creation is frozen by enforcement policy"),
				Scope:   p.ScopeType,
				ScopeID: p.ScopeID,
			}
		}
	}
	return nil
}

// CheckResumeAllowed atomically blocks manual resume and auto-resume when a
// sandbox is pause-locked, past its hard deadline, or under a tenant/project
// resume-freeze policy.
func (s *Service) CheckResumeAllowed(ctx context.Context, sandboxID string) error {
	if s == nil || s.store == nil || sandboxID == "" {
		return nil
	}
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check resume enforcement state: %w", err)
	}
	now := s.now().UTC()
	if row.PauseLocked {
		return &EnforcementBlockedError{
			Code:    "sandbox_pause_locked",
			Reason:  defaultReason(row.PauseLockReason, "sandbox is pause-locked and cannot resume until unlocked"),
			Scope:   ScopeSandbox,
			ScopeID: sandboxID,
		}
	}
	if row.HardDeadlineAt != nil && !now.Before(*row.HardDeadlineAt) {
		return &EnforcementBlockedError{
			Code:    "hard_max_lifetime_exceeded",
			Reason:  "sandbox exceeded hard max lifetime deadline",
			Scope:   ScopeSandbox,
			ScopeID: sandboxID,
		}
	}
	policies, err := s.store.FindActivePoliciesFor(ctx, sandboxID, row.TenantID, row.ProjectID, now)
	if err != nil {
		return fmt.Errorf("check resume enforcement policies: %w", err)
	}
	for _, p := range policies {
		if p.FreezeResumes {
			return &EnforcementBlockedError{
				Code:    "tenant_frozen",
				Reason:  defaultReason(p.Reason, "sandbox resume is frozen by enforcement policy"),
				Scope:   p.ScopeType,
				ScopeID: p.ScopeID,
			}
		}
		if p.HardMaxLifetimeSeconds > 0 {
			policyDeadline := row.CreatedAt.UTC().Add(time.Duration(p.HardMaxLifetimeSeconds) * time.Second)
			if !now.Before(policyDeadline) {
				return &EnforcementBlockedError{
					Code:    "hard_max_lifetime_exceeded",
					Reason:  defaultReason(p.Reason, "sandbox exceeded policy hard max lifetime deadline"),
					Scope:   p.ScopeType,
					ScopeID: p.ScopeID,
				}
			}
		}
	}
	return nil
}

// SetSandboxEnforcement updates hard_max_lifetime_seconds / hard_deadline_at
// and/or pause_locked on a sandbox.
func (s *Service) SetSandboxEnforcement(ctx context.Context, sandboxID string, req EnforcementUpdateRequest) (*SandboxStateRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("metering service unavailable")
	}
	now := s.now().UTC()
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if err != nil {
		return nil, err
	}

	if req.HardMaxLifetimeSeconds != nil {
		ttl := *req.HardMaxLifetimeSeconds
		if ttl <= 0 {
			row.HardMaxLifetimeSeconds = 0
			row.HardDeadlineAt = nil
		} else {
			row.HardMaxLifetimeSeconds = ttl
			dl := row.CreatedAt.UTC().Add(time.Duration(ttl) * time.Second)
			row.HardDeadlineAt = &dl
		}
	}
	if req.HardDeadlineAt != nil {
		dl := req.HardDeadlineAt.UTC()
		row.HardDeadlineAt = &dl
	}
	if req.PauseLocked != nil {
		row.PauseLocked = *req.PauseLocked
		if *req.PauseLocked {
			row.PauseLockReason = req.PauseLockReason
			row.PauseLockedAt = &now
		} else {
			row.PauseLockReason = ""
			row.PauseLockedAt = nil
		}
		if s.opts.MetaSync != nil {
			_ = s.opts.MetaSync.SetPauseLocked(ctx, sandboxID, row.PauseLocked)
		}
	}

	if err := s.store.UpsertSandboxState(ctx, row); err != nil {
		return nil, err
	}

	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildEnforcementEventID(ScopeSandbox, sandboxID, "enforcement_updated", now),
		Source:        s.opts.Source,
		Type:          TypeEnforcementApplied,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data: map[string]any{
			"action":                    "enforcement_updated",
			"sandbox_id":                sandboxID,
			"hard_max_lifetime_seconds": row.HardMaxLifetimeSeconds,
			"hard_deadline_at":          row.HardDeadlineAt,
			"pause_locked":              row.PauseLocked,
			"pause_lock_reason":         row.PauseLockReason,
		},
	}, "sandbox", sandboxID)
	return row, nil
}

// PauseLockSandbox locks a sandbox against auto-resume & manual resume, syncs
// the pause lock to shared lifecycle metadata/DB, and pauses it if currently running.
func (s *Service) PauseLockSandbox(ctx context.Context, sandboxID, reason string) (*SandboxStateRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("metering service unavailable")
	}
	now := s.now().UTC()
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if row.State == StateTerminated {
		return nil, fmt.Errorf("cannot pause-lock terminated sandbox %s", sandboxID)
	}

	row.PauseLocked = true
	row.PauseLockReason = defaultReason(reason, "pause_locked")
	row.PauseLockedAt = &now
	if err := s.store.UpsertSandboxState(ctx, row); err != nil {
		return nil, err
	}
	if s.opts.MetaSync != nil {
		_ = s.opts.MetaSync.SetPauseLocked(ctx, sandboxID, true)
	}

	if (row.State == StateRunning || row.State == StateResuming || row.State == StatePausing) && s.opts.Operator != nil {
		if err := s.opts.Operator.PauseSandbox(ctx, sandboxID, row.InstanceType); err != nil {
			return row, fmt.Errorf("pause sandbox %s during pause-lock: %w", sandboxID, err)
		}
		// Reload if after-update hook already updated state; otherwise mark paused.
		if refreshed, rErr := s.store.GetSandboxState(ctx, sandboxID); rErr == nil && refreshed.State == StatePaused {
			row = refreshed
		} else {
			row.State = StatePaused
			row.PausedAt = &now
			row.LastTransitionAt = now
			_ = s.store.UpsertSandboxState(ctx, row)
		}
	}

	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildEnforcementEventID(ScopeSandbox, sandboxID, "pause_locked", now),
		Source:        s.opts.Source,
		Type:          TypeEnforcementApplied,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data: map[string]any{
			"action":            "pause_locked",
			"sandbox_id":        sandboxID,
			"state":             row.State,
			"pause_locked":      true,
			"pause_lock_reason": row.PauseLockReason,
		},
	}, "sandbox", sandboxID)
	return row, nil
}

// ReconcilePauseLocksOnce retries the pause for pause-locked sandboxes whose
// state is still active (running/resuming/pausing) because the initial pause
// failed or was cancelled. The lock is never dropped: a failing pause leaves
// the row locked and is retried on the next background pass; a successful retry
// transitions the row to paused (preserving the original reason and timestamp)
// and records a reconciled pause_locked enforcement event.
func (s *Service) ReconcilePauseLocksOnce(ctx context.Context) int {
	if s == nil || s.store == nil || s.opts.Operator == nil {
		return 0
	}
	rows, err := s.store.ListPauseLockedUnpausedSandboxes(ctx)
	if err != nil {
		return 0
	}
	reconciled := 0
	for _, row := range rows {
		if ctx.Err() != nil {
			break
		}
		if err := s.opts.Operator.PauseSandbox(ctx, row.SandboxID, row.InstanceType); err != nil {
			// Keep the pause-lock so resume stays blocked; retry next pass.
			continue
		}
		now := s.now().UTC()
		updated, rErr := s.store.GetSandboxState(ctx, row.SandboxID)
		if rErr == nil && updated.State == StatePaused {
			row = *updated
		} else {
			row.State = StatePaused
			row.PausedAt = &now
			row.LastTransitionAt = now
			if err := s.store.UpsertSandboxState(ctx, &row); err != nil {
				continue
			}
		}
		_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
			ID:            BuildEnforcementEventID(ScopeSandbox, row.SandboxID, "pause_locked", now),
			Source:        s.opts.Source,
			Type:          TypeEnforcementApplied,
			Subject:       row.Subject,
			Time:          now,
			CubeSandboxID: row.SandboxID,
			CubeTenantID:  row.TenantID,
			CubeProjectID: row.ProjectID,
			Data: map[string]any{
				"action":            "pause_locked",
				"sandbox_id":        row.SandboxID,
				"state":             row.State,
				"pause_locked":      true,
				"pause_lock_reason": row.PauseLockReason,
				"reconciled":        true,
			},
		}, "sandbox", row.SandboxID)
		reconciled++
	}
	return reconciled
}

// UnlockSandbox removes a pause-lock so manual or auto-resume can proceed.
func (s *Service) UnlockSandbox(ctx context.Context, sandboxID string) (*SandboxStateRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("metering service unavailable")
	}
	now := s.now().UTC()
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	row.PauseLocked = false
	row.PauseLockReason = ""
	row.PauseLockedAt = nil
	if err := s.store.UpsertSandboxState(ctx, row); err != nil {
		return nil, err
	}
	if s.opts.MetaSync != nil {
		_ = s.opts.MetaSync.SetPauseLocked(ctx, sandboxID, false)
	}
	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildEnforcementEventID(ScopeSandbox, sandboxID, "pause_unlocked", now),
		Source:        s.opts.Source,
		Type:          TypeEnforcementApplied,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: sandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data: map[string]any{
			"action":       "pause_unlocked",
			"sandbox_id":   sandboxID,
			"state":        row.State,
			"pause_locked": false,
		},
	}, "sandbox", sandboxID)
	return row, nil
}

// StopTenant executes a bulk kill or pause-lock across all active sandboxes
// owned by a tenant (optionally scoped to a project), and optionally installs
// freeze policies to prevent new creates or resumes during billing cutoff.
func (s *Service) StopTenant(ctx context.Context, tenantID string, req TenantStopRequest) (TenantStopResponse, error) {
	if s == nil || s.store == nil {
		return TenantStopResponse{}, errors.New("metering service unavailable")
	}
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return TenantStopResponse{}, errors.New("tenant_id is required")
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		action = "kill"
	}
	if action != "kill" && action != "pause_lock" {
		return TenantStopResponse{}, fmt.Errorf("invalid action %q (expected kill or pause_lock)", req.Action)
	}

	now := s.now().UTC()
	reason := defaultReason(req.Reason, "tenant_enforcement_stop")

	// Apply freeze policy FIRST so concurrent creates/resumes are blocked immediately,
	// preserving any existing hard_max_lifetime_seconds / expires_at policy fields.
	if req.FreezeNewCreates || req.FreezeResumes {
		scopeType, scopeID := ScopeTenant, tenantID
		if req.ProjectID != "" {
			scopeType, scopeID = ScopeProject, req.ProjectID
		}
		nextPolicy := &EnforcementPolicyRow{
			ScopeType:        scopeType,
			ScopeID:          scopeID,
			FreezeNewCreates: req.FreezeNewCreates,
			FreezeResumes:    req.FreezeResumes,
			Reason:           reason,
		}
		if existingPolicy, gErr := s.store.GetPolicy(ctx, scopeType, scopeID); gErr == nil && existingPolicy != nil {
			nextPolicy.HardMaxLifetimeSeconds = existingPolicy.HardMaxLifetimeSeconds
			nextPolicy.ExpiresAt = existingPolicy.ExpiresAt
			nextPolicy.CreatedAt = existingPolicy.CreatedAt
		}
		if err := s.store.UpsertPolicy(ctx, nextPolicy); err != nil {
			return TenantStopResponse{}, err
		}
	}

	sandboxes, err := s.store.ListActiveSandboxesByTenant(ctx, tenantID, req.ProjectID)
	if err != nil {
		return TenantStopResponse{}, err
	}

	resp := TenantStopResponse{
		TenantID:         tenantID,
		ProjectID:        req.ProjectID,
		Action:           action,
		FreezeNewCreates: req.FreezeNewCreates,
		FreezeResumes:    req.FreezeResumes,
		Matched:          len(sandboxes),
		Results:          make([]TenantStopItemResult, 0, len(sandboxes)),
	}

	for _, sb := range sandboxes {
		item := TenantStopItemResult{SandboxID: sb.SandboxID, Action: action}
		switch action {
		case "kill":
			if s.opts.Operator == nil {
				item.Status = "failed"
				item.Error = "sandbox operator unavailable"
				resp.Failed++
			} else if err := s.opts.Operator.KillSandbox(ctx, sb.SandboxID, sb.InstanceType, reason); err != nil {
				item.Status = "failed"
				item.Error = err.Error()
				resp.Failed++
			} else {
				_ = s.RecordTerminate(ctx, sb.SandboxID, reason, now)
				item.Status = "applied"
				resp.Succeeded++
			}
		case "pause_lock":
			if sb.State == StatePaused && sb.PauseLocked {
				item.Status = "already_applied"
				resp.Succeeded++
			} else if _, err := s.PauseLockSandbox(ctx, sb.SandboxID, reason); err != nil {
				item.Status = "failed"
				item.Error = err.Error()
				resp.Failed++
			} else {
				item.Status = "applied"
				resp.Succeeded++
			}
		}
		resp.Results = append(resp.Results, item)
	}

	scopeType, scopeID := ScopeTenant, tenantID
	if req.ProjectID != "" {
		scopeType, scopeID = ScopeProject, req.ProjectID
	}
	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildEnforcementEventID(scopeType, scopeID, "tenant_stop_"+action, now),
		Source:        s.opts.Source,
		Type:          TypeEnforcementApplied,
		Subject:       tenantID,
		Time:          now,
		CubeTenantID:  tenantID,
		CubeProjectID: req.ProjectID,
		Data: map[string]any{
			"action":             "tenant_stop_" + action,
			"tenant_id":          tenantID,
			"project_id":         req.ProjectID,
			"reason":             reason,
			"freeze_new_creates": req.FreezeNewCreates,
			"freeze_resumes":     req.FreezeResumes,
			"matched":            resp.Matched,
			"succeeded":          resp.Succeeded,
			"failed":             resp.Failed,
		},
	}, scopeType, scopeID)

	return resp, nil
}

// EnforceHardDeadlinesOnce terminates every active/paused sandbox whose
// wall-clock hard_deadline_at has passed, regardless of idle traffic or
// auto-resume settings.
func (s *Service) EnforceHardDeadlinesOnce(ctx context.Context) int {
	if s == nil || s.store == nil || s.opts.Operator == nil {
		return 0
	}
	now := s.now().UTC()
	expired, err := s.store.ListExpiredHardDeadlineSandboxes(ctx, now)
	if err != nil {
		return 0
	}
	enforced := 0
	for _, sb := range expired {
		if err := s.opts.Operator.KillSandbox(ctx, sb.SandboxID, sb.InstanceType, "hard_max_lifetime"); err != nil {
			continue
		}
		_ = s.RecordTerminate(ctx, sb.SandboxID, "hard_max_lifetime", now)
		_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
			ID:            BuildEnforcementEventID(ScopeSandbox, sb.SandboxID, "hard_max_lifetime_exceeded", now),
			Source:        s.opts.Source,
			Type:          TypeEnforcementApplied,
			Subject:       sb.Subject,
			Time:          now,
			CubeSandboxID: sb.SandboxID,
			CubeTenantID:  sb.TenantID,
			CubeProjectID: sb.ProjectID,
			Data: map[string]any{
				"action":                    "hard_max_lifetime_exceeded",
				"sandbox_id":                sb.SandboxID,
				"hard_max_lifetime_seconds": sb.HardMaxLifetimeSeconds,
				"hard_deadline_at":          sb.HardDeadlineAt,
			},
		}, "sandbox", sb.SandboxID)
		enforced++
	}
	return enforced
}

// --- Read / Query APIs ---

func (s *Service) QueryEvents(ctx context.Context, q EventQuery) (EventStreamResponse, error) {
	format, err := NormalizeFormat(q.Format)
	if err != nil {
		return EventStreamResponse{}, err
	}
	rows, latestSeq, hasMore, err := s.store.QueryEvents(ctx, q)
	if err != nil {
		return EventStreamResponse{}, err
	}
	events := make([]any, 0, len(rows))
	nextCursor := q.AfterSeq
	for _, r := range rows {
		projected, pErr := ProjectEvent(r, format)
		if pErr != nil {
			return EventStreamResponse{}, pErr
		}
		events = append(events, projected)
		if r.Seq > nextCursor {
			nextCursor = r.Seq
		}
	}
	return EventStreamResponse{
		Format:     format,
		Events:     events,
		NextCursor: nextCursor,
		LatestSeq:  latestSeq,
		HasMore:    hasMore,
	}, nil
}

func (s *Service) GetSandboxView(ctx context.Context, sandboxID string) (SandboxMeteringView, error) {
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if err != nil {
		return SandboxMeteringView{}, err
	}
	return s.enrichSandboxRow(*row), nil
}

func (s *Service) QueryFleet(ctx context.Context, q FleetQuery) (FleetResponse, error) {
	rows, summary, hasMore, err := s.store.ListFleet(ctx, q)
	if err != nil {
		return FleetResponse{}, err
	}
	items := make([]SandboxMeteringView, 0, len(rows))
	var nextCursor string
	for _, r := range rows {
		items = append(items, s.enrichSandboxRow(r))
		nextCursor = r.SandboxID
	}
	if !hasMore {
		nextCursor = ""
	}
	return FleetResponse{
		Summary:    summary,
		Sandboxes:  items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
		BlindNodes: s.currentBlindNodes(),
	}, nil
}

func (s *Service) QueryUsageSummary(ctx context.Context, tenantID, projectID, subject string) (UsageSummaryResponse, error) {
	rows, summary, _, err := s.store.ListFleet(ctx, FleetQuery{
		Limit:             maxFleetPageLimit,
		TenantID:          tenantID,
		ProjectID:         projectID,
		Subject:           subject,
		IncludeTerminated: false,
	})
	if err != nil {
		return UsageSummaryResponse{}, err
	}
	resp := UsageSummaryResponse{
		CollectedAt: s.now().UTC(),
		TenantID:    tenantID,
		ProjectID:   projectID,
		Subject:     subject,
		Fleet:       summary,
		BlindNodes:  s.currentBlindNodes(),
	}
	for _, r := range rows {
		v := s.enrichSandboxRow(r)
		if v.Compute != nil {
			if v.Compute.HostSandbox != nil {
				resp.HostCPUUsageTotalNS += v.Compute.HostSandbox.CPUUsageTotalNS
				resp.HostMemoryCurrentBytes += v.Compute.HostSandbox.MemoryCurrentBytes
			}
			if v.Compute.GuestWorkload != nil {
				resp.GuestCPUUsageTotalNS += v.Compute.GuestWorkload.CPUUsageTotalNS
				resp.GuestMemoryCurrentBytes += v.Compute.GuestWorkload.MemoryCurrentBytes
				resp.GuestMemoryPeakBytes += v.Compute.GuestWorkload.MemoryPeakBytes
			}
		}
		if v.Storage != nil {
			resp.EphemeralStorageBytes += v.Storage.MeasuredRootfsBytes
			resp.EphemeralExclusiveBytes += v.Storage.MeasuredExclusiveBytes
			resp.ActivePauseImageBytes += v.Storage.ActivePauseImageBytes
		}
		if v.Network != nil {
			resp.NetworkIngressBytes += v.Network.IngressBytes
			resp.NetworkEgressBytes += v.Network.EgressBytes
		}
	}
	return resp, nil
}

func (s *Service) QueryStorageBreakdown(ctx context.Context) (StorageBreakdownResponse, error) {
	now := s.now().UTC()
	rows, _, _, err := s.store.ListFleet(ctx, FleetQuery{
		Limit:             maxFleetPageLimit,
		IncludeTerminated: false,
	})
	if err != nil {
		return StorageBreakdownResponse{}, err
	}

	stateByID := make(map[string]SandboxStateRow, len(rows))
	for _, r := range rows {
		stateByID[r.SandboxID] = r
	}

	resp := StorageBreakdownResponse{
		CollectedAt:     now,
		Status:          StorageStatusMeasured,
		BlindNodes:      s.currentBlindNodes(),
		EphemeralRootfs: make(map[string]SandboxStorageView),
		PauseImages:     make(map[string]PauseImageUsage),
		Snapshots:       make(map[string]SnapshotStorageUsage),
		Volumes:         make(map[string]VolumeStorageUsage),
		Templates:       make(map[string]TemplateStorageUsage),
	}

	// Collect snapshot maps under read lock first so any store lookups for
	// orphaned/terminated disk files happen cleanly outside the mutex.
	s.mu.RLock()
	snaps := make([]cachedNodeSnapshot, 0, len(s.nodeSnaps))
	for _, cached := range s.nodeSnaps {
		snaps = append(snaps, cached)
	}
	s.mu.RUnlock()

	terminatedCache := make(map[string]bool)
	isTerminatedOrInternal := func(sid string) bool {
		if IsInternalTemplateBuildSandbox(sid, nil) {
			return true
		}
		if _, active := stateByID[sid]; active {
			return false
		}
		if cached, ok := terminatedCache[sid]; ok {
			return cached
		}
		row, err := s.store.GetSandboxState(ctx, sid)
		term := err == nil && row != nil && row.State == StateTerminated
		terminatedCache[sid] = term
		return term
	}

	for _, cached := range snaps {
		st := cached.Snapshot.Storage
		if st.Status == StorageStatusBlind {
			continue
		}
		for sid, sbStorage := range st.Sandboxes {
			if isTerminatedOrInternal(sid) {
				continue
			}
			row := stateByID[sid]
			resp.EphemeralRootfs[sid] = composeSandboxStorageView(row, &sbStorage, nil)
		}
		// Only include pause images for sandboxes that are ACTUALLY paused
		// (prevents billing leftover pause files after resume or termination!).
		for sid, pi := range st.PauseImages {
			if isTerminatedOrInternal(sid) {
				continue
			}
			row, known := stateByID[sid]
			if known && row.State != StatePaused {
				continue
			}
			resp.PauseImages[sid] = pi
			cur := resp.EphemeralRootfs[sid]
			if cur.Basis == "" {
				cur = composeSandboxStorageView(row, nil, &pi)
			} else {
				cur.ActivePauseImageBytes = pi.TotalBytes
				cur.PauseImageSnapshotID = pi.SnapshotID
				cur.TotalBillableBytes = cur.MeasuredRootfsBytes + cur.MeasuredMemoryImageBytes + pi.TotalBytes
			}
			resp.EphemeralRootfs[sid] = cur
		}
		for snapID, sn := range st.Snapshots {
			if existing, ok := resp.Snapshots[snapID]; !ok || sn.TotalBytes > existing.TotalBytes {
				resp.Snapshots[snapID] = sn
			}
		}
		// Shared volumes deduplicated across nodes/mounts via max (never sum!).
		for volID, vol := range st.Volumes {
			if existing, ok := resp.Volumes[volID]; ok {
				if vol.MeasuredBytes > existing.MeasuredBytes {
					existing.MeasuredBytes = vol.MeasuredBytes
				}
				existing.MountCount += vol.MountCount
				resp.Volumes[volID] = existing
			} else {
				resp.Volumes[volID] = vol
			}
		}
		for tplID, tpl := range st.Templates {
			if existing, ok := resp.Templates[tplID]; !ok || tpl.TotalBytes > existing.TotalBytes {
				resp.Templates[tplID] = tpl
			}
		}
	}

	// Ensure any active sandbox without a measured node reading still appears
	// with explicit BasisDeclared (honesty rule).
	for sid, row := range stateByID {
		if _, ok := resp.EphemeralRootfs[sid]; !ok {
			resp.EphemeralRootfs[sid] = composeSandboxStorageView(row, nil, nil)
		}
	}

	if len(resp.BlindNodes) > 0 {
		if len(snaps) == 0 {
			resp.Status = StorageStatusBlind
		} else {
			resp.Status = StorageStatusPartial
		}
	} else if len(resp.EphemeralRootfs) > 0 {
		measuredCount := 0
		declaredCount := 0
		for _, view := range resp.EphemeralRootfs {
			if view.Basis == BasisMeasured {
				measuredCount++
			} else {
				declaredCount++
			}
		}
		if measuredCount == 0 && declaredCount > 0 {
			resp.Status = StorageStatusPartial
		}
	}
	return resp, nil
}

// --- Webhook Subscription CRUD ---

func (s *Service) CreateWebhookSubscription(ctx context.Context, req WebhookSubscriptionRequest) (WebhookSubscriptionView, error) {
	if strings.TrimSpace(req.URL) == "" {
		return WebhookSubscriptionView{}, errors.New("webhook url is required")
	}
	format, err := NormalizeFormat(req.Format)
	if err != nil {
		return WebhookSubscriptionView{}, err
	}
	id := strings.TrimSpace(req.ID)
	if id == "" {
		id = "wh_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:16]
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	var startSeq int64
	if req.StartSeq != nil && *req.StartSeq >= 0 {
		startSeq = *req.StartSeq
	} else {
		_, latest, _, _ := s.store.QueryEvents(ctx, EventQuery{Limit: 1})
		startSeq = latest
	}
	evTypesJSON, _ := json.Marshal(req.EventTypes)
	if len(req.EventTypes) == 0 {
		evTypesJSON = []byte("[]")
	}
	headersJSON, _ := json.Marshal(req.Headers)
	if len(req.Headers) == 0 {
		headersJSON = []byte("{}")
	}

	row := &WebhookSubscriptionRow{
		ID:             id,
		Name:           strings.TrimSpace(req.Name),
		URL:            strings.TrimSpace(req.URL),
		Format:         format,
		Secret:         req.Secret,
		EventTypesJSON: string(evTypesJSON),
		HeadersJSON:    string(headersJSON),
		Enabled:        enabled,
		LastAckedSeq:   startSeq,
	}
	if err := s.store.UpsertWebhook(ctx, row); err != nil {
		return WebhookSubscriptionView{}, err
	}
	return webhookRowToView(*row), nil
}

func (s *Service) ListWebhookSubscriptions(ctx context.Context) ([]WebhookSubscriptionView, error) {
	rows, err := s.store.ListWebhooks(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]WebhookSubscriptionView, 0, len(rows))
	for _, r := range rows {
		out = append(out, webhookRowToView(r))
	}
	return out, nil
}

func (s *Service) DeleteWebhookSubscription(ctx context.Context, id string) error {
	return s.store.DeleteWebhook(ctx, id)
}

func webhookRowToView(r WebhookSubscriptionRow) WebhookSubscriptionView {
	var evTypes []string
	_ = json.Unmarshal([]byte(r.EventTypesJSON), &evTypes)
	var headers map[string]string
	_ = json.Unmarshal([]byte(r.HeadersJSON), &headers)
	return WebhookSubscriptionView{
		ID:              r.ID,
		Name:            r.Name,
		URL:             r.URL,
		Format:          r.Format,
		HasSecret:       r.Secret != "",
		EventTypes:      evTypes,
		Headers:         headers,
		Enabled:         r.Enabled,
		LastAckedSeq:    r.LastAckedSeq,
		LastError:       r.LastError,
		LastDeliveredAt: r.LastDeliveredAt,
		CreatedAt:       r.CreatedAt,
		UpdatedAt:       r.UpdatedAt,
	}
}

// --- Internal Helpers ---

func (s *Service) loadOrStubSandboxState(ctx context.Context, sandboxID string, now time.Time) (*SandboxStateRow, error) {
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if err == nil {
		return row, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	return &SandboxStateRow{
		SandboxID:        sandboxID,
		Subject:          UnattributedSubject,
		Unattributed:     true,
		State:            StateRunning,
		CreatedAt:        now,
		StartedAt:        now,
		LastTransitionAt: now,
		MetadataJSON:     "{}",
	}, nil
}

func (s *Service) enrichSandboxRow(row SandboxStateRow) SandboxMeteringView {
	var meta map[string]string
	_ = json.Unmarshal([]byte(row.MetadataJSON), &meta)

	view := SandboxMeteringView{
		SandboxID:              row.SandboxID,
		Subject:                row.Subject,
		TenantID:               row.TenantID,
		ProjectID:              row.ProjectID,
		Unattributed:           row.Unattributed,
		TemplateID:             row.TemplateID,
		InstanceType:           row.InstanceType,
		NodeID:                 row.NodeID,
		NodeIP:                 row.NodeIP,
		State:                  row.State,
		AllocatedCPUMilli:      row.CPUMilli,
		AllocatedMemoryMB:      row.MemoryMB,
		DeclaredDiskSizeMB:     row.DiskSizeMB,
		CreatedAt:              row.CreatedAt,
		StartedAt:              row.StartedAt,
		PausedAt:               row.PausedAt,
		ResumedAt:              row.ResumedAt,
		TerminatedAt:           row.TerminatedAt,
		LastTransitionAt:       row.LastTransitionAt,
		TerminationReason:      row.TerminationReason,
		HardMaxLifetimeSeconds: row.HardMaxLifetimeSeconds,
		HardDeadlineAt:         row.HardDeadlineAt,
		PauseLocked:            row.PauseLocked,
		PauseLockReason:        row.PauseLockReason,
		PauseLockedAt:          row.PauseLockedAt,
		Metadata:               meta,
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	var sbStorage *SandboxStorageUsage
	var pauseImg *PauseImageUsage
	for _, cached := range s.nodeSnaps {
		for i := range cached.Snapshot.Compute {
			if cached.Snapshot.Compute[i].SandboxID == row.SandboxID {
				cp := cached.Snapshot.Compute[i]
				view.Compute = &cp
				break
			}
		}
		if cached.Snapshot.Storage.Status != StorageStatusBlind {
			if st, ok := cached.Snapshot.Storage.Sandboxes[row.SandboxID]; ok {
				cp := st
				sbStorage = &cp
			}
			// CRITICAL: Pause image is ONLY composed when sandbox state is Paused!
			if row.State == StatePaused {
				if pi, ok := cached.Snapshot.Storage.PauseImages[row.SandboxID]; ok {
					cp := pi
					pauseImg = &cp
				}
			}
		}
		for i := range cached.Snapshot.Network.Sandboxes {
			if cached.Snapshot.Network.Sandboxes[i].SandboxID == row.SandboxID {
				cp := cached.Snapshot.Network.Sandboxes[i]
				view.Network = &cp
				break
			}
		}
	}

	stView := composeSandboxStorageView(row, sbStorage, pauseImg)
	view.Storage = &stView
	return view
}

func composeSandboxStorageView(row SandboxStateRow, sbStorage *SandboxStorageUsage, pauseImg *PauseImageUsage) SandboxStorageView {
	allocatedBytes := uint64(0)
	if row.DiskSizeMB > 0 {
		allocatedBytes = uint64(row.DiskSizeMB) * 1024 * 1024
	}
	view := SandboxStorageView{
		Basis:          BasisDeclared,
		AllocatedBytes: allocatedBytes,
	}
	if sbStorage != nil {
		view.Basis = BasisMeasured
		view.MeasuredRootfsBytes = sbStorage.EphemeralRootfsBytes
		view.MeasuredExclusiveBytes = sbStorage.EphemeralExclusiveBytes
		view.MeasuredSharedBytes = sbStorage.EphemeralSharedBytes
		view.MeasuredMemoryImageBytes = sbStorage.MemoryImageBytes
		if sbStorage.DeclaredBytes > view.AllocatedBytes {
			view.AllocatedBytes = sbStorage.DeclaredBytes
		}
		view.Generations = sbStorage.Generations
	}
	if pauseImg != nil && row.State == StatePaused {
		view.Basis = BasisMeasured
		view.ActivePauseImageBytes = pauseImg.TotalBytes
		view.PauseImageSnapshotID = pauseImg.SnapshotID
	}
	if view.Basis == BasisMeasured {
		view.TotalBillableBytes = view.MeasuredRootfsBytes + view.MeasuredMemoryImageBytes + view.ActivePauseImageBytes
	} else {
		view.TotalBillableBytes = view.AllocatedBytes
	}
	return view
}

func (s *Service) currentBlindNodes() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.blindNodes) == 0 {
		return nil
	}
	out := make([]string, 0, len(s.blindNodes))
	for nodeID := range s.blindNodes {
		out = append(out, nodeID)
	}
	sort.Strings(out)
	return out
}

func extractHardMaxLifetimeFromMetadata(meta map[string]string) int {
	for _, k := range []string{
		"corevelos.hard_max_lifetime_seconds",
		"cube.metering.hard_max_lifetime_seconds",
		"hard_max_lifetime_seconds",
	} {
		if raw := strings.TrimSpace(meta[k]); raw != "" {
			if v, err := strconv.Atoi(raw); err == nil && v > 0 {
				return v
			}
		}
	}
	return 0
}

func normalizeTime(t time.Time, nowFn func() time.Time) time.Time {
	if t.IsZero() {
		return nowFn().UTC()
	}
	return t.UTC()
}

func defaultReason(r, fallback string) string {
	if strings.TrimSpace(r) != "" {
		return strings.TrimSpace(r)
	}
	return fallback
}
