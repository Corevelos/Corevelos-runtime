// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	defaultEventPageLimit = 100
	maxEventPageLimit     = 1000
	defaultFleetPageLimit = 200
	maxFleetPageLimit     = 2000
)

var ErrNotFound = errors.New("metering: record not found")

// Store persists durable CloudEvents, sandbox lifecycle truth, enforcement
// policies, and webhook delivery cursors.
type Store struct {
	db *gorm.DB
}

func NewStore(db *gorm.DB) *Store {
	return &Store{db: db}
}

// AutoMigrate is primarily for hermetic SQLite unit/integration tests; in
// production, schema is managed by pkgs/cubedb goose migrations.
func (s *Store) AutoMigrate() error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	return s.db.AutoMigrate(
		&MeteringEventRow{},
		&SandboxStateRow{},
		&EnforcementPolicyRow{},
		&WebhookSubscriptionRow{},
	)
}

// AppendEvent inserts a CloudEvent idempotently by event_id. If an event with
// the same event_id already exists, returns (existingRow, false, nil).
func (s *Store) AppendEvent(ctx context.Context, ev CloudEvent, resourceType, resourceID string) (MeteringEventRow, bool, error) {
	if s == nil || s.db == nil {
		return MeteringEventRow{}, false, errors.New("metering store: db is nil")
	}
	if strings.TrimSpace(ev.ID) == "" || strings.TrimSpace(ev.Type) == "" {
		return MeteringEventRow{}, false, errors.New("metering store: event id and type are required")
	}
	if ev.SpecVersion == "" {
		ev.SpecVersion = CloudEventsSpecVersion
	}
	if ev.Source == "" {
		ev.Source = DefaultSource
	}
	if ev.DataContentType == "" {
		ev.DataContentType = ContentTypeJSON
	}
	if ev.Subject == "" {
		ev.Subject = UnattributedSubject
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now().UTC()
	} else {
		ev.Time = ev.Time.UTC()
	}
	if ev.Data == nil {
		ev.Data = map[string]any{}
	}

	payloadBytes, err := json.Marshal(ev)
	if err != nil {
		return MeteringEventRow{}, false, fmt.Errorf("marshal cloudevent: %w", err)
	}

	now := time.Now().UTC()
	row := MeteringEventRow{
		EventID:      ev.ID,
		EventType:    ev.Type,
		Source:       ev.Source,
		Subject:      ev.Subject,
		TenantID:     ev.CubeTenantID,
		ProjectID:    ev.CubeProjectID,
		SandboxID:    ev.CubeSandboxID,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		OccurredAt:   ev.Time,
		PayloadJSON:  string(payloadBytes),
		CreatedAt:    now,
	}

	res := s.db.WithContext(ctx).
		Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "event_id"}}, DoNothing: true}).
		Create(&row)
	if res.Error != nil {
		return MeteringEventRow{}, false, res.Error
	}
	if res.RowsAffected == 0 {
		var existing MeteringEventRow
		if err := s.db.WithContext(ctx).Where("event_id = ?", ev.ID).First(&existing).Error; err != nil {
			return MeteringEventRow{}, false, err
		}
		return existing, false, nil
	}
	return row, true, nil
}

// QueryEvents returns monotonically ordered events strictly after q.AfterSeq.
func (s *Store) QueryEvents(ctx context.Context, q EventQuery) ([]MeteringEventRow, int64, bool, error) {
	if s == nil || s.db == nil {
		return nil, 0, false, errors.New("metering store: db is nil")
	}
	limit := q.Limit
	if limit <= 0 {
		limit = defaultEventPageLimit
	}
	if limit > maxEventPageLimit {
		limit = maxEventPageLimit
	}

	var latestSeq int64
	_ = s.db.WithContext(ctx).Model(&MeteringEventRow{}).Select("COALESCE(MAX(seq), 0)").Scan(&latestSeq).Error

	tx := s.db.WithContext(ctx).Model(&MeteringEventRow{}).Where("seq > ?", q.AfterSeq)
	if q.Subject != "" {
		tx = tx.Where("subject = ?", q.Subject)
	}
	if q.TenantID != "" {
		tx = tx.Where("tenant_id = ?", q.TenantID)
	}
	if q.ProjectID != "" {
		tx = tx.Where("project_id = ?", q.ProjectID)
	}
	if q.SandboxID != "" {
		tx = tx.Where("sandbox_id = ?", q.SandboxID)
	}
	if q.EventType != "" {
		tx = tx.Where("event_type = ?", q.EventType)
	}
	if q.Since != nil {
		tx = tx.Where("occurred_at >= ?", q.Since.UTC())
	}
	if q.Until != nil {
		tx = tx.Where("occurred_at <= ?", q.Until.UTC())
	}

	var rows []MeteringEventRow
	if err := tx.Order("seq ASC").Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, latestSeq, false, err
	}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	return rows, latestSeq, hasMore, nil
}

// UpsertSandboxState inserts or updates a sandbox's authoritative lifecycle state.
func (s *Store) UpsertSandboxState(ctx context.Context, row *SandboxStateRow) error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	if row.MetadataJSON == "" {
		row.MetadataJSON = "{}"
	}
	row.UpdatedAt = time.Now().UTC()
	return s.db.WithContext(ctx).
		Clauses(clause.OnConflict{UpdateAll: true}).
		Create(row).Error
}

func (s *Store) GetSandboxState(ctx context.Context, sandboxID string) (*SandboxStateRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var row SandboxStateRow
	err := s.db.WithContext(ctx).Where("sandbox_id = ?", sandboxID).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// UpdateComputeCursor persists only compute telemetry delta columns so restarts
// never re-bill from StartedAt and never clobber concurrent lifecycle/lock writes.
func (s *Store) UpdateComputeCursor(ctx context.Context, sandboxID string, cur computeDeltaCursor) error {
	if s == nil || s.db == nil || sandboxID == "" {
		return nil
	}
	updates := map[string]any{
		"last_host_cpu_usage_ns":  cur.HostCPUUsageNS,
		"has_host_cpu_cursor":     cur.HasHost,
		"last_guest_cpu_usage_ns": cur.GuestCPUUsageNS,
		"last_guest_epoch_gen":    cur.GuestEpochGen,
		"has_guest_cpu_cursor":    cur.HasGuest,
		"updated_at":              time.Now().UTC(),
	}
	if !cur.SampledAt.IsZero() {
		ts := cur.SampledAt.UTC()
		updates["last_compute_sampled_at"] = &ts
	}
	if !cur.GuestEpochStartedAt.IsZero() {
		ts := cur.GuestEpochStartedAt.UTC()
		updates["last_guest_epoch_started_at"] = &ts
	} else {
		updates["last_guest_epoch_started_at"] = nil
	}
	return s.db.WithContext(ctx).Model(&SandboxStateRow{}).Where("sandbox_id = ?", sandboxID).Updates(updates).Error
}

// UpdateStorageCursor persists the last physical storage sampling timestamp.
func (s *Store) UpdateStorageCursor(ctx context.Context, sandboxID string, sampledAt time.Time) error {
	if s == nil || s.db == nil || sandboxID == "" || sampledAt.IsZero() {
		return nil
	}
	ts := sampledAt.UTC()
	return s.db.WithContext(ctx).Model(&SandboxStateRow{}).Where("sandbox_id = ?", sandboxID).Updates(map[string]any{
		"last_storage_sampled_at": &ts,
		"updated_at":              time.Now().UTC(),
	}).Error
}

// UpdateNetworkCursor persists only network counter delta columns.
func (s *Store) UpdateNetworkCursor(ctx context.Context, sandboxID string, cur networkDeltaCursor) error {
	if s == nil || s.db == nil || sandboxID == "" {
		return nil
	}
	updates := map[string]any{
		"last_network_ingress_bytes": cur.IngressBytes,
		"last_network_egress_bytes":  cur.EgressBytes,
		"has_network_cursor":         true,
		"updated_at":                 time.Now().UTC(),
	}
	if !cur.SampledAt.IsZero() {
		ts := cur.SampledAt.UTC()
		updates["last_network_sampled_at"] = &ts
	}
	return s.db.WithContext(ctx).Model(&SandboxStateRow{}).Where("sandbox_id = ?", sandboxID).Updates(updates).Error
}

// ListFleet enumerates sandboxes with cursor pagination and exact fleet counts
// so control planes never lose visibility on large fleets.
func (s *Store) ListFleet(ctx context.Context, q FleetQuery) ([]SandboxStateRow, FleetSummary, bool, error) {
	if s == nil || s.db == nil {
		return nil, FleetSummary{}, false, errors.New("metering store: db is nil")
	}
	limit := q.Limit
	if limit <= 0 {
		limit = defaultFleetPageLimit
	}
	if limit > maxFleetPageLimit {
		limit = maxFleetPageLimit
	}

	base := s.db.WithContext(ctx).Model(&SandboxStateRow{})
	if q.TenantID != "" {
		base = base.Where("tenant_id = ?", q.TenantID)
	}
	if q.ProjectID != "" {
		base = base.Where("project_id = ?", q.ProjectID)
	}
	if q.Subject != "" {
		base = base.Where("subject = ?", q.Subject)
	}

	// Compute exact summary counts across all matching rows (before cursor/state slice).
	var allForSummary []SandboxStateRow
	if err := base.Session(&gorm.Session{}).
		Select("state", "pause_locked", "unattributed", "cpu_milli", "memory_mb").
		Find(&allForSummary).Error; err != nil {
		return nil, FleetSummary{}, false, err
	}
	var summary FleetSummary
	for _, r := range allForSummary {
		summary.Total++
		if r.State != StateTerminated {
			if r.Unattributed {
				summary.Unattributed++
			}
			if r.PauseLocked {
				summary.PauseLocked++
			}
		}
		switch r.State {
		case StateRunning:
			summary.Running++
			summary.Active++
			summary.AllocatedCPUMil += int64(r.CPUMilli)
			summary.AllocatedMemMB += int64(r.MemoryMB)
		case StatePausing:
			summary.Pausing++
			summary.Active++
			summary.AllocatedCPUMil += int64(r.CPUMilli)
			summary.AllocatedMemMB += int64(r.MemoryMB)
		case StatePaused:
			summary.Paused++
			summary.Active++
		case StateResuming:
			summary.Resuming++
			summary.Active++
			summary.AllocatedCPUMil += int64(r.CPUMilli)
			summary.AllocatedMemMB += int64(r.MemoryMB)
		case StateTerminated:
			summary.Terminated++
		}
	}

	listTx := base.Session(&gorm.Session{})
	if q.State != "" {
		listTx = listTx.Where("state = ?", q.State)
	} else if !q.IncludeTerminated {
		listTx = listTx.Where("state <> ?", StateTerminated)
	}
	if q.AfterSandboxID != "" {
		listTx = listTx.Where("sandbox_id > ?", q.AfterSandboxID)
	}

	var rows []SandboxStateRow
	if err := listTx.Order("sandbox_id ASC").Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, summary, false, err
	}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	return rows, summary, hasMore, nil
}

// ListExpiredHardDeadlineSandboxes returns non-terminated sandboxes whose
// wall-clock hard_deadline_at has passed.
func (s *Store) ListExpiredHardDeadlineSandboxes(ctx context.Context, now time.Time) ([]SandboxStateRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var rows []SandboxStateRow
	err := s.db.WithContext(ctx).
		Where("state <> ? AND hard_deadline_at IS NOT NULL AND hard_deadline_at <= ?", StateTerminated, now.UTC()).
		Order("hard_deadline_at ASC").
		Find(&rows).Error
	return rows, err
}

// ListActiveSandboxes returns all non-terminated sandboxes across the fleet.
func (s *Store) ListActiveSandboxes(ctx context.Context) ([]SandboxStateRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var rows []SandboxStateRow
	err := s.db.WithContext(ctx).
		Where("state <> ?", StateTerminated).
		Order("sandbox_id ASC").
		Find(&rows).Error
	return rows, err
}

// ListPauseLockedUnpausedSandboxes returns pause-locked sandboxes whose state
// still claims active compute (running/resuming/pausing). Those rows need a
// retried pause when the initial PauseLockSandbox pause failed or was cancelled;
// already-paused and terminated locked rows are excluded.
func (s *Store) ListPauseLockedUnpausedSandboxes(ctx context.Context) ([]SandboxStateRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var rows []SandboxStateRow
	err := s.db.WithContext(ctx).
		Where("pause_locked = ? AND state IN ?", true, []string{StateRunning, StateResuming, StatePausing}).
		Order("sandbox_id ASC").
		Find(&rows).Error
	return rows, err
}

// ListActiveSandboxesByTenant returns all non-terminated sandboxes owned by a
// tenant (and optional project).
func (s *Store) ListActiveSandboxesByTenant(ctx context.Context, tenantID, projectID string) ([]SandboxStateRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	tx := s.db.WithContext(ctx).Where("state <> ? AND (tenant_id = ? OR subject = ?)", StateTerminated, tenantID, tenantID)
	if projectID != "" {
		tx = tx.Where("project_id = ?", projectID)
	}
	var rows []SandboxStateRow
	err := tx.Order("sandbox_id ASC").Find(&rows).Error
	return rows, err
}

// --- Enforcement Policies ---

func policyKey(scopeType, scopeID string) string {
	return scopeType + ":" + scopeID
}

func (s *Store) UpsertPolicy(ctx context.Context, row *EnforcementPolicyRow) error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	now := time.Now().UTC()
	row.PolicyKey = policyKey(row.ScopeType, row.ScopeID)
	if row.CreatedAt.IsZero() {
		row.CreatedAt = now
	}
	row.UpdatedAt = now
	return s.db.WithContext(ctx).
		Clauses(clause.OnConflict{UpdateAll: true}).
		Create(row).Error
}

func (s *Store) GetPolicy(ctx context.Context, scopeType, scopeID string) (*EnforcementPolicyRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var row EnforcementPolicyRow
	err := s.db.WithContext(ctx).Where("policy_key = ?", policyKey(scopeType, scopeID)).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	return &row, err
}

func (s *Store) ListPolicies(ctx context.Context, scopeType string) ([]EnforcementPolicyRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	tx := s.db.WithContext(ctx).Model(&EnforcementPolicyRow{})
	if scopeType != "" {
		tx = tx.Where("scope_type = ?", scopeType)
	}
	var rows []EnforcementPolicyRow
	err := tx.Order("policy_key ASC").Find(&rows).Error
	return rows, err
}

func (s *Store) DeletePolicy(ctx context.Context, scopeType, scopeID string) error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	return s.db.WithContext(ctx).Where("policy_key = ?", policyKey(scopeType, scopeID)).Delete(&EnforcementPolicyRow{}).Error
}

func (s *Store) FindActivePoliciesFor(ctx context.Context, sandboxID, tenantID, projectID string, now time.Time) ([]EnforcementPolicyRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	keys := make([]string, 0, 3)
	if sandboxID != "" {
		keys = append(keys, policyKey(ScopeSandbox, sandboxID))
	}
	if tenantID != "" {
		keys = append(keys, policyKey(ScopeTenant, tenantID))
	}
	if projectID != "" {
		keys = append(keys, policyKey(ScopeProject, projectID))
	}
	if len(keys) == 0 {
		return nil, nil
	}
	var rows []EnforcementPolicyRow
	err := s.db.WithContext(ctx).
		Where("policy_key IN ? AND (expires_at IS NULL OR expires_at > ?)", keys, now.UTC()).
		Find(&rows).Error
	return rows, err
}

// --- Durable Webhook Subscriptions ---

func (s *Store) UpsertWebhook(ctx context.Context, row *WebhookSubscriptionRow) error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	now := time.Now().UTC()
	if row.CreatedAt.IsZero() {
		row.CreatedAt = now
	}
	row.UpdatedAt = now
	if row.EventTypesJSON == "" {
		row.EventTypesJSON = "[]"
	}
	if row.HeadersJSON == "" {
		row.HeadersJSON = "{}"
	}
	return s.db.WithContext(ctx).
		Clauses(clause.OnConflict{UpdateAll: true}).
		Create(row).Error
}

func (s *Store) ListWebhooks(ctx context.Context) ([]WebhookSubscriptionRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var rows []WebhookSubscriptionRow
	err := s.db.WithContext(ctx).Order("created_at ASC, id ASC").Find(&rows).Error
	return rows, err
}

func (s *Store) GetWebhook(ctx context.Context, id string) (*WebhookSubscriptionRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("metering store: db is nil")
	}
	var row WebhookSubscriptionRow
	err := s.db.WithContext(ctx).Where("id = ?", id).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrNotFound
	}
	return &row, err
}

func (s *Store) DeleteWebhook(ctx context.Context, id string) error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	return s.db.WithContext(ctx).Where("id = ?", id).Delete(&WebhookSubscriptionRow{}).Error
}

func (s *Store) AdvanceWebhookCursor(ctx context.Context, id string, seq int64, deliveredAt *time.Time, lastErr string) error {
	if s == nil || s.db == nil {
		return errors.New("metering store: db is nil")
	}
	updates := map[string]any{
		"last_error": truncateString(lastErr, 512),
		"updated_at": time.Now().UTC(),
	}
	if seq > 0 {
		updates["last_acked_seq"] = seq
	}
	if deliveredAt != nil {
		ts := deliveredAt.UTC()
		updates["last_delivered_at"] = &ts
	}
	return s.db.WithContext(ctx).Model(&WebhookSubscriptionRow{}).Where("id = ?", id).Updates(updates).Error
}

func truncateString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
