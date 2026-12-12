// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"
)

// NodeTelemetryFetcher fetches a point-in-time NodeMeteringSnapshot from a compute node.
type NodeTelemetryFetcher interface {
	FetchNode(ctx context.Context, target NodeTarget) (NodeMeteringSnapshot, error)
}

// HTTPNodeFetcher queries Cubelet's GET /v1/metering/node endpoint.
type HTTPNodeFetcher struct {
	client *http.Client
	token  string
}

func NewHTTPNodeFetcher(timeout time.Duration, bearerToken string) *HTTPNodeFetcher {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &HTTPNodeFetcher{
		client: &http.Client{Timeout: timeout},
		token:  bearerToken,
	}
}

func (f *HTTPNodeFetcher) FetchNode(ctx context.Context, target NodeTarget) (NodeMeteringSnapshot, error) {
	port := target.HTTPPort
	if port <= 0 {
		port = 9998
	}
	url := fmt.Sprintf("http://%s/v1/metering/node", net.JoinHostPort(target.NodeIP, strconv.Itoa(port)))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return NodeMeteringSnapshot{}, err
	}
	if f.token != "" {
		req.Header.Set("Authorization", "Bearer "+f.token)
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return NodeMeteringSnapshot{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return NodeMeteringSnapshot{}, fmt.Errorf("node %s returned HTTP %d", target.NodeID, resp.StatusCode)
	}
	var snap NodeMeteringSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		return NodeMeteringSnapshot{}, fmt.Errorf("decode node %s metering payload: %w", target.NodeID, err)
	}
	if snap.NodeID == "" {
		snap.NodeID = target.NodeID
	}
	return snap, nil
}

// absentReconcileGracePeriod avoids terminating freshly created sandboxes
// before their CubeBox entry appears on a compute node.
const (
	absentReconcileGracePeriod = 60 * time.Second
	absentSweepsBeforeReap     = 2
)

// CollectAllNodesOnce polls every registered compute node, updates in-memory
// telemetry caches, computes epoch-aware compute & network deltas, reconciles
// state-aware storage (never double-counting stale pause images), emits
// idempotent CloudEvents usage records, and reconciles zombie/drifted sandboxes
// on nodes whose authoritative inventory was verified this sweep.
func (s *Service) CollectAllNodesOnce(ctx context.Context) error {
	if s == nil || s.store == nil || s.opts.Operator == nil || s.opts.NodeFetcher == nil {
		return nil
	}
	nodes, err := s.opts.Operator.ListNodes(ctx)
	if err != nil {
		return err
	}
	observedAnywhere := make(map[string]struct{})
	// verifiedNodes holds NodeID and NodeIP keys of nodes that answered this
	// sweep with an authoritative CubeBox inventory. Absent-sandbox reaping is
	// scoped to these nodes only, so an unreachable node, a node missing from
	// the node cache, or an older Cubelet without inventory can never cause a
	// live sandbox to be marked terminated.
	verifiedNodes := make(map[string]struct{})
	for _, target := range nodes {
		if target.NodeIP == "" {
			continue
		}
		snap, fetchErr := s.opts.NodeFetcher.FetchNode(ctx, target)
		if fetchErr != nil {
			s.mu.Lock()
			s.blindNodes[target.NodeID] = fetchErr.Error()
			s.mu.Unlock()
			continue
		}
		for _, c := range snap.Compute {
			if c.SandboxID != "" && c.State != "terminated" {
				observedAnywhere[c.SandboxID] = struct{}{}
			}
		}
		for sid := range snap.Storage.PauseImages {
			if sid != "" {
				observedAnywhere[sid] = struct{}{}
			}
		}
		if err := s.IngestNodeSnapshot(ctx, target.NodeID, target.NodeIP, snap); err != nil {
			continue
		}
		if snap.InventoryAvailable {
			if target.NodeID != "" {
				verifiedNodes[target.NodeID] = struct{}{}
			}
			verifiedNodes[target.NodeIP] = struct{}{}
		}
	}
	s.reconcileAbsentSandboxes(ctx, observedAnywhere, verifiedNodes, s.now().UTC())
	return nil
}

// reconcileAbsentSandboxes self-heals stale sandbox state rows:
//   - Pre-existing internal template-build VMs (`tpl-*_0`) are marked terminated
//     immediately without emitting customer billing events.
//   - Active running/pausing/resuming sandboxes whose node was verified this
//     sweep, that are absent from every node's inventory for
//     `absentSweepsBeforeReap` consecutive verified sweeps (and older than
//     `absentReconcileGracePeriod`), are closed via RecordTerminate so zombies
//     never linger in fleet telemetry or control-plane usage intervals.
func (s *Service) reconcileAbsentSandboxes(ctx context.Context, observedAnywhere, verifiedNodes map[string]struct{}, now time.Time) {
	activeRows, err := s.store.ListActiveSandboxes(ctx)
	if err != nil {
		return
	}
	activeIDs := make(map[string]struct{}, len(activeRows))
	for _, row := range activeRows {
		activeIDs[row.SandboxID] = struct{}{}

		// Clean up any historical internal template-build zombie rows silently.
		if IsInternalTemplateBuildSandbox(row.SandboxID, nil) {
			termAt := now
			row.State = StateTerminated
			row.TerminatedAt = &termAt
			row.LastTransitionAt = termAt
			row.TerminationReason = "internal_template_build_cleanup"
			row.PauseLocked = false
			row.PauseLockReason = ""
			_ = s.store.UpsertSandboxState(ctx, &row)
			s.mu.Lock()
			delete(s.absentSweepCount, row.SandboxID)
			delete(s.computePrev, row.SandboxID)
			delete(s.networkPrev, row.SandboxID)
			s.mu.Unlock()
			continue
		}

		if _, seen := observedAnywhere[row.SandboxID]; seen {
			s.mu.Lock()
			delete(s.absentSweepCount, row.SandboxID)
			s.mu.Unlock()
			continue
		}

		// Paused sandboxes may be offloaded to remote/S3 snapshot storage without a
		// local node entry; only reap running/pausing/resuming rows that disappeared.
		if row.State != StateRunning && row.State != StatePausing && row.State != StateResuming {
			continue
		}
		_, nodeByID := verifiedNodes[row.NodeID]
		_, nodeByIP := verifiedNodes[row.NodeIP]
		if (row.NodeID == "" || !nodeByID) && (row.NodeIP == "" || !nodeByIP) {
			// Owning node unknown or not verified this sweep: no evidence of
			// absence, so restart the consecutive-miss count.
			s.mu.Lock()
			delete(s.absentSweepCount, row.SandboxID)
			s.mu.Unlock()
			continue
		}
		if now.Sub(row.CreatedAt.UTC()) < absentReconcileGracePeriod ||
			now.Sub(row.LastTransitionAt.UTC()) < absentReconcileGracePeriod {
			continue
		}

		s.mu.Lock()
		s.absentSweepCount[row.SandboxID]++
		misses := s.absentSweepCount[row.SandboxID]
		s.mu.Unlock()

		if misses >= absentSweepsBeforeReap {
			_ = s.RecordTerminate(ctx, row.SandboxID, "reconciled_absent", now)
		}
	}

	// Prune counters for sandboxes no longer active.
	s.mu.Lock()
	for sid := range s.absentSweepCount {
		if _, stillActive := activeIDs[sid]; !stillActive {
			delete(s.absentSweepCount, sid)
		}
	}
	s.mu.Unlock()
}

// IngestNodeSnapshot processes a single node telemetry snapshot, updating cache
// state and emitting idempotent compute, storage, and network usage CloudEvents.
func (s *Service) IngestNodeSnapshot(ctx context.Context, nodeID, nodeIP string, snap NodeMeteringSnapshot) error {
	if s == nil || s.store == nil {
		return nil
	}
	now := snap.CollectedAt
	if now.IsZero() {
		now = s.now().UTC()
	} else {
		now = now.UTC()
	}
	if nodeID == "" {
		nodeID = snap.NodeID
	}

	s.mu.Lock()
	s.nodeSnaps[nodeID] = cachedNodeSnapshot{
		NodeID:   nodeID,
		NodeIP:   nodeIP,
		Snapshot: snap,
		Fetched:  now,
	}
	if snap.Storage.Status == StorageStatusBlind {
		s.blindNodes[nodeID] = defaultReason(snap.Storage.Error, "storage probe blind")
	} else {
		delete(s.blindNodes, nodeID)
	}
	s.mu.Unlock()

	// 1. Process compute & memory telemetry with epoch-aware delta tracking.
	for _, c := range snap.Compute {
		if IsInternalTemplateBuildSandbox(c.SandboxID, c.Labels) {
			continue
		}
		row, err := s.loadSandboxForTelemetry(ctx, c.SandboxID, c.State, c.Labels, nodeID, nodeIP, now)
		if err != nil {
			continue
		}
		// Reconcile explicit Cubelet lifecycle state transitions that bypassed
		// CubeMaster hooks (e.g. direct Cubelet pause/reap or missed RPC callback).
		if c.State == "terminated" && row.State != StateTerminated {
			_ = s.RecordTerminate(ctx, row.SandboxID, "reconciled_node_state", now)
			continue
		}
		if c.State == "paused" && (row.State == StateRunning || row.State == StatePausing) {
			_ = s.RecordPause(ctx, row.SandboxID, "reconciled_node_state", now)
			continue
		}
		if row.State == StatePaused || row.State == StateTerminated || c.State == "paused" || c.State == "terminated" {
			continue
		}
		s.emitComputeUsageEvent(ctx, row, c, now)
	}

	// 2. Process physical storage telemetry (only if storage is NOT blind!).
	if snap.Storage.Status != StorageStatusBlind {
		for sid, sbStorage := range snap.Storage.Sandboxes {
			row, err := s.store.GetSandboxState(ctx, sid)
			if err != nil || row.State == StateTerminated {
				continue
			}
			var pi *PauseImageUsage
			if row.State == StatePaused {
				if p, ok := snap.Storage.PauseImages[sid]; ok {
					cp := p
					pi = &cp
				}
			}
			s.emitStorageUsageEvent(ctx, *row, &sbStorage, pi, now)
		}
		// Paused sandboxes may have NO entry in snap.Storage.Sandboxes (because
		// Cube moves their rootfs into pause-snapshots on pause). Emit storage
		// usage from PauseImages ONLY for sandboxes in StatePaused!
		for sid, pi := range snap.Storage.PauseImages {
			if _, alreadyHandled := snap.Storage.Sandboxes[sid]; alreadyHandled {
				continue
			}
			row, err := s.store.GetSandboxState(ctx, sid)
			if err != nil || row.State != StatePaused {
				continue
			}
			cp := pi
			s.emitStorageUsageEvent(ctx, *row, nil, &cp, now)
		}
	}

	// 3. Process attributed network / egress counters.
	if snap.Network.Status == NetworkStatusAvailable {
		for _, netItem := range snap.Network.Sandboxes {
			if netItem.SandboxID == "" || netItem.Unattributed {
				continue
			}
			row, err := s.store.GetSandboxState(ctx, netItem.SandboxID)
			if err != nil || row.State == StateTerminated {
				continue
			}
			s.emitNetworkUsageEvent(ctx, *row, netItem, now)
		}
	}
	return nil
}

func (s *Service) loadSandboxForTelemetry(ctx context.Context, sandboxID, observedState string, labels map[string]string, nodeID, nodeIP string, now time.Time) (SandboxStateRow, error) {
	row, err := s.store.GetSandboxState(ctx, sandboxID)
	if err == nil {
		return *row, nil
	}
	// Discovered a live sandbox not yet in state table (e.g. pre-existing before upgrade):
	// extract attribution from Cubelet labels so usage is never silently lost!
	attr := ExtractAttribution(labels)
	metaBytes, _ := json.Marshal(labels)
	if len(metaBytes) == 0 || string(metaBytes) == "null" {
		metaBytes = []byte("{}")
	}
	state := StateRunning
	switch observedState {
	case "paused":
		state = StatePaused
	case "pausing":
		state = StatePausing
	case "terminated":
		state = StateTerminated
	}
	discovered := SandboxStateRow{
		SandboxID:        sandboxID,
		Subject:          attr.Subject,
		TenantID:         attr.TenantID,
		ProjectID:        attr.ProjectID,
		Unattributed:     attr.Unattributed,
		NodeID:           nodeID,
		NodeIP:           nodeIP,
		State:            state,
		CreatedAt:        now,
		StartedAt:        now,
		LastTransitionAt: now,
		MetadataJSON:     string(metaBytes),
	}
	_ = s.store.UpsertSandboxState(ctx, &discovered)
	return discovered, nil
}

func (s *Service) emitComputeUsageEvent(ctx context.Context, row SandboxStateRow, c SandboxComputeMetrics, now time.Time) {
	s.mu.Lock()
	prev, hadPrev := s.computePrev[row.SandboxID]
	if !hadPrev && row.LastComputeSampledAt != nil && !row.LastComputeSampledAt.IsZero() {
		// Hydrate from persisted durable cursor after a CubeMaster restart so we
		// never re-bill from StartedAt.
		prev = computeDeltaCursor{
			HostCPUUsageNS:  row.LastHostCPUUsageNS,
			HasHost:         row.HasHostCPUCursor,
			GuestEpochGen:   row.LastGuestEpochGen,
			GuestCPUUsageNS: row.LastGuestCPUUsageNS,
			HasGuest:        row.HasGuestCPUCursor,
			SampledAt:       row.LastComputeSampledAt.UTC(),
		}
		if row.LastGuestEpochStartedAt != nil {
			prev.GuestEpochStartedAt = row.LastGuestEpochStartedAt.UTC()
		}
		hadPrev = true
	}

	// Baseline starts at the latest of StartedAt, ResumedAt, and any prior cursor
	// so paused duration is NEVER billed as compute.
	windowStart := row.StartedAt.UTC()
	if row.ResumedAt != nil && row.ResumedAt.UTC().After(windowStart) {
		windowStart = row.ResumedAt.UTC()
	}
	if hadPrev && !prev.SampledAt.IsZero() && prev.SampledAt.UTC().After(windowStart) {
		windowStart = prev.SampledAt.UTC()
	}

	// Guard against backward clock skew / NTP step: never advance cursor backwards.
	if now.Before(windowStart) {
		s.mu.Unlock()
		return
	}

	next := prev
	next.SampledAt = now

	var hostDeltaNS uint64
	var hostReset bool
	if c.HostSandbox != nil && c.HostSandbox.Availability == "available" {
		if prev.HasHost {
			if c.HostSandbox.CPUUsageTotalNS >= prev.HostCPUUsageNS {
				hostDeltaNS = c.HostSandbox.CPUUsageTotalNS - prev.HostCPUUsageNS
			} else {
				hostDeltaNS = c.HostSandbox.CPUUsageTotalNS
				hostReset = true
			}
		} else {
			hostDeltaNS = c.HostSandbox.CPUUsageTotalNS
		}
		next.HostCPUUsageNS = c.HostSandbox.CPUUsageTotalNS
		next.HasHost = true
	}

	var guestDeltaNS uint64
	var guestEpochChanged bool
	if c.GuestWorkload != nil && c.GuestWorkload.Availability == "available" && c.GuestWorkload.CumulativeAvailable {
		epochStart := time.Time{}
		if c.GuestWorkload.EpochStartedAt != nil {
			epochStart = c.GuestWorkload.EpochStartedAt.UTC()
		}
		sameEpoch := prev.HasGuest &&
			prev.GuestEpochGen == c.GuestWorkload.EpochGeneration &&
			prev.GuestEpochStartedAt.Equal(epochStart)

		if sameEpoch && c.GuestWorkload.CPUUsageTotalNS >= prev.GuestCPUUsageNS {
			guestDeltaNS = c.GuestWorkload.CPUUsageTotalNS - prev.GuestCPUUsageNS
		} else {
			guestDeltaNS = c.GuestWorkload.CPUUsageTotalNS
			if prev.HasGuest {
				guestEpochChanged = true
			}
		}
		next.GuestEpochGen = c.GuestWorkload.EpochGeneration
		next.GuestEpochStartedAt = epochStart
		next.GuestCPUUsageNS = c.GuestWorkload.CPUUsageTotalNS
		next.HasGuest = true
	}

	s.computePrev[row.SandboxID] = next
	s.mu.Unlock()

	_ = s.store.UpdateComputeCursor(ctx, row.SandboxID, next)

	windowSeconds := now.Sub(windowStart).Seconds()
	if windowSeconds < 0 {
		windowSeconds = 0
	}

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
		"host_counter_reset":  hostReset,
		"guest_epoch_changed": guestEpochChanged,
	}
	if c.HostSandbox != nil {
		data["host_sandbox"] = map[string]any{
			"availability":         c.HostSandbox.Availability,
			"cpu_usage_delta_ns":   hostDeltaNS,
			"cpu_usage_total_ns":   c.HostSandbox.CPUUsageTotalNS,
			"memory_current_bytes": c.HostSandbox.MemoryCurrentBytes,
			"memory_limit_bytes":   c.HostSandbox.MemoryLimitBytes,
		}
	}
	if c.GuestWorkload != nil {
		data["guest_workload"] = map[string]any{
			"availability":         c.GuestWorkload.Availability,
			"cumulative_available": c.GuestWorkload.CumulativeAvailable,
			"epoch_generation":     c.GuestWorkload.EpochGeneration,
			"epoch_started_at":     c.GuestWorkload.EpochStartedAt,
			"cpu_usage_delta_ns":   guestDeltaNS,
			"cpu_usage_total_ns":   c.GuestWorkload.CPUUsageTotalNS,
			"memory_current_bytes": c.GuestWorkload.MemoryCurrentBytes,
			"memory_peak_bytes":    c.GuestWorkload.MemoryPeakBytes,
			"memory_limit_bytes":   c.GuestWorkload.MemoryLimitBytes,
		}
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

func (s *Service) emitStorageUsageEvent(ctx context.Context, row SandboxStateRow, sbStorage *SandboxStorageUsage, pi *PauseImageUsage, now time.Time) {
	windowStart := row.StartedAt.UTC()
	if row.LastStorageSampledAt != nil && !row.LastStorageSampledAt.IsZero() && row.LastStorageSampledAt.UTC().After(windowStart) {
		windowStart = row.LastStorageSampledAt.UTC()
	}
	if now.Before(windowStart) {
		return
	}
	windowSeconds := now.Sub(windowStart).Seconds()
	_ = s.store.UpdateStorageCursor(ctx, row.SandboxID, now)

	view := composeSandboxStorageView(row, sbStorage, pi)
	data := map[string]any{
		"sandbox_id":                  row.SandboxID,
		"state":                       row.State,
		"basis":                       view.Basis,
		"window_start":                windowStart.UTC().Format(time.RFC3339Nano),
		"window_end":                  now.UTC().Format(time.RFC3339Nano),
		"window_seconds":              windowSeconds,
		"allocated_bytes":             view.AllocatedBytes,
		"measured_rootfs_bytes":       view.MeasuredRootfsBytes,
		"measured_exclusive_bytes":    view.MeasuredExclusiveBytes,
		"measured_shared_bytes":       view.MeasuredSharedBytes,
		"measured_memory_image_bytes": view.MeasuredMemoryImageBytes,
		"active_pause_image_bytes":    view.ActivePauseImageBytes,
		"pause_image_snapshot_id":     view.PauseImageSnapshotID,
		"total_billable_bytes":        view.TotalBillableBytes,
		"unattributed":                row.Unattributed,
	}
	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildUsageEventID("storage", row.SandboxID, windowStart, now),
		Source:        s.opts.Source,
		Type:          TypeUsageStorage,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: row.SandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", row.SandboxID)
}

func (s *Service) emitNetworkUsageEvent(ctx context.Context, row SandboxStateRow, netUsage SandboxNetworkUsage, now time.Time) {
	s.mu.Lock()
	prev, hadPrev := s.networkPrev[row.SandboxID]
	if !hadPrev && row.HasNetworkCursor {
		prev = networkDeltaCursor{
			IngressBytes: row.LastNetworkIngressBytes,
			EgressBytes:  row.LastNetworkEgressBytes,
		}
		if row.LastNetworkSampledAt != nil {
			prev.SampledAt = row.LastNetworkSampledAt.UTC()
		}
		hadPrev = true
	}
	windowStart := row.StartedAt.UTC()
	if row.ResumedAt != nil && row.ResumedAt.UTC().After(windowStart) {
		windowStart = row.ResumedAt.UTC()
	}
	if hadPrev && !prev.SampledAt.IsZero() && prev.SampledAt.UTC().After(windowStart) {
		windowStart = prev.SampledAt.UTC()
	}
	if now.Before(windowStart) {
		s.mu.Unlock()
		return
	}

	var ingressDelta, egressDelta uint64
	if hadPrev {
		if netUsage.IngressBytes >= prev.IngressBytes {
			ingressDelta = netUsage.IngressBytes - prev.IngressBytes
		} else {
			ingressDelta = netUsage.IngressBytes
		}
		if netUsage.EgressBytes >= prev.EgressBytes {
			egressDelta = netUsage.EgressBytes - prev.EgressBytes
		} else {
			egressDelta = netUsage.EgressBytes
		}
	} else {
		ingressDelta = netUsage.IngressBytes
		egressDelta = netUsage.EgressBytes
	}
	next := networkDeltaCursor{
		IngressBytes: netUsage.IngressBytes,
		EgressBytes:  netUsage.EgressBytes,
		SampledAt:    now,
	}
	s.networkPrev[row.SandboxID] = next
	s.mu.Unlock()

	_ = s.store.UpdateNetworkCursor(ctx, row.SandboxID, next)

	data := map[string]any{
		"sandbox_id":          row.SandboxID,
		"sandbox_ip":          netUsage.SandboxIP,
		"window_start":        windowStart.UTC().Format(time.RFC3339Nano),
		"window_end":          now.UTC().Format(time.RFC3339Nano),
		"ingress_bytes_delta": ingressDelta,
		"egress_bytes_delta":  egressDelta,
		"ingress_bytes_total": netUsage.IngressBytes,
		"egress_bytes_total":  netUsage.EgressBytes,
		"ingress_drop_bytes":  netUsage.IngressDropBytes,
		"egress_drop_bytes":   netUsage.EgressDropBytes,
		"unattributed":        row.Unattributed,
	}
	_, _, _ = s.store.AppendEvent(ctx, CloudEvent{
		ID:            BuildUsageEventID("network", row.SandboxID, windowStart, now),
		Source:        s.opts.Source,
		Type:          TypeUsageNetwork,
		Subject:       row.Subject,
		Time:          now,
		CubeSandboxID: row.SandboxID,
		CubeTenantID:  row.TenantID,
		CubeProjectID: row.ProjectID,
		Data:          data,
	}, "sandbox", row.SandboxID)
}
