// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/resourcemetrics"
	cubeboxv1 "github.com/tencentcloud/CubeSandbox/pkgs/proto/services/cubebox/v1"
)

const (
	NodeMeteringPath           = "/v1/metering/node"
	defaultMaxConcurrentScans  = 2
	defaultScanTimeout         = 10 * time.Second
)

// SandboxInventoryReader abstracts Cubelet's CubeBox store for unit testing.
type SandboxInventoryReader interface {
	List() []*cubeboxstore.CubeBox
}

// ResourceCacheReader abstracts Cubelet's resourcemetrics.SandboxResourceCache.
type ResourceCacheReader interface {
	ListLatest(scope resourcemetrics.ResourceScope, now time.Time) ([]resourcemetrics.SandboxResourceSnapshot, error)
}

// NetworkIPIndexReader abstracts Cubelet's network plugin sandbox_ip -> sandbox_id lookup.
type NetworkIPIndexReader interface {
	SandboxIPIndex(ctx context.Context) (map[string]string, error)
}

// TrafficCounterSample mirrors cubevs.SandboxTrafficMetrics without requiring
// generated eBPF bindings at compile time.
type TrafficCounterSample struct {
	SandboxIP          string `json:"SandboxIP"`
	IngressPackets     uint64 `json:"IngressPackets"`
	IngressBytes       uint64 `json:"IngressBytes"`
	IngressDropPackets uint64 `json:"IngressDropPackets"`
	IngressDropBytes   uint64 `json:"IngressDropBytes"`
	EgressPackets      uint64 `json:"EgressPackets"`
	EgressBytes        uint64 `json:"EgressBytes"`
	EgressDropPackets  uint64 `json:"EgressDropPackets"`
	EgressDropBytes    uint64 `json:"EgressDropBytes"`
	SNATAllocFailures  uint64 `json:"SNATAllocFailures"`
}

// NetworkTrafficJSONReader is implemented by Cubelet's network plugin.
type NetworkTrafficJSONReader interface {
	SandboxTrafficJSON() ([]byte, error)
}

// CollectorOptions configures a NodeMeteringCollector.
type CollectorOptions struct {
	NodeID              string
	BearerToken         string
	AllowLoopbackNoAuth bool
	ScanTimeout         time.Duration
	MaxConcurrentScans  int
	StorageConfig       StorageProbeConfig

	Inventory          SandboxInventoryReader
	ResourceCache      ResourceCacheReader
	NetworkIndex       NetworkIPIndexReader
	ReadTrafficMetrics func() ([]TrafficCounterSample, error)
	Now                func() time.Time
}

// NodeMeteringCollector serves GET /v1/metering/node with point-in-time
// compute, physical storage, and sandbox-attributed network telemetry.
type NodeMeteringCollector struct {
	opts CollectorOptions
	sem  chan struct{}
	mu   sync.Mutex
}

func NewNodeMeteringCollector(opts CollectorOptions) *NodeMeteringCollector {
	if opts.ScanTimeout <= 0 {
		opts.ScanTimeout = defaultScanTimeout
	}
	if opts.MaxConcurrentScans <= 0 {
		opts.MaxConcurrentScans = defaultMaxConcurrentScans
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &NodeMeteringCollector{
		opts: opts,
		sem:  make(chan struct{}, opts.MaxConcurrentScans),
	}
}

func (c *NodeMeteringCollector) Collect(ctx context.Context) NodeMeteringSnapshot {
	now := c.opts.Now().UTC()
	scanCtx, cancel := context.WithTimeout(ctx, c.opts.ScanTimeout)
	defer cancel()

	snap := NodeMeteringSnapshot{
		SchemaVersion:      SchemaVersionV1,
		NodeID:             c.opts.NodeID,
		CollectedAt:        now,
		InventoryAvailable: c.opts.Inventory != nil,
		Compute:            c.collectCompute(now),
		Storage:       ScanNodeStorage(scanCtx, c.opts.StorageConfig),
		Network:       c.collectNetwork(scanCtx),
	}
	return snap
}

// isInternalTemplateBuildSandbox identifies transient template-build microVMs
// launched directly on Cubelet (e.g. "tpl-<template-id>_0") so they are never
// reported as unattributed customer sandboxes.
func isInternalTemplateBuildSandbox(sandboxID string, labels map[string]string) bool {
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
	if labels != nil {
		if strings.EqualFold(strings.TrimSpace(labels["cube.template.build"]), "true") ||
			strings.EqualFold(strings.TrimSpace(labels["corevelos.internal"]), "true") {
			return true
		}
	}
	return false
}

func (c *NodeMeteringCollector) collectCompute(now time.Time) []SandboxComputeMetrics {
	byID := make(map[string]*SandboxComputeMetrics)

	if c.opts.Inventory != nil {
		for _, cb := range c.opts.Inventory.List() {
			if cb == nil {
				continue
			}
			sid := cb.SandboxID
			if sid == "" {
				sid = cb.ID
			}
			if sid == "" || isInternalTemplateBuildSandbox(sid, cb.Labels) {
				continue
			}
			entry := &SandboxComputeMetrics{
				SandboxID: sid,
				State:     deriveCubeBoxState(cb),
				Labels:    sanitizeLabels(cb.Labels),
			}
			byID[sid] = entry
		}
	}

	if c.opts.ResourceCache != nil {
		if latestList, err := c.opts.ResourceCache.ListLatest(resourcemetrics.ResourceScopeAll, now); err == nil {
			for _, item := range latestList {
				if isInternalTemplateBuildSandbox(item.SandboxID, nil) {
					continue
				}
				entry, ok := byID[item.SandboxID]
				if !ok {
					entry = &SandboxComputeMetrics{
						SandboxID: item.SandboxID,
						State:     "running",
					}
					byID[item.SandboxID] = entry
				}
				if item.HostSandbox != nil {
					hs := item.HostSandbox
					m := &HostSandboxComputeMetrics{
						Availability: string(hs.Availability),
						CollectedAt:  hs.CollectedAt.UTC(),
					}
					if hs.Snapshot != nil {
						s := hs.Snapshot
						m.CPUUsageTotalNS = s.CPUUsageTotalNS
						m.CPUUserTotalNS = s.CPUUserTotalNS
						m.CPUSystemTotalNS = s.CPUSystemTotalNS
						m.CPUThrottledTotalNS = s.CPUThrottledTotalNS
						m.CPUPeriodsTotal = s.CPUPeriodsTotal
						m.CPUThrottledPeriodsTotal = s.CPUThrottledPeriodsTotal
						if !s.CPULimitUnlimited && s.CPULimitPeriodUS > 0 && s.CPULimitQuotaUS > 0 {
							milli := int64((s.CPULimitQuotaUS * 1000) / s.CPULimitPeriodUS)
							m.CPULimitMillicores = &milli
						}
						m.MemoryCurrentBytes = s.MemoryCurrentBytes
						m.MemoryLimitBytes = s.MemoryLimitBytes
						m.MemoryLimitUnlimited = s.MemoryLimitUnlimited
						m.MemoryFailuresTotal = s.MemoryFailuresTotal
					}
					entry.HostSandbox = m
				}
				if item.GuestWorkload != nil {
					gw := item.GuestWorkload
					m := &GuestWorkloadComputeMetrics{
						ContainerID:          gw.Workload.ContainerID,
						Availability:         string(gw.Availability),
						CumulativeAvailable:  gw.CumulativeAvailable,
						CollectedAt:          gw.CollectedAt.UTC(),
						EpochGeneration:      gw.EpochGeneration,
						CPULimitMillicores:   gw.CPULimitMillicores,
						MemoryCurrentBytes:   gw.MemoryCurrentBytes,
						MemoryPeakBytes:      gw.MemoryPeakBytes,
						MemoryLimitBytes:     gw.MemoryLimitBytes,
						MemoryLimitUnlimited: gw.MemoryLimitUnlimited,
					}
					if !gw.EpochStartedAt.IsZero() {
						ts := gw.EpochStartedAt.UTC()
						m.EpochStartedAt = &ts
					}
					if gw.Snapshot != nil {
						cnt := gw.Snapshot.Counters
						m.CPUUsageTotalNS = cnt.CPUUsageTotalNS
						m.CPUUserTotalNS = cnt.CPUUserTotalNS
						m.CPUSystemTotalNS = cnt.CPUSystemTotalNS
						m.CPUThrottledTotalNS = cnt.CPUThrottledTotalNS
						m.CPUPeriodsTotal = cnt.CPUPeriodsTotal
						m.CPUThrottledPeriodsTotal = cnt.CPUThrottledPeriodsTotal
						m.MemoryFailuresTotal = cnt.MemoryFailuresTotal
						if gw.Snapshot.MemoryPeakBytes > m.MemoryPeakBytes {
							m.MemoryPeakBytes = gw.Snapshot.MemoryPeakBytes
						}
					}
					entry.GuestWorkload = m
				}
			}
		}
	}

	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	result := make([]SandboxComputeMetrics, 0, len(ids))
	for _, id := range ids {
		result = append(result, *byID[id])
	}
	return result
}

func (c *NodeMeteringCollector) collectNetwork(ctx context.Context) NodeNetworkMetrics {
	if c.opts.ReadTrafficMetrics == nil {
		return NodeNetworkMetrics{Status: NetworkStatusUnavailable, Error: "traffic metrics reader not configured"}
	}
	traffic, err := c.opts.ReadTrafficMetrics()
	if err != nil {
		return NodeNetworkMetrics{Status: NetworkStatusUnavailable, Error: err.Error()}
	}

	// Build sandbox_ip -> sandbox_id index from both NetworkController and CubeBox inventory.
	ipToSandbox := make(map[string]string)
	if c.opts.Inventory != nil {
		for _, cb := range c.opts.Inventory.List() {
			if cb == nil || cb.IP == "" {
				continue
			}
			sid := cb.SandboxID
			if sid == "" {
				sid = cb.ID
			}
			if sid != "" {
				ipToSandbox[cb.IP] = sid
			}
		}
	}
	if c.opts.NetworkIndex != nil {
		if idx, idxErr := c.opts.NetworkIndex.SandboxIPIndex(ctx); idxErr == nil {
			for ip, sid := range idx {
				ipToSandbox[ip] = sid
			}
		}
	}

	items := make([]SandboxNetworkUsage, 0, len(traffic))
	for _, t := range traffic {
		sid := ipToSandbox[t.SandboxIP]
		items = append(items, SandboxNetworkUsage{
			SandboxID:          sid,
			SandboxIP:          t.SandboxIP,
			Unattributed:       sid == "",
			IngressBytes:       t.IngressBytes,
			EgressBytes:        t.EgressBytes,
			IngressPackets:     t.IngressPackets,
			EgressPackets:      t.EgressPackets,
			IngressDropBytes:   t.IngressDropBytes,
			EgressDropBytes:    t.EgressDropBytes,
			IngressDropPackets: t.IngressDropPackets,
			EgressDropPackets:  t.EgressDropPackets,
			SNATAllocFailures:  t.SNATAllocFailures,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].SandboxID != items[j].SandboxID {
			return items[i].SandboxID < items[j].SandboxID
		}
		return items[i].SandboxIP < items[j].SandboxIP
	})
	return NodeNetworkMetrics{
		Status:    NetworkStatusAvailable,
		Sandboxes: items,
	}
}

func (c *NodeMeteringCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !c.authorizeRequest(r) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	default:
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many concurrent metering scans", http.StatusServiceUnavailable)
		return
	}

	snap := c.Collect(r.Context())
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(snap)
}

func (c *NodeMeteringCollector) authorizeRequest(r *http.Request) bool {
	token := strings.TrimSpace(c.opts.BearerToken)
	if token != "" {
		auth := r.Header.Get("Authorization")
		if strings.HasPrefix(auth, "Bearer ") {
			provided := strings.TrimPrefix(auth, "Bearer ")
			if subtle.ConstantTimeCompare([]byte(provided), []byte(token)) == 1 {
				return true
			}
		}
		if c.opts.AllowLoopbackNoAuth && isLoopbackRequest(r) && auth == "" {
			return true
		}
		return false
	}
	// When no bearer token is configured, restrict to loopback clients so
	// Cubelet's wildcard HTTP listener does not leak tenant telemetry publicly.
	return isLoopbackRequest(r)
}

func isLoopbackRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

func currentCubeBoxState(cb *cubeboxstore.CubeBox) (cubeboxv1.ContainerState, bool) {
	if cb == nil {
		return cubeboxv1.ContainerState_CONTAINER_UNKNOWN, false
	}
	if cb.ContainersMap != nil {
		id := cb.FirstContainerName
		if id == "" {
			id = cb.ID
		}
		if ctr, err := cb.ContainersMap.Get(id); err == nil && ctr != nil && ctr.Status != nil {
			return ctr.Status.Get().State(), true
		}
	}
	if cb.Status != nil {
		return cb.Status.Get().State(), true
	}
	return cubeboxv1.ContainerState_CONTAINER_UNKNOWN, false
}

func deriveCubeBoxState(cb *cubeboxstore.CubeBox) string {
	if cb == nil {
		return "unknown"
	}
	if cb.DeletedTime != nil && !cb.DeletedTime.IsZero() {
		return "terminated"
	}
	if state, ok := currentCubeBoxState(cb); ok {
		switch state {
		case cubeboxv1.ContainerState_CONTAINER_PAUSED:
			return "paused"
		case cubeboxv1.ContainerState_CONTAINER_PAUSING:
			return "pausing"
		case cubeboxv1.ContainerState_CONTAINER_EXITED:
			return "terminated"
		case cubeboxv1.ContainerState_CONTAINER_RUNNING:
			return "running"
		case cubeboxv1.ContainerState_CONTAINER_CREATED:
			if cb.RestartState != "" {
				return strings.ToLower(cb.RestartState)
			}
			return "running"
		}
	}
	if cb.RestartState != "" {
		return strings.ToLower(cb.RestartState)
	}
	return "running"
}

func sanitizeLabels(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if strings.HasPrefix(k, "cube.master.") || k == "host-mount" {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
