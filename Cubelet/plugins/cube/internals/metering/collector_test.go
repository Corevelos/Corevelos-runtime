// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/resourcemetrics"
)

type fakeInventory struct {
	boxes []*cubeboxstore.CubeBox
}

func (f fakeInventory) List() []*cubeboxstore.CubeBox { return f.boxes }

type fakeResourceCache struct {
	snaps []resourcemetrics.SandboxResourceSnapshot
}

func (f fakeResourceCache) ListLatest(_ resourcemetrics.ResourceScope, _ time.Time) ([]resourcemetrics.SandboxResourceSnapshot, error) {
	return f.snaps, nil
}

type fakeNetworkIndex struct {
	m map[string]string
}

func (f fakeNetworkIndex) SandboxIPIndex(_ context.Context) (map[string]string, error) {
	return f.m, nil
}

func TestNodeMeteringCollector_ComputeNetworkAuthAndConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	epochStart := now.Add(-10 * time.Minute)
	cpuLimit := int64(2000)

	tmp := t.TempDir()
	writeSizedFile(t, tmp+"/tpl-base-rootfs/sb-sbx1-rootfs-gen0", 64*1024)

	collector := NewNodeMeteringCollector(CollectorOptions{
		NodeID:              "node-1",
		BearerToken:         "super-secret-metering-token-32bytes",
		AllowLoopbackNoAuth: false,
		StorageConfig: StorageProbeConfig{
			Backend:     "xfs",
			ObjectsRoot: tmp,
		},
		Inventory: fakeInventory{
			boxes: []*cubeboxstore.CubeBox{
				{
					Metadata: cubeboxstore.Metadata{
						ID:        "sbx1",
						SandboxID: "sbx1",
						Labels: map[string]string{
							"corevelos.owner": "user-42",
							"cube.master.x":   "internal-hidden",
						},
					},
					IP: "192.168.0.10",
				},
			},
		},
		ResourceCache: fakeResourceCache{
			snaps: []resourcemetrics.SandboxResourceSnapshot{
				{
					SandboxID: "sbx1",
					QueriedAt: now,
					HostSandbox: &resourcemetrics.HostSandboxLatest{
						SandboxID:    "sbx1",
						CollectedAt:  now,
						Availability: resourcemetrics.HostSandboxAvailable,
						Snapshot: &resourcemetrics.HostSandboxSnapshot{
							CPUUsageTotalNS:    5_000_000_000,
							MemoryCurrentBytes: 128 * 1024 * 1024,
							MemoryLimitBytes:   512 * 1024 * 1024,
							CPULimitQuotaUS:    200_000,
							CPULimitPeriodUS:   100_000,
						},
					},
					GuestWorkload: &resourcemetrics.GuestWorkloadLatest{
						Workload:            resourcemetrics.WorkloadRef{SandboxID: "sbx1", ContainerID: "sbx1"},
						EpochGeneration:     2,
						EpochStartedAt:      epochStart,
						CollectedAt:         now,
						Availability:        resourcemetrics.GuestWorkloadAvailable,
						CumulativeAvailable: true,
						CPULimitMillicores:  &cpuLimit,
						MemoryCurrentBytes:  96 * 1024 * 1024,
						MemoryPeakBytes:     210 * 1024 * 1024,
						MemoryLimitBytes:    512 * 1024 * 1024,
						Snapshot: &resourcemetrics.GuestWorkloadSnapshot{
							Counters: resourcemetrics.GuestWorkloadCounters{
								CPUUsageTotalNS: 3_500_000_000,
							},
							MemoryPeakBytes: 210 * 1024 * 1024,
						},
					},
				},
			},
		},
		NetworkIndex: fakeNetworkIndex{m: map[string]string{"192.168.0.10": "sbx1"}},
		ReadTrafficMetrics: func() ([]TrafficCounterSample, error) {
			return []TrafficCounterSample{
				{SandboxIP: "192.168.0.10", IngressBytes: 1000, EgressBytes: 4500},
				{SandboxIP: "192.168.0.99", IngressBytes: 100, EgressBytes: 200}, // orphaned/unattributed IP
			}, nil
		},
		Now: func() time.Time { return now },
	})

	// 1. Missing bearer token -> 401
	reqUnauth := httptest.NewRequest(http.MethodGet, NodeMeteringPath, nil)
	reqUnauth.RemoteAddr = "10.0.0.5:43210"
	recUnauth := httptest.NewRecorder()
	collector.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", recUnauth.Code)
	}

	// 2. Wrong method -> 405
	reqPost := httptest.NewRequest(http.MethodPost, NodeMeteringPath, nil)
	recPost := httptest.NewRecorder()
	collector.ServeHTTP(recPost, reqPost)
	if recPost.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", recPost.Code)
	}

	// 3. Valid bearer token -> 200 with separated host/guest, peak mem, storage, attributed+quarantined network
	req := httptest.NewRequest(http.MethodGet, NodeMeteringPath, nil)
	req.RemoteAddr = "10.0.0.5:43210"
	req.Header.Set("Authorization", "Bearer super-secret-metering-token-32bytes")
	rec := httptest.NewRecorder()
	collector.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("auth status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	var snap NodeMeteringSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if snap.NodeID != "node-1" || snap.SchemaVersion != SchemaVersionV1 {
		t.Errorf("unexpected header: %+v", snap)
	}
	if len(snap.Compute) != 1 {
		t.Fatalf("compute len = %d, want 1", len(snap.Compute))
	}
	c := snap.Compute[0]
	if c.Labels["corevelos.owner"] != "user-42" {
		t.Errorf("missing sanitized owner label: %+v", c.Labels)
	}
	if _, leaked := c.Labels["cube.master.x"]; leaked {
		t.Errorf("internal cube.master label should be filtered out")
	}
	if c.HostSandbox == nil || c.HostSandbox.CPUUsageTotalNS != 5_000_000_000 {
		t.Errorf("unexpected HostSandbox: %+v", c.HostSandbox)
	}
	if c.GuestWorkload == nil || c.GuestWorkload.CPUUsageTotalNS != 3_500_000_000 || c.GuestWorkload.MemoryPeakBytes != 210*1024*1024 {
		t.Errorf("unexpected GuestWorkload: %+v", c.GuestWorkload)
	}
	if snap.Network.Status != NetworkStatusAvailable || len(snap.Network.Sandboxes) != 2 {
		t.Fatalf("unexpected network: %+v", snap.Network)
	}
	// Sorted by SandboxID: unattributed "" first, then "sbx1"
	if !snap.Network.Sandboxes[0].Unattributed || snap.Network.Sandboxes[0].SandboxIP != "192.168.0.99" {
		t.Errorf("expected unattributed IP entry quarantined: %+v", snap.Network.Sandboxes[0])
	}
	if snap.Network.Sandboxes[1].SandboxID != "sbx1" || snap.Network.Sandboxes[1].EgressBytes != 4500 {
		t.Errorf("expected attributed sbx1 network entry: %+v", snap.Network.Sandboxes[1])
	}
}

func TestDeriveCubeBoxState_PausedPausingExitedAndNilContainers(t *testing.T) {
	nowNS := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC).UnixNano()

	// 1. Nil ContainersMap and nil Status must never panic and defaults to "running".
	bare := &cubeboxstore.CubeBox{Metadata: cubeboxstore.Metadata{ID: "sbx-bare"}}
	if got := deriveCubeBoxState(bare); got != "running" {
		t.Fatalf("bare cubebox state = %q, want running", got)
	}

	// 2. Main container PausedAt -> "paused" (even if FinishedAt was stamped during pause exit).
	paused := &cubeboxstore.CubeBox{Metadata: cubeboxstore.Metadata{ID: "sbx-paused"}}
	paused.AddContainer(&cubeboxstore.Container{
		Metadata: cubeboxstore.Metadata{ID: "sbx-paused"},
		IsPod:    true,
		Status:   cubeboxstore.StoreStatus(cubeboxstore.Status{StartedAt: nowNS, PausedAt: nowNS + 1, FinishedAt: nowNS + 2}),
	})
	if got := deriveCubeBoxState(paused); got != "paused" {
		t.Fatalf("paused cubebox state = %q, want paused", got)
	}

	// 3. Main container PausingAt -> "pausing".
	pausing := &cubeboxstore.CubeBox{Metadata: cubeboxstore.Metadata{ID: "sbx-pausing"}}
	pausing.AddContainer(&cubeboxstore.Container{
		Metadata: cubeboxstore.Metadata{ID: "sbx-pausing"},
		IsPod:    true,
		Status:   cubeboxstore.StoreStatus(cubeboxstore.Status{StartedAt: nowNS, PausingAt: nowNS + 1}),
	})
	if got := deriveCubeBoxState(pausing); got != "pausing" {
		t.Fatalf("pausing cubebox state = %q, want pausing", got)
	}

	// 4. Main container FinishedAt (without PausedAt/PausingAt) -> "terminated".
	exited := &cubeboxstore.CubeBox{Metadata: cubeboxstore.Metadata{ID: "sbx-exited"}}
	exited.AddContainer(&cubeboxstore.Container{
		Metadata: cubeboxstore.Metadata{ID: "sbx-exited"},
		IsPod:    true,
		Status:   cubeboxstore.StoreStatus(cubeboxstore.Status{StartedAt: nowNS, FinishedAt: nowNS + 1}),
	})
	if got := deriveCubeBoxState(exited); got != "terminated" {
		t.Fatalf("exited cubebox state = %q, want terminated", got)
	}

	// 5. Fallback to CubeBox.Status when ContainersMap is nil.
	statusOnlyPaused := &cubeboxstore.CubeBox{
		Metadata: cubeboxstore.Metadata{ID: "sbx-status-only"},
		Status:   cubeboxstore.StoreStatus(cubeboxstore.Status{PausedAt: nowNS}),
	}
	if got := deriveCubeBoxState(statusOnlyPaused); got != "paused" {
		t.Fatalf("status-only paused cubebox state = %q, want paused", got)
	}
}

func TestCollectComputeSkipsInternalTemplateBuildVMs(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	collector := NewNodeMeteringCollector(CollectorOptions{
		NodeID: "node-1",
		Now:    func() time.Time { return now },
		Inventory: fakeInventory{
			boxes: []*cubeboxstore.CubeBox{
				{
					Metadata: cubeboxstore.Metadata{
						ID:        "tpl-46e4849a-0759-4bc4-b42f-d919c871e305_0",
						SandboxID: "tpl-46e4849a-0759-4bc4-b42f-d919c871e305_0",
					},
					Status: cubeboxstore.StoreStatus(cubeboxstore.Status{StartedAt: now.UnixNano()}),
				},
				{
					Metadata: cubeboxstore.Metadata{
						ID:        "sbx-internal-labeled",
						SandboxID: "sbx-internal-labeled",
						Labels:    map[string]string{"cube.template.build": "true"},
					},
					Status: cubeboxstore.StoreStatus(cubeboxstore.Status{StartedAt: now.UnixNano()}),
				},
				{
					Metadata: cubeboxstore.Metadata{
						ID:        "sbx-customer-1",
						SandboxID: "sbx-customer-1",
					},
					Status: cubeboxstore.StoreStatus(cubeboxstore.Status{StartedAt: now.UnixNano()}),
				},
			},
		},
	})

	snap := collector.Collect(context.Background())
	if !snap.InventoryAvailable {
		t.Fatalf("expected inventory_available=true when CubeBox inventory is wired")
	}
	if len(snap.Compute) != 1 || snap.Compute[0].SandboxID != "sbx-customer-1" {
		t.Fatalf("expected only customer sandbox in compute snapshot, got %+v", snap.Compute)
	}

	unwired := NewNodeMeteringCollector(CollectorOptions{NodeID: "node-1", Now: func() time.Time { return now }})
	if unwired.Collect(context.Background()).InventoryAvailable {
		t.Fatalf("expected inventory_available=false without a CubeBox inventory")
	}
}
