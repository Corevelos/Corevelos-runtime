// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	st := NewStore(db)
	if err := st.AutoMigrate(); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	return st
}

type fakeOperator struct {
	mu          sync.Mutex
	paused      []string
	killed      map[string]string // sandboxID -> reason
	nodes       []NodeTarget
	failKillFor map[string]error
}

func newFakeOperator() *fakeOperator {
	return &fakeOperator{
		killed:      make(map[string]string),
		failKillFor: make(map[string]error),
	}
}

func (f *fakeOperator) PauseSandbox(_ context.Context, sandboxID, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paused = append(f.paused, sandboxID)
	return nil
}

func (f *fakeOperator) KillSandbox(_ context.Context, sandboxID, _, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.failKillFor[sandboxID]; err != nil {
		return err
	}
	f.killed[sandboxID] = reason
	return nil
}

func (f *fakeOperator) ListNodes(_ context.Context) ([]NodeTarget, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]NodeTarget(nil), f.nodes...), nil
}

type fakeMetaSync struct {
	mu     sync.Mutex
	locked map[string]bool
}

func (f *fakeMetaSync) SetPauseLocked(_ context.Context, sandboxID string, locked bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.locked == nil {
		f.locked = make(map[string]bool)
	}
	f.locked[sandboxID] = locked
	return nil
}

func TestLifecycleTruthIdempotencyAndOSSFormats(t *testing.T) {
	st := newTestStore(t)
	now := time.Date(2026, 12, 8, 6, 0, 0, 0, time.UTC)
	svc := NewService(ServiceOptions{
		Store: st,
		Now:   func() time.Time { return now },
	})
	ctx := context.Background()

	// 1. Create attributed sandbox
	err := svc.RecordCreate(ctx, CreateRecord{
		SandboxID:    "sbx-1",
		TemplateID:   "tpl-py",
		InstanceType: "cubebox",
		NodeID:       "node-1",
		NodeIP:       "10.0.0.1",
		CPUMilli:     2000,
		MemoryMB:     1024,
		DiskSizeMB:   2048,
		Metadata: map[string]string{
			"corevelos.owner":      "user_abc",
			"corevelos.project_id": "proj_1",
		},
		OccurredAt: now,
	})
	if err != nil {
		t.Fatalf("RecordCreate: %v", err)
	}
	// Duplicate replay of exact same event timestamp must be idempotent (no dup row)
	if err := svc.RecordCreate(ctx, CreateRecord{
		SandboxID: "sbx-1",
		Metadata:  map[string]string{"corevelos.owner": "user_abc"},
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("duplicate RecordCreate: %v", err)
	}

	// 2. Pause -> Resume -> Checkpoint -> Terminate
	tPause := now.Add(30 * time.Second)
	tResume := now.Add(90 * time.Second)
	tSnap := now.Add(100 * time.Second)
	tKill := now.Add(150 * time.Second)

	if err := svc.RecordPause(ctx, "sbx-1", "idle_timeout", tPause); err != nil {
		t.Fatalf("RecordPause: %v", err)
	}
	if err := svc.RecordResume(ctx, "sbx-1", "auto_resume", tResume); err != nil {
		t.Fatalf("RecordResume: %v", err)
	}
	if err := svc.RecordCheckpoint(ctx, "sbx-1", "snap-1", tSnap); err != nil {
		t.Fatalf("RecordCheckpoint: %v", err)
	}
	if err := svc.RecordTerminate(ctx, "sbx-1", "request", tKill); err != nil {
		t.Fatalf("RecordTerminate: %v", err)
	}

	// Verify exact persisted lifecycle truth survives termination
	view, err := svc.GetSandboxView(ctx, "sbx-1")
	if err != nil {
		t.Fatalf("GetSandboxView: %v", err)
	}
	if view.State != StateTerminated || view.TerminationReason != "request" {
		t.Fatalf("unexpected state/reason: %+v", view)
	}
	if view.Subject != "user_abc" || view.ProjectID != "proj_1" || view.Unattributed {
		t.Fatalf("unexpected attribution: %+v", view)
	}
	if view.PausedAt == nil || !view.PausedAt.Equal(tPause) {
		t.Errorf("paused_at = %v, want %v", view.PausedAt, tPause)
	}
	if view.ResumedAt == nil || !view.ResumedAt.Equal(tResume) {
		t.Errorf("resumed_at = %v, want %v", view.ResumedAt, tResume)
	}
	if view.TerminatedAt == nil || !view.TerminatedAt.Equal(tKill) {
		t.Errorf("terminated_at = %v, want %v", view.TerminatedAt, tKill)
	}

	// 3. Query cursor pagination across all 5 unique events (duplicate create deduplicated!)
	p1, err := svc.QueryEvents(ctx, EventQuery{AfterSeq: 0, Limit: 2, Format: FormatCloudEvents})
	if err != nil {
		t.Fatalf("QueryEvents p1: %v", err)
	}
	if len(p1.Events) != 2 || !p1.HasMore || p1.LatestSeq < 5 {
		t.Fatalf("p1 unexpected: len=%d hasMore=%v latest=%d", len(p1.Events), p1.HasMore, p1.LatestSeq)
	}
	p2, err := svc.QueryEvents(ctx, EventQuery{AfterSeq: p1.NextCursor, Limit: 10, Format: FormatOpenMeter})
	if err != nil {
		t.Fatalf("QueryEvents p2: %v", err)
	}
	if len(p2.Events) != 3 || p2.HasMore || p2.NextCursor != p1.LatestSeq {
		t.Fatalf("p2 unexpected: len=%d hasMore=%v next=%d latest=%d", len(p2.Events), p2.HasMore, p2.NextCursor, p1.LatestSeq)
	}

	// 4. Verify Lago & Flexprice projections
	lagoResp, err := svc.QueryEvents(ctx, EventQuery{AfterSeq: 0, Limit: 5, Format: FormatLago})
	if err != nil {
		t.Fatalf("QueryEvents lago: %v", err)
	}
	lagoEv, ok := lagoResp.Events[0].(LagoEvent)
	if !ok || lagoEv.ExternalSubscriptionID != "user_abc" || lagoEv.Code != "sandbox_created" || lagoEv.TransactionID == "" {
		t.Fatalf("unexpected lago event: %#v", lagoResp.Events[0])
	}

	fpResp, err := svc.QueryEvents(ctx, EventQuery{AfterSeq: 0, Limit: 5, Format: FormatFlexprice})
	if err != nil {
		t.Fatalf("QueryEvents flexprice: %v", err)
	}
	fpEv, ok := fpResp.Events[0].(FlexpriceEvent)
	if !ok || fpEv.ExternalCustomerID != "user_abc" || fpEv.EventName != "sandbox_created" || fpEv.EventID == "" {
		t.Fatalf("unexpected flexprice event: %#v", fpResp.Events[0])
	}
}

func TestTelemetryEpochDeltasPauseImagesAndBlindNodes(t *testing.T) {
	st := newTestStore(t)
	now := time.Date(2026, 12, 8, 7, 0, 0, 0, time.UTC)
	svc := NewService(ServiceOptions{
		Store: st,
		Now:   func() time.Time { return now },
	})
	ctx := context.Background()

	_ = svc.RecordCreate(ctx, CreateRecord{
		SandboxID: "sbx-run", CPUMilli: 1000, MemoryMB: 512,
		Metadata: map[string]string{"corevelos.owner": "tenant-a"}, OccurredAt: now,
	})
	_ = svc.RecordCreate(ctx, CreateRecord{
		SandboxID: "sbx-paused", CPUMilli: 1000, MemoryMB: 512,
		Metadata: map[string]string{"corevelos.owner": "tenant-a"}, OccurredAt: now,
	})
	_ = svc.RecordPause(ctx, "sbx-paused", "api", now.Add(5*time.Second))

	epoch1 := now
	epoch2 := now.Add(60 * time.Second)

	// Sweep 1: sbx-run is running, BOTH sbx-run (leftover after prior resume!) and sbx-paused have pause images on disk.
	err := svc.IngestNodeSnapshot(ctx, "node-1", "10.0.0.1", NodeMeteringSnapshot{
		SchemaVersion: "v1",
		NodeID:        "node-1",
		CollectedAt:   now.Add(15 * time.Second),
		Compute: []SandboxComputeMetrics{
			{
				SandboxID: "sbx-run",
				State:     "running",
				HostSandbox: &HostSandboxComputeMetrics{
					Availability:       "available",
					CPUUsageTotalNS:    2_000_000_000,
					MemoryCurrentBytes: 200 * 1024 * 1024,
				},
				GuestWorkload: &GuestWorkloadComputeMetrics{
					ContainerID:         "sbx-run",
					Availability:        "available",
					CumulativeAvailable: true,
					EpochGeneration:     1,
					EpochStartedAt:      &epoch1,
					CPUUsageTotalNS:     1_500_000_000,
					MemoryCurrentBytes:  150 * 1024 * 1024,
					MemoryPeakBytes:     300 * 1024 * 1024,
				},
			},
		},
		Storage: NodeStorageMetrics{
			Status:  StorageStatusMeasured,
			Backend: "xfs",
			Sandboxes: map[string]SandboxStorageUsage{
				"sbx-run": {
					SandboxID:               "sbx-run",
					EphemeralRootfsBytes:    100 * 1024 * 1024,
					EphemeralExclusiveBytes: 40 * 1024 * 1024,
					EphemeralSharedBytes:    60 * 1024 * 1024,
					Basis:                   BasisMeasured,
				},
			},
			PauseImages: map[string]PauseImageUsage{
				// Leftover pause image on running sandbox MUST NOT be billed!
				"sbx-run": {
					SandboxID:   "sbx-run",
					SnapshotID:  "snap-stale",
					RootfsBytes: 100 * 1024 * 1024,
					MemoryBytes: 500 * 1024 * 1024,
					TotalBytes:  600 * 1024 * 1024,
					Basis:       BasisMeasured,
				},
				// Real pause image on paused sandbox MUST be billed!
				"sbx-paused": {
					SandboxID:   "sbx-paused",
					SnapshotID:  "snap-real-pause",
					RootfsBytes: 80 * 1024 * 1024,
					MemoryBytes: 420 * 1024 * 1024,
					TotalBytes:  500 * 1024 * 1024,
					Basis:       BasisMeasured,
				},
			},
			Volumes: map[string]VolumeStorageUsage{
				"vol-1": {VolumeID: "vol-1", MeasuredBytes: 50 * 1024 * 1024, MountCount: 1, Basis: BasisMeasured},
			},
		},
		Network: NodeNetworkMetrics{
			Status: "available",
			Sandboxes: []SandboxNetworkUsage{
				{SandboxID: "sbx-run", SandboxIP: "192.168.0.10", IngressBytes: 1000, EgressBytes: 5000},
			},
		},
	})
	if err != nil {
		t.Fatalf("IngestNodeSnapshot 1: %v", err)
	}

	// Verify running sandbox did NOT double-count leftover pause image!
	runView, err := svc.GetSandboxView(ctx, "sbx-run")
	if err != nil {
		t.Fatal(err)
	}
	if runView.Storage.ActivePauseImageBytes != 0 {
		t.Errorf("running sandbox billed leftover pause image: %+v", runView.Storage)
	}
	if runView.Storage.TotalBillableBytes != 100*1024*1024 {
		t.Errorf("running sandbox total billable = %d, want %d", runView.Storage.TotalBillableBytes, 100*1024*1024)
	}

	// Verify paused sandbox DID bill its active pause image!
	pausedView, err := svc.GetSandboxView(ctx, "sbx-paused")
	if err != nil {
		t.Fatal(err)
	}
	if pausedView.Storage.ActivePauseImageBytes != 500*1024*1024 || pausedView.Storage.TotalBillableBytes != 500*1024*1024 {
		t.Errorf("paused sandbox expected 500MiB pause image, got: %+v", pausedView.Storage)
	}

	// Sweep 2: guest epoch rolls over to epoch2 (counter resets from 1.5s to 0.4s) + node-2 reports blind + shared vol-1
	err = svc.IngestNodeSnapshot(ctx, "node-1", "10.0.0.1", NodeMeteringSnapshot{
		SchemaVersion: "v1",
		NodeID:        "node-1",
		CollectedAt:   now.Add(75 * time.Second),
		Compute: []SandboxComputeMetrics{
			{
				SandboxID: "sbx-run",
				State:     "running",
				HostSandbox: &HostSandboxComputeMetrics{
					Availability:       "available",
					CPUUsageTotalNS:    2_800_000_000, // +800ms
					MemoryCurrentBytes: 210 * 1024 * 1024,
				},
				GuestWorkload: &GuestWorkloadComputeMetrics{
					ContainerID:         "sbx-run",
					Availability:        "available",
					CumulativeAvailable: true,
					EpochGeneration:     2,
					EpochStartedAt:      &epoch2,
					CPUUsageTotalNS:     400_000_000, // new epoch! delta must be 400ms, no underflow!
					MemoryCurrentBytes:  120 * 1024 * 1024,
					MemoryPeakBytes:     180 * 1024 * 1024,
				},
			},
		},
		Storage: NodeStorageMetrics{Status: StorageStatusMeasured, Backend: "xfs", Volumes: map[string]VolumeStorageUsage{
			"vol-1": {VolumeID: "vol-1", MeasuredBytes: 50 * 1024 * 1024, MountCount: 1, Basis: BasisMeasured},
		}},
		Network: NodeNetworkMetrics{
			Status: "available",
			Sandboxes: []SandboxNetworkUsage{
				{SandboxID: "sbx-run", SandboxIP: "192.168.0.10", IngressBytes: 1500, EgressBytes: 9000},
			},
		},
	})
	if err != nil {
		t.Fatalf("IngestNodeSnapshot 2: %v", err)
	}

	// Node-2 blind storage must mark cluster storage "partial" and record node-2 in BlindNodes
	_ = svc.IngestNodeSnapshot(ctx, "node-2", "10.0.0.2", NodeMeteringSnapshot{
		SchemaVersion: "v1",
		NodeID:        "node-2",
		CollectedAt:   now.Add(75 * time.Second),
		Storage:       NodeStorageMetrics{Status: StorageStatusBlind, Error: "xfs mount unreachable"},
	})

	breakdown, err := svc.QueryStorageBreakdown(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if breakdown.Status != StorageStatusPartial || len(breakdown.BlindNodes) != 1 || breakdown.BlindNodes[0] != "node-2" {
		t.Errorf("unexpected storage breakdown blind state: status=%s blind=%v", breakdown.Status, breakdown.BlindNodes)
	}
	if _, leaked := breakdown.PauseImages["sbx-run"]; leaked {
		t.Errorf("stale pause image for running sbx-run leaked into breakdown.PauseImages")
	}

	// Inspect latest compute usage event for epoch rollover & delta correctness
	evs, err := svc.QueryEvents(ctx, EventQuery{EventType: TypeUsageCompute, SandboxID: "sbx-run", Format: FormatCloudEvents})
	if err != nil || len(evs.Events) != 2 {
		t.Fatalf("expected 2 compute events, got %d (err=%v)", len(evs.Events), err)
	}
	ce2 := evs.Events[1].(CloudEvent)
	if ce2.Data["guest_epoch_changed"] != true {
		t.Errorf("expected guest_epoch_changed=true on epoch rollover, got %v", ce2.Data["guest_epoch_changed"])
	}
	gwMap := ce2.Data["guest_workload"].(map[string]any)
	if uint64(gwMap["cpu_usage_delta_ns"].(float64)) != 400_000_000 {
		t.Errorf("guest cpu_usage_delta_ns = %v, want 400000000", gwMap["cpu_usage_delta_ns"])
	}
	hsMap := ce2.Data["host_sandbox"].(map[string]any)
	if uint64(hsMap["cpu_usage_delta_ns"].(float64)) != 800_000_000 {
		t.Errorf("host cpu_usage_delta_ns = %v, want 800000000", hsMap["cpu_usage_delta_ns"])
	}
}

func TestEnforcementPauseLockHardLifetimeAndTenantStop(t *testing.T) {
	st := newTestStore(t)
	now := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	op := newFakeOperator()
	metaSync := &fakeMetaSync{}

	svc := NewService(ServiceOptions{
		Store:    st,
		Operator: op,
		MetaSync: metaSync,
		Now:      func() time.Time { return now },
	})
	ctx := context.Background()

	// Create 2 sandboxes for tenant-1 (sbx-a with 60s hard max lifetime via metadata, sbx-b normal)
	_ = svc.RecordCreate(ctx, CreateRecord{
		SandboxID: "sbx-a", InstanceType: "cubebox", CPUMilli: 1000, MemoryMB: 512,
		Metadata: map[string]string{
			"corevelos.owner":                     "tenant-1",
			"corevelos.project_id":                "proj-alpha",
			"corevelos.hard_max_lifetime_seconds": "60",
		},
		OccurredAt: now,
	})
	_ = svc.RecordCreate(ctx, CreateRecord{
		SandboxID: "sbx-b", InstanceType: "cubebox", CPUMilli: 1000, MemoryMB: 512,
		Metadata: map[string]string{
			"corevelos.owner":      "tenant-1",
			"corevelos.project_id": "proj-beta",
		},
		OccurredAt: now,
	})

	// 1. Pause-lock sbx-b -> pauses VM, syncs lock to CLM, blocks CheckResumeAllowed
	lockedRow, err := svc.PauseLockSandbox(ctx, "sbx-b", "wallet_exhausted")
	if err != nil {
		t.Fatalf("PauseLockSandbox: %v", err)
	}
	if !lockedRow.PauseLocked || lockedRow.State != StatePaused {
		t.Fatalf("expected paused+locked, got %+v", lockedRow)
	}
	if !metaSync.locked["sbx-b"] {
		t.Errorf("expected pause_locked synced to lifecycle metadata")
	}
	if err := svc.CheckResumeAllowed(ctx, "sbx-b"); err == nil {
		t.Fatalf("expected CheckResumeAllowed to reject pause-locked sandbox")
	} else {
		var be *EnforcementBlockedError
		if !errors.As(err, &be) || be.Code != "sandbox_pause_locked" {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	// Unlock restores resume
	if _, err := svc.UnlockSandbox(ctx, "sbx-b"); err != nil {
		t.Fatalf("UnlockSandbox: %v", err)
	}
	if err := svc.CheckResumeAllowed(ctx, "sbx-b"); err != nil {
		t.Fatalf("expected CheckResumeAllowed to pass after unlock, got %v", err)
	}

	// 2. Advance clock past sbx-a's 60s hard_max_lifetime -> EnforceHardDeadlinesOnce kills sbx-a
	now = now.Add(65 * time.Second)
	enforced := svc.EnforceHardDeadlinesOnce(ctx)
	if enforced != 1 {
		t.Fatalf("EnforceHardDeadlinesOnce = %d, want 1", enforced)
	}
	if op.killed["sbx-a"] != "hard_max_lifetime" {
		t.Fatalf("expected sbx-a killed with hard_max_lifetime, got %v", op.killed)
	}

	// 3. Tenant stop with freeze_new_creates + freeze_resumes kills remaining sbx-b and blocks new creates
	stopResp, err := svc.StopTenant(ctx, "tenant-1", TenantStopRequest{
		Action:           "kill",
		Reason:           "billing_cutoff",
		FreezeNewCreates: true,
		FreezeResumes:    true,
	})
	if err != nil {
		t.Fatalf("StopTenant: %v", err)
	}
	if stopResp.Matched != 1 || stopResp.Succeeded != 1 || stopResp.Failed != 0 {
		t.Fatalf("unexpected stopResp: %+v", stopResp)
	}
	if op.killed["sbx-b"] != "billing_cutoff" {
		t.Fatalf("expected sbx-b killed with billing_cutoff, got %v", op.killed)
	}
	if err := svc.CheckCreateAllowed(ctx, map[string]string{"corevelos.owner": "tenant-1"}); err == nil {
		t.Fatalf("expected CheckCreateAllowed to reject frozen tenant-1")
	}
}

func TestDurableWebhookPusherAndHTTPRoutes(t *testing.T) {
	st := newTestStore(t)
	now := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	svc := NewService(ServiceOptions{
		Store: st,
		Now:   func() time.Time { return now },
	})
	ctx := context.Background()

	// Receiver fails first delivery (HTTP 500) then succeeds (HTTP 200) and verifies HMAC-SHA256
	var attempts atomic.Int32
	var receivedBody []byte
	var receivedSig string
	var receivedContentType string
	secret := "whsec_test_123456"

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		receivedBody = buf.Bytes()
		receivedSig = r.Header.Get("X-Cube-Signature-256")
		receivedContentType = r.Header.Get("Content-Type")
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	startSeq := int64(0)
	sub, err := svc.CreateWebhookSubscription(ctx, WebhookSubscriptionRequest{
		Name:     "openmeter-sink",
		URL:      receiver.URL,
		Format:   FormatOpenMeter,
		Secret:   secret,
		StartSeq: &startSeq,
	})
	if err != nil {
		t.Fatalf("CreateWebhookSubscription: %v", err)
	}

	_ = svc.RecordCreate(ctx, CreateRecord{
		SandboxID: "sbx-wh", Metadata: map[string]string{"corevelos.owner": "cust-9"}, OccurredAt: now,
	})

	pusher := NewWebhookPusher(st, receiver.Client(), func() time.Time { return now })

	// Attempt 1 fails -> cursor MUST NOT advance
	_ = pusher.DeliverPendingOnce(ctx)
	row1, _ := st.GetWebhook(ctx, sub.ID)
	if row1.LastAckedSeq != 0 || row1.LastError == "" {
		t.Fatalf("failed delivery should keep cursor at 0 and record error: %+v", row1)
	}

	// Attempt 2 succeeds -> cursor advances to seq 1 and HMAC matches
	_ = pusher.DeliverPendingOnce(ctx)
	row2, _ := st.GetWebhook(ctx, sub.ID)
	if row2.LastAckedSeq != 1 || row2.LastError != "" {
		t.Fatalf("successful retry should advance cursor to 1: %+v", row2)
	}
	if receivedContentType != "application/cloudevents-batch+json" {
		t.Errorf("Content-Type = %q, want application/cloudevents-batch+json", receivedContentType)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(receivedBody)
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if receivedSig != wantSig {
		t.Errorf("signature mismatch: got %q want %q", receivedSig, wantSig)
	}

	// Verify Gin routes end-to-end
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	RegisterRoutes(engine.Group("/cube"), func() *Service { return svc })

	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/cube/metering/fleet?tenant_id=cust-9", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /cube/metering/fleet status = %d: %s", rec.Code, rec.Body.String())
	}
	var fleet FleetResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &fleet); err != nil {
		t.Fatalf("unmarshal fleet: %v", err)
	}
	if fleet.Summary.Running != 1 || len(fleet.Sandboxes) != 1 || fleet.Sandboxes[0].SandboxID != "sbx-wh" {
		t.Fatalf("unexpected fleet response: %+v", fleet)
	}

	recEv := httptest.NewRecorder()
	engine.ServeHTTP(recEv, httptest.NewRequest(http.MethodGet, "/cube/metering/events?after_seq=0&format=cloudevents", nil))
	if recEv.Code != http.StatusOK || recEv.Header().Get("X-Latest-Seq") != "1" {
		t.Fatalf("GET /cube/metering/events failed: code=%d headers=%v body=%s", recEv.Code, recEv.Header(), recEv.Body.String())
	}
}

func TestIngestNodeSnapshot_SkipsPausedComputeAndPreservesDiscoveredPausedState(t *testing.T) {
	st := newTestStore(t)
	now := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	svc := NewService(ServiceOptions{
		Store: st,
		Now:   func() time.Time { return now },
	})
	ctx := context.Background()

	// Known sandbox that transitioned to paused.
	if err := svc.RecordCreate(ctx, CreateRecord{
		SandboxID:  "sbx-known-paused",
		CPUMilli:   2000,
		MemoryMB:   1024,
		Metadata:   map[string]string{"corevelos.owner": "tenant-p"},
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("RecordCreate: %v", err)
	}
	if err := svc.RecordPause(ctx, "sbx-known-paused", "idle_timeout", now.Add(5*time.Second)); err != nil {
		t.Fatalf("RecordPause: %v", err)
	}

	// Snapshot includes both the known paused sandbox AND an undiscovered legacy sandbox already paused on the node.
	err := svc.IngestNodeSnapshot(ctx, "node-1", "10.0.0.1", NodeMeteringSnapshot{
		SchemaVersion: "v1",
		NodeID:        "node-1",
		CollectedAt:   now.Add(20 * time.Second),
		Compute: []SandboxComputeMetrics{
			{
				SandboxID: "sbx-known-paused",
				State:     "paused",
				HostSandbox: &HostSandboxComputeMetrics{
					Availability:       "available",
					CPUUsageTotalNS:    5_000_000_000,
					MemoryCurrentBytes: 128 * 1024 * 1024,
				},
			},
			{
				SandboxID: "sbx-discovered-paused",
				State:     "paused",
				Labels:    map[string]string{"corevelos.owner": "tenant-p"},
				HostSandbox: &HostSandboxComputeMetrics{
					Availability:       "available",
					CPUUsageTotalNS:    2_000_000_000,
					MemoryCurrentBytes: 64 * 1024 * 1024,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("IngestNodeSnapshot: %v", err)
	}

	// Discovered paused sandbox must be stored as StatePaused, never StateRunning.
	discovered, err := svc.GetSandboxView(ctx, "sbx-discovered-paused")
	if err != nil {
		t.Fatalf("GetSandboxView(sbx-discovered-paused): %v", err)
	}
	if discovered.State != StatePaused {
		t.Fatalf("discovered paused sandbox state = %q, want %q", discovered.State, StatePaused)
	}

	// Neither paused sandbox may emit any compute usage CloudEvent.
	evs, err := svc.QueryEvents(ctx, EventQuery{AfterSeq: 0, Limit: 50, Format: FormatCloudEvents})
	if err != nil {
		t.Fatalf("QueryEvents: %v", err)
	}
	for _, raw := range evs.Events {
		ce, ok := raw.(CloudEvent)
		if !ok {
			continue
		}
		if ce.Type == TypeUsageCompute {
			t.Fatalf("unexpected compute usage event emitted for paused sandbox: %+v", ce)
		}
	}
}
