// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/localcache"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/metering"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/pausesnap"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/sandboxlock"
)

// WakeIdleSandbox is the node-local auto-resume path. It must reject every
// metering enforcement refusal with 409 before resuming anything, just like
// manual /resume and /connect. The dependency stubs isolate the gate; the
// metering gates run against a real SQLite service.
func TestWakeIdleSandboxRejectsPauseLockFreezeAndHardDeadline(t *testing.T) {
	route := map[string]string{
		"HostID":             "node-1",
		"HostIP":             "10.0.0.1",
		"SandboxIP":          "10.0.0.2",
		"AllowPublicTraffic": "true",
	}
	cases := []struct {
		name string
		seed func(t *testing.T, svc *metering.Service, id string)
		want int
	}{
		{
			name: "pause-locked",
			seed: func(t *testing.T, svc *metering.Service, id string) {
				t.Helper()
				if err := svc.RecordCreate(context.Background(), metering.CreateRecord{
					SandboxID: id, InstanceType: "cubebox",
					Metadata:   map[string]string{"corevelos.owner": "tenant-wake"},
					OccurredAt: time.Now().UTC(),
				}); err != nil {
					t.Fatalf("RecordCreate: %v", err)
				}
				if _, err := svc.PauseLockSandbox(context.Background(), id, "wallet_exhausted"); err != nil {
					t.Fatalf("PauseLockSandbox: %v", err)
				}
			},
			want: http.StatusConflict,
		},
		{
			name: "tenant-frozen-resumes",
			seed: func(t *testing.T, svc *metering.Service, id string) {
				t.Helper()
				if err := svc.RecordCreate(context.Background(), metering.CreateRecord{
					SandboxID: id, InstanceType: "cubebox",
					Metadata:   map[string]string{"corevelos.owner": "tenant-wake"},
					OccurredAt: time.Now().UTC(),
				}); err != nil {
					t.Fatalf("RecordCreate: %v", err)
				}
				if err := svc.Store().UpsertPolicy(context.Background(), &metering.EnforcementPolicyRow{
					ScopeType: metering.ScopeTenant, ScopeID: "tenant-wake",
					FreezeResumes: true, Reason: "billing_cutoff",
				}); err != nil {
					t.Fatalf("UpsertPolicy: %v", err)
				}
			},
			want: http.StatusConflict,
		},
		{
			name: "hard-max-lifetime-exceeded",
			seed: func(t *testing.T, svc *metering.Service, id string) {
				t.Helper()
				if err := svc.RecordCreate(context.Background(), metering.CreateRecord{
					SandboxID: id, InstanceType: "cubebox",
					Metadata:               map[string]string{"corevelos.owner": "tenant-wake"},
					HardMaxLifetimeSeconds: 1,
					OccurredAt:             time.Now().UTC().Add(-5 * time.Second),
				}); err != nil {
					t.Fatalf("RecordCreate: %v", err)
				}
			},
			want: http.StatusConflict,
		},
		{
			name: "allowed",
			seed: func(t *testing.T, svc *metering.Service, id string) {
				t.Helper()
				if err := svc.RecordCreate(context.Background(), metering.CreateRecord{
					SandboxID: id, InstanceType: "cubebox",
					Metadata:   map[string]string{"corevelos.owner": "tenant-wake"},
					OccurredAt: time.Now().UTC(),
				}); err != nil {
					t.Fatalf("RecordCreate: %v", err)
				}
			},
			want: http.StatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := setupMeteringForSandboxTest(t)
			ctx := context.Background()
			const id = "sbx-wake-gate"
			tc.seed(t, svc, id)

			patches := gomonkey.NewPatches()
			defer patches.Reset()
			patches.ApplyFunc(hasWakeableRedisRecord, func(context.Context, string) (bool, error) {
				return true, nil
			})
			patches.ApplyFunc(localcache.ReadPublishedRoute, func(string) (map[string]string, error) {
				return route, nil
			})
			patches.ApplyFunc(pausesnap.GetBySandbox, func(context.Context, string) (*pausesnap.Record, error) {
				return nil, pausesnap.ErrNotFound
			})
			patches.ApplyFunc(sandboxlock.WithLock, func(ctx context.Context, _ string, _ sandboxlock.Options, fn func(context.Context) error) error {
				return fn(ctx)
			})

			if got := WakeIdleSandbox(ctx, id, ""); got != tc.want {
				t.Fatalf("WakeIdleSandbox = %d, want %d", got, tc.want)
			}
		})
	}
}
