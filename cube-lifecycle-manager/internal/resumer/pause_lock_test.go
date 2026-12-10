// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package resumer

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/tencentcloud/CubeSandbox/cube-lifecycle-manager/internal/lifecycle"
	"github.com/tencentcloud/CubeSandbox/cube-lifecycle-manager/internal/registry"
)

func TestResume_RejectsPauseLockedEvenWhenAutoResumeEnabled(t *testing.T) {
	reg := registry.New()
	reg.Upsert(lifecycle.SandboxLifecycleMeta{
		SandboxID:    "sbx-locked",
		InstanceType: "cubebox",
		AutoPause:    true,
		AutoResume:   true,
		PauseLocked:  true,
	})
	store := newFakeStore()
	store.states["sbx-locked"] = lifecycle.StatePaused
	cm := &fakeMaster{}
	proxy := &fakePush{}

	r := New(Options{
		Registry:     reg,
		Redis:        store,
		CubeMaster:   cm,
		ProxyPush:    proxy,
		StateLockTTL: 30 * time.Second,
		AmbiguityTTL: 10 * time.Second,
		Log:          zap.NewNop(),
	})

	err := r.Resume(context.Background(), "sbx-locked")
	if err == nil || !strings.Contains(err.Error(), "pause-locked") {
		t.Fatalf("expected pause-locked error, got %v", err)
	}
	if atomic.LoadInt32(&cm.calls) != 0 {
		t.Fatalf("CubeMaster.Resume must never be called for pause-locked sandbox, got %d calls", cm.calls)
	}
	if got := store.states["sbx-locked"]; got != lifecycle.StatePaused {
		t.Fatalf("pause-locked sandbox must keep paused state in Redis, got %q", got)
	}

	// Even if Redis state drifted to running, a pause-locked sandbox must still be rejected.
	store.states["sbx-locked"] = lifecycle.StateRunning
	err = r.Resume(context.Background(), "sbx-locked")
	if err == nil || !strings.Contains(err.Error(), "pause-locked") {
		t.Fatalf("expected pause-locked error even when Redis state is running, got %v", err)
	}
}
