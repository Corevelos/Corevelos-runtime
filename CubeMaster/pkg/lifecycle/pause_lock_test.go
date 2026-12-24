// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/sandboxlock"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox"
	sandboxtypes "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox/types"
)

func TestSetPauseLockedPreservesPolicyAndFields(t *testing.T) {
	prev := getDefaultStore()
	t.Cleanup(func() { setDefaultStore(prev) })

	timeout := 60
	existing := metaJSON(t, &SandboxLifecycleMeta{
		SandboxID:      "sb-lock",
		PolicyID:       "policy-abc",
		TemplateID:     "tpl-1",
		HostID:         "node-1",
		HostIP:         "10.0.0.1",
		InstanceType:   "cubebox",
		TimeoutSeconds: &timeout,
		AutoPause:      true,
		AutoResume:     true,
		PauseLocked:    false,
		CreatedAt:      1000,
		EndAt:          61000,
	})
	r := &fakeRedis{hgetReply: []byte(existing)}
	setDefaultStore(NewStore(r))

	if err := SetPauseLocked(context.Background(), "sb-lock", true); err != nil {
		t.Fatalf("SetPauseLocked(lock): %v", err)
	}
	calls := r.snapshot()
	if len(calls) != 2 || calls[0].cmd != "HGET" || calls[1].cmd != "HSET" {
		t.Fatalf("unexpected redis commands: %+v", calls)
	}
	var written SandboxLifecycleMeta
	if err := json.Unmarshal(calls[1].args[2].([]byte), &written); err != nil {
		t.Fatalf("unmarshal written meta: %v", err)
	}
	if !written.PauseLocked {
		t.Fatalf("expected PauseLocked=true, got %+v", written)
	}
	if written.PolicyID != "policy-abc" || written.TimeoutSeconds == nil || *written.TimeoutSeconds != 60 ||
		written.AutoPause != true || written.AutoResume != true || written.CreatedAt != 1000 || written.EndAt != 61000 {
		t.Fatalf("SetPauseLocked must preserve every other policy field, got %+v", written)
	}

	// Unlock must flip the flag back without disturbing the policy id.
	r2 := &fakeRedis{hgetReply: calls[1].args[2].([]byte)}
	setDefaultStore(NewStore(r2))
	if err := SetPauseLocked(context.Background(), "sb-lock", false); err != nil {
		t.Fatalf("SetPauseLocked(unlock): %v", err)
	}
	var unlocked SandboxLifecycleMeta
	if err := json.Unmarshal(r2.snapshot()[1].args[2].([]byte), &unlocked); err != nil {
		t.Fatalf("unmarshal unlocked meta: %v", err)
	}
	if unlocked.PauseLocked || unlocked.PolicyID != "policy-abc" {
		t.Fatalf("unexpected unlocked meta: %+v", unlocked)
	}

	// Absent policy rows are a no-op (no HSET) so unlock can run safely.
	rAbsent := &fakeRedis{}
	setDefaultStore(NewStore(rAbsent))
	if err := SetPauseLocked(context.Background(), "sb-missing", true); err != nil {
		t.Fatalf("SetPauseLocked(absent): %v", err)
	}
	if calls := rAbsent.snapshot(); len(calls) != 1 || calls[0].cmd != "HGET" {
		t.Fatalf("absent policy must only HGET, got %+v", calls)
	}
}

func TestOnAfterCreateEvacuationPreservesPauseLocked(t *testing.T) {
	prev := getDefaultStore()
	t.Cleanup(func() { setDefaultStore(prev) })

	existingTimeout := 180
	existing := metaJSON(t, &SandboxLifecycleMeta{
		SandboxID:      "sb-evac-locked",
		PolicyID:       "policy-evac",
		TimeoutSeconds: &existingTimeout,
		AutoPause:      true,
		AutoResume:     true,
		PauseLocked:    true,
		CreatedAt:      1000,
		EndAt:          181000,
	})
	r := &fakeRedis{hgetReply: []byte(existing)}
	setDefaultStore(NewStore(r))

	patches := gomonkey.NewPatches()
	defer patches.Reset()
	patches.ApplyFuncReturn(sandbox.IsEvacuationReplay, true)
	patches.ApplyFunc(sandboxlock.WithLock, func(context.Context, string, sandboxlock.Options, func(context.Context) error) error {
		t.Fatal("onAfterCreate must not re-acquire sandboxlock during evacuation replay")
		return nil
	})

	reqTimeout := -1
	err := onAfterCreate(context.Background(), "sb-evac-locked", "node-2", "10.0.0.2", &sandboxtypes.CreateCubeSandboxReq{
		InstanceType: "cubebox",
		Timeout:      &reqTimeout,
	})
	if err != nil {
		t.Fatalf("onAfterCreate(evacuation replay): %v", err)
	}
	calls := r.snapshot()
	if len(calls) != 2 || calls[0].cmd != "HGET" || calls[1].cmd != "HSET" {
		t.Fatalf("unexpected redis commands: %+v", calls)
	}
	var written SandboxLifecycleMeta
	if err := json.Unmarshal(calls[1].args[2].([]byte), &written); err != nil {
		t.Fatalf("unmarshal written meta: %v", err)
	}
	if !written.PauseLocked {
		t.Fatalf("evacuation replay must keep PauseLocked=true, got %+v", written)
	}
	if written.TimeoutSeconds == nil || *written.TimeoutSeconds != 180 || written.HostID != "node-2" {
		t.Fatalf("unexpected written meta: %+v", written)
	}
}
