// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"context"
	"testing"
)

func TestUpdateSuccessHookRunsInOrderAndResets(t *testing.T) {
	ResetAfterUpdateSandboxSuccessHooks()
	t.Cleanup(ResetAfterUpdateSandboxSuccessHooks)

	var got []string
	RegisterAfterUpdateSandboxSuccessHook(func(_ context.Context, id, instanceType, action, requestID string) {
		got = append(got, id+":"+instanceType+":"+action+":"+requestID)
	})
	// nil hooks are ignored
	RegisterAfterUpdateSandboxSuccessHook(nil)
	RegisterAfterUpdateSandboxSuccessHook(func(_ context.Context, _, _, action, _ string) {
		got = append(got, "second:"+action)
	})

	runAfterUpdateSandboxSuccessHook(context.Background(), "sbx-1", "cubebox", "pause", "req-1")
	if len(got) != 2 || got[0] != "sbx-1:cubebox:pause:req-1" || got[1] != "second:pause" {
		t.Fatalf("unexpected hook calls: %v", got)
	}

	ResetAfterUpdateSandboxSuccessHooks()
	runAfterUpdateSandboxSuccessHook(context.Background(), "sbx-1", "cubebox", "resume", "req-2")
	if len(got) != 2 {
		t.Fatalf("reset must clear hooks, got %v", got)
	}
}
