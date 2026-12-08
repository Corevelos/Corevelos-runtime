// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/errorcode"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/metering"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox/types"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func setupMeteringForSandboxTest(t *testing.T) *metering.Service {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	st := metering.NewStore(db)
	if err := st.AutoMigrate(); err != nil {
		t.Fatalf("automigrate: %v", err)
	}
	svc := metering.NewService(metering.ServiceOptions{Store: st})
	metering.SetDefault(svc)
	t.Cleanup(func() { metering.SetDefault(nil) })
	return svc
}

func TestSandboxEnforcementHooks_PauseLockAndTenantFreeze(t *testing.T) {
	svc := setupMeteringForSandboxTest(t)
	ctx := context.Background()

	// 1. Seed a sandbox and pause-lock it; sandbox.Update(action="resume") must reject with Conflict.
	if err := svc.RecordCreate(ctx, metering.CreateRecord{
		SandboxID:    "sbx-enforced-1",
		InstanceType: "cubebox",
		Metadata:     map[string]string{"corevelos.owner": "tenant-frozen-1"},
		OccurredAt:   time.Now().UTC(),
	}); err != nil {
		t.Fatalf("RecordCreate: %v", err)
	}
	if _, err := svc.PauseLockSandbox(ctx, "sbx-enforced-1", "wallet_exhausted"); err != nil {
		t.Fatalf("PauseLockSandbox: %v", err)
	}

	resumeRsp := Update(ctx, &types.UpdateRequest{
		SandboxID:    "sbx-enforced-1",
		InstanceType: "cubebox",
		Action:       "resume",
	})
	if resumeRsp == nil || resumeRsp.Ret == nil {
		t.Fatalf("expected non-nil resume response")
	}
	if resumeRsp.Ret.RetCode != int(errorcode.ErrorCode_Conflict) {
		t.Fatalf("resume RetCode = %d, want Conflict (%d): %s", resumeRsp.Ret.RetCode, errorcode.ErrorCode_Conflict, resumeRsp.Ret.RetMsg)
	}
	if !strings.Contains(resumeRsp.Ret.RetMsg, "sandbox_pause_locked") {
		t.Fatalf("resume RetMsg = %q, want sandbox_pause_locked", resumeRsp.Ret.RetMsg)
	}

	// 2. Freeze tenant creates; sandbox.CreateSandbox must reject with Conflict before scheduling.
	if err := svc.Store().UpsertPolicy(ctx, &metering.EnforcementPolicyRow{
		ScopeType:        metering.ScopeTenant,
		ScopeID:          "tenant-frozen-1",
		FreezeNewCreates: true,
		Reason:           "billing_cutoff",
	}); err != nil {
		t.Fatalf("UpsertPolicy: %v", err)
	}

	createRsp := CreateSandbox(ctx, &types.CreateCubeSandboxReq{
		Request:      &types.Request{RequestID: "req-frozen-1"},
		InstanceType: "cubebox",
		Labels: map[string]string{
			"corevelos.owner": "tenant-frozen-1",
		},
	})
	if createRsp == nil || createRsp.Ret == nil {
		t.Fatalf("expected non-nil create response")
	}
	if createRsp.Ret.RetCode != int(errorcode.ErrorCode_Conflict) {
		t.Fatalf("create RetCode = %d, want Conflict (%d): %s", createRsp.Ret.RetCode, errorcode.ErrorCode_Conflict, createRsp.Ret.RetMsg)
	}
	if !strings.Contains(createRsp.Ret.RetMsg, "tenant_frozen") {
		t.Fatalf("create RetMsg = %q, want tenant_frozen", createRsp.Ret.RetMsg)
	}
}
