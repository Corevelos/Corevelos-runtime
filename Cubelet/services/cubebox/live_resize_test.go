// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package cubebox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	shimextv1 "github.com/tencentcloud/CubeSandbox/Cubelet/api/shimext/v1"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/capability"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/constants"
	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	cubebox "github.com/tencentcloud/CubeSandbox/pkgs/proto/services/cubebox/v1"
	errorcode "github.com/tencentcloud/CubeSandbox/pkgs/proto/services/errorcode/v1"
)

const (
	liveResizeTestID     = "sb-live-resize"
	liveResizeTestCPU    = "2000m"
	liveResizeTestMemory = "1024Mi"
	liveResizeTestMaxCPU = "8"
	liveResizeTestMaxMem = "4096"
)

func newLiveResizeTestSandbox() *cubeboxstore.CubeBox {
	sb := newCubeboxWithStatusForTest(liveResizeTestID, cubeboxstore.Status{StartedAt: time.Now().UnixNano()})
	sb.SandboxID = liveResizeTestID
	sb.Namespace = "default"
	sb.CGroupPath = "/cube_sandbox/sandbox/1"
	sb.Annotations = map[string]string{
		constants.MasterAnnotationVMMaxCPU:      liveResizeTestMaxCPU,
		constants.MasterAnnotationVMMaxMemoryMB: liveResizeTestMaxMem,
	}
	ctr := sb.FirstContainer()
	ctr.Config = &cubebox.ContainerConfig{
		Resources: &cubebox.Resource{Cpu: liveResizeTestCPU, Mem: liveResizeTestMemory},
	}
	ctr.Container = &fakeCgroupUpdateContainer{id: ctr.ID}
	sb.Config = ctr.Config
	sb.ResourceWithOverHead = &cubeboxstore.ResourceWithOverHead{
		HostCpuQ: resource.MustParse(liveResizeTestCPU),
		HostMemQ: resource.MustParse(liveResizeTestMemory),
		VmCpuQ:   resource.MustParse(liveResizeTestCPU),
		VmMemQ:   resource.MustParse(liveResizeTestMemory),
	}
	orig := resumeReplaceRequest(liveResizeTestID)
	orig.Annotations = map[string]string{
		constants.MasterAnnotationVMMaxCPU:      liveResizeTestMaxCPU,
		constants.MasterAnnotationVMMaxMemoryMB: liveResizeTestMaxMem,
	}
	orig.Containers[0].Resources = &cubebox.Resource{Cpu: liveResizeTestCPU, Mem: liveResizeTestMemory}
	if err := sb.SetOriginalRequest(orig); err != nil {
		panic(err)
	}
	return sb
}

func liveResizeTargets(t *testing.T, cpu, memory string) map[string]string {
	t.Helper()
	annotations := map[string]string{
		constants.MasterAnnotationsUpdateAction:    constants.UpdateActionResize,
		constants.MasterAnnotationVMTargetCPUMilli: cpu,
		constants.MasterAnnotationVMTargetMemoryMB: memory,
	}
	return annotations
}

func overrideLiveResizeSeams(
	t *testing.T,
	capable func(context.Context, *service, *cubeboxstore.CubeBox) (bool, string),
	host func(context.Context, string, resource.Quantity, resource.Quantity, bool) error,
	shim func(context.Context, string, *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error),
	guest func(context.Context, *cubeboxstore.Container, *specs.LinuxResources, bool) error,
) {
	t.Helper()
	prevCap, prevHost, prevShim, prevGuest :=
		resizeShimCapability, setResizeHostCgroupLimit, resizeVmViaShim, applyResizeGuestCgroup
	resizeShimCapability = capable
	setResizeHostCgroupLimit = host
	resizeVmViaShim = shim
	applyResizeGuestCgroup = guest
	t.Cleanup(func() {
		resizeShimCapability = prevCap
		setResizeHostCgroupLimit = prevHost
		resizeVmViaShim = prevShim
		applyResizeGuestCgroup = prevGuest
	})
}

func resizeTestResponse() *cubebox.UpdateCubeSandboxResponse {
	return &cubebox.UpdateCubeSandboxResponse{
		Ret: &errorcode.Ret{RetCode: errorcode.ErrorCode_Success},
	}
}

func TestResizeSandboxLiveScalesAndPersists(t *testing.T) {
	sb := newLiveResizeTestSandbox()
	s, store := resumeCreateService(t, sb, []*cubeboxstore.CubeBox{sb}, &fakeCreateFlow{}, 1.0, 16000, "8Gi")
	var calls []string
	overrideLiveResizeSeams(t,
		func(context.Context, *service, *cubeboxstore.CubeBox) (bool, string) {
			return true, "test-shim"
		},
		func(_ context.Context, _ string, cpu, mem resource.Quantity, _ bool) error {
			calls = append(calls, "host")
			require.Equal(t, int64(4000), cpu.MilliValue())
			require.Equal(t, int64(2048)<<20, mem.Value())
			return nil
		},
		func(_ context.Context, _ string, req *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error) {
			calls = append(calls, "shim")
			require.Equal(t, uint32(4), req.Cpu)
			require.Equal(t, uint32(2048), req.MemoryMb)
			return &shimextv1.ResizeVmResponse{Cpu: req.Cpu, MemoryMb: req.MemoryMb}, nil
		},
		func(_ context.Context, _ *cubeboxstore.Container, lr *specs.LinuxResources, _ bool) error {
			calls = append(calls, "guest")
			require.NotNil(t, lr.CPU)
			require.NotNil(t, lr.CPU.Quota)
			require.Equal(t, int64(400000), *lr.CPU.Quota)
			require.NotNil(t, lr.Memory)
			require.NotNil(t, lr.Memory.Limit)
			require.Equal(t, int64(2048)<<20, *lr.Memory.Limit)
			return nil
		},
	)

	req := &cubebox.UpdateCubeSandboxRequest{
		RequestID:   "resize-1",
		SandboxID:   sb.ID,
		Annotations: liveResizeTargets(t, "4000", "2048"),
	}
	rsp, err := s.resizeSandbox(context.Background(), req, sb, resizeTestResponse())
	require.NoError(t, err)
	require.Equal(t, errorcode.ErrorCode_Success, rsp.Ret.RetCode)
	require.Equal(t, []string{"host", "shim", "guest"}, calls)
	require.GreaterOrEqual(t, store.saveCalls, 1)

	ctr := sb.FirstContainer()
	require.Equal(t, "4000m", ctr.Config.Resources.Cpu)
	require.Equal(t, "2048Mi", ctr.Config.Resources.Mem)
	require.Equal(t, int64(4000), sb.ResourceWithOverHead.VmCpuQ.MilliValue())
	require.Equal(t, int64(2048)<<20, sb.ResourceWithOverHead.VmMemQ.Value())
	require.Equal(t, "4", sb.Annotations[constants.MasterAnnotationVMSnapshotCPU])
	require.Equal(t, "2048", sb.Annotations[constants.MasterAnnotationVMSnapshotMemoryMB])

	orig, err := sb.CopyOriginalRequest()
	require.NoError(t, err)
	require.Equal(t, "4000m", orig.Containers[0].Resources.Cpu)
	require.Equal(t, "2048Mi", orig.Containers[0].Resources.Mem)
	require.Equal(t, "4", orig.Annotations[constants.MasterAnnotationVMSnapshotCPU])
}

func TestResizeSandboxNoopOnlySaves(t *testing.T) {
	sb := newLiveResizeTestSandbox()
	s, store := resumeCreateService(t, sb, []*cubeboxstore.CubeBox{sb}, &fakeCreateFlow{}, 1.0, 16000, "8Gi")
	called := false
	overrideLiveResizeSeams(t,
		func(context.Context, *service, *cubeboxstore.CubeBox) (bool, string) {
			called = true
			return false, "old"
		},
		func(context.Context, string, resource.Quantity, resource.Quantity, bool) error {
			called = true
			return nil
		},
		func(context.Context, string, *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error) {
			called = true
			return nil, nil
		},
		func(context.Context, *cubeboxstore.Container, *specs.LinuxResources, bool) error {
			called = true
			return nil
		},
	)
	req := &cubebox.UpdateCubeSandboxRequest{
		RequestID:   "resize-noop",
		SandboxID:   sb.ID,
		Annotations: liveResizeTargets(t, "2000", "1024"),
	}
	rsp, err := s.resizeSandbox(context.Background(), req, sb, resizeTestResponse())
	require.NoError(t, err)
	require.Equal(t, errorcode.ErrorCode_Success, rsp.Ret.RetCode)
	require.False(t, called)
	require.GreaterOrEqual(t, store.saveCalls, 1)
}

func TestResizeSandboxMissingCapabilityFailsBeforeTouchingNode(t *testing.T) {
	sb := newLiveResizeTestSandbox()
	s, store := resumeCreateService(t, sb, []*cubeboxstore.CubeBox{sb}, &fakeCreateFlow{}, 1.0, 16000, "8Gi")
	hostCalls := 0
	overrideLiveResizeSeams(t,
		func(context.Context, *service, *cubeboxstore.CubeBox) (bool, string) {
			return false, "old-shim"
		},
		func(context.Context, string, resource.Quantity, resource.Quantity, bool) error {
			hostCalls++
			return nil
		},
		func(context.Context, string, *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error) {
			t.Fatal("shim must not be called without the capability")
			return nil, nil
		},
		func(context.Context, *cubeboxstore.Container, *specs.LinuxResources, bool) error {
			t.Fatal("guest cgroup must not be updated without the capability")
			return nil
		},
	)
	req := &cubebox.UpdateCubeSandboxRequest{
		RequestID:   "resize-no-cap",
		SandboxID:   sb.ID,
		Annotations: liveResizeTargets(t, "4000", "2048"),
	}
	rsp, err := s.resizeSandbox(context.Background(), req, sb, resizeTestResponse())
	require.NoError(t, err)
	require.Equal(t, errorcode.ErrorCode_PreConditionFailed, rsp.Ret.RetCode)
	require.Zero(t, hostCalls)
	require.Zero(t, store.saveCalls)
}

func TestResizeSandboxGuestFailureKeepsHostLimitRaised(t *testing.T) {
	sb := newLiveResizeTestSandbox()
	s, store := resumeCreateService(t, sb, []*cubeboxstore.CubeBox{sb}, &fakeCreateFlow{}, 1.0, 16000, "8Gi")
	hostCalls := 0
	overrideLiveResizeSeams(t,
		func(context.Context, *service, *cubeboxstore.CubeBox) (bool, string) {
			return true, "test-shim"
		},
		func(context.Context, string, resource.Quantity, resource.Quantity, bool) error {
			hostCalls++
			return nil
		},
		func(context.Context, string, *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error) {
			return nil, errors.New(capability.ErrCodeResizeGuestFailed + ": online failed")
		},
		func(context.Context, *cubeboxstore.Container, *specs.LinuxResources, bool) error {
			t.Fatal("guest cgroup update must not run after a shim failure")
			return nil
		},
	)
	before := *sb.ResourceWithOverHead
	req := &cubebox.UpdateCubeSandboxRequest{
		RequestID:   "resize-guest-fail",
		SandboxID:   sb.ID,
		Annotations: liveResizeTargets(t, "4000", "2048"),
	}
	rsp, err := s.resizeSandbox(context.Background(), req, sb, resizeTestResponse())
	require.NoError(t, err)
	require.Equal(t, errorcode.ErrorCode_GrpcError, rsp.Ret.RetCode)
	require.Equal(t, 1, hostCalls, "a possibly-allocated DIMM must keep the raised host limit")
	require.Zero(t, store.saveCalls)
	require.Equal(t, before.VmCpuQ.MilliValue(), sb.ResourceWithOverHead.VmCpuQ.MilliValue())
	require.Equal(t, before.VmMemQ.Value(), sb.ResourceWithOverHead.VmMemQ.Value())
}

func TestResizeSandboxVmmFailureRollsBackHostLimit(t *testing.T) {
	sb := newLiveResizeTestSandbox()
	s, store := resumeCreateService(t, sb, []*cubeboxstore.CubeBox{sb}, &fakeCreateFlow{}, 1.0, 16000, "8Gi")
	hostCalls := 0
	overrideLiveResizeSeams(t,
		func(context.Context, *service, *cubeboxstore.CubeBox) (bool, string) {
			return true, "test-shim"
		},
		func(_ context.Context, _ string, cpu, mem resource.Quantity, _ bool) error {
			hostCalls++
			if hostCalls == 2 {
				// The rollback restores the pre-resize demand.
				require.Equal(t, int64(2000), cpu.MilliValue())
				require.Equal(t, int64(1024)<<20, mem.Value())
			}
			return nil
		},
		func(context.Context, string, *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error) {
			return nil, errors.New(capability.ErrCodeResizeVMMFailed + ": rejected")
		},
		func(context.Context, *cubeboxstore.Container, *specs.LinuxResources, bool) error {
			t.Fatal("guest cgroup update must not run after a VMM rejection")
			return nil
		},
	)
	req := &cubebox.UpdateCubeSandboxRequest{
		RequestID:   "resize-vmm-fail",
		SandboxID:   sb.ID,
		Annotations: liveResizeTargets(t, "4000", "2048"),
	}
	rsp, err := s.resizeSandbox(context.Background(), req, sb, resizeTestResponse())
	require.NoError(t, err)
	require.Equal(t, errorcode.ErrorCode_GrpcError, rsp.Ret.RetCode)
	require.Equal(t, 2, hostCalls)
	require.Zero(t, store.saveCalls)
}

func TestPlanLiveResizeValidation(t *testing.T) {
	sb := newLiveResizeTestSandbox()
	ptr := func(v int64) *int64 { return &v }
	invalid := []struct {
		name string
		cpu  *int64
		mem  *int64
	}{
		{"cpu scale-down", ptr(1000), nil},
		{"memory scale-down", nil, ptr(512)},
		{"unaligned memory growth", nil, ptr(1088)},
		{"non-whole cpu", ptr(2500), nil},
		{"cpu above max", ptr(9000), nil},
		{"memory above max", nil, ptr(5120)},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			plan, rejected := planLiveResize(sb, tc.cpu, tc.mem)
			require.Nil(t, plan)
			require.NotNil(t, rejected)
			require.Equal(t, errorcode.ErrorCode_InvalidParamFormat, rejected.RetCode)
		})
	}

	t.Run("valid cpu and memory", func(t *testing.T) {
		plan, rejected := planLiveResize(sb, ptr(4000), ptr(2048))
		require.Nil(t, rejected)
		require.False(t, plan.noop)
		require.Equal(t, int64(4000), plan.targetCpuMilli)
		require.Equal(t, int64(2048), plan.targetMemoryMiB)
		require.Equal(t, int64(4000), plan.newHostCpuMilli)
		require.Equal(t, int64(2048)<<20, plan.newHostMemBytes)
	})
	t.Run("noop", func(t *testing.T) {
		plan, rejected := planLiveResize(sb, ptr(2000), ptr(1024))
		require.Nil(t, rejected)
		require.True(t, plan.noop)
	})
	t.Run("absent ceilings deny growth", func(t *testing.T) {
		noCeilings := newLiveResizeTestSandbox()
		noCeilings.Annotations = map[string]string{}
		_, rejected := planLiveResize(noCeilings, ptr(4000), nil)
		require.NotNil(t, rejected)
		require.Equal(t, errorcode.ErrorCode_InvalidParamFormat, rejected.RetCode)
		_, rejected = planLiveResize(noCeilings, nil, ptr(2048))
		require.NotNil(t, rejected)
		require.Equal(t, errorcode.ErrorCode_InvalidParamFormat, rejected.RetCode)
	})
}

func TestAdmitAndReserveResizeCountsIncrementalDelta(t *testing.T) {
	sb := sandboxWithResourceForTest("sb-resize-quota", cubeboxstore.Status{StartedAt: time.Now().UnixNano()},
		"1000m", "2Gi", 1, 0, 0)
	sb.SandboxID = sb.ID
	s, _ := resumeCreateService(t, sb, []*cubeboxstore.CubeBox{sb}, &fakeCreateFlow{}, 1.0, 2000, "4Gi")

	// 3000m asks for a 2000m increment on top of the current 1000m; the node
	// quota is 2000m, so it must be rejected.
	_, rejected := s.cubeboxMgr.admitAndReserveResize(context.Background(), sb.ID,
		resourceDemand{cpuMilli: 3000, memBytes: 4 << 30})
	require.NotNil(t, rejected)
	require.Equal(t, errorcode.ErrorCode_HostResourcesNotEnough, rejected.RetCode)

	// 2000m needs only the 1000m increment and fits.
	release, rejected := s.cubeboxMgr.admitAndReserveResize(context.Background(), sb.ID,
		resourceDemand{cpuMilli: 2000, memBytes: 4 << 30})
	require.Nil(t, rejected)

	// A concurrent resize of the same sandbox is rejected while the lease is
	// held, then allowed again after release.
	_, rejected = s.cubeboxMgr.admitAndReserveResize(context.Background(), sb.ID,
		resourceDemand{cpuMilli: 2000, memBytes: 4 << 30})
	require.NotNil(t, rejected)
	require.Equal(t, errorcode.ErrorCode_TaskStateInvalid, rejected.RetCode)
	release()
	release, rejected = s.cubeboxMgr.admitAndReserveResize(context.Background(), sb.ID,
		resourceDemand{cpuMilli: 2000, memBytes: 4 << 30})
	require.Nil(t, rejected)
	release()
}
