// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/constants"
	errorcode "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/errorcode"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox/types"
)

func resizeTestSpec() *types.CreateCubeSandboxReq {
	return &types.CreateCubeSandboxReq{
		Containers: []*types.Container{{
			Name: "main",
			Resources: &types.Resource{
				Cpu:   "2000m",
				Mem:   "1024Mi",
				Limit: &types.RequestLimit{Cpu: "2000m", Mem: "1024Mi"},
			},
		}},
		Annotations: map[string]string{
			constants.CubeAnnotationVMMaxCPU:      "8",
			constants.CubeAnnotationVMMaxMemoryMB: "4096",
		},
	}
}

func TestPlanLiveResizeSpec(t *testing.T) {
	valid := []struct {
		name     string
		cpu      uint32
		memoryMB uint32
		wantCpu  int64
		wantMem  int64
		noop     bool
	}{
		{"both", 4000, 2048, 4000, 2048, false},
		{"cpu only", 4000, 0, 4000, 1024, false},
		{"memory only", 0, 2048, 2000, 2048, false},
		{"noop", 2000, 1024, 2000, 1024, true},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			plan, ret := planLiveResizeSpec(resizeTestSpec(), &types.ResizeSandboxReq{
				CPU: tc.cpu, MemoryMB: tc.memoryMB,
			})
			require.Nil(t, ret)
			require.NotNil(t, plan)
			require.Equal(t, tc.wantCpu, plan.targetCpuMilli)
			require.Equal(t, tc.wantMem, plan.targetMemMiB)
			require.Equal(t, tc.noop, plan.noop)
		})
	}

	invalid := []struct {
		name string
		cpu  uint32
		mem  uint32
	}{
		{"cpu scale-down", 1000, 0},
		{"memory scale-down", 0, 512},
		{"non-whole cpu", 2500, 0},
		{"cpu above max", 16000, 0},
		{"memory above max", 0, 8192},
		{"unaligned memory", 0, 1088},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			plan, ret := planLiveResizeSpec(resizeTestSpec(), &types.ResizeSandboxReq{
				CPU: tc.cpu, MemoryMB: tc.mem,
			})
			require.Nil(t, plan)
			require.NotNil(t, ret)
			require.Equal(t, int(errorcode.ErrorCode_MasterParamsError), ret.RetCode)
		})
	}

	t.Run("absent ceilings deny growth", func(t *testing.T) {
		spec := resizeTestSpec()
		spec.Annotations = map[string]string{}
		_, ret := planLiveResizeSpec(spec, &types.ResizeSandboxReq{CPU: 4000})
		require.NotNil(t, ret)
		_, ret = planLiveResizeSpec(spec, &types.ResizeSandboxReq{MemoryMB: 2048})
		require.NotNil(t, ret)
	})

	t.Run("fractional current cpu", func(t *testing.T) {
		spec := resizeTestSpec()
		spec.Containers[0].Resources.Cpu = "500m"
		spec.Annotations[constants.CubeAnnotationVMMaxCPU] = "1"
		plan, ret := planLiveResizeSpec(spec, &types.ResizeSandboxReq{CPU: 1000})
		require.Nil(t, ret)
		require.Equal(t, int64(1000), plan.targetCpuMilli)
		plan, ret = planLiveResizeSpec(spec, &types.ResizeSandboxReq{CPU: 500})
		require.Nil(t, ret)
		require.True(t, plan.noop)
	})

	t.Run("multiple containers rejected", func(t *testing.T) {
		spec := resizeTestSpec()
		spec.Containers = append(spec.Containers, &types.Container{
			Resources: &types.Resource{Cpu: "1000m", Mem: "1Gi"},
		})
		_, ret := planLiveResizeSpec(spec, &types.ResizeSandboxReq{CPU: 4000})
		require.NotNil(t, ret)
		require.Equal(t, int(errorcode.ErrorCode_MasterParamsError), ret.RetCode)
	})
}

func TestApplyLiveResizeSpec(t *testing.T) {
	spec := resizeTestSpec()
	plan := &liveResizePlan{targetCpuMilli: 4000, targetMemMiB: 2048}
	applyLiveResizeSpec(spec, plan)
	require.Equal(t, "4000m", spec.Containers[0].Resources.Cpu)
	require.Equal(t, "2048Mi", spec.Containers[0].Resources.Mem)
	require.Equal(t, "4000m", spec.Containers[0].Resources.Limit.Cpu)
	require.Equal(t, "2048Mi", spec.Containers[0].Resources.Limit.Mem)
	require.Equal(t, "4", spec.Annotations[constants.CubeAnnotationVMSnapshotCPU])
	require.Equal(t, "2048", spec.Annotations[constants.CubeAnnotationVMSnapshotMemoryMB])
}
