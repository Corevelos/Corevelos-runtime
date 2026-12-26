// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package sandbox

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/constants"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/base/log"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/cubelet"
	errorcode "github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/errorcode"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/sandboxlock"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/sandboxspec"
	"github.com/tencentcloud/CubeSandbox/CubeMaster/pkg/service/sandbox/types"
	cubebox "github.com/tencentcloud/CubeSandbox/pkgs/proto/services/cubebox/v1"
)

const (
	resizeActionName          = "resize"
	resizeRPCTimeout          = 90 * time.Second
	resizeMemoryStepMiB       = int64(128)
	resizeMaxVCpuCount        = int64(255)
	resizeSpecPersistAttempts = 3
)

type liveResizePlan struct {
	targetCpuMilli int64
	targetMemMiB   int64
	noop           bool
}

// Resize scales up CPU and/or memory of a running sandbox in place.
//
// The persisted sandbox spec is the validation baseline and the authorization
// source for the template-declared ceilings. The node performs the live resize
// under its lifecycle lock; only after it succeeds is the spec updated, so a
// retry remains possible if the node rejects or the RPC outcome is unknown.
func Resize(ctx context.Context, req *types.ResizeSandboxReq) *types.ResizeSandboxRes {
	rsp := &types.ResizeSandboxRes{
		RequestID: req.RequestID,
		SandboxID: req.SandboxID,
		Ret: &types.Ret{
			RetCode: int(errorcode.ErrorCode_Success),
			RetMsg:  errorcode.ErrorCode_Success.String(),
		},
	}
	fail := func(code errorcode.ErrorCode, msg string) *types.ResizeSandboxRes {
		rsp.Ret = &types.Ret{RetCode: int(code), RetMsg: msg}
		return rsp
	}
	if strings.TrimSpace(req.SandboxID) == "" {
		return fail(errorcode.ErrorCode_MasterParamsError, "should provide SandboxID")
	}
	if req.CPU == 0 && req.MemoryMB == 0 {
		return fail(errorcode.ErrorCode_MasterParamsError, "should provide cpu or memory_mb")
	}
	if req.InstanceType == "" {
		req.InstanceType = cubebox.InstanceType_cubebox.String()
	}
	if ret := normalizeSandboxIDInReq(ctx, &req.SandboxID); ret != nil {
		rsp.Ret = ret
		rsp.SandboxID = req.SandboxID
		return rsp
	}
	rsp.SandboxID = req.SandboxID

	lockErr := sandboxlock.WithLock(ctx, req.SandboxID, sandboxlock.Options{
		Value:    resizeActionName,
		TTL:      sandboxlock.LifecycleTTL,
		FailFast: true,
	}, func(ctx context.Context) error {
		// A client disconnect must not abandon the node/spec update midway.
		ctx = context.WithoutCancel(ctx)
		if ret := rejectAttachWhileBusy(ctx, req.SandboxID); ret != nil {
			rsp.Ret = ret
			return nil
		}
		hostID, hostIP, source := resolveSandboxHostAuthoritative(ctx, req.SandboxID)
		if source == hostSourceNone {
			rsp.Ret = &types.Ret{RetCode: int(errorcode.ErrorCode_NotFound), RetMsg: "sandbox not found"}
			return nil
		}
		spec, err := sandboxspec.Get(ctx, req.SandboxID)
		if err != nil || spec == nil {
			rsp.Ret = &types.Ret{RetCode: int(errorcode.ErrorCode_NotFound), RetMsg: "sandbox spec not found"}
			return nil
		}
		plan, ret := planLiveResizeSpec(spec, req)
		if ret != nil {
			rsp.Ret = ret
			return nil
		}
		rsp.CPU = uint32(plan.targetCpuMilli)
		rsp.MemoryMB = uint32(plan.targetMemMiB)
		if plan.noop {
			return nil
		}

		cubeRsp, err := cubelet.UpdateWithTimeout(ctx, cubelet.GetCubeletAddr(hostIP), &cubebox.UpdateCubeSandboxRequest{
			RequestID: req.RequestID,
			SandboxID: req.SandboxID,
			Annotations: map[string]string{
				constants.CubeAnnotationsUpdateAction:    resizeActionName,
				constants.CubeAnnotationVMTargetCPUMilli: strconv.FormatInt(plan.targetCpuMilli, 10),
				constants.CubeAnnotationVMTargetMemoryMB: strconv.FormatInt(plan.targetMemMiB, 10),
			},
		}, resizeRPCTimeout)
		if err != nil {
			rsp.Ret = &types.Ret{RetCode: int(errorcode.ErrorCode_ReqCubeAPIFailed), RetMsg: err.Error()}
			return nil
		}
		if cubeRsp.GetRet() == nil {
			rsp.Ret = &types.Ret{RetCode: int(errorcode.ErrorCode_ReqCubeAPIFailed), RetMsg: "cubelet resize response is nil"}
			return nil
		}
		if int(cubeRsp.GetRet().GetRetCode()) != int(errorcode.ErrorCode_Success) {
			rsp.Ret = &types.Ret{
				RetCode: int(cubeRsp.GetRet().GetRetCode()),
				RetMsg:  cubeRsp.GetRet().GetRetMsg(),
			}
			return nil
		}

		applyLiveResizeSpec(spec, plan)
		if err := persistLiveResizeSpec(ctx, req.SandboxID, hostID, hostIP, spec); err != nil {
			log.G(ctx).Errorf("resize: sandbox %s resized on node but persisting its spec failed: %v",
				req.SandboxID, err)
			rsp.Ret = &types.Ret{
				RetCode: int(errorcode.ErrorCode_MasterInternalError),
				RetMsg:  fmt.Sprintf("sandbox resized but persisting its spec failed: %v", err),
			}
		}
		return nil
	})
	if lockErr != nil {
		tmp := &types.Res{Ret: rsp.Ret}
		applyLifecycleLockError(tmp, lockErr)
		rsp.Ret = tmp.Ret
	}
	return rsp
}

func planLiveResizeSpec(spec *types.CreateCubeSandboxReq, req *types.ResizeSandboxReq) (*liveResizePlan, *types.Ret) {
	invalid := func(msg string) (*liveResizePlan, *types.Ret) {
		return nil, &types.Ret{RetCode: int(errorcode.ErrorCode_MasterParamsError), RetMsg: msg}
	}
	if spec == nil || len(spec.Containers) != 1 || spec.Containers[0] == nil || spec.Containers[0].Resources == nil {
		return invalid("live resize requires exactly one container with resources")
	}
	res := spec.Containers[0].Resources
	currentCPU, err := resource.ParseQuantity(strings.TrimSpace(res.Cpu))
	if err != nil {
		return invalid(fmt.Sprintf("sandbox cpu resource is invalid: %v", err))
	}
	currentMemory, err := resource.ParseQuantity(strings.TrimSpace(res.Mem))
	if err != nil {
		return invalid(fmt.Sprintf("sandbox memory resource is invalid: %v", err))
	}
	currentCpuMilli := currentCPU.MilliValue()
	currentMemMiB := currentMemory.Value() / (1 << 20)
	if currentCpuMilli <= 0 || currentMemMiB <= 0 {
		return invalid("sandbox resource metadata is invalid")
	}
	targetCpuMilli := currentCpuMilli
	if req.CPU > 0 {
		targetCpuMilli = int64(req.CPU)
	}
	targetMemMiB := currentMemMiB
	if req.MemoryMB > 0 {
		targetMemMiB = int64(req.MemoryMB)
	}
	if targetCpuMilli < currentCpuMilli {
		return invalid(fmt.Sprintf("scale-up only: requested cpu (%dm) is below current (%dm)",
			targetCpuMilli, currentCpuMilli))
	}
	if targetMemMiB < currentMemMiB {
		return invalid(fmt.Sprintf("scale-up only: requested memory (%dMiB) is below current (%dMiB)",
			targetMemMiB, currentMemMiB))
	}
	plan := &liveResizePlan{targetCpuMilli: targetCpuMilli, targetMemMiB: targetMemMiB}
	if targetCpuMilli == currentCpuMilli && targetMemMiB == currentMemMiB {
		plan.noop = true
		return plan, nil
	}

	maxCpuVcpus := resizeAnnotationInt64(spec.Annotations, constants.CubeAnnotationVMMaxCPU)
	maxCpuMilli := currentCpuMilli
	if maxCpuVcpus > 0 {
		maxCpuMilli = maxCpuVcpus * 1000
	}
	maxMemMiB := resizeAnnotationInt64(spec.Annotations, constants.CubeAnnotationVMMaxMemoryMB)
	if maxMemMiB <= 0 {
		maxMemMiB = currentMemMiB
	}
	if targetCpuMilli > currentCpuMilli {
		if targetCpuMilli%1000 != 0 {
			return invalid("cpu must be a whole vCPU (multiple of 1000 millicores)")
		}
		if targetCpuMilli > maxCpuMilli {
			return invalid(fmt.Sprintf("requested cpu (%dm) exceeds max_cpu (%dm)",
				targetCpuMilli, maxCpuMilli))
		}
		if (targetCpuMilli+999)/1000 > resizeMaxVCpuCount {
			return invalid(fmt.Sprintf("requested cpu exceeds %d vCPUs", resizeMaxVCpuCount))
		}
	}
	if targetMemMiB > currentMemMiB {
		if (targetMemMiB-currentMemMiB)%resizeMemoryStepMiB != 0 {
			return invalid(fmt.Sprintf("memory growth must be a multiple of %d MiB", resizeMemoryStepMiB))
		}
		if targetMemMiB > maxMemMiB {
			return invalid(fmt.Sprintf("requested memory (%dMiB) exceeds max_memory (%dMiB)",
				targetMemMiB, maxMemMiB))
		}
	}
	if targetCpuMilli > int64(^uint32(0)) || targetMemMiB > int64(^uint32(0)) {
		return invalid("requested resource exceeds the supported range")
	}
	return plan, nil
}

func resizeAnnotationInt64(annotations map[string]string, key string) int64 {
	raw := strings.TrimSpace(annotations[key])
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return 0
	}
	return v
}

func applyLiveResizeSpec(spec *types.CreateCubeSandboxReq, plan *liveResizePlan) {
	if spec == nil || plan == nil || len(spec.Containers) == 0 || spec.Containers[0] == nil {
		return
	}
	container := spec.Containers[0]
	if container.Resources == nil {
		container.Resources = &types.Resource{}
	}
	cpu := fmt.Sprintf("%dm", plan.targetCpuMilli)
	memory := fmt.Sprintf("%dMi", plan.targetMemMiB)
	container.Resources.Cpu = cpu
	container.Resources.Mem = memory
	if container.Resources.Limit != nil {
		container.Resources.Limit.Cpu = cpu
		container.Resources.Limit.Mem = memory
	}
	if spec.Annotations == nil {
		spec.Annotations = map[string]string{}
	}
	spec.Annotations[constants.CubeAnnotationVMSnapshotCPU] = strconv.FormatInt((plan.targetCpuMilli+999)/1000, 10)
	spec.Annotations[constants.CubeAnnotationVMSnapshotMemoryMB] = strconv.FormatInt(plan.targetMemMiB, 10)
}

func persistLiveResizeSpec(ctx context.Context, sandboxID, hostID, hostIP string, spec *types.CreateCubeSandboxReq) error {
	var lastErr error
	for attempt := 0; attempt < resizeSpecPersistAttempts; attempt++ {
		if err := sandboxspec.Put(ctx, sandboxID, spec, sandboxspec.PutOptions{HostID: hostID, HostIP: hostIP}); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if attempt+1 < resizeSpecPersistAttempts {
			time.Sleep(time.Duration(attempt+1) * 50 * time.Millisecond)
		}
	}
	return lastErr
}
