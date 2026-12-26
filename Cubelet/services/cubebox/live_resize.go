// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package cubebox

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/ttrpc"
	"github.com/opencontainers/runtime-spec/specs-go"
	"k8s.io/apimachinery/pkg/api/resource"

	shimextv1 "github.com/tencentcloud/CubeSandbox/Cubelet/api/shimext/v1"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/capability"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/config"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/constants"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/log"
	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	cgroupp "github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/cgroup"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/cubes"
	cubebox "github.com/tencentcloud/CubeSandbox/pkgs/proto/services/cubebox/v1"
	"github.com/tencentcloud/CubeSandbox/pkgs/proto/services/errorcode/v1"
)

const (
	// ACPI memory hotplug step enforced by Cloud Hypervisor.
	liveResizeMemoryStepMiB = int64(128)
	// Cloud Hypervisor takes a u8 vCPU count.
	liveResizeMaxVCPUs = int64(255)
	// Memory is carried as MiB in the shim request and annotations.
	liveResizeMemoryMaxMiB = int64(1<<32 - 1)
	liveResizeCallTimeout  = 60 * time.Second
	// cgroup pool v2 paths live under the pool's NUMA hierarchy.
	liveResizeCgroupPoolV2Prefix = "/cube_sandbox_v2/"
)

// Seams so tests can assert ordering and failure handling without a live
// VMM, a cgroup filesystem, or a containerd task.
var (
	resizeVmViaShim          = dialResizeVmRPC
	setResizeHostCgroupLimit = cgroupp.SetCubeboxCgroupLimit
	applyResizeGuestCgroup   = applyContainerCgroupUpdate
	resizeShimCapability     = resolveResizeShimCapability
)

type liveResizeRequest struct {
	cpuMilli  *int64
	memoryMiB *int64
}

type liveResizePlan struct {
	targetCpuMilli  int64
	targetMemoryMiB int64
	noop            bool
	oldHostCpuQ     resource.Quantity
	oldHostMemQ     resource.Quantity
	newHostCpuQ     resource.Quantity
	newHostMemQ     resource.Quantity
	newHostCpuMilli int64
	newHostMemBytes int64
}

// resizeSandbox implements the Update(resize) action for a running sandbox.
//
// Lifecycle locking is held by Update. Ordering matters: reserve the quota
// delta, raise the host cgroup limit, resize the VM and online it in the
// guest, update the guest container cgroup, then commit metadata. Metadata is
// written last so a failed attempt can be retried safely; the shim resize is
// idempotent for the same target.
func (s *service) resizeSandbox(
	ctx context.Context,
	req *cubebox.UpdateCubeSandboxRequest,
	sb *cubeboxstore.CubeBox,
	rsp *cubebox.UpdateCubeSandboxResponse,
) (*cubebox.UpdateCubeSandboxResponse, error) {
	fail := func(code errorcode.ErrorCode, msg string) (*cubebox.UpdateCubeSandboxResponse, error) {
		rsp.Ret.RetCode = code
		rsp.Ret.RetMsg = msg
		return rsp, nil
	}
	if sb == nil || sb.DeletedTime != nil || sb.IsPaused() {
		return fail(errorcode.ErrorCode_PreConditionFailed, "sandbox is not running")
	}
	parsed, err := parseLiveResizeRequest(req.GetAnnotations())
	if err != nil {
		return fail(errorcode.ErrorCode_InvalidParamFormat, err.Error())
	}

	sb.RLock()
	plan, rejected := planLiveResize(sb, parsed.cpuMilli, parsed.memoryMiB)
	sb.RUnlock()
	if rejected != nil {
		return fail(rejected.RetCode, rejected.RetMsg)
	}
	if plan.noop {
		// A previous attempt may have resized the sandbox but failed to persist
		// its metadata. Saving here makes a retry self-healing.
		if err := s.cubeboxMgr.cubeboxManger.Save(ctx, sb, cubes.WithNoEvent); err != nil {
			return fail(errorcode.ErrorCode_UpdateLocalMetaDataFailed,
				fmt.Sprintf("saving the sandbox spec failed: %v", err))
		}
		return rsp, nil
	}

	ctr, err := singleResizeContainer(sb)
	if err != nil {
		return fail(errorcode.ErrorCode_PreConditionFailed, err.Error())
	}
	if ctr.Container == nil {
		return fail(errorcode.ErrorCode_PreConditionFailed, "sandbox container is not running")
	}

	supported, shimVersion := resizeShimCapability(ctx, s, sb)
	if !supported {
		return fail(errorcode.ErrorCode_PreConditionFailed,
			fmt.Sprintf("shim %q does not support live CPU/memory resize (missing capability %s)",
				shimVersion, capability.CapExtResizeVm))
	}

	release, rejected := s.cubeboxMgr.admitAndReserveResize(ctx, req.GetSandboxID(), resourceDemand{
		cpuMilli: plan.newHostCpuMilli,
		memBytes: plan.newHostMemBytes,
	})
	if rejected != nil {
		return fail(rejected.RetCode, rejected.RetMsg)
	}
	defer release()

	hostCgroupEnabled := !config.GetCommon().DisableHostCgroup &&
		!constants.GetDisableHostCgroup(ctx) && sb.CGroupPath != ""
	usePoolV2 := strings.HasPrefix(sb.CGroupPath, liveResizeCgroupPoolV2Prefix)
	if hostCgroupEnabled {
		if err := setResizeHostCgroupLimit(ctx, sb.CGroupPath, plan.newHostCpuQ, plan.newHostMemQ, usePoolV2); err != nil {
			return fail(errorcode.ErrorCode_SetCubeboxCgroupLimitFailed,
				fmt.Sprintf("set cubebox cgroup limit: %v", err))
		}
	}
	rollbackHost := func() {
		if !hostCgroupEnabled {
			return
		}
		if err := setResizeHostCgroupLimit(ctx, sb.CGroupPath, plan.oldHostCpuQ, plan.oldHostMemQ, usePoolV2); err != nil {
			log.G(ctx).Errorf("rollback cubebox cgroup limit after rejected resize failed: %v", err)
		}
	}

	targetVcpus := uint32((plan.targetCpuMilli + 999) / 1000)
	shimResp, shimErr := resizeVmViaShim(ctx, req.GetSandboxID(), &shimextv1.ResizeVmRequest{
		Cpu:      targetVcpus,
		MemoryMb: uint32(plan.targetMemoryMiB),
	})
	if shimErr != nil {
		code, msg := shimResizeFailure(shimErr)
		if shimResizeRejectedBeforeAllocation(msg) {
			rollbackHost()
		}
		return fail(code, msg)
	}
	if shimResp == nil || shimResp.GetCpu() != targetVcpus || shimResp.GetMemoryMb() != uint32(plan.targetMemoryMiB) {
		// The VMM may have been resized; keep the raised host limit.
		return fail(errorcode.ErrorCode_GrpcError, "unexpected shim resize response")
	}

	linuxResources, err := buildLiveResizeLinuxResources(plan.targetCpuMilli, plan.targetMemoryMiB)
	if err != nil {
		return fail(errorcode.ErrorCode_InvalidParamFormat, err.Error())
	}
	nsCtx := namespaces.WithNamespace(ctx, resizeContainerdNamespace(sb))
	if err := applyResizeGuestCgroup(nsCtx, ctr, linuxResources, false); err != nil {
		return fail(errorcode.ErrorCode_SetCubeboxCgroupLimitFailed,
			fmt.Sprintf("update guest container cgroup: %v", err))
	}

	if err := s.applyLiveResizeMetadata(sb, ctr, plan); err != nil {
		return fail(errorcode.ErrorCode_UpdateLocalMetaDataFailed, err.Error())
	}
	if err := s.cubeboxMgr.cubeboxManger.Save(ctx, sb); err != nil {
		return fail(errorcode.ErrorCode_UpdateLocalMetaDataFailed,
			fmt.Sprintf("saving the resized sandbox spec failed: %v", err))
	}
	if s.restarts != nil {
		if updated, err := sb.CopyOriginalRequest(); err == nil && updated != nil {
			s.restarts.noteHotplug(req.GetSandboxID(), updated)
		}
	}
	return rsp, nil
}

func parseLiveResizeRequest(annotations map[string]string) (*liveResizeRequest, error) {
	parse := func(key string) (*int64, error) {
		raw, ok := annotations[key]
		if !ok || strings.TrimSpace(raw) == "" {
			return nil, nil
		}
		v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("%s must be a positive integer", key)
		}
		return &v, nil
	}
	cpu, err := parse(constants.MasterAnnotationVMTargetCPUMilli)
	if err != nil {
		return nil, err
	}
	memory, err := parse(constants.MasterAnnotationVMTargetMemoryMB)
	if err != nil {
		return nil, err
	}
	if cpu == nil && memory == nil {
		return nil, fmt.Errorf("live resize requires a target cpu or memory")
	}
	return &liveResizeRequest{cpuMilli: cpu, memoryMiB: memory}, nil
}

// resolveResizeShimCapability is a seam so tests can exercise the orchestration
// without a real shim artifact tree.
func resolveResizeShimCapability(ctx context.Context, s *service, sb *cubeboxstore.CubeBox) (bool, string) {
	resolved := s.resolveSandboxShimCapabilities(ctx, sb)
	return resolved.Capabilities.Has(capability.CapExtResizeVm, capability.LevelInitial), resolved.Version
}

func annotationPositiveInt64(annotations map[string]string, key string) int64 {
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

// planLiveResize validates the live targets against the sandbox's current
// quotas and the template-declared ceilings. An absent ceiling means the
// dimension cannot grow, matching the create-time resize contract.
func planLiveResize(sb *cubeboxstore.CubeBox, requestedCpuMilli, requestedMemoryMiB *int64) (*liveResizePlan, *errorcode.Ret) {
	if sb == nil || sb.ResourceWithOverHead == nil {
		return nil, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_PreConditionFailed,
			RetMsg:  "sandbox resource metadata is missing",
		}
	}
	r := sb.ResourceWithOverHead
	currentCpuMilli := r.VmCpuQ.MilliValue()
	currentMemoryMiB := r.VmMemQ.Value() / (1 << 20)
	if currentCpuMilli <= 0 || currentMemoryMiB <= 0 {
		return nil, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_PreConditionFailed,
			RetMsg:  "sandbox resource metadata is invalid",
		}
	}
	targetCpuMilli := currentCpuMilli
	if requestedCpuMilli != nil {
		targetCpuMilli = *requestedCpuMilli
	}
	targetMemoryMiB := currentMemoryMiB
	if requestedMemoryMiB != nil {
		targetMemoryMiB = *requestedMemoryMiB
	}
	if targetCpuMilli < currentCpuMilli {
		return nil, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_InvalidParamFormat,
			RetMsg: fmt.Sprintf("cpu scale-down is not supported (current %dm, requested %dm)",
				currentCpuMilli, targetCpuMilli),
		}
	}
	if targetMemoryMiB < currentMemoryMiB {
		return nil, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_InvalidParamFormat,
			RetMsg: fmt.Sprintf("memory scale-down is not supported (current %dMiB, requested %dMiB)",
				currentMemoryMiB, targetMemoryMiB),
		}
	}
	plan := &liveResizePlan{targetCpuMilli: targetCpuMilli, targetMemoryMiB: targetMemoryMiB}
	if targetCpuMilli == currentCpuMilli && targetMemoryMiB == currentMemoryMiB {
		plan.noop = true
		return plan, nil
	}

	maxCpuMilli := annotationPositiveInt64(sb.Annotations, constants.MasterAnnotationVMMaxCPU)
	if maxCpuMilli > 0 {
		maxCpuMilli *= 1000
	} else {
		maxCpuMilli = currentCpuMilli
	}
	maxMemoryMiB := annotationPositiveInt64(sb.Annotations, constants.MasterAnnotationVMMaxMemoryMB)
	if maxMemoryMiB <= 0 {
		maxMemoryMiB = currentMemoryMiB
	}
	if targetCpuMilli > currentCpuMilli {
		if targetCpuMilli%1000 != 0 {
			return nil, &errorcode.Ret{
				RetCode: errorcode.ErrorCode_InvalidParamFormat,
				RetMsg:  "cpu must be a whole vCPU (multiple of 1000 millicores)",
			}
		}
		if targetCpuMilli > maxCpuMilli {
			return nil, &errorcode.Ret{
				RetCode: errorcode.ErrorCode_InvalidParamFormat,
				RetMsg: fmt.Sprintf("requested cpu (%dm) exceeds max_cpu (%dm)",
					targetCpuMilli, maxCpuMilli),
			}
		}
		if (targetCpuMilli+999)/1000 > liveResizeMaxVCPUs {
			return nil, &errorcode.Ret{
				RetCode: errorcode.ErrorCode_InvalidParamFormat,
				RetMsg:  fmt.Sprintf("requested cpu exceeds %d vCPUs", liveResizeMaxVCPUs),
			}
		}
	}
	if targetMemoryMiB > currentMemoryMiB {
		if (targetMemoryMiB-currentMemoryMiB)%liveResizeMemoryStepMiB != 0 {
			return nil, &errorcode.Ret{
				RetCode: errorcode.ErrorCode_InvalidParamFormat,
				RetMsg:  fmt.Sprintf("memory growth must be a multiple of %d MiB", liveResizeMemoryStepMiB),
			}
		}
		if targetMemoryMiB > maxMemoryMiB {
			return nil, &errorcode.Ret{
				RetCode: errorcode.ErrorCode_InvalidParamFormat,
				RetMsg: fmt.Sprintf("requested memory (%dMiB) exceeds max_memory (%dMiB)",
					targetMemoryMiB, maxMemoryMiB),
			}
		}
		if targetMemoryMiB > liveResizeMemoryMaxMiB {
			return nil, &errorcode.Ret{
				RetCode: errorcode.ErrorCode_InvalidParamFormat,
				RetMsg:  "requested memory exceeds the supported range",
			}
		}
	}

	newHostCpuMilli := r.HostCpuQ.MilliValue() + (targetCpuMilli - currentCpuMilli)
	newHostMemBytes := r.HostMemQ.Value() + (targetMemoryMiB-currentMemoryMiB)*(1<<20)
	plan.oldHostCpuQ = r.HostCpuQ.DeepCopy()
	plan.oldHostMemQ = r.HostMemQ.DeepCopy()
	plan.newHostCpuQ = *resource.NewMilliQuantity(newHostCpuMilli, resource.DecimalSI)
	plan.newHostMemQ = *resource.NewQuantity(newHostMemBytes, resource.BinarySI)
	plan.newHostCpuMilli = newHostCpuMilli
	plan.newHostMemBytes = newHostMemBytes
	return plan, nil
}

// singleResizeContainer returns the sandbox's only container. Live resize is
// intentionally limited to single-container sandboxes because the VM's CPU
// and memory are the sum of all container requests.
func singleResizeContainer(sb *cubeboxstore.CubeBox) (*cubeboxstore.Container, error) {
	if sb == nil {
		return nil, fmt.Errorf("sandbox is not running")
	}
	containers := sb.AllContainers()
	if len(containers) > 1 {
		return nil, fmt.Errorf("live resize requires a single-container sandbox")
	}
	var ctr *cubeboxstore.Container
	if len(containers) == 1 {
		for _, c := range containers {
			ctr = c
		}
	} else {
		ctr = sb.FirstContainer()
	}
	if ctr == nil || ctr.Config == nil {
		return nil, fmt.Errorf("sandbox container has no config")
	}
	return ctr, nil
}

func updateLiveResizeContainerConfig(cfg *cubebox.ContainerConfig, cpuMilli, memoryMiB int64) {
	if cfg == nil {
		return
	}
	if cfg.Resources == nil {
		cfg.Resources = &cubebox.Resource{}
	}
	cpu := fmt.Sprintf("%dm", cpuMilli)
	memory := fmt.Sprintf("%dMi", memoryMiB)
	cfg.Resources.Cpu = cpu
	cfg.Resources.Mem = memory
	if cfg.Resources.CpuLimit != "" {
		cfg.Resources.CpuLimit = cpu
	}
	if cfg.Resources.MemLimit != "" {
		cfg.Resources.MemLimit = memory
	}
}

func (s *service) applyLiveResizeMetadata(sb *cubeboxstore.CubeBox, ctr *cubeboxstore.Container, plan *liveResizePlan) error {
	sb.Lock()
	defer sb.Unlock()
	if ctr == nil || ctr.Config == nil {
		return fmt.Errorf("sandbox container has no config")
	}
	if sb.ResourceWithOverHead == nil {
		return fmt.Errorf("sandbox resource metadata is missing")
	}
	orig, err := sb.ParseOriginalRequest()
	if err != nil {
		return fmt.Errorf("parse original request: %w", err)
	}
	if orig != nil && (len(orig.GetContainers()) != 1 || orig.Containers[0] == nil) {
		return fmt.Errorf("live resize requires exactly one container in the stored request")
	}
	updateLiveResizeContainerConfig(ctr.Config, plan.targetCpuMilli, plan.targetMemoryMiB)
	if sb.Config != nil {
		updateLiveResizeContainerConfig(sb.Config, plan.targetCpuMilli, plan.targetMemoryMiB)
	}
	updated := *sb.ResourceWithOverHead
	updated.VmCpuQ = *resource.NewMilliQuantity(plan.targetCpuMilli, resource.DecimalSI)
	updated.HostCpuQ = plan.newHostCpuQ
	updated.VmMemQ = *resource.NewQuantity(plan.targetMemoryMiB*(1<<20), resource.BinarySI)
	updated.HostMemQ = plan.newHostMemQ
	sb.ResourceWithOverHead = &updated

	baseCpu := (plan.targetCpuMilli + 999) / 1000
	annotations := map[string]string{
		constants.MasterAnnotationVMSnapshotCPU:      strconv.FormatInt(baseCpu, 10),
		constants.MasterAnnotationVMSnapshotMemoryMB: strconv.FormatInt(plan.targetMemoryMiB, 10),
	}
	sb.AddAnnotations(annotations)

	if orig == nil {
		return nil
	}
	updateLiveResizeContainerConfig(orig.Containers[0], plan.targetCpuMilli, plan.targetMemoryMiB)
	if orig.Annotations == nil {
		orig.Annotations = map[string]string{}
	}
	for k, v := range annotations {
		orig.Annotations[k] = v
	}
	if err := sb.SetOriginalRequest(orig); err != nil {
		return fmt.Errorf("update original request: %w", err)
	}
	return nil
}

func resizeContainerdNamespace(sb *cubeboxstore.CubeBox) string {
	if sb != nil {
		if ns := strings.TrimSpace(sb.Namespace); ns != "" {
			return ns
		}
	}
	return namespaces.Default
}

func buildLiveResizeLinuxResources(cpuMilli, memoryMiB int64) (*specs.LinuxResources, error) {
	cfg := &cubebox.Resource{
		Cpu: fmt.Sprintf("%dm", cpuMilli),
		Mem: fmt.Sprintf("%dMi", memoryMiB),
	}
	lr, err := buildContainerLinuxResources(cfg)
	if err != nil {
		return nil, err
	}
	if lr == nil {
		lr = &specs.LinuxResources{}
	}
	limit := memoryMiB * 1024 * 1024
	lr.Memory = &specs.LinuxMemory{Limit: &limit}
	return lr, nil
}

func dialResizeVmRPC(ctx context.Context, sandboxID string, req *shimextv1.ResizeVmRequest) (*shimextv1.ResizeVmResponse, error) {
	sock := filepath.Join("/run/vc/vm", sandboxID, "shim-ext.sock")
	conn, err := net.DialTimeout("unix", sock, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("shim resize socket: %w", err)
	}
	client := ttrpc.NewClient(conn)
	defer client.Close()
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveResizeCallTimeout)
	defer cancel()
	resp, err := shimextv1.NewShimExtServiceClient(client).ResizeVm(callCtx, req)
	if err != nil {
		return nil, fmt.Errorf("resize vm: %w", err)
	}
	return resp, nil
}

func shimResizeFailure(err error) (errorcode.ErrorCode, string) {
	msg := err.Error()
	switch {
	case strings.Contains(msg, capability.ErrCodeResizeInvalidArgument):
		return errorcode.ErrorCode_InvalidParamFormat, msg
	case strings.Contains(msg, capability.ErrCodeResizeNotRunning),
		strings.Contains(msg, capability.ErrCodeResizeFrozen),
		strings.Contains(msg, capability.ErrCodeResizeUnsupported),
		strings.Contains(msg, capability.ErrCodeResizeUnavailable):
		return errorcode.ErrorCode_PreConditionFailed, msg
	default:
		return errorcode.ErrorCode_GrpcError, msg
	}
}

// shimResizeRejectedBeforeAllocation reports whether a shim error proves the
// VMM did not allocate the new resources, so the raised host cgroup limit can
// safely be restored. Guest online failures and transport errors may have
// already allocated memory and must keep the raised limit.
func shimResizeRejectedBeforeAllocation(msg string) bool {
	for _, code := range []string{
		capability.ErrCodeResizeInvalidArgument,
		capability.ErrCodeResizeNotRunning,
		capability.ErrCodeResizeFrozen,
		capability.ErrCodeResizeUnsupported,
		capability.ErrCodeResizeUnavailable,
		capability.ErrCodeResizeVMMFailed,
	} {
		if strings.Contains(msg, code) {
			return true
		}
	}
	return false
}
