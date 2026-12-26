// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0

package cubebox

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"

	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	"github.com/tencentcloud/CubeSandbox/pkgs/proto/services/errorcode/v1"
)

// admitAndReserveResize reserves the incremental CPU/memory demand of a live
// resize against the node quota. The caller holds sandboxLifecycleLocks for the
// sandbox; this ledger additionally serializes the delta against concurrent
// Create/Resume admissions of other sandboxes. The returned release must be
// called once the resized row is committed (or the operation fails).
func (l *local) admitAndReserveResize(ctx context.Context, sandboxID string, next resourceDemand) (func(), *errorcode.Ret) {
	noop := func() {}
	sandboxID = strings.TrimSpace(sandboxID)
	if sandboxID == "" {
		return noop, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_InvalidParamFormat,
			RetMsg:  "sandbox id is required",
		}
	}
	if next.cpuMilli <= 0 || next.memBytes <= 0 {
		return noop, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_InvalidParamFormat,
			RetMsg:  "invalid target resource demand",
		}
	}
	probe := &cubeboxstore.ResourceWithOverHead{
		HostCpuQ: *resource.NewMilliQuantity(next.cpuMilli, resource.DecimalSI),
		HostMemQ: *resource.NewQuantity(next.memBytes, resource.BinarySI),
	}
	if !validHostResources(probe) {
		return noop, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_InvalidParamFormat,
			RetMsg:  "target resource demand exceeds the supported range",
		}
	}

	quota := l.admissionLimits()
	l.admissionMu.Lock()
	defer l.admissionMu.Unlock()
	if l.reserved[sandboxID] != nil {
		return noop, &errorcode.Ret{
			RetCode: errorcode.ErrorCode_TaskStateInvalid,
			RetMsg:  "sandbox resource operation is already in progress",
		}
	}
	lease := &resourceReservation{resourceDemand: next}
	if rejected := l.checkAdmissionLocked(ctx, sandboxID, lease, quota); rejected != nil {
		return noop, rejected
	}
	if l.reserved == nil {
		l.reserved = make(map[string]*resourceReservation)
	}
	l.reserved[sandboxID] = lease
	return func() {
		l.admissionMu.Lock()
		defer l.admissionMu.Unlock()
		if l.reserved[sandboxID] == lease {
			delete(l.reserved, sandboxID)
		}
	}, nil
}
