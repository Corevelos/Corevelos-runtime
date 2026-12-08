// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"sync/atomic"
)

type serviceHolder struct {
	svc *Service
}

var defaultService atomic.Pointer[serviceHolder]

// SetDefault registers the process-wide metering Service. Passing nil resets
// the default to disabled (no-op).
func SetDefault(svc *Service) {
	if svc == nil {
		defaultService.Store(nil)
		return
	}
	defaultService.Store(&serviceHolder{svc: svc})
}

// Default returns the active metering Service, or nil when disabled.
func Default() *Service {
	h := defaultService.Load()
	if h == nil {
		return nil
	}
	return h.svc
}

// CheckCreateAllowed is an ultra-thin nil-safe enforcement hook called on
// sandbox creation. When metering is disabled it is a zero-cost no-op.
func CheckCreateAllowed(ctx context.Context, metadata map[string]string) error {
	svc := Default()
	if svc == nil {
		return nil
	}
	return svc.CheckCreateAllowed(ctx, metadata)
}

// CheckResumeAllowed is an ultra-thin nil-safe enforcement hook called on
// sandbox resume. Blocks pause-locked sandboxes and frozen tenants atomically.
func CheckResumeAllowed(ctx context.Context, sandboxID string) error {
	svc := Default()
	if svc == nil {
		return nil
	}
	return svc.CheckResumeAllowed(ctx, sandboxID)
}
