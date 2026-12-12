// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"testing"

	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"

	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/constants"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/resourcemetrics"
)

func TestMeteringPluginInitializesAfterDependencies(t *testing.T) {
	// Look up the registered metering plugin from the global registry and verify
	// it declares dependencies on both CubeStorePlugin and InternalPlugin, and
	// sits outside InternalPlugin so network + resource-metrics ALWAYS initialize
	// strictly before metering.
	var found *plugin.Registration
	for _, r := range registry.Graph(func(*plugin.Registration) bool { return false }) {
		if r.ID == PluginID {
			cp := r
			found = &cp
			break
		}
	}
	if found == nil {
		t.Fatalf("metering plugin %q not registered", PluginID)
	}
	if found.Type == constants.InternalPlugin {
		t.Fatalf("metering plugin must not share Type %q with network/resource-metrics", constants.InternalPlugin)
	}

	reqSet := make(map[plugin.Type]bool, len(found.Requires))
	for _, req := range found.Requires {
		reqSet[req] = true
	}
	if !reqSet[constants.CubeStorePlugin] {
		t.Fatalf("metering plugin must require %q, got %v", constants.CubeStorePlugin, found.Requires)
	}
	if !reqSet[constants.InternalPlugin] {
		t.Fatalf("metering plugin must require %q, got %v", constants.InternalPlugin, found.Requires)
	}

	// Verify graph ordering relative to resource-metrics (registered via import).
	graph := registry.Graph(func(*plugin.Registration) bool { return false })
	rmIdx, meterIdx := -1, -1
	for i, r := range graph {
		if r.Type == constants.InternalPlugin && r.ID == resourcemetrics.PluginID {
			rmIdx = i
		}
		if r.Type == found.Type && r.ID == PluginID {
			meterIdx = i
		}
	}
	if rmIdx < 0 {
		t.Fatalf("resource-metrics plugin not found in registry graph")
	}
	if meterIdx <= rmIdx {
		t.Fatalf("metering plugin (idx %d) must initialize AFTER resource-metrics (idx %d)", meterIdx, rmIdx)
	}
}
