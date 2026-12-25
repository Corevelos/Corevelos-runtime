// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/containerd/plugin"
	"github.com/containerd/plugin/registry"

	"github.com/tencentcloud/CubeSandbox/Cubelet/internal/tomlext"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/constants"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/log"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/utils"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/cubes"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/resourcemetrics"
)

const PluginID = "metering"

type Config struct {
	Enabled              bool             `toml:"enabled"`
	BearerToken          string           `toml:"bearer_token"`
	AllowLoopbackNoAuth  bool             `toml:"allow_loopback_no_auth"`
	ScanTimeout          tomlext.Duration `toml:"scan_timeout"`
	MaxConcurrentScans   int              `toml:"max_concurrent_scans"`
	StorageBackend       string           `toml:"storage_backend"`
	ObjectsRoot          string           `toml:"objects_root"`
	PauseSnapshotsRoot   string           `toml:"pause_snapshots_root"`
	SnapshotsRoot        string           `toml:"snapshots_root"`
	CubestorLocalRoot    string           `toml:"cubestor_local_root"`
	CubestorSharedRoot   string           `toml:"cubestor_shared_root"`
	CubestorPackagesRoot string           `toml:"cubestor_packages_root"`
	VolumeMountsRoot     string           `toml:"volume_mounts_root"`
	HostDirMountsRoot    string           `toml:"hostdir_mounts_root"`
	TemplateExt4Root     string           `toml:"template_ext4_root"`
}

func defaultConfig() *Config {
	return &Config{
		Enabled:             true,
		AllowLoopbackNoAuth: true,
		ScanTimeout:         tomlext.FromStdTime(defaultScanTimeout),
		MaxConcurrentScans:  defaultMaxConcurrentScans,
	}
}

type Service struct {
	collector *NodeMeteringCollector
}

// RegisterHTTP implements Cubelet's server httpService interface so
// /v1/metering/node is mounted on Cubelet's standard HTTP listener (:9998)
// without editing Cubelet/services/server/server.go.
func (s *Service) RegisterHTTP(handlers map[string]http.Handler) error {
	if s == nil || s.collector == nil {
		return nil
	}
	if handlers == nil {
		return fmt.Errorf("http handlers map is nil")
	}
	if handlers[NodeMeteringPath] != nil {
		return fmt.Errorf("duplicate http handler for %s", NodeMeteringPath)
	}
	handlers[NodeMeteringPath] = s.collector
	return nil
}

func init() {
	registry.Register(&plugin.Registration{
		// Register under CubeboxServicePlugin with explicit Requires so containerd
		// initializes CubeStorePlugin (cubebox) and every InternalPlugin (network,
		// resource-metrics, cgroup, storage) BEFORE metering looks them up.
		Type: constants.CubeboxServicePlugin,
		ID:   PluginID,
		Requires: []plugin.Type{
			constants.CubeStorePlugin,
			constants.InternalPlugin,
		},
		Config: defaultConfig(),
		InitFn: func(ic *plugin.InitContext) (interface{}, error) {
			cfg := ic.Config.(*Config)
			if !cfg.Enabled {
				return &Service{}, nil
			}

			var inv SandboxInventoryReader
			if storePlugin, err := ic.GetByID(constants.CubeStorePlugin, constants.CubeboxID.ID()); err == nil {
				if api, ok := storePlugin.(cubes.CubeboxAPI); ok {
					inv = api
				}
			} else {
				log.G(ic.Context).Warnf("metering plugin: cubebox store unavailable: %v", err)
			}

			var rc ResourceCacheReader
			if rmPlugin, err := ic.GetByID(constants.InternalPlugin, resourcemetrics.PluginID); err == nil {
				if svc, ok := rmPlugin.(*resourcemetrics.Service); ok && svc != nil && svc.SandboxResourceCache != nil {
					rc = svc.SandboxResourceCache
				}
			} else {
				log.G(ic.Context).Warnf("metering plugin: resource-metrics plugin unavailable: %v", err)
			}

			var netIdx NetworkIPIndexReader
			var readTraffic func() ([]TrafficCounterSample, error)
			if netPlugin, err := ic.GetByID(constants.InternalPlugin, constants.NetworkID.ID()); err == nil {
				if reader, ok := netPlugin.(NetworkIPIndexReader); ok {
					netIdx = reader
				}
				if trafficReader, ok := netPlugin.(NetworkTrafficJSONReader); ok {
					readTraffic = func() ([]TrafficCounterSample, error) {
						raw, err := trafficReader.SandboxTrafficJSON()
						if err != nil {
							return nil, err
						}
						var samples []TrafficCounterSample
						if err := json.Unmarshal(raw, &samples); err != nil {
							return nil, err
						}
						return samples, nil
					}
				}
			} else {
				log.G(ic.Context).Warnf("metering plugin: network plugin unavailable: %v", err)
			}

			nodeID, _ := utils.GetInstanceID()
			if nodeID == "" {
				nodeID, _ = os.Hostname()
			}

			backend := strings.TrimSpace(cfg.StorageBackend)
			if backend == "" {
				backend = "xfs"
			}
			workPath := strings.TrimSpace(os.Getenv("CUBELET_STORAGE_WORK_PATH"))
			if workPath == "" {
				workPath = "/data/cubelet/storage"
			}
			storageCfg := DefaultStorageProbeConfig(workPath, backend)
			if cfg.ObjectsRoot != "" {
				storageCfg.ObjectsRoot = cfg.ObjectsRoot
			}
			if cfg.PauseSnapshotsRoot != "" {
				storageCfg.PauseSnapshotsRoot = cfg.PauseSnapshotsRoot
			}
			if cfg.SnapshotsRoot != "" {
				storageCfg.SnapshotsRoot = cfg.SnapshotsRoot
			}
			if cfg.CubestorLocalRoot != "" {
				storageCfg.CubestorLocalRoot = cfg.CubestorLocalRoot
			}
			if cfg.CubestorSharedRoot != "" {
				storageCfg.CubestorSharedRoot = cfg.CubestorSharedRoot
			}
			if cfg.CubestorPackagesRoot != "" {
				storageCfg.CubestorPackagesRoot = cfg.CubestorPackagesRoot
			}
			if cfg.VolumeMountsRoot != "" {
				storageCfg.VolumeMountsRoot = cfg.VolumeMountsRoot
			} else if storagePlugin, err := ic.GetByID(constants.InternalPlugin, constants.StorageID.ID()); err == nil {
				// Follow Cubelet's configured plugin-volume parent so custom
				// layouts (e.g. local-dev base dirs) are measured instead of
				// the built-in default path.
				if provider, ok := storagePlugin.(interface{ VolumePluginBaseDir() string }); ok {
					if base := strings.TrimSpace(provider.VolumePluginBaseDir()); base != "" {
						storageCfg.VolumeMountsRoot = base
					}
				}
			}
			if cfg.HostDirMountsRoot != "" {
				storageCfg.HostDirMountsRoot = cfg.HostDirMountsRoot
			}
			if cfg.TemplateExt4Root != "" {
				storageCfg.TemplateExt4Root = cfg.TemplateExt4Root
			}

			token := strings.TrimSpace(cfg.BearerToken)
			if token == "" {
				token = strings.TrimSpace(os.Getenv("CUBELET_METERING_TOKEN"))
			}

			collector := NewNodeMeteringCollector(CollectorOptions{
				NodeID:              nodeID,
				BearerToken:         token,
				AllowLoopbackNoAuth: cfg.AllowLoopbackNoAuth,
				ScanTimeout:         tomlext.ToStdTime(cfg.ScanTimeout),
				MaxConcurrentScans:  cfg.MaxConcurrentScans,
				StorageConfig:       storageCfg,
				Inventory:           inv,
				ResourceCache:       rc,
				NetworkIndex:        netIdx,
				ReadTrafficMetrics:  readTraffic,
			})
			return &Service{collector: collector}, nil
		},
	})
}
