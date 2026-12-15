// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// StorageProbeConfig defines the node-local filesystem roots scanned for
// physical storage attribution. Missing optional roots (e.g. volumes or
// templates) degrade gracefully; an unreadable primary ObjectsRoot causes the
// storage probe to report Status=StorageStatusBlind (honesty rule: never invent
// zeros).
type StorageProbeConfig struct {
	Backend              string // "xfs", "jfs", "cubestor", etc.
	ObjectsRoot          string // e.g. /data/cubelet/storage/xfs/objects/volumes
	PauseSnapshotsRoot   string // e.g. /data/cubelet/storage/xfs/pause-snapshots
	SnapshotsRoot        string // e.g. /data/cubelet/storage/xfs/snapshots
	CubestorLocalRoot    string // e.g. /data/cubelet/storage/cubestor/local
	CubestorSharedRoot   string // e.g. /data/cubelet/storage/cubestor/share (JuiceFS / R2)
	CubestorPackagesRoot string // e.g. /data/cubelet/storage/cubestor/packages
	VolumeMountsRoot     string // e.g. /data/cube-shared/volume
	HostDirMountsRoot    string // e.g. /data/cubelet/hostdir
	TemplateExt4Root     string // e.g. /usr/local/services/cubetoolbox/cubebox_os_image
}

// DefaultStorageProbeConfig returns standard Cubelet storage layout defaults.
func DefaultStorageProbeConfig(workPath, backend string) StorageProbeConfig {
	if strings.TrimSpace(workPath) == "" {
		workPath = "/data/cubelet/storage"
	}
	if strings.TrimSpace(backend) == "" {
		backend = "xfs"
	}
	backendRoot := filepath.Join(workPath, backend)
	cubestorRoot := filepath.Join(workPath, "cubestor")
	return StorageProbeConfig{
		Backend:              backend,
		ObjectsRoot:          filepath.Join(backendRoot, "objects", "volumes"),
		PauseSnapshotsRoot:   filepath.Join(backendRoot, "pause-snapshots"),
		SnapshotsRoot:        filepath.Join(backendRoot, "snapshots"),
		CubestorLocalRoot:    filepath.Join(cubestorRoot, "local"),
		CubestorSharedRoot:   filepath.Join(cubestorRoot, "share"),
		CubestorPackagesRoot: filepath.Join(cubestorRoot, "packages"),
		VolumeMountsRoot:     "/data/cube-shared/volume",
		HostDirMountsRoot:    "/data/cubelet/hostdir",
		TemplateExt4Root:     "/usr/local/services/cubetoolbox/cubebox_os_image",
	}
}

// ScanNodeStorage measures all physical storage dimensions on this node without
// double-counting shared template extents, temporary build layers, or stale
// pause images.
func ScanNodeStorage(ctx context.Context, cfg StorageProbeConfig) NodeStorageMetrics {
	report := NodeStorageMetrics{
		Status:      StorageStatusMeasured,
		Backend:     cfg.Backend,
		Sandboxes:   make(map[string]SandboxStorageUsage),
		Snapshots:   make(map[string]SnapshotStorageUsage),
		PauseImages: make(map[string]PauseImageUsage),
		Volumes:     make(map[string]VolumeStorageUsage),
		Templates:   make(map[string]TemplateStorageUsage),
	}

	// 1. Discover pause-snapshot ownership first across primary + Cubestor
	// local packages + Cubestor shared R2/JuiceFS trees so internal pause images
	// (tpl-snap-<hex>-*) are routed to PauseImages[sandboxID] and never
	// misclassified as customer snapshots or folded into running Sandboxes.
	pauseRoots := []string{cfg.PauseSnapshotsRoot}
	if cfg.CubestorPackagesRoot != "" {
		pauseRoots = append(pauseRoots, filepath.Join(cfg.CubestorPackagesRoot, "pause-snapshots"))
	}
	if cfg.CubestorSharedRoot != "" {
		pauseRoots = append(pauseRoots, filepath.Join(cfg.CubestorSharedRoot, "pause-snapshots"))
	}
	pauseOwnerBySnapID := scanPauseSnapshotOwnersMulti(pauseRoots...)

	// 2. Discover customer snapshot modes (full vs fs-only) from catalog.json
	// across primary + Cubestor local packages + Cubestor shared trees.
	snapshotRoots := []string{cfg.SnapshotsRoot}
	if cfg.CubestorPackagesRoot != "" {
		snapshotRoots = append(snapshotRoots, filepath.Join(cfg.CubestorPackagesRoot, "snapshots"))
	}
	if cfg.CubestorSharedRoot != "" {
		snapshotRoots = append(snapshotRoots, filepath.Join(cfg.CubestorSharedRoot, "snapshots"))
	}
	snapshotModeByID := scanSnapshotCatalogModesMulti(snapshotRoots...)

	// 3. Scan primary CoW objects tree (XFS / JuiceFS).
	objectsReadable := false
	usedFIEMAP := false
	usedStBlocks := false
	var primaryErr error

	if cfg.ObjectsRoot != "" {
		if err := scanObjectsTree(ctx, cfg.ObjectsRoot, pauseOwnerBySnapID, snapshotModeByID, &report, &usedFIEMAP, &usedStBlocks); err != nil {
			primaryErr = err
		} else {
			objectsReadable = true
		}
	}

	// 4. Always scan Cubestor overlay (local XFS + shared JuiceFS/R2) whenever
	// configured and present, supporting both pure-Cubestor nodes and mixed
	// XFS + Cubestor migration windows without double-counting local vs share.
	if cfg.CubestorLocalRoot != "" || cfg.CubestorSharedRoot != "" {
		if err := scanCubestorOverlay(ctx, cfg.CubestorLocalRoot, cfg.CubestorSharedRoot, pauseOwnerBySnapID, snapshotModeByID, &report, &usedFIEMAP, &usedStBlocks); err == nil {
			objectsReadable = true
			primaryErr = nil
		} else if cfg.Backend == "cubestor" && !objectsReadable {
			primaryErr = err
		}
	}

	if !objectsReadable && (cfg.ObjectsRoot != "" || cfg.Backend == "cubestor") {
		report.Status = StorageStatusBlind
		if primaryErr != nil {
			report.Error = fmt.Sprintf("objects root unreadable: %v", primaryErr)
		} else {
			report.Error = "no readable storage objects root"
		}
		report.Sandboxes = nil
		report.PauseImages = nil
		report.Snapshots = nil
		report.Templates = nil
	}

	// 5. Scan persistent volume mount directories (deduplicated across shared
	// mounts using max, never sum).
	if cfg.VolumeMountsRoot != "" {
		scanVolumeMounts(ctx, cfg.VolumeMountsRoot, cfg.HostDirMountsRoot, report.Volumes)
	}

	// 6. Scan node-cached template ext4 artifacts (only if primary wasn't blind).
	if objectsReadable && cfg.TemplateExt4Root != "" && report.Templates != nil {
		scanTemplateExt4Artifacts(ctx, cfg.TemplateExt4Root, report.Templates)
	}

	if usedFIEMAP {
		report.ExclusiveMethod = ExclusiveMethodFIEMAP
	} else if usedStBlocks {
		report.ExclusiveMethod = ExclusiveMethodStBlocks
	}

	// Sort generation slices deterministically for clean output and diffing.
	if report.Sandboxes != nil {
		for id, sb := range report.Sandboxes {
			sort.Strings(sb.Generations)
			report.Sandboxes[id] = sb
		}
	}

	return report
}

type fileClaimKind int

const (
	claimIgnore fileClaimKind = iota
	claimSandboxRootfs
	claimSandboxMemory
	claimSandboxVolume
	claimSnapshotRootfs
	claimSnapshotMemory
	claimTemplateRootfs
	claimTemplateMemory
)

type fileClaim struct {
	kind       fileClaimKind
	resourceID string
	generation string
}

// classifyObjectFile maps a Cubelet CoW filename into its authoritative
// resource ownership bucket. Unknown filenames return claimIgnore so an
// unexpected sibling never blinds the probe.
func classifyObjectFile(name string) fileClaim {
	if name == "" || strings.HasPrefix(name, ".") {
		return fileClaim{kind: claimIgnore}
	}
	// Temporary template build working layer: never billable as sandbox/snapshot.
	if strings.HasPrefix(name, "tpl-") && strings.HasSuffix(name, "-build-rootfs") {
		return fileClaim{kind: claimIgnore}
	}

	// Sandbox-owned files: sb-<sandboxID>-rootfs-gen<N>, sb-<sandboxID>-memory,
	// or sb-<sandboxID>-<volName>.
	if strings.HasPrefix(name, "sb-") {
		rest := strings.TrimPrefix(name, "sb-")
		if idx := strings.LastIndex(rest, "-rootfs-gen"); idx > 0 {
			sid := rest[:idx]
			gen := rest[idx+len("-rootfs-"):]
			return fileClaim{kind: claimSandboxRootfs, resourceID: sid, generation: gen}
		}
		if strings.HasSuffix(rest, "-rootfs") {
			sid := strings.TrimSuffix(rest, "-rootfs")
			if sid != "" {
				return fileClaim{kind: claimSandboxRootfs, resourceID: sid, generation: "gen0"}
			}
		}
		if strings.HasSuffix(rest, "-memory") {
			sid := strings.TrimSuffix(rest, "-memory")
			if sid != "" {
				return fileClaim{kind: claimSandboxMemory, resourceID: sid}
			}
		}
		// Other sandbox-owned ephemeral volumes: sb-<sandboxID>-<vol>
		if idx := strings.LastIndex(rest, "-"); idx > 0 {
			sid := rest[:idx]
			if sid != "" {
				return fileClaim{kind: claimSandboxVolume, resourceID: sid}
			}
		}
		return fileClaim{kind: claimIgnore}
	}

	// Snapshot or pause image files: tpl-snap-<hex>-rootfs / -memory / -memory-snap
	// Note: upstream snapshot API IDs are "snap-<hex>", so we strip "tpl-" and
	// preserve the "snap-" prefix.
	if strings.HasPrefix(name, "tpl-snap-") {
		rest := strings.TrimPrefix(name, "tpl-") // snap-<hex>-...
		if strings.HasSuffix(rest, "-rootfs") {
			snapID := strings.TrimSuffix(rest, "-rootfs")
			if snapID != "" && snapID != "snap-" {
				return fileClaim{kind: claimSnapshotRootfs, resourceID: snapID}
			}
		}
		if strings.HasSuffix(rest, "-memory-snap") {
			snapID := strings.TrimSuffix(rest, "-memory-snap")
			if snapID != "" && snapID != "snap-" {
				return fileClaim{kind: claimSnapshotMemory, resourceID: snapID}
			}
		}
		if strings.HasSuffix(rest, "-memory") {
			snapID := strings.TrimSuffix(rest, "-memory")
			if snapID != "" && snapID != "snap-" {
				return fileClaim{kind: claimSnapshotMemory, resourceID: snapID}
			}
		}
		return fileClaim{kind: claimIgnore}
	}

	// Template base image files: tpl-<templateID>-rootfs / -memory / -memory-snap.
	// Reported ONLY in Templates (never added to sandboxes).
	if strings.HasPrefix(name, "tpl-") {
		if strings.HasSuffix(name, "-rootfs") {
			tid := strings.TrimSuffix(name, "-rootfs")
			if tid != "" && tid != "tpl-" {
				return fileClaim{kind: claimTemplateRootfs, resourceID: tid}
			}
		}
		if strings.HasSuffix(name, "-memory-snap") {
			tid := strings.TrimSuffix(name, "-memory-snap")
			if tid != "" && tid != "tpl-" {
				return fileClaim{kind: claimTemplateMemory, resourceID: tid}
			}
		}
		if strings.HasSuffix(name, "-memory") {
			tid := strings.TrimSuffix(name, "-memory")
			if tid != "" && tid != "tpl-" {
				return fileClaim{kind: claimTemplateMemory, resourceID: tid}
			}
		}
	}

	return fileClaim{kind: claimIgnore}
}

func scanObjectsTree(
	ctx context.Context,
	root string,
	pauseOwnerBySnapID map[string]string,
	snapshotModeByID map[string]string,
	report *NodeStorageMetrics,
	usedFIEMAP *bool,
	usedStBlocks *bool,
) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entryPath := filepath.Join(root, entry.Name())
		if entry.IsDir() {
			subEntries, subErr := os.ReadDir(entryPath)
			if subErr != nil {
				continue
			}
			for _, sub := range subEntries {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if sub.IsDir() {
					continue
				}
				applyObjectFile(filepath.Join(entryPath, sub.Name()), sub.Name(), pauseOwnerBySnapID, snapshotModeByID, report, usedFIEMAP, usedStBlocks)
			}
			continue
		}
		applyObjectFile(entryPath, entry.Name(), pauseOwnerBySnapID, snapshotModeByID, report, usedFIEMAP, usedStBlocks)
	}
	return nil
}

// scanCubestorOverlay measures Cubestor volumes across both local (hot XFS
// overlay) and shared (JuiceFS / Cloudflare R2 baseline) directories.
//
// Because the same logical volume name (e.g. sb-<id>-rootfs-gen0 or
// tpl-snap-<hex>-rootfs) can appear in both local and share simultaneously,
// each filename is deduplicated via max(local, share) rather than summed:
//   - Hot running VMs measure their active local writes without double-counting
//     the shared baseline.
//   - Paused VMs and snapshots whose local blocks were reclaimed after sync to
//     R2 continue reporting their true physical bytes from the shared R2 layer.
func scanCubestorOverlay(
	ctx context.Context,
	localRoot, sharedRoot string,
	pauseOwnerBySnapID map[string]string,
	snapshotModeByID map[string]string,
	report *NodeStorageMetrics,
	usedFIEMAP *bool,
	usedStBlocks *bool,
) error {
	localPaths := make(map[string]string)
	sharedPaths := make(map[string]string)
	names := make(map[string]struct{})
	var lastErr error
	readable := 0

	if localRoot != "" {
		entries, err := os.ReadDir(localRoot)
		if err != nil {
			lastErr = err
		} else {
			readable++
			for _, entry := range entries {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if entry.IsDir() {
					continue
				}
				name := entry.Name()
				localPaths[name] = filepath.Join(localRoot, name)
				names[name] = struct{}{}
			}
		}
	}

	if sharedRoot != "" {
		entries, err := os.ReadDir(sharedRoot)
		if err != nil {
			if lastErr == nil {
				lastErr = err
			}
		} else {
			readable++
			for _, entry := range entries {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if entry.IsDir() {
					continue
				}
				name := entry.Name()
				sharedPaths[name] = filepath.Join(sharedRoot, name)
				names[name] = struct{}{}
			}
		}
	}

	if readable == 0 {
		if lastErr != nil {
			return lastErr
		}
		return fmt.Errorf("cubestor local and shared roots are not configured")
	}

	sortedNames := make([]string, 0, len(names))
	for name := range names {
		sortedNames = append(sortedNames, name)
	}
	sort.Strings(sortedNames)

	// Stat shared (JuiceFS / R2) entries concurrently with a bounded worker pool
	// so cross-region FUSE metadata latency does not serialize across 100+ files,
	// while keeping the final merge strictly deterministic in sortedNames order.
	type sharedStatJob struct {
		idx  int
		path string
	}
	sharedStats := make([]filePhysicalStats, len(sortedNames))
	sharedHas := make([]bool, len(sortedNames))
	if len(sharedPaths) > 0 {
		jobs := make(chan sharedStatJob, len(sortedNames))
		jobCount := 0
		for i, name := range sortedNames {
			if classifyObjectFile(name).kind == claimIgnore {
				continue
			}
			if sp, ok := sharedPaths[name]; ok {
				jobs <- sharedStatJob{idx: i, path: sp}
				jobCount++
			}
		}
		close(jobs)
		if jobCount > 0 {
			const maxSharedStatWorkers = 16
			workers := maxSharedStatWorkers
			if jobCount < workers {
				workers = jobCount
			}
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for job := range jobs {
						if ctx.Err() != nil {
							return
						}
						if st, err := statFilePhysical(job.path); err == nil && st.AllocatedBytes > 0 {
							sharedStats[job.idx] = st
							sharedHas[job.idx] = true
						}
					}
				}()
			}
			wg.Wait()
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}

	for i, name := range sortedNames {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if classifyObjectFile(name).kind == claimIgnore {
			continue
		}
		var merged filePhysicalStats
		var hasAny bool
		if lp, ok := localPaths[name]; ok {
			if st, err := statFilePhysical(lp); err == nil && st.AllocatedBytes > 0 {
				merged = st
				hasAny = true
			}
		}
		if sharedHas[i] {
			st := sharedStats[i]
			if !hasAny {
				merged = st
				hasAny = true
			} else {
				if st.AllocatedBytes > merged.AllocatedBytes {
					merged.AllocatedBytes = st.AllocatedBytes
					merged.Method = st.Method
				}
				if st.ExclusiveBytes > merged.ExclusiveBytes {
					merged.ExclusiveBytes = st.ExclusiveBytes
				}
				if st.SharedBytes > merged.SharedBytes {
					merged.SharedBytes = st.SharedBytes
				}
				if st.ApparentBytes > merged.ApparentBytes {
					merged.ApparentBytes = st.ApparentBytes
				}
			}
		}
		if !hasAny {
			continue
		}
		applyObjectStats(name, merged, pauseOwnerBySnapID, snapshotModeByID, report, usedFIEMAP, usedStBlocks)
	}
	return nil
}

func applyObjectFile(
	fullPath, fileName string,
	pauseOwnerBySnapID map[string]string,
	snapshotModeByID map[string]string,
	report *NodeStorageMetrics,
	usedFIEMAP *bool,
	usedStBlocks *bool,
) {
	if classifyObjectFile(fileName).kind == claimIgnore {
		return
	}
	st, err := statFilePhysical(fullPath)
	if err != nil || st.AllocatedBytes == 0 {
		// Skip untouched zero-block sparse reflinks and transient disappearing files.
		return
	}
	applyObjectStats(fileName, st, pauseOwnerBySnapID, snapshotModeByID, report, usedFIEMAP, usedStBlocks)
}

func applyObjectStats(
	fileName string,
	st filePhysicalStats,
	pauseOwnerBySnapID map[string]string,
	snapshotModeByID map[string]string,
	report *NodeStorageMetrics,
	usedFIEMAP *bool,
	usedStBlocks *bool,
) {
	claim := classifyObjectFile(fileName)
	if claim.kind == claimIgnore || st.AllocatedBytes == 0 {
		return
	}
	if st.Method == ExclusiveMethodFIEMAP {
		*usedFIEMAP = true
	} else {
		*usedStBlocks = true
	}

	switch claim.kind {
	case claimSandboxRootfs:
		sb := report.Sandboxes[claim.resourceID]
		sb.SandboxID = claim.resourceID
		sb.EphemeralRootfsBytes += st.AllocatedBytes
		sb.EphemeralExclusiveBytes += st.ExclusiveBytes
		sb.EphemeralSharedBytes += st.SharedBytes
		sb.DeclaredBytes += st.ApparentBytes
		if claim.generation != "" {
			sb.Generations = appendUnique(sb.Generations, claim.generation)
		}
		sb.Basis = BasisMeasured
		report.Sandboxes[claim.resourceID] = sb

	case claimSandboxVolume:
		sb := report.Sandboxes[claim.resourceID]
		sb.SandboxID = claim.resourceID
		sb.EphemeralRootfsBytes += st.AllocatedBytes
		sb.EphemeralExclusiveBytes += st.ExclusiveBytes
		sb.EphemeralSharedBytes += st.SharedBytes
		sb.DeclaredBytes += st.ApparentBytes
		sb.Basis = BasisMeasured
		report.Sandboxes[claim.resourceID] = sb

	case claimSandboxMemory:
		sb := report.Sandboxes[claim.resourceID]
		sb.SandboxID = claim.resourceID
		sb.MemoryImageBytes += st.AllocatedBytes
		sb.Basis = BasisMeasured
		report.Sandboxes[claim.resourceID] = sb

	case claimSnapshotRootfs, claimSnapshotMemory:
		if ownerSandboxID, isPause := pauseOwnerBySnapID[claim.resourceID]; isPause {
			pi := report.PauseImages[ownerSandboxID]
			pi.SandboxID = ownerSandboxID
			pi.SnapshotID = claim.resourceID
			if claim.kind == claimSnapshotRootfs {
				pi.RootfsBytes += st.AllocatedBytes
			} else {
				pi.MemoryBytes += st.AllocatedBytes
			}
			pi.TotalBytes = pi.RootfsBytes + pi.MemoryBytes
			pi.ExclusiveBytes += st.ExclusiveBytes
			pi.Basis = BasisMeasured
			report.PauseImages[ownerSandboxID] = pi
			return
		}
		sn := report.Snapshots[claim.resourceID]
		sn.SnapshotID = claim.resourceID
		if claim.kind == claimSnapshotRootfs {
			sn.RootfsBytes += st.AllocatedBytes
		} else {
			sn.MemoryBytes += st.AllocatedBytes
		}
		sn.TotalBytes = sn.RootfsBytes + sn.MemoryBytes
		sn.ExclusiveBytes += st.ExclusiveBytes
		if mode, ok := snapshotModeByID[claim.resourceID]; ok && mode != "" {
			sn.Mode = mode
		} else if sn.MemoryBytes > 0 {
			sn.Mode = "full"
		} else if sn.Mode == "" {
			sn.Mode = "fs-only"
		}
		sn.Basis = BasisMeasured
		report.Snapshots[claim.resourceID] = sn

	case claimTemplateRootfs, claimTemplateMemory:
		tpl := report.Templates[claim.resourceID]
		tpl.TemplateID = claim.resourceID
		if claim.kind == claimTemplateRootfs {
			tpl.RootfsBytes += st.AllocatedBytes
		} else {
			tpl.MemoryBytes += st.AllocatedBytes
		}
		tpl.TotalBytes = tpl.RootfsBytes + tpl.MemoryBytes + tpl.Ext4ArtifactBytes
		tpl.Basis = BasisMeasured
		report.Templates[claim.resourceID] = tpl
	}
}

func scanPauseSnapshotOwnersMulti(pauseRoots ...string) map[string]string {
	owners := make(map[string]string)
	for _, root := range pauseRoots {
		for snapID, owner := range scanPauseSnapshotOwners(root) {
			if _, exists := owners[snapID]; !exists {
				owners[snapID] = owner
			}
		}
	}
	return owners
}

func scanSnapshotCatalogModesMulti(snapshotRoots ...string) map[string]string {
	modes := make(map[string]string)
	for _, root := range snapshotRoots {
		for snapID, mode := range scanSnapshotCatalogModes(root) {
			if _, exists := modes[snapID]; !exists {
				modes[snapID] = mode
			}
		}
	}
	return modes
}

// scanPauseSnapshotOwners maps each pause snapshot ID (snap-<hex>) to the
// sandbox ID that owns it by inspecting metadata/snapshot/config.json,
// metadata/sandbox_spec.json, or metadata/catalog.json under pause-snapshots/.
func scanPauseSnapshotOwners(pauseRoot string) map[string]string {
	owners := make(map[string]string)
	if pauseRoot == "" {
		return owners
	}
	entries, err := os.ReadDir(pauseRoot)
	if err != nil {
		return owners
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		snapID := entry.Name()
		snapDir := filepath.Join(pauseRoot, snapID)
		if owner := extractPauseSandboxOwner(snapDir); owner != "" {
			owners[snapID] = owner
		}
	}
	return owners
}

func extractPauseSandboxOwner(snapDir string) string {
	// 1. Check metadata/snapshot/config.json disks[].path for sb-<id>-rootfs-gen<N>.
	cfgPath := filepath.Join(snapDir, "metadata", "snapshot", "config.json")
	if raw, err := os.ReadFile(cfgPath); err == nil {
		var parsed struct {
			Disks []struct {
				Path string `json:"path"`
			} `json:"disks"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			for _, d := range parsed.Disks {
				base := filepath.Base(d.Path)
				claim := classifyObjectFile(base)
				if (claim.kind == claimSandboxRootfs || claim.kind == claimSandboxMemory) && claim.resourceID != "" {
					return claim.resourceID
				}
			}
		}
	}

	// 2. Fallback: metadata/sandbox_spec.json sandbox_id.
	specPath := filepath.Join(snapDir, "metadata", "sandbox_spec.json")
	if raw, err := os.ReadFile(specPath); err == nil {
		var parsed struct {
			SandboxID string `json:"sandbox_id"`
			ID        string `json:"id"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			if parsed.SandboxID != "" {
				return parsed.SandboxID
			}
			if parsed.ID != "" {
				return parsed.ID
			}
		}
	}

	// 3. Fallback: metadata/catalog.json origin_sandbox_id / sandbox_id.
	catPath := filepath.Join(snapDir, "metadata", "catalog.json")
	if raw, err := os.ReadFile(catPath); err == nil {
		var parsed struct {
			OriginSandboxID string `json:"origin_sandbox_id"`
			SandboxID       string `json:"sandbox_id"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			if parsed.OriginSandboxID != "" {
				return parsed.OriginSandboxID
			}
			if parsed.SandboxID != "" {
				return parsed.SandboxID
			}
		}
	}
	return ""
}

func scanSnapshotCatalogModes(snapshotsRoot string) map[string]string {
	modes := make(map[string]string)
	if snapshotsRoot == "" {
		return modes
	}
	entries, err := os.ReadDir(snapshotsRoot)
	if err != nil {
		return modes
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		snapID := entry.Name()
		catPath := filepath.Join(snapshotsRoot, snapID, "metadata", "catalog.json")
		raw, err := os.ReadFile(catPath)
		if err != nil {
			continue
		}
		var cat struct {
			Mode      string `json:"mode"`
			MemoryVol string `json:"memory_vol"`
		}
		if json.Unmarshal(raw, &cat) != nil {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(cat.Mode)) {
		case "fs-only", "filesystem":
			modes[snapID] = "fs-only"
		case "full":
			modes[snapID] = "full"
		default:
			if strings.TrimSpace(cat.MemoryVol) != "" {
				modes[snapID] = "full"
			}
		}
	}
	return modes
}

// scanVolumeMounts measures persistent volume plugin directories and counts
// active bind mounts under hostdir. When a volume is mounted by multiple
// sandboxes, its size is combined via max (never summed).
func scanVolumeMounts(ctx context.Context, volumeRoot, hostDirRoot string, out map[string]VolumeStorageUsage) {
	if out == nil {
		return
	}
	mountCounts := countHostDirVolumeMounts(hostDirRoot)
	entries, err := os.ReadDir(volumeRoot)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if !entry.IsDir() {
			continue
		}
		volID := entry.Name()
		dirPath := filepath.Join(volumeRoot, volID)
		bytes, ok := measureDirAllocatedBytes(ctx, dirPath)
		if !ok {
			continue
		}
		cur := out[volID]
		cur.VolumeID = volID
		if bytes > cur.MeasuredBytes {
			cur.MeasuredBytes = bytes
		}
		cur.MountCount = mountCounts[volID]
		cur.Basis = BasisMeasured
		out[volID] = cur
	}
}

func countHostDirVolumeMounts(hostDirRoot string) map[string]int {
	counts := make(map[string]int)
	if hostDirRoot == "" {
		return counts
	}
	sandboxes, err := os.ReadDir(hostDirRoot)
	if err != nil {
		return counts
	}
	for _, sb := range sandboxes {
		if !sb.IsDir() {
			continue
		}
		for _, mode := range []string{"rw", "ro"} {
			modeDir := filepath.Join(hostDirRoot, sb.Name(), mode)
			vols, err := os.ReadDir(modeDir)
			if err != nil {
				continue
			}
			for _, v := range vols {
				counts[v.Name()]++
			}
		}
	}
	return counts
}

func measureDirAllocatedBytes(ctx context.Context, root string) (uint64, bool) {
	var total uint64
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if walkErr != nil {
			return nil
		}
		if d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		st, err := statFilePhysical(p)
		if err != nil {
			return nil
		}
		if st.AllocatedBytes > 0 {
			total += st.AllocatedBytes
		} else {
			total += st.ApparentBytes
		}
		return nil
	})
	if err != nil {
		return 0, false
	}
	return total, true
}

func scanTemplateExt4Artifacts(ctx context.Context, ext4Root string, out map[string]TemplateStorageUsage) {
	entries, err := os.ReadDir(ext4Root)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if !entry.IsDir() {
			continue
		}
		imgID := entry.Name()
		ext4Path := filepath.Join(ext4Root, imgID, imgID+".ext4")
		st, err := statFilePhysical(ext4Path)
		if err != nil || st.AllocatedBytes == 0 {
			continue
		}
		key := imgID
		if !strings.HasPrefix(key, "tpl-") {
			key = "tpl-" + key
		}
		tpl := out[key]
		tpl.TemplateID = key
		tpl.Ext4ArtifactBytes += st.AllocatedBytes
		tpl.TotalBytes = tpl.RootfsBytes + tpl.MemoryBytes + tpl.Ext4ArtifactBytes
		tpl.Basis = BasisMeasured
		out[key] = tpl
	}
}

func appendUnique(items []string, v string) []string {
	for _, item := range items {
		if item == v {
			return items
		}
	}
	return append(items, v)
}
