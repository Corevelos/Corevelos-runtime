// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

package metering

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func writeSizedFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte((i*31 + 7) % 251)
	}
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func writeSparseUntouchedFile(t *testing.T, path string, apparentSize int64) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer f.Close()
	if err := f.Truncate(apparentSize); err != nil {
		t.Fatalf("truncate %s: %v", path, err)
	}
}

func TestClassifyObjectFile(t *testing.T) {
	cases := []struct {
		name string
		kind fileClaimKind
		id   string
		gen  string
	}{
		{"sb-sbx123-rootfs-gen0", claimSandboxRootfs, "sbx123", "gen0"},
		{"sb-sbx-with-dash-rootfs-gen2", claimSandboxRootfs, "sbx-with-dash", "gen2"},
		{"sb-sbx123-memory", claimSandboxMemory, "sbx123", ""},
		{"sb-sbx123-data", claimSandboxVolume, "sbx123", ""},
		{"tpl-snap-abcdef-rootfs", claimSnapshotRootfs, "snap-abcdef", ""},
		{"tpl-snap-abcdef-memory", claimSnapshotMemory, "snap-abcdef", ""},
		{"tpl-snap-abcdef-memory-snap", claimSnapshotMemory, "snap-abcdef", ""},
		{"tpl-base1-rootfs", claimTemplateRootfs, "tpl-base1", ""},
		{"tpl-base1-memory", claimTemplateMemory, "tpl-base1", ""},
		{"tpl-base1-build-rootfs", claimIgnore, "", ""},
		{".hidden-tmp", claimIgnore, "", ""},
		{"random-unknown-file", claimIgnore, "", ""},
	}
	for _, tc := range cases {
		got := classifyObjectFile(tc.name)
		if got.kind != tc.kind || got.resourceID != tc.id || got.generation != tc.gen {
			t.Errorf("classifyObjectFile(%q) = (%v, %q, %q), want (%v, %q, %q)",
				tc.name, got.kind, got.resourceID, got.generation, tc.kind, tc.id, tc.gen)
		}
	}
}

func TestScanNodeStorage_AllDimensionsAndNoDoubleCount(t *testing.T) {
	tmp := t.TempDir()
	objectsRoot := filepath.Join(tmp, "xfs", "objects", "volumes")
	pauseRoot := filepath.Join(tmp, "xfs", "pause-snapshots")
	snapshotsRoot := filepath.Join(tmp, "xfs", "snapshots")
	volumeRoot := filepath.Join(tmp, "volumes")
	hostDirRoot := filepath.Join(tmp, "hostdir")
	templateExt4Root := filepath.Join(tmp, "ext4")

	// 1. Sandbox with two generations (rollback) + untouched zero-block sparse file
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "sb-sbx1-rootfs-gen0"), 64*1024)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "sb-sbx1-rootfs-gen1"), 128*1024)
	writeSparseUntouchedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "sb-sbx-zero-rootfs-gen0"), 2*1024*1024*1024)

	// 2. Template base files (must appear ONLY in Templates, NEVER in Sandboxes)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "tpl-base1-rootfs"), 256*1024)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-memory", "tpl-base1-memory"), 128*1024)
	// Temporary build working layer (must be ignored)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "tpl-base1-build-rootfs"), 512*1024)
	// Node-cached template ext4 artifact
	writeSizedFile(t, filepath.Join(templateExt4Root, "base1", "base1.ext4"), 64*1024)

	// 3. Pause image owned by sbx2: tpl-snap-pause99-{rootfs,memory}
	// Must be routed to PauseImages["sbx2"] and NOT to Snapshots or Sandboxes!
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "tpl-snap-pause99-rootfs"), 96*1024)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-memory", "tpl-snap-pause99-memory"), 320*1024)
	pauseCfgPath := filepath.Join(pauseRoot, "snap-pause99", "metadata", "snapshot", "config.json")
	if err := os.MkdirAll(filepath.Dir(pauseCfgPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pauseCfgPath, []byte(`{"disks":[{"path":"/data/xfs/sb-sbx2-rootfs-gen0"}]}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 4. Customer full snapshot (snap-full1) + fs-only snapshot (snap-fs1)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "tpl-snap-full1-rootfs"), 80*1024)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-memory", "tpl-snap-full1-memory"), 160*1024)
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "tpl-snap-fs1-rootfs"), 48*1024)
	catFSPath := filepath.Join(snapshotsRoot, "snap-fs1", "metadata", "catalog.json")
	if err := os.MkdirAll(filepath.Dir(catFSPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(catFSPath, []byte(`{"mode":"fs-only"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 5. Persistent volume vol-shared1 mounted by 2 sandboxes (mount_count=2, size NOT doubled!)
	writeSizedFile(t, filepath.Join(volumeRoot, "vol-shared1", "data.bin"), 100*1024)
	if err := os.MkdirAll(filepath.Join(hostDirRoot, "sbx1", "rw", "vol-shared1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(hostDirRoot, "sbx3", "ro", "vol-shared1"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 6. Unknown sibling file should be ignored cleanly
	writeSizedFile(t, filepath.Join(objectsRoot, "tpl-base1-rootfs", "unexpected-file.tmp"), 32*1024)

	report := ScanNodeStorage(context.Background(), StorageProbeConfig{
		Backend:            "xfs",
		ObjectsRoot:        objectsRoot,
		PauseSnapshotsRoot: pauseRoot,
		SnapshotsRoot:      snapshotsRoot,
		VolumeMountsRoot:   volumeRoot,
		HostDirMountsRoot:  hostDirRoot,
		TemplateExt4Root:   templateExt4Root,
	})

	if report.Status != StorageStatusMeasured {
		t.Fatalf("status = %q, want %q (err=%s)", report.Status, StorageStatusMeasured, report.Error)
	}

	// Sandbox sbx1: both generations measured, zero-block sparse sandbox skipped
	sb1, ok := report.Sandboxes["sbx1"]
	if !ok {
		t.Fatalf("missing sbx1 in report.Sandboxes: %+v", report.Sandboxes)
	}
	if sb1.EphemeralRootfsBytes < 192*1024 {
		t.Errorf("sbx1 EphemeralRootfsBytes = %d, want >= %d", sb1.EphemeralRootfsBytes, 192*1024)
	}
	if len(sb1.Generations) != 2 || sb1.Generations[0] != "gen0" || sb1.Generations[1] != "gen1" {
		t.Errorf("sbx1 generations = %v, want [gen0 gen1]", sb1.Generations)
	}
	if _, zeroExists := report.Sandboxes["sbx-zero"]; zeroExists {
		t.Errorf("untouched zero-block sparse sandbox should not be reported")
	}

	// Pause image for sbx2: ONLY in PauseImages, NOT in Sandboxes or Snapshots
	pi, ok := report.PauseImages["sbx2"]
	if !ok {
		t.Fatalf("missing sbx2 in PauseImages: %+v", report.PauseImages)
	}
	if pi.SnapshotID != "snap-pause99" {
		t.Errorf("pause snapshot id = %q, want snap-pause99", pi.SnapshotID)
	}
	if pi.RootfsBytes < 96*1024 || pi.MemoryBytes < 320*1024 || pi.TotalBytes != pi.RootfsBytes+pi.MemoryBytes {
		t.Errorf("unexpected pause image sizes: %+v", pi)
	}
	if _, leakedToSnap := report.Snapshots["snap-pause99"]; leakedToSnap {
		t.Errorf("pause image snap-pause99 leaked into customer Snapshots")
	}
	if _, leakedToSb := report.Sandboxes["sbx2"]; leakedToSb {
		t.Errorf("pause image leaked into Sandboxes map")
	}

	// Customer snapshots: full vs fs-only
	snFull, ok := report.Snapshots["snap-full1"]
	if !ok || snFull.Mode != "full" || snFull.RootfsBytes < 80*1024 || snFull.MemoryBytes < 160*1024 {
		t.Errorf("unexpected full snapshot: %+v (ok=%v)", snFull, ok)
	}
	snFS, ok := report.Snapshots["snap-fs1"]
	if !ok || snFS.Mode != "fs-only" || snFS.RootfsBytes < 48*1024 || snFS.MemoryBytes != 0 {
		t.Errorf("unexpected fs-only snapshot: %+v (ok=%v)", snFS, ok)
	}

	// Templates: counted once including ext4 artifact; build-rootfs excluded
	tpl, ok := report.Templates["tpl-base1"]
	if !ok {
		t.Fatalf("missing tpl-base1 in Templates: %+v", report.Templates)
	}
	if tpl.RootfsBytes < 256*1024 || tpl.MemoryBytes < 128*1024 || tpl.Ext4ArtifactBytes < 64*1024 {
		t.Errorf("unexpected template sizes: %+v", tpl)
	}
	if tpl.TotalBytes != tpl.RootfsBytes+tpl.MemoryBytes+tpl.Ext4ArtifactBytes {
		t.Errorf("template TotalBytes mismatch: %+v", tpl)
	}
	// Verify build-rootfs (512 KiB) was NOT added to RootfsBytes
	if tpl.RootfsBytes >= 512*1024 {
		t.Errorf("temporary build-rootfs appears to have been counted in template RootfsBytes: %d", tpl.RootfsBytes)
	}

	// Persistent volume: shared across 2 mounts, measured once (not 2x)
	vol, ok := report.Volumes["vol-shared1"]
	if !ok {
		t.Fatalf("missing vol-shared1 in Volumes: %+v", report.Volumes)
	}
	if vol.MountCount != 2 {
		t.Errorf("vol MountCount = %d, want 2", vol.MountCount)
	}
	if vol.MeasuredBytes < 100*1024 || vol.MeasuredBytes >= 200*1024 {
		t.Errorf("vol MeasuredBytes = %d, expected ~100KiB (not doubled)", vol.MeasuredBytes)
	}
}

func TestScanNodeStorage_BlindRootNeverFabricatesZeros(t *testing.T) {
	report := ScanNodeStorage(context.Background(), StorageProbeConfig{
		Backend:     "xfs",
		ObjectsRoot: "/nonexistent/path/that/does/not/exist/xfs/objects",
	})
	if report.Status != StorageStatusBlind {
		t.Fatalf("status = %q, want %q", report.Status, StorageStatusBlind)
	}
	if report.Error == "" {
		t.Errorf("expected non-empty error on blind storage scan")
	}
	if report.Sandboxes != nil || report.Snapshots != nil || report.PauseImages != nil {
		t.Errorf("blind report must leave maps nil so consumers never interpret absence as zero: %+v", report)
	}
}

func TestScanNodeStorage_CubestorOverlayAndMixedRolloutNoDoubleCount(t *testing.T) {
	tmp := t.TempDir()
	xfsObjects := filepath.Join(tmp, "xfs", "objects", "volumes")
	cubestorLocal := filepath.Join(tmp, "cubestor", "local")
	cubestorShared := filepath.Join(tmp, "cubestor", "share")
	cubestorPackages := filepath.Join(tmp, "cubestor", "packages")

	// 1. Existing XFS sandbox during mixed XFS + Cubestor rollout
	writeSizedFile(t, filepath.Join(xfsObjects, "tpl-old-rootfs", "sb-sbx-xfs-rootfs-gen0"), 64*1024)

	// 2. Running Cubestor sandbox present in both local (dirty 128 KiB) and R2 share (baseline 64 KiB):
	// must take max (128 KiB), never sum (192 KiB).
	writeSizedFile(t, filepath.Join(cubestorLocal, "sb-sbx-r2-rootfs-gen0"), 128*1024)
	writeSizedFile(t, filepath.Join(cubestorShared, "sb-sbx-r2-rootfs-gen0"), 64*1024)

	// 3. Paused Cubestor sandbox whose local layer was reclaimed down to a 4 KiB header
	// while the full 256 KiB rootfs + 512 KiB memory image live on R2 share,
	// with pause metadata under cubestor/packages/pause-snapshots/.
	writeSizedFile(t, filepath.Join(cubestorLocal, "tpl-snap-p1-rootfs"), 4*1024)
	writeSizedFile(t, filepath.Join(cubestorShared, "tpl-snap-p1-rootfs"), 256*1024)
	writeSizedFile(t, filepath.Join(cubestorShared, "tpl-snap-p1-memory"), 512*1024)
	pauseMeta := filepath.Join(cubestorPackages, "pause-snapshots", "snap-p1", "metadata", "sandbox_spec.json")
	if err := os.MkdirAll(filepath.Dir(pauseMeta), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pauseMeta, []byte(`{"sandbox_id":"sbx-paused-r2"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 4. Customer fs-only snapshot synced to R2 share with metadata in cubestor/share/snapshots/.
	writeSizedFile(t, filepath.Join(cubestorShared, "tpl-snap-c1-rootfs"), 96*1024)
	snapMeta := filepath.Join(cubestorShared, "snapshots", "snap-c1", "metadata", "catalog.json")
	if err := os.MkdirAll(filepath.Dir(snapMeta), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapMeta, []byte(`{"mode":"fs-only"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 5. Pure Cubestor config (primary ObjectsRoot absent -> still Measured via Cubestor overlay)
	pureReport := ScanNodeStorage(context.Background(), StorageProbeConfig{
		Backend:              "cubestor",
		ObjectsRoot:          filepath.Join(tmp, "cubestor", "objects", "volumes"),
		CubestorLocalRoot:    cubestorLocal,
		CubestorSharedRoot:   cubestorShared,
		CubestorPackagesRoot: cubestorPackages,
	})
	if pureReport.Status != StorageStatusMeasured {
		t.Fatalf("pure cubestor status = %q, want %q (err=%s)", pureReport.Status, StorageStatusMeasured, pureReport.Error)
	}
	sbR2, ok := pureReport.Sandboxes["sbx-r2"]
	if !ok {
		t.Fatalf("missing sbx-r2 in pure Cubestor report: %+v", pureReport.Sandboxes)
	}
	if sbR2.EphemeralRootfsBytes < 128*1024 || sbR2.EphemeralRootfsBytes >= 192*1024 {
		t.Errorf("sbx-r2 bytes = %d, expected ~128KiB (max of local/share, never summed)", sbR2.EphemeralRootfsBytes)
	}
	pi, ok := pureReport.PauseImages["sbx-paused-r2"]
	if !ok {
		t.Fatalf("missing paused Cubestor sandbox sbx-paused-r2 in PauseImages: %+v", pureReport.PauseImages)
	}
	if pi.RootfsBytes < 256*1024 || pi.MemoryBytes < 512*1024 {
		t.Errorf("reclaimed Cubestor pause image must reflect R2 share bytes, got: %+v", pi)
	}
	if _, leaked := pureReport.Snapshots["snap-p1"]; leaked {
		t.Errorf("Cubestor pause image snap-p1 leaked into customer Snapshots")
	}
	snC1, ok := pureReport.Snapshots["snap-c1"]
	if !ok || snC1.Mode != "fs-only" || snC1.RootfsBytes < 96*1024 {
		t.Errorf("unexpected Cubestor R2 fs-only snapshot: %+v (ok=%v)", snC1, ok)
	}

	// 6. Mixed rollout node (Backend="xfs" with Cubestor overlay also active) must bill BOTH XFS and Cubestor VMs.
	mixedReport := ScanNodeStorage(context.Background(), StorageProbeConfig{
		Backend:              "xfs",
		ObjectsRoot:          xfsObjects,
		CubestorLocalRoot:    cubestorLocal,
		CubestorSharedRoot:   cubestorShared,
		CubestorPackagesRoot: cubestorPackages,
	})
	if mixedReport.Status != StorageStatusMeasured {
		t.Fatalf("mixed status = %q, want %q (err=%s)", mixedReport.Status, StorageStatusMeasured, mixedReport.Error)
	}
	if _, ok := mixedReport.Sandboxes["sbx-xfs"]; !ok {
		t.Errorf("mixed report missing XFS sandbox sbx-xfs")
	}
	if _, ok := mixedReport.Sandboxes["sbx-r2"]; !ok {
		t.Errorf("mixed report missing Cubestor sandbox sbx-r2")
	}
	if _, ok := mixedReport.PauseImages["sbx-paused-r2"]; !ok {
		t.Errorf("mixed report missing Cubestor pause image sbx-paused-r2")
	}
}

func TestScanNodeStorage_ParallelCubestorSharedOverlayDeterministic(t *testing.T) {
	tmp := t.TempDir()
	cubestorLocal := filepath.Join(tmp, "cubestor", "local")
	cubestorShared := filepath.Join(tmp, "cubestor", "share")

	const count = 32
	for i := 0; i < count; i++ {
		tplName := fmt.Sprintf("tpl-parallel%02d-rootfs", i)
		writeSizedFile(t, filepath.Join(cubestorShared, tplName), 16*1024)
		sbName := fmt.Sprintf("sb-psbx%02d-rootfs-gen0", i)
		writeSizedFile(t, filepath.Join(cubestorShared, sbName), 32*1024)
		if i%4 == 0 {
			// Local hot layer larger than shared layer: must pick max without double counting.
			writeSizedFile(t, filepath.Join(cubestorLocal, sbName), 64*1024)
		}
	}

	report := ScanNodeStorage(context.Background(), StorageProbeConfig{
		Backend:            "cubestor",
		CubestorLocalRoot:  cubestorLocal,
		CubestorSharedRoot: cubestorShared,
	})
	if report.Status != StorageStatusMeasured {
		t.Fatalf("status = %q, want %q (err=%s)", report.Status, StorageStatusMeasured, report.Error)
	}
	if len(report.Templates) != count {
		t.Fatalf("templates count = %d, want %d", len(report.Templates), count)
	}
	if len(report.Sandboxes) != count {
		t.Fatalf("sandboxes count = %d, want %d", len(report.Sandboxes), count)
	}
	for i := 0; i < count; i++ {
		sbID := fmt.Sprintf("psbx%02d", i)
		sb, ok := report.Sandboxes[sbID]
		if !ok {
			t.Fatalf("missing sandbox %s", sbID)
		}
		wantMin := uint64(32 * 1024)
		if i%4 == 0 {
			wantMin = 64 * 1024
		}
		if sb.EphemeralRootfsBytes < wantMin {
			t.Errorf("sandbox %s bytes = %d, want >= %d", sbID, sb.EphemeralRootfsBytes, wantMin)
		}
	}
}
