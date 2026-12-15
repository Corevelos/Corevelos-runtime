// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package metering

import (
	"os"
	"sync"
	"syscall"
	"unsafe"
)

const (
	// Linux FS_IOC_FIEMAP ioctl command: _IOWR('f', 11, struct fiemap)
	fsIOCFiemap = 0xC020660B

	// Linux filesystem magic numbers known not to support FS_IOC_FIEMAP.
	// Skipping open()+FS_IOC_FIEMAP(FIEMAP_FLAG_SYNC)+close() on FUSE/NFS mounts
	// avoids hundreds of wasted WAN FUSE FSYNC round-trips (e.g. JuiceFS over
	// WireGuard) while keeping full FIEMAP accuracy on local XFS/ext4/btrfs.
	fuseSuperMagic uint64 = 0x65735546 // FUSE_SUPER_MAGIC
	nfsSuperMagic  uint64 = 0x6969     // NFS_SUPER_MAGIC

	fiemapFlagSync         = 0x00000001
	fiemapExtentLast       = 0x00000001
	fiemapExtentDelalloc   = 0x00000004
	fiemapExtentUnwritten  = 0x00000800
	fiemapExtentShared     = 0x00002000
	fiemapBatchExtentCount = 64
)

// fiemapSupportByDev caches per-filesystem-device FIEMAP support (`st.Dev` -> bool)
// so non-FIEMAP mounts (such as FUSE/JuiceFS) never incur repeated open/ioctl/close
// syscalls on every 15s metering sweep.
var fiemapSupportByDev sync.Map

type fiemapHeader struct {
	Start         uint64
	Length        uint64
	Flags         uint32
	MappedExtents uint32
	ExtentCount   uint32
	Reserved      uint32
}

type fiemapExtent struct {
	Logical    uint64
	Physical   uint64
	Length     uint64
	Reserved64 [2]uint64
	Flags      uint32
	Reserved32 [3]uint32
}

type fiemapReq struct {
	Header  fiemapHeader
	Extents [fiemapBatchExtentCount]fiemapExtent
}

// filePhysicalStats holds both st_blocks physical allocation and (when
// supported by the filesystem, e.g. XFS/btrfs/ext4) FIEMAP exclusive vs shared
// extent byte attribution.
type filePhysicalStats struct {
	ApparentBytes  uint64
	AllocatedBytes uint64 // st_blocks * 512
	ExclusiveBytes uint64 // non-shared extents (or AllocatedBytes if FIEMAP unsupported)
	SharedBytes    uint64 // FIEMAP_EXTENT_SHARED extents
	Method         string // ExclusiveMethodFIEMAP or ExclusiveMethodStBlocks
}

func deviceSupportsFIEMAP(dev uint64, path string) bool {
	if v, ok := fiemapSupportByDev.Load(dev); ok {
		return v.(bool)
	}
	var sfs syscall.Statfs_t
	if err := syscall.Statfs(path, &sfs); err == nil {
		switch uint64(sfs.Type) {
		case fuseSuperMagic, nfsSuperMagic:
			fiemapSupportByDev.Store(dev, false)
			return false
		}
	}
	return true
}

func statFilePhysical(path string) (filePhysicalStats, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return filePhysicalStats{}, err
	}
	if !info.Mode().IsRegular() {
		return filePhysicalStats{}, nil
	}
	var allocated uint64
	var dev uint64
	var hasDev bool
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		dev = uint64(st.Dev)
		hasDev = true
		if st.Blocks > 0 {
			allocated = uint64(st.Blocks) * 512
		}
	}
	apparent := uint64(0)
	if info.Size() > 0 {
		apparent = uint64(info.Size())
	}
	res := filePhysicalStats{
		ApparentBytes:  apparent,
		AllocatedBytes: allocated,
		ExclusiveBytes: allocated,
		SharedBytes:    0,
		Method:         ExclusiveMethodStBlocks,
	}
	if allocated == 0 {
		return res, nil
	}
	if !hasDev || deviceSupportsFIEMAP(dev, path) {
		if excl, shared, unsupported, ok := queryFileExtentsFIEMAP(path, apparent); ok {
			res.ExclusiveBytes = excl
			res.SharedBytes = shared
			res.Method = ExclusiveMethodFIEMAP
		} else if unsupported && hasDev {
			fiemapSupportByDev.Store(dev, false)
		}
	}
	return res, nil
}

func queryFileExtentsFIEMAP(path string, fileLen uint64) (exclusiveBytes, sharedBytes uint64, unsupported bool, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, false, false
	}
	defer f.Close()

	if fileLen == 0 {
		return 0, 0, false, true
	}

	var start uint64
	for start < fileLen {
		var req fiemapReq
		req.Header.Start = start
		req.Header.Length = ^uint64(0) - start
		req.Header.Flags = fiemapFlagSync
		req.Header.ExtentCount = fiemapBatchExtentCount

		_, _, errno := syscall.Syscall(
			syscall.SYS_IOCTL,
			f.Fd(),
			uintptr(fsIOCFiemap),
			uintptr(unsafe.Pointer(&req)),
		)
		if errno != 0 {
			isUnsupported := errno == syscall.EOPNOTSUPP || errno == syscall.ENOTTY || errno == syscall.ENOSYS
			return 0, 0, isUnsupported, false
		}
		if req.Header.MappedExtents == 0 {
			break
		}
		var lastEnd uint64
		hitLast := false
		for i := uint32(0); i < req.Header.MappedExtents && i < fiemapBatchExtentCount; i++ {
			ext := req.Extents[i]
			if ext.Flags&fiemapExtentUnwritten == 0 {
				if ext.Flags&fiemapExtentShared != 0 {
					sharedBytes += ext.Length
				} else {
					exclusiveBytes += ext.Length
				}
			}
			end := ext.Logical + ext.Length
			if end > lastEnd {
				lastEnd = end
			}
			if ext.Flags&fiemapExtentLast != 0 {
				hitLast = true
			}
		}
		if hitLast || lastEnd <= start {
			break
		}
		start = lastEnd
	}
	return exclusiveBytes, sharedBytes, false, true
}
