// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package metering

import (
	"os"
	"syscall"
	"unsafe"
)

const (
	// Linux FS_IOC_FIEMAP ioctl command: _IOWR('f', 11, struct fiemap)
	fsIOCFiemap = 0xC020660B

	fiemapFlagSync         = 0x00000001
	fiemapExtentLast       = 0x00000001
	fiemapExtentDelalloc   = 0x00000004
	fiemapExtentUnwritten  = 0x00000800
	fiemapExtentShared     = 0x00002000
	fiemapBatchExtentCount = 64
)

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

func statFilePhysical(path string) (filePhysicalStats, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return filePhysicalStats{}, err
	}
	if !info.Mode().IsRegular() {
		return filePhysicalStats{}, nil
	}
	var allocated uint64
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Blocks > 0 {
		allocated = uint64(st.Blocks) * 512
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
	if excl, shared, ok := queryFileExtentsFIEMAP(path, apparent); ok {
		res.ExclusiveBytes = excl
		res.SharedBytes = shared
		res.Method = ExclusiveMethodFIEMAP
	}
	return res, nil
}

func queryFileExtentsFIEMAP(path string, fileLen uint64) (exclusiveBytes, sharedBytes uint64, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()

	if fileLen == 0 {
		return 0, 0, true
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
			return 0, 0, false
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
	return exclusiveBytes, sharedBytes, true
}
