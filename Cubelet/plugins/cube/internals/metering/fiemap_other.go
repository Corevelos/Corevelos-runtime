// Copyright (c) 2026 Corevelos.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package metering

import "os"

type filePhysicalStats struct {
	ApparentBytes  uint64
	AllocatedBytes uint64
	ExclusiveBytes uint64
	SharedBytes    uint64
	Method         string
}

func statFilePhysical(path string) (filePhysicalStats, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return filePhysicalStats{}, err
	}
	if !info.Mode().IsRegular() {
		return filePhysicalStats{}, nil
	}
	var sz uint64
	if info.Size() > 0 {
		sz = uint64(info.Size())
	}
	return filePhysicalStats{
		ApparentBytes:  sz,
		AllocatedBytes: sz,
		ExclusiveBytes: sz,
		SharedBytes:    0,
		Method:         ExclusiveMethodStBlocks,
	}, nil
}
