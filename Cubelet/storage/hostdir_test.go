// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/utils"
)

func assertHostDirMountCommand(t *testing.T, call []string, bindDest string) {
	t.Helper()
	if len(call) != 4 || call[0] != "/usr/bin/mount" || call[1] != "--rbind" || call[3] != bindDest {
		t.Fatalf("unexpected bind command: got %q", strings.Join(call, " "))
	}
	wantPrefix := fmt.Sprintf("/proc/%d/fd/", os.Getpid())
	if !strings.HasPrefix(call[2], wantPrefix) {
		t.Fatalf("expected bind source under %q, got %q", wantPrefix, call[2])
	}
}

func TestBindHostDirRW(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})

	var calls [][]string
	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		row := append([]string{name}, args...)
		calls = append(calls, row)
		return nil
	}

	src := t.TempDir()
	if err := bindHostDir(context.Background(), src, "/bind/dest", false); err != nil {
		t.Fatalf("bindHostDir returned error: %v", err)
	}

	if len(calls) != 1 {
		t.Fatalf("expected 1 command, got %d", len(calls))
	}
	assertHostDirMountCommand(t, calls[0], "/bind/dest")
}

func TestBindHostDirReadOnlyAddsRemount(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})

	var calls [][]string
	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		row := append([]string{name}, args...)
		calls = append(calls, row)
		return nil
	}

	src := t.TempDir()
	if err := bindHostDir(context.Background(), src, "/bind/dest", true); err != nil {
		t.Fatalf("bindHostDir returned error: %v", err)
	}

	if len(calls) != 2 {
		t.Fatalf("expected 2 commands, got %d", len(calls))
	}

	assertHostDirMountCommand(t, calls[0], "/bind/dest")

	gotRemount := strings.Join(calls[1], " ")
	wantRemount := "/usr/bin/mount -o remount,bind,ro /bind/dest"
	if gotRemount != wantRemount {
		t.Fatalf("unexpected remount command: got %q want %q", gotRemount, wantRemount)
	}
}

func TestBindHostDirTimeout(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})

	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		return context.DeadlineExceeded
	}

	err := bindHostDir(context.Background(), t.TempDir(), "/bind/dest", false)
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout message, got %v", err)
	}
}

func TestBindHostDirCanceled(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})

	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		return context.Canceled
	}

	err := bindHostDir(context.Background(), t.TempDir(), "/bind/dest", false)
	if err == nil {
		t.Fatal("expected canceled error, got nil")
	}
	if !strings.Contains(err.Error(), "canceled") {
		t.Fatalf("expected canceled message, got %v", err)
	}
	if strings.Contains(err.Error(), "timed out") {
		t.Fatalf("did not expect timeout message, got %v", err)
	}
}

func TestBindHostDirMountError(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})

	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		return errors.New("mount failed")
	}

	err := bindHostDir(context.Background(), t.TempDir(), "/bind/dest", false)
	if err == nil {
		t.Fatal("expected mount error, got nil")
	}
	if !strings.Contains(err.Error(), "mount failed") {
		t.Fatalf("expected wrapped mount error, got %v", err)
	}
}

func TestBindHostDirReadOnlyRemountCanceled(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})

	callCount := 0
	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		callCount++
		if callCount == 1 {
			return nil
		}
		return context.Canceled
	}

	err := bindHostDir(context.Background(), t.TempDir(), "/bind/dest", true)
	if err == nil {
		t.Fatal("expected canceled remount error, got nil")
	}
	if !strings.Contains(err.Error(), "remount ro /bind/dest canceled") {
		t.Fatalf("expected remount canceled message, got %v", err)
	}
	if strings.Contains(err.Error(), "timed out") {
		t.Fatalf("did not expect timeout message, got %v", err)
	}
}

func TestBindHostDirRejectsSymlinkSource(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})
	called := false
	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		called = true
		return nil
	}

	root := t.TempDir()
	outside := t.TempDir()
	link := filepath.Join(root, "escape")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	err := bindHostDir(context.Background(), link, "/bind/dest", false)
	if err == nil {
		t.Fatal("expected symlink source error, got nil")
	}
	if called {
		t.Fatal("mount command must not run for symlink source")
	}
	if !strings.Contains(err.Error(), "bind mount") || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected bind mount symlink error, got %v", err)
	}
}

func TestBindHostDirRejectsSymlinkParent(t *testing.T) {
	orig := runHostDirCommand
	t.Cleanup(func() {
		runHostDirCommand = orig
	})
	called := false
	runHostDirCommand = func(ctx context.Context, name string, args ...string) error {
		called = true
		return nil
	}

	root := t.TempDir()
	outside := t.TempDir()
	sub := filepath.Join(outside, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	err := bindHostDir(context.Background(), filepath.Join(root, "escape", "sub"), "/bind/dest", false)
	if err == nil {
		t.Fatal("expected symlink parent error, got nil")
	}
	if called {
		t.Fatal("mount command must not run when a parent component is a symlink")
	}
	if !strings.Contains(err.Error(), "bind mount") || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected bind mount symlink error, got %v", err)
	}
}

func TestOpenHostDirSourceRejectsNonDirectory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if _, err := openHostDirSource(file); err == nil {
		t.Fatal("expected non-directory source error, got nil")
	}
}

func TestDefaultRunHostDirCommandTimeoutKillsProcessGroup(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("sh not available: %v", err)
	}

	pidFile := filepath.Join(t.TempDir(), "sleep.pid")
	script := fmt.Sprintf("sleep 10 & child=$!; printf '%%s' \"$child\" > %q; wait \"$child\"", pidFile)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	start := time.Now()
	err = defaultRunHostDirCommand(ctx, shell, "-c", script)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected timeout to return promptly, took %s", elapsed)
	}

	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read child pid file: %v", err)
	}

	pid, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil {
		t.Fatalf("parse child pid %q: %v", strings.TrimSpace(string(rawPID)), err)
	}

	deadline := time.Now().Add(time.Second)
	id := utils.ProcessIdentity{Pid: pid}
	for id.Status() != utils.LivenessGone {
		if time.Now().After(deadline) {
			t.Fatalf("child process %d still alive after timeout", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestValidateHostDirSourceName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		wantErr bool
	}{
		{name: "hostdir-0"},
		{name: "sdk-cold-start-host"},
		{name: "..", wantErr: true},
		{name: ".", wantErr: true},
		{name: "", wantErr: true},
		{name: "team/member", wantErr: true},
		{name: `team\member`, wantErr: true},
		{name: "/abs", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateHostDirSourceName(tt.name)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}
