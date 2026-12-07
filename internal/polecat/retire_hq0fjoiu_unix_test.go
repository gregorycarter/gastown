//go:build !windows

package polecat

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// Item 1: a failed copy removes only the partial copy and keeps the worktree.
func TestRetireKeepsWorktreeWhenCrossDeviceCopyFails(t *testing.T) {
	f := newRetirementFixture(t)
	injectEXDEV(t)
	delivery := filepath.Join(f.clone, ".delivery")
	if err := os.MkdirAll(delivery, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(delivery, "a-receipt.json"), []byte("kept"), 0600); err != nil {
		t.Fatal(err)
	}
	// A FIFO is not evidence the copy supports: the copy fails part-way.
	if err := syscall.Mkfifo(filepath.Join(delivery, "z-pipe"), 0600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	r, err := f.manager.RetireMerged("toast", false)
	if err == nil || r.Status == "retired" {
		t.Fatalf("copy failure must not retire: %+v %v", r, err)
	}
	if !strings.Contains(err.Error(), "worktree retained") {
		t.Fatalf("error: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(delivery, "a-receipt.json")); err != nil || string(data) != "kept" {
		t.Fatal("source evidence touched")
	}
	if _, err := os.Stat(filepath.Join(f.clone, ".git")); err != nil {
		t.Fatal("worktree removed after failed copy")
	}
	archives, _ := filepath.Glob(filepath.Join(filepath.Dir(filepath.Dir(filepath.Dir(f.clone))), ".runtime", "polecat-retirements", "toast", "*", "delivery"))
	if len(archives) != 0 {
		t.Fatalf("partial copy left behind: %v", archives)
	}
}
