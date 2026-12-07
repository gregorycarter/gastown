//go:build !windows

package polecat

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/steveyegge/gastown/internal/git"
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

// Review of hq-0fjoiu: `git worktree remove --force` can delete .delivery and
// then fail on a read-only directory elsewhere in the checkout. The copy must
// survive whenever the source is no longer intact.
func TestRetireKeepsCopyWhenRemovalDeletedSourceEvidence(t *testing.T) {
	f := newRetirementFixture(t)
	injectEXDEV(t)
	delivery := filepath.Join(f.clone, ".delivery")
	if err := os.MkdirAll(delivery, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(delivery, "receipt.json"), []byte("only copy"), 0600); err != nil {
		t.Fatal(err)
	}
	orig := retireWorktreeRemove
	retireWorktreeRemove = func(_ *git.Git, clone string) error {
		// Partial deletion followed by a failure, as git does it.
		if err := os.RemoveAll(filepath.Join(clone, ".delivery")); err != nil {
			t.Fatal(err)
		}
		return errors.New("git worktree: error: failed to delete: Permission denied")
	}
	t.Cleanup(func() { retireWorktreeRemove = orig })
	r, err := f.manager.RetireMerged("toast", false)
	if err == nil || r.Status == "retired" || !strings.Contains(err.Error(), "verified copy kept") {
		t.Fatalf("%+v %v", r, err)
	}
	copies, _ := filepath.Glob(filepath.Join(retirementArchiveRoot(f), "*", "delivery", "receipt.json"))
	if len(copies) != 1 {
		t.Fatalf("evidence lost: copies=%v", copies)
	}
	if data, _ := os.ReadFile(copies[0]); string(data) != "only copy" {
		t.Fatal("copy content")
	}
}

// The same with a real read-only directory outside .delivery: whatever order
// git deletes in, the evidence survives in the checkout or in the archive.
func TestRetireReadOnlyDirOutsideDeliveryNeverLosesEvidence(t *testing.T) {
	f := newRetirementFixture(t)
	injectEXDEV(t)
	delivery := filepath.Join(f.clone, ".delivery")
	if err := os.MkdirAll(delivery, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(delivery, "receipt.json"), []byte("evidence"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"aa-readonly", "zz-readonly"} {
		ro := filepath.Join(f.clone, ".codegraph", name)
		if err := os.MkdirAll(ro, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ro, "pinned"), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(ro, 0500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(ro, 0700) })
	}
	r, err := f.manager.RetireMerged("toast", false)
	if err == nil && r.Status == "retired" {
		t.Skip("git removed the read-only directory on this platform")
	}
	src, srcErr := os.ReadFile(filepath.Join(delivery, "receipt.json"))
	copies, _ := filepath.Glob(filepath.Join(retirementArchiveRoot(f), "*", "delivery", "receipt.json"))
	t.Logf("retire err=%v; source present=%v; archive copies=%d", err, srcErr == nil, len(copies))
	if (srcErr != nil || string(src) != "evidence") && len(copies) != 1 {
		t.Fatalf("evidence lost: source err=%v copies=%v retire=%+v %v", srcErr, copies, r, err)
	}
	if srcErr == nil && len(copies) != 0 {
		t.Fatalf("intact source but duplicate copy kept: %v", copies)
	}
}

func retirementArchiveRoot(f *retirementFixture) string {
	return filepath.Join(filepath.Dir(filepath.Dir(filepath.Dir(f.clone))), ".runtime", "polecat-retirements", "toast")
}
