package git

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEnsureOwnWorktree(t *testing.T) {
	root := t.TempDir()
	if out, err := exec.Command("git", "-C", root, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v %s", err, out)
	}
	if err := EnsureOwnWorktree(root); err != nil {
		t.Fatalf("a repo root is its own worktree: %v", err)
	}
	// A polecat skeleton: a plain directory inside another repository.
	skeleton := filepath.Join(root, "polecats", "nuka", "kasb_core", ".delivery")
	if err := os.MkdirAll(skeleton, 0o755); err != nil {
		t.Fatal(err)
	}
	err := EnsureOwnWorktree(filepath.Dir(skeleton))
	if !errors.Is(err, ErrNotOwnWorktree) || !strings.Contains(err.Error(), "resolves upward") {
		t.Fatalf("a skeleton inside another repo must be refused: %v", err)
	}
	outside := t.TempDir()
	if err := EnsureOwnWorktree(outside); !errors.Is(err, ErrNotOwnWorktree) {
		t.Fatalf("a directory outside any repo must be refused: %v", err)
	}
	if err := EnsureOwnWorktree(filepath.Join(outside, "missing")); !errors.Is(err, ErrNotOwnWorktree) {
		t.Fatalf("a missing directory must be refused: %v", err)
	}
}
