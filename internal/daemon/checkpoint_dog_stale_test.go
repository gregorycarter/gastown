package daemon

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// staleWorktree builds the hq-6e5b6k shape: branch "feature" checked out in
// linked worktree wt, then moved to a new commit from the main checkout, so
// wt's HEAD is the new tip while its index and files are the old tree.
func staleWorktree(t *testing.T) (repo, wt, tip string) {
	t.Helper()
	repo = t.TempDir()
	mustRunGit(t, repo, "init")
	mustRunGit(t, repo, "config", "user.name", "Checkpoint Dog")
	mustRunGit(t, repo, "config", "user.email", "checkpoint@example.com")
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("a.txt", "v1\n")
	mustRunGit(t, repo, "add", "a.txt")
	mustRunGit(t, repo, "commit", "-m", "old tip")
	mustRunGit(t, repo, "branch", "feature")
	mustRunGit(t, repo, "checkout", "--detach")
	wt = filepath.Join(t.TempDir(), "polecat")
	mustRunGit(t, repo, "worktree", "add", wt, "feature")

	mustRunGit(t, repo, "checkout", "--detach", "feature")
	write("a.txt", "v2 from main\n")
	write("b.txt", "landed on main\n")
	mustRunGit(t, repo, "add", "a.txt", "b.txt")
	mustRunGit(t, repo, "commit", "-m", "rebased tip")
	tip = mustRunGit(t, repo, "rev-parse", "HEAD")
	mustRunGit(t, repo, "update-ref", "refs/heads/feature", tip)
	return repo, wt, tip
}

func TestCheckpointWorktreeRefusesWhenHeadMovedUnderneath(t *testing.T) {
	_, wt, tip := staleWorktree(t)
	if got := mustRunGit(t, wt, "status", "--porcelain"); got == "" {
		t.Fatal("setup: stale worktree should look dirty")
	}

	var logBuf bytes.Buffer
	d := &Daemon{logger: log.New(&logBuf, "", 0)}
	if d.checkpointWorktree(wt, "rig", "polecat") {
		t.Fatal("checkpointWorktree committed a stale tree (would revert the branch)")
	}
	if got := mustRunGit(t, wt, "rev-parse", "HEAD"); got != tip {
		t.Fatalf("HEAD = %s, want untouched %s", got, tip)
	}
	if !strings.Contains(logBuf.String(), "REFUSING") || !strings.Contains(logBuf.String(), "earlier tip") {
		t.Fatalf("log = %q, want a REFUSING earlier-tip line", logBuf.String())
	}
}

func TestCheckpointWorktreeStillCheckpointsOrdinaryWork(t *testing.T) {
	repo := t.TempDir()
	mustRunGit(t, repo, "init")
	mustRunGit(t, repo, "config", "user.name", "Checkpoint Dog")
	mustRunGit(t, repo, "config", "user.email", "checkpoint@example.com")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRunGit(t, repo, "add", "a.txt")
	mustRunGit(t, repo, "commit", "-m", "initial")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("v1\nwork in progress\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRunGit(t, repo, "add", "a.txt")

	d := &Daemon{logger: log.New(&bytes.Buffer{}, "", 0)}
	if !d.checkpointWorktree(repo, "rig", "polecat") {
		t.Fatal("checkpointWorktree refused an ordinary small staged change")
	}
	if got := mustRunGit(t, repo, "log", "-1", "--format=%s"); got != "WIP: checkpoint (auto)" {
		t.Fatalf("last commit = %q, want the WIP checkpoint", got)
	}
}
