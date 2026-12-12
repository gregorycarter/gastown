package cmd

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/checkpoint"
	"github.com/steveyegge/gastown/internal/git"
)

func autosquashGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func autosquashCommit(t *testing.T, dir, file, content, msg string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	autosquashGit(t, dir, "add", file)
	autosquashGit(t, dir, "commit", "-q", "-m", msg)
	return autosquashGit(t, dir, "rev-parse", "HEAD")
}

// A polecat clone with a bare origin holding main and the polecat branch.
func autosquashRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	origin := filepath.Join(root, "origin.git")
	work := filepath.Join(root, "work")
	autosquashGit(t, root, "init", "-q", "--bare", "-b", "main", origin)
	autosquashGit(t, root, "clone", "-q", origin, work)
	autosquashGit(t, work, "config", "user.email", "t@example.com")
	autosquashGit(t, work, "config", "user.name", "T")
	autosquashCommit(t, work, "README", "x", "initial")
	autosquashGit(t, work, "push", "-q", "origin", "HEAD:main")
	autosquashGit(t, work, "checkout", "-q", "-b", "polecat/rust/kasb-1")
	return work
}

func TestSquashDoneAutoCheckpoints_UnpushedBranch(t *testing.T) {
	work := autosquashRepo(t)
	autosquashCommit(t, work, "a", "1", checkpoint.WIPCommitPrefix)
	autosquashCommit(t, work, "a", "2", checkpoint.WIPCommitPrefix)
	autosquashCommit(t, work, "b", "3", "fix: the real change")

	res, skip, err := squashDoneAutoCheckpoints(git.NewGit(work), "polecat/rust/kasb-1", "origin/main", "kasb-1")
	if err != nil || skip != "" || !res.Squashed || len(res.Folded) != 2 {
		t.Fatalf("res=%+v skip=%q err=%v", res, skip, err)
	}
	if got := autosquashGit(t, work, "log", "--format=%s", "origin/main..HEAD"); got != "fix: the real change" {
		t.Fatalf("pushed branch would carry %q", got)
	}
}

func TestSquashDoneAutoCheckpoints_KeepsPushedTipAsParent(t *testing.T) {
	work := autosquashRepo(t)
	autosquashCommit(t, work, "a", "1", "feat: pushed")
	autosquashGit(t, work, "push", "-q", "origin", "HEAD:polecat/rust/kasb-1")
	pushed := autosquashGit(t, work, "rev-parse", "HEAD")
	autosquashCommit(t, work, "b", "2", checkpoint.WIPCommitPrefix)
	autosquashCommit(t, work, "c", "3", "fix: after review")

	res, skip, err := squashDoneAutoCheckpoints(git.NewGit(work), "polecat/rust/kasb-1", "origin/main", "kasb-1")
	if err != nil || skip != "" || !res.Squashed {
		t.Fatalf("res=%+v skip=%q err=%v", res, skip, err)
	}
	if got := autosquashGit(t, work, "rev-parse", "HEAD~1"); got != pushed {
		t.Fatalf("published tip %s must stay the parent, got %s", pushed, got)
	}
	// A plain fast-forward push now succeeds: no force needed.
	autosquashGit(t, work, "push", "-q", "origin", "HEAD:polecat/rust/kasb-1")
}

func TestSquashDoneAutoCheckpoints_DivergedTipIsLeftAlone(t *testing.T) {
	work := autosquashRepo(t)
	autosquashCommit(t, work, "a", "1", "feat: pushed then rewritten")
	autosquashGit(t, work, "push", "-q", "origin", "HEAD:polecat/rust/kasb-1")
	autosquashGit(t, work, "commit", "-q", "--amend", "-m", "feat: rewritten locally")
	head := autosquashCommit(t, work, "b", "2", checkpoint.WIPCommitPrefix)

	res, skip, err := squashDoneAutoCheckpoints(git.NewGit(work), "polecat/rust/kasb-1", "origin/main", "kasb-1")
	if err != nil || res.Squashed || skip == "" {
		t.Fatalf("diverged branch must be left alone: res=%+v skip=%q err=%v", res, skip, err)
	}
	if autosquashGit(t, work, "rev-parse", "HEAD") != head {
		t.Fatal("HEAD moved")
	}
}

func TestSquashDoneAutoCheckpoints_NoAutoCommitsSameSHA(t *testing.T) {
	work := autosquashRepo(t)
	head := autosquashCommit(t, work, "a", "1", "WIP: a person's own work in progress")

	res, skip, err := squashDoneAutoCheckpoints(git.NewGit(work), "polecat/rust/kasb-1", "origin/main", "kasb-1")
	if err != nil || res.Squashed || autosquashGit(t, work, "rev-parse", "HEAD") != head {
		t.Fatalf("res=%+v skip=%q err=%v", res, skip, err)
	}
}

// Review finding: main merged into the branch after a push makes the pushed
// tip and the merge-base diverge; squashing from the merge-base would drop the
// pushed tip and force a lease push over published history.
func TestSquashDoneAutoCheckpoints_MainMergedAfterPushIsLeftAlone(t *testing.T) {
	work := autosquashRepo(t)
	autosquashCommit(t, work, "a", "1", "feat: pushed")
	autosquashGit(t, work, "push", "-q", "origin", "HEAD:polecat/rust/kasb-1")
	// main advances, and the polecat merges it in.
	autosquashGit(t, work, "checkout", "-q", "main")
	autosquashCommit(t, work, "m", "1", "main: unrelated")
	autosquashGit(t, work, "push", "-q", "origin", "HEAD:main")
	autosquashGit(t, work, "checkout", "-q", "polecat/rust/kasb-1")
	autosquashGit(t, work, "fetch", "-q", "origin")
	autosquashGit(t, work, "merge", "-q", "--no-edit", "origin/main")
	head := autosquashCommit(t, work, "b", "2", checkpoint.WIPCommitPrefix)

	res, skip, err := squashDoneAutoCheckpoints(git.NewGit(work), "polecat/rust/kasb-1", "origin/main", "kasb-1")
	if err != nil || res.Squashed || skip == "" {
		t.Fatalf("diverged tip and merge-base must skip: res=%+v skip=%q err=%v", res, skip, err)
	}
	if autosquashGit(t, work, "rev-parse", "HEAD") != head {
		t.Fatal("HEAD moved")
	}
}
