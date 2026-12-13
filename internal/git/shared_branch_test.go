package git

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func gitOut(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// sharedBranchRepo returns a repo whose branch "feature" is checked out in a
// linked worktree wtA (the "original worker"); the main checkout is detached.
func sharedBranchRepo(t *testing.T) (repo, wtA string) {
	t.Helper()
	repo = initTestRepo(t)
	runGit(t, repo, "checkout", "-b", "feature")
	writeFile(t, filepath.Join(repo, "a.txt"), "v1\n")
	runGit(t, repo, "add", "a.txt")
	runGit(t, repo, "commit", "-m", "old tip")
	runGit(t, repo, "checkout", "--detach")
	wtA = filepath.Join(t.TempDir(), "a")
	runGit(t, repo, "worktree", "add", wtA, "feature")
	return repo, wtA
}

// moveFeatureUnderneath simulates another worktree rebasing "feature": a new
// commit becomes the branch tip without wtA's index or files changing.
func moveFeatureUnderneath(t *testing.T, repo string) string {
	t.Helper()
	runGit(t, repo, "checkout", "--detach", "feature")
	writeFile(t, filepath.Join(repo, "a.txt"), "v2 from main\n")
	writeFile(t, filepath.Join(repo, "b.txt"), "landed on main\n")
	runGit(t, repo, "add", "a.txt", "b.txt")
	runGit(t, repo, "commit", "-m", "rebased tip")
	tip := gitOut(t, repo, "rev-parse", "HEAD")
	runGit(t, repo, "update-ref", "refs/heads/feature", tip)
	return tip
}

func TestStaleIndexReason_RefMovedUnderneathWorktree(t *testing.T) {
	repo, wtA := sharedBranchRepo(t)
	tip := moveFeatureUnderneath(t, repo)

	if got := gitOut(t, wtA, "rev-parse", "HEAD"); got != tip {
		t.Fatalf("setup: wtA HEAD = %s, want moved tip %s", got, tip)
	}
	reason := StaleIndexReason(wtA)
	if !strings.Contains(reason, "earlier tip") || !strings.Contains(reason, "feature") {
		t.Fatalf("StaleIndexReason = %q, want an earlier-tip refusal for feature", reason)
	}
	if hint := StaleIndexRecoveryHint(wtA); !strings.Contains(hint, "git reset --hard origin/feature") {
		t.Fatalf("recovery hint = %q", hint)
	}
}

func TestStaleIndexReason_NormalStagedWorkIsAllowed(t *testing.T) {
	_, wtA := sharedBranchRepo(t)
	writeFile(t, filepath.Join(wtA, "a.txt"), "v1\nmy change\n")
	writeFile(t, filepath.Join(wtA, "new.txt"), "new work\n")
	runGit(t, wtA, "add", "a.txt")

	if reason := StaleIndexReason(wtA); reason != "" {
		t.Fatalf("StaleIndexReason = %q for an ordinary staged change, want \"\"", reason)
	}
}

func TestMassRevertReason(t *testing.T) {
	repo := initTestRepo(t)
	body := strings.Repeat("line\n", 100)
	for i := 0; i < 30; i++ {
		writeFile(t, filepath.Join(repo, "pkg", "f"+string(rune('a'+i%26))+string(rune('a'+i/26))+".txt"), body)
	}
	runGit(t, repo, "add", "-A")
	runGit(t, repo, "commit", "-m", "many files")

	// A few small edits: fine.
	writeFile(t, filepath.Join(repo, "pkg", "faa.txt"), strings.Repeat("line\n", 90))
	if reason := MassRevertReason(repo); reason != "" {
		t.Fatalf("MassRevertReason = %q for a small edit", reason)
	}

	// Emptying every file (3000 lines across 30 files): refused.
	for i := 0; i < 30; i++ {
		writeFile(t, filepath.Join(repo, "pkg", "f"+string(rune('a'+i%26))+string(rune('a'+i/26))+".txt"), "")
	}
	if reason := MassRevertReason(repo); !strings.Contains(reason, "removes 3000 lines across 30 files") {
		t.Fatalf("MassRevertReason = %q, want a mass-removal refusal", reason)
	}
}

func TestReleaseBranchFromOtherWorktrees_DetachesWithoutTouchingFiles(t *testing.T) {
	repo, wtA := sharedBranchRepo(t)
	headBefore := gitOut(t, wtA, "rev-parse", "HEAD")
	writeFile(t, filepath.Join(wtA, "a.txt"), "uncommitted work\n")
	runGit(t, wtA, "add", "a.txt")
	indexBefore := gitOut(t, wtA, "write-tree")

	wtB := filepath.Join(t.TempDir(), "b")
	g := NewGit(repo)

	// Without the release, a non-forced add of the held branch is refused.
	if err := g.WorktreeAddExisting(wtB, "feature"); err == nil {
		t.Fatal("WorktreeAddExisting succeeded while wtA holds feature; git should refuse")
	}
	_ = os.RemoveAll(wtB)

	detached, err := g.ReleaseBranchFromOtherWorktrees("feature", wtB)
	if err != nil {
		t.Fatalf("ReleaseBranchFromOtherWorktrees: %v", err)
	}
	if len(detached) != 1 || canonicalPath(detached[0]) != canonicalPath(wtA) {
		t.Fatalf("detached = %v, want [%s]", detached, wtA)
	}
	if out, _ := exec.Command("git", "-C", wtA, "symbolic-ref", "-q", "HEAD").Output(); len(out) != 0 {
		t.Fatalf("wtA still on a branch: %s", out)
	}
	if got := gitOut(t, wtA, "rev-parse", "HEAD"); got != headBefore {
		t.Fatalf("wtA HEAD moved to %s, want %s", got, headBefore)
	}
	if got := gitOut(t, wtA, "write-tree"); got != indexBefore {
		t.Fatal("wtA index changed by the release")
	}
	if data, _ := os.ReadFile(filepath.Join(wtA, "a.txt")); string(data) != "uncommitted work\n" {
		t.Fatalf("wtA file changed by the release: %q", data)
	}

	if err := g.WorktreeAddExisting(wtB, "feature"); err != nil {
		t.Fatalf("WorktreeAddExisting after release: %v", err)
	}

	// The new worker's rebase no longer moves wtA.
	moveFeatureUnderneath(t, repo)
	if got := gitOut(t, wtA, "rev-parse", "HEAD"); got != headBefore {
		t.Fatalf("wtA HEAD moved with feature after release: %s", got)
	}
}

func TestReleaseBranchFromOtherWorktrees_KeepPathIsLeftAlone(t *testing.T) {
	repo, wtA := sharedBranchRepo(t)
	detached, err := NewGit(repo).ReleaseBranchFromOtherWorktrees("feature", wtA)
	if err != nil || len(detached) != 0 {
		t.Fatalf("release with keepPath=wtA: detached=%v err=%v, want none", detached, err)
	}
	if got := gitOut(t, wtA, "symbolic-ref", "--short", "HEAD"); got != "feature" {
		t.Fatalf("wtA branch = %q, want feature", got)
	}
}

func TestReleaseBranchFromOtherWorktrees_RefusesMidRebase(t *testing.T) {
	repo, wtA := sharedBranchRepo(t)
	gitDir := gitOut(t, wtA, "rev-parse", "--absolute-git-dir")
	if err := os.MkdirAll(filepath.Join(gitDir, "rebase-merge"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := NewGit(repo).ReleaseBranchFromOtherWorktrees("feature", filepath.Join(t.TempDir(), "b"))
	if err == nil || !strings.Contains(err.Error(), "rebase-merge") {
		t.Fatalf("err = %v, want a mid-rebase refusal", err)
	}
	if got := gitOut(t, wtA, "symbolic-ref", "--short", "HEAD"); got != "feature" {
		t.Fatalf("wtA branch = %q after refusal, want feature untouched", got)
	}
}

func TestReleaseBranchFromOtherWorktrees_PrunesMissingWorktree(t *testing.T) {
	repo, wtA := sharedBranchRepo(t)
	if err := os.RemoveAll(wtA); err != nil {
		t.Fatal(err)
	}
	wtB := filepath.Join(t.TempDir(), "b")
	g := NewGit(repo)
	if _, err := g.ReleaseBranchFromOtherWorktrees("feature", wtB); err != nil {
		t.Fatalf("ReleaseBranchFromOtherWorktrees: %v", err)
	}
	if err := g.WorktreeAddExisting(wtB, "feature"); err != nil {
		t.Fatalf("WorktreeAddExisting after pruning the missing holder: %v", err)
	}
}
