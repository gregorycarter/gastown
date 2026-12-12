package checkpoint

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func commitAs(t *testing.T, dir, file, content, msg, author string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", file)
	args := []string{"commit", "-m", msg}
	if author != "" {
		args = append(args, "--author="+author, "--date=2026-12-01T10:00:00Z")
	}
	git(t, dir, args...)
	return git(t, dir, "rev-parse", "HEAD")
}

func TestSquashAutoCheckpoints_NoAutoCommitsLeavesBranchUntouched(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	commitAs(t, dir, "a.txt", "a", "feat: real one", "")
	head := commitAs(t, dir, "b.txt", "b", "fix: real two\n\nbody line", "")

	res, err := SquashAutoCheckpoints(dir, "main", "fallback")
	if err != nil {
		t.Fatal(err)
	}
	if res.Squashed || res.NewHead != head || git(t, dir, "rev-parse", "HEAD") != head {
		t.Fatalf("branch with no auto-checkpoints must keep the same SHA: %+v", res)
	}
}

func TestSquashAutoCheckpoints_HumanWIPCommitIsNotFolded(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	head := commitAs(t, dir, "a.txt", "a", "WIP: half-done refactor", "")
	commitAs(t, dir, "a.txt", "a2", "WIP: checkpoint (auto) but edited by hand", "")
	head = git(t, dir, "rev-parse", "HEAD")

	res, err := SquashAutoCheckpoints(dir, "main", "fallback")
	if err != nil {
		t.Fatal(err)
	}
	if res.Squashed || git(t, dir, "rev-parse", "HEAD") != head {
		t.Fatalf("a person's WIP commit must be left for the push gate to refuse: %+v", res)
	}
}

func TestSquashAutoCheckpoints_MixedKeepsRealMessageAuthorAndTree(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	commitAs(t, dir, "a.txt", "1", WIPCommitPrefix, "")
	commitAs(t, dir, "a.txt", "2", "feat: first real\n\nfirst body", "")
	commitAs(t, dir, "b.txt", "3", WIPCommitPrefix, "")
	commitAs(t, dir, "c.txt", "4", "fix: final real\n\nWhy it matters.\n\nRefs: kasb-1", "Polecat Rust <rust@example.com>")
	commitAs(t, dir, "c.txt", "5", WIPCommitPrefix, "")
	oldTree := git(t, dir, "rev-parse", "HEAD^{tree}")

	res, err := SquashAutoCheckpoints(dir, "main", "fallback")
	if err != nil {
		t.Fatal(err)
	}
	if !res.Squashed || len(res.Folded) != 3 || len(res.Kept) != 2 {
		t.Fatalf("unexpected result %+v", res)
	}
	if got := git(t, dir, "rev-list", "--count", "main..HEAD"); got != "1" {
		t.Fatalf("want 1 commit, got %s", got)
	}
	if git(t, dir, "rev-parse", "HEAD^{tree}") != oldTree {
		t.Fatal("squash changed the tree")
	}
	want := "fix: final real\n\nWhy it matters.\n\nAlso includes:\n- feat: first real\n\nRefs: kasb-1" // trailers stay last
	if got := git(t, dir, "log", "-1", "--format=%B"); got != want {
		t.Fatalf("message:\n%q\nwant\n%q", got, want)
	}
	if got := git(t, dir, "log", "-1", "--format=%an <%ae> %aI"); got != "Polecat Rust <rust@example.com> 2026-12-01T10:00:00Z" {
		t.Fatalf("author not kept: %s", got)
	}
	for _, s := range getCommitSubjects(t, dir) {
		if strings.HasPrefix(s, "WIP") {
			t.Fatalf("WIP subject survived: %s", s)
		}
	}
}

func TestSquashAutoCheckpoints_AllAutoUsesFallback(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	commitAs(t, dir, "a.txt", "1", WIPCommitPrefix, "")
	commitAs(t, dir, "a.txt", "2", WIPCommitPrefix, "")

	res, err := SquashAutoCheckpoints(dir, "main", "kasb-1: Fix the thing")
	if err != nil || !res.Squashed {
		t.Fatalf("%+v %v", res, err)
	}
	if got := git(t, dir, "log", "-1", "--format=%B"); got != "kasb-1: Fix the thing" {
		t.Fatalf("got %q", got)
	}
}

func TestSquashAutoCheckpoints_StagedChangesSkip(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	commitAs(t, dir, "a.txt", "1", "feat: real", "")
	head := commitAs(t, dir, "a.txt", "2", WIPCommitPrefix, "")
	if err := os.WriteFile(filepath.Join(dir, "staged.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", "staged.txt")

	res, err := SquashAutoCheckpoints(dir, "main", "fallback")
	if err != nil {
		t.Fatal(err)
	}
	if res.Squashed || res.SkipReason == "" || git(t, dir, "rev-parse", "HEAD") != head {
		t.Fatalf("staged work must not be absorbed: %+v", res)
	}
	if git(t, dir, "diff", "--cached", "--name-only") != "staged.txt" {
		t.Fatal("staged change was lost")
	}
}

func TestSquashAutoCheckpoints_PublishedHistoryIsNotRewritten(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	commitAs(t, dir, "a.txt", "1", WIPCommitPrefix, "")
	published := commitAs(t, dir, "a.txt", "2", "feat: pushed real", "")
	commitAs(t, dir, "b.txt", "3", WIPCommitPrefix, "")
	commitAs(t, dir, "c.txt", "4", "fix: local real", "")

	res, err := SquashAutoCheckpoints(dir, published, "fallback")
	if err != nil || !res.Squashed || len(res.Folded) != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if git(t, dir, "rev-parse", "HEAD~1") != published {
		t.Fatal("the published tip must stay the parent: no force push")
	}
}

func TestSquashAutoCheckpoints_HumanWIPAmongRealCommitsBlocksSquash(t *testing.T) {
	dir := initTestRepo(t)
	createBranch(t, dir, "polecat/x")
	commitAs(t, dir, "a.txt", "1", "wip: not finished", "")
	commitAs(t, dir, "b.txt", "2", WIPCommitPrefix, "")
	head := commitAs(t, dir, "c.txt", "3", "fix: final real", "")

	res, err := SquashAutoCheckpoints(dir, "main", "fallback")
	if err != nil {
		t.Fatal(err)
	}
	if res.Squashed || res.SkipReason == "" || git(t, dir, "rev-parse", "HEAD") != head {
		t.Fatalf("a person's WIP commit must stay visible to the gate, not be buried in a body: %+v", res)
	}
}
