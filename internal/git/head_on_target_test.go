package git

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// headOnTargetRepo builds a bare "origin" with main, and a clone where tests
// make submitted heads. It returns the clone's Git and a git runner for it.
func headOnTargetRepo(t *testing.T) (*Git, func(args ...string) string) {
	t.Helper()
	root := t.TempDir()
	origin := filepath.Join(root, "origin.git")
	clone := filepath.Join(root, "clone")
	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com",
			"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run(root, "init", "-q", "--bare", "-b", "main", origin)
	run(root, "clone", "-q", origin, clone)
	in := func(args ...string) string { return run(clone, args...) }
	in("checkout", "-q", "-b", "main")
	writeCommit(t, in, clone, "base.txt", "base\n", "base")
	in("push", "-q", "origin", "main")
	return NewGit(clone), in
}

func writeCommit(t *testing.T, in func(...string) string, dir, name, body, msg string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	in("add", name)
	in("commit", "-q", "-m", msg)
	return in("rev-parse", "HEAD")
}

func TestSubmittedHeadOnTarget(t *testing.T) {
	g, in := headOnTargetRepo(t)
	dir := g.WorkDir()

	// A two-commit submission on a polecat branch.
	in("checkout", "-q", "-b", "polecat/a", "main")
	writeCommit(t, in, dir, "a1.txt", "one\n", "a1")
	head := writeCommit(t, in, dir, "a2.txt", "two\n", "a2")

	// Not on main yet: proven false, no error.
	if ok, err := g.SubmittedHeadOnTarget("origin", "main", head); err != nil || ok {
		t.Fatalf("before landing: ok=%v err=%v, want false,nil", ok, err)
	}

	// main moves on with unrelated work, then the lander squashes the branch.
	in("checkout", "-q", "main")
	writeCommit(t, in, dir, "other.txt", "other\n", "other")
	in("merge", "-q", "--squash", "polecat/a")
	in("commit", "-q", "-m", "squashed a")
	in("push", "-q", "origin", "main")
	if ok, err := g.SubmittedHeadOnTarget("origin", "main", head); err != nil || !ok {
		t.Fatalf("squash-landed: ok=%v err=%v, want true", ok, err)
	}

	// A rebased (cherry-picked) series is also on target.
	in("checkout", "-q", "-b", "polecat/b", "main~2")
	b1 := writeCommit(t, in, dir, "b1.txt", "b-one\n", "b1")
	bHead := writeCommit(t, in, dir, "b2.txt", "b-two\n", "b2")
	in("checkout", "-q", "main")
	in("cherry-pick", b1, bHead)
	in("push", "-q", "origin", "main")
	if ok, err := g.SubmittedHeadOnTarget("origin", "main", bHead); err != nil || !ok {
		t.Fatalf("rebase-landed: ok=%v err=%v, want true", ok, err)
	}

	// Exact ancestry.
	mainHead := in("rev-parse", "main")
	if ok, err := g.SubmittedHeadOnTarget("origin", "main", mainHead); err != nil || !ok {
		t.Fatalf("ancestor: ok=%v err=%v, want true", ok, err)
	}

	// A partly landed series (only its first commit) is not on target.
	in("checkout", "-q", "-b", "polecat/c", "main")
	c1 := writeCommit(t, in, dir, "c1.txt", "c-one\n", "c1")
	cHead := writeCommit(t, in, dir, "c2.txt", "c-two\n", "c2")
	in("checkout", "-q", "main")
	in("cherry-pick", c1)
	in("push", "-q", "origin", "main")
	in("branch", "-q", "-f", "polecat/c-keep", cHead)
	if ok, err := g.SubmittedHeadOnTarget("origin", "main", cHead); err != nil || ok {
		t.Fatalf("partly landed: ok=%v err=%v, want false,nil", ok, err)
	}

	// An unknown object cannot be decided: error, not "not landed".
	if ok, err := g.SubmittedHeadOnTarget("origin", "main", strings.Repeat("ab", 20)); err == nil || ok {
		t.Fatalf("unknown head: ok=%v err=%v, want an error", ok, err)
	}
	// A target that cannot be fetched cannot be decided either.
	if ok, err := g.SubmittedHeadOnTarget("origin", "no-such-branch", cHead); err == nil || ok {
		t.Fatalf("missing target: ok=%v err=%v, want an error", ok, err)
	}
}

// hq-ftw90s.5 review cases: every one of these landings must read as landed.
func TestSubmittedHeadOnTarget_LandingShapes(t *testing.T) {
	g, in := headOnTargetRepo(t)
	dir := g.WorkDir()
	lines := func(vals ...string) string { return strings.Join(vals, "\n") + "\n" }
	writeCommit(t, in, dir, "ctx.txt", lines("l1", "l2", "l3", "l4", "l5", "l6", "l7"), "ctx base")
	writeCommit(t, in, dir, "old.txt", lines("a", "b", "c", "d"), "rename base")
	in("push", "-q", "origin", "main")

	t.Run("context drift: main edited nearby lines before a squash landing", func(t *testing.T) {
		in("checkout", "-q", "-b", "polecat/ctx", "main")
		head := writeCommit(t, in, dir, "ctx.txt", lines("l1", "l2", "l3", "l4", "L5", "l6", "l7"), "edit l5")
		in("checkout", "-q", "main")
		writeCommit(t, in, dir, "ctx.txt", lines("l1", "l2", "L3", "l4", "l5", "l6", "l7"), "edit l3 on main")
		in("merge", "-q", "--squash", "polecat/ctx")
		in("commit", "-q", "-m", "squash ctx")
		in("push", "-q", "origin", "main")
		if ok, err := g.SubmittedHeadOnTarget("origin", "main", head); err != nil || !ok {
			t.Fatalf("ok=%v err=%v, want landed", ok, err)
		}
	})

	t.Run("branch merged main in, then landed linearly", func(t *testing.T) {
		in("checkout", "-q", "-b", "polecat/merge", "main~1")
		m1 := writeCommit(t, in, dir, "m1.txt", "m1\n", "m1")
		in("merge", "-q", "--no-edit", "--no-ff", "main")
		head := writeCommit(t, in, dir, "m2.txt", "m2\n", "m2")
		in("checkout", "-q", "main")
		in("cherry-pick", m1)
		in("cherry-pick", head)
		in("push", "-q", "origin", "main")
		if ok, err := g.SubmittedHeadOnTarget("origin", "main", head); err != nil || !ok {
			t.Fatalf("ok=%v err=%v, want landed", ok, err)
		}
	})

	t.Run("rename squash-landed, with renames and noprefix in user config", func(t *testing.T) {
		in("config", "diff.renames", "true")
		in("config", "diff.noprefix", "true")
		defer in("config", "--unset", "diff.renames")
		defer in("config", "--unset", "diff.noprefix")
		in("checkout", "-q", "-b", "polecat/rename", "main")
		in("mv", "old.txt", "new.txt")
		in("commit", "-q", "-m", "rename")
		head := writeCommit(t, in, dir, "new.txt", lines("a", "b", "C", "d"), "edit renamed")
		in("checkout", "-q", "main")
		writeCommit(t, in, dir, "unrelated.txt", "u\n", "unrelated")
		in("merge", "-q", "--squash", "polecat/rename")
		in("commit", "-q", "-m", "squash rename")
		in("push", "-q", "origin", "main")
		if ok, err := g.SubmittedHeadOnTarget("origin", "main", head); err != nil || !ok {
			t.Fatalf("ok=%v err=%v, want landed", ok, err)
		}
	})

	t.Run("partial squash is not landed", func(t *testing.T) {
		in("checkout", "-q", "-b", "polecat/partial", "main")
		writeCommit(t, in, dir, "p1.txt", "p1\n", "p1")
		head := writeCommit(t, in, dir, "p2.txt", "p2\n", "p2")
		in("checkout", "-q", "main")
		in("checkout", "polecat/partial", "--", "p1.txt")
		in("commit", "-q", "-m", "only p1")
		in("push", "-q", "origin", "main")
		if ok, err := g.SubmittedHeadOnTarget("origin", "main", head); err != nil || ok {
			t.Fatalf("ok=%v err=%v, want not landed", ok, err)
		}
	})
}
