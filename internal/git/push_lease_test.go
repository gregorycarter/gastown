package git

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// leaseRig is a bare origin with main, plus a polecat clone on polecat/nux/gt-1.
type leaseRig struct {
	t      *testing.T
	origin string
	clone  string
	branch string
}

func leaseGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s in %s: %v\n%s", strings.Join(args, " "), dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func leaseCommit(t *testing.T, dir, file, content, msg string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	leaseGit(t, dir, "add", file)
	leaseGit(t, dir, "commit", "-q", "-m", msg)
	return leaseGit(t, dir, "rev-parse", "HEAD")
}

func newLeaseRig(t *testing.T) *leaseRig {
	t.Helper()
	root := t.TempDir()
	origin := filepath.Join(root, "origin.git")
	leaseGit(t, root, "init", "-q", "--bare", "-b", "main", origin)
	seed := filepath.Join(root, "seed")
	leaseGit(t, root, "clone", "-q", origin, seed)
	leaseGit(t, seed, "checkout", "-q", "-b", "main")
	leaseCommit(t, seed, "README", "base\n", "base")
	leaseGit(t, seed, "push", "-q", "origin", "main")
	clone := filepath.Join(root, "polecat")
	leaseGit(t, root, "clone", "-q", origin, clone)
	r := &leaseRig{t: t, origin: origin, clone: clone, branch: "polecat/nux/gt-1"}
	leaseGit(t, clone, "checkout", "-q", "-b", r.branch)
	leaseCommit(t, clone, "work.txt", "work\n", "polecat work")
	leaseGit(t, clone, "push", "-q", "origin", r.branch+":"+r.branch)
	return r
}

func (r *leaseRig) originTip() string {
	return leaseGit(r.t, r.origin, "rev-parse", "refs/heads/"+r.branch)
}

// advanceMain lands an unrelated commit on origin/main from another clone.
func (r *leaseRig) advanceMain() {
	other := filepath.Join(r.t.TempDir(), "other")
	leaseGit(r.t, filepath.Dir(other), "clone", "-q", "-b", "main", r.origin, other)
	leaseCommit(r.t, other, "main.txt", "landed\n", "landed on main")
	leaseGit(r.t, other, "push", "-q", "origin", "main")
}

// rebaseOntoMain rebases the polecat's branch onto the new origin/main.
func (r *leaseRig) rebaseOntoMain() string {
	leaseGit(r.t, r.clone, "fetch", "-q", "origin")
	leaseGit(r.t, r.clone, "rebase", "-q", "origin/main")
	return leaseGit(r.t, r.clone, "rev-parse", "HEAD")
}

func TestPushOwnBranchWithLease_RebasedOwnBranchIsPushedAgainstTheRecordedTip(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	if err := g.RecordLastPushed(r.branch, r.originTip()); err != nil {
		t.Fatal(err)
	}
	r.advanceMain()
	head := r.rebaseOntoMain()
	if err := g.Push("origin", r.branch+":"+r.branch, false); err == nil {
		t.Fatal("precondition: a plain push of a rebased branch must be refused")
	}
	if err := g.PushOwnBranchWithLease("origin", r.branch, "nux", "main"); err != nil {
		t.Fatalf("lease push of the polecat's own rebased branch: %v", err)
	}
	if got := r.originTip(); got != head {
		t.Fatalf("origin tip %s, want the rebased head %s", got, head)
	}
}

func TestPushOwnBranchWithLease_SomeoneElsesPushIsDivergedAndNotOverwritten(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	if err := g.RecordLastPushed(r.branch, r.originTip()); err != nil {
		t.Fatal(err)
	}
	// Another actor pushes to the polecat's branch after gt last pushed it.
	other := filepath.Join(t.TempDir(), "other")
	leaseGit(t, filepath.Dir(other), "clone", "-q", "-b", r.branch, r.origin, other)
	foreign := leaseCommit(t, other, "theirs.txt", "theirs\n", "someone else's work")
	leaseGit(t, other, "push", "-q", "origin", r.branch)
	r.advanceMain()
	r.rebaseOntoMain() // the fetch also moves refs/remotes/origin/<branch> to the foreign tip
	err := g.PushOwnBranchWithLease("origin", r.branch, "nux", "main")
	if !IsDiverged(err) {
		t.Fatalf("want a DivergedError, got %v", err)
	}
	if got := r.originTip(); got != foreign {
		t.Fatalf("origin was overwritten: tip %s, want the foreign %s", got, foreign)
	}
	if !strings.Contains(err.Error(), "local work is intact") {
		t.Fatalf("diverged error must say local work is intact: %v", err)
	}
}

func TestPushOwnBranchWithLease_NoRecordFallsBackToAPatchEquivalentRebaseOnly(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	r.advanceMain()
	head := r.rebaseOntoMain()
	if err := g.PushOwnBranchWithLease("origin", r.branch, "nux", "main"); err != nil {
		t.Fatalf("an unrecorded, plainly rebased branch should be lease-pushed: %v", err)
	}
	if got := r.originTip(); got != head {
		t.Fatalf("origin tip %s, want %s", got, head)
	}
}

func TestPushOwnBranchWithLease_NoRecordAndAForeignCommitIsDiverged(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	other := filepath.Join(t.TempDir(), "other")
	leaseGit(t, filepath.Dir(other), "clone", "-q", "-b", r.branch, r.origin, other)
	foreign := leaseCommit(t, other, "theirs.txt", "theirs\n", "someone else's work")
	leaseGit(t, other, "push", "-q", "origin", r.branch)
	r.advanceMain()
	r.rebaseOntoMain()
	if err := g.PushOwnBranchWithLease("origin", r.branch, "nux", "main"); !IsDiverged(err) {
		t.Fatalf("want DivergedError for a foreign commit with no record, got %v", err)
	}
	if got := r.originTip(); got != foreign {
		t.Fatalf("origin was overwritten: %s", got)
	}
}

func TestPushOwnBranchWithLease_RefusesAnotherPolecatsBranchAndMain(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	before := r.originTip()
	for _, c := range []struct{ branch, polecat string }{
		{r.branch, "rictus"}, // nux's branch, pushed as rictus
		{"main", "nux"},
		{"polecat/nux", "nux"}, // no bead segment
		{r.branch, ""},
		{r.branch, "nux/x"},
	} {
		err := g.PushOwnBranchWithLease("origin", c.branch, c.polecat, "main")
		if err == nil || IsDiverged(err) || !strings.Contains(err.Error(), "refusing lease push") {
			t.Fatalf("%+v: want a refusal, got %v", c, err)
		}
	}
	if got := r.originTip(); got != before {
		t.Fatalf("a refused lease push changed origin: %s", got)
	}
}

func TestIsOwnPolecatBranch(t *testing.T) {
	cases := []struct {
		branch, polecat, def string
		want                 bool
	}{
		{"polecat/nux/gt-1+abc", "nux", "main", true},
		{"polecat/nux/gt-1", "nux", "", true},
		{"polecat/nuxx/gt-1", "nux", "main", false},
		{"polecat/nux/", "nux", "main", false},
		{"main", "nux", "main", false},
		{"trunk", "nux", "trunk", false},
		{"feature/x", "nux", "main", false},
		{"polecat/nux/gt-1", "", "main", false},
	}
	for _, c := range cases {
		if got := IsOwnPolecatBranch(c.branch, c.polecat, c.def); got != c.want {
			t.Errorf("IsOwnPolecatBranch(%q,%q,%q)=%v want %v", c.branch, c.polecat, c.def, got, c.want)
		}
	}
}

func TestRecordLastPushedRoundTrip(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	if got := g.LastPushed(r.branch); got != "" {
		t.Fatalf("no record yet, got %q", got)
	}
	tip := r.originTip()
	if err := g.RecordLastPushed(r.branch, tip); err != nil {
		t.Fatal(err)
	}
	if got := g.LastPushed(r.branch); got != tip {
		t.Fatalf("LastPushed=%q want %q", got, tip)
	}
}

// installRejectingHook makes origin refuse every push to the polecat branch.
func (r *leaseRig) installRejectingHook() {
	hook := filepath.Join(r.origin, "hooks", "pre-receive")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho 'policy: pushes paused' >&2\nexit 1\n"), 0o755); err != nil {
		r.t.Fatal(err)
	}
}

func TestIsNonFastForwardClassifiesRealPushFailures(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	r.advanceMain()
	r.rebaseOntoMain()
	nonFF := g.Push("origin", r.branch+":"+r.branch, false)
	if !IsNonFastForward(nonFF) {
		t.Fatalf("a rebased branch's refusal must be non-fast-forward: %v", nonFF)
	}
	r.installRejectingHook()
	leaseGit(t, r.clone, "commit", "-q", "--allow-empty", "-m", "more")
	hookErr := g.Push("origin", r.branch+":refs/heads/polecat/nux/other", false)
	if hookErr == nil || IsNonFastForward(hookErr) {
		t.Fatalf("a hook rejection is not non-fast-forward: %v", hookErr)
	}
	leaseGit(t, r.clone, "remote", "set-url", "origin", filepath.Join(t.TempDir(), "missing.git"))
	netErr := g.Push("origin", r.branch+":"+r.branch, false)
	if netErr == nil || IsNonFastForward(netErr) {
		t.Fatalf("an unreachable remote is not non-fast-forward: %v", netErr)
	}
}

func TestPushOwnBranchWithLease_NothingToLeaseAgainstIsAPlainErrorNotDiverged(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	leaseGit(t, r.clone, "checkout", "-q", "-b", "polecat/nux/gt-2")
	leaseCommit(t, r.clone, "new.txt", "new\n", "new work, never pushed")
	err := g.PushOwnBranchWithLease("origin", "polecat/nux/gt-2", "nux", "main")
	if err == nil || IsDiverged(err) {
		t.Fatalf("no record and no tracking ref must be a plain error (the branch may not be on origin): %v", err)
	}
}

func TestPushOwnBranchWithLease_NoRecordAndAMergeCommitOnOriginIsDiverged(t *testing.T) {
	r := newLeaseRig(t)
	g := NewGit(r.clone)
	// Origin's branch gains a merge commit whose content cherry cannot see.
	other := filepath.Join(t.TempDir(), "other")
	leaseGit(t, filepath.Dir(other), "clone", "-q", "-b", r.branch, r.origin, other)
	leaseGit(t, other, "checkout", "-q", "-b", "side", "HEAD~1")
	leaseCommit(t, other, "side.txt", "side\n", "side")
	leaseGit(t, other, "checkout", "-q", r.branch)
	leaseGit(t, other, "merge", "-q", "--no-ff", "--no-commit", "side")
	if err := os.WriteFile(filepath.Join(other, "evil.txt"), []byte("only in the merge\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	leaseGit(t, other, "add", "evil.txt")
	leaseGit(t, other, "commit", "-q", "-m", "merge with its own content")
	merged := leaseGit(t, other, "rev-parse", "HEAD")
	leaseGit(t, other, "push", "-q", "origin", r.branch)
	// The polecat fetches, picks up the side commit by patch, and rebases onto main.
	leaseGit(t, r.clone, "fetch", "-q", "origin")
	leaseGit(t, r.clone, "cherry-pick", leaseGit(t, other, "rev-parse", "side"))
	r.advanceMain()
	r.rebaseOntoMain()
	err := g.PushOwnBranchWithLease("origin", r.branch, "nux", "main")
	if !IsDiverged(err) {
		t.Fatalf("a merge commit on origin must make the unrecorded fallback refuse: %v", err)
	}
	if got := r.originTip(); got != merged {
		t.Fatalf("origin's merge was overwritten: %s", got)
	}
}
