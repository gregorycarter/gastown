package cmd

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/git"
)

func leaseRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func leaseWrite(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	leaseRun(t, dir, "add", name)
	leaseRun(t, dir, "commit", "-q", "-m", name)
}

// A polecat clone whose polecat/nux/gt-1 branch was pushed, then rebased onto a
// main that moved. Returns the clone and the bare origin.
func rebasedPolecatClone(t *testing.T) (clone, origin string) {
	t.Helper()
	root := t.TempDir()
	origin = filepath.Join(root, "origin.git")
	leaseRun(t, root, "init", "-q", "--bare", "-b", "main", origin)
	clone = filepath.Join(root, "clone")
	leaseRun(t, root, "clone", "-q", origin, clone)
	leaseRun(t, clone, "checkout", "-q", "-b", "main")
	leaseWrite(t, clone, "README", "base\n")
	leaseRun(t, clone, "push", "-q", "origin", "main")
	leaseRun(t, clone, "checkout", "-q", "-b", "polecat/nux/gt-1")
	leaseWrite(t, clone, "work.txt", "work\n")
	leaseRun(t, clone, "push", "-q", "origin", "polecat/nux/gt-1:polecat/nux/gt-1")
	other := filepath.Join(root, "other")
	leaseRun(t, root, "clone", "-q", "-b", "main", origin, other)
	leaseWrite(t, other, "landed.txt", "landed\n")
	leaseRun(t, other, "push", "-q", "origin", "main")
	leaseRun(t, clone, "fetch", "-q", "origin")
	leaseRun(t, clone, "rebase", "-q", "origin/main")
	return clone, origin
}

func TestRetryOwnBranchPushWithLease_OnlyForANonFastForwardOfTheOwnBranch(t *testing.T) {
	clone, origin := rebasedPolecatClone(t)
	g := git.NewGit(clone)
	before := leaseRun(t, origin, "rev-parse", "refs/heads/polecat/nux/gt-1")
	plain := g.Push("origin", "polecat/nux/gt-1:polecat/nux/gt-1", false)
	if plain == nil {
		t.Fatal("precondition: the plain push of the rebased branch must be refused")
	}

	// Another polecat's identity: no retry, the plain error stands, origin untouched.
	if diverged, err := retryOwnBranchPushWithLease(g, plain, "polecat/nux/gt-1", "rictus", "main"); err != plain || diverged {
		t.Fatalf("non-own branch: got (%v, %v)", diverged, err)
	}
	// A failure that is not non-fast-forward (network, hook): no retry.
	netErr := errors.New("git push: fatal: unable to access remote: Could not resolve host")
	if diverged, err := retryOwnBranchPushWithLease(g, netErr, "polecat/nux/gt-1", "nux", "main"); err != netErr || diverged {
		t.Fatalf("network failure: got (%v, %v)", diverged, err)
	}
	if got := leaseRun(t, origin, "rev-parse", "refs/heads/polecat/nux/gt-1"); got != before {
		t.Fatalf("origin changed without a lease retry: %s", got)
	}

	// The polecat's own branch, refused as non-fast-forward: lease push succeeds.
	if diverged, err := retryOwnBranchPushWithLease(g, plain, "polecat/nux/gt-1", "nux", "main"); err != nil || diverged {
		t.Fatalf("own rebased branch: got (%v, %v)", diverged, err)
	}
	head := leaseRun(t, clone, "rev-parse", "HEAD")
	if got := leaseRun(t, origin, "rev-parse", "refs/heads/polecat/nux/gt-1"); got != head {
		t.Fatalf("origin %s, want the rebased head %s", got, head)
	}
}
