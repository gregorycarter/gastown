package git

import (
	"errors"
	"fmt"
	"strings"
)

// hq-aeljas: a polecat that rebases its OWN branch onto a new main can no longer
// fast-forward that branch on origin. gt done's plain push was refused, and the
// witness reported "PUSH_FAILED ... branch not on origin, possible work loss"
// (crater, brahmin and brotherhood on 3 Dec), although nothing was lost.

// lastPushedRefPrefix records, per branch, the exact tip gt done last pushed and
// verified. Refs outside refs/heads and refs/remotes are shared by every worktree
// of the clone, are never fetched or pushed, and update atomically.
const lastPushedRefPrefix = "refs/gt/last-pushed/"

// DivergedError means origin's branch holds commits that the local branch does
// not account for, or moved since the last push. The local work is intact; the
// branch on origin is simply different. Callers report it as "diverged", never
// as "not on origin".
type DivergedError struct {
	Branch    string
	LeasedSHA string // the origin tip gt expected (recorded or remote-tracking)
	Reason    string
}

func (e *DivergedError) Error() string {
	sha := e.LeasedSHA
	if len(sha) > 12 {
		sha = sha[:12]
	}
	return fmt.Sprintf("branch %s diverged from origin (expected origin at %s): %s; local work is intact", e.Branch, sha, e.Reason)
}

// IsNonFastForward reports whether a plain push was refused only because the
// remote branch is not an ancestor of the pushed commit, the one case a lease
// retry is for. Network, auth, hook and timeout failures are not.
func IsNonFastForward(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "remote rejected") || strings.Contains(msg, "hook declined") {
		return false
	}
	return strings.Contains(msg, "non-fast-forward") || strings.Contains(msg, "(fetch first)")
}

// IsDiverged reports whether err is (or wraps) a DivergedError.
func IsDiverged(err error) bool {
	var d *DivergedError
	return errors.As(err, &d)
}

// IsOwnPolecatBranch reports whether branch is polecat/<polecat>/<something>:
// the only kind of branch gt may force-push, and only for that polecat.
func IsOwnPolecatBranch(branch, polecat, defaultBranch string) bool {
	if defaultBranch == "" {
		defaultBranch = "main"
	}
	if polecat == "" || strings.ContainsAny(polecat, "/ \t") || branch == "" {
		return false
	}
	if branch == defaultBranch || branch == "main" || branch == "master" {
		return false
	}
	prefix := "polecat/" + polecat + "/"
	return strings.HasPrefix(branch, prefix) && len(branch) > len(prefix)
}

// RecordLastPushed remembers sha as the tip gt last pushed (and verified) for branch.
func (g *Git) RecordLastPushed(branch, sha string) error {
	if branch == "" || sha == "" {
		return fmt.Errorf("record last pushed: empty branch or sha")
	}
	_, err := g.run("update-ref", lastPushedRefPrefix+branch, sha)
	return err
}

// LastPushed returns the tip recorded by RecordLastPushed, or "" when none.
func (g *Git) LastPushed(branch string) string {
	sha, err := g.run("rev-parse", "--verify", "--quiet", lastPushedRefPrefix+branch+"^{commit}")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(sha)
}

// PushOwnBranchWithLease force-pushes branch:branch to remote, but only:
//   - when branch is the polecat's own polecat/<polecat>/... branch (never the
//     default branch, never another polecat's);
//   - with --force-with-lease=refs/heads/<branch>:<expected>, where <expected> is
//     the tip gt last pushed for it (RecordLastPushed). With no record (a branch
//     pushed before this change), <expected> is refs/remotes/<remote>/<branch>,
//     and every commit on it that HEAD lacks must have a patch-equivalent commit
//     in HEAD (git cherry: the plain-rebase case).
//
// Anything else, including a rejected lease, returns a *DivergedError and
// overwrites nothing.
func (g *Git) PushOwnBranchWithLease(remote, branch, polecat, defaultBranch string) error {
	if !IsOwnPolecatBranch(branch, polecat, defaultBranch) {
		return fmt.Errorf("refusing lease push: %q is not polecat %q's own polecat/%s/... branch", branch, polecat, polecat)
	}
	refspec := branch + ":" + branch
	if err := g.RefuseForkBackedDefaultPush(remote, refspec, defaultBranch); err != nil {
		return err
	}

	expected := g.LastPushed(branch)
	if expected == "" {
		// Nothing proves what is on origin: a plain error, never "diverged", so a
		// branch that may not be on origin keeps its PUSH_FAILED alarm.
		tracking, err := g.run("rev-parse", "--verify", "--quiet", "refs/remotes/"+remote+"/"+branch+"^{commit}")
		tracking = strings.TrimSpace(tracking)
		if err != nil || tracking == "" {
			return fmt.Errorf("no lease push for %s: no last-pushed tip recorded and no refs/remotes/%s/%s", branch, remote, branch)
		}
		out, err := g.Cherry("HEAD", tracking)
		if err != nil {
			return fmt.Errorf("no lease push for %s: cannot compare with refs/remotes/%s/%s: %w", branch, remote, branch, err)
		}
		missing := 0
		for _, line := range strings.Split(out, "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "+") {
				missing++
			}
		}
		if missing > 0 {
			return &DivergedError{Branch: branch, LeasedSHA: tracking,
				Reason: fmt.Sprintf("origin has %d commit(s) with no equivalent in the local branch", missing)}
		}
		// git cherry ignores merge commits, and a merge can carry content of its
		// own (an evil or amended merge), so the patch check cannot vouch for one.
		merges, err := g.run("rev-list", "--merges", "HEAD.."+tracking)
		if err != nil {
			return fmt.Errorf("no lease push for %s: cannot list merges on origin's branch: %w", branch, err)
		}
		if strings.TrimSpace(merges) != "" {
			return &DivergedError{Branch: branch, LeasedSHA: tracking,
				Reason: "origin's branch holds merge commits the patch check cannot account for"}
		}
		expected = tracking
	}

	lease := "--force-with-lease=refs/heads/" + branch + ":" + expected
	if _, err := g.runWithTimeout(pushTimeout, "push", lease, remote, refspec); err != nil {
		msg := err.Error()
		if strings.Contains(msg, "stale info") { // git's wording for a refused lease; a hook rejection is not "diverged"
			return &DivergedError{Branch: branch, LeasedSHA: expected,
				Reason: "origin's branch moved since gt last pushed it (lease refused)"}
		}
		return err
	}
	return nil
}
