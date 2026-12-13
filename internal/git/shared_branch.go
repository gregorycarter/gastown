package git

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Polecat worktrees share one repository (<rig>/.repo.git), so a branch ref
// is shared too. If two worktrees have the same branch checked out, a rebase
// or reset in one moves HEAD in the other while that worktree's index and
// files stay on the old tree. Any later `git add -A && git commit` there
// (the checkpoint dog, gt done's safety net) then commits a revert of
// everything the branch gained in between (hq-6e5b6k).

// Thresholds for MassRevertReason. The incident that motivated the guard was
// 84 files / -6125 lines; polecat beads are scoped to a handful of files, so a
// real uncommitted change this large is exceptional and safe to refuse to
// auto-commit (the agent can still commit it explicitly).
const (
	staleIndexMassRemovedLines = 2000
	staleIndexMassFiles        = 25
	staleIndexReflogDepth      = 30
)

// ReleaseBranchFromOtherWorktrees makes branch free to check out in keepPath:
// every other worktree that has branch checked out is switched to a detached
// HEAD at the same commit. Detaching changes no files and no index entries,
// so it cannot lose work, and it stops a later rebase of the branch in
// keepPath from moving that worktree's HEAD underneath it.
//
// Registered worktrees whose directory no longer exists are pruned. It fails
// closed (and changes nothing further) when another worktree is in the middle
// of a rebase, merge, cherry-pick, revert or bisect. Returns the paths that
// were detached.
func (g *Git) ReleaseBranchFromOtherWorktrees(branch, keepPath string) ([]string, error) {
	branch = strings.TrimPrefix(branch, "refs/heads/")
	if branch == "" {
		return nil, nil
	}
	worktrees, err := g.WorktreeList()
	if err != nil {
		return nil, fmt.Errorf("listing worktrees: %w", err)
	}
	keep := canonicalPath(keepPath)
	var detached []string
	pruned := false
	for _, wt := range worktrees {
		if wt.Branch != branch || (keep != "" && canonicalPath(wt.Path) == keep) {
			continue
		}
		if _, statErr := os.Stat(wt.Path); os.IsNotExist(statErr) {
			if !pruned {
				if _, err := g.run("worktree", "prune"); err != nil {
					return detached, fmt.Errorf("pruning missing worktree %s: %w", wt.Path, err)
				}
				pruned = true
			}
			continue
		}
		other := NewGit(wt.Path)
		if reason := operationInProgress(other); reason != "" {
			return detached, fmt.Errorf("branch %s is checked out in %s with %s; finish or abort it there before re-dispatching (hq-6e5b6k)", branch, wt.Path, reason)
		}
		// `checkout --detach` with no commit detaches at HEAD and leaves the
		// index and working tree exactly as they are.
		if _, err := other.run("checkout", "--detach"); err != nil {
			return detached, fmt.Errorf("detaching %s from %s: %w", wt.Path, branch, err)
		}
		detached = append(detached, wt.Path)
	}
	return detached, nil
}

// StaleIndexReason reports why committing the index or working tree of
// workDir would be unsafe because HEAD moved underneath it, or "" if it looks
// safe. Two signals:
//
//   - the index tree equals the tree of an earlier tip of the current branch
//     (or an earlier HEAD), i.e. the ref moved but the index did not;
//   - the working tree differs from HEAD by a mass removal (MassRevertReason).
//
// Detached HEADs, unborn branches and unmerged indexes yield "" from the first
// check; callers handle those states separately.
func StaleIndexReason(workDir string) string {
	g := NewGit(workDir)
	head, err := g.run("rev-parse", "--verify", "-q", "HEAD")
	if err != nil || head == "" {
		return ""
	}
	if reason := movedTipReason(g, head); reason != "" {
		return reason
	}
	return MassRevertReason(workDir)
}

// MassRevertReason reports a working-tree-vs-HEAD diff that removes at least
// staleIndexMassRemovedLines lines across at least staleIndexMassFiles files,
// or "" otherwise.
func MassRevertReason(workDir string) string {
	g := NewGit(workDir)
	out, err := g.run("diff", "--numstat", "HEAD")
	if err != nil || out == "" {
		return ""
	}
	removed, files := 0, 0
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		n, convErr := strconv.Atoi(fields[1]) // "-" for binary files
		if convErr != nil || n == 0 {
			continue
		}
		removed += n
		files++
	}
	if removed >= staleIndexMassRemovedLines && files >= staleIndexMassFiles {
		return fmt.Sprintf("working tree removes %d lines across %d files relative to HEAD (looks like a stale tree after HEAD moved; hq-6e5b6k)", removed, files)
	}
	return ""
}

// StaleIndexRecoveryHint names the safe recovery for a stale worktree.
func StaleIndexRecoveryHint(workDir string) string {
	branch, _ := NewGit(workDir).run("symbolic-ref", "--short", "-q", "HEAD")
	target := "origin/<branch>"
	if branch != "" {
		target = "origin/" + branch
	}
	return fmt.Sprintf("pin the current state first (git update-ref refs/recovery/<name> $(git stash create)), then: git reset --hard %s", target)
}

func movedTipReason(g *Git, head string) string {
	headTree, err := g.run("rev-parse", head+"^{tree}")
	if err != nil {
		return ""
	}
	indexTree, err := g.run("write-tree")
	if err != nil || indexTree == headTree {
		return ""
	}
	branch, _ := g.run("symbolic-ref", "--short", "-q", "HEAD")
	refs := []string{"HEAD"}
	if branch != "" {
		refs = append([]string{"refs/heads/" + branch}, refs...)
	}
	seen := map[string]bool{head: true}
	for _, ref := range refs {
		out, err := g.run("reflog", "show", "--format=%H", "-n", strconv.Itoa(staleIndexReflogDepth), ref, "--")
		if err != nil {
			continue
		}
		for _, sha := range strings.Fields(out) {
			if seen[sha] {
				continue
			}
			seen[sha] = true
			tree, err := g.run("rev-parse", sha+"^{tree}")
			if err != nil || tree != indexTree {
				continue
			}
			name := branch
			if name == "" {
				name = "HEAD"
			}
			return fmt.Sprintf("index matches earlier tip %s of %s but HEAD is now %s: the ref moved underneath this worktree (hq-6e5b6k)", short(sha), name, short(head))
		}
	}
	return ""
}

func operationInProgress(g *Git) string {
	gitDir, err := g.run("rev-parse", "--git-dir")
	if err != nil {
		return ""
	}
	if !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(g.workDir, gitDir)
	}
	for _, marker := range []string{"rebase-merge", "rebase-apply", "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "BISECT_LOG"} {
		if _, err := os.Stat(filepath.Join(gitDir, marker)); err == nil {
			return "a git operation in progress (" + marker + ")"
		}
	}
	return ""
}

func canonicalPath(p string) string {
	if p == "" {
		return ""
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		abs = p
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	return filepath.Clean(abs)
}

func short(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}
