package git

import (
	"bytes"
	"fmt"
	"os/exec"
	"strings"

	"github.com/steveyegge/gastown/internal/util"
)

// SubmittedHeadOnTarget reports whether the work submitted at commit is
// already on remote/branch, read from a fresh fetch of the target. It accepts
// exact ancestry, a rebased series whose every non-merge commit has an
// equivalent on the target, or the whole submitted delta squashed into one
// target commit.
//
// Equivalence uses patch-ids of zero-context, rename-free diffs produced by
// the same plumbing on both sides, so a landing rebased onto a target that
// changed lines next to the submitted change (different context) still
// matches, and user diff config (diff.renames, diff.noprefix) cannot make the
// two sides differ. A false "on target" only keeps an MR open; the costly
// error is a false "not on target", which this is built to avoid.
//
// It separates "proven not on target" (false, nil) from "could not decide"
// (false, err) so a caller that must not discard landed work can fail closed.
// hq-ftw90s.5: gt done superseded an MR the lander had already pushed.
func (g *Git) SubmittedHeadOnTarget(remote, branch, commit string) (bool, error) {
	commit = strings.TrimSpace(commit)
	if len(commit) != 40 || !isHexString(commit) {
		return false, fmt.Errorf("invalid submitted head %q", commit)
	}
	if _, err := g.run("rev-parse", "--verify", "--quiet", "--end-of-options", commit+"^{commit}"); err != nil {
		return false, fmt.Errorf("submitted head %s is not in this repository: %w", shortSHA(commit), err)
	}
	// FETCH_HEAD is per worktree; it is read immediately after the fetch.
	if _, err := g.run("fetch", "--no-tags", g.pushTarget(remote), "refs/heads/"+branch); err != nil {
		return false, fmt.Errorf("unable to fetch %s/%s: %w", remote, branch, err)
	}
	target, err := g.run("rev-parse", "--verify", "FETCH_HEAD^{commit}")
	if err != nil {
		return false, fmt.Errorf("unable to resolve fetched %s/%s: %w", remote, branch, err)
	}
	if ok, err := g.IsAncestor(commit, target); err != nil {
		return false, err
	} else if ok {
		return true, nil
	}
	mergeBase, err := g.run("merge-base", commit, target)
	if err != nil {
		return false, fmt.Errorf("%s and %s/%s have no common ancestor: %w", shortSHA(commit), remote, branch, err)
	}

	submitted, err := g.commitPatchIDs(mergeBase + ".." + commit)
	if err != nil {
		return false, err
	}
	delta, err := g.rangeDeltaPatchID(mergeBase, commit)
	if err != nil {
		return false, err
	}
	if len(submitted) == 0 && delta == "" {
		return false, fmt.Errorf("empty submitted delta for %s", shortSHA(commit))
	}
	onTarget, err := g.commitPatchIDs(mergeBase + ".." + target)
	if err != nil {
		return false, err
	}
	have := make(map[string]bool, len(onTarget))
	for _, id := range onTarget {
		have[id] = true
	}
	// Squashed landing: the whole delta is one target commit.
	if delta != "" && have[delta] {
		return true, nil
	}
	// Rebased series: every submitted non-merge change is on the target. A
	// branch whose only content is a merge commit's own edits cannot be
	// judged per commit: undecidable, so callers keep the MR.
	if len(submitted) == 0 {
		return false, fmt.Errorf("submitted change of %s is only in merge commits; cannot prove it is not on %s/%s", shortSHA(commit), remote, branch)
	}
	for _, id := range submitted {
		if !have[id] {
			return false, nil
		}
	}
	return true, nil
}

// headOnTargetDiffArgs are the diff options both sides share.
var headOnTargetDiffArgs = []string{"-p", "-U0", "--no-renames", "--full-index", "--no-color", "--no-ext-diff", "--no-textconv"}

// commitPatchIDs returns the stable zero-context patch-id of every non-merge,
// non-empty commit in revRange.
func (g *Git) commitPatchIDs(revRange string) ([]string, error) {
	list, err := g.run("rev-list", "--no-merges", revRange)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(list) == "" {
		return nil, nil
	}
	args := append([]string{"diff-tree", "--stdin"}, headOnTargetDiffArgs...)
	patch, err := g.runStdin([]byte(list+"\n"), args...)
	if err != nil {
		return nil, err
	}
	return g.patchIDs(patch)
}

// rangeDeltaPatchID returns the stable zero-context patch-id of the whole
// base..head diff, or "" when it is empty.
func (g *Git) rangeDeltaPatchID(base, head string) (string, error) {
	args := append([]string{"diff-tree"}, headOnTargetDiffArgs...)
	args = append(args, base, head)
	patch, err := g.runStdin(nil, args...)
	if err != nil {
		return "", err
	}
	if len(bytes.TrimSpace(patch)) == 0 {
		return "", nil
	}
	ids, err := g.patchIDs(patch)
	if err != nil {
		return "", err
	}
	if len(ids) != 1 {
		return "", fmt.Errorf("git patch-id returned %d ids for one delta", len(ids))
	}
	return ids[0], nil
}

func (g *Git) patchIDs(patch []byte) ([]string, error) {
	out, err := g.runStdin(patch, "patch-id", "--stable")
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, line := range strings.Split(string(out), "\n") {
		if fields := strings.Fields(line); len(fields) > 0 {
			ids = append(ids, fields[0])
		}
	}
	return ids, nil
}

// runStdin runs git with stdin and returns raw stdout (not trimmed: patches
// are whitespace-significant).
func (g *Git) runStdin(stdin []byte, args ...string) ([]byte, error) {
	if g.gitDir != "" {
		args = append([]string{"--git-dir=" + g.gitDir}, args...)
	}
	cmd := exec.Command("git", args...)
	util.SetDetachedProcessGroup(cmd)
	if g.workDir != "" {
		cmd.Dir = g.workDir
	}
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, g.wrapError(err, stdout.String(), stderr.String(), args)
	}
	return stdout.Bytes(), nil
}
