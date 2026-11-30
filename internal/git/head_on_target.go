package git

import (
	"bytes"
	"fmt"
	"os/exec"
	"strconv"
	"strings"

	"github.com/steveyegge/gastown/internal/util"
)

// SubmittedHeadOnTarget reports whether the work submitted at commit is
// already on remote/branch, read from a fresh fetch of the target. It accepts
// exact ancestry, a series whose every commit has a patch-equivalent on the
// target (`git cherry`, as SubmittedWorkLandingReceipt), or the whole
// submitted delta squashed into one target commit (same stable patch-id).
//
// Unlike SubmittedWorkLandingReceipt it separates "proven not on target"
// (false, nil) from "could not decide" (false, err), so a caller that must not
// discard landed work can fail closed. hq-ftw90s.5: gt done superseded an MR
// the lander had already pushed, and post-merge then refused it.
func (g *Git) SubmittedHeadOnTarget(remote, branch, commit string) (bool, error) {
	commit = strings.TrimSpace(commit)
	if len(commit) != 40 || !isHexString(commit) {
		return false, fmt.Errorf("invalid submitted head %q", commit)
	}
	if _, err := g.run("rev-parse", "--verify", "--quiet", "--end-of-options", commit+"^{commit}"); err != nil {
		return false, fmt.Errorf("submitted head %s is not in this repository: %w", shortSHA(commit), err)
	}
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
	countOut, err := g.run("rev-list", "--count", mergeBase+".."+commit)
	if err != nil {
		return false, err
	}
	submitted, err := strconv.Atoi(strings.TrimSpace(countOut))
	if err != nil || submitted <= 0 {
		return false, fmt.Errorf("cannot count submitted commits for %s", shortSHA(commit))
	}

	// Rebased series: every submitted commit has a patch-equivalent upstream.
	cherryOut, err := g.Cherry(target, commit)
	if err != nil {
		return false, err
	}
	observed, equivalent := 0, 0
	for _, line := range strings.Split(cherryOut, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 {
			return false, fmt.Errorf("unexpected git cherry output %q", line)
		}
		observed++
		if fields[0] == "-" {
			equivalent++
		}
	}
	if observed == submitted && equivalent == submitted {
		return true, nil
	}

	// Squashed landing: the whole delta equals one target commit's patch.
	delta, err := g.run("diff-tree", "-p", "--no-color", "--no-ext-diff", "--full-index", mergeBase, commit)
	if err != nil {
		return false, err
	}
	if strings.TrimSpace(delta) == "" {
		return false, fmt.Errorf("empty submitted delta for %s", shortSHA(commit))
	}
	deltaIDs, err := g.patchIDs([]byte(delta + "\n"))
	if err != nil {
		return false, err
	}
	if len(deltaIDs) != 1 {
		return false, fmt.Errorf("git patch-id returned %d ids for the submitted delta", len(deltaIDs))
	}
	log, err := g.run("log", "-p", "--no-merges", "--no-color", "--no-ext-diff", "--full-index", mergeBase+".."+target)
	if err != nil {
		return false, err
	}
	if strings.TrimSpace(log) == "" {
		return false, nil
	}
	targetIDs, err := g.patchIDs([]byte(log + "\n"))
	if err != nil {
		return false, err
	}
	for _, id := range targetIDs {
		if id == deltaIDs[0] {
			return true, nil
		}
	}
	return false, nil
}

// patchIDs runs `git patch-id --stable` over patch text and returns the ids.
func (g *Git) patchIDs(patch []byte) ([]string, error) {
	args := []string{"patch-id", "--stable"}
	if g.gitDir != "" {
		args = append([]string{"--git-dir=" + g.gitDir}, args...)
	}
	cmd := exec.Command("git", args...)
	util.SetDetachedProcessGroup(cmd)
	if g.workDir != "" {
		cmd.Dir = g.workDir
	}
	cmd.Stdin = bytes.NewReader(patch)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, g.wrapError(err, stdout.String(), stderr.String(), args)
	}
	var ids []string
	for _, line := range strings.Split(stdout.String(), "\n") {
		if fields := strings.Fields(line); len(fields) > 0 {
			ids = append(ids, fields[0])
		}
	}
	return ids, nil
}
