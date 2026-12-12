package cmd

import (
	"fmt"
	"strings"

	"github.com/steveyegge/gastown/internal/checkpoint"
	"github.com/steveyegge/gastown/internal/git"
)

// squashDoneAutoCheckpoints folds the daemon's 'WIP: checkpoint (auto)'
// commits out of the unpublished part of the branch before gt done pushes it
// (hq-m6r1tm). checkpoint_dog writes those commits to protect a crashed
// session's work, and a rig's push gate (kasb wip-commit-check in the
// pre-push hook) refuses any WIP subject, so every polecat with one hit
// PUSH_FAILED and squashed by hand.
//
// Only commits after both the merge-base with the target and the branch's
// pushed tip are touched, so published history is never rewritten and the
// push needs no force. Anything doubtful (pushed tip unreadable or diverged,
// staged changes) leaves the branch untouched and the gate decides as before.
func squashDoneAutoCheckpoints(g *git.Git, branch, targetRef, issueID string) (checkpoint.AutoSquashResult, string, error) {
	var none checkpoint.AutoSquashResult
	workDir := g.WorkDir()
	n, err := checkpoint.CountWIPCommits(workDir, targetRef)
	if err != nil || n == 0 {
		return none, "", nil // nothing to do, or no usable merge-base: leave it to the existing checks
	}
	mergeBase, err := g.MergeBase(targetRef, "HEAD")
	if err != nil {
		return none, "", nil
	}
	mergeBase = strings.TrimSpace(mergeBase)
	base := mergeBase
	tip, err := g.PushRemoteBranchTip("origin", branch)
	if err != nil {
		return none, fmt.Sprintf("could not read the pushed tip of %s (%v)", branch, err), nil
	}
	if tip != "" && tip != mergeBase {
		published, err := g.IsAncestor(tip, "HEAD")
		if err != nil || !published {
			return none, fmt.Sprintf("the pushed tip %s is not in HEAD", shortDoneSHA(tip)), nil
		}
		newer, err := g.IsAncestor(mergeBase, tip)
		if err != nil {
			return none, fmt.Sprintf("could not order the pushed tip %s against the merge-base (%v)", shortDoneSHA(tip), err), nil
		}
		if newer {
			base = tip
		} else if older, err := g.IsAncestor(tip, mergeBase); err != nil || !older {
			// e.g. main merged into the branch after the push: a squash from
			// the merge-base would drop the pushed tip and need a force push.
			return none, fmt.Sprintf("the pushed tip %s and the merge-base with %s have diverged", shortDoneSHA(tip), targetRef), nil
		}
	}
	res, err := checkpoint.SquashAutoCheckpoints(workDir, base,
		fmt.Sprintf("%s: squash auto-checkpoint commits", issueID))
	if err != nil {
		return res, "", err
	}
	return res, res.SkipReason, nil
}
