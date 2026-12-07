package refinery

import (
	"fmt"
	"io"
	"strings"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/witness"
)

// hq-2qdxu3: postMergeMR closes the witness's cleanup wisps for a landed
// branch (kasb-6hnw9), but an MR closed WITHOUT merging (rejected, ineligible,
// superseded by a sibling's landing) left its branch's merge-requested wisp
// open forever: 90 kasb wisps from 3 to 7 Dec. These helpers close them on the
// unmerged close paths too.

// findOpenCleanupWispsForBranch is a seam so tests can stub the wisp lookup.
var findOpenCleanupWispsForBranch = witness.OpenCleanupWispsForBranch

// branchHasOtherPendingMR is a seam so tests can stub the MR listing. It
// reports whether a non-terminal MR other than exceptMRID still names branch;
// such an MR (a same-branch resubmission) still owns the branch's wisp.
var branchHasOtherPendingMR = func(b *beads.Beads, branch, exceptMRID string) (bool, error) {
	issues, err := b.ListMergeRequests(beads.ListOptions{Status: "all", Label: "gt:merge-request"})
	if err != nil {
		return false, err
	}
	prefix := "branch: " + branch + "\n"
	for _, issue := range issues {
		if issue == nil || issue.ID == exceptMRID || isTerminalMRIssueStatus(issue.Status) {
			continue
		}
		if strings.HasPrefix(issue.Description, prefix) {
			return true, nil
		}
	}
	return false, nil
}

func isTerminalMRIssueStatus(status string) bool {
	return beads.IssueStatus(strings.TrimSpace(status)).IsTerminal()
}

// unmergedCleanupWispReason is the close reason recorded on the wisp.
func unmergedCleanupWispReason(mrID, branch, closeReason string) string {
	reason := fmt.Sprintf("MR %s closed unmerged", mrID)
	if closeReason = strings.TrimSpace(closeReason); closeReason != "" {
		reason += " (" + closeReason + ")"
	}
	return reason + fmt.Sprintf("; branch %s has no pending MR", branch)
}

// closeCleanupWispsForUnmergedMR closes the open cleanup wisps whose Branch:
// is the branch of an MR that was just closed without merging, unless another
// pending MR still names that branch. Best effort: it never fails the close.
func closeCleanupWispsForUnmergedMR(b *beads.Beads, workDir string, out io.Writer, mrID, branch, closeReason string) []string {
	branch = strings.TrimSpace(branch)
	if branch == "" || strings.TrimSpace(mrID) == "" {
		return nil
	}
	if out == nil {
		out = io.Discard
	}
	if normalizedMRCloseReason(closeReason) == string(CloseReasonMerged) {
		// The merge path (postMergeMR) owns landed branches.
		return nil
	}
	// Most unmerged closes have no wisp (the witness creates one only for a
	// live MR), so look for one before listing every MR.
	wisps, err := findOpenCleanupWispsForBranch(workDir, branch)
	if err != nil {
		_, _ = fmt.Fprintf(out, "Warning: could not look up cleanup wisps for %s: %v\n", branch, err)
	}
	if len(wisps) == 0 {
		return nil
	}
	pending, err := branchHasOtherPendingMR(b, branch, mrID)
	if err != nil {
		_, _ = fmt.Fprintf(out, "Warning: cleanup wisps for %s left open (could not list MRs: %v)\n", branch, err)
		return nil
	}
	if pending {
		return nil
	}
	closed, err := closeCleanupWispsForBranch(workDir, branch, unmergedCleanupWispReason(mrID, branch, closeReason))
	if err != nil {
		_, _ = fmt.Fprintf(out, "Warning: could not close cleanup wisps for %s: %v\n", branch, err)
	}
	if len(closed) > 0 {
		_, _ = fmt.Fprintf(out, "  closed cleanup wisp(s) %s (MR %s closed unmerged)\n", strings.Join(closed, ", "), mrID)
	}
	return closed
}
