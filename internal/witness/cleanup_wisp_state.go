package witness

import (
	"errors"
	"strings"

	"github.com/steveyegge/gastown/internal/beads"
)

// hq-2qdxu3: the completion handlers route on AssessActiveMR's Pending, which
// is fail-closed (a missing or closed MR whose source is still open counts as
// pending, so the polecat is never reclaimed over unlanded work). That is right
// for the hold, but the cleanup wisp was then labelled state:merge-requested
// for a branch that had no MR at all: 117 kasb wisps from 3 to 7 Dec that no
// merge would ever close. The wisp gets merge-requested only when an MR
// actually exists for the completion; otherwise it keeps createCleanupWisp's
// state:pending. hasPendingMR still protects the polecat through active_mr.

// cleanupWispStateForCompletion returns the state label a completion's cleanup
// wisp should carry.
func cleanupWispStateForCompletion(bd *BdCli, workDir string, payload *PolecatDonePayload) string {
	if completionMRExists(bd, workDir, payload) {
		return "merge-requested"
	}
	return "pending"
}

// completionMRExists reports whether a non-terminal MR exists for the
// completion: the reported MR when it is live and on the completion's branch,
// else any open MR for the branch. An MR lookup that fails for a reason other
// than not-found counts as existing (the previous behaviour), so an outage
// never drops a real merge-requested wisp.
func completionMRExists(bd *BdCli, workDir string, payload *PolecatDonePayload) bool {
	if payload == nil {
		return false
	}
	if mrID := strings.TrimSpace(payload.MRID); mrID != "" {
		mr, err := beadCLIShower{bd: bd, workDir: workDir}.Show(mrID)
		switch {
		case err == nil && mr != nil && !beads.IssueStatus(strings.TrimSpace(mr.Status)).IsTerminal():
			fields := beads.ParseMRFields(mr)
			if payload.Branch == "" || fields == nil || fields.Branch == "" || fields.Branch == payload.Branch {
				return true
			}
		case err != nil && !errors.Is(err, beads.ErrNotFound) && !mrLookupNotFound(err):
			return true
		}
	}
	return payload.Branch != "" && findMRBeadForBranch(bd, workDir, payload.Branch) != ""
}

// mrLookupNotFound also accepts bd's "no issue found" wording, which
// isBdNotFoundError (shared with the fail-closed active_mr hold) does not.
func mrLookupNotFound(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "no issue found")
}
