package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/style"
)

// pendingMRSourcesFn is the seam tests replace. It maps each of ids that is the
// source_issue of a non-terminal merge request to that MR's ID.
var pendingMRSourcesFn = pendingMRSourcesForIDs

// pendingMRSourcesForIDs reads the merge queue directly (hq-gc6ys4): a work
// bead whose MR is open, in progress or blocked is in flight even when it
// carries no awaiting-merge label (the MR was created by hand, or the hold
// failed). Feeding it to a fresh polecat finds no diff, closes the source "no
// changes", and the lander then closes the approved MR as STALE.
//
// One query per beads database that holds one of ids. A database whose queue
// cannot be read falls back to the label check alone, with a warning: an
// unreadable queue must not stop all dispatch.
func pendingMRSourcesForIDs(townRoot string, ids []string) map[string]string {
	found := map[string]string{}
	groups := groupBeadIDsByResolvedBeadsDir(townRoot, ids)
	dirs := make([]string, 0, len(groups))
	for dir := range groups {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	for _, beadsDir := range dirs {
		sources, err := beads.NewWithBeadsDir(filepath.Dir(beadsDir), beadsDir).PendingMRSourceIssues()
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s scheduler: merge queue unreadable in %s (open-MR guard falls back to labels): %v\n",
				style.Warning.Render("⚠"), beadsDir, err)
			continue
		}
		for _, id := range groups[beadsDir] {
			if mr := sources[id]; mr != "" {
				found[id] = mr
			}
		}
	}
	return found
}

// applyPendingMRGuard marks a fresh-work row not ready while its work bead is
// the source of a pending MR. Recovery contexts exist to resume that MR and
// are left alone; anything else would hand a fresh polecat a bead whose change
// is already queued.
func applyPendingMRGuard(a *scheduledContextAssessment, pendingMRs map[string]string) {
	if a == nil || a.fields == nil || a.fields.IsRecovery() {
		return
	}
	if mr := pendingMRs[a.fields.WorkBeadID]; mr != "" {
		a.pendingMR = mr
		a.ready = false
	}
}

// doneNoMRPendingMRSkipReasonFn is the seam tests replace.
var doneNoMRPendingMRSkipReasonFn = doneNoMRPendingMRSkipReason

// doneNoMRPendingMRSkipReason returns why gt done must not close issueID as
// "no code changes": a merge request for it is still pending (hq-gc6ys4), or
// the queue could not be read to rule that out. "" means closing is safe.
func doneNoMRPendingMRSkipReason(bd *beads.Beads, issueID string) string {
	if bd == nil || issueID == "" {
		return ""
	}
	sources, err := bd.PendingMRSourceIssues()
	return pendingMRCloseSkipReason(issueID, sources, err)
}

func pendingMRCloseSkipReason(issueID string, sources map[string]string, err error) string {
	if err != nil {
		return fmt.Sprintf("could not read the merge queue to check %s for a pending MR (%v) — not closing it as 'no code changes'", issueID, err)
	}
	if mr := sources[issueID]; mr != "" {
		return fmt.Sprintf("%s is the source of pending MR %s — its change is in the merge queue, not on main; not closing it as 'no code changes'", issueID, mr)
	}
	return ""
}
