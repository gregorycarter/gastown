package cmd

import (
	"fmt"
	"os"
	"strings"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
)

// awaitingMergeBeads is the beads surface needed to hold a source bead open
// for a pending merge request. *beads.Beads satisfies it.
type awaitingMergeBeads interface {
	FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error)
	Show(id string) (*beads.Issue, error)
	Update(id string, opts beads.UpdateOptions) error
}

// mrHoldDecision records why gt done did or did not hold a source bead open.
type mrHoldDecision struct {
	Hold   bool
	MRID   string
	Reason string
}

// decideMRHold reports whether gt done should hold hookedBead open until its
// merge request lands instead of closing it on submission (hq-19pxc: the source
// bead was closed four seconds after the MR bead was created, so when the gate
// failed there was nothing left watching to reopen it).
//
// "An MR was created" is proven by an open merge-request bead pointing at this
// source, not by a flag: gt done reaches this code after creating the MR, and
// the same evidence is what the Refinery and the convoy feeder read. That keeps
// no-merge, review-only, DEFERRED and MR-creation-failed exits on the existing
// close path with no extra bookkeeping.
func decideMRHold(bd awaitingMergeBeads, closeOnMerge bool, exitType, hookedBeadID string, hookedBead *beads.Issue, preferMRID string) mrHoldDecision {
	if !closeOnMerge {
		return mrHoldDecision{Reason: "workflow.close_on_merge=false"}
	}
	if exitType != ExitCompleted {
		return mrHoldDecision{Reason: "exit_type=" + exitType}
	}
	if hookedBeadID == "" || bd == nil {
		return mrHoldDecision{Reason: "no source bead"}
	}
	// Ephemeral formula machinery (molecule wisps, workflow step beads) is not
	// merged — it is burned on completion and must keep closing.
	if strings.Contains(hookedBeadID, "-wisp-") || strings.Contains(hookedBeadID, "-wfs-") {
		return mrHoldDecision{Reason: "ephemeral bead"}
	}
	if fields := beads.ParseAttachmentFields(hookedBead); fields != nil {
		switch {
		case fields.NoMerge:
			return mrHoldDecision{Reason: "no_merge"}
		case fields.ReviewOnly:
			return mrHoldDecision{Reason: "review_only"}
		case strings.EqualFold(strings.TrimSpace(fields.MergeStrategy), "local"):
			return mrHoldDecision{Reason: "merge_strategy:local"}
		}
	}

	// hq-bjkbe4: the MR this gt done just created or resumed is read
	// directly. The lander can move it open -> blocked (first-seen staging
	// hold) within seconds of creation, and a per-status listing taken across
	// that transition missed it, so the source was closed as "no pending MR".
	// Only a closed MR, an MR for another source (a stale active_mr) or a
	// failed lookup falls back to the listing below.
	if preferMRID != "" {
		if mr, err := bd.Show(preferMRID); err == nil && mr != nil && !isTerminalMRStatus(mr.Status) &&
			beads.MatchesMRSourceIssue(mr.Description, hookedBeadID) {
			return mrHoldDecision{Hold: true, MRID: mr.ID, Reason: mr.Status + " MR " + mr.ID + " (submitted by this gt done)"}
		}
	}

	// kasb-juddf: any non-terminal MR holds the source. A blocked MR
	// (needs-repair, needs-rebase, MR hold) is still pending; closing the
	// source here strands it, because the repair sweep skips closed sources.
	pendingMRs, err := bd.FindPendingMRsForIssue(hookedBeadID)
	if err != nil {
		// Fail closed to the upstream behaviour: an unverifiable queue state
		// must not silently leave work beads open forever.
		return mrHoldDecision{Reason: fmt.Sprintf("MR lookup failed: %v", err)}
	}
	if len(pendingMRs) == 0 {
		return mrHoldDecision{Reason: "no pending MR for source"}
	}

	// The MR this gt done just created or resumed wins (hq-ftw90s.5: it may
	// be blocked after a carried staging-hold, or share the source with a
	// split bead's other half). Otherwise the newest open MR, else the newest
	// held one (FindPendingMRsForIssue lists open MRs last).
	mr := pendingMRs[len(pendingMRs)-1]
	for _, p := range pendingMRs {
		if preferMRID != "" && p != nil && p.ID == preferMRID {
			mr = p
			break
		}
	}
	return mrHoldDecision{Hold: true, MRID: mr.ID, Reason: mr.Status + " MR " + mr.ID}
}

// isTerminalMRStatus reports whether an MR bead status means the MR no
// longer owns its source.
func isTerminalMRStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "closed", "tombstone":
		return true
	}
	return false
}

// holdSourceForMerge parks the source bead in in_progress with no assignee and
// an awaiting-merge:<mr> label. in_progress keeps it out of `bd ready` and out
// of the capacity scheduler's status=="open" readiness test, so nothing
// re-dispatches it while the MR is in the queue; the label is what
// postMergeMR removes and what the convoy feeder and gt doctor read.
func holdSourceForMerge(bd awaitingMergeBeads, hookedBeadID string, hookedBead *beads.Issue, mrID string) error {
	inProgress := string(beads.StatusInProgress)
	noAssignee := ""
	opts := beads.UpdateOptions{
		Status:    &inProgress,
		Assignee:  &noAssignee,
		AddLabels: []string{beads.AwaitingMergeLabel(mrID)},
	}
	for _, existing := range beads.AwaitingMergeLabels(hookedBead) {
		if existing != opts.AddLabels[0] {
			opts.RemoveLabels = append(opts.RemoveLabels, existing)
		}
	}
	return bd.Update(hookedBeadID, opts)
}

// applyMRHoldOrClose is the single decision point gt done uses in place of an
// unconditional Close. It returns true when the bead was held (caller must not
// close it). When it returns false, reason is the decision reason, which the
// caller records on the close (hq-bjkbe4: a reasonless close left no audit of
// why gt done thought no MR was pending).
func applyMRHoldOrClose(bd awaitingMergeBeads, townRoot, exitType, hookedBeadID string, hookedBead *beads.Issue, preferMRID string) (held bool, reason string) {
	decision := decideMRHold(bd, config.CloseOnMergeEnabledForTown(townRoot), exitType, hookedBeadID, hookedBead, preferMRID)
	if !decision.Hold {
		fmt.Fprintf(os.Stderr, "Closing source bead %s on done (%s)\n", hookedBeadID, decision.Reason)
		return false, decision.Reason
	}
	if err := holdSourceForMerge(bd, hookedBeadID, hookedBead, decision.MRID); err != nil {
		// Non-fatal, but loud: falling through to the close would resurrect the
		// exact bug this replaces, so leave the bead as-is for the Witness.
		fmt.Fprintf(os.Stderr, "Warning: couldn't hold source bead %s for MR %s: %v\n", hookedBeadID, decision.MRID, err)
		return true, decision.Reason
	}
	fmt.Fprintf(os.Stderr, "Source bead %s held open (in_progress, %s) until %s lands\n",
		hookedBeadID, beads.AwaitingMergeLabel(decision.MRID), decision.MRID)
	return true, decision.Reason
}

// doneSourceCloseReason is the close reason gt done records when it closes the
// source instead of holding it for an MR.
func doneSourceCloseReason(exitType, decisionReason string) string {
	reason := "gt done " + strings.ToLower(exitType)
	if decisionReason != "" {
		reason += ": " + decisionReason
	}
	return reason
}
