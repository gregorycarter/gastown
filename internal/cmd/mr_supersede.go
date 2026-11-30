package cmd

import (
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/steveyegge/gastown/internal/beads"
)

// hq-ftw90s.5: a new submission supersedes only the source's earlier MRs on
// the SAME branch. Before this, gt done and gt mq submit closed every other
// open MR for the source issue. On 30 Nov that closed kasb-wisp-lb1rai, the
// infra half of a split bead (branch ...+infra10), as "superseded" by the
// product half (...+mx3kqptz) seconds after the lander had pushed it; post-merge
// then refused the MR. A minute earlier and the infra half would never have
// landed. Blocked predecessors on the same branch (needs-repair, needs-rebase)
// were the opposite gap: status=open only, so they stayed open by hand.

// supersedeBeads is the beads surface the supersede pass needs.
type supersedeBeads interface {
	FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error)
	CloseWithReason(reason string, ids ...string) error
	Update(id string, opts beads.UpdateOptions) error
	AddComment(id, comment string) error
}

// headOnTargetFunc reports whether head is already on target (fresh fetch).
// An error means it could not be decided.
type headOnTargetFunc func(target, head string) (bool, error)

// mrLanderHoldLabels mark an MR the lander has acted on; a resubmission never
// closes it.
var mrLanderHoldLabels = []string{"landed-unproven", "landed-mechanically"}

// mrPersonHoldLabels are deliberate holds a person or role set (the lander's
// repair sweep honours the same list, bt_land.sh). An MR carrying one is kept
// as the record, and the hold is carried onto the new MR so a resubmission
// cannot walk around it.
var mrPersonHoldLabels = []string{"dispatch:hold", "needs-operator", "needs-operator-rollout",
	"needs-review", "live-validation", "hold:main-gate", "stop-line"}

// mrCarryForwardLabels move from every same-branch predecessor (closed or
// kept) to its replacement. A staging hold is head-bound (approval names a
// head), so it stays correct on the new head; needs-repair, needs-rebase and
// landed-unproven describe the old head and are never carried.
var mrCarryForwardLabels = append([]string{"staging-hold"}, mrPersonHoldLabels...)

type supersedeResult struct {
	Superseded []string
	Kept       map[string]string // MR id -> reason it was not superseded
	Carried    []string          // labels carried onto the new MR
}

// supersedeEarlierMRs closes the source's other pending MRs that the new MR
// replaces. Each candidate must be on exactly the same branch, open or
// blocked, carry no lander/operator hold, and have a recorded head that is
// proven NOT to be on its target; anything undecidable is left open.
func supersedeEarlierMRs(bd supersedeBeads, onTarget headOnTargetFunc, issueID, newMRID, newHead, branch string, out io.Writer) supersedeResult {
	res := supersedeResult{Kept: map[string]string{}}
	if issueID == "" || newMRID == "" || branch == "" || bd == nil {
		return res
	}
	pending, err := bd.FindPendingMRsForIssue(issueID)
	if err != nil {
		fmt.Fprintf(out, "  Warning: could not list earlier MRs for %s: %v (none superseded)\n", issueID, err)
		return res
	}
	carry := map[string]bool{}
	for _, old := range pending {
		if old == nil || old.ID == newMRID {
			continue
		}
		if f := beads.ParseMRFields(old); f != nil && f.Branch == branch {
			// Holds carry from every same-branch predecessor, superseded or
			// kept, so the new MR is never less held than the one it follows.
			for _, l := range mrCarryForwardLabels {
				if beads.HasLabel(old, l) {
					carry[l] = true
				}
			}
		}
		reason := supersedeKeepReason(old, onTarget, branch)
		if reason != "" {
			res.Kept[old.ID] = reason
			fmt.Fprintf(out, "  ○ Kept earlier MR %s: %s\n", old.ID, reason)
			continue
		}
		closeReason := fmt.Sprintf("superseded by %s", newMRID)
		if newHead != "" {
			closeReason = fmt.Sprintf("superseded by %s (%s)", newMRID, shortHead(newHead))
		}
		if err := bd.CloseWithReason(closeReason, old.ID); err != nil {
			fmt.Fprintf(out, "  Warning: could not supersede earlier MR %s: %v\n", old.ID, err)
			continue
		}
		res.Superseded = append(res.Superseded, old.ID)
		fmt.Fprintf(out, "  ○ SUPERSEDED earlier MR %s (same branch, %s)\n", old.ID, closeReason)
	}
	for _, l := range mrCarryForwardLabels {
		if carry[l] {
			res.Carried = append(res.Carried, l)
		}
	}
	if len(res.Carried) > 0 {
		// The lander's convention for a held MR is blocked + the hold label.
		blocked := "blocked"
		if err := bd.Update(newMRID, beads.UpdateOptions{Status: &blocked, AddLabels: res.Carried}); err != nil {
			fmt.Fprintf(out, "  Warning: could not carry %v onto %s: %v\n", res.Carried, newMRID, err)
		} else {
			fmt.Fprintf(out, "  ○ Carried %s onto %s (blocked)\n", strings.Join(res.Carried, ", "), newMRID)
			note := fmt.Sprintf("gt: carried %s from this source's earlier MR(s) on the same branch, so this MR is held too.", strings.Join(res.Carried, ", "))
			if len(res.Kept) > 0 {
				var kept []string
				for id, why := range res.Kept {
					kept = append(kept, id+" ("+why+")")
				}
				sort.Strings(kept)
				note += " Kept, not superseded: " + strings.Join(kept, "; ") + ". Release THIS MR (the newest head), not the kept one."
			}
			if err := bd.AddComment(newMRID, note); err != nil {
				fmt.Fprintf(out, "  Warning: could not comment on %s: %v\n", newMRID, err)
			}
		}
	}
	return res
}

// supersedeKeepReason returns why old must NOT be superseded, or "".
func supersedeKeepReason(old *beads.Issue, onTarget headOnTargetFunc, branch string) string {
	fields := beads.ParseMRFields(old)
	if fields == nil || fields.Branch == "" {
		return "no branch recorded"
	}
	if fields.Branch != branch {
		return "different branch " + fields.Branch
	}
	switch old.Status {
	case "open", "blocked":
	default:
		return "status " + old.Status
	}
	for _, l := range append(append([]string{}, mrLanderHoldLabels...), mrPersonHoldLabels...) {
		if beads.HasLabel(old, l) {
			return "carries " + l
		}
	}
	head := strings.TrimSpace(fields.CommitSHA)
	if head == "" {
		return "no commit_sha recorded; cannot prove it is not on the target"
	}
	target := strings.TrimSpace(fields.Target)
	if target == "" {
		target = "main"
	}
	if onTarget == nil {
		return "no git access to check the target"
	}
	landed, err := onTarget(target, head)
	if err != nil {
		return fmt.Sprintf("could not check whether %s is on %s: %v", shortHead(head), target, err)
	}
	if landed {
		return fmt.Sprintf("head %s is already on %s (the lander's post-merge closes it)", shortHead(head), target)
	}
	return ""
}

func shortHead(sha string) string {
	if len(sha) > 9 {
		return sha[:9]
	}
	return sha
}
