package cmd

import (
	"errors"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// bd's claim guard: only the holder (or --force) may clear a live
// in_progress assignee. hq-ymk7lq.
func claimGuard(holder string) func(beads.UpdateOptions) error {
	return func(opts beads.UpdateOptions) error {
		if opts.Actor == holder {
			return nil
		}
		return errors.New(`cannot reassign: held by "` + holder + `" (in_progress)`)
	}
}

func carriedSource() *beads.Issue {
	issue := hq19pxcSource()
	issue.Status = string(beads.StatusInProgress)
	issue.Assignee = "factotum"
	return issue
}

func TestHoldSourceForMergeRetriesAsAssigneeWhenClaimGuardRefuses(t *testing.T) {
	t.Setenv("BD_ACTOR", "kasb_core/polecats/dust")
	bd := &fakeAwaitingMergeBeads{updateErrFor: claimGuard("factotum")}

	if err := holdSourceForMerge(bd, "bt-j6uu.12", carriedSource(), "bt-wisp-tgbaa"); err != nil {
		t.Fatalf("hold should succeed when retried as the assignee: %v", err)
	}
	if got := strings.Join(bd.actors, ","); got != ",factotum" {
		t.Fatalf("write actors = %q, want the caller first, then the assignee", got)
	}
	opts := bd.updates["bt-j6uu.12"]
	if opts.Assignee == nil || *opts.Assignee != "" || len(opts.AddLabels) != 1 || opts.AddLabels[0] != "awaiting-merge:bt-wisp-tgbaa" {
		t.Fatalf("retry must write the same hold, got %+v", opts)
	}
}

func TestHoldSourceForMergeDoesNotOverrideANewClaimant(t *testing.T) {
	// Negative test: the bead was re-claimed by someone else after gt done read
	// it. The retry acts as the OLD assignee, so the guard still refuses: no
	// --force, no stolen claim, and the error names both attempts.
	t.Setenv("BD_ACTOR", "kasb_core/polecats/dust")
	bd := &fakeAwaitingMergeBeads{updateErrFor: claimGuard("kasb_core/polecats/rust")}

	err := holdSourceForMerge(bd, "bt-j6uu.12", carriedSource(), "bt-wisp-tgbaa")
	if err == nil {
		t.Fatal("a bead held by a different live claimant must not be taken over")
	}
	if !strings.Contains(err.Error(), `retry as assignee "factotum"`) {
		t.Fatalf("error should report the assignee retry, got %v", err)
	}
}

func TestHoldSourceForMergeNoRetryWhenCallerIsAssignee(t *testing.T) {
	t.Setenv("BD_ACTOR", "factotum")
	bd := &fakeAwaitingMergeBeads{updateErr: errors.New("dolt write failed")}

	if err := holdSourceForMerge(bd, "bt-j6uu.12", carriedSource(), "bt-wisp-tgbaa"); err == nil {
		t.Fatal("expected the write error")
	}
	if bd.updateCalls != 1 {
		t.Fatalf("no retry when the caller already is the assignee, got %d writes", bd.updateCalls)
	}
}

func TestApplyMRHoldOrCloseRecordsHoldFailureForLoudExit(t *testing.T) {
	t.Setenv("BD_ACTOR", "kasb_core/polecats/dust")
	doneSourceHoldErr = nil
	t.Cleanup(func() { doneSourceHoldErr = nil })
	bd := &fakeAwaitingMergeBeads{
		openMRs:      []*beads.Issue{openMR("bt-wisp-tgbaa")},
		updateErrFor: claimGuard("kasb_core/polecats/rust"),
	}

	held, _ := applyMRHoldOrClose(bd, t.TempDir(), ExitCompleted, "bt-j6uu.12", carriedSource(), "")
	if !held {
		t.Fatal("a failed hold must still suppress the close")
	}
	if doneSourceHoldErr == nil || !strings.Contains(doneSourceHoldErr.Error(), "awaiting-merge:bt-wisp-tgbaa") {
		t.Fatalf("gt done must record the failed hold for a non-zero exit, got %v", doneSourceHoldErr)
	}
}

func TestApplyMRHoldOrCloseLeavesNoErrorOnSuccessfulRetry(t *testing.T) {
	t.Setenv("BD_ACTOR", "kasb_core/polecats/dust")
	doneSourceHoldErr = nil
	t.Cleanup(func() { doneSourceHoldErr = nil })
	bd := &fakeAwaitingMergeBeads{
		openMRs:      []*beads.Issue{openMR("bt-wisp-tgbaa")},
		updateErrFor: claimGuard("factotum"),
	}

	if held, _ := applyMRHoldOrClose(bd, t.TempDir(), ExitCompleted, "bt-j6uu.12", carriedSource(), ""); !held {
		t.Fatal("expected the source to be held")
	}
	if doneSourceHoldErr != nil {
		t.Fatalf("a successful retry must not fail gt done: %v", doneSourceHoldErr)
	}
}
