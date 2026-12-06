package cmd

import (
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/refinery"
)

type fakePartialMRStore struct {
	issues  map[string]*beads.Issue
	updates int
}

func (f *fakePartialMRStore) Show(id string) (*beads.Issue, error) {
	if issue, ok := f.issues[id]; ok {
		copy := *issue
		return &copy, nil
	}
	return nil, beads.ErrNotFound
}

func (f *fakePartialMRStore) Update(id string, opts beads.UpdateOptions) error {
	f.updates++
	if opts.Description != nil {
		f.issues[id].Description = *opts.Description
	}
	return nil
}

func isPartialMR(issue *beads.Issue) bool {
	fields := beads.ParseMRFields(issue)
	return fields != nil && fields.Partial
}

// Review scenario: a partial MR P at S1 (gt mq submit --partial), then gt done
// with no new commits reuses P by branch+SHA. gt done is a full submission, so
// P must lose partial and its landing must close the source.
func TestDoneReusingPartialMRClearsPartial(t *testing.T) {
	desc := mqSubmitDescription("polecat/pipboy/kasb-6awkx+x", "main", "kasb-6awkx", "kasb_core", strings.Repeat("a", 40), "pipboy", true)
	store := &fakePartialMRStore{issues: map[string]*beads.Issue{"kasb-wisp-p": {ID: "kasb-wisp-p", Description: desc}}}
	if !isPartialMR(store.issues["kasb-wisp-p"]) {
		t.Fatal("fixture: P must start partial")
	}

	if err := clearDoneMRPartial(store.Show, store.Update, "kasb-wisp-p"); err != nil {
		t.Fatal(err)
	}
	if isPartialMR(store.issues["kasb-wisp-p"]) {
		t.Fatalf("gt done kept partial on the reused MR: %q", store.issues["kasb-wisp-p"].Description)
	}
	fields := beads.ParseMRFields(store.issues["kasb-wisp-p"])
	if fields.CommitSHA != strings.Repeat("a", 40) || fields.SourceIssue != "kasb-6awkx" {
		t.Fatalf("clearing partial changed other fields: %+v", fields)
	}
	// Idempotent: a non-partial MR is not rewritten.
	if err := clearDoneMRPartial(store.Show, store.Update, "kasb-wisp-p"); err != nil || store.updates != 1 {
		t.Fatalf("second clear: err=%v updates=%d, want 1 write total", err, store.updates)
	}
}

func TestMQSubmitReuseTakesThisSubmissionsPartialness(t *testing.T) {
	desc := mqSubmitDescription("b", "main", "kasb-x", "kasb_core", strings.Repeat("a", 40), "w", true)
	store := &fakePartialMRStore{issues: map[string]*beads.Issue{"mr": {ID: "mr", Description: desc}}}

	mr, _ := store.Show("mr")
	if err := syncMRPartial(store.Update, mr, false); err != nil {
		t.Fatal(err)
	}
	if isPartialMR(store.issues["mr"]) {
		t.Fatal("a non-partial gt mq submit reusing a partial MR kept partial")
	}
	mr, _ = store.Show("mr")
	if err := syncMRPartial(store.Update, mr, true); err != nil {
		t.Fatal(err)
	}
	if !isPartialMR(store.issues["mr"]) {
		t.Fatal("a --partial gt mq submit reusing a full MR did not mark it partial")
	}
}

func TestConflictRemediationClearsPartial(t *testing.T) {
	mr := &beads.Issue{ID: "mr", Description: "branch: b\ntarget: main\nsource_issue: kasb-x\ncommit_sha: old\npartial: true"}
	fields := beads.ParseMRFields(mr)
	desc, err := conflictRemediationMRDescription(mr, fields, "gt-conflict", "new-sha", false, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if isPartialMR(&beads.Issue{Description: desc}) {
		t.Fatalf("gt done conflict remediation kept partial: %q", desc)
	}
}

func TestKasbResubmitRecoveryStatesPartial(t *testing.T) {
	mr, _, _ := kasbRecoveryFixture()
	mr.Description += "\npartial: true"
	head := strings.Repeat("c", 40)
	full, err := kasbResubmittedDescription(mr, head, false)
	if err != nil {
		t.Fatal(err)
	}
	if isPartialMR(&beads.Issue{Description: full}) {
		t.Fatalf("resubmit-recovery without --partial kept partial: %q", full)
	}
	kept, err := kasbResubmittedDescription(mr, head, true)
	if err != nil {
		t.Fatal(err)
	}
	if !isPartialMR(&beads.Issue{Description: kept}) || strings.Count(kept, "partial:") != 1 {
		t.Fatalf("resubmit-recovery --partial: %q", kept)
	}
}

func TestMQSubmitPartialRequiresNoCleanup(t *testing.T) {
	if err := validateMQSubmitPartial(true, false); err == nil || !strings.Contains(err.Error(), "--no-cleanup") {
		t.Fatalf("--partial without --no-cleanup = %v, want a --no-cleanup error", err)
	}
	for _, ok := range [][2]bool{{true, true}, {false, false}, {false, true}} {
		if err := validateMQSubmitPartial(ok[0], ok[1]); err != nil {
			t.Fatalf("partial=%v noCleanup=%v: %v", ok[0], ok[1], err)
		}
	}
	prevPartial, prevNoCleanup := mqSubmitPartial, mqSubmitNoCleanup
	t.Cleanup(func() { mqSubmitPartial, mqSubmitNoCleanup = prevPartial, prevNoCleanup })
	mqSubmitPartial, mqSubmitNoCleanup = true, false
	if err := runMqSubmit(mqSubmitCmd, nil); err == nil || !strings.Contains(err.Error(), "--no-cleanup") {
		t.Fatalf("runMqSubmit --partial without --no-cleanup = %v", err)
	}
}

// A partial landing keeps the worker's branch: no remote or local delete.
func TestPostMergeKeepsPartialMRBranch(t *testing.T) {
	head := strings.Repeat("a", 40)
	g := &fakeMQPostMergeGit{remoteTip: head, localHead: head}
	mr := &refinery.MergeRequest{ID: "mr", Branch: "polecat/pipboy/kasb-6awkx+x", CommitSHA: head, Partial: true}
	cleanup, err := cleanupMQPostMergeBranch(t.TempDir(), g, mr, false)
	if err != nil {
		t.Fatal(err)
	}
	if !cleanup.Partial || cleanup.RemoteDeleted || cleanup.LocalDeleted || len(g.deletedBranches) != 0 || len(g.localDeleted) != 0 {
		t.Fatalf("partial landing deleted its branch: cleanup=%+v remote=%v local=%v", cleanup, g.deletedBranches, g.localDeleted)
	}
	mr.Partial = false
	if cleanup, err := cleanupMQPostMergeBranch(t.TempDir(), g, mr, false); err != nil || !cleanup.RemoteDeleted {
		t.Fatalf("full landing must still delete the branch: %+v %v", cleanup, err)
	}
}
