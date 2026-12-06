package refinery

import (
	"bytes"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// kasb-6awkx topology: a polecat submits a pin-only prerequisite MR with
// "gt mq submit --partial", keeps working, then finishes with gt done. The
// source carries the prerequisite's awaiting-merge label and the final one's.
func partialSourceIssue() *beads.Issue {
	issue := workIssue("kasb-6awkx", string(beads.StatusInProgress))
	issue.Assignee = "kasb_core/polecats/pipboy"
	issue.Labels = []string{"kasb", beads.AwaitingMergeLabel("kasb-wisp-nt25k3"), beads.AwaitingMergeLabel("kasb-wisp-final")}
	return issue
}

func TestPartialPostMergeKeepsSourceOpenAndDropsOnlyItsAwaitingMerge(t *testing.T) {
	work := newLabelAwareWorkBeadStore()
	work.add(partialSourceIssue())
	var out bytes.Buffer

	result := closeMergedWorkBead(work, nil, &out, mergedWorkBeadCloseRequest{
		MRID:        "kasb-wisp-nt25k3",
		Target:      "main",
		SourceIssue: "kasb-6awkx",
		MergeCommit: "edc5a2d0c",
		Partial:     true,
	})

	if result.Closed || !result.KeptOpen || result.NotFound || result.WorkBeadID != "kasb-6awkx" {
		t.Fatalf("partial post-merge result = %+v, want kept open", result)
	}
	src := work.issues["kasb-6awkx"]
	if src.Status != string(beads.StatusInProgress) || src.Assignee != "kasb_core/polecats/pipboy" {
		t.Fatalf("source status=%q assignee=%q, want in_progress and still hooked to its worker", src.Status, src.Assignee)
	}
	if len(work.closeCalls) != 0 {
		t.Fatalf("partial MR closed the source: %v", work.closeCalls)
	}
	if beads.HasLabel(src, beads.AwaitingMergeLabel("kasb-wisp-nt25k3")) {
		t.Fatalf("partial MR's own awaiting-merge label survived: %v", src.Labels)
	}
	if !beads.HasLabel(src, beads.AwaitingMergeLabel("kasb-wisp-final")) || !beads.HasLabel(src, "kasb") {
		t.Fatalf("partial post-merge removed labels it does not own: %v", src.Labels)
	}
	if !strings.Contains(out.String(), "Source kept open (partial submission)") {
		t.Fatalf("output %q missing the kept-open notice", out.String())
	}

	// The following full MR (gt done, no --partial) closes the source as today.
	final := closeMergedWorkBead(work, nil, nil, mergedWorkBeadCloseRequest{
		MRID:        "kasb-wisp-final",
		Target:      "main",
		SourceIssue: "kasb-6awkx",
		MergeCommit: "f00dfeed",
	})
	if !final.Closed || final.KeptOpen {
		t.Fatalf("final MR result = %+v, want the source closed", final)
	}
	if src.Status != string(beads.StatusClosed) || beads.IsAwaitingMerge(src) {
		t.Fatalf("after final MR: status=%q labels=%v, want closed with no awaiting-merge", src.Status, src.Labels)
	}
	if !strings.HasPrefix(work.lastCloseReason, "Merged in kasb-wisp-final") {
		t.Fatalf("close reason = %q, want the final MR's receipt", work.lastCloseReason)
	}
}

func TestPartialPostMergeWithoutOwnLabelTouchesNothing(t *testing.T) {
	work := newLabelAwareWorkBeadStore()
	issue := workIssue("kasb-6awkx", string(beads.StatusInProgress))
	issue.Labels = []string{beads.AwaitingMergeLabel("kasb-wisp-other")}
	work.add(issue)

	result := closeMergedWorkBead(work, nil, nil, mergedWorkBeadCloseRequest{
		MRID:        "kasb-wisp-gtu9d9",
		SourceIssue: "kasb-6awkx",
		Partial:     true,
	})
	if !result.KeptOpen || len(work.closeCalls) != 0 || len(work.updateCalls) != 0 {
		t.Fatalf("result=%+v closes=%v updates=%v; want no writes", result, work.closeCalls, work.updateCalls)
	}
}

func TestPartialFieldRoundTripsToMergeRequests(t *testing.T) {
	issue := &beads.Issue{
		ID:          "kasb-wisp-nt25k3",
		Labels:      []string{"gt:merge-request"},
		Status:      "open",
		Description: "branch: polecat/pipboy/kasb-6awkx+pins\ntarget: main\nsource_issue: kasb-6awkx\nrig: kasb_core\npartial: true",
	}
	fields := beads.ParseMRFields(issue)
	if fields == nil || !fields.Partial {
		t.Fatalf("ParseMRFields partial = %+v", fields)
	}
	if !strings.Contains(beads.FormatMRFields(fields), "partial: true") {
		t.Fatalf("FormatMRFields dropped partial: %q", beads.FormatMRFields(fields))
	}
	if again := beads.ParseMRFields(&beads.Issue{Description: beads.SetMRFields(issue, fields)}); again == nil || !again.Partial {
		t.Fatalf("SetMRFields round trip lost partial: %+v", again)
	}

	mgr, _ := setupTestManager(t)
	if mr := mgr.issueToMR(issue); mr == nil || !mr.Partial {
		t.Fatalf("issueToMR partial = %+v", mr)
	}
	info := issueToMRInfo(issue, fields)
	if !info.Partial || !mergeRequestFromMRInfo(info).Partial {
		t.Fatalf("MRInfo partial = %v", info.Partial)
	}

	issue.Description = strings.TrimSuffix(issue.Description, "\npartial: true")
	if f := beads.ParseMRFields(issue); f == nil || f.Partial {
		t.Fatalf("an MR without the field must not be partial: %+v", f)
	}
}
