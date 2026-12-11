package polecat

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
)

// hq-plvxni: a purged or closed active_mr whose source moved on to another
// worker, or was released with this polecat's branch safe on origin, must not
// hold a recovery slot as PENDING_MR forever. Shapes from 5 Dec on kasb_core.

type fakeSourceMRs struct {
	mrs map[string][]*beads.Issue
	err error
}

func (f fakeSourceMRs) FindPendingMRsForIssue(issueID string) ([]*beads.Issue, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.mrs[issueID], nil
}

var movedOnNow = time.Date(2026, 12, 5, 4, 30, 0, 0, time.UTC)

const movedOnSource = "kasb-6d2qm.1"

func rustLiveMR() *beads.Issue {
	return &beads.Issue{ID: "kasb-wisp-hqj5na", Status: "open", Description: "branch: polecat/rust/kasb-6d2qm.1+mx9r350w\ntarget: main\nsource_issue: kasb-6d2qm.1\nrig: kasb_core\nworker: rust\n"}
}

// thunderInput: thunder's agent bead points at kasb-wisp-bs8c54, closed at
// 01:28Z and purged; its branch is pushed and clean.
func thunderInput() ActiveMRInput {
	return ActiveMRInput{
		ActiveMR:        "kasb-wisp-bs8c54",
		SourceIssueHint: movedOnSource,
		RequireGitSafe:  true,
		GitSafe:         true,
		CompletionTime:  "2026-12-05T00:40:00Z",
		Now:             movedOnNow,
		Polecat:         "thunder",
		Assignee:        "kasb_core/polecats/thunder",
		Branch:          "polecat/thunder/kasb-6d2qm.1+abc123",
	}
}

// rustInput: rust's active_mr kasb-wisp-hqj5na was closed as a disposition and
// purged; the source is open, unassigned and queued.
func rustInput() ActiveMRInput {
	return ActiveMRInput{
		ActiveMR:        "kasb-wisp-hqj5na",
		SourceIssueHint: movedOnSource,
		RequireGitSafe:  true,
		GitSafe:         true,
		CompletionTime:  "2026-12-05T02:21:00Z",
		Now:             movedOnNow,
		Polecat:         "rust",
		Assignee:        "kasb_core/polecats/rust",
		Branch:          "polecat/rust/kasb-6d2qm.1+mx9r350w",
	}
}

func TestActiveMRThunderShapeIsNotPending(t *testing.T) {
	reader := fakeActiveMRReader{issues: map[string]*beads.Issue{
		movedOnSource: {ID: movedOnSource, Status: "in_progress", Assignee: "kasb_core/polecats/rust"},
	}}
	in := thunderInput()
	in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {rustLiveMR()}}}
	got := AssessActiveMR(reader, in)
	if got.Pending {
		t.Fatalf("thunder stays PENDING_MR although rust owns the source's live MR: %q", got.Reason)
	}
	if got.ReassignedTo != "kasb-wisp-hqj5na" || got.SourceTerminal {
		t.Fatalf("%+v", got)
	}

	// The same with the MR closed but not yet purged.
	reader.issues["kasb-wisp-bs8c54"] = &beads.Issue{ID: "kasb-wisp-bs8c54", Status: "closed", Description: "branch: polecat/thunder/kasb-6d2qm.1+abc123\nsource_issue: kasb-6d2qm.1\nworker: thunder\n"}
	if got := AssessActiveMR(reader, in); got.Pending || got.ReassignedTo == "" {
		t.Fatalf("closed MR, source re-dispatched: %+v", got)
	}
}

func TestActiveMRRustShapeIsNotPending(t *testing.T) {
	reader := fakeActiveMRReader{issues: map[string]*beads.Issue{
		movedOnSource: {ID: movedOnSource, Status: "open"}, // unassigned, queued
	}}
	in := rustInput()
	in.SourceMRs = fakeSourceMRs{}
	got := AssessActiveMR(reader, in)
	if got.Pending {
		t.Fatalf("rust stays recovery-blocked although its MR is purged, the source is not its own and its branch is safe: %q", got.Reason)
	}
	if !got.MissingReleased {
		t.Fatalf("%+v", got)
	}
}

func TestActiveMRMovedOnLookupErrorsStayPending(t *testing.T) {
	boom := errors.New("dial tcp 127.0.0.1:3307: connect: connection refused")
	cases := []struct {
		name   string
		reader fakeActiveMRReader
		in     func() ActiveMRInput
	}{
		{"thunder: listing the source's MRs fails", fakeActiveMRReader{issues: map[string]*beads.Issue{
			movedOnSource: {ID: movedOnSource, Status: "open"},
		}}, func() ActiveMRInput {
			in := thunderInput()
			in.SourceMRs = fakeSourceMRs{err: boom}
			return in
		}},
		{"thunder: the MR lookup fails (not a not-found)", fakeActiveMRReader{
			issues: map[string]*beads.Issue{movedOnSource: {ID: movedOnSource, Status: "open"}},
			errs:   map[string]error{"kasb-wisp-bs8c54": boom},
		}, func() ActiveMRInput {
			in := thunderInput()
			in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {rustLiveMR()}}}
			return in
		}},
		{"rust: the source lookup fails", fakeActiveMRReader{errs: map[string]error{movedOnSource: boom}}, func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			return in
		}},
		{"rust: listing the source's MRs fails", fakeActiveMRReader{issues: map[string]*beads.Issue{
			movedOnSource: {ID: movedOnSource, Status: "open"},
		}}, func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{err: boom}
			return in
		}},
		{"rust: the town lookup fails", fakeActiveMRReader{issues: map[string]*beads.Issue{
			movedOnSource: {ID: movedOnSource, Status: "open"},
		}}, func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			in.TownReader = fakeActiveMRReader{errs: map[string]error{"kasb-wisp-hqj5na": boom}}
			return in
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := AssessActiveMR(c.reader, c.in())
			if !got.Pending {
				t.Fatalf("a lookup error released the hold: %+v", got)
			}
			if got.ReassignedTo != "" || got.MissingReleased {
				t.Fatalf("%+v", got)
			}
		})
	}
}

func TestActiveMRMovedOnGuardsStayPending(t *testing.T) {
	openSource := func() fakeActiveMRReader {
		return fakeActiveMRReader{issues: map[string]*beads.Issue{movedOnSource: {ID: movedOnSource, Status: "open"}}}
	}
	cases := []struct {
		name   string
		reader fakeActiveMRReader
		in     func() ActiveMRInput
		reason string
	}{
		{"rust: MR missing for under an hour", openSource(), func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			in.CompletionTime = movedOnNow.Add(-30 * time.Minute).Format(time.RFC3339)
			return in
		}, "mr_missing_age"},
		{"rust: completion time unknown", openSource(), func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			in.CompletionTime = ""
			return in
		}, "mr_missing_age=unknown"},
		{"rust: git unsafe", openSource(), func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			in.GitSafe = false
			return in
		}, ""},
		{"rust: source assigned to this polecat", fakeActiveMRReader{issues: map[string]*beads.Issue{
			movedOnSource: {ID: movedOnSource, Status: "hooked", Assignee: "kasb_core/polecats/rust"},
		}}, func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			return in
		}, "source_assignee=this_polecat"},
		{"rust: source on this polecat's hook", openSource(), func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			in.HookBead = movedOnSource
			return in
		}, "source_hooked=this_polecat"},
		{"rust: still resolvable town-side", openSource(), func() ActiveMRInput {
			in := rustInput()
			in.SourceMRs = fakeSourceMRs{}
			in.TownReader = fakeActiveMRReader{issues: map[string]*beads.Issue{"kasb-wisp-hqj5na": {ID: "kasb-wisp-hqj5na", Status: "open"}}}
			return in
		}, "mr_town=present"},
		{"thunder: the live MR is this polecat's own", openSource(), func() ActiveMRInput {
			in := thunderInput()
			own := &beads.Issue{ID: "kasb-wisp-new", Status: "open", Description: "branch: polecat/thunder/kasb-6d2qm.1+def456\nsource_issue: kasb-6d2qm.1\nworker: thunder\n"}
			in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {own}}}
			return in
		}, "this polecat's"},
		{"thunder: the live MR names no worker or branch", openSource(), func() ActiveMRInput {
			in := thunderInput()
			anon := &beads.Issue{ID: "kasb-wisp-anon", Status: "open", Description: "source_issue: kasb-6d2qm.1\n"}
			in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {anon}}}
			in.GitSafe = true
			in.HookBead = movedOnSource // keep the rust path out of it
			return in
		}, "worker=unknown"},
		{"no polecat identity keeps the old behaviour", openSource(), func() ActiveMRInput {
			in := thunderInput()
			in.Polecat, in.Assignee, in.Branch = "", "", ""
			in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {rustLiveMR()}}}
			return in
		}, "source_status=open"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := AssessActiveMR(c.reader, c.in())
			if !got.Pending {
				t.Fatalf("hold released: %+v", got)
			}
			if c.reason != "" && !strings.Contains(got.Reason, c.reason) {
				t.Fatalf("reason %q, want it to contain %q", got.Reason, c.reason)
			}
		})
	}
}

// The reader's own FindPendingMRsForIssue (as *beads.Beads has) is used when
// no lister is passed.
type listingReader struct {
	fakeActiveMRReader
	fakeSourceMRs
}

func TestActiveMRUsesReaderAsSourceMRLister(t *testing.T) {
	reader := listingReader{
		fakeActiveMRReader{issues: map[string]*beads.Issue{movedOnSource: {ID: movedOnSource, Status: "open"}}},
		fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {rustLiveMR()}}},
	}
	if got := AssessActiveMR(reader, thunderInput()); got.Pending || got.ReassignedTo != "kasb-wisp-hqj5na" {
		t.Fatalf("%+v", got)
	}
}

// Review: if the source's live-MR listing returns active_mr itself as live,
// the not-found was wrong; the hold stays.
func TestActiveMRListedLiveKeepsTheHold(t *testing.T) {
	reader := fakeActiveMRReader{issues: map[string]*beads.Issue{movedOnSource: {ID: movedOnSource, Status: "open"}}}
	self := &beads.Issue{ID: "kasb-wisp-bs8c54", Status: "open", Description: "branch: polecat/thunder/kasb-6d2qm.1+abc123\nsource_issue: kasb-6d2qm.1\nworker: thunder\n"}
	in := thunderInput()
	in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {self, rustLiveMR()}}}
	got := AssessActiveMR(reader, in)
	if !got.Pending || got.ReassignedTo != "" || got.MissingReleased {
		t.Fatalf("hold released although active_mr is listed live: %+v", got)
	}
	if !strings.Contains(got.Reason, "listed live") {
		t.Fatalf("reason %q", got.Reason)
	}
	// The rust path is guarded the same way.
	r := rustInput()
	r.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{movedOnSource: {rustLiveMR()}}}
	if got := AssessActiveMR(reader, r); !got.Pending {
		t.Fatalf("rust released although its active_mr is listed live: %+v", got)
	}
}

func TestActiveMRClosedSupersededReleasesCleanPolecat(t *testing.T) {
	closedMR := &beads.Issue{
		ID:          "kasb-wisp-xy6d9e",
		Status:      "closed",
		Description: "branch: polecat/railroad/kasb-7b7es.2.2+abc\nsource_issue: kasb-7b7es.2.2\nworker: railroad\n",
	}
	openUnassigned := &beads.Issue{ID: "kasb-7b7es.2.2", Status: "open"}
	reader := listingReader{
		fakeActiveMRReader{issues: map[string]*beads.Issue{
			closedMR.ID:       closedMR,
			openUnassigned.ID: openUnassigned,
		}},
		fakeSourceMRs{},
	}

	// Closed MR + unassigned open source + clean pushed git -> releases immediately (no 1h delay).
	in := ActiveMRInput{
		ActiveMR:        closedMR.ID,
		SourceIssueHint: openUnassigned.ID,
		RequireGitSafe:  true,
		GitSafe:         true,
		CompletionTime:  movedOnNow.Add(-5 * time.Minute).Format(time.RFC3339),
		Now:             movedOnNow,
		Polecat:         "railroad",
		Assignee:        "kasb_core/polecats/railroad",
		Branch:          "polecat/railroad/kasb-7b7es.2.2+abc",
	}
	if got := AssessActiveMR(reader, in); got.Pending || !got.MissingReleased {
		t.Fatalf("closed superseded MR with clean git and unassigned source must release: %+v", got)
	}

	// Dirty/unpushed worktree must stay blocked.
	dirty := in
	dirty.GitSafe = false
	if got := AssessActiveMR(reader, dirty); !got.Pending {
		t.Fatalf("closed MR with unsafe git must stay pending: %+v", got)
	}

	// Source still assigned to this polecat must stay blocked.
	assignedReader := listingReader{
		fakeActiveMRReader{issues: map[string]*beads.Issue{
			closedMR.ID: closedMR,
			openUnassigned.ID: {
				ID:       openUnassigned.ID,
				Status:   "in_progress",
				Assignee: "kasb_core/polecats/railroad",
			},
		}},
		fakeSourceMRs{},
	}
	if got := AssessActiveMR(assignedReader, in); !got.Pending {
		t.Fatalf("closed MR while source still assigned to this polecat must stay pending: %+v", got)
	}

	// activeMRRemovalBlockerForPolecat passes identity + gitSafe through.
	fields := &beads.AgentFields{
		ActiveMR:        closedMR.ID,
		LastSourceIssue: openUnassigned.ID,
		CompletionTime:  in.CompletionTime,
		Branch:          in.Branch,
	}
	if blocker := activeMRRemovalBlockerForPolecat(reader, nil, fields, 0, "railroad", "kasb_core/polecats/railroad", in.Branch, true); blocker != "" {
		t.Fatalf("expected removal blocker cleared for clean closed MR, got %q", blocker)
	}
	if blocker := activeMRRemovalBlockerForPolecat(reader, nil, fields, 0, "railroad", "kasb_core/polecats/railroad", in.Branch, false); blocker == "" {
		t.Fatalf("expected removal blocker kept when git is unsafe")
	}
}
