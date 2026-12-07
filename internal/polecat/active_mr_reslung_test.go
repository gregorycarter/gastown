package polecat

import (
	"errors"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// hq-0fjoiu: raider's MR 2z8dhr closed and thunder's m8lmlw purged while their
// sources were re-slung to other polecats (7 Dec). With no live MR of the new
// owner yet, the hold must still release.

const reslungSource = "kasb-28nq5"

func reslungInput(mr string) ActiveMRInput {
	return ActiveMRInput{
		ActiveMR:        mr,
		SourceIssueHint: reslungSource,
		RequireGitSafe:  true,
		GitSafe:         true,
		Polecat:         "thunder",
		Assignee:        "kasb_core/polecats/thunder",
		Branch:          "polecat/thunder/kasb-28nq5+abc",
		SourceMRs:       fakeSourceMRs{},
	}
}

func TestActiveMRReleasedWhenSourceReslung(t *testing.T) {
	for _, mrStatus := range []string{"missing", "closed"} {
		t.Run(mrStatus, func(t *testing.T) {
			reader := fakeActiveMRReader{issues: map[string]*beads.Issue{
				reslungSource: {ID: reslungSource, Status: "hooked", Assignee: "kasb_core/polecats/institute"},
			}}
			if mrStatus == "closed" {
				reader.issues["kasb-wisp-m8lmlw"] = &beads.Issue{ID: "kasb-wisp-m8lmlw", Status: "closed"}
			}
			got := AssessActiveMR(reader, reslungInput("kasb-wisp-m8lmlw"))
			if got.Pending || got.ReslungTo != "kasb_core/polecats/institute" {
				t.Fatalf("re-slung source still holds: %+v", got)
			}
		})
	}
}

func TestActiveMRReslungKeepsHoldWhenUnsafe(t *testing.T) {
	base := map[string]*beads.Issue{
		reslungSource: {ID: reslungSource, Status: "in_progress", Assignee: "kasb_core/polecats/institute"},
	}
	cases := []struct {
		name   string
		reader fakeActiveMRReader
		in     func() ActiveMRInput
	}{
		{"git unsafe", fakeActiveMRReader{issues: base}, func() ActiveMRInput {
			in := reslungInput("kasb-wisp-gone")
			in.GitSafe = false
			return in
		}},
		{"assigned to this polecat", fakeActiveMRReader{issues: map[string]*beads.Issue{
			reslungSource: {ID: reslungSource, Status: "in_progress", Assignee: "kasb_core/polecats/thunder"},
		}}, func() ActiveMRInput { return reslungInput("kasb-wisp-gone") }},
		{"hooked to this polecat", fakeActiveMRReader{issues: base}, func() ActiveMRInput {
			in := reslungInput("kasb-wisp-gone")
			in.HookBead = reslungSource
			return in
		}},
		{"held by a human, not a polecat", fakeActiveMRReader{issues: map[string]*beads.Issue{
			reslungSource: {ID: reslungSource, Status: "in_progress", Assignee: "greg"},
		}}, func() ActiveMRInput { return reslungInput("kasb-wisp-gone") }},
		{"source lookup error", fakeActiveMRReader{issues: map[string]*beads.Issue{}, errs: map[string]error{reslungSource: errors.New("dial tcp: refused")}},
			func() ActiveMRInput { return reslungInput("kasb-wisp-gone") }},
		{"this polecat still has a live MR for it", fakeActiveMRReader{issues: base}, func() ActiveMRInput {
			in := reslungInput("kasb-wisp-gone")
			in.SourceMRs = fakeSourceMRs{mrs: map[string][]*beads.Issue{reslungSource: {{
				ID: "kasb-wisp-mine", Status: "blocked",
				Description: "branch: polecat/thunder/kasb-28nq5+def\nsource_issue: kasb-28nq5\nworker: thunder\n",
			}}}}
			return in
		}},
		{"no identity", fakeActiveMRReader{issues: base}, func() ActiveMRInput {
			in := reslungInput("kasb-wisp-gone")
			in.Polecat, in.Assignee, in.Branch = "", "", ""
			return in
		}},
		{"MR lookup error is not missing", fakeActiveMRReader{issues: base, errs: map[string]error{"kasb-wisp-gone": errors.New("timeout")}},
			func() ActiveMRInput { return reslungInput("kasb-wisp-gone") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := AssessActiveMR(tc.reader, tc.in())
			if !got.Pending || got.ReslungTo != "" {
				t.Fatalf("hold released: %+v", got)
			}
		})
	}
}

func TestActiveMROpenMRNeverReleasedByReslung(t *testing.T) {
	reader := fakeActiveMRReader{issues: map[string]*beads.Issue{
		"kasb-wisp-open": {ID: "kasb-wisp-open", Status: "open"},
		reslungSource:    {ID: reslungSource, Status: "in_progress", Assignee: "kasb_core/polecats/institute"},
	}}
	if got := AssessActiveMR(reader, reslungInput("kasb-wisp-open")); !got.Pending {
		t.Fatalf("open MR released: %+v", got)
	}
}
