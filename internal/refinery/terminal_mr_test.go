package refinery

import (
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

func TestValidateTerminalMRCloseSnapshotRejectsDrift(t *testing.T) {
	expected := &MergeRequest{
		ID:           "gt-mr-proof",
		Branch:       "polecat/test/proof",
		IssueID:      "gt-proof",
		TargetBranch: "main",
		CommitSHA:    "abc123",
	}
	fields := &beads.MRFields{
		Branch:      "polecat/test/proof",
		SourceIssue: "gt-proof",
		Target:      "main",
		CommitSHA:   "def456",
	}

	err := validateTerminalMRCloseSnapshot(expected.ID, fields, expected)
	if err == nil || !strings.Contains(err.Error(), "changed after merge proof") {
		t.Fatalf("validateTerminalMRCloseSnapshot error = %v, want drift failure", err)
	}
}

func TestValidateTerminalMRCloseSnapshotAllowsMatchingSnapshot(t *testing.T) {
	expected := &MergeRequest{
		ID:           "gt-mr-proof",
		Branch:       "polecat/test/proof",
		IssueID:      "gt-proof",
		TargetBranch: "main",
		CommitSHA:    "abc123",
	}
	fields := &beads.MRFields{
		Branch:      "polecat/test/proof",
		SourceIssue: "gt-proof",
		Target:      "main",
		CommitSHA:   "abc123",
	}

	if err := validateTerminalMRCloseSnapshot(expected.ID, fields, expected); err != nil {
		t.Fatalf("validateTerminalMRCloseSnapshot: %v", err)
	}
}

// hq-nd0bpp: an MR proved on an adopted lander head closes only while its bead
// still records no head; recorded-head MRs keep the drift check as before.
func TestValidateTerminalMRCloseSnapshotAdoptedHead(t *testing.T) {
	head := strings.Repeat("a", 40)
	expected := &MergeRequest{ID: "gt-mr-proof", Branch: "operator/x", IssueID: "gt-proof", TargetBranch: "main", AdoptedHead: head}
	fields := &beads.MRFields{Branch: "operator/x", SourceIssue: "gt-proof", Target: "main"}
	if err := validateTerminalMRCloseSnapshot(expected.ID, fields, expected); err != nil {
		t.Fatalf("still no head: %v", err)
	}
	for _, late := range []string{head, strings.Repeat("f", 40)} {
		fields.CommitSHA = late
		err := validateTerminalMRCloseSnapshot(expected.ID, fields, expected)
		if err == nil || !strings.Contains(err.Error(), "MR recorded a head after the proof") {
			t.Fatalf("late head %s: err=%v", late, err)
		}
	}
	// Without an adopted head an empty expected commit_sha stays unchecked (unchanged).
	expected.AdoptedHead = ""
	if err := validateTerminalMRCloseSnapshot(expected.ID, fields, expected); err != nil {
		t.Fatalf("no adopted head: %v", err)
	}
	// An adopted head on an MR that records one is inconsistent and refused.
	expected.AdoptedHead, expected.CommitSHA = head, strings.Repeat("d", 40)
	fields.CommitSHA = expected.CommitSHA
	if err := validateTerminalMRCloseSnapshot(expected.ID, fields, expected); err == nil {
		t.Fatal("adopted head with a recorded head must be refused")
	}
}
