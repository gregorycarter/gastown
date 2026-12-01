package cmd

import (
	"slices"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// A resubmit clears only its recovery hold. It reopens the MR unless the MR is
// staging-held: the batcher stages only blocked + staging-hold MRs, so an open
// one was invisible (kasb-wisp-rz54vf, 26 h, 30 Nov-1 Dec 2026).
func TestKasbResubmitUpdateArgsKeepsStagingHeldMRBlocked(t *testing.T) {
	cases := []struct {
		name        string
		labels      []string
		kind        string
		wantStatus  string
		wantRemove  string
		wantRepair  bool
		wantReopens bool
	}{
		{"rebase", []string{"gt:merge-request", "needs-rebase"}, "same-mr-rebase", "open", "needs-rebase", false, true},
		{"repair", []string{"gt:merge-request", "needs-repair"}, "same-mr-repair", "open", "needs-repair", true, true},
		{"rebase under staging-hold", []string{"gt:merge-request", "needs-rebase", "staging-hold"}, "same-mr-rebase", "blocked", "needs-rebase", false, false},
		{"repair under staging-hold", []string{"gt:merge-request", "needs-repair", "staging-hold"}, "same-mr-repair", "blocked", "needs-repair", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mr := &beads.Issue{ID: "kasb-wisp-abc123", Status: "blocked", Labels: tc.labels}
			args, want := kasbResubmitUpdateArgs(mr, mr.ID, tc.kind)
			if want != tc.wantStatus {
				t.Fatalf("status after resubmit = %q, want %q", want, tc.wantStatus)
			}
			if args[0] != "update" || args[1] != mr.ID || !slices.Contains(args, "--if-status=blocked") {
				t.Fatalf("args = %v: want a guarded update of %s", args, mr.ID)
			}
			if got := slices.Contains(args, "--status=open"); got != tc.wantReopens {
				t.Fatalf("--status=open present=%v, want %v (args %v)", got, tc.wantReopens, args)
			}
			if !slices.Contains(args, "--remove-label="+tc.wantRemove) {
				t.Fatalf("args %v must clear %s", args, tc.wantRemove)
			}
			for _, a := range args {
				if a == "--remove-label=staging-hold" {
					t.Fatalf("a resubmit must never clear staging-hold: %v", args)
				}
			}
			if got := slices.Contains(args, "--unset-metadata=correction_reason"); got != tc.wantRepair {
				t.Fatalf("correction_reason unset=%v, want %v", got, tc.wantRepair)
			}
			if !slices.Contains(args, "--unset-metadata=delivery_recovery") || !slices.Contains(args, "--body-file=-") {
				t.Fatalf("args %v must unset delivery_recovery and take the new description", args)
			}
		})
	}
}

// The resubmit's confirmation accepts the lander releasing the staging-hold in
// between (open, label gone), but never open + staging-hold.
func TestKasbResubmitStatusConfirmed(t *testing.T) {
	cases := []struct {
		status string
		labels []string
		want   string
		ok     bool
	}{
		{"open", nil, "open", true},
		{"blocked", []string{"needs-rebase"}, "open", false},
		{"blocked", []string{"staging-hold"}, "blocked", true},
		{"open", nil, "blocked", true},                       // released in between
		{"open", []string{"staging-hold"}, "blocked", false}, // the rz54vf state
		{"closed", nil, "blocked", false},
	}
	for _, tc := range cases {
		mr := &beads.Issue{ID: "kasb-wisp-abc123", Status: tc.status, Labels: tc.labels}
		if got := kasbResubmitStatusConfirmed(mr, tc.want); got != tc.ok {
			t.Errorf("status=%s labels=%v want=%s: confirmed=%v, want %v", tc.status, tc.labels, tc.want, got, tc.ok)
		}
	}
	if kasbResubmitStatusConfirmed(nil, "open") {
		t.Error("a missing MR is never confirmed")
	}
}
