package cmd

import (
	"errors"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/scheduler/capacity"
)

// hq-gc6ys4: kasb-hkna4 had a pending MR (ght8p) but no awaiting-merge label.
// The autofeed must refuse it from the queue alone.
func TestSelectAutoFeedCandidates_RejectsSourceOfPendingMR(t *testing.T) {
	candidates := []autoFeedCandidate{
		autoFeedTestCandidate("kasb-hkna4", 0, "2026-01-01T00:00:00Z"),
		autoFeedTestCandidate("kasb-free", 2, "2026-01-01T00:00:00Z"),
	}
	policy := defaultAutoFeedPolicy()
	policy.PendingMRs = map[string]string{"kasb-hkna4": "kasb-wisp-ght8p"}

	selected, rejected := selectAutoFeedCandidates(candidates, policy, nil, 10)
	if len(selected) != 1 || selected[0].ID != "kasb-free" {
		t.Fatalf("selected %v, want [kasb-free]", autoFeedIDs(selected))
	}
	if got := rejectionReason(rejected, "kasb-hkna4"); got != "open-mr=kasb-wisp-ght8p" {
		t.Fatalf("rejection = %q, want open-mr=kasb-wisp-ght8p", got)
	}
}

func TestApplyPendingMRGuard(t *testing.T) {
	pending := map[string]string{"kasb-hkna4": "kasb-wisp-ght8p"}

	fresh := scheduledContextAssessment{ready: true, fields: &capacity.SlingContextFields{WorkBeadID: "kasb-hkna4"}}
	applyPendingMRGuard(&fresh, pending)
	if fresh.ready || fresh.pendingMR != "kasb-wisp-ght8p" {
		t.Fatalf("fresh row: ready=%v pendingMR=%q; want not ready, held by the MR", fresh.ready, fresh.pendingMR)
	}
	if got := fresh.pauseReason(); got != "open MR kasb-wisp-ght8p" {
		t.Fatalf("pauseReason = %q", got)
	}

	other := scheduledContextAssessment{ready: true, fields: &capacity.SlingContextFields{WorkBeadID: "kasb-free"}}
	applyPendingMRGuard(&other, pending)
	if !other.ready || other.pendingMR != "" {
		t.Fatalf("unrelated row changed: ready=%v pendingMR=%q", other.ready, other.pendingMR)
	}
}

func TestApplyPendingMRGuard_RecoveryContextUnchanged(t *testing.T) {
	row := scheduledContextAssessment{ready: true, fields: &capacity.SlingContextFields{WorkBeadID: "kasb-hkna4", ResumeMR: "kasb-wisp-ght8p"}}
	applyPendingMRGuard(&row, map[string]string{"kasb-hkna4": "kasb-wisp-ght8p"})
	if !row.ready || row.pendingMR != "" {
		t.Fatalf("recovery row must stay ready: ready=%v pendingMR=%q", row.ready, row.pendingMR)
	}
}

func TestPendingMRCloseSkipReason(t *testing.T) {
	sources := map[string]string{"kasb-hkna4": "kasb-wisp-ght8p"}
	if got := pendingMRCloseSkipReason("kasb-hkna4", sources, nil); !strings.Contains(got, "pending MR kasb-wisp-ght8p") {
		t.Fatalf("source with pending MR must not close: %q", got)
	}
	if got := pendingMRCloseSkipReason("kasb-free", sources, nil); got != "" {
		t.Fatalf("bead with no pending MR may close: %q", got)
	}
	if got := pendingMRCloseSkipReason("kasb-free", nil, errors.New("dolt down")); !strings.Contains(got, "could not read the merge queue") {
		t.Fatalf("unreadable queue must not close: %q", got)
	}
}
