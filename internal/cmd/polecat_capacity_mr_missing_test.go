package cmd

import (
	"errors"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// hq-plvxni: the scheduler counted thunder, then rust, against capacity while
// their active_mr had been closed and purged. A confirmed-missing active_mr
// (successful lookup) no longer blocks the slot; an unread one does.

func rustIdleFields(mr string) *beads.AgentFields {
	return &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean", ActiveMR: mr}
}

func TestCapacityConfirmedMissingActiveMRIsReusable(t *testing.T) {
	live := polecatSessionSet{polecatSessionKey("kasb_core", "rust"): "kasb-rust"}
	lookup := activeMRLookup{Found: map[string]*beads.Issue{"kasb-wisp-open": {ID: "kasb-wisp-open", Status: "open"}},
		Missing: map[string]bool{"kasb-wisp-hqj5na": true}}
	missing := confirmedMissingMRs([]string{"kasb-wisp-hqj5na", "kasb-wisp-open"}, lookup)

	snapshot := polecatCapacitySnapshot{}
	mr := applyAgentFieldsToCapacitySnapshotWithMR(&snapshot, "kasb_core", "rust", rustIdleFields("kasb-wisp-hqj5na"), nil, live, missing)
	if mr != "kasb-wisp-hqj5na" {
		t.Fatalf("active_mr %q", mr)
	}
	if snapshot.RecoveryBlocked != 0 || snapshot.PendingMR != 0 || snapshot.ReusableIdle != 1 || snapshot.capacityUsed != 0 {
		t.Fatalf("rust shape: %+v", snapshot)
	}
	if !snapshot.idleByRig["kasb_core"]["rust"] {
		t.Fatal("rust's live session still counts in the rig cap")
	}

	// The same polecat with the MR unread (no lookup, or a lookup error) keeps
	// today's classification.
	before := polecatCapacitySnapshot{}
	applyAgentFieldsToCapacitySnapshotWithMR(&before, "kasb_core", "rust", rustIdleFields("kasb-wisp-hqj5na"), nil, live, nil)
	if before.ReusableIdle != 0 || before.PendingMR+before.RecoveryBlocked != 1 {
		t.Fatalf("unread MR changed classification: %+v", before)
	}

	// Another blocker still applies: push_failed stays recovery.
	other := rustIdleFields("kasb-wisp-hqj5na")
	other.PushFailed = true
	blocked := polecatCapacitySnapshot{}
	applyAgentFieldsToCapacitySnapshotWithMR(&blocked, "kasb_core", "rust", other, nil, live, missing)
	if blocked.ReusableIdle != 0 || blocked.RecoveryBlocked != 1 {
		t.Fatalf("a missing MR hid another blocker: %+v", blocked)
	}
}

func TestConfirmedMissingMRsGuards(t *testing.T) {
	// A lookup error leaves every ID unread: nothing is confirmed missing.
	orig := queryActiveMRsFn
	t.Cleanup(func() { queryActiveMRsFn = orig })
	queryActiveMRsFn = func(*beads.Beads, string) ([]byte, error) {
		return nil, errors.New("dial tcp 127.0.0.1:3307: connection refused")
	}
	errored := lookupActiveMRs(nil, []string{"kasb-wisp-a"}, func(string) bool { return true })
	if got := confirmedMissingMRs([]string{"kasb-wisp-a"}, errored); len(got) != 0 {
		t.Fatalf("lookup error confirmed %v", got)
	}
	// Every active_mr of the rig missing, two or more: a lookup problem.
	all := activeMRLookup{Missing: map[string]bool{"kasb-wisp-a": true, "kasb-wisp-b": true}}
	if got := confirmedMissingMRs([]string{"kasb-wisp-a", "kasb-wisp-b"}, all); len(got) != 0 {
		t.Fatalf("all-missing pass confirmed %v", got)
	}
	snapshot := polecatCapacitySnapshot{}
	applyAgentFieldsToCapacitySnapshotWithMR(&snapshot, "kasb_core", "rust", rustIdleFields("kasb-wisp-a"), nil, nil,
		confirmedMissingMRs([]string{"kasb-wisp-a", "kasb-wisp-b"}, all))
	if snapshot.ReusableIdle != 0 {
		t.Fatalf("all-missing pass freed a slot: %+v", snapshot)
	}
	// A single missing MR, or one of several with others found or unread, counts.
	if got := confirmedMissingMRs([]string{"kasb-wisp-a"}, activeMRLookup{Missing: map[string]bool{"kasb-wisp-a": true}}); !got["kasb-wisp-a"] {
		t.Fatalf("single missing not confirmed: %v", got)
	}
	mixed := activeMRLookup{Missing: map[string]bool{"kasb-wisp-a": true, "kasb-wisp-b": true}}
	if got := confirmedMissingMRs([]string{"kasb-wisp-a", "kasb-wisp-b", "kasb-wisp-unread"}, mixed); !got["kasb-wisp-a"] || !got["kasb-wisp-b"] {
		t.Fatalf("mixed pass: %v", got)
	}
}
