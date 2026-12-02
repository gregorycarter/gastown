package cmd

import (
	"errors"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// 2 Dec 2026: kasb_core's rig cap refused at 7/7 while the town snapshot showed
// one slot free. rust was done with an open MR (idle-pr-open, not counted by
// the town) but its tmux session was still alive, and the rig cap counted every
// live session. The rig cap now skips the sessions of polecats the snapshot
// classified as not using a slot.

func TestCapacitySnapshotMarksOnlyNonCountingPolecatsIdle(t *testing.T) {
	cases := []struct {
		name       string
		fields     *beads.AgentFields
		activeWork *beads.Issue
		idle       bool
	}{
		{"pending mr (rust)", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean", ActiveMR: "kasb-wisp-j3rucn"}, nil, true},
		{"clean idle", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"}, nil, true},
		{"push failed recovery", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean", ActiveMR: "kasb-wisp-x", PushFailed: true}, nil, false},
		{"active work", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"},
			&beads.Issue{ID: "kasb-work", Status: string(beads.StatusOpen), Assignee: "kasb_core/polecats/rust"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := polecatCapacitySnapshot{}
			applyAgentFieldsToCapacitySnapshot(&snapshot, "kasb_core", "rust", tc.fields, tc.activeWork, nil)
			if got := snapshot.idleByRig["kasb_core"]["rust"]; got != tc.idle {
				t.Fatalf("idle = %v, want %v (snapshot %+v)", got, tc.idle, snapshot)
			}
		})
	}
}

func TestRigAdmissionSlotsSkipOnlySnapshotIdleSessions(t *testing.T) {
	town := mqResumeCapacityTown(t, 12, "hisn-a\nhisn-b\nhisn-c\nhisn-d\nhisn-witness\nbt-one\n")
	if used, err := occupiedRigAdmissionSlots(town, "hisn", nil); err != nil || used != 4 {
		t.Fatalf("no snapshot: used = %d, %v; want every live session (4)", used, err)
	}
	// b is idle in the snapshot; "zz" (no session) changes nothing.
	used, err := occupiedRigAdmissionSlots(town, "hisn", map[string]bool{"b": true, "zz": true})
	if err != nil || used != 3 {
		t.Fatalf("used = %d, %v; want 3 (b's lingering session skipped)", used, err)
	}
}

func TestRigCapCountsEveryUnclassifiedSession(t *testing.T) {
	town := mqResumeCapacityTown(t, 12, "hisn-a\nhisn-b\nhisn-c\nhisn-d\n")
	// Without a classification all four sessions fill the cap of four.
	if h, _, err := acquirePolecatAdmission(town, "hisn", "hisn-test", "test"); err == nil {
		h.Release()
		t.Fatal("full rig admitted")
	} else {
		var denied *polecatCapacityAdmissionError
		if !errors.As(err, &denied) || !strings.Contains(err.Error(), "(4/4)") {
			t.Fatalf("unexpected refusal: %v", err)
		}
	}
	// The same live sessions, with d classified idle: one slot is free.
	if used, err := occupiedRigAdmissionSlots(town, "hisn", map[string]bool{"d": true}); err != nil || used != 3 {
		t.Fatalf("used = %d, %v; want 3", used, err)
	}
}
