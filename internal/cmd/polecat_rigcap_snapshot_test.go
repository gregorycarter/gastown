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
// saw running and classified as not using a slot.

func TestCapacitySnapshotMarksOnlyNonCountingPolecatsIdle(t *testing.T) {
	live := polecatSessionSet{polecatSessionKey("kasb_core", "rust"): "kasb-rust"}
	none := polecatSessionSet{}
	hooked := &beads.Issue{ID: "kasb-work", Status: string(beads.StatusHooked), Assignee: "kasb_core/polecats/rust"}
	cases := []struct {
		name       string
		fields     *beads.AgentFields
		activeWork *beads.Issue
		sessions   polecatSessionSet
		idle       bool
	}{
		{"pending mr, live session (rust)", &beads.AgentFields{AgentState: string(beads.AgentStateDone), CleanupStatus: "clean", ActiveMR: "kasb-wisp-j3rucn"}, nil, live, true},
		{"clean idle, live session", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"}, nil, live, true},
		{"push failed recovery, live session", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean", ActiveMR: "kasb-wisp-x", PushFailed: true}, nil, live, false},
		{"working, live session", &beads.AgentFields{AgentState: string(beads.AgentStateWorking), CleanupStatus: "clean"}, hooked, live, false},
		// No session yet: a spawn or reuse may start one after the snapshot's
		// tmux listing; the rig cap's own listing must still count it.
		{"spawning, no session", &beads.AgentFields{AgentState: string(beads.AgentStateSpawning), CleanupStatus: "clean"}, hooked, none, false},
		{"pending mr, no session", &beads.AgentFields{AgentState: string(beads.AgentStateDone), CleanupStatus: "clean", ActiveMR: "kasb-wisp-j3rucn"}, nil, none, false},
		{"clean idle, session unknown", &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"}, nil, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := polecatCapacitySnapshot{}
			applyAgentFieldsToCapacitySnapshot(&snapshot, "kasb_core", "rust", tc.fields, tc.activeWork, tc.sessions)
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
