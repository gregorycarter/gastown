package cmd

import (
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/polecat"
)

// hq-fegsgr: a polecat that submitted with `gt mq submit --no-cleanup` and never
// ran gt done keeps agent_state=working after its MR lands and its source
// closes. With a live idle session it was counted as a working slot.
func TestStaleWorkingAgentStateDoesNotHoldCapacity(t *testing.T) {
	running := polecatSessionSet{polecatSessionKey("kasb_core", "enclave"): "kasb-enclave"}
	tests := []struct {
		name        string
		fields      *beads.AgentFields
		activeWork  *beads.Issue
		wantWorking int
		wantUsed    int
		wantState   polecat.State
	}{
		{
			name:        "stale working: hook closed, no open work",
			fields:      &beads.AgentFields{AgentState: string(beads.AgentStateWorking), HookBead: "kasb-9oupz.106.2"},
			activeWork:  nil,
			wantWorking: 0, wantUsed: 0, wantState: polecat.StateDone,
		},
		{
			name:        "stale working: assigned issue already closed",
			fields:      &beads.AgentFields{AgentState: string(beads.AgentStateWorking)},
			activeWork:  &beads.Issue{ID: "kasb-ckxi6", Status: string(beads.StatusClosed), Assignee: "kasb_core/polecats/enclave"},
			wantWorking: 0, wantUsed: 0, wantState: polecat.StateDone,
		},
		{
			name:        "really working: hooked work is open",
			fields:      &beads.AgentFields{AgentState: string(beads.AgentStateWorking), HookBead: "kasb-live"},
			activeWork:  &beads.Issue{ID: "kasb-live", Status: string(beads.IssueStatusHooked), Assignee: "kasb_core/polecats/enclave"},
			wantWorking: 1, wantUsed: 1, wantState: polecat.StateWorking,
		},
		{
			name:        "spawning still counts before the hook is visible",
			fields:      &beads.AgentFields{AgentState: string(beads.AgentStateSpawning)},
			activeWork:  nil,
			wantWorking: 1, wantUsed: 1, wantState: polecat.StateWorking,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			item := buildPolecatInventoryItem("kasb_core", "enclave", tt.fields, tt.activeWork, running)
			if item.State != tt.wantState {
				t.Fatalf("state = %s, want %s (disposition %+v)", item.State, tt.wantState, item.Disposition)
			}
			snapshot := polecatCapacitySnapshot{}
			applyAgentFieldsToCapacitySnapshot(&snapshot, "kasb_core", "enclave", tt.fields, tt.activeWork, running)
			if snapshot.Working != tt.wantWorking || snapshot.capacityUsed != tt.wantUsed {
				t.Fatalf("snapshot = %+v, want working=%d used=%d", snapshot, tt.wantWorking, tt.wantUsed)
			}
			if tt.wantState == polecat.StateDone {
				if !item.Disposition.NeedsRecovery || item.Disposition.Reusable {
					t.Fatalf("stale working must need recovery (cleanup never reported), got %+v", item.Disposition)
				}
				if !strings.Contains(strings.Join(item.Disposition.Blockers, ";"), "stale") {
					t.Fatalf("blockers %v should name the stale agent_state", item.Disposition.Blockers)
				}
				if item.Issue != "" {
					t.Fatalf("issue = %q, want none", item.Issue)
				}
			}
		})
	}
}
