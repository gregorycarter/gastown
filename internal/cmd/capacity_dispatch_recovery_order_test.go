package cmd

import (
	"slices"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/scheduler/capacity"
)

// TestDaemonRecoveryWalkOrdering locks the hq-do0x4b intent: under daemon
// dispatch, a normal pass must dispatch to free slots BEFORE the per-rig
// recovery walk runs (so a slow walk can never starve dispatch), while a
// recovery-only pass must run the walk FIRST (its only job is to produce
// recovery contexts for the filtered plan). It drives the real ordering in
// dispatchScheduledWorkFiltered via the two seams, so the body never reaches
// bd/git/tmux.
func TestDaemonRecoveryWalkOrdering(t *testing.T) {
	origWalk := runDaemonRecoveryWalkFn
	origPlan := dispatchQueuedPlanFn
	t.Cleanup(func() {
		runDaemonRecoveryWalkFn = origWalk
		dispatchQueuedPlanFn = origPlan
	})

	var trace []string
	// kasb-fxi7k: the per-pass read caches are on for the dispatch and off
	// for the recovery walk, which must read live state.
	runDaemonRecoveryWalkFn = func(string) {
		if polecat.PassActive() || beads.ReadMemoActive() {
			t.Errorf("recovery walk ran with pass caches on")
		}
		trace = append(trace, "walk")
	}
	dispatchQueuedPlanFn = func(string, string, int, func(capacity.PendingBead) bool) (int, error) {
		if !polecat.PassActive() || !beads.ReadMemoActive() {
			t.Errorf("dispatch ran without pass caches")
		}
		trace = append(trace, "dispatch")
		return 0, nil
	}

	cases := []struct {
		name   string
		daemon bool
		keep   func(capacity.PendingBead) bool
		want   []string
	}{
		{name: "normal daemon pass dispatches before the walk", daemon: true, keep: nil, want: []string{"dispatch", "walk"}},
		{name: "recovery-only pass runs the walk first", daemon: true, keep: recoveryOnlyFilter, want: []string{"walk", "dispatch"}},
		{name: "manual (non-daemon) run never walks", daemon: false, keep: nil, want: []string{"dispatch"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			trace = nil
			if tc.daemon {
				t.Setenv("GT_DAEMON", "1")
			} else {
				t.Setenv("GT_DAEMON", "0")
			}
			// A fresh town per case gets an uncontended dispatch flock.
			if _, err := dispatchScheduledWorkFiltered(t.TempDir(), "test", 1, false, tc.keep); err != nil {
				t.Fatalf("dispatchScheduledWorkFiltered: %v", err)
			}
			if !slices.Equal(trace, tc.want) {
				t.Fatalf("ordering = %v, want %v", trace, tc.want)
			}
		})
	}
}
