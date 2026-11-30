package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/scheduler/capacity"
)

func setupPolecatCapacityTestTown(t *testing.T, maxPolecats int) string {
	t.Helper()
	townRoot := t.TempDir()
	configureScheduler(t, townRoot, maxPolecats, 1)
	if err := config.SaveRigsConfig(filepath.Join(townRoot, "mayor", "rigs.json"), &config.RigsConfig{Version: config.CurrentRigsVersion}); err != nil {
		t.Fatalf("SaveRigsConfig: %v", err)
	}
	return townRoot
}

func setupPolecatCapacityRig(t *testing.T, maxPolecats int) string {
	t.Helper()
	townRoot := t.TempDir()
	// Cwd-based authority resolves /var to /private/var on macOS.
	canonical, err := filepath.EvalSymlinks(townRoot)
	if err != nil {
		t.Fatal(err)
	}
	townRoot = canonical
	configureScheduler(t, townRoot, maxPolecats, 1)
	if err := os.MkdirAll(filepath.Join(townRoot, "gastown", "polecats"), 0755); err != nil {
		t.Fatalf("mkdir rig: %v", err)
	}
	if err := config.SaveRigsConfig(filepath.Join(townRoot, "mayor", "rigs.json"), &config.RigsConfig{
		Version: config.CurrentRigsVersion,
		Rigs: map[string]config.RigEntry{
			"gastown": {GitURL: "https://example.invalid/gastown.git"},
		},
	}); err != nil {
		t.Fatalf("SaveRigsConfig: %v", err)
	}
	oldWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(townRoot); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(oldWD) })
	return townRoot
}

func TestCapacitySnapshotCleansStaleReservations(t *testing.T) {
	townRoot := setupPolecatCapacityTestTown(t, 1)
	dir := polecatAdmissionDir(townRoot)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir reservations: %v", err)
	}
	stale := polecatAdmissionReservation{
		ID:        "stale",
		PID:       99999999,
		Rig:       "gastown",
		Bead:      "gt-stale",
		Operation: "test",
		CreatedAt: time.Now().Add(-2 * polecatAdmissionReservationTTL),
	}
	data, err := json.Marshal(stale)
	if err != nil {
		t.Fatalf("marshal stale reservation: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "stale.json"), data, 0644); err != nil {
		t.Fatalf("write stale reservation: %v", err)
	}

	snapshot, err := polecatCapacitySnapshotForTown(townRoot)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if snapshot.Reservations != 0 || snapshot.Free != 1 {
		t.Fatalf("snapshot after stale cleanup = %+v, want reservations=0 free=1", snapshot)
	}
	if _, err := os.Stat(filepath.Join(dir, "stale.json")); !os.IsNotExist(err) {
		t.Fatalf("stale reservation still exists: %v", err)
	}
}

func TestCapacitySnapshotRemovesStructurallyInvalidReservations(t *testing.T) {
	townRoot := setupPolecatCapacityTestTown(t, 1)
	dir := polecatAdmissionDir(townRoot)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir reservations: %v", err)
	}
	path := filepath.Join(dir, "invalid.json")
	if err := os.WriteFile(path, []byte(`{}`), 0644); err != nil {
		t.Fatalf("write invalid reservation: %v", err)
	}

	snapshot, err := polecatCapacitySnapshotForTown(townRoot)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if snapshot.Reservations != 0 || snapshot.Free != 1 {
		t.Fatalf("snapshot after invalid cleanup = %+v, want reservations=0 free=1", snapshot)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("invalid reservation still exists: %v", err)
	}
}

func TestCapacitySnapshotRemovesMismatchedReservationFile(t *testing.T) {
	townRoot := setupPolecatCapacityTestTown(t, 1)
	dir := polecatAdmissionDir(townRoot)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir reservations: %v", err)
	}
	reservation := polecatAdmissionReservation{
		ID:        "other",
		PID:       os.Getpid(),
		Rig:       "gastown",
		Bead:      "gt-mismatch",
		Operation: "test",
		CreatedAt: time.Now(),
	}
	data, err := json.Marshal(reservation)
	if err != nil {
		t.Fatalf("marshal reservation: %v", err)
	}
	path := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write mismatched reservation: %v", err)
	}

	snapshot, err := polecatCapacitySnapshotForTown(townRoot)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if snapshot.Reservations != 0 || snapshot.Free != 1 {
		t.Fatalf("snapshot after mismatch cleanup = %+v, want reservations=0 free=1", snapshot)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("mismatched reservation still exists: %v", err)
	}
}

func TestCapacitySnapshotKeepsOldLiveReservation(t *testing.T) {
	townRoot := setupPolecatCapacityTestTown(t, 1)
	dir := polecatAdmissionDir(townRoot)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir reservations: %v", err)
	}
	reservation := polecatAdmissionReservation{
		ID:        "live",
		PID:       os.Getpid(),
		Rig:       "gastown",
		Bead:      "gt-live",
		Operation: "test",
		CreatedAt: time.Now().Add(-2 * polecatAdmissionReservationTTL),
	}
	data, err := json.Marshal(reservation)
	if err != nil {
		t.Fatalf("marshal reservation: %v", err)
	}
	path := filepath.Join(dir, "live.json")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write live reservation: %v", err)
	}

	snapshot, err := polecatCapacitySnapshotForTown(townRoot)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if snapshot.Reservations != 1 || snapshot.Free != 0 {
		t.Fatalf("snapshot with old live reservation = %+v, want reservations=1 free=0", snapshot)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("live reservation should remain: %v", err)
	}
}

func TestAcquirePolecatAdmissionUsesConfiguredCap(t *testing.T) {
	townRoot := setupPolecatCapacityTestTown(t, 1)

	first, snapshot, err := acquirePolecatAdmission(townRoot, "gastown", "gt-one", "test")
	if err != nil {
		t.Fatalf("first admission: %v", err)
	}
	defer first.Release()
	if snapshot.Max != 1 || snapshot.Reservations != 1 || snapshot.Free != 0 {
		t.Fatalf("snapshot after first admission = %+v, want max=1 reservations=1 free=0", snapshot)
	}

	second, deniedSnapshot, err := acquirePolecatAdmission(townRoot, "gastown", "gt-two", "test")
	if second != nil {
		defer second.Release()
	}
	var admissionErr *polecatCapacityAdmissionError
	if !errors.As(err, &admissionErr) {
		t.Fatalf("second admission error = %v, want polecatCapacityAdmissionError", err)
	}
	if deniedSnapshot.Max != 1 || deniedSnapshot.Reservations != 1 || deniedSnapshot.Free != 0 {
		t.Fatalf("denied snapshot = %+v, want max=1 reservations=1 free=0", deniedSnapshot)
	}
	if !strings.Contains(err.Error(), "scheduler.max_polecats") {
		t.Fatalf("denial error %q should mention scheduler.max_polecats", err.Error())
	}

	first.Release()
	third, snapshot, err := acquirePolecatAdmission(townRoot, "gastown", "gt-three", "test")
	if err != nil {
		t.Fatalf("third admission after release: %v", err)
	}
	defer third.Release()
	if snapshot.Max != 1 || snapshot.Reservations != 1 || snapshot.Free != 0 {
		t.Fatalf("snapshot after third admission = %+v, want max=1 reservations=1 free=0", snapshot)
	}
}

func TestAcquirePolecatAdmissionDisabledWhenSchedulerCapNonPositive(t *testing.T) {
	for _, maxPolecats := range []int{-1, 0} {
		t.Run("max", func(t *testing.T) {
			townRoot := t.TempDir()
			configureScheduler(t, townRoot, maxPolecats, 1)

			handle, snapshot, err := acquirePolecatAdmission(townRoot, "gastown", "gt-one", "test")
			if err != nil {
				t.Fatalf("admission with max=%d: %v", maxPolecats, err)
			}
			defer handle.Release()
			if !handle.disabled {
				t.Fatalf("admission handle should be disabled for max=%d", maxPolecats)
			}
			if snapshot.Max != maxPolecats {
				t.Fatalf("snapshot max = %d, want %d", snapshot.Max, maxPolecats)
			}
			if _, err := os.Stat(polecatAdmissionDir(townRoot)); !os.IsNotExist(err) {
				t.Fatalf("reservation dir exists for disabled admission: %v", err)
			}
		})
	}
}

func TestConcurrentPolecatAdmissionReservationsDoNotExceedCap(t *testing.T) {
	townRoot := setupPolecatCapacityTestTown(t, 1)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var handles []*polecatAdmissionHandle
	successes := 0
	denials := 0

	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			handle, _, err := acquirePolecatAdmission(townRoot, "gastown", "gt-race", "test")
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successes++
				handles = append(handles, handle)
				return
			}
			var admissionErr *polecatCapacityAdmissionError
			if errors.As(err, &admissionErr) || strings.Contains(err.Error(), "admission is busy") {
				denials++
				return
			}
			t.Errorf("unexpected admission error: %v", err)
		}()
	}
	close(start)
	wg.Wait()
	for _, handle := range handles {
		handle.Release()
	}

	if successes != 1 {
		t.Fatalf("successful admissions = %d, want 1", successes)
	}
	if denials != 5 {
		t.Fatalf("denied admissions = %d, want 5", denials)
	}
}

func TestApplyAgentFieldsToCapacitySnapshotSeparatesPendingMR(t *testing.T) {
	tests := []struct {
		name       string
		fields     *beads.AgentFields
		activeWork *beads.Issue
		want       polecatCapacitySnapshot
	}{
		{
			name:   "active mr is pending capacity",
			fields: &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean", ActiveMR: "gt-mr-open"},
			want:   polecatCapacitySnapshot{PendingMR: 1},
		},
		{
			name:   "push failed remains recovery blocked",
			fields: &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean", ActiveMR: "gt-mr-open", PushFailed: true},
			want:   polecatCapacitySnapshot{RecoveryBlocked: 1, capacityUsed: 1},
		},
		{
			name:   "clean idle is reusable",
			fields: &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"},
			want:   polecatCapacitySnapshot{ReusableIdle: 1},
		},
		{
			name:       "active work consumes capacity",
			fields:     &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"},
			activeWork: &beads.Issue{ID: "gt-work", Status: string(beads.StatusOpen), Assignee: "gastown/polecats/synth"},
			want:       polecatCapacitySnapshot{RecoveryBlocked: 1, capacityUsed: 1},
		},
		{
			name:       "deferred work blocks recovery without capacity",
			fields:     &beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: "clean"},
			activeWork: &beads.Issue{ID: "gt-paused", Status: string(beads.StatusDeferred), Assignee: "gastown/polecats/synth"},
			want:       polecatCapacitySnapshot{RecoveryBlocked: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snapshot := polecatCapacitySnapshot{}
			applyAgentFieldsToCapacitySnapshot(&snapshot, "gastown", "synth", tt.fields, tt.activeWork, nil)
			if snapshot.Working != tt.want.Working || snapshot.RecoveryBlocked != tt.want.RecoveryBlocked || snapshot.ReusableIdle != tt.want.ReusableIdle || snapshot.PendingMR != tt.want.PendingMR || snapshot.capacityUsed != tt.want.capacityUsed {
				t.Fatalf("snapshot = %+v, want %+v", snapshot, tt.want)
			}
		})
	}
}

func TestCapacitySnapshotRecoveryBlockedDoesNotAlwaysConsumeFreeCapacity(t *testing.T) {
	snapshot := polecatCapacitySnapshot{Max: 3}
	applyWorkstateDispositionToCapacitySnapshot(&snapshot, polecat.StateIdle, polecat.WorkstateDisposition{
		Verdict:              polecat.WorkstateVerdictNeedsRecovery,
		NeedsRecovery:        true,
		CountsTowardCapacity: false,
	})
	applyWorkstateDispositionToCapacitySnapshot(&snapshot, polecat.StateStalled, polecat.WorkstateDisposition{
		Verdict:              polecat.WorkstateVerdictNeedsRecovery,
		NeedsRecovery:        true,
		CountsTowardCapacity: true,
	})
	snapshot.Free = snapshot.Max - snapshot.occupied()

	if snapshot.RecoveryBlocked != 2 || snapshot.capacityUsed != 1 || snapshot.Free != 2 {
		t.Fatalf("snapshot = %+v, want recovery=2 capacityUsed=1 free=2", snapshot)
	}
}

func TestCapacitySnapshotStoppedRecoveryCannotDeadlockReadyWork(t *testing.T) {
	setupPolecatTestRegistry(t)
	sessions := newPolecatSessionSet([]string{"gt-live1", "gt-live2", "gt-live3"})
	snapshot := polecatCapacitySnapshot{Max: 4}
	for _, name := range []string{"basalt", "shale", "flint", "jasper"} {
		item := buildPolecatInventoryItem("gastown", name,
			&beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: string(polecat.CleanupUnpushed)},
			&beads.Issue{ID: "gt-" + name, Status: string(beads.StatusBlocked), Assignee: "gastown/polecats/" + name}, sessions)
		if item.Disposition.Reusable || item.Disposition.SafeToNuke || !item.Disposition.NeedsRecovery || item.Issue == "" {
			t.Fatalf("recovery work must remain protected: %+v", item)
		}
		applyWorkstateDispositionToCapacitySnapshot(&snapshot, item.State, item.Disposition)
	}
	if snapshot.RecoveryBlocked != 4 || snapshot.occupied() != 0 {
		t.Fatalf("four preserved workers must leave execution slots available: %+v", snapshot)
	}
	for _, name := range []string{"live1", "live2", "live3"} {
		applyAgentFieldsToCapacitySnapshot(&snapshot, "gastown", name,
			&beads.AgentFields{AgentState: string(beads.AgentStateWorking), CleanupStatus: string(polecat.CleanupClean)},
			&beads.Issue{ID: "gt-" + name, Status: string(beads.StatusInProgress), Assignee: "gastown/polecats/" + name}, sessions)
	}
	snapshot.Reservations = 1 // A start/resume before its tmux session exists.
	if snapshot.Working != 3 || snapshot.occupied() != snapshot.Max {
		t.Fatalf("three live workers plus a starting reservation must fill the cap: %+v", snapshot)
	}
}

func TestPrintDryRunPlanUsesCapacitySnapshot(t *testing.T) {
	out := captureStdout(t, func() {
		printDryRunPlan(capacity.DispatchPlan{
			ToDispatch: []capacity.PendingBead{{ID: "ctx-1", WorkBeadID: "gt-one", TargetRig: "gastown"}},
			Skipped:    2,
			Reason:     "capacity",
		}, polecatCapacitySnapshot{
			Max:             2,
			Working:         1,
			RecoveryBlocked: 1,
			Reservations:    0,
			ReusableIdle:    3,
			PendingMR:       2,
			Free:            0,
		}, 5)
	})
	for _, want := range []string{"0 free of 2", "working: 1", "recovery_blocked: 1", "reusable_idle: 3", "pending_mr: 2"} {
		if !strings.Contains(out, want) {
			t.Fatalf("dry-run output %q missing %q", out, want)
		}
	}
}

func TestPrintDryRunPlanValidationReasonNotCapacity(t *testing.T) {
	out := captureStdout(t, func() {
		printDryRunPlan(capacity.DispatchPlan{
			Skipped: 2,
			Reason:  "validation",
		}, polecatCapacitySnapshot{Max: 2, Free: 2}, 5)
	})
	if !strings.Contains(out, "validation failed for 2 candidate") {
		t.Fatalf("dry-run output %q missing validation reason", out)
	}
	if strings.Contains(out, "No capacity") {
		t.Fatalf("dry-run output %q should not report capacity for validation failures", out)
	}
}

func TestPrintDispatchNoOpReportsExplicitReason(t *testing.T) {
	out := captureStdout(t, func() {
		printDispatchNoOp(capacity.DispatchReport{Reason: "none"}, polecatCapacitySnapshot{})
	})
	if !strings.Contains(out, "No ready beads scheduled for dispatch") {
		t.Fatalf("none output = %q", out)
	}

	out = captureStdout(t, func() {
		printDispatchNoOp(capacity.DispatchReport{Reason: "validation", Skipped: 1}, polecatCapacitySnapshot{})
	})
	if !strings.Contains(out, "No dispatchable beads") || !strings.Contains(out, "validation") {
		t.Fatalf("validation output = %q", out)
	}
}

func TestResolveTargetRigPassesHeldAdmissionToSpawn(t *testing.T) {
	townRoot := setupPolecatCapacityRig(t, 1)
	oldSpawn := spawnPolecatForSling
	t.Cleanup(func() { spawnPolecatForSling = oldSpawn })
	called := false
	spawnPolecatForSling = func(rigName string, opts SlingSpawnOptions) (*SpawnedPolecatInfo, error) {
		called = true
		if rigName != "gastown" {
			t.Fatalf("rigName = %q, want gastown", rigName)
		}
		if !opts.SkipAdmission {
			t.Fatal("spawn should skip admission when caller already holds reservation")
		}
		if opts.TownRoot != townRoot {
			t.Fatalf("TownRoot = %q, want %q", opts.TownRoot, townRoot)
		}
		return &SpawnedPolecatInfo{
			RigName:     "gastown",
			PolecatName: "toast",
			ClonePath:   filepath.Join(townRoot, "gastown", "polecats", "toast", "gastown"),
			SessionName: "gt-gastown-polecat-toast",
		}, nil
	}

	resolved, err := resolveTarget("gastown", ResolveTargetOptions{
		TownRoot:             townRoot,
		SkipPolecatAdmission: true,
		NoBoot:               true,
	})
	if err != nil {
		t.Fatalf("resolveTarget: %v", err)
	}
	if !called {
		t.Fatal("spawnPolecatForSling was not called")
	}
	if resolved.Agent != "gastown/polecats/toast" {
		t.Fatalf("resolved agent = %q, want gastown/polecats/toast", resolved.Agent)
	}
}

func TestStandaloneFormulaRigTargetAcquiresSingleAdmission(t *testing.T) {
	townRoot := setupPolecatCapacityRig(t, 1)
	oldAcquire := acquirePolecatAdmissionFn
	oldSpawn := spawnPolecatForSling
	oldFind := findHookedFormulaSingletonFn
	oldDryRun, oldNoBoot := slingDryRun, slingNoBoot
	t.Cleanup(func() {
		acquirePolecatAdmissionFn = oldAcquire
		spawnPolecatForSling = oldSpawn
		findHookedFormulaSingletonFn = oldFind
		slingDryRun, slingNoBoot = oldDryRun, oldNoBoot
	})
	slingDryRun = false
	slingNoBoot = true
	admissions := 0
	acquirePolecatAdmissionFn = func(townRootArg, rigName, beadID, operation string) (*polecatAdmissionHandle, polecatCapacitySnapshot, error) {
		admissions++
		if townRootArg != townRoot || rigName != "gastown" || beadID != "test-formula" || operation != "formula" {
			t.Fatalf("admission args = (%q,%q,%q,%q)", townRootArg, rigName, beadID, operation)
		}
		return &polecatAdmissionHandle{disabled: true}, polecatCapacitySnapshot{Max: 1, Free: 0}, nil
	}
	spawnPolecatForSling = func(rigName string, opts SlingSpawnOptions) (*SpawnedPolecatInfo, error) {
		if !opts.SkipAdmission {
			t.Fatal("formula rig spawn should use caller-held admission")
		}
		return &SpawnedPolecatInfo{
			RigName:     "gastown",
			PolecatName: "toast",
			ClonePath:   filepath.Join(townRoot, "gastown", "polecats", "toast", "gastown"),
			SessionName: "gt-gastown-polecat-toast",
		}, nil
	}
	findHookedFormulaSingletonFn = func(workDir, targetAgent, formulaName string) (*beads.Issue, error) {
		return &beads.Issue{ID: "gt-wisp-existing"}, nil
	}

	if err := runSlingFormula(context.Background(), []string{"test-formula", "gastown"}); err != nil {
		t.Fatalf("runSlingFormula: %v", err)
	}
	if admissions != 1 {
		t.Fatalf("admissions = %d, want 1", admissions)
	}
}

func TestStandaloneFormulaExistingPolecatNoopDoesNotRequireCapacity(t *testing.T) {
	townRoot := setupPolecatCapacityRig(t, 1)
	oldAcquire := acquirePolecatAdmissionFn
	oldResolve := resolveTargetAgentFn
	oldFind := findHookedFormulaSingletonFn
	oldDryRun := slingDryRun
	t.Cleanup(func() {
		acquirePolecatAdmissionFn = oldAcquire
		resolveTargetAgentFn = oldResolve
		findHookedFormulaSingletonFn = oldFind
		slingDryRun = oldDryRun
	})
	slingDryRun = false
	acquirePolecatAdmissionFn = func(townRootArg, rigName, beadID, operation string) (*polecatAdmissionHandle, polecatCapacitySnapshot, error) {
		t.Fatalf("no-op existing formula should not acquire capacity, got (%q,%q,%q,%q)", townRootArg, rigName, beadID, operation)
		return nil, polecatCapacitySnapshot{}, nil
	}
	resolveTargetAgentFn = func(target string) (string, string, string, error) {
		if target != "gastown/polecats/toast" {
			t.Fatalf("target = %q, want gastown/polecats/toast", target)
		}
		return "gastown/polecats/toast", "%1", filepath.Join(townRoot, "gastown", "polecats", "toast", "gastown"), nil
	}
	findHookedFormulaSingletonFn = func(workDir, targetAgent, formulaName string) (*beads.Issue, error) {
		return &beads.Issue{ID: "gt-wisp-existing"}, nil
	}

	if err := runSlingFormula(context.Background(), []string{"test-formula", "gastown/polecats/toast"}); err != nil {
		t.Fatalf("runSlingFormula: %v", err)
	}
}

func TestCapacitySnapshotCountsPendingMRsPerRig(t *testing.T) {
	setupPolecatTestRegistry(t)
	snapshot := polecatCapacitySnapshot{Max: 10}
	// Two done polecats with MRs in hisn, one idle polecat without an MR.
	var hisnMRs []string
	for _, name := range []string{"a", "b"} {
		hisnMRs = append(hisnMRs, applyAgentFieldsToCapacitySnapshot(&snapshot, "hisn", name,
			&beads.AgentFields{AgentState: string(beads.AgentStateDone), CleanupStatus: string(polecat.CleanupClean), ActiveMR: "hisn-wisp-mr-" + name},
			nil, newPolecatSessionSet(nil)))
	}
	if mr := applyAgentFieldsToCapacitySnapshot(&snapshot, "hisn", "c",
		&beads.AgentFields{AgentState: string(beads.AgentStateIdle), CleanupStatus: string(polecat.CleanupClean)},
		nil, newPolecatSessionSet(nil)); mr != "" {
		t.Fatalf("a polecat without active_mr returned %q", mr)
	}
	gtMR := applyAgentFieldsToCapacitySnapshot(&snapshot, "gastown", "d",
		&beads.AgentFields{AgentState: string(beads.AgentStateDone), CleanupStatus: string(polecat.CleanupClean), ActiveMR: "gt-wisp-mr-d"},
		nil, newPolecatSessionSet(nil))
	// Unread statuses (nil lookup) count as lander-eligible: never looser than before.
	snapshot.countRigActiveMRs("hisn", hisnMRs, activeMRLookup{})
	snapshot.countRigActiveMRs("gastown", []string{gtMR}, activeMRLookup{})
	if snapshot.PendingMRByRig["hisn"] != 2 || snapshot.PendingMRByRig["gastown"] != 1 {
		t.Fatalf("per-rig pending MR counts = %v, want hisn=2 gastown=1", snapshot.PendingMRByRig)
	}
	if snapshot.OpenMRByRig["hisn"] != 2 || snapshot.OpenMRByRig["gastown"] != 1 {
		t.Fatalf("per-rig open MR counts = %v, want hisn=2 gastown=1", snapshot.OpenMRByRig)
	}
}

// hq-6mwqq0: only lander-eligible MRs count toward the WIP cap; held ones
// count toward the backstop only; closed ones toward neither.
func TestCountRigActiveMRsByClass(t *testing.T) {
	mrs := map[string]*beads.Issue{
		"k-open":       {ID: "k-open", Status: "open", Labels: []string{"gt:merge-request"}},
		"k-open2":      {ID: "k-open2", Status: "open", Labels: []string{"gt:merge-request", "hold:other"}},
		"k-staging":    {ID: "k-staging", Status: "blocked", Labels: []string{"gt:merge-request", "staging-hold"}},
		"k-staging-op": {ID: "k-staging-op", Status: "open", Labels: []string{"staging-hold"}},
		"k-repair":     {ID: "k-repair", Status: "open", Labels: []string{"needs-repair"}},
		"k-rebase":     {ID: "k-rebase", Status: "open", Labels: []string{"needs-rebase"}},
		"k-unproven":   {ID: "k-unproven", Status: "open", Labels: []string{"landed-unproven"}},
		"k-blocked":    {ID: "k-blocked", Status: "blocked", Labels: []string{"gt:merge-request"}},
		"k-closed":     {ID: "k-closed", Status: "closed", Labels: []string{"needs-repair"}},
		"k-tomb":       {ID: "k-tomb", Status: "tombstone"},
		"k-claimed":    {ID: "k-claimed", Status: "in_progress", Labels: []string{"gt:merge-request"}},
		"k-blank":      {ID: "k-blank", Status: "", Labels: []string{"gt:merge-request"}},
	}
	ids := []string{"k-open", "k-open2", "k-staging", "k-staging-op", "k-repair", "k-rebase",
		"k-unproven", "k-blocked", "k-closed", "k-tomb", "k-claimed", "k-blank", "k-unread", "k-purged"}
	var snapshot polecatCapacitySnapshot
	snapshot.countRigActiveMRs("kasb_core", ids, activeMRLookup{Found: mrs, Missing: map[string]bool{"k-purged": true}})
	// eligible: k-open, k-open2, k-claimed, k-blank, k-unread (unread and blank are conservative)
	// held: k-staging, k-staging-op, k-repair, k-rebase, k-unproven, k-blocked
	// neither: k-closed, k-tomb, k-purged (confirmed missing)
	if got := snapshot.PendingMRByRig["kasb_core"]; got != 5 {
		t.Errorf("lander-eligible = %d, want 5", got)
	}
	if got := snapshot.OpenMRByRig["kasb_core"]; got != 11 {
		t.Errorf("open incl. held = %d, want 11", got)
	}
	if rigs := snapshot.wipRigs(); len(rigs) != 1 || rigs[0] != "kasb_core" {
		t.Errorf("wipRigs = %v", rigs)
	}

	// A rig whose MRs are all held still shows up, so its backstop is checked.
	var heldOnly polecatCapacitySnapshot
	heldOnly.countRigActiveMRs("hisn", []string{"k-staging"}, activeMRLookup{Found: mrs})
	if heldOnly.PendingMRByRig["hisn"] != 0 || heldOnly.OpenMRByRig["hisn"] != 1 {
		t.Fatalf("held-only rig = %+v", heldOnly)
	}
	cfg := capacity.DefaultSchedulerConfig()
	backstopOne := 1
	cfg.MaxOpenMRs = &backstopOne
	if capped := wipCappedRigs(schedulerWIPCap(cfg, heldOnly), heldOnly); capped["hisn"] == "" {
		t.Fatalf("a held-only rig at its backstop must be capped: %v", capped)
	}
}

func TestAnnotateWIPCapPausesOnlyNewWork(t *testing.T) {
	mk := func(id string, fields capacity.SlingContextFields, info beadStatusInfo) scheduledContextAssessment {
		fields.WorkBeadID, fields.TargetRig = id, "hisn"
		return scheduledContextAssessment{
			context: slingContextRecord{issue: &beads.Issue{ID: "ctx-" + id}},
			fields:  &fields, info: info, found: true, ready: true,
		}
	}
	assessments := []scheduledContextAssessment{
		mk("hisn-new", capacity.SlingContextFields{}, beadStatusInfo{Priority: 2}),
		mk("hisn-resume", capacity.SlingContextFields{ResumeMR: "hisn-wisp-mr"}, beadStatusInfo{Priority: 2}),
		mk("hisn-p0", capacity.SlingContextFields{}, beadStatusInfo{Priority: 0}),
		mk("hisn-rem", capacity.SlingContextFields{}, beadStatusInfo{Priority: 2, Labels: []string{"release-remediation"}}),
	}
	cfg := capacity.DefaultSchedulerConfig()
	wip := schedulerWIPCap(cfg, polecatCapacitySnapshot{PendingMRByRig: map[string]int{"hisn": 19}})
	annotateWIPCap(assessments, wip)

	infos := scheduledBeadInfosFromAssessments(assessments)
	if len(infos) != 4 {
		t.Fatalf("infos = %+v", infos)
	}
	if !infos[0].Blocked || infos[0].Reason != "wip-cap: 19 pending MRs >= 8" {
		t.Fatalf("new work must show as paused by wip-cap: %+v", infos[0])
	}
	for _, info := range infos[1:] {
		if info.Blocked || info.Reason != "" {
			t.Fatalf("exempt work must stay ready: %+v", info)
		}
	}
	ready := readySlingContextsFromAssessments(assessments)
	plan, deferred := capacity.PlanDispatchWithWIPCap(10, 10, ready, wip)
	if len(plan.ToDispatch) != 3 || len(deferred) != 1 || deferred[0].Bead.WorkBeadID != "hisn-new" {
		t.Fatalf("plan=%+v deferred=%+v", plan, deferred)
	}
	out := captureStdout(t, func() { printWIPDeferrals(deferred) })
	if !strings.Contains(out, "Deferring new work for rig hisn: wip-cap: 19 pending MRs >= 8 (1 bead(s) held: hisn-new)") {
		t.Fatalf("deferral log = %q", out)
	}

	// Below the cap nothing is annotated.
	annotateWIPCap(assessments, schedulerWIPCap(cfg, polecatCapacitySnapshot{PendingMRByRig: map[string]int{"hisn": 7}}))
	for _, info := range scheduledBeadInfosFromAssessments(assessments) {
		if info.Blocked {
			t.Fatalf("under the cap nothing is paused: %+v", info)
		}
	}
}

func TestSchedulerRespawnHoldSkipsLimitedFreshWorkOnly(t *testing.T) {
	orig := shouldBlockRespawnFn
	t.Cleanup(func() { shouldBlockRespawnFn = orig })
	shouldBlockRespawnFn = func(_, beadID string) bool {
		return beadID == "hisn-0xhy" || beadID == "hisn-4e4.11.106"
	}
	hold := schedulerRespawnHold("/town")
	mk := func(id string, recovery bool) capacity.PendingBead {
		fields := &capacity.SlingContextFields{WorkBeadID: id, TargetRig: "hisn"}
		if recovery {
			fields.ResumeMR = "hisn-wisp-mr"
		}
		return capacity.PendingBead{ID: "ctx-" + id, WorkBeadID: id, TargetRig: "hisn", Context: fields}
	}
	ready := []capacity.PendingBead{mk("hisn-0xhy", false), mk("hisn-4e4.11.106", false)}
	for i := 0; i < 6; i++ {
		ready = append(ready, mk(fmt.Sprintf("hisn-n%d", i), false))
	}
	plan, deferred := capacity.PlanDispatchWithHolds(5, 5, ready, capacity.WIPCap{}, hold)
	if len(plan.ToDispatch) != 5 || plan.ToDispatch[0].WorkBeadID != "hisn-n0" {
		t.Fatalf("free capacity must go to the next ready beads: %+v", plan)
	}
	if len(deferred) != 2 || deferred[0].Reason != "respawn-limit: reset with gt sling respawn-reset hisn-0xhy" {
		t.Fatalf("deferred = %+v", deferred)
	}
	if got := hold(mk("hisn-0xhy", true)); got != "" {
		t.Fatalf("recovery resumes an existing worker and must not be respawn-held: %q", got)
	}
	respawnErr := fmt.Errorf("respawn limit reached for hisn-0xhy (3 attempts). This bead keeps failing")
	if !isDispatchDeferral(respawnErr) || isDispatchDeferral(errors.New("formula failed")) {
		t.Fatal("only respawn-limit errors are dispatch deferrals")
	}
}

// hq-6mwqq0 review: only a successful SQL query proves an MR missing (closed
// MR wisps are purged); any failure leaves every MR unread, counted as before.
func TestLookupActiveMRsMissingVersusUnread(t *testing.T) {
	orig := queryActiveMRsFn
	t.Cleanup(func() { queryActiveMRsFn = orig })
	var queried string
	queryActiveMRsFn = func(_ *beads.Beads, query string) ([]byte, error) {
		queried = query
		return []byte(`[{"id":"k-a","status":"open","labels_csv":"gt:merge-request"},
			{"id":"k-h","status":"blocked","labels_csv":"gt:merge-request,staging-hold"},
			{"id":"k-n","status":"open","labels_csv":null}]`), nil
	}
	onRig := func(id string) bool { return id != "other-x" }
	got := lookupActiveMRs(nil, []string{"k-a", "k-h", "k-n", "k-gone", "other-x"}, onRig)
	if got.Found["k-a"] == nil || got.Found["k-h"].Labels[1] != "staging-hold" || len(got.Found["k-n"].Labels) != 0 {
		t.Fatalf("rows not parsed: %+v", got.Found)
	}
	if !got.Missing["k-gone"] || got.Missing["other-x"] || got.Found["other-x"] != nil {
		t.Fatalf("missing must be only the unreturned rig-local ID: %+v", got)
	}
	if strings.Contains(queried, "other-x") || !strings.Contains(queried, "'k-gone'") {
		t.Fatalf("query must cover exactly the rig-local IDs: %s", queried)
	}
	var snapshot polecatCapacitySnapshot
	snapshot.countRigActiveMRs("kasb_core", []string{"k-a", "k-h", "k-n", "k-gone", "other-x"}, got)
	// eligible: k-a, k-n, other-x (unread); held: k-h; neither: k-gone
	if snapshot.PendingMRByRig["kasb_core"] != 3 || snapshot.OpenMRByRig["kasb_core"] != 4 {
		t.Fatalf("counts: %+v", snapshot)
	}

	for name, fake := range map[string]func(*beads.Beads, string) ([]byte, error){
		"error":        func(*beads.Beads, string) ([]byte, error) { return nil, beads.ErrNotFound },
		"empty output": func(*beads.Beads, string) ([]byte, error) { return []byte("  "), nil },
		"bad json":     func(*beads.Beads, string) ([]byte, error) { return []byte("Error: database not found"), nil },
		"null":         func(*beads.Beads, string) ([]byte, error) { return []byte("null"), nil },
		"error object": func(*beads.Beads, string) ([]byte, error) { return []byte(`{"error":"boom"}`), nil },
	} {
		queryActiveMRsFn = fake
		got := lookupActiveMRs(nil, []string{"k-a", "k-gone"}, onRig)
		if len(got.Missing) != 0 || len(got.Found) != 0 {
			t.Errorf("%s: nothing may be proven missing or found: %+v", name, got)
		}
	}
	queryActiveMRsFn = func(*beads.Beads, string) ([]byte, error) { return []byte("[]"), nil }
	if got := lookupActiveMRs(nil, []string{"k-gone"}, onRig); !got.Missing["k-gone"] {
		t.Fatalf("an empty successful result proves absence: %+v", got)
	}
	queryActiveMRsFn = func(*beads.Beads, string) ([]byte, error) {
		t.Fatal("no query when no ID is rig-local")
		return nil, nil
	}
	if got := lookupActiveMRs(nil, []string{"other-x"}, onRig); len(got.Missing)+len(got.Found) != 0 {
		t.Fatalf("other-database IDs stay unread: %+v", got)
	}
}

// hq-6mwqq0 review: active_mr is agent-written, so only plain IDs may reach SQL.
func TestLookupActiveMRsNeverInterpolatesUnsafeIDs(t *testing.T) {
	orig := queryActiveMRsFn
	t.Cleanup(func() { queryActiveMRsFn = orig })
	var queried string
	queryActiveMRsFn = func(_ *beads.Beads, query string) ([]byte, error) {
		queried = query
		return []byte("[]"), nil
	}
	unsafe := []string{`k-a\`, "k-b'", "x) OR 1=1; DELETE FROM wisps; -- ", "k c", "", "-k"}
	got := lookupActiveMRs(nil, append([]string{"kasb-wisp-ok.1_2"}, unsafe...), nil)
	if !got.Missing["kasb-wisp-ok.1_2"] {
		t.Fatalf("a plain ID must be looked up: %+v", got)
	}
	for _, id := range unsafe {
		if got.Missing[id] || got.Found[id] != nil {
			t.Errorf("unsafe ID %q must stay unread: %+v", id, got)
		}
	}
	for _, bad := range []string{"\\", "DELETE", ";", "k-b'"} {
		if strings.Contains(queried, bad) {
			t.Fatalf("query contains %q: %s", bad, queried)
		}
	}
	if !strings.Contains(queried, "IN ('kasb-wisp-ok.1_2')") || strings.Count(queried, "IN (") != 2 {
		t.Fatalf("query = %s", queried)
	}
}
