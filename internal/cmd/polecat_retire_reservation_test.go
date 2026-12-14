package cmd

import (
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/polecat"
)

// fakeRetireManager retires every worker unless its lifecycle lock is held.
type fakeRetireManager struct {
	busy    map[string]string
	retired []string
}

func (f *fakeRetireManager) LifecycleLockBusy(name string) (string, bool) {
	holder, ok := f.busy[name]
	return holder, ok
}

func (f *fakeRetireManager) RetireMerged(name string, dryRun bool) (polecat.Retirement, error) {
	f.retired = append(f.retired, name)
	return polecat.Retirement{Worker: name, Status: "retired"}, nil
}

// hq-zh1j82: a live startup reservation on the rig must not block retirement of
// sandboxes the startup is not using.
func TestRetireWithLiveRigReservationRetiresBothEligibleSandboxes(t *testing.T) {
	town := t.TempDir()
	if _, _, err := writePolecatAdmissionReservation(town, "kasb_core", "kasb-x", "spawn-or-reuse"); err != nil {
		t.Fatal(err)
	}
	mgr := &fakeRetireManager{}
	for _, name := range []string{"scavenger", "shiny"} {
		row := retirePolecat(town, "kasb_core", name, mgr, false)
		if row.Status != "retired" {
			t.Fatalf("%s: %+v", name, row)
		}
	}
	if strings.Join(mgr.retired, ",") != "scavenger,shiny" {
		t.Fatalf("retired %v", mgr.retired)
	}
}

func TestRetireSkipsOnlyTheSandboxWhoseLifecycleLockIsHeld(t *testing.T) {
	town := t.TempDir()
	if _, _, err := writePolecatAdmissionReservation(town, "kasb_core", "kasb-x", "spawn-or-reuse"); err != nil {
		t.Fatal(err)
	}
	mgr := &fakeRetireManager{busy: map[string]string{"chrome": "pid 42 dispatch"}}
	got := map[string]polecat.Retirement{}
	for _, name := range []string{"chrome", "dust", "rust"} {
		got[name] = retirePolecat(town, "kasb_core", name, mgr, false)
	}
	if got["chrome"].Status != "retained" || !strings.Contains(got["chrome"].Reason, "startup in progress on this sandbox (pid 42 dispatch)") {
		t.Fatalf("busy sandbox: %+v", got["chrome"])
	}
	if got["dust"].Status != "retired" || got["rust"].Status != "retired" {
		t.Fatalf("free sandboxes: %+v %+v", got["dust"], got["rust"])
	}
	if strings.Join(mgr.retired, ",") != "dust,rust" {
		t.Fatalf("RetireMerged reached the busy sandbox: %v", mgr.retired)
	}
}

func TestRetireBusySandboxWithoutReservationNamesTheLock(t *testing.T) {
	mgr := &fakeRetireManager{busy: map[string]string{"chrome": "pid 7 nuke"}}
	row := retirePolecat(t.TempDir(), "kasb_core", "chrome", mgr, false)
	if row.Status != "retained" || row.Reason != "sandbox lifecycle lock held (pid 7 nuke)" || len(mgr.retired) != 0 {
		t.Fatalf("%+v %v", row, mgr.retired)
	}
}
