package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/rig"
)

func TestSpawnAdmissionSurvivesAllocationUntilDeferredStartup(t *testing.T) {
	town := mqResumeCapacityTown(t, 12, "hisn-a\nhisn-b\nhisn-c\n")
	handle, _, err := acquirePolecatAdmission(town, "hisn", "hisn-work", "spawn-or-reuse")
	if err != nil {
		t.Fatal(err)
	}
	info := &SpawnedPolecatInfo{RigName: "hisn", PolecatName: "new"}
	transferSpawnAdmission(info, nil, handle)
	defer info.ReleaseAdmission()
	// The allocation has returned, but formula/hook setup has not started the
	// session. A competing dispatch must not steal that in-flight slot.
	other, _, err := acquirePolecatAdmission(town, "hisn", "hisn-other", "test")
	if other != nil {
		other.Release()
	}
	var denied *polecatCapacityAdmissionError
	if !errors.As(err, &denied) {
		t.Fatalf("allocation released its in-flight slot: %v", err)
	}
	info.ReleaseAdmission() // Also the caller's pre-start error/rollback path.
	info.ReleaseAdmission() // StartSession and caller both release safely.
	available, _, err := acquirePolecatAdmission(town, "hisn", "hisn-after", "test")
	if err != nil {
		t.Fatalf("dispatch leaked its slot: %v", err)
	}
	available.Release()
}

func TestSpawnAdmissionReleasedOnAllocationFailure(t *testing.T) {
	for _, withPartial := range []bool{false, true} {
		town := mqResumeCapacityTown(t, 12, "hisn-a\nhisn-b\nhisn-c\n")
		handle, _, err := acquirePolecatAdmission(town, "hisn", "hisn-work", "spawn-or-reuse")
		if err != nil {
			t.Fatal(err)
		}
		var info *SpawnedPolecatInfo
		if withPartial {
			info = &SpawnedPolecatInfo{}
		}
		transferSpawnAdmission(info, errors.New("allocation failed"), handle)
		available, _, err := acquirePolecatAdmission(town, "hisn", "hisn-after", "test")
		if err != nil {
			t.Fatalf("failed allocation leaked its slot: %v", err)
		}
		available.Release()
	}
}

func TestSpawnAdmissionCallerOwnedAndAbsentAreSafe(t *testing.T) {
	var absent *SpawnedPolecatInfo
	absent.ReleaseAdmission()
	info := &SpawnedPolecatInfo{}
	transferSpawnAdmission(info, nil, nil) // Formula caller owns the reservation.
	info.ReleaseAdmission()
}

func TestSpawnAdmissionReleasedWhenDeferredStartupFails(t *testing.T) {
	town := mqResumeCapacityTown(t, 12, "hisn-a\nhisn-b\nhisn-c\n")
	handle, _, err := acquirePolecatAdmission(town, "hisn", "hisn-work", "spawn-or-reuse")
	if err != nil {
		t.Fatal(err)
	}
	info := &SpawnedPolecatInfo{RigName: "hisn", PolecatName: "new"}
	transferSpawnAdmission(info, nil, handle)
	defer info.ReleaseAdmission()
	// Fail before any real session or worktree access, after allocation returned.
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(cwd) })
	t.Setenv("GT_ROOT", "")
	t.Setenv("GT_TOWN_ROOT", "")
	if _, err := info.StartSession(); err == nil {
		t.Fatal("expected missing-town startup failure")
	}
	available, _, err := acquirePolecatAdmission(town, "hisn", "hisn-after", "test")
	if err != nil {
		t.Fatalf("startup failure leaked its reservation: %v", err)
	}
	available.Release()
}

// hq-mbtpd3: the spawned polecat's name lease is released with the admission
// (every dispatch defers ReleaseAdmission) and before rollback removes the
// polecat, which takes the same lifecycle lock in this process.
func TestSpawnNameLeaseReleasedWithAdmissionAndBeforeCleanup(t *testing.T) {
	rigPath := filepath.Join(t.TempDir(), "hisn")
	mgr := polecat.NewManager(&rig.Rig{Name: "hisn", Path: rigPath}, git.NewGit(rigPath), nil)
	for _, release := range map[string]func(*SpawnedPolecatInfo){
		"admission": func(s *SpawnedPolecatInfo) { s.ReleaseAdmission() },
		"cleanup":   func(s *SpawnedPolecatInfo) { s.releaseNameLease() },
	} {
		lease, err := mgr.LeaseLifecycle("new")
		if err != nil {
			t.Fatal(err)
		}
		info := &SpawnedPolecatInfo{RigName: "hisn", PolecatName: "new", nameLease: lease}
		if _, err := mgr.LeaseLifecycle("new"); !errors.Is(err, polecat.ErrPolecatLeased) {
			t.Fatalf("second lease while held = %v, want ErrPolecatLeased", err)
		}
		release(info)
		release(info)
		again, err := mgr.LeaseLifecycle("new")
		if err != nil {
			t.Fatalf("lease leaked: %v", err)
		}
		again.Release()
	}
}

// hq-mbtpd3 review: nuke's safety checks ran before it waited for the lease;
// a dispatch that reused the name meanwhile must not be nuked without --force.
func TestNukeDispatchedDuringWait(t *testing.T) {
	idle := &polecat.Polecat{Name: "synth", State: polecat.StateIdle, Branch: "polecat/synth/kasb-old+a"}
	cases := []struct {
		name          string
		before, after *polecat.Polecat
		refuse        bool
	}{
		{"unchanged idle", idle, idle, false},
		{"unchanged working", &polecat.Polecat{State: polecat.StateWorking, Issue: "kasb-a", Branch: "b1"}, &polecat.Polecat{State: polecat.StateWorking, Issue: "kasb-a", Branch: "b1"}, false},
		{"gone after wait", idle, nil, false},
		{"new hooked bead", idle, &polecat.Polecat{State: polecat.StateWorking, Issue: "kasb-vdjrp", Branch: "polecat/synth/kasb-vdjrp+b"}, true},
		{"new branch only", idle, &polecat.Polecat{State: polecat.StateIdle, Branch: "polecat/synth/kasb-vdjrp+b"}, true},
		{"now working", idle, &polecat.Polecat{State: polecat.StateWorking, Branch: idle.Branch}, true},
		{"allocated while waiting", nil, &polecat.Polecat{State: polecat.StateWorking, Issue: "kasb-vdjrp"}, true},
	}
	for _, tc := range cases {
		if got := nukeDispatchedDuringWait(tc.before, tc.after); (got != "") != tc.refuse {
			t.Errorf("%s: reason=%q, want refuse=%v", tc.name, got, tc.refuse)
		}
	}
}

// hq-mbtpd3 review: nuke releases its lease as soon as the worktree is
// removed (or removal fails), not after branch delete and the ephemeral purge.
func TestRemoveUnderLeaseReleasesRightAfterRemoval(t *testing.T) {
	rigPath := filepath.Join(t.TempDir(), "hisn")
	mgr := polecat.NewManager(&rig.Rig{Name: "hisn", Path: rigPath}, git.NewGit(rigPath), nil)
	for _, removeErr := range []error{nil, errors.New("removal failed")} {
		lease, err := mgr.LeaseLifecycle("synth")
		if err != nil {
			t.Fatal(err)
		}
		heldDuringRemove := false
		got := removeUnderLease(lease, func() error {
			_, err := mgr.LeaseLifecycle("synth")
			heldDuringRemove = errors.Is(err, polecat.ErrPolecatLeased)
			return removeErr
		})
		if got != removeErr || !heldDuringRemove {
			t.Fatalf("removeUnderLease err=%v held=%v", got, heldDuringRemove)
		}
		again, err := mgr.LeaseLifecycle("synth")
		if err != nil {
			t.Fatalf("lease still held after removal (removeErr=%v): %v", removeErr, err)
		}
		again.Release()
	}
}
