package polecat

import (
	"testing"

	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/rig"
	"github.com/steveyegge/gastown/internal/tmux"
)

// hq-zh1j82: retire asks, without waiting, whether one sandbox's lifecycle lock is held.
func TestLifecycleLockBusyReportsHolderWithoutWaiting(t *testing.T) {
	rigPath := t.TempDir()
	m := NewManager(&rig.Rig{Name: "r", Path: rigPath}, git.NewGit(rigPath), tmux.NewTmux())
	if holder, busy := m.LifecycleLockBusy("toast"); busy {
		t.Fatalf("no lock file yet, got busy %q", holder)
	}
	lease, err := m.leasePolecat("toast", "dispatch")
	if err != nil {
		t.Fatal(err)
	}
	if holder, busy := m.LifecycleLockBusy("toast"); !busy || holder == "" {
		t.Fatalf("leased sandbox not reported busy: %q %v", holder, busy)
	}
	if _, busy := m.LifecycleLockBusy("shiny"); busy {
		t.Fatal("another sandbox reported busy")
	}
	lease.Release()
	if holder, busy := m.LifecycleLockBusy("toast"); busy {
		t.Fatalf("released lease still busy: %q", holder)
	}
	// A plain lifecycle lock (another process's nuke or restart) is busy via flock.
	fl, err := m.lockPolecat("shiny")
	if err != nil {
		t.Fatal(err)
	}
	if holder, busy := m.LifecycleLockBusy("shiny"); !busy || holder == "" {
		t.Fatalf("held flock not reported busy: %q %v", holder, busy)
	}
	// An unheld lock file left behind by an earlier holder is not busy.
	_ = fl.Unlock()
	if _, busy := m.LifecycleLockBusy("shiny"); busy {
		t.Fatal("stale lock file reported busy")
	}
}
