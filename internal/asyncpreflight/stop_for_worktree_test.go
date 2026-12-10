package asyncpreflight

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func startRunner(t *testing.T) (*exec.Cmd, chan error) {
	t.Helper()
	runner := exec.Command("sleep", "60")
	if err := runner.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- runner.Wait() }()
	t.Cleanup(func() { _ = runner.Process.Kill() })
	return runner, done
}

func runnerMarker(t *testing.T, pid int, worktree, heartbeat string) *Marker {
	t.Helper()
	start := ProcessStartTime(pid)
	if start == "" {
		t.Skip("process start time unavailable on this platform")
	}
	return &Marker{SchemaVersion: SchemaVersion, Worktree: worktree, Status: StatusRunning, PID: pid,
		PIDStart: start, HeartbeatAt: heartbeat, CreatedAt: heartbeat}
}

func TestStopForWorktreeStopsThatWorktreesRunnerAndWaitsForExit(t *testing.T) {
	rig := t.TempDir()
	runner, done := startRunner(t)
	other, otherDone := startRunner(t)
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if err := Save(filepath.Join(Dir(rig), "a.json"), runnerMarker(t, runner.Process.Pid, "/rig/polecats/nuka/kasb_core", now)); err != nil {
		t.Fatal(err)
	}
	if err := Save(filepath.Join(Dir(rig), "b.json"), runnerMarker(t, other.Process.Pid, "/rig/polecats/rust/kasb_core", now)); err != nil {
		t.Fatal(err)
	}
	got, err := StopForWorktree(rig, "/rig/polecats/nuka/kasb_core/", 10*time.Second)
	if err != nil || len(got) != 1 {
		t.Fatalf("want the nuka runner stopped and gone, got %v %v", got, err)
	}
	select {
	case <-done:
	default:
		t.Fatal("StopForWorktree returned before the runner exited")
	}
	select {
	case <-otherDone:
		t.Fatal("another worktree's runner was stopped")
	default:
	}
	if _, err := os.Stat(StopRequestPath(filepath.Join(Dir(rig), "a.json"))); err != nil {
		t.Fatalf("stop request not written: %v", err)
	}
}

// A runner whose heartbeat went stale is exactly the one that outlives a nuke.
func TestStopForWorktreeStopsAStaleHeartbeatRunner(t *testing.T) {
	rig := t.TempDir()
	runner, _ := startRunner(t)
	stale := time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339Nano)
	if err := Save(filepath.Join(Dir(rig), "a.json"), runnerMarker(t, runner.Process.Pid, "/rig/polecats/nuka/kasb_core", stale)); err != nil {
		t.Fatal(err)
	}
	if got, err := StopForWorktree(rig, "/rig/polecats/nuka/kasb_core", 10*time.Second); err != nil || len(got) != 1 {
		t.Fatalf("a stale-heartbeat runner must be stopped: %v %v", got, err)
	}
}

func TestStopForWorktreeReportsARunnerThatDoesNotExit(t *testing.T) {
	rig := t.TempDir()
	runner, _ := startRunner(t)
	m := runnerMarker(t, runner.Process.Pid, "/rig/polecats/nuka/kasb_core", time.Now().UTC().Format(time.RFC3339Nano))
	if err := Save(filepath.Join(Dir(rig), "a.json"), m); err != nil {
		t.Fatal(err)
	}
	orig := killProcess
	killProcess = func(int, syscall.Signal) error { return nil } // the runner ignores the signal
	defer func() { killProcess = orig }()
	if _, err := StopForWorktree(rig, "/rig/polecats/nuka/kasb_core", 500*time.Millisecond); err == nil {
		t.Fatal("a runner still alive after the wait must be an error, so removal refuses")
	}
}

func TestStopForWorktreeRetiresAStartingRun(t *testing.T) {
	rig := t.TempDir()
	path := filepath.Join(Dir(rig), "a.json")
	if err := Save(path, &Marker{SchemaVersion: SchemaVersion, Worktree: "/rig/polecats/nuka/kasb_core", Status: StatusStarting,
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	orig := stopStartingGrace
	stopStartingGrace = 100 * time.Millisecond
	defer func() { stopStartingGrace = orig }()
	if _, err := StopForWorktree(rig, "/rig/polecats/nuka/kasb_core", time.Second); err != nil {
		t.Fatalf("no runner yet: %v", err)
	}
	// The runner deletes stop requests at startup, so a starting run is retired
	// instead: it refuses any marker that is no longer starting.
	m, err := Load(path)
	if err != nil || m.Status != StatusError {
		t.Fatalf("a starting run must be marked stopped before start: %+v %v", m, err)
	}
}

// hq-57ol36: a caller that is not removing the worktree records its own
// reason; StopForWorktree keeps the original text.
func TestStopForWorktreeWithReasonRecordsTheCallersReason(t *testing.T) {
	orig := stopStartingGrace
	stopStartingGrace = 100 * time.Millisecond
	defer func() { stopStartingGrace = orig }()
	const why = "superseded by gt done rebase onto origin/main"
	for _, c := range []struct {
		reason, want string
	}{
		{why, "stopped before start: " + why},
		{"", "stopped before start: polecat worktree being removed"},
	} {
		rig := t.TempDir()
		path := filepath.Join(Dir(rig), "a.json")
		if err := Save(path, &Marker{SchemaVersion: SchemaVersion, Worktree: "/rig/polecats/nuka/kasb_core", Status: StatusStarting,
			CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}); err != nil {
			t.Fatal(err)
		}
		var err error
		if c.reason == "" {
			_, err = StopForWorktree(rig, "/rig/polecats/nuka/kasb_core", time.Second)
		} else {
			_, err = StopForWorktreeWithReason(rig, "/rig/polecats/nuka/kasb_core", time.Second, c.reason)
		}
		if err != nil {
			t.Fatal(err)
		}
		if m, err := Load(path); err != nil || m.Reason != c.want {
			t.Fatalf("reason %q, want %q (%v)", m.Reason, c.want, err)
		}
	}

	rig := t.TempDir()
	runner, _ := startRunner(t)
	path := filepath.Join(Dir(rig), "a.json")
	if err := Save(path, runnerMarker(t, runner.Process.Pid, "/rig/polecats/nuka/kasb_core", time.Now().UTC().Format(time.RFC3339Nano))); err != nil {
		t.Fatal(err)
	}
	if got, err := StopForWorktreeWithReason(rig, "/rig/polecats/nuka/kasb_core", 10*time.Second, why); err != nil || len(got) != 1 {
		t.Fatalf("runner not stopped: %v %v", got, err)
	}
	if got := StopRequestReason(path); got != why {
		t.Fatalf("stop-request reason %q, want %q", got, why)
	}
}
