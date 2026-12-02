package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
)

// hq-9cssx0: the same-MR repair sweep restored an idle worker's worktree to
// another MR's branch while a detached async preflight was still running in it,
// moving HEAD and voiding the preflight (kasb-r36za.10 on guzzle,
// kasb-ank3t.2.4 on pipboy, 1 Dec 2026).

func writeRepairPreflightMarker(t *testing.T, town, worktree, status string) string {
	t.Helper()
	rigPath := filepath.Join(town, "kasb_core")
	head := strings.Repeat("a", 40)
	path, err := asyncpreflight.MarkerPath(rigPath, "kasb-r36za.10", head)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	m := &asyncpreflight.Marker{
		SchemaVersion: asyncpreflight.SchemaVersion,
		Source:        "kasb-r36za.10",
		Head:          head,
		Worktree:      worktree,
		Status:        status,
		PID:           os.Getpid(),
		PIDStart:      asyncpreflight.ProcessStartTime(os.Getpid()),
		CreatedAt:     now,
		StartedAt:     now,
		HeartbeatAt:   now,
	}
	if err := asyncpreflight.Save(path, m); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertNoCheckout(t *testing.T, calls []string) {
	t.Helper()
	for _, c := range calls {
		if strings.HasPrefix(c, "checkout") || strings.HasPrefix(c, "fetch") {
			t.Fatalf("worktree touched while its preflight runs: %q", c)
		}
	}
}

func TestRestoreRepairWorkerBranch_WaitsForRunningAsyncPreflight(t *testing.T) {
	town, mr, root, answers, calls := restoreFixture(t)
	marker := writeRepairPreflightMarker(t, town, root, asyncpreflight.StatusRunning)

	err := restoreRepairWorkerBranch(town, "kasb_core", mr, restoreOps(answers, calls, false))
	if err == nil || !strings.Contains(err.Error(), "in use by an async preflight") {
		t.Fatalf("restore went ahead under a running preflight: %v", err)
	}
	assertNoCheckout(t, *calls)

	// The run finishes: the next sweep restores the worker as before.
	m, loadErr := asyncpreflight.Load(marker)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	m.Status = asyncpreflight.StatusPassed
	if err := asyncpreflight.Save(marker, m); err != nil {
		t.Fatal(err)
	}
	*calls = nil
	if err := restoreRepairWorkerBranch(town, "kasb_core", mr, restoreOps(answers, calls, false)); err != nil {
		t.Fatalf("restore refused after the preflight finished: %v", err)
	}
	if last := (*calls)[len(*calls)-1]; !strings.HasPrefix(last, "checkout -B ") {
		t.Fatalf("worker not switched; last git call %q", last)
	}
}

func TestRestoreRepairWorkerBranch_IgnoresAnotherWorktreesPreflight(t *testing.T) {
	town, mr, _, answers, calls := restoreFixture(t)
	other := filepath.Join(town, "kasb_core", "polecats", "guzzle", "kasb_core")
	writeRepairPreflightMarker(t, town, other, asyncpreflight.StatusRunning)
	if err := restoreRepairWorkerBranch(town, "kasb_core", mr, restoreOps(answers, calls, false)); err != nil {
		t.Fatalf("another worker's preflight blocked this restore: %v", err)
	}
}

func TestRestoreRepairWorkerBranch_FailsClosedOnUnreadableMarker(t *testing.T) {
	town, mr, _, answers, calls := restoreFixture(t)
	dir := asyncpreflight.Dir(filepath.Join(town, "kasb_core"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "kasb-x--"+strings.Repeat("b", 40)+".json"), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := restoreRepairWorkerBranch(town, "kasb_core", mr, restoreOps(answers, calls, false))
	if err == nil || !strings.Contains(err.Error(), "async preflight state unknown") {
		t.Fatalf("an unreadable young marker must keep the worktree: %v", err)
	}
	assertNoCheckout(t, *calls)
}
