package asyncpreflight

import (
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// hq-plvxni: kasb-46jq1's preflight ran 3 h 25 m after its MR was closed and
// purged, because a not-found MR was "unknown" and Prune never stopped it.
func TestPruneMissingMR(t *testing.T) {
	now := time.Date(2026, 12, 4, 23, 34, 56, 0, time.UTC)
	// mk writes a live running marker (pid 4242+i) started `started` before now.
	mk := func(t *testing.T, rig, source string, pid int, started time.Duration, mr string) string {
		t.Helper()
		req := request(rig, "/w/"+source, now.Add(-started))
		req.Source = source
		m, p, _, err := Prepare(req)
		if err != nil {
			t.Fatal(err)
		}
		m.Status, m.PID, m.PIDStart = StatusRunning, pid, "start"
		m.StartedAt = now.Add(-started).Format(time.RFC3339Nano)
		m.HeartbeatAt = now.Format(time.RFC3339Nano)
		m.TimeoutSecs = int((6 * time.Hour) / time.Second) // still live after 3 h
		if err := Save(p, m); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(m.Log, []byte("log\n"), 0o644)
		if mr != "" {
			_ = RecordMR(p, mr)
		}
		return p
	}
	signalled := func(t *testing.T) *[]int {
		t.Helper()
		var pids []int
		old := killProcess
		killProcess = func(pid int, _ syscall.Signal) error { pids = append(pids, pid); return nil }
		t.Cleanup(func() { killProcess = old })
		withProcesses(t, map[int]string{4242: "start", 4243: "start", 4244: "start"})
		return &pids
	}
	states := func(m map[string]MRState) func(string) MRState {
		return func(id string) MRState { return m[id] }
	}
	sourceOK := func(string) bool { return true }

	t.Run("purged MR with an old marker is stopped as mr-missing", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		purged := mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour+25*time.Minute, "kasb-wisp-lumsbf")
		open := mk(t, rig, "kasb-open.1", 4243, 2*time.Hour, "kasb-wisp-open")
		res := PruneWithSourceCheck(rig, now, states(map[string]MRState{
			"kasb-wisp-lumsbf": {Missing: true},
			"kasb-wisp-open":   {Known: true, Head: headA},
		}), sourceOK)
		if len(res.Stopped) != 1 || res.Stopped[0] != purged || res.StopReasons[purged] != PruneReasonMRMissing {
			t.Fatalf("purged MR's runner not stopped as mr-missing: %+v", res)
		}
		if len(*pids) != 1 || (*pids)[0] != 4242 {
			t.Fatalf("signalled %v, want only 4242", *pids)
		}
		if !strings.HasPrefix(StopRequestReason(purged), PruneReasonMRMissing) {
			t.Fatalf("stop request reason %q", StopRequestReason(purged))
		}
		if res.StopReasons[open] != "" || len(res.Removed) != 0 {
			t.Fatalf("%+v", res)
		}
		if _, err := os.Stat(purged); err != nil {
			t.Fatal("a stopped marker must stay until the runner records its stop")
		}
		log, _ := os.ReadFile(LogPath(purged))
		if !strings.Contains(string(log), "mr-missing") {
			t.Fatalf("run log does not record the mr-missing stop:\n%s", log)
		}
	})

	t.Run("purged MR with a fresh marker is kept", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		fresh := mk(t, rig, "kasb-new.1", 4242, 10*time.Minute, "kasb-wisp-notyet")
		mk(t, rig, "kasb-open.1", 4243, 2*time.Hour, "kasb-wisp-open")
		res := PruneWithSourceCheck(rig, now, states(map[string]MRState{
			"kasb-wisp-notyet": {Missing: true},
			"kasb-wisp-open":   {Known: true, Head: headA},
		}), sourceOK)
		if len(res.Stopped) != 0 || len(*pids) != 0 || len(res.Removed) != 0 {
			t.Fatalf("a run younger than %s was stopped for a missing MR: %+v", MissingMRMinAge, res)
		}
		if _, err := os.Stat(StopRequestPath(fresh)); err == nil {
			t.Fatal("stop request written for a kept run")
		}
	})

	t.Run("connection error is kept", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour, "kasb-wisp-lumsbf")
		res := PruneWithSourceCheck(rig, now, func(string) MRState { return MRState{} }, sourceOK) // lookup failed
		if len(res.Stopped) != 0 || len(*pids) != 0 || len(res.Removed) != 0 {
			t.Fatalf("an unknown MR stopped or removed a run: %+v", res)
		}
	})

	t.Run("all-missing pass with two or more markers stops nothing", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		mk(t, rig, "kasb-a.1", 4242, 3*time.Hour, "kasb-wisp-a")
		mk(t, rig, "kasb-b.1", 4243, 3*time.Hour, "kasb-wisp-b")
		mk(t, rig, "kasb-c.1", 4244, 3*time.Hour, "") // no MR id: not counted
		res := PruneWithSourceCheck(rig, now, func(string) MRState { return MRState{Missing: true} }, sourceOK)
		if len(res.Stopped) != 0 || len(*pids) != 0 || len(res.Removed) != 0 {
			t.Fatalf("an all-missing pass (routing failure) stopped runs: %+v", res)
		}
		if res.MissingMRsIgnored != 2 {
			t.Fatalf("MissingMRsIgnored = %d, want 2", res.MissingMRsIgnored)
		}
	})

	t.Run("a single marker whose MR is missing is not a routing failure", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		p := mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour, "kasb-wisp-lumsbf")
		res := PruneWithSourceCheck(rig, now, func(string) MRState { return MRState{Missing: true} }, sourceOK)
		if len(res.Stopped) != 1 || res.Stopped[0] != p || len(*pids) != 1 || res.MissingMRsIgnored != 0 {
			t.Fatalf("%+v signalled %v", res, *pids)
		}
	})

	t.Run("a missing MR never removes a finished marker by itself", func(t *testing.T) {
		withDeadPIDs(t)
		rig := t.TempDir()
		p := mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour, "kasb-wisp-lumsbf")
		m, _ := Load(p)
		m.Status = StatusPassed
		_ = Save(p, m)
		res := Prune(rig, now, func(string) MRState { return MRState{Missing: true} })
		if len(res.Removed) != 0 || len(res.Stopped) != 0 {
			t.Fatalf("%+v", res)
		}
	})

	// hq-plvxni review: "database not found" maps to beads.ErrNotFound too. A
	// not-found counts only when the marker's source reads from the same
	// database right after it.
	t.Run("MR not-found with a failing source lookup is kept", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour, "kasb-wisp-lumsbf")
		var asked []string
		res := PruneWithSourceCheck(rig, now, func(string) MRState { return MRState{Missing: true} },
			func(id string) bool { asked = append(asked, id); return false })
		if len(res.Stopped) != 0 || len(*pids) != 0 || len(res.Removed) != 0 {
			t.Fatalf("stopped on an unproven not-found: %+v", res)
		}
		if len(asked) != 1 || asked[0] != "kasb-46jq1" {
			t.Fatalf("source lookups %v, want the marker's source once", asked)
		}
	})
	t.Run("MR not-found with the source readable is stopped", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		p := mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour, "kasb-wisp-lumsbf")
		res := PruneWithSourceCheck(rig, now, func(string) MRState { return MRState{Missing: true} },
			func(id string) bool { return id == "kasb-46jq1" })
		if len(res.Stopped) != 1 || res.Stopped[0] != p || len(*pids) != 1 {
			t.Fatalf("%+v signalled %v", res, *pids)
		}
	})
	t.Run("a mixed pass: connection refused plus database not found stops nothing", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		mk(t, rig, "kasb-a.1", 4242, 3*time.Hour, "kasb-wisp-a") // connection refused: unknown
		mk(t, rig, "kasb-b.1", 4243, 3*time.Hour, "kasb-wisp-b") // "database not found": missing
		res := PruneWithSourceCheck(rig, now, states(map[string]MRState{"kasb-wisp-b": {Missing: true}}),
			func(string) bool { return false }) // the same routing failure hits the source
		if len(res.Stopped) != 0 || len(*pids) != 0 {
			t.Fatalf("%+v signalled %v", res, *pids)
		}
	})
	t.Run("plain Prune never stops on a missing MR (no positive control)", func(t *testing.T) {
		pids := signalled(t)
		rig := t.TempDir()
		mk(t, rig, "kasb-46jq1", 4242, 3*time.Hour, "kasb-wisp-lumsbf")
		if res := Prune(rig, now, func(string) MRState { return MRState{Missing: true} }); len(res.Stopped) != 0 || len(*pids) != 0 {
			t.Fatalf("%+v", res)
		}
	})
}
