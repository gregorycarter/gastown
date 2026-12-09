package daemon

import (
	"bytes"
	"errors"
	"io"
	"log"
	"strings"
	"testing"
)

// Real `gt scheduler status --json` capacity block captured on 9 Dec 2026.
const schedulerStatusSample = `{"active_polecats":6,"beads":[],"capacity":{"max":7,"working":6,"recovery_blocked":0,"reusable_idle":5,"pending_mr":13,"reservations":1,"free":0,"active_sessions":6,"pending_mr_by_rig":{"kasb_core":2},"open_mr_by_rig":{"kasb_core":12}},"last_dispatch_at":"2026-12-09T08:30:00Z","paused":false,"queued_ready":23,"queued_total":35}`

func TestParseSchedulerWorking(t *testing.T) {
	got, err := parseSchedulerWorking([]byte(schedulerStatusSample))
	if err != nil || got != 6 {
		t.Fatalf("parseSchedulerWorking(sample) = %d, %v; want 6, nil", got, err)
	}
	for name, in := range map[string]string{
		"not json":         "Scheduler Status\n  State: active",
		"no capacity":      `{"paused":false}`,
		"no working field": `{"capacity":{"max":7,"free":2}}`,
		"null working":     `{"capacity":{"working":null}}`,
		"negative":         `{"capacity":{"working":-1}}`,
	} {
		if n, err := parseSchedulerWorking([]byte(in)); err == nil {
			t.Errorf("%s: parseSchedulerWorking = %d, nil; want an error (a silent zero would open the floor)", name, n)
		}
	}
	if n, err := parseSchedulerWorking([]byte(`{"capacity":{"working":0}}`)); err != nil || n != 0 {
		t.Errorf("explicit zero: got %d, %v; want 0, nil", n, err)
	}
}

func TestPressureFloorAllowsDispatch(t *testing.T) {
	cases := []struct {
		min, working int
		counted      bool
		want         bool
	}{
		{6, 4, true, true},   // the 9 Dec case: 4 working under a floor of 6
		{6, 6, true, false},  // floor met
		{6, 7, true, false},  // above the floor
		{6, 0, false, false}, // uncounted never opens the floor
		{0, 0, true, false},  // floor disabled
		{1, 0, true, true},   // default floor, nothing working
	}
	for _, c := range cases {
		if got := pressureFloorAllowsDispatch(c.min, c.working, c.counted); got != c.want {
			t.Errorf("pressureFloorAllowsDispatch(%d, %d, %v) = %v; want %v", c.min, c.working, c.counted, got, c.want)
		}
	}
}

func withFloorStubs(t *testing.T, status func(string) ([]byte, error), live func(*Daemon) (int, bool)) {
	t.Helper()
	oldStatus, oldLive := schedulerStatusJSONFn, liveSessionCountFn
	schedulerStatusJSONFn, liveSessionCountFn = status, live
	t.Cleanup(func() { schedulerStatusJSONFn, liveSessionCountFn = oldStatus, oldLive })
}

// The regression: 8 live sessions (idle reusable ones still alive) but only 4
// working. The floor must see 4 and allow dispatch; the old count saw 8.
func TestPolecatFloorCountUsesWorkingNotLiveSessions(t *testing.T) {
	liveCalled := false
	withFloorStubs(t,
		func(string) ([]byte, error) { return []byte(`{"capacity":{"working":4,"free":2,"max":7}}`), nil },
		func(*Daemon) (int, bool) { liveCalled = true; return 8, true },
	)
	d := &Daemon{logger: log.New(io.Discard, "", 0), config: &Config{TownRoot: t.TempDir()}}
	working, counted, source := d.polecatFloorCount()
	if working != 4 || !counted || !strings.Contains(source, "working") {
		t.Fatalf("polecatFloorCount = %d, %v, %q; want 4, true, working", working, counted, source)
	}
	if liveCalled {
		t.Errorf("fell back to live sessions although the working count was available")
	}
	if !pressureFloorAllowsDispatch(6, working, counted) {
		t.Errorf("floor of 6 with 4 working must allow dispatch")
	}
}

func TestPolecatFloorCountFallsBackToLiveSessions(t *testing.T) {
	for name, status := range map[string]func(string) ([]byte, error){
		"command error": func(string) ([]byte, error) { return nil, errors.New("exit status 1") },
		"bad json":      func(string) ([]byte, error) { return []byte("not json"), nil },
		"no working":    func(string) ([]byte, error) { return []byte(`{"capacity":{}}`), nil },
	} {
		t.Run(name, func(t *testing.T) {
			var logBuf bytes.Buffer
			withFloorStubs(t, status, func(*Daemon) (int, bool) { return 3, true })
			d := &Daemon{logger: log.New(&logBuf, "", 0), config: &Config{TownRoot: t.TempDir()}}
			working, counted, source := d.polecatFloorCount()
			if working != 3 || !counted || !strings.Contains(source, "fallback") {
				t.Fatalf("polecatFloorCount = %d, %v, %q; want the live-session fallback 3, true", working, counted, source)
			}
			if !strings.Contains(logBuf.String(), "scheduler working count unavailable") {
				t.Errorf("fallback not logged: %q", logBuf.String())
			}
		})
	}
}

func TestPolecatFloorCountUncountedFallbackKeepsFloorClosed(t *testing.T) {
	withFloorStubs(t,
		func(string) ([]byte, error) { return nil, errors.New("boom") },
		func(*Daemon) (int, bool) { return 0, false }, // tmux unreachable
	)
	d := &Daemon{logger: log.New(io.Discard, "", 0), config: &Config{TownRoot: t.TempDir()}}
	working, counted, _ := d.polecatFloorCount()
	if counted || pressureFloorAllowsDispatch(6, working, counted) {
		t.Fatalf("an unestablished count must not open the floor (got %d, counted=%v)", working, counted)
	}
}
