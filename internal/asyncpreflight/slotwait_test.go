package asyncpreflight

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The trees are the live shapes of 2026-12-15 (runner pid 10).
func TestSlotQueueIn(t *testing.T) {
	const head = "1 0 /sbin/launchd\n10 1 /opt/homebrew/bin/gt preflight-async run --marker m.json\n11 10 uv run python scripts/delivery/preflight.py --base origin/main\n"
	const preflight = "12 11 /w/.venv/bin/python3 scripts/delivery/preflight.py --base origin/main\n"
	for name, tc := range map[string]struct {
		ps           string
		queued, idle bool
	}{
		"preflight queues in its own process": {head + preflight, false, true},
		"test wrapper queues beside another check": {head + preflight +
			"13 12 /w/.venv/bin/python3 scripts/delivery/run_with_test_environment.py -m pytest -v\n14 12 docker exec -i runner python3 lease\n", true, false},
		"slot wrapper queues":        {head + preflight + "13 12 /usr/bin/python3 /town/bin/kasb-test-slot -- pytest\n", true, false},
		"tests run, so not queued":   {head + preflight + "13 12 python3 scripts/delivery/run_with_test_environment.py -m pytest\n14 13 python3 -m pytest -v tests/test_x.py\n", false, false},
		"pytest naming the script":   {head + preflight + "13 12 python3 -m pytest scripts/delivery/run_with_test_environment.py\n", false, false},
		"another preflight's waiter": {head + preflight + "13 12 python3 -m pytest\n99 1 python3 scripts/delivery/run_with_test_environment.py -m pytest\n", false, false},
	} {
		if queued, idle := slotQueueIn(tc.ps, 10); queued != tc.queued || idle != tc.idle {
			t.Errorf("%s: got queued=%v idle=%v, want %v %v", name, queued, idle, tc.queued, tc.idle)
		}
	}
}

// Only this attempt's output counts, and a later line from another check does
// not hide the wait.
func TestLogShowsSlotWait(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.log")
	first := "test runner: waiting for one of 3 test slots\n"
	if err := os.WriteFile(path, []byte(first+"PASS web-unit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := logShowsSlotWait(path, 0); err != nil || !got {
		t.Errorf("wait line before another check's output: got %v %v, want true", got, err)
	}
	if got, err := logShowsSlotWait(path, int64(len(first))); err != nil || got {
		t.Errorf("wait line of an earlier attempt: got %v %v, want false", got, err)
	}
	if _, err := logShowsSlotWait(path+".gone", 0); err == nil {
		t.Error("an unreadable log must be an error, not 'not waiting'")
	}
	if !slotWaitLine.MatchString("kasb-test-slot: waiting for one of 4 slots (up to 120s)") {
		t.Error("the town slot wrapper's line is not recognised")
	}
}

// A quiet run that is queued for a test slot outlives many hang windows; the
// same run is stopped once it is no longer queued (hq-0lt7eh).
func TestRunNeverStopsASlotWaitAsHung(t *testing.T) {
	for name, waitErr := range map[string]error{"queued": nil, "check fails": errors.New("ps failed")} {
		t.Run(name, func(t *testing.T) {
			h := newHangHarness(t, flatCPU)
			checks := 0
			quiet := func(ctx context.Context, dir string, log io.Writer) int {
				h.acquire(t)
				if !waitSamples(h, ctx, 70) { // over three 20-minute windows
					t.Error("stopped while queued for a test slot")
				}
				return passes(h, t)(ctx, dir, log)
			}
			deps := h.deps(t, quiet)
			deps.SlotWait = func(root int, _ string, _ int64) (bool, error) {
				checks++
				return waitErr == nil, waitErr
			}
			if err := Run(context.Background(), h.r.path, deps); err != nil {
				t.Fatal(err)
			}
			if checks < 3 || len(h.argvs) != 1 {
				t.Errorf("checks=%d attempts=%d, want at least 3 checks and one attempt", checks, len(h.argvs))
			}
		})
	}
}

func TestRunStopsAHangThatIsNotQueued(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	deps := h.deps(t, hangs(t, h), passes(h, t))
	deps.SlotWait = func(int, string, int64) (bool, error) { return false, nil }
	_ = Run(context.Background(), h.r.path, deps)
	if len(h.argvs) != 2 || !strings.Contains(strings.Join(h.argvs[1], " "), "--recheck-environment") {
		t.Errorf("attempts %v, want the hang stopped and rerun once", h.argvs)
	}
}

// The window starts when the slot is granted: a run that queued for 19 minutes
// and is then quiet for a few must not be stopped (review finding B1).
func TestSlotWaitDoesNotCountAfterTheSlotIsGranted(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	run := func(ctx context.Context, dir string, log io.Writer) int {
		h.acquire(t)
		if !waitSamples(h, ctx, 19+15) {
			t.Error("stopped although the slot was granted only 15 minutes ago")
		}
		return passes(h, t)(ctx, dir, log)
	}
	deps := h.deps(t, run)
	deps.SlotWait = func(int, string, int64) (bool, error) { return h.sampleCount() <= 19, nil }
	if err := Run(context.Background(), h.r.path, deps); err != nil {
		t.Fatal(err)
	}
	if len(h.argvs) != 1 {
		t.Errorf("attempts=%d, want 1", len(h.argvs))
	}
}
