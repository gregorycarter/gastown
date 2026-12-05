package asyncpreflight

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// hq-n546dg: hang detection in the async preflight runner. The tests drive a
// fake clock from the CPU sampler: every sample is one fake minute, so the
// 15-minute window is ~15 samples, with no real sleeps of that length.

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// hangHarness wires a run fixture to a fake clock and CPU sampler.
type hangHarness struct {
	r       *runFixture
	clock   *fakeClock
	mu      sync.Mutex
	samples int
	cpu     func(n int) map[int]time.Duration // tree CPU at sample n
	argvs   [][]string
}

func newHangHarness(t *testing.T, cpu func(n int) map[int]time.Duration) *hangHarness {
	t.Helper()
	return &hangHarness{
		r:     newRunFixture(t),
		clock: &fakeClock{t: time.Date(2026, 12, 5, 4, 0, 0, 0, time.UTC)},
		cpu:   cpu,
	}
}

func (h *hangHarness) sampleCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.samples
}

// deps returns run deps whose attempts follow attempts[i] (the last repeats).
func (h *hangHarness) deps(t *testing.T, attempts ...func(ctx context.Context, dir string, log io.Writer) int) RunDeps {
	t.Helper()
	deps := h.r.deps()
	deps.Now = h.clock.Now
	deps.Timeout = 100 * time.Hour  // only the hang window may fire
	deps.QueueCap = 100 * time.Hour //
	deps.Heartbeat = 2 * time.Millisecond
	deps.HangWindow = DefaultHangWindow
	deps.HangSample = HangSampleInterval
	deps.Pressure = func() string { return "loadavg 3.1" }
	deps.Signals = func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }
	deps.TreeCPU = func(root int) (map[int]time.Duration, error) {
		if root != os.Getpid() {
			t.Errorf("tree CPU sampled below pid %d, want the runner %d", root, os.Getpid())
		}
		h.mu.Lock()
		h.samples++
		n := h.samples
		h.mu.Unlock()
		h.clock.Add(time.Minute)
		return h.cpu(n), nil
	}
	deps.Exec = func(ctx context.Context, dir string, argv []string, log io.Writer) (int, error) {
		h.mu.Lock()
		h.argvs = append(h.argvs, append([]string(nil), argv...))
		i := len(h.argvs) - 1
		h.mu.Unlock()
		if i >= len(attempts) {
			i = len(attempts) - 1
		}
		return attempts[i](ctx, dir, log), nil
	}
	return deps
}

// acquire writes the "acquired" lease sentinel the preflight reports once it
// holds its heavy-work lease: the only thing that arms hang detection.
func (h *hangHarness) acquire(t *testing.T) time.Time {
	t.Helper()
	at := h.clock.Now()
	writeSentinel(t, h.r.path, LeaseSentinel{Phase: LeasePhaseAcquired, At: at.Format(time.RFC3339Nano)})
	return at
}

// hangs acquires the lease, then blocks with no output until the runner stops it.
func hangs(t *testing.T, h *hangHarness) func(ctx context.Context, dir string, log io.Writer) int {
	return func(ctx context.Context, dir string, log io.Writer) int {
		h.acquire(t)
		return hangsQuietly(t)(ctx, dir, log)
	}
}

// hangsQuietly blocks with no output until the runner stops it.
func hangsQuietly(t *testing.T) func(ctx context.Context, dir string, log io.Writer) int {
	return func(ctx context.Context, dir string, log io.Writer) int {
		select {
		case <-ctx.Done():
			if !errors.Is(context.Cause(ctx), errHung) {
				t.Errorf("stopped for %v, want a hang", context.Cause(ctx))
			}
		case <-time.After(10 * time.Second):
			t.Error("a hung preflight was never stopped")
		}
		return -1
	}
}

func passes(h *hangHarness, t *testing.T) func(ctx context.Context, dir string, log io.Writer) int {
	return func(ctx context.Context, dir string, log io.Writer) int {
		writePassReceipt(t, dir, h.r.path)
		return 0
	}
}

// waitSamples runs until n samples were taken (or the run was stopped).
func waitSamples(h *hangHarness, ctx context.Context, n int) bool {
	deadline := time.Now().Add(10 * time.Second)
	for h.sampleCount() < n {
		if ctx.Err() != nil || time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

func flatCPU(int) map[int]time.Duration {
	return map[int]time.Duration{101: 3 * time.Second, 102: 40 * time.Millisecond}
}

func TestRunStopsAHungPreflightAndRerunsOnce(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	if err := Run(context.Background(), h.r.path, h.deps(t, hangs(t, h), passes(h, t))); err != nil {
		t.Fatal(err)
	}
	m, _ := Load(h.r.path)
	if m.Status != StatusPassed || len(h.argvs) != 2 {
		t.Fatalf("hung run then passing rerun: %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}
	if hasRecheck(h.argvs[0]) || !hasRecheck(h.argvs[1]) || !slices.Equal(h.argvs[1][:len(h.argvs[0])], h.argvs[0]) {
		t.Fatalf("rerun must repeat the same head's command plus --recheck-environment: %q", h.argvs)
	}
	if !strings.Contains(m.RecheckedEnvironment, "hung") || !strings.Contains(m.RecheckedEnvironment, "not a test failure") {
		t.Fatalf("the hang is not recorded as environmental: %q", m.RecheckedEnvironment)
	}
	if _, err := os.Stat(StopRequestPath(h.r.path)); err == nil {
		t.Fatal("the hung attempt's stop request was left for the rerun")
	}
	log, _ := os.ReadFile(m.Log)
	if !strings.Contains(string(log), "stopping it as hung") {
		t.Fatalf("log does not record the hang:\n%s", log)
	}
	// ~15 one-minute samples of silence, not one.
	if n := h.sampleCount(); n < int(DefaultHangWindow/time.Minute) {
		t.Fatalf("stopped after %d samples, before the %s window", n, DefaultHangWindow)
	}
}

func TestRunSecondHangLeavesFailedHung(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	if err := Run(context.Background(), h.r.path, h.deps(t, hangs(t, h))); err != nil {
		t.Fatal(err)
	}
	m, _ := Load(h.r.path)
	if len(h.argvs) != 2 {
		t.Fatalf("a second hang must not be retried again: %d attempts", len(h.argvs))
	}
	if m.Status != StatusError || m.ReceiptStatus != ReceiptHung {
		t.Fatalf("second hang: got %s / %s / %q, want error / %s", m.Status, m.ReceiptStatus, m.Reason, ReceiptHung)
	}
	if m.Status == StatusFailed || m.ReceiptStatus == ReceiptTimedOut {
		t.Fatal("a hang must never be recorded as a test failure or failed_timeout")
	}
	if !strings.Contains(m.Reason, "no further retries") {
		t.Fatalf("reason %q", m.Reason)
	}
	if got := StopRequestReason(h.r.path); got != StopReasonHung {
		t.Fatalf("stop request reason %q, want %q", got, StopReasonHung)
	}
	raw, err := os.ReadFile(m.ReceiptCopy)
	if err != nil {
		t.Fatal(err)
	}
	var r Receipt
	if json.Unmarshal(raw, &r) != nil || r.Status != ReceiptHung || r.Head != headA {
		t.Fatalf("receipt copy %s", raw)
	}
}

func TestRunDoesNotStopAQuietCPUBurningPreflight(t *testing.T) {
	// No output at all, but the tree burns 30 s of CPU a minute: a long test.
	h := newHangHarness(t, func(n int) map[int]time.Duration {
		return map[int]time.Duration{101: time.Duration(n) * 30 * time.Second}
	})
	quiet := func(ctx context.Context, dir string, log io.Writer) int {
		h.acquire(t)
		if !waitSamples(h, ctx, 45) { // 45 fake minutes, three windows
			t.Error("a quiet CPU-burning preflight was stopped")
			return -1
		}
		writePassReceipt(t, dir, h.r.path)
		return 0
	}
	if err := Run(context.Background(), h.r.path, h.deps(t, quiet)); err != nil {
		t.Fatal(err)
	}
	m, _ := Load(h.r.path)
	if m.Status != StatusPassed || len(h.argvs) != 1 {
		t.Fatalf("got %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}
}

func TestRunDoesNotStopAPreflightWhoseLogGrows(t *testing.T) {
	// No tree CPU (e.g. the work runs in a container) but the log keeps growing.
	h := newHangHarness(t, flatCPU)
	chatty := func(ctx context.Context, dir string, log io.Writer) int {
		h.acquire(t)
		for i := 0; i < 45; i++ {
			fmt.Fprintf(log, "still working %d\n", i)
			if !waitSamples(h, ctx, i+2) {
				t.Error("a preflight with a growing log was stopped")
				return -1
			}
		}
		writePassReceipt(t, dir, h.r.path)
		return 0
	}
	if err := Run(context.Background(), h.r.path, h.deps(t, chatty)); err != nil {
		t.Fatal(err)
	}
	if m, _ := Load(h.r.path); m.Status != StatusPassed || len(h.argvs) != 1 {
		t.Fatalf("got %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}
}

func TestHangWindowExcludesLeaseWait(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	var acquiredAt, stoppedAt time.Time
	queuedThenHangs := func(ctx context.Context, dir string, log io.Writer) int {
		writeSentinel(t, h.r.path, LeaseSentinel{Phase: LeasePhaseWaiting})
		time.Sleep(20 * time.Millisecond) // let the heartbeat see the wait
		before := h.sampleCount()
		for i := 0; i < 40; i++ { // 40 fake minutes queued for the lease, silent
			h.clock.Add(time.Minute)
			time.Sleep(2 * time.Millisecond)
			if ctx.Err() != nil {
				t.Error("stopped while queued for the heavy-work lease")
				return -1
			}
		}
		if n := h.sampleCount(); n != before {
			t.Errorf("sampled %d times during the lease wait", n-before)
		}
		acquiredAt = h.clock.Now()
		writeSentinel(t, h.r.path, LeaseSentinel{Phase: LeasePhaseAcquired, At: acquiredAt.Format(time.RFC3339Nano), QueueSeconds: 2400})
		code := hangsQuietly(t)(ctx, dir, log)
		stoppedAt = h.clock.Now()
		return code
	}
	if err := Run(context.Background(), h.r.path, h.deps(t, queuedThenHangs, passes(h, t))); err != nil {
		t.Fatal(err)
	}
	m, _ := Load(h.r.path)
	if m.Status != StatusPassed || len(h.argvs) != 2 {
		t.Fatalf("got %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}
	if quiet := stoppedAt.Sub(acquiredAt); quiet < DefaultHangWindow {
		t.Fatalf("stopped %s after lease acquisition: the lease wait was counted", quiet)
	}
}

func TestHangDetectionOffWithoutSampler(t *testing.T) {
	r := newRunFixture(t)
	deps := r.deps()
	deps.HangWindow, deps.HangSample = time.Nanosecond, time.Nanosecond
	r.receipt = map[string]any{"head_sha": headA, "source_bead_id": src, "status": "passed"}
	if err := Run(context.Background(), r.path, deps); err != nil {
		t.Fatal(err)
	}
	if m, _ := Load(r.path); m.Status != StatusPassed {
		t.Fatalf("%s / %q", m.Status, m.Reason)
	}
}

func TestHangWatchSamplingErrorIsProgress(t *testing.T) {
	h := newHangWatch(15*time.Minute, time.Minute)
	t0 := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	logErr := func() (os.FileInfo, error) { return nil, errors.New("stat failed") }
	cpuErr := func() (map[int]time.Duration, error) { return nil, errors.New("ps failed") }
	for i := 0; i <= 60; i++ {
		if h.observe(t0.Add(time.Duration(i)*time.Minute), logErr, cpuErr) {
			t.Fatalf("hang declared at minute %d without evidence", i)
		}
	}
}

func TestMarkerHangWindow(t *testing.T) {
	cases := []struct {
		secs int
		want time.Duration
	}{{0, DefaultHangWindow}, {-1, 0}, {1200, 20 * time.Minute}}
	for _, c := range cases {
		if got := (&Marker{HangWindowSecs: c.secs}).HangWindow(); got != c.want {
			t.Fatalf("HangWindowSecs=%d: %s, want %s", c.secs, got, c.want)
		}
	}
	rig := t.TempDir()
	req := request(rig, "/w", time.Now())
	req.HangWindow = -1
	m, _, _, err := Prepare(req)
	if err != nil || m.HangWindow() != 0 {
		t.Fatalf("disabled hang window not recorded: %v %d", err, m.HangWindowSecs)
	}
}

func TestParsePSTime(t *testing.T) {
	cases := map[string]time.Duration{
		"0:00.03":     30 * time.Millisecond,                   // macOS
		"12:34.50":    12*time.Minute + 34500*time.Millisecond, // macOS
		"125:00.00":   125 * time.Minute,                       // macOS, minutes past 59
		"00:01:23":    83 * time.Second,                        // Linux procps
		"1-02:03:04":  26*time.Hour + 3*time.Minute + 4*time.Second,
		"10:00:00.00": 10 * time.Hour,
	}
	for in, want := range cases {
		got, err := parsePSTime(in)
		if err != nil || got != want {
			t.Errorf("parsePSTime(%q) = %s, %v; want %s", in, got, err, want)
		}
	}
	if _, err := parsePSTime("x:y"); err == nil {
		t.Error("garbage parsed")
	}
}

func TestCPUAdvance(t *testing.T) {
	prev := map[int]time.Duration{1: 10 * time.Second, 2: 5 * time.Second}
	cur := map[int]time.Duration{1: 12 * time.Second, 3: time.Second} // 2 exited, 3 new
	if got := cpuAdvance(prev, cur); got != 3*time.Second {
		t.Fatalf("cpuAdvance = %s, want 3s", got)
	}
}

// DescendantCPU sees a real child of this process on this platform (darwin or
// Linux ps).
func TestDescendantCPUSeesAChild(t *testing.T) {
	child := exec.Command("sleep", "60")
	if err := child.Start(); err != nil {
		t.Skipf("cannot start child: %v", err)
	}
	defer func() {
		_ = child.Process.Kill()
		_, _ = child.Process.Wait()
	}()
	tree, err := DescendantCPU(os.Getpid())
	if err != nil {
		t.Skipf("ps unavailable: %v", err)
	}
	if _, ok := tree[child.Process.Pid]; !ok {
		t.Fatalf("DescendantCPU(%d) misses child %d: %v", os.Getpid(), child.Process.Pid, tree)
	}
	if _, ok := tree[os.Getpid()]; ok {
		t.Fatal("the root itself must not be counted")
	}
}

// The kasb case (hq-n546dg review): the lease helper runs in a container and
// no sentinel ever reaches the runner. A silent, idle lease wait of any length
// must never be stopped: no sentinel, no hang detection.
func TestRunWithoutSentinelIsNeverStoppedAsHung(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	silent := func(ctx context.Context, dir string, log io.Writer) int {
		for i := 0; i < 60; i++ { // 60 fake minutes, silent and idle
			h.clock.Add(time.Minute)
			time.Sleep(2 * time.Millisecond)
			if ctx.Err() != nil {
				t.Error("stopped without an acquired lease sentinel")
				return -1
			}
		}
		writePassReceipt(t, dir, h.r.path)
		return 0
	}
	if err := Run(context.Background(), h.r.path, h.deps(t, silent)); err != nil {
		t.Fatal(err)
	}
	if m, _ := Load(h.r.path); m.Status != StatusPassed || len(h.argvs) != 1 {
		t.Fatalf("got %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}
	if n := h.sampleCount(); n != 0 {
		t.Fatalf("sampled %d times without a sentinel", n)
	}
}

// A second lease in the same run: "waiting" after "acquired" pauses detection
// until the next "acquired".
func TestSecondLeaseWaitPausesHangDetection(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	twoLeases := func(ctx context.Context, dir string, log io.Writer) int {
		h.acquire(t)
		if !waitSamples(h, ctx, 5) { // five silent minutes under the first lease
			t.Error("stopped under the first lease")
			return -1
		}
		writeSentinel(t, h.r.path, LeaseSentinel{Phase: LeasePhaseWaiting})
		time.Sleep(20 * time.Millisecond) // let the heartbeat see the new wait
		before := h.sampleCount()
		for i := 0; i < 60; i++ { // an hour queued for the second lease
			h.clock.Add(time.Minute)
			time.Sleep(2 * time.Millisecond)
			if ctx.Err() != nil {
				t.Error("stopped while queued for a second lease")
				return -1
			}
		}
		if n := h.sampleCount() - before; n > 1 {
			t.Errorf("sampled %d times during the second wait", n)
		}
		h.acquire(t)
		if !waitSamples(h, ctx, h.sampleCount()+3) {
			t.Error("stopped right after the second acquisition: the wait was counted")
			return -1
		}
		writePassReceipt(t, dir, h.r.path)
		return 0
	}
	if err := Run(context.Background(), h.r.path, h.deps(t, twoLeases)); err != nil {
		t.Fatal(err)
	}
	if m, _ := Load(h.r.path); m.Status != StatusPassed || len(h.argvs) != 1 {
		t.Fatalf("got %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}
}

// A host sleep (a gap of many sample intervals) is not silence: no hang on wake.
func TestHangWatchSleepGapRestartsTheWindow(t *testing.T) {
	h := newHangHarness(t, flatCPU)
	sleeper := func(ctx context.Context, dir string, log io.Writer) int {
		h.acquire(t)
		if !waitSamples(h, ctx, 5) {
			t.Error("stopped before the sleep")
			return -1
		}
		h.clock.Add(2 * time.Hour) // the host slept
		if !waitSamples(h, ctx, h.sampleCount()+3) {
			t.Error("stopped on wake from a host sleep")
			return -1
		}
		writePassReceipt(t, dir, h.r.path)
		return 0
	}
	if err := Run(context.Background(), h.r.path, h.deps(t, sleeper)); err != nil {
		t.Fatal(err)
	}
	if m, _ := Load(h.r.path); m.Status != StatusPassed || len(h.argvs) != 1 {
		t.Fatalf("got %s / %q after %d attempts", m.Status, m.Reason, len(h.argvs))
	}

	// The same at unit level.
	w := newHangWatch(20*time.Minute, time.Minute)
	t0 := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	still := func() (os.FileInfo, error) { return fixedInfo{}, nil }
	flat := func() (map[int]time.Duration, error) { return map[int]time.Duration{1: time.Second}, nil }
	for i := 0; i <= 5; i++ {
		if w.observe(t0.Add(time.Duration(i)*time.Minute), still, flat) {
			t.Fatal("hang before the window")
		}
	}
	wake := t0.Add(3 * time.Hour)
	if w.observe(wake, still, flat) {
		t.Fatal("hang declared on wake from a 3 h gap")
	}
	// The window restarts at the wake: still silent 19 min later, hung at 20.
	for i := 1; i < 20; i++ {
		if w.observe(wake.Add(time.Duration(i)*time.Minute), still, flat) {
			t.Fatalf("hang %d min after the wake, before the window", i)
		}
	}
	if !w.observe(wake.Add(20*time.Minute), still, flat) {
		t.Fatal("a real hang after the wake was never declared")
	}
}

// fixedInfo is an unchanging log file.
type fixedInfo struct{ os.FileInfo }

func (fixedInfo) Size() int64        { return 42 }
func (fixedInfo) ModTime() time.Time { return time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC) }
