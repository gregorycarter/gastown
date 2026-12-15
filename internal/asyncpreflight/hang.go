package asyncpreflight

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Hang detection (hq-n546dg). A preflight whose log has not grown AND whose
// process tree has burned no CPU for the hang window is hung: the runner stops
// it through the same process-tree kill a stop uses, records it as
// environmental (failed_hung, never a test failure) and reruns it once on the
// same head. A second hang leaves the marker failed_hung for the patrol.
//
// Detection is armed only when the attempt's lease sentinel (kasb-9oupz.70)
// reports "acquired"; without a sentinel there is none, and a later "waiting"
// pauses it, so time queued for a lease never counts. A quiet run that burns
// CPU (a long test) is never stopped, a sample that cannot be taken counts as
// progress, and a sampling gap (host sleep) restarts the window, so a hang is
// only ever declared on positive evidence.

// ReceiptHung is the receipt status recorded when a preflight was stopped as
// hung. It is environmental, never a test failure.
const ReceiptHung = "failed_hung"

// StopReasonHung is the stop-request reason the runner writes for a hang.
const StopReasonHung = "hung"

// DefaultHangWindow is how long a run may show neither log growth nor CPU in
// its process tree before it is stopped as hung. Above pytest-timeout (900 s)
// with margin, so a single timed-out test reports itself first.
const DefaultHangWindow = 20 * time.Minute

// hangGapFactor: a gap of more than this many sample intervals since the last
// sample (host sleep, a stalled heartbeat) restarts the window instead of
// counting the gap as silence.
const hangGapFactor = 3

// HangSampleInterval is how often the runner samples the log and tree CPU.
const HangSampleInterval = 60 * time.Second

// HangCPUThreshold is the tree CPU a sample interval must exceed to count as
// progress. Idle processes accrue a few milliseconds; a working test accrues
// seconds.
const HangCPUThreshold = time.Second

var errHung = errors.New("no log output and no CPU in the process tree for the hang window")

// HangWindow returns the run's hang window; zero means hang detection is off.
func (m *Marker) HangWindow() time.Duration {
	switch {
	case m == nil || m.HangWindowSecs == 0:
		return DefaultHangWindow
	case m.HangWindowSecs < 0:
		return 0
	}
	return time.Duration(m.HangWindowSecs) * time.Second
}

// hangWatch tracks the last time a run showed progress.
type hangWatch struct {
	window, every time.Duration

	started      bool
	lastSample   time.Time
	lastProgress time.Time

	logOK   bool
	logSize int64
	logMod  time.Time

	cpuOK bool
	cpu   map[int]time.Duration
}

func newHangWatch(window, every time.Duration) *hangWatch {
	return &hangWatch{window: window, every: every}
}

// reset restarts the window: the next observe takes a fresh baseline.
func (h *hangWatch) reset() {
	*h = hangWatch{window: h.window, every: h.every}
}

// observe samples when a sample is due and reports whether the run is hung:
// no log growth AND no tree CPU above HangCPUThreshold for the whole window.
// A sampling error counts as progress.
func (h *hangWatch) observe(now time.Time, statLog func() (os.FileInfo, error), treeCPU func() (map[int]time.Duration, error)) bool {
	if !h.started {
		h.started, h.lastSample, h.lastProgress = true, now, now
		h.sampleLog(statLog)
		h.sampleCPU(treeCPU)
		return false
	}
	if now.Sub(h.lastSample) < h.every {
		return false
	}
	if now.Sub(h.lastSample) > hangGapFactor*h.every {
		// The host slept or the heartbeat stalled: the gap is not evidence of
		// silence. Take a fresh baseline.
		h.reset()
		return h.observe(now, statLog, treeCPU)
	}
	h.lastSample = now
	logMoved := h.sampleLog(statLog)
	cpuMoved := h.sampleCPU(treeCPU)
	if logMoved || cpuMoved {
		h.lastProgress = now
		return false
	}
	return now.Sub(h.lastProgress) >= h.window
}

// quietSample reports whether now was a sample that showed no progress.
func (h *hangWatch) quietSample(now time.Time) bool {
	return h.started && h.lastSample.Equal(now) && now.After(h.lastProgress)
}

// quietFor is how long the run has shown no progress.
func (h *hangWatch) quietFor(now time.Time) time.Duration {
	if !h.started {
		return 0
	}
	return now.Sub(h.lastProgress)
}

func (h *hangWatch) sampleLog(statLog func() (os.FileInfo, error)) bool {
	fi, err := statLog()
	if err != nil {
		h.logOK = false
		return true
	}
	moved := !h.logOK || fi.Size() != h.logSize || !fi.ModTime().Equal(h.logMod)
	h.logOK, h.logSize, h.logMod = true, fi.Size(), fi.ModTime()
	return moved
}

func (h *hangWatch) sampleCPU(treeCPU func() (map[int]time.Duration, error)) bool {
	cur, err := treeCPU()
	if err != nil || cur == nil {
		h.cpuOK, h.cpu = false, nil
		return true
	}
	moved := !h.cpuOK || cpuAdvance(h.cpu, cur) > HangCPUThreshold
	h.cpuOK, h.cpu = true, cur
	return moved
}

// cpuAdvance is the CPU the tree burned between two samples: the growth of
// every process present in both, plus all of a process that is new. A process
// that exited took its CPU with it; that is not negative progress.
func cpuAdvance(prev, cur map[int]time.Duration) time.Duration {
	var total time.Duration
	for pid, c := range cur {
		if p, ok := prev[pid]; ok {
			if c > p {
				total += c - p
			}
			continue
		}
		total += c
	}
	return total
}

// DescendantCPU returns the accumulated CPU time (user+system) of every
// process below rootPid, keyed by pid; rootPid itself is excluded. It reads
// `ps -axo pid=,ppid=,time=`, which works on macOS and Linux alike. Processes
// that left the tree (reparented to init, e.g. docker containers) are not seen;
// the log is the evidence for those.
func DescendantCPU(rootPid int) (map[int]time.Duration, error) {
	out, err := exec.Command("ps", "-axo", "pid=,ppid=,time=").Output()
	if err != nil {
		return nil, err
	}
	children := map[int][]int{}
	cpu := map[int]time.Duration{}
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		pid, e1 := strconv.Atoi(f[0])
		pp, e2 := strconv.Atoi(f[1])
		t, e3 := parsePSTime(f[2])
		if e1 != nil || e2 != nil || e3 != nil {
			continue
		}
		children[pp] = append(children[pp], pid)
		cpu[pid] = t
	}
	if len(cpu) == 0 {
		return nil, fmt.Errorf("ps reported no processes")
	}
	res := map[int]time.Duration{}
	seen := map[int]bool{rootPid: true}
	queue := []int{rootPid}
	for len(queue) > 0 {
		p := queue[0]
		queue = queue[1:]
		for _, c := range children[p] {
			if seen[c] {
				continue
			}
			seen[c] = true
			res[c] = cpu[c]
			queue = append(queue, c)
		}
	}
	return res, nil
}

// parsePSTime parses ps's cumulative CPU time: "[DD-]HH:MM:SS" (Linux procps)
// or "MM:SS.cc" (macOS, minutes may exceed 59), read right to left.
func parsePSTime(s string) (time.Duration, error) {
	days := 0
	if d, rest, ok := strings.Cut(s, "-"); ok {
		n, err := strconv.Atoi(d)
		if err != nil {
			return 0, fmt.Errorf("ps time %q: %w", s, err)
		}
		days, s = n, rest
	}
	parts := strings.Split(s, ":")
	if len(parts) < 1 || len(parts) > 3 {
		return 0, fmt.Errorf("ps time %q", s)
	}
	secs, err := strconv.ParseFloat(parts[len(parts)-1], 64)
	if err != nil {
		return 0, fmt.Errorf("ps time %q: %w", s, err)
	}
	mult := 60.0
	for i := len(parts) - 2; i >= 0; i-- {
		n, err := strconv.Atoi(parts[i])
		if err != nil {
			return 0, fmt.Errorf("ps time %q: %w", s, err)
		}
		secs += float64(n) * mult
		mult *= 60
	}
	secs += float64(days) * 86400
	return time.Duration(secs * float64(time.Second)), nil
}
