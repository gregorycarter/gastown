// Package asyncpreflight runs a polecat's preflight after `gt done` has opened
// its MR (kasb-eel8t.6: submit while preflight runs).
//
// Flow:
//
//  1. `gt done --async-preflight -- <preflight args>` pushes the head, writes a
//     marker <rig>/.runtime/async-preflight/<source>--<head>.json with status
//     "starting", launches a detached runner, and opens the MR with
//     `preflight_receipt: pending` and `preflight_run: <marker path>`.
//  2. The runner (`gt preflight-async run`) re-checks the worktree is clean at
//     the head, runs the preflight in the polecat's own worktree, heartbeats
//     the marker, and finally records passed/failed/error together with a copy
//     of the receipt next to the marker. The polecat's sandbox is not reused
//     while its MR is pending (active_mr blocks slot reuse) and, as a second
//     interlock, slot reuse also refuses a sandbox with a running marker.
//  3. The lander asks `gt mq preflight-gate <rig> <mr>`: pending -> skip the
//     MR this cycle; passed (receipt for the exact head, or carried over to a
//     rebased head whose change has the same patch-id, kasb-7huzb.41) -> land; failed, lost
//     or invalid -> MR blocked + needs-repair with a correction reason, which
//     the existing Kasb same-MR repair sweep re-dispatches to the original
//     worker.
package asyncpreflight

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

// SchemaVersion of the marker file.
const SchemaVersion = 1

// Marker states.
const (
	StatusStarting = "starting" // written by gt done before the runner starts
	StatusRunning  = "running"  // the runner owns the marker and heartbeats it
	StatusPassed   = "passed"   // a passing receipt for the exact head exists
	StatusFailed   = "failed"   // the preflight produced a non-passing receipt
	StatusError    = "error"    // no usable receipt (crash, worktree changed, ...)
)

// Gate states reported to the lander.
const (
	GateNone    = "none"    // the MR was not submitted with an async preflight
	GatePending = "pending" // still running; skip, do not block the queue
	GatePassed  = "passed"  // landable
	GateFailed  = "failed"  // needs-fix
	GateLost    = "lost"    // runner vanished without a result; needs-fix
	GateInvalid = "invalid" // marker missing/mismatched/outside the run dir; needs-fix
	GateMoved   = "moved"   // branch head differs from the proven head; needs-fix
	// GateHung: the preflight was stopped as hung on its run and on its one
	// rerun (failed_hung, hq-n546dg). Environmental, never the worker's code:
	// not landable and not needs-fix. The MR stays as it is for the patrol; a
	// later gt done --async-preflight on the head retires the marker and reruns.
	GateHung = "hung"
)

// GateHungNote is the MR comment and reason prefix for GateHung.
const GateHungNote = "preflight hung twice (environmental); patrol to investigate"

// HungNotedPath records that the gate already commented on an MR about this
// run's hang, so a lander asking every cycle comments once.
func HungNotedPath(markerPath string) string { return sibling(markerPath, ".hung-noted") }

// HeartbeatInterval is how often the runner refreshes heartbeat_at.
const HeartbeatInterval = 30 * time.Second

// HeartbeatFresh is the maximum heartbeat age of a live run. A run is live
// only with a fresh heartbeat AND its runner process (PID plus kernel start
// time, so a reused PID never counts) still present.
const HeartbeatFresh = 3 * time.Minute

// StartGrace is how long a "starting" marker may wait for its runner.
const StartGrace = 3 * time.Minute

// LostAfter is kept for callers: a run older than this without proof of life
// is lost. It equals HeartbeatFresh.
const LostAfter = HeartbeatFresh

// DefaultTimeout bounds one preflight run; on expiry the runner kills the
// preflight and records a failed (timed_out) result. kasb-9oupz.70: it is
// measured from heavy-work lease acquisition when the preflight reports one.
const DefaultTimeout = 2 * time.Hour

// DefaultQueueCap bounds the heavy-work lease wait alone, before the run begins.
// On this cap the runner records lease starvation, never failed_timeout
// (kasb-9oupz.70).
const DefaultQueueCap = 6 * time.Hour

// Lease sentinel phases, written by the preflight command next to the marker so
// the runner can start the run timeout at lease acquisition (kasb-9oupz.70).
const (
	LeasePhaseWaiting  = "waiting"  // the preflight is queued for a heavy-work lease
	LeasePhaseAcquired = "acquired" // the lease is held; the run is under way
)

// LeaseSentinel is the preflight's report of its heavy-work lease state. The
// path is in the environment variable LeaseSentinelEnv when the runner launches
// the preflight; the preflight writes it on entry to and exit from the lease
// wait. A missing sentinel means the preflight does not report its lease (an
// older preflight, or a command that takes no lease): the runner then measures
// the timeout from submission, exactly as before (kasb-9oupz.70).
type LeaseSentinel struct {
	Phase        string  `json:"phase"`
	At           string  `json:"at,omitempty"` // RFC3339Nano; acquisition time when phase is acquired
	QueueSeconds float64 `json:"queue_seconds,omitempty"`
}

// LeaseSentinelEnv names the environment variable the runner sets to the lease
// sentinel path for the preflight to write.
const LeaseSentinelEnv = "GT_ASYNC_PREFLIGHT_LEASE_SENTINEL"

// LeaseSentinelPath is the lease sentinel next to the marker.
func LeaseSentinelPath(markerPath string) string { return sibling(markerPath, ".lease") }

// ReadLeaseSentinel reads the lease sentinel, or (nil, nil) when none exists.
func ReadLeaseSentinel(markerPath string) (*LeaseSentinel, error) {
	raw, err := os.ReadFile(LeaseSentinelPath(markerPath))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var s LeaseSentinel
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// StaleAfter is the age after which finished or dead markers are pruned.
const StaleAfter = 7 * 24 * time.Hour

// Marker is the durable record of one async preflight run.
type Marker struct {
	SchemaVersion int      `json:"schema_version"`
	Rig           string   `json:"rig"`
	Source        string   `json:"source_bead_id"`
	Branch        string   `json:"branch"`
	Head          string   `json:"head_sha"`
	Worktree      string   `json:"worktree"`
	Command       []string `json:"command"`
	ReceiptPath   string   `json:"receipt_path"`
	ReceiptCopy   string   `json:"receipt_copy"`
	Log           string   `json:"log"`
	Status        string   `json:"status"`
	PID           int      `json:"pid,omitempty"`
	PIDStart      string   `json:"pid_start,omitempty"` // kernel start time of PID
	TimeoutSecs   int      `json:"timeout_seconds,omitempty"`
	QueueCapSecs  int      `json:"queue_cap_seconds,omitempty"` // generous cap on the lease wait (kasb-9oupz.70)
	CreatedAt     string   `json:"created_at"`
	StartedAt     string   `json:"started_at,omitempty"`
	HeartbeatAt   string   `json:"heartbeat_at,omitempty"`
	FinishedAt    string   `json:"finished_at,omitempty"`
	ExitCode      *int     `json:"exit_code,omitempty"`
	ReceiptStatus string   `json:"receipt_status,omitempty"`
	Reason        string   `json:"reason,omitempty"`
	// RecheckedEnvironment is the infrastructure death that made the runner
	// rerun this head once with --recheck-environment (hq-y1q7ew).
	RecheckedEnvironment string `json:"rechecked_environment,omitempty"`
	// LeaseAcquiredAt is when the preflight acquired its heavy-work lease, as the
	// runner learned from the lease sentinel. When set, the hard run timeout is
	// measured from here, not from StartedAt (kasb-9oupz.70).
	LeaseAcquiredAt string `json:"lease_acquired_at,omitempty"`
	// LeaseWaiting is true while the preflight has started but is still waiting
	// for a heavy-work lease; the run is then bounded by the queue cap, not the
	// run timeout (kasb-9oupz.70).
	LeaseWaiting bool `json:"lease_waiting,omitempty"`
	// HangWindowSecs is how long the run may show neither log growth nor CPU
	// in its process tree before the runner stops it as hung (hq-n546dg).
	// 0 is DefaultHangWindow; negative turns hang detection off.
	HangWindowSecs int `json:"hang_window_seconds,omitempty"`
	// RebaseRecord is gt done's rebase of this head onto its target before the
	// push (hq-57ol36): rebased, rebased_from, rebased_onto, rebase_behind,
	// rebase_skipped_reason. Absent on older markers.
	RebaseRecord
}

var (
	shaRe    = regexp.MustCompile(`^[0-9a-f]{40}$`)
	sourceRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
)

// Dir is the run directory of a rig.
func Dir(rigPath string) string { return filepath.Join(rigPath, ".runtime", "async-preflight") }

// MarkerPath returns the marker path for (source, head).
func MarkerPath(rigPath, source, head string) (string, error) {
	if !sourceRe.MatchString(source) || !shaRe.MatchString(head) {
		return "", fmt.Errorf("invalid source %q or head %q", source, head)
	}
	return filepath.Join(Dir(rigPath), source+"--"+head+".json"), nil
}

func sibling(markerPath, suffix string) string {
	return strings.TrimSuffix(markerPath, ".json") + suffix
}

// LogPath is the runner log next to the marker.
func LogPath(markerPath string) string { return sibling(markerPath, ".log") }

// ReceiptCopyPath is where the runner keeps a copy of the final receipt.
func ReceiptCopyPath(markerPath string) string { return sibling(markerPath, ".receipt.json") }

// ReceiptRelPath is the receipt the preflight writes inside the worktree.
func ReceiptRelPath(head string) string {
	return filepath.Join(".delivery", "preflight-receipts", "async-"+head[:12]+".json")
}

// Load reads a marker.
func Load(path string) (*Marker, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Marker
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("marker %s: %w", path, err)
	}
	if m.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("marker %s: unsupported schema %d", path, m.SchemaVersion)
	}
	return &m, nil
}

// Save writes a marker atomically.
func Save(path string, m *Marker) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".marker-*.tmp")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(append(raw, '\n')); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Create writes a new marker, refusing to replace an existing one.
func Create(path string, m *Marker) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_ = f.Close()
	return Save(path, m)
}

// Receipt is the subset of the kasb preflight receipt the gate checks.
type Receipt struct {
	Head   string `json:"head_sha"`
	Source string `json:"source_bead_id"`
	Status string `json:"status"`
	Stage  string `json:"stage"`
}

// Passing reports whether a receipt status admits a submission. passed_light
// (the pre-staging stage) never does.
func Passing(status string) bool { return status == "passed" || status == "passed_non_behavioral" }

// ReadReceipt parses a receipt file.
func ReadReceipt(path string) (*Receipt, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var r Receipt
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("receipt %s: %w", path, err)
	}
	return &r, nil
}

// ProcessStartTime returns the kernel start time of pid ("" if absent).
// Replaced in tests.
var ProcessStartTime = processStartTime

// Timeout returns the run's hard timeout.
func (m *Marker) Timeout() time.Duration {
	if m == nil || m.TimeoutSecs <= 0 {
		return DefaultTimeout
	}
	return time.Duration(m.TimeoutSecs) * time.Second
}

// QueueCap returns the generous cap on the heavy-work lease wait (kasb-9oupz.70).
func (m *Marker) QueueCap() time.Duration {
	if m == nil || m.QueueCapSecs <= 0 {
		return DefaultQueueCap
	}
	return time.Duration(m.QueueCapSecs) * time.Second
}

func age(stamp string, now time.Time) (time.Duration, bool) {
	t, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return 0, false
	}
	return now.Sub(t), true
}

// runnerPresent reports whether the marker's runner process still exists:
// same PID and same kernel start time (a reused PID has another).
func runnerPresent(m *Marker) bool {
	if m == nil || m.PID <= 0 || m.PIDStart == "" {
		return false
	}
	return ProcessStartTime(m.PID) == m.PIDStart
}

// Live reports whether a marker still represents a run in progress:
//   - starting: created less than StartGrace ago (runner not yet claimed it);
//   - running: heartbeat younger than HeartbeatFresh, the runner process
//     present with its recorded start time, and not past its hard timeout
//     (plus StartGrace for the runner to record the expiry).
func Live(m *Marker, now time.Time) bool {
	if m == nil {
		return false
	}
	switch m.Status {
	case StatusStarting:
		a, ok := age(m.CreatedAt, now)
		return ok && a < StartGrace
	case StatusRunning:
		hb, ok := age(m.HeartbeatAt, now)
		if !ok || hb >= HeartbeatFresh || !runnerPresent(m) {
			return false
		}
		// kasb-9oupz.70: the hard timeout runs from lease acquisition; while the
		// preflight is still waiting for a lease the run is bounded by the
		// generous queue cap instead. With neither signal (an older preflight)
		// the timeout runs from StartedAt, exactly as before.
		base, limit := m.StartedAt, m.Timeout()
		switch {
		case m.LeaseAcquiredAt != "":
			base, limit = m.LeaseAcquiredAt, m.Timeout()
		case m.LeaseWaiting:
			base, limit = m.StartedAt, m.QueueCap()
		}
		if elapsed, ok := age(base, now); ok && elapsed > limit+StartGrace {
			return false
		}
		return true
	}
	return false
}

// Stop sends SIGTERM to a run's runner when it is still the recorded process
// (PID and start time match). The runner then kills the preflight's process
// group and records an error. Returns whether a signal was sent.
func Stop(markerPath string, m *Marker) bool {
	return StopWithReason(markerPath, m, "")
}

// StopWithReason is Stop with a reason recorded in the stop-request sidecar
// and the run log (for example "mr-missing", hq-plvxni).
func StopWithReason(markerPath string, m *Marker, reason string) bool {
	if m == nil || (m.Status != StatusRunning && m.Status != StatusStarting) || !runnerPresent(m) {
		return false
	}
	// hq-y1q7ew: mark the stop as gt's own, so the runner does not rerun.
	writeStopRequest(markerPath, reason)
	if reason != "" && m.Log != "" {
		if f, err := os.OpenFile(m.Log, os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			fmt.Fprintf(f, "%s gt asked the runner (pid %d) to stop: %s\n", time.Now().UTC().Format(time.RFC3339Nano), m.PID, reason)
			_ = f.Close()
		}
	}
	return killProcess(m.PID, syscall.SIGTERM) == nil
}

// writeStopRequest writes the stop-request sidecar: a timestamp and, when
// given, the reason ("hung", "mr-missing").
func writeStopRequest(markerPath, reason string) {
	line := time.Now().UTC().Format(time.RFC3339Nano)
	if reason != "" {
		line += " " + reason
	}
	_ = os.WriteFile(StopRequestPath(markerPath), []byte(line+"\n"), 0o644)
}

// StopRequestReason returns the reason recorded in a marker's stop-request
// sidecar ("" when there is none or it has no reason).
func StopRequestReason(markerPath string) string {
	raw, err := os.ReadFile(StopRequestPath(markerPath))
	if err != nil {
		return ""
	}
	_, reason, _ := strings.Cut(strings.TrimSpace(string(raw)), " ")
	return strings.TrimSpace(reason)
}

// killProcess is syscall.Kill; tests replace it.
var killProcess = syscall.Kill

// GateResult is the lander-facing verdict.
type GateResult struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
	Marker string `json:"marker,omitempty"`
	Log    string `json:"log,omitempty"`
	// Carried is set when a passed receipt was carried over to an identical
	// rebased change (kasb-7huzb.41).
	Carried *CarryOver `json:"carried_over,omitempty"`
	// Run is the loaded marker, when there is one (not serialized).
	Run *Marker `json:"-"`
}

// Landable reports whether the lander may land the MR now.
func (g GateResult) Landable() bool { return g.State == GateNone || g.State == GatePassed }

// NeedsFix reports whether the MR must go back to its worker.
func (g GateResult) NeedsFix() bool {
	switch g.State {
	case GateFailed, GateLost, GateInvalid, GateMoved:
		return true
	}
	return false
}

// MRFields are the MR description fields the gate needs.
type MRFields struct {
	Source     string
	CommitSHA  string
	RunPath    string // preflight_run
	ReceiptTag string // preflight_receipt
	Target     string // target (default main)
	// Rebase is gt done's rebase record (hq-57ol36); zero on older MRs.
	Rebase RebaseRecord
}

// ParseMRFields extracts the async preflight fields from an MR description.
func ParseMRFields(description string) MRFields {
	var f MRFields
	for _, line := range strings.Split(description, "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		k := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "-", "_")
		if f.Rebase.parseRebaseField(k, value) {
			continue
		}
		switch k {
		case "source_issue":
			f.Source = value
		case "commit_sha":
			f.CommitSHA = value
		case "preflight_run":
			f.RunPath = value
		case "preflight_receipt":
			f.ReceiptTag = value
		case "target":
			f.Target = value
		}
	}
	return f
}

// DescriptionFields returns the MR description lines for a marker.
func DescriptionFields(markerPath string) string {
	return "\npreflight_receipt: pending\npreflight_run: " + markerPath
}

// WithDescriptionFields returns description with exactly one pair of async
// preflight fields for markerPath (replacing any earlier pair).
func WithDescriptionFields(description, markerPath string) string {
	var kept []string
	for _, line := range strings.Split(description, "\n") {
		key, _, ok := strings.Cut(line, ":")
		k := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "-", "_")
		if ok && (k == "preflight_run" || k == "preflight_receipt") {
			continue
		}
		kept = append(kept, line)
	}
	return strings.TrimRight(strings.Join(kept, "\n"), "\n") + DescriptionFields(markerPath)
}

// within reports whether path resolves inside dir (symlinks resolved).
func within(dir, path string) bool {
	if !filepath.IsAbs(path) {
		return false
	}
	rd, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return false
	}
	rp, err := filepath.EvalSymlinks(path)
	if err != nil {
		// A missing file: resolve its directory instead.
		parent, perr := filepath.EvalSymlinks(filepath.Dir(path))
		if perr != nil {
			return false
		}
		rp = filepath.Join(parent, filepath.Base(path))
	}
	rel, err := filepath.Rel(rd, rp)
	return err == nil && rel != "." && !strings.HasPrefix(rel, "..") && !strings.Contains(rel, string(filepath.Separator))
}

// Evaluate decides the gate state of an MR. branchHead, when non-empty, is the
// current remote branch head the lander would land.
//
// An MR without a preflight_run line is still gated when a marker exists for
// its exact source and head (the binding may have failed to reach the MR).
func Evaluate(rigPath string, f MRFields, branchHead string, now time.Time) GateResult {
	if f.RunPath == "" {
		if p, err := MarkerPath(rigPath, f.Source, f.CommitSHA); err == nil {
			if _, statErr := os.Stat(p); statErr == nil {
				f.RunPath = p
			}
		}
	}
	if f.RunPath == "" {
		return GateResult{State: GateNone, Reason: "not an async-preflight submission"}
	}
	res := GateResult{Marker: f.RunPath}
	if !within(Dir(rigPath), f.RunPath) {
		res.State, res.Reason = GateInvalid, fmt.Sprintf("preflight_run %s is outside %s", f.RunPath, Dir(rigPath))
		return res
	}
	m, err := Load(f.RunPath)
	if err != nil {
		res.State, res.Reason = GateInvalid, fmt.Sprintf("async preflight marker unreadable: %v", err)
		return res
	}
	res.Log, res.Run = m.Log, m
	if m.Source != f.Source || m.Head != f.CommitSHA || !shaRe.MatchString(m.Head) {
		res.State, res.Reason = GateInvalid, fmt.Sprintf("marker binds %s@%s but the MR is %s@%s", m.Source, short(m.Head), f.Source, short(f.CommitSHA))
		if m.Source == f.Source && shaRe.MatchString(m.Head) && shaRe.MatchString(f.CommitSHA) {
			co, r, why := carryOver(rigPath, f, m, f.CommitSHA, branchHead)
			if co != nil {
				return carriedResult(res, co, r, m)
			}
			res.Reason += "; receipt not carried over: " + why
		}
		return res
	}
	if branchHead != "" && branchHead != m.Head {
		res.State, res.Reason = GateMoved, fmt.Sprintf("branch head %s is not the async-preflighted head %s; push no new commits after gt done --async-preflight, or rerun the preflight on the new head and resubmit the same MR", short(branchHead), short(m.Head))
		if shaRe.MatchString(branchHead) {
			co, r, why := carryOver(rigPath, f, m, branchHead, branchHead)
			if co != nil {
				return carriedResult(res, co, r, m)
			}
			res.Reason += "; receipt not carried over: " + why
		}
		return res
	}
	switch m.Status {
	case StatusStarting, StatusRunning:
		if Live(m, now) {
			res.State, res.Reason = GatePending, fmt.Sprintf("preflight running for %s since %s (pid %d)", short(m.Head), firstNonEmpty(m.StartedAt, m.CreatedAt), m.PID)
			return res
		}
		res.State, res.Reason = GateLost, fmt.Sprintf("async preflight for %s has no live runner (pid %d gone, reused or hung; last heartbeat %s; timeout %s); log %s", short(m.Head), m.PID, firstNonEmpty(m.HeartbeatAt, m.CreatedAt), m.Timeout(), m.Log)
		return res
	case StatusPassed:
		r, why := passedReceipt(m)
		if r == nil {
			res.State, res.Reason = GateInvalid, why
			return res
		}
		res.State, res.Reason = GatePassed, fmt.Sprintf("preflight %s for %s (receipt %s)", r.Status, short(m.Head), m.ReceiptCopy)
		return res
	case StatusFailed, StatusError:
		if m.ReceiptStatus == ReceiptHung {
			res.State = GateHung
			res.Reason = fmt.Sprintf("%s: %s; log %s", GateHungNote, firstNonEmpty(m.Reason, "see log"), m.Log)
			return res
		}
		res.State = GateFailed
		res.Reason = fmt.Sprintf("async preflight %s for %s: %s; log %s", firstNonEmpty(m.ReceiptStatus, m.Status), short(m.Head), firstNonEmpty(m.Reason, "see log"), m.Log)
		return res
	default:
		res.State, res.Reason = GateInvalid, fmt.Sprintf("unknown marker status %q", m.Status)
		return res
	}
}

// RunningForWorktree returns a non-empty reason when a live async preflight
// is using worktree. Used to refuse sandbox reuse while it runs.
func RunningForWorktree(rigPath, worktree string, now time.Time) string {
	files, _ := filepath.Glob(filepath.Join(Dir(rigPath), "*.json"))
	want := filepath.Clean(worktree)
	for _, p := range files {
		if strings.HasSuffix(p, ".receipt.json") {
			continue
		}
		m, err := Load(p)
		if err != nil || filepath.Clean(m.Worktree) != want {
			continue
		}
		if Live(m, now) {
			return fmt.Sprintf("async-preflight running for %s@%s (pid %d)", m.Source, short(m.Head), m.PID)
		}
	}
	return ""
}

func short(sha string) string {
	if len(sha) > 9 {
		return sha[:9]
	}
	return sha
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// StopForWorktree stops every async preflight whose marker names a worktree at
// or below root, and waits up to wait for their runners to exit (kasb-5ds2w: a
// preflight that outlives its worktree writes its receipt into the deleted path
// and recreates a .git-less skeleton):
//   - a starting run is saved as error ("stopped before start"); the runner
//     refuses any marker that is no longer starting;
//   - a running run whose runner (PID plus kernel start time) is present, even
//     with a stale heartbeat, gets the stop request and SIGTERM;
//   - markers are re-read on every pass, so a runner that claimed a marker just
//     before it was marked stopped is still signalled; after converting a
//     starting run the loop keeps watching for stopStartingGrace.
//
// It returns what it stopped, and an error if a runner is still alive at the
// deadline, so the caller refuses to remove the worktree.
func StopForWorktree(rigPath, root string, wait time.Duration) ([]string, error) {
	return stopForWorktree(rigPath, root, wait, "polecat worktree being removed", "")
}

// StopForWorktreeWithReason is StopForWorktree for a caller that is not
// removing the worktree (hq-57ol36: gt done rebasing it). reason replaces
// "polecat worktree being removed" on a starting run and is recorded in a
// running run's stop-request sidecar and log.
func StopForWorktreeWithReason(rigPath, root string, wait time.Duration, reason string) ([]string, error) {
	return stopForWorktree(rigPath, root, wait, reason, reason)
}

func stopForWorktree(rigPath, root string, wait time.Duration, startingReason, stopReason string) ([]string, error) {
	start := time.Now()
	deadline := start.Add(wait)
	minUntil := start
	var stopped []string
	signalled := map[int]bool{}
	for {
		files, _ := filepath.Glob(filepath.Join(Dir(rigPath), "*.json"))
		alive := 0
		for _, p := range files {
			if strings.HasSuffix(p, ".receipt.json") {
				continue
			}
			m, err := Load(p)
			if err != nil || !pathWithin(root, m.Worktree) {
				continue
			}
			switch m.Status {
			case StatusStarting:
				m.Status = StatusError
				m.Reason = "stopped before start: " + startingReason
				if Save(p, m) == nil {
					stopped = append(stopped, fmt.Sprintf("%s@%s (not started)", m.Source, short(m.Head)))
					if t := time.Now().Add(stopStartingGrace); t.After(minUntil) {
						minUntil = t
					}
				}
			case StatusRunning:
				if !runnerPresent(m) {
					continue
				}
				alive++
				if !signalled[m.PID] {
					if stopReason == "" {
						_ = os.WriteFile(StopRequestPath(p), []byte(time.Now().UTC().Format(time.RFC3339Nano)+"\n"), 0o644)
					} else {
						writeStopRequest(p, stopReason)
						if m.Log != "" {
							if f, err := os.OpenFile(m.Log, os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
								fmt.Fprintf(f, "%s gt asked the runner (pid %d) to stop: %s\n", time.Now().UTC().Format(time.RFC3339Nano), m.PID, stopReason)
								_ = f.Close()
							}
						}
					}
					if killProcess(m.PID, syscall.SIGTERM) == nil {
						signalled[m.PID] = true
						stopped = append(stopped, fmt.Sprintf("%s@%s (pid %d)", m.Source, short(m.Head), m.PID))
					}
				}
			}
		}
		now := time.Now()
		if alive == 0 && !now.Before(minUntil) {
			return stopped, nil
		}
		if !now.Before(deadline) {
			if alive == 0 {
				return stopped, nil
			}
			return stopped, fmt.Errorf("%d async preflight runner(s) for %s still alive after %s", alive, root, wait)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// stopStartingGrace: how long StopForWorktree keeps watching after it marks a
// starting run stopped, for a runner that loaded the marker just before.
var stopStartingGrace = 3 * time.Second
