package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/asyncpreflight"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
	"github.com/steveyegge/gastown/internal/style"
	"github.com/steveyegge/gastown/internal/workspace"
)

// kasb-eel8t.6: submit while the preflight runs. See package asyncpreflight
// for the flow. Everything here is inert unless a rig sets
// delivery.submit_while_preflight=true and a polecat passes --async-preflight.

// Exit codes of `gt mq preflight-gate`.
const (
	preflightGateExitPending  = 10
	preflightGateExitNeedsFix = 11
	// preflightGateExitHung: hung twice (failed_hung, environmental). Not 10:
	// the lander's land rush passes a pending MR; a hung MR must never land
	// unproven. Any code other than 0/10/11 is a fail-closed skip there.
	preflightGateExitHung = 12
)

var (
	asyncPreflightMarker string
	asyncPreflightDetach bool

	preflightGateApply      bool
	preflightGateBranchHead string
	preflightGateJSON       bool
)

var preflightAsyncCmd = &cobra.Command{
	Use:    "preflight-async",
	Short:  "Detached preflight runner for gt done --async-preflight (internal)",
	Hidden: true,
}

var preflightAsyncRunCmd = &cobra.Command{
	Use:   "run --marker <path>",
	Short: "Run the preflight recorded in an async-preflight marker",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if asyncPreflightMarker == "" {
			return fmt.Errorf("--marker is required")
		}
		scrubAsyncPreflightEnv()
		if asyncPreflightDetach {
			return spawnDetachedAsyncPreflight(asyncPreflightMarker)
		}
		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
		defer stop()
		return asyncpreflight.Run(ctx, asyncPreflightMarker, asyncpreflight.DefaultRunDeps())
	},
}

// asyncPreflightScrubbedEnv are polecat-session settings that must not reach the
// detached preflight. KASB_TEST_SLOT_MAX_WAIT (hq-c62gxo) bounds a polecat's own
// wait for a host test slot and then says "submit with gt done --async-preflight";
// the async preflight IS that submission, so it waits for its slot as long as it
// takes instead of failing after the polecat's bound.
var asyncPreflightScrubbedEnv = []string{"KASB_TEST_SLOT_MAX_WAIT"}

// asyncPreflightTestSlotsEnv caps the host test slots a detached preflight may
// take (hq-0lt7eh). Every Kasb slot acquirer tries slot-0..slot-(KASB_TEST_SLOTS-1),
// so a preflight limited to 3 of 4 leaves slot-3 to the polecats' focused runs.
// The pool itself does not grow. Unset, invalid, or not below KASB_TEST_SLOTS:
// nothing changes.
const asyncPreflightTestSlotsEnv = "KASB_ASYNC_PREFLIGHT_TEST_SLOTS"

// scrubAsyncPreflightEnv removes them from this process, so every child the
// runner starts (preflight, its pytest stages) inherits the unbounded wait and
// the preflight's own slot cap.
func scrubAsyncPreflightEnv() {
	for _, key := range asyncPreflightScrubbedEnv {
		_ = os.Unsetenv(key)
	}
	limit, err := strconv.Atoi(strings.TrimSpace(os.Getenv(asyncPreflightTestSlotsEnv)))
	if err != nil || limit < 1 {
		return
	}
	// 0 disables the pool and must stay 0; an unset or unreadable total is left
	// to the acquirers' own default and checks.
	total, err := strconv.Atoi(strings.TrimSpace(os.Getenv("KASB_TEST_SLOTS")))
	if err != nil || total <= limit {
		return
	}
	_ = os.Setenv("KASB_TEST_SLOTS", strconv.Itoa(limit))
}

var mqPreflightGateCmd = &cobra.Command{
	Use:   "preflight-gate <rig> <mr-id>",
	Short: "Report whether an async-preflight MR may land (exit 0 land, 10 pending, 11 needs fix)",
	Long: `Report the async preflight state of a merge request (kasb-eel8t.6).

  none     the MR was submitted without --async-preflight: land as before (exit 0)
  passed   a passing receipt for the exact submitted head exists, or a passing
           receipt for an earlier head of the same source whose change is
           identical: git patch-id --verbatim and the changed-path set of
           merge-base(origin/<target>, head)..head are equal (kasb-7huzb.41).
           With --apply the carry-over is recorded on the MR
           (preflight_receipt_carried_from/_to/_patch_id) (exit 0)
  pending  the preflight is still running: skip this MR, do not block (exit 10)
  hung     the preflight hung on its run and its one rerun (failed_hung):
           environmental, not the worker's code. Not landable, never
           needs-repair; with --apply a comment is added once for the patrol
           (exit 12)
  failed   / lost / invalid / moved: not landable (exit 11); with --apply the MR
           is set blocked + needs-repair with a correction_reason, which the
           Kasb same-MR repair sweep returns to the original worker.

Pass --branch-head with the remote branch head the lander would land; a head
other than the preflighted one is "moved".`,
	Args: cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		town, err := workspace.FindFromCwdOrError()
		if err != nil {
			return err
		}
		rigName, mrID := args[0], args[1]
		b := mqResumeBeads(town, rigName)
		root := filepath.Join(town, rigName, "mayor", "rig")
		beadsDir := beads.ResolveBeadsDir(filepath.Join(town, rigName))
		deps := preflightGateDeps{
			show: b.Show,
			block: func(id, reason string) error {
				return BdCmd("update", id, "--if-status=open", "--status=blocked", "--add-label=needs-repair",
					"--set-metadata=correction_reason="+reason).Dir(root).WithBeadsDir(beadsDir).WithAutoCommit().Run()
			},
			comment: b.AddComment,
			update: func(id, desc string) error {
				return b.Update(id, beads.UpdateOptions{Description: &desc})
			},
			now: time.Now,
		}
		res, applied, err := runPreflightGate(filepath.Join(town, rigName), mrID, preflightGateBranchHead, preflightGateApply, deps)
		if err != nil {
			return err
		}
		if preflightGateJSON {
			out, _ := json.Marshal(struct {
				asyncpreflight.GateResult
				Applied bool `json:"applied"`
			}{res, applied})
			fmt.Fprintln(cmd.OutOrStdout(), string(out))
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\n", res.State, res.Reason)
		}
		switch {
		case res.Landable():
			return nil
		case res.State == asyncpreflight.GatePending:
			return NewSilentExit(preflightGateExitPending)
		case res.State == asyncpreflight.GateHung:
			return NewSilentExit(preflightGateExitHung)
		default:
			return NewSilentExit(preflightGateExitNeedsFix)
		}
	},
}

func init() {
	preflightAsyncRunCmd.Flags().StringVar(&asyncPreflightMarker, "marker", "", "async preflight marker path")
	preflightAsyncRunCmd.Flags().BoolVar(&asyncPreflightDetach, "detach", false, "start the runner in its own session and return")
	preflightAsyncCmd.AddCommand(preflightAsyncRunCmd)
	rootCmd.AddCommand(preflightAsyncCmd)

	mqPreflightGateCmd.Flags().BoolVar(&preflightGateApply, "apply", false, "on failed/lost/invalid/moved: set the open MR blocked + needs-repair with a correction reason")
	mqPreflightGateCmd.Flags().StringVar(&preflightGateBranchHead, "branch-head", "", "remote branch head the lander would land")
	mqPreflightGateCmd.Flags().BoolVar(&preflightGateJSON, "json", false, "JSON output")
	mqCmd.AddCommand(mqPreflightGateCmd)
	mqCmd.AddCommand(mqPreflightPruneCmd)
}

var mqPreflightPruneCmd = &cobra.Command{
	Use:   "preflight-prune <rig>",
	Short: "Prune async-preflight markers older than 7 days or whose MR closed; stop superseded runners",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		town, err := workspace.FindFromCwdOrError()
		if err != nil {
			return err
		}
		b := mqResumeBeads(town, args[0])
		res := asyncpreflight.PruneWithSourceCheck(filepath.Join(town, args[0]), time.Now(), mrStateFromBeads(b.Show), sourceReadableFromBeads(b.Show))
		printPreflightPrune(cmd.OutOrStdout(), res)
		return nil
	},
}

// printPreflightPrune reports a prune pass; a stop for a purged MR carries the
// mr-missing reason, and a pass whose MRs all came back missing says so
// (hq-plvxni).
func printPreflightPrune(out io.Writer, res asyncpreflight.PruneResult) {
	if res.MissingMRsIgnored > 0 {
		fmt.Fprintf(out, "skipped\t%s: all %d markers' MRs came back not-found; treated as a lookup or routing failure, nothing stopped\n",
			asyncpreflight.PruneReasonMRMissing, res.MissingMRsIgnored)
	}
	for _, p := range res.Stopped {
		if reason := res.StopReasons[p]; reason != "" {
			fmt.Fprintf(out, "stopped\t%s\t%s\n", p, reason)
			continue
		}
		fmt.Fprintf(out, "stopped\t%s\n", p)
	}
	for _, p := range res.Removed {
		fmt.Fprintf(out, "removed\t%s\n", p)
	}
}

// sourceReadableFromBeads is prune's positive control for a missing MR
// (hq-plvxni review): the marker's source bead must read, from the same rig
// client, right after the MR's not-found. Any error or mismatch is false.
func sourceReadableFromBeads(show func(string) (*beads.Issue, error)) func(string) bool {
	return func(id string) bool {
		issue, err := show(id)
		return err == nil && issue != nil && issue.ID == id
	}
}

// mrStateFromBeads adapts an MR lookup for asyncpreflight.Prune. A lookup
// error is "unknown": nothing is pruned or stopped on a guess. The one
// exception is the typed not-found (beads.ErrNotFound: the database answered
// and has no such bead, e.g. a closed MR wisp that was purged), reported as
// Missing; Prune treats that as closed only for runs older than an hour and
// never when a whole pass comes back missing (hq-plvxni). A connection error,
// a timeout or any other error stays unknown.
func mrStateFromBeads(show func(string) (*beads.Issue, error)) func(string) asyncpreflight.MRState {
	return func(id string) asyncpreflight.MRState {
		mr, err := show(id)
		if err != nil {
			if errors.Is(err, beads.ErrNotFound) {
				return asyncpreflight.MRState{Missing: true}
			}
			return asyncpreflight.MRState{}
		}
		if mr == nil || mr.ID != id {
			return asyncpreflight.MRState{}
		}
		return asyncpreflight.MRState{Known: true, Closed: mr.Status == "closed",
			Head: asyncpreflight.ParseMRFields(mr.Description).CommitSHA}
	}
}

type preflightGateDeps struct {
	show    func(id string) (*beads.Issue, error)
	block   func(id, reason string) error
	comment func(id, text string) error
	update  func(id, description string) error // records a receipt carry-over
	now     func() time.Time
	stop    func(markerPath string, m *asyncpreflight.Marker) bool // default asyncpreflight.Stop
}

// runPreflightGate evaluates an MR and, with apply, returns a not-landable
// open MR to its worker as a same-MR repair. Returns whether it applied.
func runPreflightGate(rigPath, mrID, branchHead string, apply bool, d preflightGateDeps) (asyncpreflight.GateResult, bool, error) {
	mr, err := d.show(mrID)
	if err != nil {
		return asyncpreflight.GateResult{}, false, err
	}
	if mr == nil || mr.ID != mrID || !beads.HasLabel(mr, "gt:merge-request") {
		return asyncpreflight.GateResult{}, false, fmt.Errorf("%s is not a merge request", mrID)
	}
	f := asyncpreflight.ParseMRFields(mr.Description)
	res := asyncpreflight.Evaluate(rigPath, f, branchHead, d.now())
	if apply && res.Carried != nil && !asyncpreflight.HasCarryFields(mr.Description, res.Carried) {
		// Record before reporting landable; a failed write fails closed (the
		// lander skips the MR and asks again next cycle).
		if d.update == nil {
			return res, false, fmt.Errorf("recording receipt carry-over on %s: no updater", mrID)
		}
		if err := d.update(mrID, asyncpreflight.WithCarryFields(mr.Description, res.Carried)); err != nil {
			return res, false, fmt.Errorf("recording receipt carry-over on %s: %w", mrID, err)
		}
		_ = d.comment(mrID, fmt.Sprintf("preflight-gate %s: %s (kasb-7huzb.41)", d.now().UTC().Format(time.RFC3339), res.Reason))
	}
	if apply && res.NeedsFix() && res.Run != nil && asyncpreflight.Live(res.Run, d.now()) {
		// Superseded (head moved, binding changed): its result can never land.
		stop := d.stop
		if stop == nil {
			stop = asyncpreflight.Stop
		}
		if stop(res.Marker, res.Run) {
			res.Reason += "; superseded runner stopped"
		}
	}
	if apply && res.State == asyncpreflight.GateHung {
		// hq-n546dg: a hang is environmental. Leave the MR as it is (no
		// needs-repair, no worker repair); note it once for the patrol.
		noted := asyncpreflight.HungNotedPath(res.Marker)
		if _, err := os.Stat(noted); err != nil {
			stamp := d.now().UTC().Format(time.RFC3339)
			if err := d.comment(mrID, fmt.Sprintf("preflight-gate %s: %s (hq-n546dg). %s", stamp, asyncpreflight.GateHungNote, res.Reason)); err == nil {
				_ = os.WriteFile(noted, []byte(stamp+"\n"), 0o644)
				return res, true, nil
			}
		}
		return res, false, nil
	}
	if !apply || !res.NeedsFix() || mr.Status != "open" {
		return res, false, nil
	}
	fix := "Fix it on the SAME branch, run the preflight on the fixed head, push, then gt mq resubmit-recovery and gt done --pre-verified."
	if res.Run != nil && res.Run.ReceiptStatus == asyncpreflight.ReceiptLauncherError {
		// hq-7gu25e: nothing in the code was judged; only the flags were wrong.
		fix = "Change no code: run the preflight again on the SAME branch and head with the corrected flags, then gt mq resubmit-recovery and gt done --pre-verified."
	}
	reason := truncateGateReason("async preflight "+res.State+": "+res.Reason+". "+fix, 3500)
	if err := d.block(mrID, reason); err != nil {
		return res, false, fmt.Errorf("blocking %s: %w", mrID, err)
	}
	stamp := d.now().UTC().Format(time.RFC3339)
	_ = d.comment(mrID, fmt.Sprintf("preflight-gate %s: %s -> blocked + needs-repair (kasb-eel8t.6). %s", stamp, res.State, res.Reason))
	if f.Source != "" {
		_ = d.comment(f.Source, fmt.Sprintf("preflight-gate %s: MR %s not landable (%s): %s. Same MR, same branch; the repair sweep returns it to the original worker.", stamp, mrID, res.State, res.Reason))
	}
	return res, true, nil
}

func truncateGateReason(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// spawnDetachedAsyncPreflight starts the runner in a new session and returns
// at once. gt done waits only for this intermediate process, so the runner is
// reparented to init: it is not a descendant of the polecat pane (session
// retirement kills descendants) and not in its process group (SIGHUP).
func spawnDetachedAsyncPreflight(markerPath string) error {
	m, err := asyncpreflight.Load(markerPath)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	logFile, err := os.OpenFile(m.Log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer logFile.Close()
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	defer devNull.Close()
	c := exec.Command(exe, "preflight-async", "run", "--marker", markerPath)
	c.Dir = m.Worktree
	c.Stdin, c.Stdout, c.Stderr = devNull, logFile, logFile
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := c.Start(); err != nil {
		return err
	}
	return c.Process.Release()
}

// launchAsyncPreflight is replaced in tests.
var launchAsyncPreflight = func(markerPath string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	c := exec.Command(exe, "preflight-async", "run", "--marker", markerPath, "--detach")
	out, err := c.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// asyncPreflightSubmission is what gt done records on the MR.
type asyncPreflightSubmission struct {
	MarkerPath string
	Reused     bool
}

// asyncPreflightGit is the subset of git gt done needs here.
type asyncPreflightGit interface {
	Rev(ref string) (string, error)
}

// gitOutput runs git in dir and returns trimmed stdout.
func gitOutput(dir string, args ...string) (string, error) {
	c := exec.Command("git", args...)
	c.Dir = dir
	out, err := c.Output()
	return strings.TrimSpace(string(out)), err
}

// remoteBranchHead returns the SHA of origin/<branch> as the remote reports it.
func remoteBranchHead(dir, branch string) (string, error) {
	out, err := gitOutput(dir, "ls-remote", "--refs", "origin", "refs/heads/"+branch)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(out)
	if len(fields) != 2 || fields[1] != "refs/heads/"+branch {
		return "", fmt.Errorf("origin has no single refs/heads/%s", branch)
	}
	return fields[0], nil
}

// startAsyncPreflightForDone validates and starts the detached preflight for
// the pushed head. It runs before any MR exists: an error leaves no MR, and
// the polecat runs the preflight synchronously instead. rebase is gt done's
// rebase record for the head, kept on a new marker (hq-57ol36).
func startAsyncPreflightForDone(settings *config.RigSettings, rigPath, rigName, issueID, branch, worktree, autoSavedHead string, g asyncPreflightGit, remoteHead func() (string, error), trackedDirty func() (string, error), preflightArgs []string, now time.Time, rebase asyncpreflight.RebaseRecord) (*asyncPreflightSubmission, error) {
	if !settings.SubmitWhilePreflightEnabled() {
		return nil, fmt.Errorf("--async-preflight is disabled for rig %s (settings delivery.submit_while_preflight); run the preflight, then gt done", rigName)
	}
	if autoSavedHead != "" {
		return nil, fmt.Errorf("--async-preflight refuses an auto-saved head %s; commit your work deliberately, push, and run gt done again", shortDoneSHA(autoSavedHead))
	}
	if issueID == "" {
		return nil, fmt.Errorf("--async-preflight needs the source issue (branch or --issue)")
	}
	head, err := g.Rev("HEAD")
	if err != nil {
		return nil, fmt.Errorf("--async-preflight: cannot read HEAD: %w", err)
	}
	if pushed, err := remoteHead(); err != nil || pushed != head {
		return nil, fmt.Errorf("--async-preflight: HEAD %s is not the head of origin/%s (%s %v); push first", shortDoneSHA(head), branch, shortDoneSHA(pushed), err)
	}
	if dirty, err := trackedDirty(); err != nil || strings.TrimSpace(dirty) != "" {
		return nil, fmt.Errorf("--async-preflight needs a clean worktree (tracked changes: %s %v)", strings.TrimSpace(dirty), err)
	}
	m, path, reused, err := asyncpreflight.Prepare(asyncpreflight.StartRequest{
		RigPath: rigPath, Rig: rigName, Source: issueID, Branch: branch, Head: head,
		Worktree: worktree, Prefix: settings.AsyncPreflightCommandOrDefault(), Args: preflightArgs,
		Timeout: settings.AsyncPreflightTimeoutOrDefault(), QueueCap: settings.AsyncPreflightQueueCapOrDefault(),
		HangWindow: settings.AsyncPreflightHangWindowOrDefault(), Now: now, Rebase: rebase,
	})
	if err != nil {
		return nil, err
	}
	if !reused {
		if err := launchAsyncPreflight(path); err != nil {
			_ = os.Remove(path)
			return nil, fmt.Errorf("could not start the detached preflight: %w; run the preflight, then gt done", err)
		}
		fmt.Printf("%s Preflight for %s running detached (pid in %s, log %s)\n", style.Bold.Render("✓"), shortDoneSHA(head), path, m.Log)
	} else {
		fmt.Printf("%s Reusing async preflight %s (%s)\n", style.Bold.Render("✓"), path, m.Status)
	}
	return &asyncPreflightSubmission{MarkerPath: path, Reused: reused}, nil
}

// holdUnboundAsyncMR blocks an MR whose pending preflight binding could not
// be written, so it can never land unproven. The gate also finds the marker
// by source and head, so this is the second of two locks.
func holdUnboundAsyncMR(block func(id, reason string) error, comment func(id, text string) error, mrID, markerPath string, cause error) error {
	reason := truncateGateReason(fmt.Sprintf("async preflight binding missing: %v. The preflight runs from %s; release only after `gt mq preflight-gate` reports passed.", cause, markerPath), 3500)
	if err := block(mrID, reason); err != nil {
		return fmt.Errorf("MR %s has no preflight binding (%v) and could not be held: %w", mrID, cause, err)
	}
	_ = comment(mrID, "gt done (kasb-eel8t.6): "+reason)
	return fmt.Errorf("MR %s held (blocked): %s", mrID, reason)
}

// ensureAsyncPreflightMRFields makes an existing MR (idempotent retry,
// checkpoint, conflict resume) carry the pending preflight fields.
func ensureAsyncPreflightMRFields(show func(string) (*beads.Issue, error), update func(id string, description string) error, mrID, markerPath string) error {
	mr, err := show(mrID)
	if err != nil || mr == nil {
		return fmt.Errorf("reading MR %s: %v", mrID, err)
	}
	if asyncpreflight.ParseMRFields(mr.Description).RunPath == markerPath {
		return nil
	}
	return update(mrID, asyncpreflight.WithDescriptionFields(mr.Description, markerPath))
}
