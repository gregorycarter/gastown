package cmd

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/asyncpreflight"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/workspace"
)

// partial states the resubmission's partial-ness afresh (gt mq submit
// --partial): a recovered MR without --partial closes its source on landing.
func kasbResubmittedDescription(mr *beads.Issue, head string, partial bool) (string, error) {
	if !mqResumeSHA.MatchString(head) {
		return "", fmt.Errorf("invalid submitted head")
	}
	var lines []string
	count := 0
	for _, line := range strings.Split(mr.Description, "\n") {
		key, _, ok := strings.Cut(line, ":")
		key = strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "-", "_")
		if ok && (key == "commit_sha" || key == "commitsha") {
			line = "commit_sha: " + head
			count++
		}
		// kasb-eel8t.6: resubmission verifies a receipt for the new head
		// synchronously; an earlier async preflight binding no longer applies.
		if ok && (key == "preflight_run" || key == "preflight_receipt") {
			continue
		}
		lines = append(lines, line)
	}
	if count != 1 {
		return "", fmt.Errorf("ambiguous submitted head")
	}
	return beads.SetMRPartial(strings.Join(lines, "\n"), partial), nil
}

// mqResubmitRecoveryPartial keeps a recovered prerequisite MR partial.
var mqResubmitRecoveryPartial bool

// kasbResubmitUpdateArgs builds the bd update that resubmits a recovered MR and
// the status the MR must have afterwards. It clears only the recovery hold
// (needs-rebase, or needs-repair for a same-MR repair).
//
// A staging-held MR stays blocked. The lander and the staging batcher both
// read a staging hold as status blocked plus the staging-hold label; the
// batcher stages only blocked staging-hold MRs, and the lander releases the
// hold (and reopens the MR) once the source is staging-approved. Reopening it
// here left "open + staging-hold", a state no owner reads: kasb-wisp-rz54vf
// sat in it for 26 h after a resubmit on 30 Nov 2026.
func kasbResubmitUpdateArgs(mr *beads.Issue, mrID, kind string) ([]string, string) {
	holdLabel := "needs-rebase"
	if kind == "same-mr-repair" {
		holdLabel = "needs-repair"
	}
	wantStatus := "open"
	update := []string{"update", mrID, "--if-status=blocked"}
	if beads.HasLabel(mr, "staging-hold") {
		wantStatus = "blocked"
	} else {
		update = append(update, "--status=open")
	}
	update = append(update, "--remove-label="+holdLabel, "--unset-metadata=delivery_recovery", "--body-file=-")
	if kind == "same-mr-repair" {
		update = append(update, "--unset-metadata=correction_reason")
	}
	return update, wantStatus
}

// kasbResubmitStatusConfirmed checks the MR's status after the resubmit wrote
// it. A staging-held MR must still be blocked, unless the lander released its
// staging-hold in between (the new head a pure rebase of the approved one):
// then it is open without the label, which is also a correct outcome.
func kasbResubmitStatusConfirmed(mr *beads.Issue, wantStatus string) bool {
	if mr == nil {
		return false
	}
	if mr.Status == wantStatus {
		return true
	}
	return wantStatus == "blocked" && mr.Status == "open" && !beads.HasLabel(mr, "staging-hold")
}

func init() {
	resubmitCmd := &cobra.Command{Use: "resubmit-recovery <rig> <mr-id>", Short: "Reopen the original Kasb MR after verifying its new patch receipt", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		if args[0] != "kasb_core" {
			return fmt.Errorf("use the rig's existing resubmission path")
		}
		town, err := workspace.FindFromCwdOrError()
		if err != nil {
			return err
		}
		b := mqResumeBeads(town, args[0])
		state, err := validateMQResumeRecords(args[0], args[1], b.Show)
		if err != nil {
			return err
		}
		r := state.Record
		actor := r.Rig + "/polecats/" + r.Worker
		role := os.Getenv("GT_ROLE")
		if role != "" && role != actor {
			if err := validateMQResumeCaller(role, os.Getenv("GT_RIG"), os.Getenv("BD_ACTOR")); err != nil {
				return err
			}
		}
		if state.Source.Assignee != actor {
			return fmt.Errorf("original worker no longer owns source")
		}
		unlock, err := tryAcquireSlingBeadLock(town, r.Source)
		if err != nil {
			return err
		}
		defer unlock()
		workerUnlock, err := tryAcquireSlingAssigneeLock(town, actor)
		if err != nil {
			return err
		}
		defer workerUnlock()
		root := filepath.Join(town, r.Rig, "polecats", r.Worker, r.Rig)
		real, err := filepath.EvalSymlinks(root)
		if err != nil || real != root {
			return fmt.Errorf("worker checkout redirected")
		}
		branch, err := mqResumeGit(root, "branch", "--show-current")
		if err != nil || branch != r.Branch {
			return fmt.Errorf("worker branch changed")
		}
		top, err := mqResumeGit(root, "rev-parse", "--show-toplevel")
		if err != nil || top != root {
			return fmt.Errorf("worker root changed")
		}
		origin, err := mqResumeGit(root, "remote", "get-url", "origin")
		spec, _ := recoveryRig(r.Rig)
		if err != nil || strings.TrimSuffix(origin, ".git") != spec.Origin {
			return fmt.Errorf("foreign origin")
		}
		head, err := mqResumeGit(root, "rev-parse", "HEAD")
		if err != nil {
			return err
		}
		// Untracked receipts are ignored by Git; tracked changes cannot be proven.
		dirty, err := mqResumeGit(root, "status", "--porcelain", "--untracked-files=no")
		if err != nil || dirty != "" {
			return fmt.Errorf("commit changes before resubmission")
		}
		remote, err := mqResumeGit(root, "ls-remote", "--refs", "origin", "refs/heads/"+branch)
		if err != nil || remote != head+"\trefs/heads/"+branch {
			return fmt.Errorf("push the verified branch before resubmission")
		}
		run := func(args ...string) (string, error) {
			return runKasbReceiptCheck(root, resubmitReceiptTimeout(), args...)
		}
		scope, err := run("scripts/delivery/work_scope.py", "classify", "--base", "origin/main", "--scope-only")
		if err != nil {
			return err
		}
		switch scope {
		case "infrastructure":
			_, err = run("scripts/delivery/work_scope.py", "verify", "--base", "origin/main", "--bead", r.Source)
		case "product":
			_, err = run("scripts/delivery/preflight.py", "verify-receipt", "--receipt", ".delivery/preflight-receipts", "--base", "origin/main", "--head", "HEAD", "--source-bead-id", r.Source)
		default:
			return fmt.Errorf("split mixed product/infrastructure patch before resubmission")
		}
		if err != nil {
			return err
		}
		fresh, err := validateMQResumeRecords(r.Rig, r.MR, b.Show)
		if err != nil || fresh.Record != r || fresh.Source.Assignee != actor {
			return fmt.Errorf("recovery custody changed")
		}
		actual, err := mqResumeGit(root, "rev-parse", "HEAD")
		if err != nil || actual != head {
			return fmt.Errorf("head changed after proof check")
		}
		description, err := kasbResubmittedDescription(fresh.MR, head, mqResubmitRecoveryPartial)
		if err != nil {
			return err
		}
		// kasb-xeon8: the verified receipt now proves this head. Retire a
		// finished, non-passing async run for the same head, or the gate's
		// marker fallback would block the reopened MR on the stale failure.
		if marker, mErr := asyncpreflight.MarkerPath(filepath.Join(town, r.Rig), r.Source, head); mErr == nil {
			retired, rErr := asyncpreflight.Retire(marker, time.Now())
			if rErr != nil {
				return fmt.Errorf("retire the earlier async preflight for %s: %w", head, rErr)
			}
			if retired {
				fmt.Fprintf(cmd.OutOrStdout(), "Retired the earlier async preflight run for %s@%s; the verified receipt proves this head.\n", r.Source, head)
			}
		}
		update, wantStatus := kasbResubmitUpdateArgs(fresh.MR, r.MR, r.Kind)
		err = BdCmd(update...).Stdin(strings.NewReader(description)).Dir(root).WithBeadsDir(beads.ResolveBeadsDir(filepath.Join(town, r.Rig))).WithAutoCommit().Run()
		if err != nil {
			return err
		}
		confirmed, err := b.Show(r.MR)
		if err != nil {
			return err
		}
		f := beads.ParseMRFields(confirmed)
		if !kasbResubmitStatusConfirmed(confirmed, wantStatus) || f == nil || f.CommitSHA != head || f.SourceIssue != r.Source || f.Branch != r.Branch {
			return fmt.Errorf("resubmission unconfirmed; preserve and inspect")
		}
		if confirmed.Status == "blocked" {
			fmt.Fprintf(cmd.OutOrStdout(), "Resubmitted original MR %s at %s; it stays blocked under staging-hold until staging approves its source. Run gt done to finish the existing source.\n", r.MR, head)
			return nil
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Reopened original MR %s at %s; run gt done to finish the existing source.\n", r.MR, head)
		return nil
	}}
	resubmitCmd.Flags().BoolVar(&mqResubmitRecoveryPartial, "partial", false, "The recovered MR is still a prerequisite (gt mq submit --partial): landing it keeps the source open")
	mqCmd.AddCommand(resubmitCmd)
}

// hq-bkgtkk: each receipt check ran under a fixed 60 s; preflight.py
// verify-receipt takes ~77 s on a large receipt, so resubmit-recovery was
// killed every time ("receipt check: : signal: killed"). The default is now
// 180 s, overridable with GT_RESUBMIT_RECEIPT_TIMEOUT (a Go duration such as
// "5m", or whole seconds).
const defaultResubmitReceiptTimeout = 180 * time.Second

var receiptCheckCommand = "python3"

func resubmitReceiptTimeout() time.Duration {
	v := strings.TrimSpace(os.Getenv("GT_RESUBMIT_RECEIPT_TIMEOUT"))
	if v == "" {
		return defaultResubmitReceiptTimeout
	}
	if d, err := time.ParseDuration(v); err == nil && d > 0 {
		return d
	}
	if n, err := strconv.Atoi(v); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return defaultResubmitReceiptTimeout
}

func runKasbReceiptCheck(dir string, timeout time.Duration, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	c := exec.CommandContext(ctx, receiptCheckCommand, args...)
	c.Dir = dir
	// A child left holding the output pipe must not stretch the wait past the limit.
	c.WaitDelay = 10 * time.Second
	start := time.Now()
	out, err := c.CombinedOutput()
	if err != nil {
		name := strings.Join(args, " ")
		if len(args) > 0 {
			name = filepath.Base(args[0])
			if len(args) > 1 {
				name += " " + args[1]
			}
		}
		if ctx.Err() == context.DeadlineExceeded {
			return "", fmt.Errorf("receipt check %s timed out after %s (limit %s; raise GT_RESUBMIT_RECEIPT_TIMEOUT): %s",
				name, time.Since(start).Round(time.Second), timeout, strings.TrimSpace(string(out)))
		}
		return "", fmt.Errorf("receipt check %s failed after %s: %s: %w",
			name, time.Since(start).Round(time.Second), strings.TrimSpace(string(out)), err)
	}
	return strings.TrimSpace(string(out)), nil
}
