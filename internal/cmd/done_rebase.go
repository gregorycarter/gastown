package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
	"github.com/steveyegge/gastown/internal/beads"
)

// rebaseGit is the subset of *git.Git that autoRebaseOnTarget needs. Defined as
// an interface so tests can drive the decision logic without standing up a full
// git repo for every gating case.
type rebaseGit interface {
	Rebase(onto string) error
	AbortRebase() error
	GetConflictingFiles() ([]string, error)
}

// autoRebaseOnTarget rebases the current branch onto base when the branch is
// behind the target. It is a no-op when there is nothing to rebase, when the
// polecat ran the formula's pre-verify step (rebasing again would invalidate
// the gate results that --pre-verified attests to), or when a prior push
// checkpoint exists (rebasing after pushing would require a force-push; the
// caller passes alreadyPushed=false once planDoneRebase has cleared a lease
// push for it, hq-57ol36).
//
// Returns:
//   - rebased: true if a rebase actually ran successfully.
//   - skipReason: non-empty when behind > 0 but the rebase was intentionally
//     skipped. Empty when behind == 0 (no rebase needed) or when rebased == true.
//   - err: rebase failure, after AbortRebase has been attempted to clean up. A
//     conflict lists the conflicted files (collected before the abort) and the
//     resolve-and-rerun steps; the caller returns it before any push or
//     preflight start (hq-57ol36).
//
// gh#3400.
func autoRebaseOnTarget(g rebaseGit, base string, behind int, preVerified, alreadyPushed bool) (rebased bool, skipReason string, err error) {
	if behind <= 0 {
		return false, "", nil
	}
	switch {
	case preVerified:
		return false, "--pre-verified is set", nil
	case alreadyPushed:
		return false, "prior push checkpoint exists", nil
	}

	fmt.Printf("→ Auto-rebasing onto %s (%d commits behind)\n", base, behind)
	if rebaseErr := g.Rebase(base); rebaseErr != nil {
		conflicted, _ := g.GetConflictingFiles()
		_ = g.AbortRebase()
		return false, "", rebaseConflictError(base, rebaseErr, conflicted)
	}
	return true, "", nil
}

// rebaseConflictError is the polecat-facing error for a failed auto-rebase.
func rebaseConflictError(base string, rebaseErr error, conflicted []string) error {
	var b strings.Builder
	fmt.Fprintf(&b, "auto-rebase onto %s failed: %v\n", base, rebaseErr)
	if len(conflicted) > 0 {
		fmt.Fprintf(&b, "Conflicted files (%d):\n", len(conflicted))
		for _, f := range conflicted {
			fmt.Fprintf(&b, "  %s\n", f)
		}
	}
	b.WriteString("The rebase was aborted; gt done pushed nothing and started no preflight.\n")
	fmt.Fprintf(&b, "Resolve conflicts manually (git fetch origin && git rebase %s), fix each conflicted file, git add it, git rebase --continue, commit the resolution, then rerun gt done with the same flags.", base)
	return fmt.Errorf("%s", b.String())
}

// doneRebaseSkip reports whether gt done leaves the rebase onto the target to
// the Refinery, and the reason to print instead of autoRebaseOnTarget's own
// ("" keeps it). Each case keeps a head whose proof or approval is bound to it:
//   - --pre-verified keeps its own reason;
//   - a passing preflight receipt covers HEAD (hq-i2hc3);
//   - the source bead is staging-approved for HEAD (kasb-wko88's concern: a
//     local rebase would discard the approved head).
//
// The Refinery rebases at landing and returns real conflicts to the same
// polecat as needs-rebase. --async-preflight alone no longer skips (hq-57ol36):
// the detached preflight starts after the rebase and push, so it proves the
// rebased head instead of a stale one that stale_base_check refuses.
func doneRebaseSkip(preVerified, receiptCoversHead, stagingApproved bool) (bool, string) {
	switch {
	case preVerified:
		return true, ""
	case receiptCoversHead:
		return true, "a passing preflight receipt covers HEAD"
	case stagingApproved:
		return true, "the source is staging-approved for HEAD; the Refinery rebases at landing"
	}
	return false, ""
}

// doneRebaseInput is what planDoneRebase decides on (hq-57ol36).
type doneRebaseInput struct {
	PreVerified       bool
	ReceiptCoversHead bool
	StagingApproved   bool
	AsyncPreflight    bool
	// AlreadyPushed: a push checkpoint for this branch exists (resubmission).
	AlreadyPushed bool
	// OwnBranch: the branch is this polecat's own polecat/<name>/... branch,
	// the only kind gt may push with a lease (git.IsOwnPolecatBranch).
	OwnBranch bool
	// LeaseHead is the tip gt last pushed and verified for the branch
	// (git.LastPushed), the lease of the push after a resubmission rebase.
	LeaseHead string
	// MRCheckpoint: an MR checkpoint exists; it is bound to the pushed head.
	MRCheckpoint bool
}

// doneRebasePlan is planDoneRebase's decision.
type doneRebasePlan struct {
	Skip   bool
	Reason string // why, when Skip
	// LeasePush: rebasing a head that was already pushed. The push checkpoint
	// must not be reused; gt done pushes the branch with --force-with-lease
	// against LeaseHead, after retiring the worktree's async preflight runs.
	LeasePush bool
}

// planDoneRebase decides whether gt done rebases a behind branch before it
// pushes (and, with --async-preflight, before it starts the preflight).
//
// A resubmission (a prior push checkpoint) rebases only with --async-preflight
// and only when the push can be lease-guarded against the previously pushed
// head and no MR is bound to that head yet; otherwise it keeps the old skip
// and says why. The caller must also retire the worktree's async preflight
// runs before the rebase, and skip it if that fails.
func planDoneRebase(in doneRebaseInput) doneRebasePlan {
	if skip, why := doneRebaseSkip(in.PreVerified, in.ReceiptCoversHead, in.StagingApproved); skip {
		if why == "" {
			why = "--pre-verified is set"
		}
		return doneRebasePlan{Skip: true, Reason: why}
	}
	if !in.AlreadyPushed {
		return doneRebasePlan{}
	}
	switch {
	case !in.AsyncPreflight:
		return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists"}
	case !in.OwnBranch:
		return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists and the branch is not this polecat's own polecat/<name>/... branch, so it cannot be pushed with a lease"}
	case in.LeaseHead == "":
		return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists but no pushed tip is recorded to lease against"}
	case in.MRCheckpoint:
		return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists and an MR is already recorded for the pushed head"}
	}
	return doneRebasePlan{LeasePush: true}
}

// stagingApprovalCoversHead reports whether the source bead's staging approval
// binds head (hq-57ol36). The staging owner's approval sets the label
// staging-approved and the metadata staging_approved_head (full sha); the
// lander releases a staging hold only for that head or a pure rebase of it.
// An approval for another head does not cover this one. A label without a
// recorded head cannot be bound, so it counts as covering (keep the head).
func stagingApprovalCoversHead(source *beads.Issue, head string) bool {
	if source == nil || !beads.HasLabel(source, "staging-approved") {
		return false
	}
	var meta struct {
		Head string `json:"staging_approved_head"`
	}
	if len(source.Metadata) > 0 {
		_ = json.Unmarshal(source.Metadata, &meta)
	}
	approved := strings.TrimSpace(meta.Head)
	if approved == "" {
		return true
	}
	return head != "" && len(approved) >= 7 && strings.HasPrefix(head, approved)
}

// doneRebaseRetireWait bounds how long gt done waits for a stopped async
// preflight runner to exit before it rebases the worktree (hq-57ol36).
var doneRebaseRetireWait = 45 * time.Second

// retireWorktreeAsyncPreflights stops any async preflight still using the
// worktree that contains cwd, through the existing asyncpreflight stop path
// (stop request + the recorded runner, never a process tree), so a rebase does
// not rewrite files under a running preflight (hq-57ol36). It returns "" when
// nothing is left running, or the reason to keep the old skip instead.
func retireWorktreeAsyncPreflights(rigPath, cwd string) string {
	root, err := gitOutput(cwd, "rev-parse", "--show-toplevel")
	if err != nil || root == "" {
		return fmt.Sprintf("cannot resolve the worktree root to retire its async preflight runs (%v)", err)
	}
	active, err := asyncpreflight.ActiveForWorktree(rigPath, root, time.Now())
	if err != nil {
		return fmt.Sprintf("cannot tell whether an async preflight still uses this worktree (%v)", err)
	}
	if active == "" {
		return ""
	}
	stopped, stopErr := asyncpreflight.StopForWorktree(rigPath, root, doneRebaseRetireWait)
	for _, run := range stopped {
		fmt.Printf("→ Retired async preflight %s before rebasing\n", run)
	}
	if stopErr != nil {
		return fmt.Sprintf("an async preflight in this worktree could not be retired (%v)", stopErr)
	}
	if again, err := asyncpreflight.ActiveForWorktree(rigPath, root, time.Now()); err != nil || again != "" {
		return fmt.Sprintf("an async preflight still uses this worktree after the stop (%s%v)", again, err)
	}
	return ""
}

// passingPreflightReceiptForHead returns the path of a passing preflight
// receipt that covers head for sourceID, or "" when there is none.
//
// hq-i2hc3: a receipted head must not be rebased by gt done. The receipt is
// bound to the head the polecat proved; a local auto-rebase makes a new head
// that needs another 60-90 minute preflight, while the Refinery already rebases
// at landing (and returns real conflicts to the same polecat as needs-rebase).
// Receipts live in <worktree>/.delivery/preflight-receipts/*.json (kasb schema:
// head_sha, source_bead_id, status). Per-stage partial receipts
// (*-<stage>-stage.json) never count.
func passingPreflightReceiptForHead(root, head, sourceID string) string {
	if root == "" || head == "" || sourceID == "" {
		return ""
	}
	files, _ := filepath.Glob(filepath.Join(root, ".delivery", "preflight-receipts", "*.json"))
	sort.Strings(files)
	for _, p := range files {
		if strings.HasSuffix(p, "-stage.json") {
			continue
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var r struct {
			HeadSHA    string `json:"head_sha"`
			SourceBead string `json:"source_bead_id"`
			Status     string `json:"status"`
		}
		if json.Unmarshal(raw, &r) != nil {
			continue
		}
		if r.HeadSHA != head || r.SourceBead != sourceID {
			continue
		}
		if r.Status == "passed" || r.Status == "passed_non_behavioral" {
			return p
		}
	}
	return ""
}

// autoSaveSubmitRefusal returns a non-empty reason when gt done must not open
// an MR for a head created by the safety-net auto-save (hq-q9yvp). It applies
// only to worktrees that use preflight receipts (a .delivery/preflight-receipts
// directory exists): there, the auto-saved head needs its own passing receipt.
// Rigs without receipts keep the old behaviour.
func autoSaveSubmitRefusal(root, autoSavedHead, pushedHead, sourceID string) string {
	if autoSavedHead == "" || root == "" {
		return ""
	}
	if info, err := os.Stat(filepath.Join(root, ".delivery", "preflight-receipts")); err != nil || !info.IsDir() {
		return ""
	}
	head := pushedHead
	if head == "" {
		head = autoSavedHead
	}
	if passingPreflightReceiptForHead(root, head, sourceID) != "" {
		return ""
	}
	return fmt.Sprintf("the safety net auto-saved uncommitted work as %s and no passing preflight receipt covers that head, so no MR was opened", head[:min(len(head), 8)])
}
