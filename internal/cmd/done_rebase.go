package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/git"
)

// rebaseGit is the subset of *git.Git that autoRebaseOnTarget needs. Defined as
// an interface so tests can drive the decision logic without standing up a full
// git repo for every gating case.
type rebaseGit interface {
	Rebase(onto string) error
	AbortRebase() error
	GetConflictingFiles() ([]string, error)
	RebaseInProgress() (bool, error)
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
		// Abort only a rebase that actually started: git refuses some rebases
		// before starting (unstaged changes), and then --abort itself fails
		// with "no rebase in progress". If the check fails, try the abort.
		started, checkErr := g.RebaseInProgress()
		var abortErr error
		if started || checkErr != nil {
			abortErr = g.AbortRebase()
			if abortErr != nil && checkErr != nil && strings.Contains(abortErr.Error(), "no rebase in progress") {
				started, abortErr = false, nil
			} else if checkErr != nil {
				started = true
			}
		}
		return false, "", rebaseFailureError(base, rebaseErr, conflicted, started, abortErr)
	}
	return true, "", nil
}

// rebaseFailureError is the polecat-facing error for a failed auto-rebase:
// the conflicted files (collected before the abort), whether the abort itself
// worked, and the steps to rerun. gt done returns it before any push or
// preflight start.
func rebaseFailureError(base string, rebaseErr error, conflicted []string, started bool, abortErr error) error {
	var b strings.Builder
	fmt.Fprintf(&b, "auto-rebase onto %s failed: %v\n", base, rebaseErr)
	if len(conflicted) > 0 {
		fmt.Fprintf(&b, "Conflicted files (%d):\n", len(conflicted))
		for _, f := range conflicted {
			fmt.Fprintf(&b, "  %s\n", f)
		}
	}
	switch {
	case !started:
		b.WriteString("git did not start the rebase, so there was nothing to abort; gt done pushed nothing and started no preflight.\n")
	case abortErr != nil:
		fmt.Fprintf(&b, "The rebase could NOT be aborted (%v); run git rebase --abort first and check git status.\n", abortErr)
		b.WriteString("gt done pushed nothing and started no preflight.\n")
	default:
		b.WriteString("The rebase was aborted; gt done pushed nothing and started no preflight.\n")
	}
	if len(conflicted) > 0 {
		fmt.Fprintf(&b, "Resolve conflicts manually (git fetch origin && git rebase %s), fix each conflicted file, git add it, git rebase --continue, commit the resolution, then rerun gt done with the same flags.", base)
	} else {
		fmt.Fprintf(&b, "git refused the rebase without a file conflict (see its error above). Fix that cause, rebase by hand (git fetch origin && git rebase %s), then rerun gt done with the same flags.", base)
	}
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
	// RemoteTip is refs/remotes/origin/<branch> after the fetch ("" when origin
	// has no such branch).
	RemoteTip string
	// LeaseBlocker is doneRebaseLease's reason why no safe lease exists for
	// RemoteTip ("" when there is one or origin has no branch).
	LeaseBlocker string
	// MRCheckpoint: an MR checkpoint exists; it is bound to the pushed head.
	MRCheckpoint bool
}

// doneRebasePlan is planDoneRebase's decision.
type doneRebasePlan struct {
	Skip   bool
	Reason string // why, when Skip
	// LeasePush: rebasing a head that was already pushed. The push checkpoint
	// must not be reused; gt done pushes the branch with --force-with-lease
	// against origin's tip, after retiring the worktree's async preflight runs.
	LeasePush bool
}

// planDoneRebase decides whether gt done rebases a behind branch before it
// pushes (and, with --async-preflight, before it starts the preflight).
//
// Without --async-preflight the old rules stand (gh#3400): a resubmission
// keeps its pushed head. With it, a branch that already exists on origin is
// rebased only when the push afterwards can be lease-guarded against origin's
// tip (the polecat's own branch, and a tip HEAD contains or gt pushed itself);
// a resubmission additionally needs no MR bound to the pushed head. Otherwise
// the old skip stands and the reason is printed. The caller must also retire
// the worktree's async preflight runs before the rebase, and skip it if that
// fails.
func planDoneRebase(in doneRebaseInput) doneRebasePlan {
	if skip, why := doneRebaseSkip(in.PreVerified, in.ReceiptCoversHead, in.StagingApproved); skip {
		if why == "" {
			why = "--pre-verified is set"
		}
		return doneRebasePlan{Skip: true, Reason: why}
	}
	if !in.AsyncPreflight {
		if in.AlreadyPushed {
			return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists"}
		}
		return doneRebasePlan{}
	}
	if in.RemoteTip != "" {
		switch {
		case !in.OwnBranch:
			return doneRebasePlan{Skip: true, Reason: "origin already has the branch and it is not this polecat's own polecat/<name>/... branch, so a rebased head cannot be pushed with a lease"}
		case in.LeaseBlocker != "":
			return doneRebasePlan{Skip: true, Reason: in.LeaseBlocker}
		}
	}
	if !in.AlreadyPushed {
		return doneRebasePlan{}
	}
	switch {
	case in.RemoteTip == "":
		return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists but origin has no such branch to lease against"}
	case in.MRCheckpoint:
		return doneRebasePlan{Skip: true, Reason: "prior push checkpoint exists and an MR is already recorded for the pushed head"}
	}
	return doneRebasePlan{LeasePush: true}
}

// doneRebaseLease picks the origin tip the push after a rebase leases against
// (hq-57ol36 review). remote is refs/remotes/origin/<branch> after the fetch,
// recorded the tip gt last pushed (git.LastPushed), head the pre-rebase HEAD.
//   - no remote branch: no lease is needed ("", "");
//   - origin's tip is HEAD or an ancestor of it (including a tip the polecat
//     pushed by hand, e.g. after a lander needs-rebase): lease against it;
//     nothing on origin is lost;
//   - origin's tip is the one gt last pushed (the polecat rebased locally since):
//     lease against it, the hq-aeljas case;
//   - anything else: no safe lease; the reason keeps the old skip.
func doneRebaseLease(remote, recorded, head string, isAncestor func(ancestor, descendant string) (bool, error)) (lease, blocker string) {
	if remote == "" {
		return "", ""
	}
	if remote == head {
		return remote, ""
	}
	if ok, err := isAncestor(remote, head); err == nil && ok {
		return remote, ""
	}
	if recorded != "" && recorded == remote {
		return remote, ""
	}
	return "", fmt.Sprintf("origin's branch is at %s, which HEAD does not contain and gt did not push (last pushed %s), so a rebased head cannot be pushed with a safe lease",
		shortDoneSHA(remote), firstNonEmpty(shortDoneSHA(recorded), "none"))
}

// doneRebaseLeaseState is origin's tip of the branch, gt's recorded tip and
// the lease doneRebaseLease chose (hq-57ol36 review).
type doneRebaseLeaseState struct {
	Remote, Recorded, Lease, Blocker string
}

// readDoneRebaseLease reads refs/remotes/origin/<branch> (as just fetched) and
// gt's recorded last-pushed tip, and picks the lease for head.
func readDoneRebaseLease(g *git.Git, branch, head string) doneRebaseLeaseState {
	var st doneRebaseLeaseState
	if tip, err := g.Rev("refs/remotes/origin/" + branch); err == nil {
		st.Remote = tip
	}
	st.Recorded = g.LastPushed(branch)
	st.Lease, st.Blocker = doneRebaseLease(st.Remote, st.Recorded, head, g.IsAncestor)
	return st
}

// apply records the chosen lease as gt's last-pushed tip when it differs, so
// the lease push leases against origin's actual tip. It returns "" or the
// reason to skip the rebase.
func (st doneRebaseLeaseState) apply(g *git.Git, branch string) string {
	if st.Lease == "" || st.Lease == st.Recorded {
		return ""
	}
	if err := g.RecordLastPushed(branch, st.Lease); err != nil {
		return fmt.Sprintf("could not record origin's tip %s as the push lease (%v)", shortDoneSHA(st.Lease), err)
	}
	fmt.Printf("→ Push lease set to origin's tip %s (gt last pushed %s)\n", shortDoneSHA(st.Lease), firstNonEmpty(shortDoneSHA(st.Recorded), "none"))
	return ""
}

// stagingApprovalCoversHead reports whether the source bead's staging approval
// binds head (hq-57ol36). The staging owner's approval sets the label
// staging-approved and the metadata staging_approved_head (full sha). Like
// the lander (bin/bt_land.sh _approval_covers_head and _same_net_diff), the
// approval covers head when it names head, or when sameNetDiff reports that
// the approved head and head have the same net diff against the target (a
// pure rebase of the approved head). An approval for another change does not
// cover head. A label without a recorded head cannot be bound, so it counts
// as covering (keep the head).
func stagingApprovalCoversHead(source *beads.Issue, head string, sameNetDiff func(approved, head string) bool) bool {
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
	if head == "" {
		return false
	}
	if len(approved) >= 7 && strings.HasPrefix(head, approved) {
		return true
	}
	return sameNetDiff != nil && sameNetDiff(approved, head)
}

// sameNetDiff mirrors the lander's _same_net_diff (bin/bt_land.sh): both
// commits must exist locally, and git diff <target>...<commit> piped through
// git patch-id --verbatim must give the same, non-empty id for both. A missing
// approved commit is false, so only the exact sha then covers HEAD.
func sameNetDiff(dir, target, a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	for _, c := range []string{a, b} {
		if _, err := gitOutput(dir, "cat-file", "-e", c+"^{commit}"); err != nil {
			return false
		}
	}
	pa, pb := netDiffPatchID(dir, target, a), netDiffPatchID(dir, target, b)
	return pa != "" && pa == pb
}

// netDiffPatchID is the first field of git diff <target>...<head> | git patch-id --verbatim.
func netDiffPatchID(dir, target, head string) string {
	diff := exec.Command("git", "diff", target+"..."+head)
	diff.Dir = dir
	out, err := diff.Output()
	if err != nil {
		return ""
	}
	pid := exec.Command("git", "patch-id", "--verbatim")
	pid.Dir = dir
	pid.Stdin = bytes.NewReader(out)
	idOut, err := pid.Output()
	if err != nil {
		return ""
	}
	fields := strings.Fields(string(idOut))
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

// doneRebaseRetireWait bounds how long gt done waits for a stopped async
// preflight runner to exit before it rebases the worktree (hq-57ol36).
var doneRebaseRetireWait = 45 * time.Second

// retireWorktreeAsyncPreflights stops any async preflight still using the
// polecat worktree root (runDone's validated git root, never one re-resolved
// from a path that could be a .git-less skeleton), through the existing
// asyncpreflight stop path (stop request + the recorded runner, never a process
// tree), so a rebase does not rewrite files under a running preflight
// (hq-57ol36). It returns "" when nothing is left running, or the reason to
// keep the old skip instead.
func retireWorktreeAsyncPreflights(rigPath, root, target string) string {
	if strings.TrimSpace(root) == "" {
		return "no validated worktree root to retire its async preflight runs"
	}
	active, err := asyncpreflight.ActiveForWorktree(rigPath, root, time.Now())
	if err != nil {
		return fmt.Sprintf("cannot tell whether an async preflight still uses this worktree (%v)", err)
	}
	if active == "" {
		return ""
	}
	stopped, stopErr := asyncpreflight.StopForWorktreeWithReason(rigPath, root, doneRebaseRetireWait, "superseded by gt done rebase onto "+target)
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
