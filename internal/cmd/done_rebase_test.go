package cmd

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
	"github.com/steveyegge/gastown/internal/beads"
	gitpkg "github.com/steveyegge/gastown/internal/git"
)

// fakeRebaseGit lets us drive autoRebaseOnTarget without a real git repo for
// the gating-decision tests.
type fakeRebaseGit struct {
	rebaseErr   error
	rebaseCalls int
	abortCalls  int
	conflicted  []string
}

func (f *fakeRebaseGit) GetConflictingFiles() ([]string, error) {
	return f.conflicted, nil
}

func (f *fakeRebaseGit) Rebase(onto string) error {
	f.rebaseCalls++
	return f.rebaseErr
}

func (f *fakeRebaseGit) AbortRebase() error {
	f.abortCalls++
	return nil
}

// TestAutoRebaseOnTarget_GatingDecisions verifies the skip/rebase decision
// matrix (gh#3400). The behavior under test is the *decision*, not the actual
// git mechanics — those are exercised separately below against a real repo.
func TestAutoRebaseOnTarget_GatingDecisions(t *testing.T) {
	tests := []struct {
		name          string
		behind        int
		preVerified   bool
		alreadyPushed bool
		wantRebased   bool
		wantSkip      string
		wantCalls     int
	}{
		{
			name:        "not behind: no-op",
			behind:      0,
			wantRebased: false,
			wantSkip:    "",
			wantCalls:   0,
		},
		{
			name:        "behind by 1: rebase runs",
			behind:      1,
			wantRebased: true,
			wantSkip:    "",
			wantCalls:   1,
		},
		{
			name:        "behind by 5: rebase runs",
			behind:      5,
			wantRebased: true,
			wantSkip:    "",
			wantCalls:   1,
		},
		{
			name:        "pre-verified: skip even when behind",
			behind:      3,
			preVerified: true,
			wantRebased: false,
			wantSkip:    "--pre-verified is set",
			wantCalls:   0,
		},
		{
			name:          "already pushed: skip to avoid divergence",
			behind:        3,
			alreadyPushed: true,
			wantRebased:   false,
			wantSkip:      "prior push checkpoint exists",
			wantCalls:     0,
		},
		{
			name:          "pre-verified takes precedence over already-pushed",
			behind:        3,
			preVerified:   true,
			alreadyPushed: true,
			wantRebased:   false,
			wantSkip:      "--pre-verified is set",
			wantCalls:     0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeRebaseGit{}
			rebased, skipReason, err := autoRebaseOnTarget(fake, "origin/main", tt.behind, tt.preVerified, tt.alreadyPushed)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if rebased != tt.wantRebased {
				t.Errorf("rebased = %v, want %v", rebased, tt.wantRebased)
			}
			if skipReason != tt.wantSkip {
				t.Errorf("skipReason = %q, want %q", skipReason, tt.wantSkip)
			}
			if fake.rebaseCalls != tt.wantCalls {
				t.Errorf("rebase calls = %d, want %d", fake.rebaseCalls, tt.wantCalls)
			}
			if fake.abortCalls != 0 {
				t.Errorf("abort calls = %d on success path, want 0", fake.abortCalls)
			}
		})
	}
}

// TestPlanDoneRebase_SkipMatrix covers hq-57ol36: --async-preflight no longer
// skips the rebase by itself (the preflight starts after it and proves the
// rebased head). Pre-verified, a receipt for HEAD and a staging approval for
// HEAD still keep the head; a resubmission rebases only with a safe lease.
func TestPlanDoneRebase_SkipMatrix(t *testing.T) {
	lease := strings.Repeat("a", 40)
	resubmit := doneRebaseInput{AsyncPreflight: true, AlreadyPushed: true, OwnBranch: true, LeaseHead: lease}
	tests := []struct {
		name       string
		in         doneRebaseInput
		wantSkip   bool
		wantReason string
		wantLease  bool
	}{
		{name: "plain gt done rebases", in: doneRebaseInput{}},
		{name: "async without a receipt rebases", in: doneRebaseInput{AsyncPreflight: true}},
		{name: "async with a receipt for HEAD keeps it", in: doneRebaseInput{AsyncPreflight: true, ReceiptCoversHead: true},
			wantSkip: true, wantReason: "a passing preflight receipt covers HEAD"},
		{name: "pre-verified keeps its own reason", in: doneRebaseInput{PreVerified: true, AsyncPreflight: true},
			wantSkip: true, wantReason: "--pre-verified is set"},
		{name: "staging-approved head is kept (kasb-wko88)", in: doneRebaseInput{AsyncPreflight: true, StagingApproved: true},
			wantSkip: true, wantReason: "the source is staging-approved for HEAD; the Refinery rebases at landing"},
		{name: "staging-approved wins over a resubmission lease", in: doneRebaseInput{AsyncPreflight: true, AlreadyPushed: true, OwnBranch: true, LeaseHead: lease, StagingApproved: true},
			wantSkip: true, wantReason: "the source is staging-approved for HEAD; the Refinery rebases at landing"},
		{name: "resubmission without async keeps the old skip", in: doneRebaseInput{AlreadyPushed: true, OwnBranch: true, LeaseHead: lease},
			wantSkip: true, wantReason: "prior push checkpoint exists"},
		{name: "async resubmission with a safe lease rebases and lease-pushes", in: resubmit, wantLease: true},
		{name: "async resubmission with no recorded pushed tip", in: doneRebaseInput{AsyncPreflight: true, AlreadyPushed: true, OwnBranch: true},
			wantSkip: true, wantReason: "prior push checkpoint exists but no pushed tip is recorded to lease against"},
		{name: "async resubmission on a branch that is not the polecat's own", in: doneRebaseInput{AsyncPreflight: true, AlreadyPushed: true, LeaseHead: lease},
			wantSkip: true, wantReason: "prior push checkpoint exists and the branch is not this polecat's own polecat/<name>/... branch, so it cannot be pushed with a lease"},
		{name: "async resubmission with an MR bound to the pushed head", in: doneRebaseInput{AsyncPreflight: true, AlreadyPushed: true, OwnBranch: true, LeaseHead: lease, MRCheckpoint: true},
			wantSkip: true, wantReason: "prior push checkpoint exists and an MR is already recorded for the pushed head"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := planDoneRebase(tt.in)
			if plan.Skip != tt.wantSkip || plan.Reason != tt.wantReason || plan.LeasePush != tt.wantLease {
				t.Fatalf("planDoneRebase = %+v, want skip=%v reason=%q lease=%v", plan, tt.wantSkip, tt.wantReason, tt.wantLease)
			}
			// done.go hands the plan to autoRebaseOnTarget with alreadyPushed=false.
			fake := &fakeRebaseGit{}
			rebased, _, err := autoRebaseOnTarget(fake, "origin/main", 4, plan.Skip, false)
			if err != nil {
				t.Fatal(err)
			}
			if rebased == tt.wantSkip || (fake.rebaseCalls == 1) == tt.wantSkip {
				t.Fatalf("rebased=%v calls=%d with skip=%v", rebased, fake.rebaseCalls, plan.Skip)
			}
		})
	}
}

// TestStagingApprovalCoversHead: the staging owner's approval (label
// staging-approved + metadata staging_approved_head) keeps exactly that head.
func TestStagingApprovalCoversHead(t *testing.T) {
	head := strings.Repeat("c", 40)
	other := strings.Repeat("d", 40)
	issue := func(labels []string, meta string) *beads.Issue {
		i := &beads.Issue{ID: "kasb-x.1", Labels: labels}
		if meta != "" {
			i.Metadata = json.RawMessage(meta)
		}
		return i
	}
	cases := []struct {
		name  string
		issue *beads.Issue
		want  bool
	}{
		{"nil source", nil, false},
		{"no label", issue(nil, `{"staging_approved_head":"`+head+`"}`), false},
		{"pre-staging-approved is not approved", issue([]string{"pre-staging-approved"}, `{"staging_approved_head":"`+head+`"}`), false},
		{"approved for this head", issue([]string{"staging-approved"}, `{"staging_approved_head":"`+head+`"}`), true},
		{"approved for this head (short sha)", issue([]string{"staging-approved"}, `{"staging_approved_head":"`+head[:9]+`"}`), true},
		{"approved for another head", issue([]string{"staging-approved"}, `{"staging_approved_head":"`+other+`"}`), false},
		{"label without a recorded head keeps the head", issue([]string{"staging-approved"}, ""), true},
		{"label with other metadata keeps the head", issue([]string{"staging-approved"}, `{"x":1}`), true},
	}
	for _, c := range cases {
		if got := stagingApprovalCoversHead(c.issue, head); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

// TestAutoRebaseOnTarget_ConflictAborts verifies that a rebase failure causes
// AbortRebase to fire and the returned error includes remediation guidance.
func TestAutoRebaseOnTarget_ConflictAborts(t *testing.T) {
	fake := &fakeRebaseGit{rebaseErr: errors.New("CONFLICT (content): merge conflict in foo.txt"), conflicted: []string{"foo.txt"}}

	rebased, skipReason, err := autoRebaseOnTarget(fake, "origin/main", 1, false, false)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if rebased {
		t.Error("rebased should be false on conflict")
	}
	if skipReason != "" {
		t.Errorf("skipReason should be empty on conflict, got %q", skipReason)
	}
	if fake.rebaseCalls != 1 {
		t.Errorf("expected 1 rebase call, got %d", fake.rebaseCalls)
	}
	if fake.abortCalls != 1 {
		t.Errorf("expected AbortRebase to fire on conflict, got %d calls", fake.abortCalls)
	}
	// Remediation guidance is part of the contract — agents read this message.
	msg := err.Error()
	if !strings.Contains(msg, "auto-rebase onto origin/main failed") {
		t.Errorf("error missing context: %q", msg)
	}
	if !strings.Contains(msg, "git rebase origin/main") {
		t.Errorf("error missing remediation hint: %q", msg)
	}
	if !strings.Contains(msg, "rerun gt done") {
		t.Errorf("error missing rerun hint: %q", msg)
	}
	if !strings.Contains(msg, "Conflicted files (1):\n  foo.txt\n") {
		t.Errorf("error missing the conflicted files: %q", msg)
	}
}

// TestAutoRebaseOnTarget_RealRepoSuccess exercises the rebase against a real
// git working tree to confirm the wiring (Rebase call) actually replays the
// branch onto a moved base. (gh#3400, scenario (a) from the bead notes.)
func TestAutoRebaseOnTarget_RealRepoSuccess(t *testing.T) {
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	testRunGit(t, tmp, "init", "--initial-branch", "main", repo)
	testRunGit(t, repo, "config", "user.email", "test@test.com")
	testRunGit(t, repo, "config", "user.name", "Test")

	// Initial commit on main.
	writeRepoFile(t, repo, "README.md", "# initial\n")
	testRunGit(t, repo, "add", ".")
	testRunGit(t, repo, "commit", "-m", "initial")

	// Branch off and add a polecat commit on a non-conflicting file.
	testRunGit(t, repo, "checkout", "-b", "feature")
	writeRepoFile(t, repo, "feature.txt", "feature work\n")
	testRunGit(t, repo, "add", ".")
	testRunGit(t, repo, "commit", "-m", "feature")

	// Move main forward independently — also non-conflicting with feature.
	testRunGit(t, repo, "checkout", "main")
	writeRepoFile(t, repo, "main-new.txt", "new on main\n")
	testRunGit(t, repo, "add", ".")
	testRunGit(t, repo, "commit", "-m", "advance main")

	testRunGit(t, repo, "checkout", "feature")

	g := gitpkg.NewGit(repo)
	rebased, skipReason, err := autoRebaseOnTarget(g, "main", 1, false, false)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !rebased {
		t.Fatalf("expected rebased=true, got false (skip=%q)", skipReason)
	}

	// After rebase, both files must be present and the feature commit must sit
	// on top of the advance-main commit.
	if _, statErr := os.Stat(filepath.Join(repo, "main-new.txt")); statErr != nil {
		t.Errorf("main-new.txt missing after rebase: %v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(repo, "feature.txt")); statErr != nil {
		t.Errorf("feature.txt missing after rebase: %v", statErr)
	}
}

// TestAutoRebaseOnTarget_RealRepoConflictAborts exercises the conflict path
// against a real git working tree: feature and main both touch the same file,
// rebase fails with a CONFLICT, and AbortRebase must restore the working tree
// so the polecat can address the conflict manually. (gh#3400, scenario (b).)
func TestAutoRebaseOnTarget_RealRepoConflictAborts(t *testing.T) {
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	testRunGit(t, tmp, "init", "--initial-branch", "main", repo)
	testRunGit(t, repo, "config", "user.email", "test@test.com")
	testRunGit(t, repo, "config", "user.name", "Test")

	writeRepoFile(t, repo, "shared.txt", "v0\n")
	testRunGit(t, repo, "add", ".")
	testRunGit(t, repo, "commit", "-m", "initial")

	// Feature changes shared.txt to v1.
	testRunGit(t, repo, "checkout", "-b", "feature")
	writeRepoFile(t, repo, "shared.txt", "v1-feature\n")
	testRunGit(t, repo, "add", ".")
	testRunGit(t, repo, "commit", "-m", "feature edit")

	// Main changes shared.txt to a different value — guaranteed conflict.
	testRunGit(t, repo, "checkout", "main")
	writeRepoFile(t, repo, "shared.txt", "v1-main\n")
	testRunGit(t, repo, "add", ".")
	testRunGit(t, repo, "commit", "-m", "main edit")

	testRunGit(t, repo, "checkout", "feature")

	g := gitpkg.NewGit(repo)
	rebased, skipReason, err := autoRebaseOnTarget(g, "main", 1, false, false)
	if err == nil {
		t.Fatal("expected conflict error, got nil")
	}
	if rebased {
		t.Error("rebased should be false on conflict")
	}
	if skipReason != "" {
		t.Errorf("skipReason should be empty on conflict, got %q", skipReason)
	}

	// AbortRebase is required to leave the working tree in a clean state. After
	// abort, the rebase-merge dir must be gone — otherwise the polecat is stuck
	// in a half-rebased state.
	if _, statErr := os.Stat(filepath.Join(repo, ".git", "rebase-merge")); !os.IsNotExist(statErr) {
		t.Errorf(".git/rebase-merge should not exist after abort (stat err: %v)", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(repo, ".git", "rebase-apply")); !os.IsNotExist(statErr) {
		t.Errorf(".git/rebase-apply should not exist after abort (stat err: %v)", statErr)
	}
}

func writeRepoFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
}

func TestKasbRecoveryCompletionDoesNotRebaseSubmittedMR(t *testing.T) {
	instructions := recoveryInstructions(mqResumeRecord{Rig: "kasb_core", Worker: "enclave", Source: "kasb-task", MR: "kasb-wisp-original", Branch: "polecat/enclave/kasb-task", Base: "main"})
	// Exercise the actual completion command supplied by native recovery, rather
	// than a hand-picked flag that the old instructions omitted.
	preVerified := strings.Contains(instructions, "followed by gt done --pre-verified")
	fake := &fakeRebaseGit{}
	rebased, _, err := autoRebaseOnTarget(fake, "origin/main", 2, preVerified, false)
	if err != nil || rebased || fake.rebaseCalls != 0 {
		t.Fatalf("native recovery rewrites a verified/pushed existing MR: rebased=%v calls=%d err=%v", rebased, fake.rebaseCalls, err)
	}
}

// hq-i2hc3: a passing receipt for the exact head and source bead is found;
// other heads, other beads, failed runs and per-stage partials are not.
func TestPassingPreflightReceiptForHead(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".delivery", "preflight-receipts")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, head, bead, status string) {
		body := `{"head_sha":"` + head + `","source_bead_id":"` + bead + `","status":"` + status + `"}`
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("kasb-x.1-a.json", "aaaa", "kasb-x.1", "failed")
	write("kasb-x.1-b-api-stage.json", "bbbb", "kasb-x.1", "passed")
	write("kasb-x.1-c.json", "cccc", "kasb-x.1", "passed")
	write("kasb-x.2-d.json", "dddd", "kasb-x.2", "passed_non_behavioral")
	write("broken.json", "eeee", "kasb-x.1", "passed\"")

	cases := []struct {
		head, bead string
		want       bool
	}{
		{"cccc", "kasb-x.1", true},
		{"dddd", "kasb-x.2", true},
		{"cccc", "kasb-x.2", false},
		{"aaaa", "kasb-x.1", false},
		{"bbbb", "kasb-x.1", false},
		{"eeee", "kasb-x.1", false},
		{"", "kasb-x.1", false},
	}
	for _, c := range cases {
		got := passingPreflightReceiptForHead(root, c.head, c.bead) != ""
		if got != c.want {
			t.Errorf("head=%q bead=%q: got %v want %v", c.head, c.bead, got, c.want)
		}
	}
	if passingPreflightReceiptForHead(t.TempDir(), "cccc", "kasb-x.1") != "" {
		t.Error("no receipts directory must return empty")
	}
}

// hq-q9yvp: an auto-saved head in a receipt-using worktree is not submitted
// without a passing receipt for that head; other cases are unaffected.
func TestAutoSaveSubmitRefusal(t *testing.T) {
	root := t.TempDir()
	if got := autoSaveSubmitRefusal(root, "aaaa", "aaaa", "kasb-x.1"); got != "" {
		t.Fatalf("worktree without receipts must keep old behaviour, got %q", got)
	}
	dir := filepath.Join(root, ".delivery", "preflight-receipts")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if got := autoSaveSubmitRefusal(root, "", "aaaa", "kasb-x.1"); got != "" {
		t.Fatalf("no auto-save must not refuse, got %q", got)
	}
	if got := autoSaveSubmitRefusal(root, "aaaa", "aaaa", "kasb-x.1"); got == "" {
		t.Fatal("auto-saved head without a receipt must be refused")
	}
	body := `{"head_sha":"aaaa","source_bead_id":"kasb-x.1","status":"passed"}`
	if err := os.WriteFile(filepath.Join(dir, "kasb-x.1-r.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := autoSaveSubmitRefusal(root, "aaaa", "aaaa", "kasb-x.1"); got != "" {
		t.Fatalf("auto-saved head with a passing receipt must be submitted, got %q", got)
	}
	if got := autoSaveSubmitRefusal(root, "aaaa", "bbbb", "kasb-x.1"); got == "" {
		t.Fatal("receipt for a different head must not cover the pushed head")
	}
}

// hq-57ol36 temp-repo fixtures: a bare origin with main and a polecat clone on
// its own polecat/nux/kasb-x.1 branch.
type hqRebaseRig struct {
	t      *testing.T
	origin string
	clone  string
	branch string
}

func hqGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s in %s: %v\n%s", strings.Join(args, " "), dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func hqCommit(t *testing.T, dir string, files map[string]string, msg string) string {
	t.Helper()
	for name, content := range files {
		writeRepoFile(t, dir, name, content)
		hqGit(t, dir, "add", name)
	}
	hqGit(t, dir, "commit", "-q", "-m", msg)
	return hqGit(t, dir, "rev-parse", "HEAD")
}

func newHQRebaseRig(t *testing.T, base map[string]string, work map[string]string) *hqRebaseRig {
	t.Helper()
	root := t.TempDir()
	r := &hqRebaseRig{t: t, origin: filepath.Join(root, "origin.git"), clone: filepath.Join(root, "polecat"), branch: "polecat/nux/kasb-x.1"}
	hqGit(t, root, "init", "-q", "--bare", "-b", "main", r.origin)
	seed := filepath.Join(root, "seed")
	hqGit(t, root, "clone", "-q", r.origin, seed)
	hqGit(t, seed, "checkout", "-q", "-b", "main")
	hqCommit(t, seed, base, "base")
	hqGit(t, seed, "push", "-q", "origin", "main")
	hqGit(t, root, "clone", "-q", r.origin, r.clone)
	hqGit(t, r.clone, "checkout", "-q", "-b", r.branch)
	hqCommit(t, r.clone, work, "polecat work")
	return r
}

// advanceMain lands a commit on origin/main from another clone and fetches it.
func (r *hqRebaseRig) advanceMain(files map[string]string) string {
	other := filepath.Join(r.t.TempDir(), "other")
	hqGit(r.t, filepath.Dir(other), "clone", "-q", "-b", "main", r.origin, other)
	sha := hqCommit(r.t, other, files, "landed on main")
	hqGit(r.t, other, "push", "-q", "origin", "main")
	hqGit(r.t, r.clone, "fetch", "-q", "origin")
	return sha
}

func (r *hqRebaseRig) originTip() string {
	return hqGit(r.t, r.origin, "rev-parse", "refs/heads/"+r.branch)
}

func (r *hqRebaseRig) behind() int {
	n, err := strconv.Atoi(hqGit(r.t, r.clone, "rev-list", "--count", "HEAD..origin/main"))
	if err != nil {
		r.t.Fatal(err)
	}
	return n
}

// A behind branch on an async submission is rebased before the push, and the
// pushed head is the rebased SHA (hq-57ol36).
func TestDoneRebase_AsyncBehindBranchPushesRebasedHead(t *testing.T) {
	r := newHQRebaseRig(t, map[string]string{"README": "base\n"}, map[string]string{"work.txt": "work\n"})
	old := hqGit(t, r.clone, "rev-parse", "HEAD")
	onto := r.advanceMain(map[string]string{"main.txt": "landed\n"})
	g := gitpkg.NewGit(r.clone)

	plan := planDoneRebase(doneRebaseInput{AsyncPreflight: true, OwnBranch: true})
	rebased, skip, err := autoRebaseOnTarget(g, "origin/main", r.behind(), plan.Skip, false)
	if err != nil || !rebased {
		t.Fatalf("rebased=%v skip=%q err=%v", rebased, skip, err)
	}
	head := hqGit(t, r.clone, "rev-parse", "HEAD")
	if head == old {
		t.Fatal("HEAD did not change")
	}
	if hqGit(t, r.clone, "merge-base", "HEAD", "origin/main") != onto {
		t.Fatal("rebased head does not sit on the fetched target")
	}
	if err := g.Push("origin", r.branch+":"+r.branch, false); err != nil {
		t.Fatal(err)
	}
	if got := r.originTip(); got != head {
		t.Fatalf("pushed head %s, want the rebased %s", got, head)
	}
}

// A resubmission (the old head already pushed) rebases only with a lease: the
// push replaces exactly the recorded tip with the rebased SHA (hq-57ol36).
func TestDoneRebase_ResubmissionLeasePushesRebasedHead(t *testing.T) {
	r := newHQRebaseRig(t, map[string]string{"README": "base\n"}, map[string]string{"work.txt": "work\n"})
	g := gitpkg.NewGit(r.clone)
	old := hqGit(t, r.clone, "rev-parse", "HEAD")
	if err := g.Push("origin", r.branch+":"+r.branch, false); err != nil {
		t.Fatal(err)
	}
	if err := g.RecordLastPushed(r.branch, old); err != nil {
		t.Fatal(err)
	}
	r.advanceMain(map[string]string{"main.txt": "landed\n"})

	plan := planDoneRebase(doneRebaseInput{
		AsyncPreflight: true, AlreadyPushed: true,
		OwnBranch: gitpkg.IsOwnPolecatBranch(r.branch, "nux", "main"),
		LeaseHead: g.LastPushed(r.branch),
	})
	if plan.Skip || !plan.LeasePush {
		t.Fatalf("plan = %+v, want a lease-pushed rebase", plan)
	}
	rebased, _, err := autoRebaseOnTarget(g, "origin/main", r.behind(), plan.Skip, false)
	if err != nil || !rebased {
		t.Fatalf("rebased=%v err=%v", rebased, err)
	}
	head := hqGit(t, r.clone, "rev-parse", "HEAD")
	if err := g.Push("origin", r.branch+":"+r.branch, false); err == nil {
		t.Fatal("a plain push of the rebased head must be refused (non-fast-forward)")
	}
	if err := g.PushOwnBranchWithLease("origin", r.branch, "nux", "main"); err != nil {
		t.Fatalf("lease push: %v", err)
	}
	if got := r.originTip(); got != head || got == old {
		t.Fatalf("origin at %s, want the rebased %s (old %s)", got, head, old)
	}

	// Without a recorded tip the plan keeps the old skip.
	if p := planDoneRebase(doneRebaseInput{AsyncPreflight: true, AlreadyPushed: true, OwnBranch: true}); !p.Skip || p.LeasePush {
		t.Fatalf("no lease: plan = %+v, want skip", p)
	}
}

// A conflict lists the conflicted files, aborts, and leaves both the local
// head and origin's branch untouched, so nothing is pushed and no preflight
// starts (gt done returns the error first) (hq-57ol36).
func TestDoneRebase_ConflictListsFilesAndStopsBeforePush(t *testing.T) {
	r := newHQRebaseRig(t,
		map[string]string{"a.txt": "v0\n", "b.txt": "v0\n", "c.txt": "v0\n"},
		map[string]string{"a.txt": "feature\n", "b.txt": "feature\n"})
	g := gitpkg.NewGit(r.clone)
	old := hqGit(t, r.clone, "rev-parse", "HEAD")
	if err := g.Push("origin", r.branch+":"+r.branch, false); err != nil {
		t.Fatal(err)
	}
	r.advanceMain(map[string]string{"a.txt": "main\n", "b.txt": "main\n", "c.txt": "main\n"})
	rigPath := t.TempDir()

	rebased, skip, err := autoRebaseOnTarget(g, "origin/main", r.behind(), false, false)
	if err == nil || rebased || skip != "" {
		t.Fatalf("want a conflict error, got rebased=%v skip=%q err=%v", rebased, skip, err)
	}
	msg := err.Error()
	for _, want := range []string{"Conflicted files (2):", "  a.txt\n", "  b.txt\n", "pushed nothing and started no preflight", "git rebase origin/main", "rerun gt done"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error missing %q:\n%s", want, msg)
		}
	}
	if strings.Contains(msg, "c.txt") {
		t.Errorf("c.txt merged cleanly and must not be listed:\n%s", msg)
	}
	if got := hqGit(t, r.clone, "rev-parse", "HEAD"); got != old {
		t.Fatalf("HEAD moved to %s after an aborted rebase", got)
	}
	if st := hqGit(t, r.clone, "status", "--porcelain", "--untracked-files=no"); st != "" {
		t.Fatalf("worktree not clean after abort: %q", st)
	}
	if got := r.originTip(); got != old {
		t.Fatalf("origin moved to %s", got)
	}
	if files, _ := filepath.Glob(filepath.Join(asyncpreflight.Dir(rigPath), "*")); len(files) != 0 {
		t.Fatalf("no preflight marker may exist: %v", files)
	}
}

// The rebase record reaches a new async preflight marker and the MR
// description lines, and both parse back (hq-57ol36).
func TestDoneRebase_RecordOnMarkerAndMR(t *testing.T) {
	stubLaunch(t, nil)
	head := strings.Repeat("b", 40)
	rec := asyncpreflight.RebaseRecord{Rebased: true, From: strings.Repeat("a", 40), Onto: strings.Repeat("e", 40), Behind: 3}
	sub, err := startAsyncPreflightForDone(asyncSettings(true), t.TempDir(), "kasb_core", "kasb-x.1", "polecat/nux/kasb-x.1", "/w", "", fakeRev(head),
		func() (string, error) { return head, nil }, func() (string, error) { return "", nil },
		[]string{"--requirement", "R"}, time.Now(), rec)
	if err != nil {
		t.Fatal(err)
	}
	m, err := asyncpreflight.Load(sub.MarkerPath)
	if err != nil {
		t.Fatal(err)
	}
	if m.RebaseRecord != rec {
		t.Fatalf("marker record %+v, want %+v", m.RebaseRecord, rec)
	}
	desc := "branch: polecat/nux/kasb-x.1\ntarget: main\nsource_issue: kasb-x.1\ncommit_sha: " + head +
		asyncpreflight.DescriptionFields(sub.MarkerPath) + rec.DescriptionFields()
	f := asyncpreflight.ParseMRFields(desc)
	if f.Rebase != rec || f.CommitSHA != head || f.RunPath != sub.MarkerPath {
		t.Fatalf("MR fields %+v, want rebase %+v", f, rec)
	}
}

// retireWorktreeAsyncPreflights retires a run still starting in the worktree
// through asyncpreflight's own stop path, and leaves other worktrees alone.
func TestRetireWorktreeAsyncPreflights(t *testing.T) {
	r := newHQRebaseRig(t, map[string]string{"README": "base\n"}, map[string]string{"work.txt": "work\n"})
	rigPath := t.TempDir()
	top := hqGit(t, r.clone, "rev-parse", "--show-toplevel")
	now := time.Now().UTC().Format(time.RFC3339Nano)
	mk := func(source, worktree string) string {
		head := hqGit(t, r.clone, "rev-parse", "HEAD")
		p, err := asyncpreflight.MarkerPath(rigPath, source, head)
		if err != nil {
			t.Fatal(err)
		}
		if err := asyncpreflight.Create(p, &asyncpreflight.Marker{SchemaVersion: asyncpreflight.SchemaVersion, Source: source, Head: head,
			Worktree: worktree, Status: asyncpreflight.StatusStarting, CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if why := retireWorktreeAsyncPreflights(rigPath, r.clone); why != "" {
		t.Fatalf("nothing running: %q", why)
	}
	mine := mk("kasb-x.1", top)
	theirs := mk("kasb-y.1", filepath.Join(t.TempDir(), "other-polecat"))
	if why := retireWorktreeAsyncPreflights(rigPath, r.clone); why != "" {
		t.Fatalf("retire: %q", why)
	}
	if m, _ := asyncpreflight.Load(mine); m == nil || m.Status != asyncpreflight.StatusError {
		t.Fatalf("own run not retired: %+v", m)
	}
	if m, _ := asyncpreflight.Load(theirs); m == nil || m.Status != asyncpreflight.StatusStarting {
		t.Fatalf("another worktree's run was touched: %+v", m)
	}
}
