package cmd

import (
	"errors"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/refinery"
)

type fakeMQPostMergeManager struct {
	mr              *refinery.MergeRequest
	findErr         error
	postMergeErr    error
	postMergeCalled bool
	postMergeMR     *refinery.MergeRequest
}

func (m *fakeMQPostMergeManager) FindMRForPostMerge(string) (*refinery.MergeRequest, error) {
	if m.findErr != nil {
		return nil, m.findErr
	}
	return m.mr, nil
}

func (m *fakeMQPostMergeManager) PostMergeMR(mr *refinery.MergeRequest) (*refinery.PostMergeResult, error) {
	m.postMergeCalled = true
	m.postMergeMR = mr
	if m.postMergeErr != nil {
		return nil, m.postMergeErr
	}
	return &refinery.PostMergeResult{MR: m.mr, MRClosed: true, SourceIssueClosed: true, SourceIssueID: m.mr.IssueID}, nil
}

type fakeMQPostMergeGit struct {
	verifyErr  error
	openPR     bool
	deleteErr  error
	remoteTip  string
	localHead  string
	tipErr     error
	targetTip  string
	receiptErr error
	ensureErr  error

	verifiedCommits []string
	deletedBranches []string
	deletedHeads    []string
	localDeleted    []string
	seriesBases     []string
	seriesLanded    []string
	ensuredBranches []string
	ensuredCommits  []string
}

func (g *fakeMQPostMergeGit) EnsureSubmittedCommit(_, branch, commit string) error {
	g.ensuredBranches = append(g.ensuredBranches, branch)
	g.ensuredCommits = append(g.ensuredCommits, commit)
	return g.ensureErr
}

func TestRunVerifiedMQPostMergeObtainsOriginalObjectBeforeProof(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(map[bool]string{false: "available", true: "unavailable"}[fails], func(t *testing.T) {
			mr := testMQPostMergeMR()
			manager := &fakeMQPostMergeManager{mr: mr}
			proof := &fakeMQPostMergeGit{}
			if fails {
				proof.ensureErr = errors.New("recorded source branch has a different head")
			}
			_, _, err := runVerifiedMQPostMerge(manager, t.TempDir(), proof, mr.ID, false)
			if len(proof.ensuredBranches) != 1 || proof.ensuredBranches[0] != mr.Branch ||
				len(proof.ensuredCommits) != 1 || proof.ensuredCommits[0] != mr.CommitSHA {
				t.Fatalf("source custody changed: %+v", proof)
			}
			if fails {
				if err == nil || manager.postMergeCalled || len(proof.verifiedCommits) != 0 ||
					len(proof.deletedBranches) != 0 || len(proof.localDeleted) != 0 || mr.MergeCommit != "" {
					t.Fatalf("unavailable original must preserve records and branch: err=%v proof=%+v mr=%+v", err, proof, mr)
				}
			} else if err != nil || !manager.postMergeCalled || len(proof.verifiedCommits) != 1 {
				t.Fatalf("available original must continue through native proof: err=%v proof=%+v", err, proof)
			}
		})
	}
}

func (g *fakeMQPostMergeGit) VerifyPushedCommitReachableFromPushTarget(_, _, commit string) error {
	g.verifiedCommits = append(g.verifiedCommits, commit)
	return g.verifyErr
}

func (g *fakeMQPostMergeGit) VerifySubmittedWorkLanded(_, _, commit string) error {
	g.verifiedCommits = append(g.verifiedCommits, commit)
	return g.verifyErr
}

func (g *fakeMQPostMergeGit) HasOpenPullRequest(git.PullRequestRef) bool {
	return g.openPR
}

func (g *fakeMQPostMergeGit) PushRemoteBranchTip(_, _ string) (string, error) {
	return g.remoteTip, g.tipErr
}

func (g *fakeMQPostMergeGit) Rev(string) (string, error) { return g.localHead, nil }

func (g *fakeMQPostMergeGit) SubmittedWorkLandingReceipt(_, _, commit string) (string, error) {
	g.verifiedCommits = append(g.verifiedCommits, commit)
	if g.verifyErr != nil {
		return "", g.verifyErr
	}
	if g.receiptErr != nil {
		return "", g.receiptErr
	}
	if g.targetTip != "" {
		return g.targetTip, nil
	}
	return commit, nil
}

func (g *fakeMQPostMergeGit) SubmittedSeriesLandingReceipt(remote, branch, commit, base string) (string, error) {
	g.seriesBases = append(g.seriesBases, base)
	return g.SubmittedWorkLandingReceipt(remote, branch, commit)
}

func (g *fakeMQPostMergeGit) SubmittedSeriesLandedReceipt(remote, branch, commit, base, landed string) (string, error) {
	g.seriesBases = append(g.seriesBases, base)
	g.seriesLanded = append(g.seriesLanded, landed)
	if _, err := g.SubmittedWorkLandingReceipt(remote, branch, commit); err != nil {
		return "", err
	}
	return landed, nil
}

// kasb-6fa8o: --landed routes a batch member to the landed-pinned proof and
// records the exact landed commit, not the batch tip.
func TestRunVerifiedMQPostMergeLandedSeriesProof(t *testing.T) {
	original := strings.Repeat("a", 40)
	base := strings.Repeat("b", 40)
	member := strings.Repeat("c", 40)
	tip := strings.Repeat("d", 40)
	old := mqPostMergeLanded
	t.Cleanup(func() { mqPostMergeLanded = old })

	mqPostMergeLanded = member
	mr := &refinery.MergeRequest{ID: "kasb-mr", Branch: "polecat/x/kasb-1", TargetBranch: "main", CommitSHA: original}
	proof := &fakeMQPostMergeGit{targetTip: tip}
	if err := verifyMQPostMergeProofWithBase(proof, mr, base); err != nil {
		t.Fatal(err)
	}
	if mr.MergeCommit != member || len(proof.seriesLanded) != 1 || proof.seriesLanded[0] != member || proof.seriesBases[0] != base {
		t.Fatalf("merge commit %s, landed %v, bases %v; want the member's landed commit", mr.MergeCommit, proof.seriesLanded, proof.seriesBases)
	}

	// --landed without --pre-landing-base is refused before any proof runs.
	mr2 := &refinery.MergeRequest{ID: "kasb-mr2", Branch: "polecat/x/kasb-2", TargetBranch: "main", CommitSHA: original}
	proof2 := &fakeMQPostMergeGit{targetTip: tip}
	if err := verifyMQPostMergeProofWithBase(proof2, mr2, ""); err == nil || !strings.Contains(err.Error(), "--landed needs --pre-landing-base") {
		t.Fatalf("err = %v", err)
	}
}

func TestRunVerifiedMQPostMergeExplicitSeriesProof(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(map[bool]string{false: "proved", true: "unproved"}[fails], func(t *testing.T) {
			original := strings.Repeat("a", 40)
			base := strings.Repeat("b", 40)
			landed := strings.Repeat("c", 40)
			mr := &refinery.MergeRequest{ID: "kasb-mr", Branch: "operator/work", TargetBranch: "main", CommitSHA: original}
			manager := &fakeMQPostMergeManager{mr: mr}
			proof := &fakeMQPostMergeGit{targetTip: landed}
			if fails {
				proof.receiptErr = errors.New("final submitted content missing")
			}
			_, _, err := runVerifiedMQPostMergeWithBase(manager, t.TempDir(), proof, mr.ID, true, base)
			if len(proof.seriesBases) != 1 || proof.seriesBases[0] != base || len(proof.verifiedCommits) != 1 || proof.verifiedCommits[0] != original {
				t.Fatalf("source/base identity changed: %+v", proof)
			}
			if mr.CommitSHA != original {
				t.Fatal("submitted source HEAD must never be rewritten")
			}
			if fails {
				if err == nil || manager.postMergeCalled || len(proof.deletedBranches) != 0 {
					t.Fatalf("failed series proof must not close or delete: err=%v proof=%+v", err, proof)
				}
			} else if err != nil || !manager.postMergeCalled || manager.postMergeMR.MergeCommit != landed {
				t.Fatalf("proved snapshot must become native receipt: err=%v mr=%+v", err, manager.postMergeMR)
			}
		})
	}
}

func (g *fakeMQPostMergeGit) DeleteRemoteBranchIfAt(_, branch, expectedHash string) error {
	g.deletedBranches = append(g.deletedBranches, branch)
	g.deletedHeads = append(g.deletedHeads, expectedHash)
	return g.deleteErr
}

func (g *fakeMQPostMergeGit) DeleteBranch(branch string, _ bool) error {
	g.localDeleted = append(g.localDeleted, branch)
	return nil
}

func testMQPostMergeMR() *refinery.MergeRequest {
	return &refinery.MergeRequest{
		ID:           "gt-mr-proof",
		Branch:       "polecat/test/gt-proof",
		Worker:       "polecats/test",
		IssueID:      "gt-proof",
		TargetBranch: "main",
		CommitSHA:    "abc123def456",
	}
}

func TestRunVerifiedMQPostMerge_ProofFailurePreservesRecordsAndBranch(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	rigGit := &fakeMQPostMergeGit{verifyErr: errors.New("not reachable")}

	_, _, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err == nil || !strings.Contains(err.Error(), "merge proof failed") {
		t.Fatalf("runVerifiedMQPostMerge error = %v, want merge proof failure", err)
	}
	if !strings.Contains(err.Error(), mgr.mr.CommitSHA) {
		t.Fatalf("proof error %q does not mention submitted head %s", err, mgr.mr.CommitSHA)
	}
	if mgr.postMergeCalled {
		t.Fatal("PostMerge called after failed proof")
	}
	if len(rigGit.deletedBranches) != 0 {
		t.Fatalf("remote branch deleted after failed proof: %v", rigGit.deletedBranches)
	}
	if len(rigGit.localDeleted) != 0 {
		t.Fatalf("local branch deleted after failed proof: %v", rigGit.localDeleted)
	}
}

func TestRunVerifiedMQPostMerge_VerifiedHeadClosesAndLeaseDeletes(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	rigGit := &fakeMQPostMergeGit{remoteTip: mgr.mr.CommitSHA, localHead: mgr.mr.CommitSHA}

	_, cleanup, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err != nil {
		t.Fatalf("runVerifiedMQPostMerge: %v", err)
	}
	if !mgr.postMergeCalled {
		t.Fatal("PostMerge was not called after successful proof")
	}
	if mgr.postMergeMR != mgr.mr {
		t.Fatal("PostMerge did not use the verified MR snapshot")
	}
	if len(rigGit.verifiedCommits) != 1 || rigGit.verifiedCommits[0] != mgr.mr.CommitSHA {
		t.Fatalf("verified commits = %v, want [%s]", rigGit.verifiedCommits, mgr.mr.CommitSHA)
	}
	if !cleanup.RemoteDeleted || len(rigGit.deletedBranches) != 1 || rigGit.deletedBranches[0] != mgr.mr.Branch {
		t.Fatalf("remote delete = cleanup=%+v branches=%v", cleanup, rigGit.deletedBranches)
	}
	if len(rigGit.deletedHeads) != 1 || rigGit.deletedHeads[0] != mgr.mr.CommitSHA {
		t.Fatalf("deleted heads = %v, want [%s]", rigGit.deletedHeads, mgr.mr.CommitSHA)
	}
	if !cleanup.LocalDeleted || len(rigGit.localDeleted) != 1 || rigGit.localDeleted[0] != mgr.mr.Branch {
		t.Fatalf("local delete = cleanup=%+v local=%v", cleanup, rigGit.localDeleted)
	}
}

func TestRunVerifiedMQPostMerge_SkipBranchDeleteStillRequiresProof(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	rigGit := &fakeMQPostMergeGit{}

	_, cleanup, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, true)
	if err != nil {
		t.Fatalf("runVerifiedMQPostMerge: %v", err)
	}
	if !mgr.postMergeCalled {
		t.Fatal("PostMerge was not called after successful proof")
	}
	if len(rigGit.verifiedCommits) != 1 || rigGit.verifiedCommits[0] != mgr.mr.CommitSHA {
		t.Fatalf("verified commits = %v, want [%s]", rigGit.verifiedCommits, mgr.mr.CommitSHA)
	}
	if !cleanup.Skipped {
		t.Fatalf("cleanup.Skipped = false, cleanup=%+v", cleanup)
	}
	if len(rigGit.deletedBranches) != 0 || len(rigGit.localDeleted) != 0 {
		t.Fatalf("branch deleted despite skip: remote=%v local=%v", rigGit.deletedBranches, rigGit.localDeleted)
	}
}

func TestRunVerifiedMQPostMerge_OpenPRSkipsRemoteDeleteAfterProof(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	rigGit := &fakeMQPostMergeGit{openPR: true, localHead: mgr.mr.CommitSHA}

	_, cleanup, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err != nil {
		t.Fatalf("runVerifiedMQPostMerge: %v", err)
	}
	if !mgr.postMergeCalled {
		t.Fatal("PostMerge was not called after successful proof")
	}
	if !cleanup.OpenPR {
		t.Fatalf("cleanup.OpenPR = false, cleanup=%+v", cleanup)
	}
	if len(rigGit.deletedBranches) != 0 {
		t.Fatalf("remote branch deleted despite open PR: %v", rigGit.deletedBranches)
	}
	if len(rigGit.localDeleted) != 1 || rigGit.localDeleted[0] != mgr.mr.Branch {
		t.Fatalf("local branch cleanup = %v, want [%s]", rigGit.localDeleted, mgr.mr.Branch)
	}
}

func TestRunVerifiedMQPostMerge_LeaseDeleteFailureReturnsAfterPostMerge(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	rigGit := &fakeMQPostMergeGit{remoteTip: mgr.mr.CommitSHA, deleteErr: errors.New("stale info")}

	_, _, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err == nil || !strings.Contains(err.Error(), "remote branch delete") {
		t.Fatalf("runVerifiedMQPostMerge error = %v, want remote branch delete failure", err)
	}
	if !mgr.postMergeCalled {
		t.Fatal("PostMerge was not called after successful proof")
	}
	if len(rigGit.deletedBranches) != 1 || rigGit.deletedBranches[0] != mgr.mr.Branch {
		t.Fatalf("remote delete attempts = %v, want [%s]", rigGit.deletedBranches, mgr.mr.Branch)
	}
	if len(rigGit.deletedHeads) != 1 || rigGit.deletedHeads[0] != mgr.mr.CommitSHA {
		t.Fatalf("delete lease heads = %v, want [%s]", rigGit.deletedHeads, mgr.mr.CommitSHA)
	}
	if len(rigGit.localDeleted) != 0 {
		t.Fatalf("local branch deleted after remote lease failure: %v", rigGit.localDeleted)
	}
}

func TestRunVerifiedMQPostMerge_MissingRemoteBranchIsIdempotentAfterProof(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	rigGit := &fakeMQPostMergeGit{localHead: mgr.mr.CommitSHA}

	_, cleanup, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err != nil {
		t.Fatalf("runVerifiedMQPostMerge: %v", err)
	}
	if !mgr.postMergeCalled {
		t.Fatal("PostMerge was not called after successful proof")
	}
	if !cleanup.AlreadyGone {
		t.Fatalf("cleanup.AlreadyGone = false, cleanup=%+v", cleanup)
	}
	if len(rigGit.deletedBranches) != 0 {
		t.Fatalf("remote branch delete attempted for missing branch: %v", rigGit.deletedBranches)
	}
}

func TestRunVerifiedMQPostMerge_MissingSubmittedHeadFailsClosed(t *testing.T) {
	mr := testMQPostMergeMR()
	mr.CommitSHA = ""
	mgr := &fakeMQPostMergeManager{mr: mr}
	rigGit := &fakeMQPostMergeGit{}

	_, _, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err == nil || !strings.Contains(err.Error(), "missing submitted commit_sha") {
		t.Fatalf("runVerifiedMQPostMerge error = %v, want missing submitted head", err)
	}
	if mgr.postMergeCalled {
		t.Fatal("PostMerge called with missing submitted head")
	}
	if len(rigGit.deletedBranches) != 0 {
		t.Fatalf("branch deleted with missing submitted head: %v", rigGit.deletedBranches)
	}
}

func TestRunVerifiedMQPostMerge_SourceTargetBranchFailsClosed(t *testing.T) {
	mr := testMQPostMergeMR()
	mr.Branch = "main"
	mr.TargetBranch = "main"
	mgr := &fakeMQPostMergeManager{mr: mr}
	rigGit := &fakeMQPostMergeGit{}

	_, _, err := runVerifiedMQPostMerge(mgr, t.TempDir(), rigGit, mgr.mr.ID, false)
	if err == nil || !strings.Contains(err.Error(), "matches target branch") {
		t.Fatalf("runVerifiedMQPostMerge error = %v, want source/target failure", err)
	}
	if mgr.postMergeCalled {
		t.Fatal("PostMerge called when source branch matched target")
	}
	if len(rigGit.deletedBranches) != 0 {
		t.Fatalf("branch deleted when source matched target: %v", rigGit.deletedBranches)
	}
}

func TestRunVerifiedMQPostMergePersistsRebasedLandingReceipt(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	g := &fakeMQPostMergeGit{targetTip: "fedcba9876543210", remoteTip: mgr.mr.CommitSHA, localHead: mgr.mr.CommitSHA}
	if _, _, err := runVerifiedMQPostMerge(mgr, t.TempDir(), g, mgr.mr.ID, true); err != nil {
		t.Fatal(err)
	}
	if mgr.postMergeMR.MergeCommit != g.targetTip {
		t.Fatalf("receipt=%q, want verified landed target %q", mgr.postMergeMR.MergeCommit, g.targetTip)
	}
	if mgr.postMergeMR.MergeCommit == mgr.postMergeMR.CommitSHA {
		t.Fatal("receipt incorrectly cites pre-rebase submitted SHA")
	}
}

func TestRunVerifiedMQPostMergeTargetReceiptFailurePreservesRecords(t *testing.T) {
	mgr := &fakeMQPostMergeManager{mr: testMQPostMergeMR()}
	g := &fakeMQPostMergeGit{receiptErr: errors.New("ref unavailable")}
	if _, _, err := runVerifiedMQPostMerge(mgr, t.TempDir(), g, mgr.mr.ID, false); err == nil {
		t.Fatal("missing durable receipt accepted")
	}
	if mgr.postMergeCalled || len(g.deletedBranches) > 0 || len(g.localDeleted) > 0 {
		t.Fatal("receipt failure mutated closure or branch")
	}
}

// hq-nd0bpp: an operator/no-head MR records no commit_sha. The lander passes the head it landed with
// --submitted-head; post-merge adopts it only for an empty commit_sha, only with --pre-landing-base,
// and then runs the same strict landed-series proof a recorded head gets.
func TestRunVerifiedMQPostMergeAdoptsLanderSubmittedHead(t *testing.T) {
	head := strings.Repeat("a", 40)
	base := strings.Repeat("b", 40)
	member := strings.Repeat("c", 40)
	oldHead, oldLanded := mqPostMergeSubmittedHead, mqPostMergeLanded
	t.Cleanup(func() { mqPostMergeSubmittedHead, mqPostMergeLanded = oldHead, oldLanded })

	t.Run("no-head MR is proved on the landed head", func(t *testing.T) {
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mqPostMergeSubmittedHead, mqPostMergeLanded = head, member
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member}
		if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base); err != nil {
			t.Fatal(err)
		}
		if mr.CommitSHA != head || !mgr.postMergeCalled || len(proof.seriesLanded) != 1 || proof.seriesLanded[0] != member ||
			len(proof.seriesBases) != 1 || proof.seriesBases[0] != base || len(proof.ensuredCommits) != 1 || proof.ensuredCommits[0] != head {
			t.Fatalf("want the strict landed proof on the lander's head: mr=%+v proof=%+v", mr, proof)
		}
	})

	t.Run("failed strict proof still refuses and preserves records", func(t *testing.T) {
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mqPostMergeSubmittedHead, mqPostMergeLanded = head, member
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member, verifyErr: errors.New("submitted delta does not give the landed tree")}
		if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base); err == nil || mgr.postMergeCalled {
			t.Fatalf("an unproved no-head MR must not close: err=%v called=%v", err, mgr.postMergeCalled)
		}
	})

	t.Run("recorded head wins; the flag is ignored", func(t *testing.T) {
		mr := testMQPostMergeMR()
		recorded := mr.CommitSHA
		mqPostMergeSubmittedHead, mqPostMergeLanded = head, member
		mgr := &fakeMQPostMergeManager{mr: mr}
		proof := &fakeMQPostMergeGit{targetTip: member}
		if _, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), proof, mr.ID, true, base); err != nil {
			t.Fatal(err)
		}
		if mr.CommitSHA != recorded || proof.ensuredCommits[0] != recorded {
			t.Fatalf("recorded head %s replaced: mr=%s ensured=%v", recorded, mr.CommitSHA, proof.ensuredCommits)
		}
	})

	t.Run("needs --pre-landing-base", func(t *testing.T) {
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mqPostMergeSubmittedHead, mqPostMergeLanded = head, ""
		mgr := &fakeMQPostMergeManager{mr: mr}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), &fakeMQPostMergeGit{}, mr.ID, true, "")
		if err == nil || !strings.Contains(err.Error(), "--submitted-head needs --pre-landing-base") || mgr.postMergeCalled {
			t.Fatalf("err=%v called=%v", err, mgr.postMergeCalled)
		}
	})

	t.Run("rejects a short or malformed sha", func(t *testing.T) {
		for _, bad := range []string{"abc1234", strings.Repeat("A", 40), strings.Repeat("g", 40)} {
			mr := testMQPostMergeMR()
			mr.CommitSHA = ""
			mqPostMergeSubmittedHead, mqPostMergeLanded = bad, member
			mgr := &fakeMQPostMergeManager{mr: mr}
			_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), &fakeMQPostMergeGit{}, mr.ID, true, base)
			if err == nil || !strings.Contains(err.Error(), "full lowercase 40-hex") || mgr.postMergeCalled {
				t.Fatalf("%q: err=%v called=%v", bad, err, mgr.postMergeCalled)
			}
		}
	})

	t.Run("no flag: still refuses as before", func(t *testing.T) {
		mr := testMQPostMergeMR()
		mr.CommitSHA = ""
		mqPostMergeSubmittedHead, mqPostMergeLanded = "", member
		mgr := &fakeMQPostMergeManager{mr: mr}
		_, _, err := runVerifiedMQPostMergeWithBase(mgr, t.TempDir(), &fakeMQPostMergeGit{}, mr.ID, true, base)
		if err == nil || !strings.Contains(err.Error(), "missing submitted commit_sha") || mgr.postMergeCalled {
			t.Fatalf("err=%v called=%v", err, mgr.postMergeCalled)
		}
	})
}
