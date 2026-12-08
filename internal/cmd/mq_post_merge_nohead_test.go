package cmd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/refinery"
)

// fakeNoHeadGit adds the landed-sha surface to fakeMQPostMergeGit.
type fakeNoHeadGit struct {
	fakeMQPostMergeGit
	tip      string
	fetchErr error
	onTip    map[string]string // short or full sha -> full sha on the tip
	grepSHA  map[string]string // source bead -> commit naming it
	checked  []string
}

func (g *fakeNoHeadGit) FetchTargetTip(_, _ string) (string, error) { return g.tip, g.fetchErr }

func (g *fakeNoHeadGit) CommitOnTip(sha, tip string) (string, error) {
	g.checked = append(g.checked, sha)
	if tip != g.tip {
		return "", fmt.Errorf("unexpected tip %s", tip)
	}
	if full, ok := g.onTip[sha]; ok {
		return full, nil
	}
	return "", fmt.Errorf("commit %s is not an ancestor of %s", sha, tip)
}

func (g *fakeNoHeadGit) IssueCommitOnTip(_, issueID string) (string, error) {
	return g.grepSHA[issueID], nil
}

func noHeadTestRig(t *testing.T, landLog string) string {
	t.Helper()
	town := t.TempDir()
	rigPath := filepath.Join(town, "kasb_core")
	if err := os.MkdirAll(filepath.Join(town, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(rigPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if landLog != "" {
		if err := os.WriteFile(filepath.Join(town, "logs", "kasb_core_land.log"), []byte(landLog), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return rigPath
}

func noHeadMR() *refinery.MergeRequest {
	return &refinery.MergeRequest{ID: "kasb-wisp-8ufcg", Branch: "polecat/x/kasb-qyar.377", IssueID: "kasb-qyar.377", TargetBranch: "main"}
}

func quietPostMergeLog(t *testing.T) *[]string {
	t.Helper()
	var lines []string
	old := mqPostMergeLogf
	mqPostMergeLogf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { mqPostMergeLogf = old })
	return &lines
}

// hq-nd0bpp: a no-head MR with a valid land-log sha on main closes, with the
// newest matching line's landed sha as its receipt.
func TestRunVerifiedMQPostMergeNoHeadLandLogClosesSource(t *testing.T) {
	logs := quietPostMergeLog(t)
	landed := strings.Repeat("3", 40)
	rigPath := noHeadTestRig(t, strings.Join([]string{
		"11:36:52Z STAGING-HOLD kasb-wisp-8ufcg (kasb-qyar.377): design path",
		"09:00:00Z LANDED kasb-wisp-8ufcg (kasb-qyar.377, operator): 111111111 -> main 222222222",
		"11:54:39Z LANDED kasb-wisp-8ufcg (kasb-qyar.377, operator): 362a7d202 -> main 362a7d202",
		"11:55:00Z LANDED kasb-wisp-other (kasb-qyar.378, dust): aaaaaaaaa -> main bbbbbbbbb",
		"",
	}, "\n"))
	mr := noHeadMR()
	manager := &fakeMQPostMergeManager{mr: mr}
	g := &fakeNoHeadGit{tip: strings.Repeat("f", 40), onTip: map[string]string{"362a7d202": landed}}

	result, cleanup, err := runVerifiedMQPostMerge(manager, rigPath, g, mr.ID, false)
	if err != nil {
		t.Fatalf("no-head MR with a valid land-log sha refused: %v (log %v)", err, *logs)
	}
	if !manager.postMergeCalled || !result.SourceIssueClosed || manager.postMergeMR.MergeCommit != landed {
		t.Fatalf("source not closed with the landed receipt: called=%v mr=%+v", manager.postMergeCalled, manager.postMergeMR)
	}
	if len(g.checked) != 1 || g.checked[0] != "362a7d202" {
		t.Fatalf("checked %v, want only the newest LANDED line's landed sha", g.checked)
	}
	if len(g.ensuredCommits) != 0 || len(g.verifiedCommits) != 0 {
		t.Fatalf("submitted-head proof ran for a no-head MR: %+v", g.fakeMQPostMergeGit)
	}
	if !cleanup.NoHead || len(g.deletedBranches) != 0 || len(g.localDeleted) != 0 {
		t.Fatalf("no-head branch must be kept: cleanup=%+v deleted=%v", cleanup, g.deletedBranches)
	}
}

// hq-nd0bpp: nothing verifies (land-log sha not on main, no caller sha, no
// commit names the source) -> still refuses, closes nothing, logs why.
func TestRunVerifiedMQPostMergeNoHeadUnverifiableRefuses(t *testing.T) {
	logs := quietPostMergeLog(t)
	rigPath := noHeadTestRig(t, "11:54:39Z LANDED kasb-wisp-8ufcg (kasb-qyar.377, operator): 362a7d202 -> main 362a7d202\n")
	mr := noHeadMR()
	manager := &fakeMQPostMergeManager{mr: mr}
	g := &fakeNoHeadGit{tip: strings.Repeat("f", 40)}

	_, _, err := runVerifiedMQPostMerge(manager, rigPath, g, mr.ID, false)
	if err == nil || !strings.Contains(err.Error(), "missing submitted commit_sha") || !strings.Contains(err.Error(), "no landed sha verified") {
		t.Fatalf("err = %v, want a refusal naming the missing head and the failed sources", err)
	}
	for _, want := range []string{"not an ancestor", "git log --grep kasb-qyar.377"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("refusal %q does not explain %q", err, want)
		}
	}
	if manager.postMergeCalled || mr.MergeCommit != "" || len(g.deletedBranches) != 0 {
		t.Fatal("unverifiable no-head MR mutated closure or branch")
	}
	if len(*logs) == 0 {
		t.Fatal("refusal reasons were not logged")
	}
}

func TestVerifyNoHeadMQPostMergeLandingSources(t *testing.T) {
	quietPostMergeLog(t)
	tip := strings.Repeat("f", 40)
	full := func(c string) string { return strings.Repeat(c, 40) }

	t.Run("caller --landed wins", func(t *testing.T) {
		old := mqPostMergeLanded
		t.Cleanup(func() { mqPostMergeLanded = old })
		mqPostMergeLanded = "abcdef123"
		rigPath := noHeadTestRig(t, "11:54:39Z LANDED kasb-wisp-8ufcg (kasb-qyar.377, operator): 362a7d202 -> main 362a7d202\n")
		g := &fakeNoHeadGit{tip: tip, onTip: map[string]string{"abcdef123": full("a"), "362a7d202": full("3")}}
		got, err := verifyNoHeadMQPostMergeLanding(g, rigPath, noHeadMR(), "main")
		if err != nil || got != full("a") {
			t.Fatalf("got %q, %v; want the caller's landed sha", got, err)
		}
	})

	t.Run("git log grep fallback", func(t *testing.T) {
		rigPath := noHeadTestRig(t, "")
		g := &fakeNoHeadGit{tip: tip, grepSHA: map[string]string{"kasb-qyar.377": full("9")}, onTip: map[string]string{full("9"): full("9")}}
		got, err := verifyNoHeadMQPostMergeLanding(g, rigPath, noHeadMR(), "main")
		if err != nil || got != full("9") {
			t.Fatalf("got %q, %v; want the commit naming the source bead", got, err)
		}
	})

	t.Run("land log line for another source is skipped", func(t *testing.T) {
		rigPath := noHeadTestRig(t, "11:54:39Z LANDED kasb-wisp-8ufcg (kasb-other, operator): 362a7d202 -> main 362a7d202\n")
		g := &fakeNoHeadGit{tip: tip, onTip: map[string]string{"362a7d202": full("3")}}
		if got, err := verifyNoHeadMQPostMergeLanding(g, rigPath, noHeadMR(), "main"); err == nil {
			t.Fatalf("accepted %q from a line naming another source", got)
		}
	})

	t.Run("land log line onto another target is skipped", func(t *testing.T) {
		rigPath := noHeadTestRig(t, "11:54:39Z LANDED kasb-wisp-8ufcg (kasb-qyar.377, operator): 362a7d202 -> release 362a7d202\n")
		g := &fakeNoHeadGit{tip: tip, onTip: map[string]string{"362a7d202": full("3")}}
		if got, err := verifyNoHeadMQPostMergeLanding(g, rigPath, noHeadMR(), "main"); err == nil {
			t.Fatalf("accepted %q from a line onto another target", got)
		}
	})

	t.Run("fetch failure refuses", func(t *testing.T) {
		rigPath := noHeadTestRig(t, "11:54:39Z LANDED kasb-wisp-8ufcg (kasb-qyar.377, operator): 362a7d202 -> main 362a7d202\n")
		g := &fakeNoHeadGit{tip: tip, fetchErr: errors.New("offline"), onTip: map[string]string{"362a7d202": full("3")}}
		if got, err := verifyNoHeadMQPostMergeLanding(g, rigPath, noHeadMR(), "main"); err == nil {
			t.Fatalf("accepted %q without a fetched target", got)
		}
	})
}
