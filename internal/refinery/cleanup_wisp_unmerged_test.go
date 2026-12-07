package refinery

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

type unmergedWispCall struct {
	workDir, branch, reason string
}

func stubUnmergedWispSeams(t *testing.T, otherPending bool, listErr error) *[]unmergedWispCall {
	t.Helper()
	oldClose, oldPending, oldFind := closeCleanupWispsForBranch, branchHasOtherPendingMR, findOpenCleanupWispsForBranch
	t.Cleanup(func() {
		closeCleanupWispsForBranch, branchHasOtherPendingMR, findOpenCleanupWispsForBranch = oldClose, oldPending, oldFind
	})
	findOpenCleanupWispsForBranch = func(_, branch string) ([]string, error) {
		if branch == "polecat/nux/no-wisp" {
			return nil, nil
		}
		return []string{"hq-wisp-clean1"}, nil
	}
	var calls []unmergedWispCall
	closeCleanupWispsForBranch = func(workDir, branch, reason string) ([]string, error) {
		calls = append(calls, unmergedWispCall{workDir, branch, reason})
		return []string{"hq-wisp-clean1"}, nil
	}
	branchHasOtherPendingMR = func(_ *beads.Beads, branch, exceptMRID string) (bool, error) {
		return otherPending, listErr
	}
	return &calls
}

// hq-2qdxu3: a rejected (unmerged) MR closes its branch's cleanup wisp with a
// reason naming the MR.
func TestCloseCleanupWispsForUnmergedMR_ClosesBranchWisp(t *testing.T) {
	calls := stubUnmergedWispSeams(t, false, nil)
	closed := closeCleanupWispsForUnmergedMR(nil, "/town/kasb_core/refinery/rig", io.Discard,
		"kasb-wisp-ab12", "polecat/nux/kasb-x@mx1", "rejected: staging rejected")
	if len(closed) != 1 || len(*calls) != 1 {
		t.Fatalf("closed=%v calls=%v, want one close", closed, *calls)
	}
	c := (*calls)[0]
	if c.branch != "polecat/nux/kasb-x@mx1" || c.workDir != "/town/kasb_core/refinery/rig" {
		t.Fatalf("call = %+v", c)
	}
	for _, want := range []string{"kasb-wisp-ab12", "closed unmerged", "rejected: staging rejected"} {
		if !strings.Contains(c.reason, want) {
			t.Fatalf("reason %q missing %q", c.reason, want)
		}
	}
}

func TestCloseCleanupWispsForUnmergedMR_SkipsWhenBranchStillHasPendingMR(t *testing.T) {
	calls := stubUnmergedWispSeams(t, true, nil)
	closeCleanupWispsForUnmergedMR(nil, "/w", io.Discard, "kasb-wisp-old", "polecat/nux/kasb-x@mx1", "superseded by kasb-wisp-new")
	if len(*calls) != 0 {
		t.Fatalf("a same-branch resubmission still owns the wisp; closed %v", *calls)
	}
}

func TestCloseCleanupWispsForUnmergedMR_SkipsMergedListErrorAndNoBranch(t *testing.T) {
	calls := stubUnmergedWispSeams(t, false, nil)
	closeCleanupWispsForUnmergedMR(nil, "/w", io.Discard, "kasb-wisp-a", "polecat/nux/b", string(CloseReasonMerged))
	closeCleanupWispsForUnmergedMR(nil, "/w", io.Discard, "kasb-wisp-a", "", "rejected: x")
	if len(*calls) != 0 {
		t.Fatalf("merged or branchless close must not touch wisps; got %v", *calls)
	}

	calls = stubUnmergedWispSeams(t, false, errors.New("dolt down"))
	closeCleanupWispsForUnmergedMR(nil, "/w", io.Discard, "kasb-wisp-a", "polecat/nux/b", "rejected: x")
	if len(*calls) != 0 {
		t.Fatalf("an unverifiable MR listing must leave the wisp open; got %v", *calls)
	}
}

// A branch with no open wisp is not worth an MR listing.
func TestCloseCleanupWispsForUnmergedMR_NoWispSkipsMRListing(t *testing.T) {
	calls := stubUnmergedWispSeams(t, false, nil)
	listed := false
	branchHasOtherPendingMR = func(*beads.Beads, string, string) (bool, error) {
		listed = true
		return false, nil
	}
	closeCleanupWispsForUnmergedMR(nil, "/w", io.Discard, "kasb-wisp-a", "polecat/nux/no-wisp", "rejected: x")
	if listed || len(*calls) != 0 {
		t.Fatalf("listed=%v calls=%v, want neither", listed, *calls)
	}
}
