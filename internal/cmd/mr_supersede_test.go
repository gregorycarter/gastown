package cmd

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

type fakeSupersedeBeads struct {
	pending  []*beads.Issue
	findErr  error
	closed   map[string]string
	updates  map[string]beads.UpdateOptions
	comments map[string]string
}

func (f *fakeSupersedeBeads) FindPendingMRsForIssue(string) ([]*beads.Issue, error) {
	return f.pending, f.findErr
}

func (f *fakeSupersedeBeads) CloseWithReason(reason string, ids ...string) error {
	if f.closed == nil {
		f.closed = map[string]string{}
	}
	for _, id := range ids {
		f.closed[id] = reason
	}
	return nil
}

func (f *fakeSupersedeBeads) AddComment(id, comment string) error {
	if f.comments == nil {
		f.comments = map[string]string{}
	}
	f.comments[id] = comment
	return nil
}

func (f *fakeSupersedeBeads) Update(id string, opts beads.UpdateOptions) error {
	if f.updates == nil {
		f.updates = map[string]beads.UpdateOptions{}
	}
	f.updates[id] = opts
	return nil
}

const (
	shaInfra   = "7886604084b64cdbcedca81bd360f11c89d906ce"
	shaProduct = "a1fa371f4558ddb246c508995a9064391adb3704"
	shaOld     = "1111111111111111111111111111111111111111"
)

func supersedeMR(id, status, branch, sha string, labels ...string) *beads.Issue {
	desc := "branch: " + branch + "\ntarget: main\nsource_issue: kasb-v8kpn\nrig: kasb_core"
	if sha != "" {
		desc += "\ncommit_sha: " + sha
	}
	return &beads.Issue{ID: id, Status: status, Description: desc,
		Labels: append([]string{"gt:merge-request"}, labels...)}
}

// onTargetSet answers from a fixed set of landed heads; every call is recorded.
func onTargetSet(landed ...string) (headOnTargetFunc, *[]string) {
	var calls []string
	set := map[string]bool{}
	for _, h := range landed {
		set[h] = true
	}
	return func(target, head string) (bool, error) {
		calls = append(calls, target+"@"+head)
		return set[head], nil
	}, &calls
}

// The 30 Nov kasb-v8kpn case: a split bead with an infra half and a product
// half on different branches. Submitting the product half must not close the
// infra MR, whether or not the lander has already pushed it.
func TestSupersede_SplitPairDifferentBranchesIsNeverClosed(t *testing.T) {
	for _, infraLanded := range []bool{false, true} {
		bd := &fakeSupersedeBeads{pending: []*beads.Issue{
			supersedeMR("kasb-wisp-lb1rai", "open", "polecat/vault/kasb-v8kpn+infra10", shaInfra),
			supersedeMR("kasb-wisp-1uhcdb", "open", "polecat/vault/kasb-v8kpn+mx3kqptz", shaProduct),
		}}
		var landed []string
		if infraLanded {
			landed = append(landed, shaInfra)
		}
		onTarget, calls := onTargetSet(landed...)
		res := supersedeEarlierMRs(bd, onTarget, "kasb-v8kpn", "kasb-wisp-1uhcdb", shaProduct,
			"polecat/vault/kasb-v8kpn+mx3kqptz", io.Discard)
		if len(bd.closed) != 0 || len(res.Superseded) != 0 {
			t.Fatalf("infraLanded=%v: closed %v; a split bead's other half must stay open", infraLanded, bd.closed)
		}
		if !strings.HasPrefix(res.Kept["kasb-wisp-lb1rai"], "different branch") {
			t.Fatalf("infraLanded=%v: kept reason = %q", infraLanded, res.Kept["kasb-wisp-lb1rai"])
		}
		if len(*calls) != 0 {
			t.Fatalf("a different-branch MR needs no target check, got %v", *calls)
		}
		if len(bd.updates) != 0 {
			t.Fatalf("no labels to carry, got updates %v", bd.updates)
		}
	}
}

// The bead's main case: a blocked same-branch predecessor is superseded; its
// staging-hold moves to the new MR, its needs-repair does not.
func TestSupersede_SameBranchBlockedPredecessorClosedAndStagingHoldCarried(t *testing.T) {
	branch := "polecat/vault/kasb-x+abc"
	bd := &fakeSupersedeBeads{pending: []*beads.Issue{
		supersedeMR("kasb-wisp-old", "blocked", branch, shaOld, "needs-repair", "staging-hold"),
		supersedeMR("kasb-wisp-new", "open", branch, shaProduct),
	}}
	onTarget, calls := onTargetSet()
	res := supersedeEarlierMRs(bd, onTarget, "kasb-x", "kasb-wisp-new", shaProduct, branch, io.Discard)
	if got := bd.closed["kasb-wisp-old"]; got != "superseded by kasb-wisp-new (a1fa371f4)" {
		t.Fatalf("close reason = %q", got)
	}
	if _, ok := bd.closed["kasb-wisp-new"]; ok {
		t.Fatal("closed the new MR")
	}
	if len(*calls) != 1 || (*calls)[0] != "main@"+shaOld {
		t.Fatalf("target checks = %v, want the old head on main", *calls)
	}
	up, ok := bd.updates["kasb-wisp-new"]
	if !ok || up.Status == nil || *up.Status != "blocked" {
		t.Fatalf("new MR update = %+v, want blocked", up)
	}
	if strings.Join(up.AddLabels, ",") != "staging-hold" || strings.Join(res.Carried, ",") != "staging-hold" {
		t.Fatalf("carried %v / %v, want only staging-hold", up.AddLabels, res.Carried)
	}
}

func TestSupersede_SameBranchKeptCases(t *testing.T) {
	branch := "polecat/vault/kasb-x+abc"
	tests := []struct {
		name     string
		old      *beads.Issue
		onTarget headOnTargetFunc
		want     string
	}{
		{"head already on target (lander pushed it)", supersedeMR("kasb-wisp-old", "open", branch, shaOld),
			func(string, string) (bool, error) { return true, nil }, "already on main"},
		{"target check failed", supersedeMR("kasb-wisp-old", "open", branch, shaOld),
			func(string, string) (bool, error) { return false, errors.New("fetch failed") }, "could not check"},
		{"lander marked it landed-unproven", supersedeMR("kasb-wisp-old", "blocked", branch, shaOld, "landed-unproven"),
			func(string, string) (bool, error) { return false, nil }, "carries landed-unproven"},
		{"landed mechanically", supersedeMR("kasb-wisp-old", "blocked", branch, shaOld, "landed-mechanically"),
			func(string, string) (bool, error) { return false, nil }, "carries landed-mechanically"},
		{"operator decision", supersedeMR("kasb-wisp-old", "blocked", branch, shaOld, "needs-operator"),
			func(string, string) (bool, error) { return false, nil }, "carries needs-operator"},
		{"in progress at the refinery", supersedeMR("kasb-wisp-old", "in_progress", branch, shaOld),
			func(string, string) (bool, error) { return false, nil }, "status in_progress"},
		{"no commit_sha", supersedeMR("kasb-wisp-old", "open", branch, ""),
			func(string, string) (bool, error) { return false, nil }, "no commit_sha"},
		{"no git access", supersedeMR("kasb-wisp-old", "open", branch, shaOld), nil, "no git access"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bd := &fakeSupersedeBeads{pending: []*beads.Issue{tt.old, supersedeMR("kasb-wisp-new", "open", branch, shaProduct)}}
			res := supersedeEarlierMRs(bd, tt.onTarget, "kasb-x", "kasb-wisp-new", shaProduct, branch, io.Discard)
			if len(bd.closed) != 0 {
				t.Fatalf("closed %v, want none", bd.closed)
			}
			if !strings.Contains(res.Kept["kasb-wisp-old"], tt.want) {
				t.Fatalf("kept reason = %q, want it to contain %q", res.Kept["kasb-wisp-old"], tt.want)
			}
		})
	}
}

func TestSupersede_ListErrorSupersedesNothing(t *testing.T) {
	bd := &fakeSupersedeBeads{findErr: errors.New("dolt down")}
	res := supersedeEarlierMRs(bd, nil, "kasb-x", "kasb-wisp-new", shaProduct, "b", io.Discard)
	if len(bd.closed) != 0 || len(res.Superseded) != 0 {
		t.Fatalf("closed %v", bd.closed)
	}
}

// The source's awaiting-merge label names the MR this gt done created, even
// when that MR is blocked (carried staging-hold) and another half is open.
func TestDecideMRHold_PrefersTheMRJustCreated(t *testing.T) {
	newMR := supersedeMR("kasb-wisp-new", "blocked", "b2", shaProduct, "staging-hold")
	other := supersedeMR("kasb-wisp-infra", "open", "b1", shaInfra)
	bd := &fakeAwaitingMergeBeads{openMRs: []*beads.Issue{newMR, other}}
	got := decideMRHold(bd, true, ExitCompleted, "kasb-v8kpn", &beads.Issue{ID: "kasb-v8kpn"}, "kasb-wisp-new")
	if !got.Hold || got.MRID != "kasb-wisp-new" {
		t.Fatalf("decision = %+v, want hold for kasb-wisp-new", got)
	}
	got = decideMRHold(bd, true, ExitCompleted, "kasb-v8kpn", &beads.Issue{ID: "kasb-v8kpn"}, "")
	if got.MRID != "kasb-wisp-infra" {
		t.Fatalf("without a preference the newest open MR wins, got %+v", got)
	}
}

// Holds carry from a same-branch predecessor even when it is kept (here its
// head could not be checked), so the new MR is never less held.
func TestSupersede_StagingHoldCarriedFromKeptPredecessor(t *testing.T) {
	branch := "polecat/vault/kasb-x+abc"
	bd := &fakeSupersedeBeads{pending: []*beads.Issue{
		supersedeMR("kasb-wisp-old", "blocked", branch, shaOld, "staging-hold"),
		supersedeMR("kasb-wisp-new", "open", branch, shaProduct),
	}}
	res := supersedeEarlierMRs(bd, func(string, string) (bool, error) { return false, errors.New("fetch failed") },
		"kasb-x", "kasb-wisp-new", shaProduct, branch, io.Discard)
	if len(bd.closed) != 0 {
		t.Fatalf("closed %v", bd.closed)
	}
	up := bd.updates["kasb-wisp-new"]
	if up.Status == nil || *up.Status != "blocked" || strings.Join(res.Carried, ",") != "staging-hold" {
		t.Fatalf("update %+v carried %v, want blocked + staging-hold", up, res.Carried)
	}
}

// A person-set hold keeps the predecessor as the record and moves onto the new MR.
func TestSupersede_PersonHoldsKeptAndCarried(t *testing.T) {
	branch := "polecat/vault/kasb-x+abc"
	for _, hold := range mrPersonHoldLabels {
		bd := &fakeSupersedeBeads{pending: []*beads.Issue{
			supersedeMR("kasb-wisp-old", "blocked", branch, shaOld, hold),
			supersedeMR("kasb-wisp-new", "open", branch, shaProduct),
		}}
		res := supersedeEarlierMRs(bd, func(string, string) (bool, error) { return false, nil },
			"kasb-x", "kasb-wisp-new", shaProduct, branch, io.Discard)
		if len(bd.closed) != 0 || res.Kept["kasb-wisp-old"] != "carries "+hold {
			t.Fatalf("%s: closed %v kept %q", hold, bd.closed, res.Kept["kasb-wisp-old"])
		}
		up := bd.updates["kasb-wisp-new"]
		if up.Status == nil || *up.Status != "blocked" || strings.Join(up.AddLabels, ",") != hold {
			t.Fatalf("%s: new MR update %+v", hold, up)
		}
		if c := bd.comments["kasb-wisp-new"]; !strings.Contains(c, "kasb-wisp-old") || !strings.Contains(c, "Release THIS MR") {
			t.Fatalf("%s: comment %q should name the kept predecessor", hold, c)
		}
	}
}

// Holds on a DIFFERENT branch (the other half of a split bead) are not carried.
func TestSupersede_OtherBranchHoldsAreNotCarried(t *testing.T) {
	bd := &fakeSupersedeBeads{pending: []*beads.Issue{
		supersedeMR("kasb-wisp-infra", "blocked", "polecat/vault/kasb-x+infra", shaInfra, "staging-hold"),
		supersedeMR("kasb-wisp-new", "open", "polecat/vault/kasb-x+prod", shaProduct),
	}}
	supersedeEarlierMRs(bd, func(string, string) (bool, error) { return false, nil },
		"kasb-x", "kasb-wisp-new", shaProduct, "polecat/vault/kasb-x+prod", io.Discard)
	if len(bd.closed) != 0 || len(bd.updates) != 0 {
		t.Fatalf("closed %v updates %v", bd.closed, bd.updates)
	}
}

func TestDoneHoldMR_PrefersThisProcessMR(t *testing.T) {
	old := doneSubmittedMRID
	t.Cleanup(func() { doneSubmittedMRID = old })
	doneSubmittedMRID = "kasb-wisp-new"
	if got := doneHoldMR(nil, ""); got != "kasb-wisp-new" {
		t.Fatalf("doneHoldMR = %q", got)
	}
	doneSubmittedMRID = ""
	if got := doneHoldMR(nil, ""); got != "" {
		t.Fatalf("doneHoldMR = %q, want empty", got)
	}
}
