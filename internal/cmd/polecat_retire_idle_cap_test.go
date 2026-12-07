package cmd

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/polecat"
)

// hq-0fjoiu item 4: polecat.max_idle_clean.

type fakeIdleWorker struct {
	eligible bool
	running  bool
	idleFor  time.Duration
	probeErr error
}

func idleCapRows(names ...string) []polecat.Retirement {
	rows := make([]polecat.Retirement, 0, len(names))
	for _, n := range names {
		rows = append(rows, polecat.Retirement{Rig: "kasb_core", Worker: n, Status: "retained", Reason: sessionRunningReason})
	}
	return rows
}

func fakeIdleCapOps(now time.Time, workers map[string]fakeIdleWorker, stopped *[]string) idleCapOps {
	return idleCapOps{
		probe: func(name string) (polecat.Retirement, bool, error) {
			w := workers[name]
			if w.probeErr != nil {
				return polecat.Retirement{}, false, w.probeErr
			}
			status := "retained"
			if w.eligible {
				status = "eligible"
			}
			return polecat.Retirement{Worker: name, Status: status}, w.running, nil
		},
		activity: func(name string) (time.Time, error) { return now.Add(-workers[name].idleFor), nil },
		stopAndRetire: func(name string) polecat.Retirement {
			*stopped = append(*stopped, name)
			return polecat.Retirement{Rig: "kasb_core", Worker: name, Status: "retired", Reason: "max_idle_clean=2: idle session stopped."}
		},
	}
}

func TestEnforceMaxIdleCleanRetiresLeastRecentlyActiveExcess(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	workers := map[string]fakeIdleWorker{
		"atom":    {eligible: true, running: true, idleFor: 5 * time.Hour},
		"chrome":  {eligible: true, running: true, idleFor: 3 * time.Hour},
		"crater":  {eligible: true, running: true, idleFor: 1 * time.Hour},
		"mutant":  {eligible: true, running: true, idleFor: 4 * time.Hour},
		"refuge":  {eligible: false, running: true, idleFor: 9 * time.Hour}, // working: not idle-clean
		"rust":    {probeErr: errors.New("dolt down"), idleFor: 9 * time.Hour},
		"stopped": {eligible: true, running: false, idleFor: 9 * time.Hour},
	}
	rows := idleCapRows("atom", "chrome", "crater", "mutant", "refuge", "rust", "stopped")
	rows = append(rows, polecat.Retirement{Worker: "brahmin", Status: "retained", Reason: "pending MR: kasb-wisp-wk894"})
	var stopped []string
	n := enforceMaxIdleClean(rows, 2, 10, now, fakeIdleCapOps(now, workers, &stopped))
	if n != 2 || len(stopped) != 2 || stopped[0] != "atom" || stopped[1] != "mutant" {
		t.Fatalf("retired %d, stopped %v", n, stopped)
	}
	if rows[0].Status != "retired" || rows[3].Status != "retired" || rows[1].Status != "retained" || rows[2].Status != "retained" {
		t.Fatalf("rows not replaced in place: %+v", rows)
	}
}

func TestEnforceMaxIdleCleanBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	three := map[string]fakeIdleWorker{
		"a": {eligible: true, running: true, idleFor: 3 * time.Hour},
		"b": {eligible: true, running: true, idleFor: 2 * time.Hour},
		"c": {eligible: true, running: true, idleFor: 1 * time.Hour},
	}
	cases := []struct {
		name    string
		workers map[string]fakeIdleWorker
		keep    int
		budget  int
		want    []string
	}{
		{"at the cap", three, 3, 10, nil},
		{"disabled", three, -1, 10, nil},
		{"budget spent", three, 0, 1, []string{"a"}},
		{"no budget", three, 0, 0, nil},
		{"keep zero", three, 0, 10, []string{"a", "b", "c"}},
		{"recently active session is counted but not stopped", map[string]fakeIdleWorker{
			"a": {eligible: true, running: true, idleFor: 3 * time.Hour},
			"b": {eligible: true, running: true, idleFor: 2 * time.Minute},
			"c": {eligible: true, running: true, idleFor: 1 * time.Minute},
		}, 1, 10, []string{"a"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stopped []string
			enforceMaxIdleClean(idleCapRows("a", "b", "c"), tc.keep, tc.budget, now, fakeIdleCapOps(now, tc.workers, &stopped))
			if len(stopped) != len(tc.want) {
				t.Fatalf("stopped %v, want %v", stopped, tc.want)
			}
			for i := range tc.want {
				if stopped[i] != tc.want[i] {
					t.Fatalf("stopped %v, want %v", stopped, tc.want)
				}
			}
		})
	}
}

// hq-0fjoiu item 2: the list path assesses only terminal or missing MRs and
// releases a stale hold.
func TestAssessListActiveMRs(t *testing.T) {
	fields := map[string]*beads.AgentFields{
		"brahmin": {ActiveMR: "kasb-wisp-wk894", LastSourceIssue: "kasb-a"},
		"raider":  {ActiveMR: "kasb-wisp-2z8dhr", LastSourceIssue: "kasb-qyar.121.29"},
		"thunder": {ActiveMR: "kasb-wisp-m8lmlw", LastSourceIssue: "kasb-28nq5"},
		"unsafe":  {ActiveMR: "kasb-wisp-unsafe", LastSourceIssue: "kasb-c"},
		"unread":  {ActiveMR: "hq-wisp-elsewhere", LastSourceIssue: "kasb-d"},
		"idle":    {},
	}
	var assessed []string
	gitReads := 0
	a := listActiveMRAssessor{
		lookup: func(ids []string) activeMRLookup {
			return activeMRLookup{
				Found: map[string]*beads.Issue{
					"kasb-wisp-wk894":  {ID: "kasb-wisp-wk894", Status: "blocked"},
					"kasb-wisp-2z8dhr": {ID: "kasb-wisp-2z8dhr", Status: "closed"},
					"kasb-wisp-unsafe": {ID: "kasb-wisp-unsafe", Status: "closed"},
				},
				Missing: map[string]bool{"kasb-wisp-m8lmlw": true},
			}
		},
		assess: func(name string, f *beads.AgentFields, gitSafe bool) polecat.ActiveMRAssessment {
			assessed = append(assessed, name)
			if !gitSafe {
				return polecat.ActiveMRAssessment{Pending: true, Reason: "active_mr=" + f.ActiveMR + " git_state=unsafe"}
			}
			return polecat.ActiveMRAssessment{}
		},
		gitSafe: func(clone string) bool {
			gitReads++
			return clone != "/rig/polecats/unsafe/kasb_core"
		},
	}
	names := []string{"brahmin", "raider", "thunder", "unsafe", "unread", "idle"}
	got := assessListActiveMRs(a, "/rig", "kasb_core", names, fields)
	if got["brahmin"].Released || got["brahmin"].Blocker != "active_mr=kasb-wisp-wk894 status=blocked" {
		t.Fatalf("open MR: %+v", got["brahmin"])
	}
	if !got["raider"].Released || !got["thunder"].Released {
		t.Fatalf("stale holds kept: %+v", got)
	}
	if got["unsafe"].Released || got["unsafe"].Blocker == "" {
		t.Fatalf("unsafe git released: %+v", got["unsafe"])
	}
	if _, ok := got["unread"]; ok {
		t.Fatalf("unread MR must keep status=unknown: %+v", got["unread"])
	}
	for _, name := range assessed {
		if name == "brahmin" || name == "unread" || name == "idle" {
			t.Fatalf("assessed %s needlessly", name)
		}
	}
	if gitReads != 3 {
		t.Fatalf("git read %d times, want 3 (only would-release candidates)", gitReads)
	}

	item := buildPolecatInventoryItemWithMRBlocker("kasb_core", "raider", &beads.AgentFields{AgentState: "done", CleanupStatus: "clean", ActiveMR: "kasb-wisp-2z8dhr"}, polecatActiveWorkEvidence{}, nil, true, "")
	if item.Disposition.Verdict == polecat.WorkstateVerdictPendingMR {
		t.Fatalf("released MR still PENDING_MR: %+v", item.Disposition)
	}
	item = buildPolecatInventoryItemWithMRBlocker("kasb_core", "brahmin", &beads.AgentFields{AgentState: "done", CleanupStatus: "clean", ActiveMR: "kasb-wisp-wk894"}, polecatActiveWorkEvidence{}, nil, false, "active_mr=kasb-wisp-wk894 status=blocked")
	if len(item.Disposition.Blockers) == 0 || item.Disposition.Blockers[0] != "active_mr=kasb-wisp-wk894 status=blocked" {
		t.Fatalf("blocker not carried: %+v", item.Disposition)
	}
}

// hq-0fjoiu (A): capacity counts a polecat as reusable idle only when the
// shared active_mr assessment releases its MR, not merely because the MR wisp
// is missing (the reuse gate then refused it and sling made new directories).
func TestCapacityUsesSharedActiveMRVerdict(t *testing.T) {
	live := polecatSessionSet{polecatSessionKey("kasb_core", "fury"): "kasb-fury"}
	fields := &beads.AgentFields{AgentState: string(beads.AgentStateDone), CleanupStatus: "clean", ActiveMR: "kasb-wisp-xxbp9z", LastSourceIssue: "kasb-6v3y7"}

	held := polecatCapacitySnapshot{}
	applyAgentFieldsToCapacitySnapshotWithVerdict(&held, "kasb_core", "fury", fields, nil, live, false, "active_mr=kasb-wisp-xxbp9z status=missing source_issue=kasb-6v3y7 git_state=unsafe")
	if held.ReusableIdle != 0 {
		t.Fatalf("missing MR with unsafe git counted reusable: %+v", held)
	}

	released := polecatCapacitySnapshot{}
	applyAgentFieldsToCapacitySnapshotWithVerdict(&released, "kasb_core", "fury", fields, nil, live, true, "")
	if released.ReusableIdle != 1 || released.PendingMR != 0 {
		t.Fatalf("released MR not reusable: %+v", released)
	}
}

// Review of hq-0fjoiu: list/capacity answer AssessActiveMR from two batched
// SQL reads per rig, not one bd subprocess per lookup.
func TestBatchIssueReaderAssessesWithTwoQueries(t *testing.T) {
	orig := querySnapshotSQLFn
	t.Cleanup(func() { querySnapshotSQLFn = orig })
	queries := 0
	querySnapshotSQLFn = func(_ *beads.Beads, q string) ([]byte, error) {
		queries++
		if strings.Contains(q, "gt:merge-request") {
			return []byte(`[{"id":"kasb-wisp-ghoul","status":"open","description":"branch: polecat/ghoul/kasb-qyar.290.12+x\nsource_issue: kasb-qyar.290.12\nworker: ghoul\n"}]`), nil
		}
		return []byte(`[{"id":"kasb-qyar.290.12","status":"in_progress","assignee":"kasb_core/polecats/ghoul"},
			{"id":"kasb-6v3y7","status":"closed","assignee":null}]`), nil
	}
	candidates := map[string]*beads.AgentFields{
		"brahmin": {ActiveMR: "kasb-wisp-wk894", LastSourceIssue: "kasb-qyar.290.12", Branch: "polecat/brahmin/kasb-qyar.290.12+y"},
		"fury":    {ActiveMR: "kasb-wisp-xxbp9z", LastSourceIssue: "kasb-6v3y7"},
		"radrat":  {ActiveMR: "kasb-wisp-oadvy7", LastSourceIssue: "kasb-gone"},
	}
	lookup := activeMRLookup{
		Found:   map[string]*beads.Issue{"kasb-wisp-wk894": {ID: "kasb-wisp-wk894", Status: "closed"}},
		Missing: map[string]bool{"kasb-wisp-xxbp9z": true, "kasb-wisp-oadvy7": true},
	}
	r := newBatchIssueReader(nil, candidates, lookup, nil)
	if queries != 2 {
		t.Fatalf("queries = %d, want 2", queries)
	}
	assess := func(name string) polecat.ActiveMRAssessment {
		f := candidates[name]
		return polecat.AssessActiveMR(r, polecat.ActiveMRInput{ActiveMR: f.ActiveMR, SourceIssueHint: f.LastSourceIssue,
			RequireGitSafe: true, GitSafe: true, Polecat: name, Assignee: "kasb_core/polecats/" + name, Branch: f.Branch, Quiet: true})
	}
	if got := assess("brahmin"); got.Pending || got.ReassignedTo != "kasb-wisp-ghoul" {
		t.Fatalf("re-dispatched source: %+v", got)
	}
	if got := assess("fury"); got.Pending || !got.SourceTerminal {
		t.Fatalf("terminal source: %+v", got)
	}
	if got := assess("radrat"); !got.Pending {
		t.Fatalf("source absent from the snapshot must keep the hold: %+v", got)
	}
	if _, err := r.Show("kasb-never-read"); err == nil {
		t.Fatal("an unread ID must be a lookup error")
	}

	// A failed live-MR read fails closed for the re-dispatch path.
	querySnapshotSQLFn = func(_ *beads.Beads, q string) ([]byte, error) {
		if strings.Contains(q, "gt:merge-request") {
			return nil, errors.New("timeout")
		}
		return []byte(`[{"id":"kasb-qyar.290.12","status":"in_progress","assignee":"kasb_core/polecats/ghoul"}]`), nil
	}
	r = newBatchIssueReader(nil, map[string]*beads.AgentFields{"brahmin": candidates["brahmin"]}, lookup, nil)
	if got := assess("brahmin"); !got.Pending {
		t.Fatalf("live-MR read error released the hold: %+v", got)
	}
}
