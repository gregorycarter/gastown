package beads

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestMatchesMRSourceIssue(t *testing.T) {
	tests := []struct {
		name        string
		description string
		issueID     string
		want        bool
	}{
		{
			name:        "exact match",
			description: "branch: polecat/furiosa/gt-abc@mm4heq3e\ntarget: main\nsource_issue: gt-abc\nrig: gastown\n",
			issueID:     "gt-abc",
			want:        true,
		},
		{
			name:        "no match different issue",
			description: "branch: polecat/furiosa/gt-xyz@mm4heq3e\ntarget: main\nsource_issue: gt-xyz\nrig: gastown\n",
			issueID:     "gt-abc",
			want:        false,
		},
		{
			name:        "partial ID must not match — prefix",
			description: "branch: polecat/nux/gt-abcdef@mm4heq3e\ntarget: main\nsource_issue: gt-abcdef\nrig: gastown\n",
			issueID:     "gt-abc",
			want:        false,
		},
		{
			name:        "partial ID must not match — suffix",
			description: "branch: polecat/nux/gt-abc@mm4heq3e\ntarget: main\nsource_issue: gt-abc\nrig: gastown\n",
			issueID:     "gt-abcdef",
			want:        false,
		},
		{
			name:        "match with worker field after source_issue",
			description: "branch: polecat/furiosa/la-cagb2@mm4heq3e\ntarget: main\nsource_issue: la-cagb2\nworker: polecats/furiosa\n",
			issueID:     "la-cagb2",
			want:        true,
		},
		{
			name:        "source_issue at end of description (with trailing newline)",
			description: "branch: fix/thing\nsource_issue: gt-99\n",
			issueID:     "gt-99",
			want:        true,
		},
		{
			name:        "source_issue at end without trailing newline — no match",
			description: "branch: fix/thing\nsource_issue: gt-99",
			issueID:     "gt-99",
			want:        false,
		},
		{
			name:        "empty description",
			description: "",
			issueID:     "gt-abc",
			want:        false,
		},
		{
			name:        "empty issue ID",
			description: "source_issue: gt-abc\n",
			issueID:     "",
			want:        false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := MatchesMRSourceIssue(tt.description, tt.issueID)
			if got != tt.want {
				t.Errorf("MatchesMRSourceIssue(%q, %q) = %v, want %v",
					tt.description, tt.issueID, got, tt.want)
			}
		})
	}
}

func TestUnresolvedBlockingDependencyIDs(t *testing.T) {
	tests := []struct {
		name string
		deps []IssueDep
		want []string
	}{
		{
			name: "open blocks dependency blocks",
			deps: []IssueDep{{ID: "gt-blocker", Status: "open", DependencyType: "blocks"}},
			want: []string{"gt-blocker"},
		},
		{
			name: "blocking types match ready-work semantics",
			deps: []IssueDep{
				{ID: "gt-conditional", Status: "open", DependencyType: "conditional-blocks"},
				{ID: "gt-waits", Status: "open", DependencyType: "waits-for"},
				{ID: "gt-merge", Status: "open", DependencyType: "merge-blocks"},
			},
			want: []string{"gt-conditional", "gt-waits", "gt-merge"},
		},
		{
			name: "closed and tombstone dependencies are resolved",
			deps: []IssueDep{
				{ID: "gt-closed", Status: "closed", DependencyType: "blocks"},
				{ID: "gt-tombstone", Status: "tombstone", DependencyType: "blocks"},
				{ID: "gt-pinned", Status: "pinned", DependencyType: "blocks"},
			},
		},
		{
			name: "merge-blocks requires merged close reason",
			deps: []IssueDep{
				{ID: "gt-closed-only", Status: "closed", DependencyType: "merge-blocks"},
				{ID: "gt-merged", Status: "closed", DependencyType: "merge-blocks", CloseReason: "Merged in abc123"},
			},
			want: []string{"gt-closed-only"},
		},
		{
			name: "nonblocking dependency types do not block",
			deps: []IssueDep{
				{ID: "gt-empty", Status: "open"},
				{ID: "gt-parent", Status: "open", DependencyType: "parent-child"},
				{ID: "gt-track", Status: "open", DependencyType: "tracks"},
				{ID: "gt-related", Status: "open", DependencyType: "related"},
				{ID: "gt-custom", Status: "open", DependencyType: "custom-link"},
			},
		},
		{
			name: "external dependency IDs are normalized",
			deps: []IssueDep{{ID: "external:gt:gt-blocker", Status: "open", DependencyType: "blocks"}},
			want: []string{"gt-blocker"},
		},
		{
			name: "missing status fails closed",
			deps: []IssueDep{{ID: "gt-unknown-status", DependencyType: "blocks"}},
			want: []string{"gt-unknown-status"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, _ := unresolvedBlockingDependencyIDs(&Issue{Dependencies: tt.deps})
			if strings.Join(got, ",") != strings.Join(tt.want, ",") {
				t.Fatalf("unresolvedBlockingDependencyIDs() = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestIssueDepUnmarshalRelationTypeFallbackFeedsBlockerSemantics(t *testing.T) {
	issue := unmarshalIssueForTest(t, `{
		"id":"gt-target",
		"status":"open",
		"issue_type":"task",
		"dependencies":[
			{"id":"gt-blocks","status":"open","issue_type":"task","type":"blocks"},
			{"id":"gt-conditional","status":"open","issue_type":"task","type":"conditional-blocks"},
			{"id":"gt-waits","status":"open","issue_type":"task","type":"waits-for"},
			{"id":"gt-merge","status":"open","issue_type":"task","type":"merge-blocks"},
			{"id":"gt-task","status":"open","issue_type":"task","type":"task"}
		]
	}`)

	got, _ := unresolvedBlockingDependencyIDs(issue)
	want := []string{"gt-blocks", "gt-conditional", "gt-waits", "gt-merge"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unresolvedBlockingDependencyIDs() = %#v, want %#v", got, want)
	}
	if dep := issue.Dependencies[4]; dep.DependencyType != "" {
		t.Fatalf("unknown fallback type populated DependencyType = %q, want empty", dep.DependencyType)
	}
}

func TestIssueDepUnmarshalDependencyTypeTakesPrecedenceOverType(t *testing.T) {
	issue := unmarshalIssueForTest(t, `{
		"id":"gt-target",
		"status":"open",
		"issue_type":"task",
		"dependencies":[
			{"id":"gt-canonical-blocks","status":"open","issue_type":"task","dependency_type":"blocks","type":"tracks"},
			{"id":"gt-canonical-tracks","status":"open","issue_type":"task","dependency_type":"tracks","type":"blocks"}
		]
	}`)

	if got := issue.Dependencies[0].DependencyType; got != "blocks" {
		t.Fatalf("DependencyType with canonical blocks = %q, want blocks", got)
	}
	if got := issue.Dependencies[1].DependencyType; got != "tracks" {
		t.Fatalf("DependencyType with canonical tracks = %q, want tracks", got)
	}
	if got := HasUnresolvedBlockers(issue); !got {
		t.Fatal("canonical blocks dependency should still block")
	}
	if got := FirstUnresolvedBlockerID(issue); got != "gt-canonical-blocks" {
		t.Fatalf("FirstUnresolvedBlockerID() = %q, want gt-canonical-blocks", got)
	}
}

func TestIssueDepUnmarshalPreservesIssueTypeSeparatelyFromRelationType(t *testing.T) {
	issue := unmarshalIssueForTest(t, `{
		"id":"gt-target",
		"status":"open",
		"issue_type":"task",
		"dependencies":[
			{"id":"gt-blocker","status":"open","issue_type":"bug","type":"blocks"}
		]
	}`)

	dep := issue.Dependencies[0]
	if dep.Type != "bug" {
		t.Fatalf("IssueDep.Type = %q, want issue_type bug", dep.Type)
	}
	if dep.DependencyType != "blocks" {
		t.Fatalf("IssueDep.DependencyType = %q, want blocks", dep.DependencyType)
	}
}

func TestIssueDepUnmarshalPreservesNonblockingRelationTypes(t *testing.T) {
	issue := unmarshalIssueForTest(t, `{
		"id":"gt-target",
		"status":"open",
		"issue_type":"task",
		"dependencies":[
			{"id":"gt-track","status":"open","issue_type":"task","type":"tracks"},
			{"id":"gt-parent","status":"open","issue_type":"task","type":"parent-child"},
			{"id":"gt-related","status":"open","issue_type":"task","type":"related"},
			{"id":"gt-discovered","status":"open","issue_type":"task","type":"discovered-from"},
			{"id":"gt-thread","status":"open","issue_type":"task","type":"thread"}
		]
	}`)

	wantTypes := []string{"tracks", "parent-child", "related", "discovered-from", "thread"}
	for i, want := range wantTypes {
		if got := issue.Dependencies[i].DependencyType; got != want {
			t.Fatalf("Dependencies[%d].DependencyType = %q, want %q", i, got, want)
		}
	}
	if HasUnresolvedBlockers(issue) {
		t.Fatalf("nonblocking fallback relations should not block: %#v", issue.Dependencies)
	}
}

func TestIssueDepUnmarshalMergeBlocksRequireMergedCloseReason(t *testing.T) {
	issue := unmarshalIssueForTest(t, `{
		"id":"gt-target",
		"status":"open",
		"issue_type":"task",
		"dependencies":[
			{"id":"gt-open","status":"open","issue_type":"task","type":"merge-blocks"},
			{"id":"gt-closed","status":"closed","issue_type":"task","type":"merge-blocks"},
			{"id":"gt-merged","status":"closed","issue_type":"task","type":"merge-blocks","close_reason":"Merged in abc123"}
		]
	}`)

	got, _ := unresolvedBlockingDependencyIDs(issue)
	want := []string{"gt-open", "gt-closed"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("unresolvedBlockingDependencyIDs() = %#v, want %#v", got, want)
	}
}

func unmarshalIssueForTest(t *testing.T, data string) *Issue {
	t.Helper()
	var issue Issue
	if err := json.Unmarshal([]byte(data), &issue); err != nil {
		t.Fatalf("json.Unmarshal(Issue): %v", err)
	}
	return &issue
}

func TestHasUnresolvedBlockersFallsBackToListFields(t *testing.T) {
	if !HasUnresolvedBlockers(&Issue{BlockedByCount: 1}) {
		t.Fatal("BlockedByCount fallback should block when detailed dependencies are absent")
	}
	if !HasUnresolvedBlockers(&Issue{DependencyCount: 1}) {
		t.Fatal("DependencyCount fallback should fail closed when detailed dependencies are absent")
	}
	if got := FirstUnresolvedBlockerID(&Issue{DependencyCount: 1}); got != "" {
		t.Fatalf("FirstUnresolvedBlockerID() = %q, want empty when only count is available", got)
	}
	if got := FirstUnresolvedBlockerID(&Issue{BlockedBy: []string{"external:gt:gt-blocker"}}); got != "gt-blocker" {
		t.Fatalf("FirstUnresolvedBlockerID() = %q, want gt-blocker", got)
	}
	if HasUnresolvedBlockers(&Issue{Dependencies: []IssueDep{{ID: "gt-closed", Status: "closed", DependencyType: "blocks"}}, BlockedByCount: 1}) {
		t.Fatal("detailed closed dependency should override stale list blocker count")
	}
}

func TestListMergeRequestsHydratesWispMRBlockers(t *testing.T) {
	for _, mode := range []string{"rows", "fail"} {
		t.Run("detail-sql-"+mode, func(t *testing.T) { testListMergeRequestsHydratesWispMRBlockers(t, mode) })
	}
}

func testListMergeRequestsHydratesWispMRBlockers(t *testing.T, mode string) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	installListMergeRequestsBDStub(t, mode == "rows", mode)

	b := New(t.TempDir())
	issues, err := b.ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: "open", Priority: -1})
	if err != nil {
		t.Fatalf("ListMergeRequests() error = %v", err)
	}
	if len(issues) != 1 {
		t.Fatalf("ListMergeRequests() returned %d issues, want 1", len(issues))
	}

	issue := issues[0]
	if !issue.Ephemeral {
		t.Fatal("hydrated wisp MR should preserve Ephemeral=true")
	}
	if !HasUnresolvedBlockers(issue) {
		t.Fatalf("hydrated MR should be blocked: %#v", issue)
	}
	if got := FirstUnresolvedBlockerID(issue); got != "gt-blocker" {
		t.Fatalf("FirstUnresolvedBlockerID() = %q, want gt-blocker", got)
	}
	if issue.BlockedByCount != 1 {
		t.Fatalf("BlockedByCount = %d, want 1", issue.BlockedByCount)
	}
	if len(issue.Dependencies) != 1 {
		t.Fatalf("Dependencies len = %d, want 1", len(issue.Dependencies))
	}
	if mode == "rows" {
		// SQL path: bd show is never called (the stub fails it), and the
		// detail fields callers read come from the one query.
		if issue.Type != "task" || string(issue.Metadata) != `{"delivery_recovery":"x"}` {
			t.Fatalf("type %q metadata %s, want task and the decoded metadata object", issue.Type, issue.Metadata)
		}
		if issue.Dependencies[0].DependencyType != "blocks" || issue.Dependencies[0].Status != "open" {
			t.Fatalf("dependency = %#v", issue.Dependencies[0])
		}
	}
}

func TestListMergeRequestsReturnsHydrationError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	installListMergeRequestsBDStub(t, true, "fail")

	b := New(t.TempDir())
	_, err := b.ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: "open", Priority: -1})
	if err == nil {
		t.Fatal("ListMergeRequests() error = nil, want hydration error")
	}
	if !strings.Contains(err.Error(), "hydrating merge-request dependencies") {
		t.Fatalf("ListMergeRequests() error = %v, want hydration context", err)
	}
}

func TestListMergeRequestsFiltersRigBeforeHydration(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	installListMergeRequestsRigFilterBDStub(t)

	b := New(t.TempDir())
	issues, err := b.ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: "open", Priority: -1, Rig: "gastown"})
	if err != nil {
		t.Fatalf("ListMergeRequests() error = %v", err)
	}
	if len(issues) != 1 || issues[0].ID != "gt-current" {
		t.Fatalf("ListMergeRequests() = %#v, want only gt-current", issues)
	}
}

// detailMode controls the hq-5wuvlg detail SQL (the query naming
// wisp_dependencies): "rows" answers with the MR's detail and a blocking
// dependency; "fail" exits non-zero so the bd show fallback runs.
func installListMergeRequestsBDStub(t *testing.T, failShow bool, detailMode ...string) {
	t.Helper()
	detailCase := `
    case "$*" in *wisp_dependencies*)
      printf '%s\n' '[{"id":"gt-wisp-mr","issue_type":"task","metadata":"{\"delivery_recovery\":\"x\"}","close_reason":"","closed_at":null,"dep_type":"blocks","dep_issue":"gt-blocker","dep_wisp":null,"dep_external":null,"dep_title":"Blocker","dep_status":"open","dep_priority":1,"dep_issue_type":"task","dep_close_reason":""}]'
      exit 0 ;;
    esac`
	if len(detailMode) > 0 && detailMode[0] == "fail" {
		detailCase = `
    case "$*" in *wisp_dependencies*) echo 'detail sql failed' >&2; exit 2 ;; esac`
	}
	ResetBdAllowStaleCacheForTest()
	t.Cleanup(ResetBdAllowStaleCacheForTest)

	binDir := t.TempDir()
	showCase := `
    printf '%s\n' '[{"id":"gt-wisp-mr","title":"Merge: gt-source","description":"branch: polecat/test/gt-source@abc\ntarget: main\nsource_issue: gt-source\nrig: gastown\n","status":"open","priority":1,"created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","ephemeral":true,"labels":["gt:merge-request"],"dependencies":[{"id":"gt-blocker","title":"Blocker","status":"open","priority":1,"issue_type":"task","dependency_type":"blocks"}],"dependency_count":1}]'
    exit 0
`
	if failShow {
		showCase = `
    echo 'show failed' >&2
    exit 2
`
	}

	script := `#!/bin/sh
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then
    echo "Error: unknown flag: --allow-stale" >&2
    exit 0
  fi
  shift
fi
case "${1:-}" in
  list)
    printf '%s\n' '[]'
    exit 0
    ;;
  sql)` + detailCase + `
    printf '%s\n' '[{"id":"gt-wisp-mr","title":"Merge: gt-source","description":"branch: polecat/test/gt-source@abc\ntarget: main\nsource_issue: gt-source\nrig: gastown\n","status":"open","priority":1,"assignee":"","created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","created_by":"tester","labels_csv":"gt:merge-request"}]'
    exit 0
    ;;
  show)` + showCase + `
    ;;
  *)
    printf '%s\n' '[]'
    exit 0
    ;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(script), 0755); err != nil {
		t.Fatalf("write bd stub: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func installListMergeRequestsRigFilterBDStub(t *testing.T) {
	t.Helper()
	ResetBdAllowStaleCacheForTest()
	t.Cleanup(ResetBdAllowStaleCacheForTest)

	binDir := t.TempDir()
	script := `#!/bin/sh
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then
    echo "Error: unknown flag: --allow-stale" >&2
    exit 0
  fi
  shift
fi
case "${1:-}" in
  list)
    printf '%s\n' '[]'
    exit 0
    ;;
  sql)
    printf '%s\n' '[{"id":"gt-current","title":"Merge: gt-source","description":"branch: polecat/test/gt-source@abc\ntarget: main\nsource_issue: gt-source\nrig: gastown\n","status":"open","priority":1,"assignee":"","created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","created_by":"tester","labels_csv":"gt:merge-request"},{"id":"gt-other","title":"Merge: gt-other","description":"branch: polecat/test/gt-other@abc\ntarget: main\nsource_issue: gt-other-source\nrig: other-rig\n","status":"open","priority":1,"assignee":"","created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","created_by":"tester","labels_csv":"gt:merge-request"}]'
    exit 0
    ;;
  show)
    case "$*" in
      *gt-other*) echo 'other rig should not be hydrated' >&2; exit 7 ;;
    esac
    printf '%s\n' '[{"id":"gt-current","title":"Merge: gt-source","description":"branch: polecat/test/gt-source@abc\ntarget: main\nsource_issue: gt-source\nrig: gastown\n","status":"open","priority":1,"created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","ephemeral":true,"labels":["gt:merge-request"]}]'
    exit 0
    ;;
  *)
    printf '%s\n' '[]'
    exit 0
    ;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(script), 0755); err != nil {
		t.Fatalf("write bd stub: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// kasb-juddf: an MR blocked needs-repair still owns its source bead.
// FindOpenMRsForIssue (status=open) misses it; FindPendingMRsForIssue must not.
func TestFindPendingMRsForIssueIncludesBlockedMR(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	ResetBdAllowStaleCacheForTest()
	t.Cleanup(ResetBdAllowStaleCacheForTest)
	mr := `{"id":"kasb-wisp-zuwqr","title":"Merge: kasb-w7f69","description":"branch: polecat/synth/kasb-w7f69@abc\ntarget: main\nsource_issue: kasb-w7f69\nrig: kasb_core\n","status":"blocked","priority":1,"created_at":"2026-11-20T00:00:00Z","updated_at":"2026-11-20T00:00:00Z","ephemeral":true,"labels":["gt:merge-request","needs-repair"]}`
	sqlRow := `{"id":"kasb-wisp-zuwqr","title":"Merge: kasb-w7f69","description":"branch: polecat/synth/kasb-w7f69@abc\ntarget: main\nsource_issue: kasb-w7f69\nrig: kasb_core\n","status":"blocked","priority":1,"assignee":"","created_at":"2026-11-20T00:00:00Z","updated_at":"2026-11-20T00:00:00Z","created_by":"tester","labels_csv":"gt:merge-request,needs-repair"}`
	script := `#!/bin/sh
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then echo "Error: unknown flag: --allow-stale" >&2; exit 0; fi
  shift
fi
case "${1:-}" in
  sql)
    case "$*" in *"w.status = 'blocked'"*) printf '%s\n' '[` + sqlRow + `]' ;; *) printf '%s\n' '[]' ;; esac
    exit 0 ;;
  show) printf '%s\n' '[` + mr + `]'; exit 0 ;;
  *) printf '%s\n' '[]'; exit 0 ;;
esac
`
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(script), 0755); err != nil {
		t.Fatalf("write bd stub: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	b := New(t.TempDir())
	open, err := b.FindOpenMRsForIssue("kasb-w7f69")
	if err != nil || len(open) != 0 {
		t.Fatalf("FindOpenMRsForIssue = %v, %v; want none (status=open only)", open, err)
	}
	pending, err := b.FindPendingMRsForIssue("kasb-w7f69")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != "kasb-wisp-zuwqr" {
		t.Fatalf("FindPendingMRsForIssue = %+v, want the blocked MR kasb-wisp-zuwqr", pending)
	}
	if other, _ := b.FindPendingMRsForIssue("kasb-w7f6"); len(other) != 0 {
		t.Fatalf("prefix id matched %+v", other)
	}
}

// hq-bjkbe4: the lander moved kasb-wisp-ctn8f6 open -> blocked after the
// "blocked" query ran and before the "open" query ran, so one pass over the
// per-status listings saw it in neither. The empty result must be re-read.
func TestFindPendingMRsForIssueSurvivesStatusFlipBetweenQueries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	ResetBdAllowStaleCacheForTest()
	t.Cleanup(ResetBdAllowStaleCacheForTest)
	desc := `branch: polecat/brahmin/kasb-uj5wh@abc\ntarget: main\nsource_issue: kasb-uj5wh\nrig: kasb_core\n`
	row := func(status string) string {
		return `{"id":"kasb-wisp-ctn8f6","title":"Merge: kasb-uj5wh","description":"` + desc + `","status":"` + status + `","priority":0,"assignee":"","created_at":"2026-12-07T06:50:10Z","updated_at":"2026-12-07T06:50:24Z","created_by":"tester","labels_csv":"gt:merge-request"}`
	}
	shown := `{"id":"kasb-wisp-ctn8f6","title":"Merge: kasb-uj5wh","description":"` + desc + `","status":"blocked","priority":0,"created_at":"2026-12-07T06:50:10Z","updated_at":"2026-12-07T06:50:24Z","ephemeral":true,"labels":["gt:merge-request"]}`
	stateDir := t.TempDir()
	flipped := filepath.Join(stateDir, "flipped")
	// The MR is open until the first "blocked" query has answered; from then on
	// it is blocked.
	script := `#!/bin/sh
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then echo "Error: unknown flag: --allow-stale" >&2; exit 0; fi
  shift
fi
case "${1:-}" in
  sql)
    case "$*" in
      *"w.status = 'blocked'"*)
        if [ -f '` + flipped + `' ]; then printf '%s\n' '[` + row("blocked") + `]'; else touch '` + flipped + `'; printf '%s\n' '[]'; fi ;;
      *"w.status = 'open'"*)
        if [ -f '` + flipped + `' ]; then printf '%s\n' '[]'; else printf '%s\n' '[` + row("open") + `]'; fi ;;
      *) printf '%s\n' '[]' ;;
    esac
    exit 0 ;;
  show) printf '%s\n' '[` + shown + `]'; exit 0 ;;
  *) printf '%s\n' '[]'; exit 0 ;;
esac
`
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(script), 0755); err != nil {
		t.Fatalf("write bd stub: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	b := New(t.TempDir())
	pending, err := b.FindPendingMRsForIssue("kasb-uj5wh")
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].ID != "kasb-wisp-ctn8f6" {
		t.Fatalf("FindPendingMRsForIssue = %+v, want kasb-wisp-ctn8f6 despite the open -> blocked flip", pending)
	}
}

func TestNormalizeSQLMetadata(t *testing.T) {
	cases := map[string]string{
		`null`:                      "",
		`""`:                        "",
		`"{}"`:                      "",
		`{}`:                        "",
		`"{\"a\":1}"`:               `{"a":1}`,
		`{"a":1}`:                   `{"a":1}`,
		`"{\"k\":\"v \\\"q\\\"\"}"`: `{"k":"v \"q\""}`,
	}
	for in, want := range cases {
		got, err := normalizeSQLMetadata(json.RawMessage(in))
		if err != nil {
			t.Fatalf("%s: %v", in, err)
		}
		if string(got) != want {
			t.Fatalf("normalizeSQLMetadata(%s) = %s, want %s", in, got, want)
		}
	}
	if _, err := normalizeSQLMetadata(json.RawMessage(`"{not json"`)); err == nil {
		t.Fatal("invalid metadata must error so the caller falls back to bd show")
	}
}

// A merge-blocks dependency resolves only on a "Merged in" close reason; the
// SQL path must carry the target's close_reason for that.
func TestWispMRDetailMergeBlocksUsesTargetCloseReason(t *testing.T) {
	issue := &Issue{ID: "gt-wisp-mr", Dependencies: []IssueDep{
		{ID: "gt-a", Status: "closed", DependencyType: "merge-blocks", CloseReason: "Merged in gt-wisp-x"},
		{ID: "gt-b", Status: "closed", DependencyType: "merge-blocks", CloseReason: "superseded"},
	}}
	normalizeUnresolvedBlockers(issue)
	if strings.Join(issue.BlockedBy, ",") != "gt-b" {
		t.Fatalf("BlockedBy = %v, want only gt-b", issue.BlockedBy)
	}
}

func writeBDStub(t *testing.T, script string) {
	t.Helper()
	ResetBdAllowStaleCacheForTest()
	t.Cleanup(ResetBdAllowStaleCacheForTest)
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(script), 0755); err != nil {
		t.Fatalf("write bd stub: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

const hydrateStubPrelude = `#!/bin/sh
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then echo "Error: unknown flag: --allow-stale" >&2; exit 0; fi
  shift
fi
`

func listRowJSON(id string) string {
	return `{"id":"` + id + `","title":"Merge: x","description":"branch: polecat/t/` + id + `\ntarget: main\nsource_issue: gt-src\nrig: gastown\n","status":"open","priority":1,"assignee":"","created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","created_by":"tester","labels_csv":"gt:merge-request"}`
}

// hq-5wuvlg review: several dependency rows for one MR aggregate, with issue,
// wisp and external targets and merge-blocks resolution by close reason.
func TestListMergeRequestsSQLHydrateAggregatesDependencies(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	dep := func(typ, issue, wisp, ext, status, closeReason string) string {
		q := func(v string) string {
			if v == "" {
				return "null"
			}
			return `"` + v + `"`
		}
		return `{"id":"gt-wisp-mr","issue_type":"task","metadata":"{}","close_reason":"","closed_at":null,"dep_type":"` + typ +
			`","dep_issue":` + q(issue) + `,"dep_wisp":` + q(wisp) + `,"dep_external":` + q(ext) +
			`,"dep_title":"t","dep_status":` + q(status) + `,"dep_priority":null,"dep_issue_type":"task","dep_close_reason":` + q(closeReason) + `}`
	}
	rows := strings.Join([]string{
		dep("blocks", "gt-open", "", "", "open", ""),
		dep("merge-blocks", "", "gt-wisp-merged", "", "closed", "Merged in gt-wisp-z"),
		dep("merge-blocks", "", "gt-wisp-superseded", "", "closed", "superseded by gt-wisp-q"),
		dep("tracks", "gt-tracked", "", "", "open", ""),
		dep("blocks", "", "", "external:other:ot-1", "", ""),
	}, ",")
	writeBDStub(t, hydrateStubPrelude+`case "${1:-}" in
  list) printf '%s\n' '[]'; exit 0 ;;
  sql)
    case "$*" in *wisp_dependencies*) printf '%s\n' '[`+rows+`]'; exit 0 ;; esac
    printf '%s\n' '[`+listRowJSON("gt-wisp-mr")+`]'; exit 0 ;;
  show) echo 'bd show must not be called' >&2; exit 9 ;;
  *) printf '%s\n' '[]'; exit 0 ;;
esac
`)
	issues, err := New(t.TempDir()).ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: "open", Priority: -1})
	if err != nil {
		t.Fatalf("ListMergeRequests: %v", err)
	}
	if len(issues) != 1 {
		t.Fatalf("got %d issues", len(issues))
	}
	mr := issues[0]
	if len(mr.Dependencies) != 5 || mr.DependencyCount != 5 {
		t.Fatalf("deps %d count %d, want 5", len(mr.Dependencies), mr.DependencyCount)
	}
	if got := strings.Join(mr.BlockedBy, ","); got != "gt-open,gt-wisp-superseded,ot-1" {
		t.Fatalf("BlockedBy = %q, want gt-open,gt-wisp-superseded,ot-1", got)
	}
	if mr.Metadata != nil {
		t.Fatalf("empty metadata should be omitted, got %s", mr.Metadata)
	}
}

// A wisp missing from the detail result (status changed between the two
// queries) is hydrated by bd show; the others stay on the SQL path and order
// is preserved.
func TestListMergeRequestsPartialFallbackToShow(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test uses Unix shell script mock for bd")
	}
	writeBDStub(t, hydrateStubPrelude+`case "${1:-}" in
  list) printf '%s\n' '[]'; exit 0 ;;
  sql)
    case "$*" in *wisp_dependencies*)
      printf '%s\n' '[{"id":"gt-a","issue_type":"task","metadata":null,"close_reason":"","closed_at":null,"dep_type":null,"dep_issue":null,"dep_wisp":null,"dep_external":null,"dep_title":null,"dep_status":null,"dep_priority":null,"dep_issue_type":null,"dep_close_reason":null}]'
      exit 0 ;;
    esac
    printf '%s\n' '[`+listRowJSON("gt-a")+`,`+listRowJSON("gt-b")+`]'; exit 0 ;;
  show)
    case "$*" in *gt-a*) echo 'gt-a must come from SQL' >&2; exit 9 ;; esac
    printf '%s\n' '[{"id":"gt-b","title":"Merge: x","description":"d","status":"open","priority":1,"issue_type":"task","created_at":"2026-06-29T00:00:00Z","updated_at":"2026-06-29T00:00:00Z","ephemeral":true,"labels":["gt:merge-request"],"dependencies":[{"id":"gt-blk","status":"open","issue_type":"task","dependency_type":"blocks"}],"dependency_count":1}]'
    exit 0 ;;
  *) printf '%s\n' '[]'; exit 0 ;;
esac
`)
	issues, err := New(t.TempDir()).ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: "open", Priority: -1})
	if err != nil {
		t.Fatalf("ListMergeRequests: %v", err)
	}
	if len(issues) != 2 || issues[0].ID != "gt-a" || issues[1].ID != "gt-b" {
		t.Fatalf("issues = %v, want gt-a then gt-b", issues)
	}
	if HasUnresolvedBlockers(issues[0]) || issues[0].Type != "task" {
		t.Fatalf("gt-a from SQL: %#v", issues[0])
	}
	if FirstUnresolvedBlockerID(issues[1]) != "gt-blk" {
		t.Fatalf("gt-b from bd show: %#v", issues[1])
	}
}
