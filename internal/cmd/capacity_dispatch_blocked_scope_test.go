package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// kasb-uf8jk: scheduler bd blocked queries are scoped to the queued IDs, except where the
// Hisn preserved-prerequisite ranking needs the whole graph.
func TestScopedBlockedArgs(t *testing.T) {
	args, ok := scopedBlockedArgs([]string{"kasb-a1", "kasb-b2.3", "kasb-wisp-x9"})
	// One --id per ID: upstream bd's --id is exact and never splits a comma-joined value.
	want := []string{"blocked", "--json", "--id", "kasb-a1", "--id", "kasb-b2.3", "--id", "kasb-wisp-x9"}
	if !ok || !reflect.DeepEqual(args, want) {
		t.Fatalf("scoped args = %v, %v; want %v", args, ok, want)
	}
	for _, a := range args {
		if strings.Contains(a, ",") {
			t.Fatalf("no --id value may carry a comma: %v", args)
		}
	}
	// Blank IDs are dropped (upstream refuses an empty --id); only blanks means the full scan.
	if args, ok := scopedBlockedArgs([]string{"", "kasb-a1", "  "}); !ok || !reflect.DeepEqual(args, []string{"blocked", "--json", "--id", "kasb-a1"}) {
		t.Fatalf("blank ids: args = %v, %v", args, ok)
	}
	for name, ids := range map[string][]string{
		"no ids":          nil,
		"empty":           {},
		"only blanks":     {"", " "},
		"hisn id":         {"hisn-abc"},
		"mixed with hisn": {"kasb-a1", "hisn-abc"},
	} {
		if args, ok := scopedBlockedArgs(ids); ok {
			t.Errorf("%s: want the full scan, got %v", name, args)
		}
	}
}

func TestIsUnknownBlockedIDFlag(t *testing.T) {
	// Exactly what gt's wrapError makes of an old bd's stderr ("Error: unknown flag: --id").
	old := errors.New("bd blocked --json --id kasb-a1: Error: unknown flag: --id")
	if !isUnknownBlockedIDFlag(old) {
		t.Fatal("an old bd's unknown-flag error must fall back to the full scan")
	}
	for _, err := range []error{nil, errors.New("bd blocked --json --id kasb-a1: dolt: connection refused"),
		errors.New("bd blocked --json: unknown flag: --parent")} {
		if isUnknownBlockedIDFlag(err) {
			t.Errorf("%v must not trigger the fallback", err)
		}
	}
}

// For non-Hisn databases the ranking reads nothing beyond the queued IDs, so scoping cannot
// change it: with only kasb entries every count is zero, full set or scoped.
func TestPreservedCountsIgnoreNonHisnEntries(t *testing.T) {
	blockers := map[string][]string{"kasb-a1": {"kasb-b2"}, "kasb-b2": {"kasb-c3"}}
	sources := map[string]beadStatusInfo{
		"kasb-a1": {Status: "blocked", Assignee: "kasb_core/polecats/nitro"},
		"kasb-b2": {Status: "blocked", Assignee: "kasb_core/polecats/shiny"},
	}
	if got := preservedPrerequisiteCounts(blockers, sources); len(got) != 0 {
		t.Fatalf("non-Hisn sources must not be counted, got %v", got)
	}
}

// Review finding (kasb-uf8jk): a work bead that routes to one database but lives in another
// was caught by the old whole-database scan of that other database. Every scanned database
// now gets all queued IDs, so it is still caught.
func TestBlockedQueryScopesEveryDatabaseToAllQueuedIDs(t *testing.T) {
	townRoot := t.TempDir()
	townBeadsDir := filepath.Join(townRoot, ".beads")
	if err := os.MkdirAll(townBeadsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := beads.WriteRoutes(townBeadsDir, []beads.Route{{Prefix: "a-", Path: "rig-a"}, {Prefix: "b-", Path: "rig-b"}}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	scopes := map[string][]string{}
	query := func(beadsDir string, scopeIDs []string) ([]byte, error) {
		rig := filepath.Base(filepath.Dir(beadsDir))
		mu.Lock()
		scopes[rig] = append([]string{}, scopeIDs...)
		mu.Unlock()
		if rig == "rig-b" && slices.Contains(scopeIDs, "a-x") {
			return []byte(`[{"id":"a-x","blocked_by":["b-gate"]}]`), nil // a-x actually lives in rig-b
		}
		return []byte(`[]`), nil
	}
	blocked, unknown, err := listBlockedWorkBeadIDStatesWithRunner(townRoot, []string{"a-x", "b-y", "a-x"}, query)
	if err != nil || len(unknown) != 0 {
		t.Fatalf("err=%v unknown=%v", err, unknown)
	}
	if !blocked["a-x"] {
		t.Fatalf("a-x is blocked in rig-b's database and must be reported blocked; scopes=%v", scopes)
	}
	for rig, ids := range scopes {
		if !reflect.DeepEqual(ids, []string{"a-x", "b-y"}) {
			t.Errorf("%s scoped to %v, want every queued ID once", rig, ids)
		}
	}
}
