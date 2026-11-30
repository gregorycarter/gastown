package cmd

import (
	"errors"
	"reflect"
	"testing"
)

// kasb-uf8jk: scheduler bd blocked queries are scoped to the queued IDs, except where the
// Hisn preserved-prerequisite ranking needs the whole graph.
func TestScopedBlockedArgs(t *testing.T) {
	args, ok := scopedBlockedArgs([]string{"kasb-a1", "kasb-b2.3", "kasb-wisp-x9"})
	if !ok || !reflect.DeepEqual(args, []string{"blocked", "--json", "--id", "kasb-a1,kasb-b2.3,kasb-wisp-x9"}) {
		t.Fatalf("scoped args = %v, %v", args, ok)
	}
	for name, ids := range map[string][]string{
		"no ids":          nil,
		"empty":           {},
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
