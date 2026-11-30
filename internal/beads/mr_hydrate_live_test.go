package beads

import (
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"
)

// TestLiveMergeRequestHydrationEquivalence compares the hq-5wuvlg SQL hydrate
// with the bd show hydrate on a real rig, read-only. Opt-in:
// GT_LIVE_MR_EQUIV=<rig dir> go test ./internal/beads -run LiveMergeRequest
func TestLiveMergeRequestHydrationEquivalence(t *testing.T) {
	dir := os.Getenv("GT_LIVE_MR_EQUIV")
	if dir == "" {
		t.Skip("set GT_LIVE_MR_EQUIV to a rig directory to compare against live beads")
	}
	b := New(dir)
	for _, status := range []string{"open", "blocked", "in_progress"} {
		start := time.Now()
		fast, err := b.ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: status, Priority: -1})
		if err != nil {
			t.Fatalf("%s: ListMergeRequests: %v", status, err)
		}
		fastDur := time.Since(start)
		listed := make([]*Issue, 0, len(fast))
		for _, f := range fast {
			c := &Issue{ID: f.ID, Ephemeral: f.Ephemeral}
			listed = append(listed, c)
		}
		start = time.Now()
		slow, err := b.hydrateMergeRequestDetails(listed)
		if err != nil {
			t.Fatalf("%s: bd show hydrate: %v", status, err)
		}
		slowDur := time.Since(start)
		t.Logf("%s: %d MRs; SQL listing+hydrate %v; bd show hydrate alone %v", status, len(fast), fastDur, slowDur)
		bySlow := map[string]*Issue{}
		for _, s := range slow {
			bySlow[s.ID] = s
		}
		for _, f := range fast {
			s := bySlow[f.ID]
			if s == nil {
				t.Errorf("%s: %s missing from bd show hydrate", status, f.ID)
				continue
			}
			check := func(field string, a, b interface{}) {
				if !reflect.DeepEqual(a, b) {
					t.Errorf("%s %s: %s differs: sql=%#v show=%#v", status, f.ID, field, a, b)
				}
			}
			check("type", f.Type, s.Type)
			check("status", f.Status, s.Status)
			check("description", f.Description, s.Description)
			check("close_reason", f.CloseReason, s.CloseReason)
			check("labels", sorted(f.Labels), sorted(s.Labels))
			check("blocked_by", f.BlockedBy, s.BlockedBy)
			check("blocked_by_count", f.BlockedByCount, s.BlockedByCount)
			check("deps", depKeys(f.Dependencies), depKeys(s.Dependencies))
			check("metadata", jsonValue(t, f.Metadata), jsonValue(t, s.Metadata))
		}
	}
}

func sorted(v []string) []string {
	c := append([]string(nil), v...)
	sort.Strings(c)
	return c
}

func depKeys(deps []IssueDep) []string {
	var out []string
	for _, d := range deps {
		out = append(out, d.ID+"|"+d.Status+"|"+d.DependencyType+"|"+d.CloseReason)
	}
	sort.Strings(out)
	return out
}

func jsonValue(t *testing.T, raw json.RawMessage) interface{} {
	if len(raw) == 0 {
		return nil
	}
	var v interface{}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("metadata: %v", err)
	}
	if m, ok := v.(map[string]interface{}); ok && len(m) == 0 {
		return nil
	}
	return v
}

func TestLiveMergeRequestAllTiming(t *testing.T) {
	dir := os.Getenv("GT_LIVE_MR_EQUIV")
	if dir == "" {
		t.Skip("opt-in")
	}
	b := New(dir)
	start := time.Now()
	all, err := b.ListMergeRequests(ListOptions{Label: "gt:merge-request", Status: "all", Priority: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("all: %d MRs via SQL hydrate in %v", len(all), time.Since(start))
	if os.Getenv("GT_LIVE_MR_EQUIV_ALL_SHOW") != "" {
		listed := make([]*Issue, 0, len(all))
		for _, f := range all {
			listed = append(listed, &Issue{ID: f.ID, Ephemeral: f.Ephemeral})
		}
		start = time.Now()
		if _, err := b.hydrateMergeRequestDetails(listed); err != nil {
			t.Fatal(err)
		}
		t.Logf("all: bd show hydrate alone %v", time.Since(start))
	}
}
