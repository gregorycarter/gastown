package beads

import (
	"errors"
	"testing"
)

func TestBdArgsReadOnly(t *testing.T) {
	cases := []struct {
		args []string
		want bool
	}{
		{[]string{"list", "--json", "--status=open"}, true},
		{[]string{"show", "kasb-1", "--json"}, true},
		{[]string{"query", "--json", "label=x"}, true},
		{[]string{"sql", "--json", "SELECT id FROM wisps"}, true},
		{[]string{"sql", "--json", "  select w.id from wisps w"}, true},
		{[]string{"sql", "--json", "WITH x AS (SELECT 1) UPDATE wisps SET status='closed'"}, false},
		{[]string{"sql", "--json", "SELECT 1; DELETE FROM wisps"}, false},
		{[]string{"sql", "--json", "SELECT dolt_commit('-am', 'x')"}, false},
		{[]string{"sql", "--json", "UPDATE wisps SET status='closed'"}, false},
		{[]string{"sql", "--json"}, false},
		{[]string{"create", "--json", "--title=x"}, false},
		{[]string{"update", "kasb-1", "--status=hooked"}, false},
		{[]string{"close", "kasb-1", "--reason=dispatched"}, false},
		{[]string{"dep", "list", "kasb-1"}, false},
		{[]string{"--actor", "x", "list"}, false}, // unparseable: counts as a write
		{nil, false},
	}
	for _, c := range cases {
		if got := bdArgsReadOnly(c.args); got != c.want {
			t.Errorf("bdArgsReadOnly(%q) = %v, want %v", c.args, got, c.want)
		}
	}
}

func TestMemoisedIssuesOffByDefault(t *testing.T) {
	calls := 0
	load := func() ([]*Issue, error) { calls++; return []*Issue{{ID: "a"}}, nil }
	for i := 0; i < 2; i++ {
		if _, err := memoisedIssues("k", load); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 {
		t.Fatalf("memo off: loads = %d, want 2", calls)
	}
}

func TestMemoisedIssuesServedUntilAWrite(t *testing.T) {
	end := BeginReadMemo()
	defer end()
	calls := 0
	load := func() ([]*Issue, error) { calls++; return []*Issue{{ID: "a", Labels: []string{"l"}}}, nil }

	first, _ := memoisedIssues("k", load)
	second, _ := memoisedIssues("k", load)
	if calls != 1 {
		t.Fatalf("loads = %d, want 1 (second read memoised)", calls)
	}
	// Callers get copies: mutating one result must not leak into the memo.
	second[0].ID = "mutated"
	second[0].Labels[0] = "mutated"
	third, _ := memoisedIssues("k", load)
	if third[0].ID != "a" || third[0].Labels[0] != "l" || first[0].ID != "a" {
		t.Fatalf("memo leaked a caller mutation: %+v", third[0])
	}

	noteBdInvocation([]string{"close", "x"})
	if _, err := memoisedIssues("k", load); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("after a write: loads = %d, want 2", calls)
	}
	noteBdInvocation([]string{"list", "--json"})
	_, _ = memoisedIssues("k", load)
	if calls != 2 {
		t.Fatalf("a read must not invalidate: loads = %d, want 2", calls)
	}
	InvalidateReadMemo()
	_, _ = memoisedIssues("k", load)
	if calls != 3 {
		t.Fatalf("after InvalidateReadMemo: loads = %d, want 3", calls)
	}
}

func TestMemoisedIssuesDropsAReadThatOverlappedAWrite(t *testing.T) {
	end := BeginReadMemo()
	defer end()
	calls := 0
	load := func() ([]*Issue, error) {
		calls++
		if calls == 1 {
			noteBdInvocation([]string{"update", "x"}) // a write lands mid-read
		}
		return []*Issue{{ID: "a"}}, nil
	}
	_, _ = memoisedIssues("k", load)
	_, _ = memoisedIssues("k", load)
	if calls != 2 {
		t.Fatalf("overlapping read was memoised: loads = %d, want 2", calls)
	}
}

func TestMemoisedIssuesDoesNotKeepErrors(t *testing.T) {
	end := BeginReadMemo()
	defer end()
	calls := 0
	load := func() ([]*Issue, error) { calls++; return nil, errors.New("boom") }
	_, _ = memoisedIssues("k", load)
	_, _ = memoisedIssues("k", load)
	if calls != 2 {
		t.Fatalf("error was memoised: loads = %d, want 2", calls)
	}
}

func TestBeginReadMemoDoesNotNest(t *testing.T) {
	end := BeginReadMemo()
	inner := BeginReadMemo()
	inner() // must not turn the outer memo off
	calls := 0
	load := func() ([]*Issue, error) { calls++; return nil, nil }
	_, _ = memoisedIssues("k", load)
	_, _ = memoisedIssues("k", load)
	end()
	if calls != 1 {
		t.Fatalf("inner end turned the memo off: loads = %d, want 1", calls)
	}
}
