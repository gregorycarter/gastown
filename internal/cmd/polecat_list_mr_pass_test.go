package cmd

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
)

// stubListPassReads answers the list pass's three batched reads for n
// polecats (each with a closed MR whose source is closed, so every polecat
// takes the full assessment) and counts them. The two snapshot reads run
// concurrently, so the counter is atomic.
func stubListPassReads(t *testing.T, n int, block <-chan struct{}, exits chan<- struct{}) *atomic.Int64 {
	t.Helper()
	origMR, origSnap := queryActiveMRsFn, querySnapshotSQLFn
	t.Cleanup(func() { queryActiveMRsFn, querySnapshotSQLFn = origMR, origSnap })
	reads := &atomic.Int64{}
	queryActiveMRsFn = func(_ *beads.Beads, _ string) ([]byte, error) {
		reads.Add(1)
		var rows []string
		for i := 0; i < n; i++ {
			rows = append(rows, fmt.Sprintf(`{"id":"kasb-wisp-m%d","status":"closed","labels_csv":"gt:merge-request"}`, i))
		}
		return []byte("[" + strings.Join(rows, ",") + "]"), nil
	}
	querySnapshotSQLFn = func(_ *beads.Beads, q string) ([]byte, error) {
		reads.Add(1)
		if exits != nil {
			defer func() { exits <- struct{}{} }()
		}
		if block != nil {
			<-block
		}
		if strings.Contains(q, "gt:merge-request") {
			return []byte(`[]`), nil
		}
		var rows []string
		for i := 0; i < n; i++ {
			rows = append(rows, fmt.Sprintf(`{"id":"kasb-s%d","status":"closed","assignee":null}`, i))
		}
		return []byte("[" + strings.Join(rows, ",") + "]"), nil
	}
	return reads
}

func listPassFixture(n int) ([]string, map[string]*beads.AgentFields) {
	names := make([]string, n)
	fields := make(map[string]*beads.AgentFields, n)
	for i := 0; i < n; i++ {
		names[i] = fmt.Sprintf("p%02d", i)
		fields[names[i]] = &beads.AgentFields{AgentState: "done", ActiveMR: fmt.Sprintf("kasb-wisp-m%d", i), LastSourceIssue: fmt.Sprintf("kasb-s%d", i)}
	}
	return names, fields
}

// hq-rosbhc: the list/capacity pass reads the MRs and their source beads in a
// fixed number of batched reads, whatever the number of polecats.
func TestListActiveMRPassReadCountIsConstant(t *testing.T) {
	for _, n := range []int{1, 5, 28} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			reads := stubListPassReads(t, n, nil, nil)
			names, fields := listPassFixture(n)
			bd := beads.New(t.TempDir())
			verdicts, degraded := assessListActiveMRsBounded(context.Background(), func(ctx context.Context) listActiveMRAssessor {
				return newListActiveMRAssessor(bd.WithContext(ctx), "", "/rig", "kasb_core", false)
			}, "/rig", "kasb_core", names, fields)
			if degraded {
				t.Fatal("degraded without a timeout")
			}
			t.Logf("polecats=%d bd reads=%d", n, reads.Load())
			if reads.Load() != 3 {
				t.Fatalf("bd reads = %d for %d polecats, want 3 (one MR lookup, one source read, one live-MR read)", reads.Load(), n)
			}
			for _, name := range names {
				if !verdicts[name].Released {
					t.Fatalf("%s: closed MR with closed source not released: %+v", name, verdicts[name])
				}
			}

			// Identical to the unbounded pass when nothing times out.
			reads.Store(0)
			plain := assessListActiveMRs(newListActiveMRAssessor(bd, "", "/rig", "kasb_core", false), "/rig", "kasb_core", names, fields)
			if !reflect.DeepEqual(plain, verdicts) {
				t.Fatalf("bounded verdicts differ from the plain pass:\n%v\n%v", verdicts, plain)
			}
		})
	}
}

// hq-rosbhc: a read that hangs past the per-pass deadline falls back to the
// plain status (no verdicts, so no release and no lookup_error blocker)
// instead of hanging the list.
func TestListActiveMRPassDeadlineFallsBack(t *testing.T) {
	block := make(chan struct{})
	exits := make(chan struct{}, 8)
	stubListPassReads(t, 3, block, exits)
	// The timed-out pass goroutine outlives the call; release its two
	// blocked reads and wait for them before the stubs are restored.
	t.Cleanup(func() {
		close(block)
		for i := 0; i < 2; i++ {
			select {
			case <-exits:
			case <-time.After(5 * time.Second):
				t.Error("blocked snapshot read never returned")
				return
			}
		}
	})
	old := listActiveMRAssessDeadline
	listActiveMRAssessDeadline = 100 * time.Millisecond
	t.Cleanup(func() { listActiveMRAssessDeadline = old })

	names, fields := listPassFixture(3)
	bd := beads.New(t.TempDir())
	start := time.Now()
	verdicts, degraded := assessListActiveMRsBounded(context.Background(), func(ctx context.Context) listActiveMRAssessor {
		return newListActiveMRAssessor(bd.WithContext(ctx), "", "/rig", "kasb_core", false)
	}, "/rig", "kasb_core", names, fields)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("bounded pass took %s", elapsed)
	}
	if !degraded || len(verdicts) != 0 {
		t.Fatalf("degraded=%v verdicts=%v; want the plain-status fallback", degraded, verdicts)
	}
	item := buildPolecatInventoryItemWithMRBlocker("kasb_core", names[0], fields[names[0]], polecatActiveWorkEvidence{}, nil, verdicts[names[0]].Released, verdicts[names[0]].Blocker)
	if item.ActiveMR != fields[names[0]].ActiveMR || item.Disposition.Reusable {
		t.Fatalf("fallback must keep the hold as plain status: %+v", item.Disposition)
	}

	// A parent context that is already done also falls back at once.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if v, d := assessListActiveMRsBounded(ctx, func(context.Context) listActiveMRAssessor {
		return listActiveMRAssessor{lookup: func([]string) activeMRLookup { return activeMRLookup{} }}
	}, "/rig", "kasb_core", names, fields); !d || len(v) != 0 {
		t.Fatalf("cancelled parent: degraded=%v verdicts=%v", d, v)
	}
}
