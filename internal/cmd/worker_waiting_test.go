package cmd

import (
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
)

func TestCompletedWorkerTurnRequiresSettledNativeCompletion(t *testing.T) {
	now := time.Date(2026, 9, 20, 15, 0, 0, 0, time.UTC)
	launch := now.Add(-time.Hour)
	row := func(kind string, at time.Time) string {
		return fmt.Sprintf("{\"timestamp\":%q,\"type\":\"event_msg\",\"payload\":{\"type\":%q}}\n", at.Format(time.RFC3339), kind)
	}
	done := row("task_complete", now.Add(-5*time.Minute))
	for _, tc := range []struct {
		name, data string
		ok         bool
	}{
		{"complete", done, true},
		{"usage after final", done + row("token_count", now.Add(-4*time.Minute)), true},
		{"new turn", done + row("task_started", now.Add(-3*time.Minute)), false},
		{"new user", done + row("user_message", now.Add(-3*time.Minute)), false},
		{"new tool", done + row("item_completed", now.Add(-3*time.Minute)), false},
		{"quiet active", row("task_started", launch.Add(time.Minute)), false},
		{"old launch", row("task_complete", launch.Add(-time.Minute)), false},
		{"grace", row("task_complete", now.Add(-time.Minute)), false},
		{"corrupt", done + "{broken}\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := completedWorkerTurn([]byte(tc.data), launch, now)
			if (err == nil) != tc.ok {
				t.Fatalf("err=%v expected valid=%v", err, tc.ok)
			}
		})
	}
}

func TestWaitingWorkerProtectsLiveSubprocesses(t *testing.T) {
	runtime := "10 1 /opt/bin/codex\n11 10 /opt/vendor/codex\n"
	for _, tc := range []struct {
		name, extra string
		ok          bool
	}{
		{"idle", "", true},
		{"persistent native code-mode host", "12 11 /opt/vendor/codex-code-mode-host\n", true},
		{"test under code-mode host", "12 11 /opt/vendor/codex-code-mode-host\n13 12 python3\n", false},
		{"shell", "12 11 /bin/zsh\n", false}, {"test", "12 11 node\n", false},
		{"compiler", "12 11 python3\n", false}, {"unrelated", "42 1 node\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := onlyWorkerRuntime([]byte(runtime+tc.extra), "10"); got != tc.ok {
				t.Fatalf("got %v", got)
			}
		})
	}
	if onlyWorkerRuntime([]byte("10 1 zsh\n"), "10") {
		t.Fatal("interactive shell accepted")
	}
	if onlyWorkerRuntime([]byte(runtime), "99") {
		t.Fatal("missing PID accepted")
	}
}

func waitingQyar350Evidence() *waitingEvidence {
	return &waitingEvidence{Worker: "mirelurk", Source: "kasb-qyar.350", Branch: "polecat/mirelurk/kasb-qyar.350@mx1",
		Head: "1111111111111111111111111111111111111111", Preflight: "/r/receipt.json", Rollout: "/r/rollout.jsonl"}
}

func argsHave(args []string, want string) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

// hq-t21757: recovery and P0 sources get the evidence note but no hold.
func TestWaitingPreflightUpdateArgsSkipsHoldOnRecoverySources(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source *beads.Issue
		hold   bool
	}{
		{"ordinary P2", &beads.Issue{ID: "kasb-qyar.350", Priority: 2}, true},
		{"main-recovery", &beads.Issue{ID: "kasb-qyar.350", Priority: 2, Labels: []string{"main-recovery"}}, false},
		{"ci-train-failure", &beads.Issue{ID: "kasb-qyar.350", Priority: 1, Labels: []string{"ci-train-failure"}}, false},
		{"P0", &beads.Issue{ID: "kasb-qyar.350", Priority: 0}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.source.Status, tc.source.Assignee = "in_progress", "kasb_core/polecats/mirelurk"
			args := waitingPreflightUpdateArgs(tc.source, waitingQyar350Evidence())
			if got := argsHave(args, "--add-label=needs-review"); got != tc.hold {
				t.Fatalf("needs-review added = %v, want %v (%v)", got, tc.hold, args)
			}
			if got := argsHave(args, "--add-label="+waitingPreflightHoldLabel); got != tc.hold {
				t.Fatalf("companion label added = %v, want %v (%v)", got, tc.hold, args)
			}
			note := args[len(args)-1]
			if !strings.HasPrefix(note, "--append-notes=") || !strings.Contains(note, "polecat/mirelurk/kasb-qyar.350@mx1") {
				t.Fatalf("evidence note missing: %v", args)
			}
			if got := strings.Contains(note, waitingPreflightMarker); got != tc.hold {
				t.Fatalf("marker present = %v, want %v", got, tc.hold)
			}
			if !argsHave(args, "--if-status=in_progress") || !argsHave(args, "--if-assignee=kasb_core/polecats/mirelurk") {
				t.Fatalf("guards missing: %v", args)
			}
		})
	}
}

type fakeWaitingReviewBeads struct {
	issue    *beads.Issue
	removed  []string
	comments []string
}

func (f *fakeWaitingReviewBeads) Show(string) (*beads.Issue, error) { return f.issue, nil }
func (f *fakeWaitingReviewBeads) Update(_ string, opts beads.UpdateOptions) error {
	f.removed = append(f.removed, opts.RemoveLabels...)
	return nil
}
func (f *fakeWaitingReviewBeads) AddComment(_ string, c string) error {
	f.comments = append(f.comments, c)
	return nil
}

func waitingNote() string {
	args := waitingPreflightUpdateArgs(&beads.Issue{ID: "kasb-qyar.350", Priority: 2}, waitingQyar350Evidence())
	return strings.TrimPrefix(args[len(args)-1], "--append-notes=")
}

func TestClearWorkerWaitingNeedsReview(t *testing.T) {
	const newHead = "2222222222222222222222222222222222222222"
	const branch = "polecat/mirelurk/kasb-qyar.350@mx2"
	for _, tc := range []struct {
		name, notes, branch, head string
		labels                    []string
		want                      bool
	}{
		{"same worker new head removes the waiting hold", "earlier\n" + waitingNote(), branch, newHead, []string{"needs-review", waitingPreflightHoldLabel}, true},
		{"needs-review added by someone else stays", "Mayor: hold for design review", branch, newHead, []string{"needs-review"}, false},
		// Review fix: the marker note is permanent. After the waiting hold was
		// removed by hand (both labels), a later human needs-review must stay.
		{"marker present, needs-review re-added later stays", waitingNote(), branch, newHead, []string{"needs-review"}, false},
		{"another worker's submission leaves it", waitingNote(), "polecat/nux/kasb-qyar.350@mx3", newHead, []string{"needs-review", waitingPreflightHoldLabel}, false},
		{"same failed head leaves it", waitingNote(), branch, waitingQyar350Evidence().Head, []string{"needs-review", waitingPreflightHoldLabel}, false},
		{"no label, nothing to do", waitingNote(), branch, newHead, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bd := &fakeWaitingReviewBeads{issue: &beads.Issue{ID: "kasb-qyar.350", Notes: tc.notes, Labels: tc.labels}}
			got := clearWorkerWaitingNeedsReview(bd, "kasb-qyar.350", "kasb-wisp-u87hwq", tc.branch, tc.head, io.Discard)
			if got != tc.want {
				t.Fatalf("removed = %v, want %v", got, tc.want)
			}
			if tc.want && (len(bd.removed) != 2 || bd.removed[0] != "needs-review" || bd.removed[1] != waitingPreflightHoldLabel || len(bd.comments) != 1) {
				t.Fatalf("removed=%v comments=%v", bd.removed, bd.comments)
			}
			if !tc.want && len(bd.removed) != 0 {
				t.Fatalf("label touched: %v", bd.removed)
			}
		})
	}
}

// Review fix: needs-review removed by hand but the companion left behind.
// gt done drops only the stale companion and never touches needs-review.
func TestClearWorkerWaitingNeedsReviewDropsStaleCompanion(t *testing.T) {
	bd := &fakeWaitingReviewBeads{issue: &beads.Issue{ID: "kasb-qyar.350", Notes: waitingNote(), Labels: []string{waitingPreflightHoldLabel}}}
	if clearWorkerWaitingNeedsReview(bd, "kasb-qyar.350", "kasb-wisp-u87hwq", "polecat/mirelurk/kasb-qyar.350@mx2", "2222222222222222222222222222222222222222", io.Discard) {
		t.Fatal("reported needs-review removed")
	}
	if len(bd.removed) != 1 || bd.removed[0] != waitingPreflightHoldLabel {
		t.Fatalf("removed=%v, want only the stale companion", bd.removed)
	}
}
