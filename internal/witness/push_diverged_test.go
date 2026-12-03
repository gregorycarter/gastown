package witness

import (
	"strings"
	"testing"
)

// hq-aeljas: a diverged push is reported as such, never as possible work loss.
func TestPushFailureMessagesDistinguishDiverged(t *testing.T) {
	action, mayor := pushFailureMessages("crater", &PolecatDonePayload{PushFailed: true, PushDiverged: true,
		Branch: "polecat/crater/kasb-1", IssueID: "kasb-1"})
	if !strings.HasPrefix(mayor, "PUSH_DIVERGED:") || strings.Contains(mayor, "not on origin") ||
		strings.Contains(mayor, "work loss") || !strings.Contains(mayor, "no work lost") {
		t.Fatalf("diverged mayor message: %q", mayor)
	}
	if !strings.HasPrefix(action, "push-diverged") {
		t.Fatalf("diverged action: %q", action)
	}
	action, mayor = pushFailureMessages("crater", &PolecatDonePayload{PushFailed: true,
		Branch: "polecat/crater/kasb-1", IssueID: "kasb-1"})
	if !strings.HasPrefix(mayor, "PUSH_FAILED:") || !strings.Contains(mayor, "not on origin") ||
		!strings.HasPrefix(action, "push-failed-recovery-needed") {
		t.Fatalf("plain push failure must keep its alarm: %q / %q", action, mayor)
	}
}
