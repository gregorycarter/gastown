package beads

import (
	"strings"
	"testing"
)

// hq-aeljas: push_diverged round-trips through the agent description and is
// cleared with push_failed.
func TestPushDivergedFieldRoundTrip(t *testing.T) {
	desc := FormatAgentDescription("agent", &AgentFields{PushFailed: true, PushDiverged: true, Branch: "polecat/nux/gt-1"})
	if !strings.Contains(desc, "push_diverged: true") || !strings.Contains(desc, "push_failed: true") {
		t.Fatalf("description lacks the flags:\n%s", desc)
	}
	got := ParseAgentFields(desc)
	if !got.PushFailed || !got.PushDiverged {
		t.Fatalf("parsed %+v", got)
	}
	plain := FormatAgentDescription("agent", &AgentFields{PushFailed: true})
	if strings.Contains(plain, "push_diverged") {
		t.Fatalf("an ordinary push failure must not carry push_diverged:\n%s", plain)
	}
	if ParseAgentFields(plain).PushDiverged {
		t.Fatal("push_diverged must default to false")
	}
}
