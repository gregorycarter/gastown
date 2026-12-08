package cmd

import "testing"

// hq-tlcp6f: only a clean completion stops the polecat's compose projects.
func TestStopComposeAfterDoneOnlyOnCleanCompletion(t *testing.T) {
	old := stopDoneComposeProjects
	t.Cleanup(func() { stopDoneComposeProjects = old })
	var calls []string
	stopDoneComposeProjects = func(town, rigName, polecatName, issueID string) {
		calls = append(calls, town+"|"+rigName+"|"+polecatName+"|"+issueID)
	}
	cases := []struct {
		exit               string
		pushFailed, mrFail bool
		polecat            string
		want               bool
	}{
		{ExitCompleted, false, false, "shiny", true},
		{ExitEscalated, false, false, "shiny", false},
		{ExitDeferred, false, false, "shiny", false},
		{ExitCompleted, true, false, "shiny", false},
		{ExitCompleted, false, true, "shiny", false},
		{ExitCompleted, false, false, "", false},
	}
	for _, tc := range cases {
		calls = nil
		got := stopComposeAfterDone(tc.exit, tc.pushFailed, tc.mrFail, "/town", "kasb_core", tc.polecat, "kasb-wseqk")
		if got != tc.want || (len(calls) == 1) != tc.want {
			t.Fatalf("%+v: stopped=%v calls=%v", tc, got, calls)
		}
		if tc.want && calls[0] != "/town|kasb_core|shiny|kasb-wseqk" {
			t.Fatalf("call = %q", calls[0])
		}
	}
}
