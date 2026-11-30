//go:build !windows

package refinery

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/gastown/internal/beads"
)

// installTerminalMRBDStub answers `bd show` with one MR in the given status and
// records every update/close invocation in calls.log.
func installTerminalMRBDStub(t *testing.T, status string) (log string) {
	t.Helper()
	beads.ResetBdAllowStaleCacheForTest()
	t.Cleanup(beads.ResetBdAllowStaleCacheForTest)
	dir := t.TempDir()
	log = filepath.Join(dir, "calls.log")
	mr := `{"id":"gt-wisp-mr1","title":"Merge: gt-src","description":"branch: polecat/t/gt-src\ntarget: main\nsource_issue: gt-src\nrig: gastown\ncommit_sha: 1111111111111111111111111111111111111111","status":"` + status + `","priority":1,"issue_type":"task","created_at":"2026-11-30T00:00:00Z","updated_at":"2026-11-30T00:00:00Z","ephemeral":true,"labels":["gt:merge-request"]}`
	script := `#!/bin/sh
if [ "${1:-}" = "--allow-stale" ]; then
  if [ "${2:-}" = "version" ]; then echo "Error: unknown flag: --allow-stale" >&2; exit 0; fi
  shift
fi
case "${1:-}" in
  show) printf '%s\n' '[` + mr + `]'; exit 0 ;;
  update|close) echo "$*" >> "` + log + `"; printf '%s\n' '[]'; exit 0 ;;
  *) printf '%s\n' '[]'; exit 0 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "bd"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return log
}

func closedByStub(t *testing.T, log string) bool {
	data, _ := os.ReadFile(log)
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "close") && strings.Contains(line, "gt-wisp-mr1") {
			return true
		}
	}
	return false
}

// hq-d1ha3h: the lander marks a batch MR in_progress before its push; the
// verified post-merge must still close it, and nothing else may.
func TestCloseTerminalMRInProgressOnlyWithAcceptInProgress(t *testing.T) {
	for _, tc := range []struct {
		status string
		accept bool
		closed bool
	}{
		{"in_progress", true, true},
		{"in_progress", false, false},
		{"open", false, true},
		{"open", true, true},
		{"blocked", true, false},
	} {
		log := installTerminalMRBDStub(t, tc.status)
		b := beads.New(t.TempDir())
		res, err := closeTerminalMR(b, "gt-wisp-mr1", terminalMRCloseOptions{
			Reason: string(CloseReasonMerged), AcceptInProgress: tc.accept,
		})
		if err != nil {
			t.Fatalf("%s accept=%v: %v", tc.status, tc.accept, err)
		}
		if res.Closed != tc.closed || closedByStub(t, log) != tc.closed {
			t.Fatalf("%s accept=%v: Closed=%v stubClose=%v, want %v", tc.status, tc.accept, res.Closed, closedByStub(t, log), tc.closed)
		}
	}
}
