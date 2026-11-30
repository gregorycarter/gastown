//go:build !windows

package testutil

import (
	"os"
	"testing"
	"time"
)

func TestParseEtime(t *testing.T) {
	cases := map[string]time.Duration{
		"00:05":       5 * time.Second,
		"12:34":       12*time.Minute + 34*time.Second,
		"01:02:03":    time.Hour + 2*time.Minute + 3*time.Second,
		"2-03:04:05":  51*time.Hour + 4*time.Minute + 5*time.Second,
		"59-11:35:55": 59*24*time.Hour + 11*time.Hour + 35*time.Minute + 55*time.Second,
	}
	for in, want := range cases {
		got, ok := parseEtime(in)
		if !ok || got != want {
			t.Fatalf("parseEtime(%q) = %v,%v want %v", in, got, ok, want)
		}
	}
	for _, bad := range []string{"", "x", "1:2:3:4", "a-01:02"} {
		if _, ok := parseEtime(bad); ok {
			t.Fatalf("parseEtime(%q) should fail", bad)
		}
	}
}

func TestOrphanedTestDoltSelection(t *testing.T) {
	tmp := "/var/folders/xx/T"
	roots := []string{tmp, "/private" + tmp}
	ps := "" +
		"101 1 17:02:00 /opt/homebrew/bin/dolt sql-server --config /var/folders/xx/T/TestCreateStagedConvoy_1/002/.beads/dolt-server-config.yaml\n" +
		"102 1 05:00 /opt/homebrew/bin/dolt sql-server --config /var/folders/xx/T/TestAddWithOptions_2/001/.beads/dolt-server-config.yaml\n" +
		"103 1 05:00 /opt/homebrew/bin/dolt sql-server --config=/var/folders/xx/T/TestLive_3/001/.beads/dolt-server-config.yaml\n" +
		"104 1 30-00:00:00 /opt/homebrew/bin/dolt sql-server --config /Users/me/town/.dolt-data/config.yaml\n" +
		"105 4242 20:00:00 /opt/homebrew/bin/dolt sql-server --config /var/folders/xx/T/TestOwned_4/001/c.yaml\n" +
		"106 1 20:00:00 /opt/homebrew/bin/dolt sql-server --config /var/folders/xx/T/go-build123/c.yaml\n" +
		"107 1 20:00:00 grep dolt sql-server\n"
	procs := parseTestDoltProcs(ps)
	if len(procs) != 6 {
		t.Fatalf("parsed %d dolt procs, want 6 (grep line excluded): %+v", len(procs), procs)
	}
	present := map[string]bool{
		"/var/folders/xx/T/TestLive_3/001/.beads/dolt-server-config.yaml":               true,
		"/var/folders/xx/T/TestCreateStagedConvoy_1/002/.beads/dolt-server-config.yaml": true,
	}
	exists := func(p string) bool { return present[p] }
	want := map[int]bool{
		101: true,  // config present but 17 h old: a timed-out run's leftover
		102: true,  // config gone: its test finished without stopping it
		103: false, // young, config present: a test still running
		104: false, // production server, config outside the temp dir
		105: false, // still parented by a live process
		106: false, // temp, but not a Test* directory
	}
	for _, p := range procs {
		if got := isOrphanedTestDolt(p, roots, exists); got != want[p.pid] {
			t.Fatalf("pid %d orphaned=%v, want %v (%+v)", p.pid, got, want[p.pid], p)
		}
	}
}

func TestDisableBeadsDoltAutoStartRespectsExplicitValue(t *testing.T) {
	t.Setenv("BEADS_DOLT_AUTO_START", "1")
	DisableBeadsDoltAutoStart()
	if got := os.Getenv("BEADS_DOLT_AUTO_START"); got != "1" {
		t.Fatalf("explicit opt-in overwritten: %q", got)
	}
	os.Unsetenv("BEADS_DOLT_AUTO_START")
	DisableBeadsDoltAutoStart()
	if got := os.Getenv("BEADS_DOLT_AUTO_START"); got != "0" {
		t.Fatalf("default = %q, want 0", got)
	}
}
