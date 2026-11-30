package beads

import (
	"os"
	"testing"
)

// hq-zrhgx4: bd auto-start off for tests that exec bd. (testutil imports this
// package through doltserver, so the default is set inline; other packages'
// TestMains reap leftover test dolt servers.)
func TestMain(m *testing.M) {
	if _, set := os.LookupEnv("BEADS_DOLT_AUTO_START"); !set {
		_ = os.Setenv("BEADS_DOLT_AUTO_START", "0")
	}
	os.Exit(m.Run())
}
