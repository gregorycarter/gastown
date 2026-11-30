//go:build windows

package testutil

import (
	"os"
	"testing"
)

// DisableBeadsDoltAutoStart: see test_dolt_reaper.go (hq-zrhgx4).
func DisableBeadsDoltAutoStart() {
	if _, set := os.LookupEnv("BEADS_DOLT_AUTO_START"); !set {
		_ = os.Setenv("BEADS_DOLT_AUTO_START", "0")
	}
}

// RunMainWithBeadsIsolation: on Windows only the auto-start default applies.
func RunMainWithBeadsIsolation(m *testing.M) int {
	DisableBeadsDoltAutoStart()
	return m.Run()
}
