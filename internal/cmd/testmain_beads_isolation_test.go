//go:build !integration

package cmd

import (
	"os"
	"testing"

	"github.com/steveyegge/gastown/internal/testutil"
)

// hq-zrhgx4: bd auto-start off and leftover test dolt servers reaped.
func TestMain(m *testing.M) {
	os.Exit(testutil.RunMainWithBeadsIsolation(m))
}
