package refinery

import (
	"os"
	"testing"

	"github.com/steveyegge/gastown/internal/testutil"
)

func TestMain(m *testing.M) {
	// Unmerged MR closes look up witness cleanup wisps with the real bd; the
	// tests that cover that path stub this seam themselves (hq-2qdxu3).
	findOpenCleanupWispsForBranch = func(string, string) ([]string, error) { return nil, nil }
	code := testutil.RunMainWithBeadsIsolation(m)
	testutil.TerminateDoltContainer()
	os.Exit(code)
}
