package refinery

import (
	"os"
	"testing"

	"github.com/steveyegge/gastown/internal/testutil"
)

func TestMain(m *testing.M) {
	code := testutil.RunMainWithBeadsIsolation(m)
	testutil.TerminateDoltContainer()
	os.Exit(code)
}
