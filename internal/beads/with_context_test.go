package beads

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// hq-rosbhc: WithContext cancels a hung bd subprocess at the caller's
// deadline instead of the 60 s per-call timeout; the original wrapper is
// unaffected.
func TestWithContextCancelsHungBd(t *testing.T) {
	ResetBdAllowStaleCacheForTest()
	t.Cleanup(ResetBdAllowStaleCacheForTest)
	binDir := t.TempDir()
	script := "#!/bin/sh\ncase \"$*\" in\n  *version*) echo 'bd version test'; exit 0 ;;\nesac\nexec sleep 30\n"
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	b := New(t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := b.WithContext(ctx).Run("sql", "--json", "SELECT 1"); err == nil {
		t.Fatal("hung bd returned no error")
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("cancelled bd took %s", elapsed)
	}
	if b.ctx != nil {
		t.Fatal("WithContext changed the original wrapper")
	}
}
