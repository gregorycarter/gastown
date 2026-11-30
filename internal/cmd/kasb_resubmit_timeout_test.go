package cmd

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestResubmitReceiptTimeoutDefaultAndOverride(t *testing.T) {
	t.Setenv("GT_RESUBMIT_RECEIPT_TIMEOUT", "")
	if got := resubmitReceiptTimeout(); got != 180*time.Second {
		t.Fatalf("default = %v, want 180s", got)
	}
	for in, want := range map[string]time.Duration{"5m": 5 * time.Minute, "240": 240 * time.Second, "junk": 180 * time.Second, "-3s": 180 * time.Second} {
		t.Setenv("GT_RESUBMIT_RECEIPT_TIMEOUT", in)
		if got := resubmitReceiptTimeout(); got != want {
			t.Fatalf("%q -> %v, want %v", in, got, want)
		}
	}
}

func TestRunKasbReceiptCheckTimeoutIsNamed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell stub")
	}
	dir := t.TempDir()
	stub := filepath.Join(dir, "slowcheck")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nsleep \"$2\"\necho done\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	old := receiptCheckCommand
	receiptCheckCommand = stub
	t.Cleanup(func() { receiptCheckCommand = old })

	// Over the limit: a clear timeout error naming the check, not "signal: killed".
	_, err := runKasbReceiptCheck(dir, 300*time.Millisecond, "scripts/delivery/preflight.py", "2")
	if err == nil || !strings.Contains(err.Error(), "receipt check preflight.py 2 timed out") ||
		!strings.Contains(err.Error(), "GT_RESUBMIT_RECEIPT_TIMEOUT") {
		t.Fatalf("err = %v, want a named timeout", err)
	}
	// Under the limit: passes.
	out, err := runKasbReceiptCheck(dir, 5*time.Second, "scripts/delivery/preflight.py", "0")
	if err != nil || out != "done" {
		t.Fatalf("out=%q err=%v, want done", out, err)
	}
}
