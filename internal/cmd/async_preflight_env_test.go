package cmd

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// hq-c62gxo: the polecat's bounded slot wait must not reach the async preflight.
func TestAsyncPreflightRunnerDropsPolecatSlotWaitBound(t *testing.T) {
	t.Setenv("KASB_TEST_SLOT_MAX_WAIT", "120")
	t.Setenv("KASB_TEST_SLOTS", "4")
	scrubAsyncPreflightEnv()
	if _, ok := os.LookupEnv("KASB_TEST_SLOT_MAX_WAIT"); ok {
		t.Fatal("KASB_TEST_SLOT_MAX_WAIT still set for the preflight runner")
	}
	if os.Getenv("KASB_TEST_SLOTS") != "4" {
		t.Fatal("other slot settings must be kept")
	}
	out, err := exec.Command("/usr/bin/env").Output()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "KASB_TEST_SLOT_MAX_WAIT=") {
		t.Fatal("child process inherited KASB_TEST_SLOT_MAX_WAIT")
	}
}
