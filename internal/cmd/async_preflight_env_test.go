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

// hq-0lt7eh: a detached preflight is capped below the pool, so the last slot stays
// free for focused polecat runs; without the setting nothing changes.
func TestAsyncPreflightRunnerCapsTestSlots(t *testing.T) {
	for _, tc := range []struct{ name, limit, total, want string }{
		{"reserves the last slot", "3", "4", "3"},
		{"unset keeps the pool", "", "4", "4"},
		{"zero is ignored", "0", "4", "4"},
		{"invalid is ignored", "x", "4", "4"},
		{"never raises the total", "6", "4", "4"},
		{"disabled pool stays disabled", "3", "0", "0"},
		{"unset total stays unset", "3", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(asyncPreflightTestSlotsEnv, tc.limit)
			t.Setenv("KASB_TEST_SLOTS", tc.total)
			scrubAsyncPreflightEnv()
			if got := os.Getenv("KASB_TEST_SLOTS"); got != tc.want {
				t.Fatalf("KASB_TEST_SLOTS = %q, want %q", got, tc.want)
			}
			scrubAsyncPreflightEnv() // runs again in the detached child
			if got := os.Getenv("KASB_TEST_SLOTS"); got != tc.want {
				t.Fatalf("second scrub: KASB_TEST_SLOTS = %q, want %q", got, tc.want)
			}
		})
	}
}
