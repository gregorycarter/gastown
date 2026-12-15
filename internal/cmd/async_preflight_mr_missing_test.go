package cmd

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/steveyegge/gastown/internal/asyncpreflight"
	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/config"
)

// hq-plvxni: only the typed not-found is a definitive "missing"; a connection
// error, a timeout or any other error stays unknown.
func TestMRStateFromBeadsNotFoundIsMissing(t *testing.T) {
	for _, err := range []error{beads.ErrNotFound, fmt.Errorf("hydrating merge-request dependencies: x: %w", beads.ErrNotFound)} {
		st := mrStateFromBeads(func(string) (*beads.Issue, error) { return nil, err })("kasb-wisp-lumsbf")
		if !st.Missing || st.Known || st.Closed {
			t.Fatalf("%v: %+v, want Missing only", err, st)
		}
	}
	for _, err := range []error{
		errors.New("dial tcp 127.0.0.1:3307: connect: connection refused"),
		errors.New("bd show kasb-wisp-lumsbf: context deadline exceeded"),
		beads.ErrNotInstalled,
	} {
		if st := mrStateFromBeads(func(string) (*beads.Issue, error) { return nil, err })("kasb-wisp-lumsbf"); st.Missing || st.Known {
			t.Fatalf("%v treated as %+v", err, st)
		}
	}
}

func TestPrintPreflightPruneNamesMRMissing(t *testing.T) {
	var out bytes.Buffer
	printPreflightPrune(&out, asyncpreflight.PruneResult{
		Stopped:     []string{"/r/a.json", "/r/b.json"},
		StopReasons: map[string]string{"/r/a.json": asyncpreflight.PruneReasonMRMissing},
	})
	if got := out.String(); got != "stopped\t/r/a.json\tmr-missing\nstopped\t/r/b.json\n" {
		t.Fatalf("output %q", got)
	}
	out.Reset()
	printPreflightPrune(&out, asyncpreflight.PruneResult{MissingMRsIgnored: 3})
	if !strings.Contains(out.String(), "routing failure") || !strings.Contains(out.String(), "mr-missing") {
		t.Fatalf("output %q", out.String())
	}
}

// hq-n546dg: delivery.async_preflight_hang_window reaches the marker.
func TestAsyncPreflightHangWindowFromSettings(t *testing.T) {
	for _, c := range []struct {
		setting string
		want    time.Duration
	}{
		{"", 20 * time.Minute}, {"25m", 25 * time.Minute}, {"25M", 25 * time.Minute},
		{"off", 0}, {"OFF", 0}, {"0", 0}, {"0s", 0}, {"-5m", 0},
		{"garbage", 20 * time.Minute},
	} {
		stubLaunch(t, nil)
		s := asyncSettings(true)
		s.Delivery.AsyncPreflightHangWindow = c.setting
		head := strings.Repeat("a", 40)
		sub, err := startAsyncPreflightForDone(s, t.TempDir(), "kasb_core", "kasb-x.1", "b", "/w", "", fakeRev(head),
			func() (string, error) { return head, nil }, func() (string, error) { return "", nil },
			[]string{"--requirement", "R", "--acceptance-test", "A"}, time.Now(), asyncpreflight.RebaseRecord{})
		if err != nil {
			t.Fatal(err)
		}
		m, _ := asyncpreflight.Load(sub.MarkerPath)
		if m.HangWindow() != c.want {
			t.Fatalf("setting %q: hang window %s, want %s", c.setting, m.HangWindow(), c.want)
		}
	}
	if (&config.RigSettings{}).AsyncPreflightHangWindowOrDefault() != 20*time.Minute {
		t.Fatal("default hang window is not 20m")
	}
}

func TestSourceReadableFromBeads(t *testing.T) {
	ok := sourceReadableFromBeads(func(id string) (*beads.Issue, error) { return &beads.Issue{ID: id}, nil })
	if !ok("kasb-46jq1") {
		t.Fatal("a readable source was refused")
	}
	for _, show := range []func(string) (*beads.Issue, error){
		func(string) (*beads.Issue, error) { return nil, beads.ErrNotFound }, // "database not found" maps here too
		func(string) (*beads.Issue, error) { return nil, errors.New("connection refused") },
		func(string) (*beads.Issue, error) { return nil, nil },
		func(string) (*beads.Issue, error) { return &beads.Issue{ID: "other"}, nil },
	} {
		if sourceReadableFromBeads(show)("kasb-46jq1") {
			t.Fatal("an unreadable source counted as readable")
		}
	}
}
