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
	}{{"", 15 * time.Minute}, {"20m", 20 * time.Minute}, {"off", 0}, {"0", 0}, {"bogus", 15 * time.Minute}} {
		stubLaunch(t, nil)
		s := asyncSettings(true)
		s.Delivery.AsyncPreflightHangWindow = c.setting
		head := strings.Repeat("a", 40)
		sub, err := startAsyncPreflightForDone(s, t.TempDir(), "kasb_core", "kasb-x.1", "b", "/w", "", fakeRev(head),
			func() (string, error) { return head, nil }, func() (string, error) { return "", nil },
			[]string{"--requirement", "R"}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		m, _ := asyncpreflight.Load(sub.MarkerPath)
		if m.HangWindow() != c.want {
			t.Fatalf("setting %q: hang window %s, want %s", c.setting, m.HangWindow(), c.want)
		}
	}
	if (&config.RigSettings{}).AsyncPreflightHangWindowOrDefault() != 15*time.Minute {
		t.Fatal("default hang window is not 15m")
	}
}
