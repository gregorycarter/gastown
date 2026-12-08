package polecat

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeContainer is one compose container the fake docker knows.
type fakeContainer struct {
	project, workingDir, state string
	created, started           time.Time
}

// fakeDocker answers `docker ps` and `docker inspect` from containers and
// records every call. It never reaches the real docker.
type fakeDocker struct {
	mu         sync.Mutex
	containers []fakeContainer
	psErr      error
	inspectErr error
	stopErr    map[string]error
	block      bool
	calls      [][]string
}

func containerID(i int) string { return fmt.Sprintf("%064x", i+1) }

func (d *fakeDocker) run(ctx context.Context, args ...string) ([]byte, error) {
	d.mu.Lock()
	d.calls = append(d.calls, append([]string(nil), args...))
	d.mu.Unlock()
	if d.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	switch {
	case len(args) > 0 && args[0] == "ps":
		if d.psErr != nil {
			return nil, d.psErr
		}
		var b strings.Builder
		for i, c := range d.containers {
			fmt.Fprintf(&b, "%s\t%s\t%s\t%s\t%s\n", containerID(i), c.project, c.workingDir, c.state, c.created.Format("2006-01-02 15:04:05 -0700 MST"))
		}
		return []byte(b.String()), nil
	case len(args) > 0 && args[0] == "inspect":
		if d.inspectErr != nil {
			return nil, d.inspectErr
		}
		var b strings.Builder
		for _, id := range args[3:] {
			for i, c := range d.containers {
				if containerID(i) == id {
					fmt.Fprintf(&b, "%s\t%s\n", id, c.started.Format(time.RFC3339Nano))
				}
			}
		}
		return []byte(b.String()), nil
	case len(args) >= 3 && args[0] == "compose" && args[1] == "-p":
		if err := d.stopErr[args[2]]; err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (d *fakeDocker) stops() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for _, c := range d.calls {
		if c[0] == "compose" {
			out = append(out, c[2])
		}
	}
	return out
}

func (d *fakeDocker) inspects() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, c := range d.calls {
		if c[0] == "inspect" {
			n++
		}
	}
	return n
}

// up is a running container created and started at the same time.
func up(project, workingDir string, at time.Time) fakeContainer {
	return fakeContainer{project: project, workingDir: workingDir, state: "running", created: at, started: at}
}

func assertNoDestructiveDockerCalls(t *testing.T, d *fakeDocker) {
	t.Helper()
	for _, c := range d.calls {
		joined := " " + strings.Join(c, " ") + " "
		for _, banned := range []string{" down ", " -v ", " --volumes ", " prune ", " rm ", " kill "} {
			if strings.Contains(joined, banned) {
				t.Fatalf("destructive docker call: %v", c)
			}
		}
		if c[0] == "compose" && strings.Join(c, " ") != "compose -p "+c[2]+" stop -t 10" {
			t.Fatalf("unexpected compose call: %v", c)
		}
	}
}

type composeHarness struct {
	town, clone, other string
	now                time.Time
	logs               []string
}

func newComposeHarness(t *testing.T) *composeHarness {
	town := t.TempDir()
	return &composeHarness{
		town:  town,
		clone: filepath.Join(town, "kasb_core", "polecats", "shiny", "kasb_core"),
		other: filepath.Join(town, "kasb_core", "polecats", "brahmin", "kasb_core"),
		now:   time.Date(2026, 12, 8, 11, 0, 0, 0, time.UTC),
	}
}

func (h *composeHarness) stop(d *fakeDocker, beads ...string) []ComposeStop {
	return StopPolecatComposeProjects(ComposeStopOptions{
		TownRoot: h.town, Rig: "kasb_core", Polecat: "shiny", BeadIDs: beads,
		Run: d.run, Now: func() time.Time { return h.now },
		Logf: func(f string, a ...any) { h.logs = append(h.logs, fmt.Sprintf(f, a...)) },
	})
}

func (h *composeHarness) log() string { return strings.Join(h.logs, "\n") }

// hq-tlcp6f: only projects whose every container lives in this polecat's
// directory AND whose name carries the polecat or its bead are stopped, with
// `compose -p <project> stop`; shared, infrastructure and other agents'
// projects are untouched.
func TestStopPolecatComposeProjectsOwnershipAndExclusions(t *testing.T) {
	h := newComposeHarness(t)
	threeHours := h.now.Add(-3 * time.Hour)
	old := h.now.Add(-2 * time.Hour)
	town, clone, other := h.town, h.clone, h.other
	d := &fakeDocker{containers: []fakeContainer{
		// The leak: 6 containers of a demo stack started in shiny's clone.
		up("kasb-wseqk-demo", clone, threeHours),
		up("kasb-wseqk-demo", clone, threeHours.Add(time.Minute)),
		up("kasb-wseqk-demo", clone, threeHours),
		up("kasb-wseqk-demo", clone, threeHours),
		up("kasb-wseqk-demo", clone, threeHours),
		up("kasb-wseqk-demo", filepath.Join(clone, "deploy"), threeHours),
		// A second owned project named after the polecat, one container exited.
		up("shiny-scratch", clone, h.now.Add(-40*time.Minute)),
		{project: "shiny-scratch", workingDir: clone, state: "exited", created: old, started: old},
		// Owned but stopped already: nothing to do.
		{project: "shiny-old", workingDir: clone, state: "exited", created: old, started: old},
		// The rig's shared default project (host-port postgres/temporal).
		up("kasb_core", clone, h.now.Add(-7*24*time.Hour)),
		// Shared: started from shiny and from brahmin.
		up("shiny-shared", clone, old),
		up("shiny-shared", other, old),
		// Infrastructure, even when started from the polecat.
		up("kasb-dev-infra", filepath.Join(town, ".runtime", "kasb-infra"), old),
		up("kasb-dev-infra", clone, old),
		up("shiny-preflight-db", clone, old),
		up("shiny-candidate-7", clone, old),
		up("shiny-staging-journey", clone, old),
		// Other agents' projects.
		up("brahmin-demo", other, old),
		up("crew-stack", filepath.Join(town, "kasb_core", "crew", "greg", "kasb_core"), old),
		up("mayor-stack", filepath.Join(town, "kasb_core", "mayor", "rig"), old),
		up("refinery-stack", filepath.Join(town, "kasb_core", "refinery", "rig"), old),
		up("operator-stack", filepath.Join(town, "operator-work", "x"), old),
		// A sibling whose name shares a prefix is not shiny's.
		up("shiny2-demo", filepath.Join(town, "kasb_core", "polecats", "shiny2", "kasb_core"), old),
		// No working dir label, or a relative one: never owned.
		up("unlabelled", "", old),
		up("relative", "kasb_core/polecats/shiny/kasb_core", old),
	}}
	got := h.stop(d, "kasb-wseqk")

	if stops := d.stops(); strings.Join(stops, ",") != "kasb-wseqk-demo,shiny-scratch" {
		t.Fatalf("stopped %v, want only kasb-wseqk-demo and shiny-scratch\nlogs:\n%s", stops, h.log())
	}
	assertNoDestructiveDockerCalls(t, d)
	if d.inspects() != 1 {
		t.Fatalf("inspect calls = %d, want one batched call", d.inspects())
	}
	if len(got) != 2 || got[0].Project != "kasb-wseqk-demo" || got[0].Containers != 6 || got[0].Age != "3h0m0s" || got[1].Containers != 1 {
		t.Fatalf("stops = %+v", got)
	}
	for _, want := range []string{"stopped project kasb-wseqk-demo (6 containers, age 3h0m0s)", "kept project kasb_core", "kept project shiny-shared", "kept project kasb-dev-infra", "kept project shiny-preflight-db"} {
		if !strings.Contains(h.log(), want) {
			t.Fatalf("log lacks %q:\n%s", want, h.log())
		}
	}
}

// Review of hq-tlcp6f: a shared default name such as kasb_local_kyc (the
// default in run_local_kyc_journeys.sh) is not the polecat's even when every
// container carries its working dir.
func TestStopPolecatComposeProjectsSharedNameNotOwned(t *testing.T) {
	h := newComposeHarness(t)
	old := h.now.Add(-2 * time.Hour)
	d := &fakeDocker{containers: []fakeContainer{
		up("kasb_local_kyc", h.clone, old),
		up("kasb_local_kyc", h.clone, old),
		up("kasb_chrome_l6mjb_20261127", h.clone, old),
		up("kasb-trust-x", h.clone, old), // 'rust' must not match inside 'trust'
	}}
	if got := h.stop(d, "kasb-wseqk"); len(got) != 0 || len(d.stops()) != 0 {
		t.Fatalf("stopped %v\nlogs:\n%s", d.stops(), h.log())
	}
	if !strings.Contains(h.log(), "kept project kasb_local_kyc (2 running): name-not-owned") {
		t.Fatalf("skip reason not logged:\n%s", h.log())
	}
	h2 := newComposeHarness(t)
	StopPolecatComposeProjects(ComposeStopOptions{TownRoot: h2.town, Rig: "kasb_core", Polecat: "rust", Run: d.run, Now: func() time.Time { return h2.now }, Logf: func(string, ...any) {}})
	if len(d.stops()) != 0 {
		t.Fatalf("token match leaked into a longer word: %v", d.stops())
	}
}

// A project named after the polecat's bead is stopped; '.', '_' and '-' are
// equivalent and case is ignored.
func TestStopPolecatComposeProjectsBeadNamedProjectStopped(t *testing.T) {
	h := newComposeHarness(t)
	old := h.now.Add(-2 * time.Hour)
	d := &fakeDocker{containers: []fakeContainer{
		up("kasb-wseqk-demo", h.clone, old),
		up("KASB_QYAR_377_journey", h.clone, old),
		up("kasb-qyar-3770-demo", h.clone, old), // a different bead
	}}
	h.stop(d, "kasb-wseqk", "kasb-qyar.377")
	if stops := d.stops(); strings.Join(stops, ",") != "KASB_QYAR_377_journey,kasb-wseqk-demo" {
		t.Fatalf("stopped %v\nlogs:\n%s", stops, h.log())
	}
	assertNoDestructiveDockerCalls(t, d)
}

// A container started within 30 minutes (someone may have started this
// polecat's stack for live use) keeps the whole project; so does an
// unreadable start time.
func TestStopPolecatComposeProjectsRecentlyStartedNotStopped(t *testing.T) {
	h := newComposeHarness(t)
	created := h.now.Add(-5 * time.Hour)
	d := &fakeDocker{containers: []fakeContainer{
		// Created by shiny hours ago, restarted 10 minutes ago: labels still say shiny.
		{project: "kasb-wseqk-demo", workingDir: h.clone, state: "running", created: created, started: h.now.Add(-10 * time.Minute)},
		up("kasb-wseqk-demo", h.clone, created),
		up("shiny-scratch", h.clone, created),
	}}
	h.stop(d, "kasb-wseqk")
	if stops := d.stops(); strings.Join(stops, ",") != "shiny-scratch" {
		t.Fatalf("stopped %v\nlogs:\n%s", stops, h.log())
	}
	if !strings.Contains(h.log(), "kept project kasb-wseqk-demo (2 running): recently-started") {
		t.Fatalf("skip reason not logged:\n%s", h.log())
	}

	failing := &fakeDocker{containers: []fakeContainer{up("kasb-wseqk-demo", h.clone, created)}, inspectErr: errors.New("daemon busy")}
	h.stop(failing, "kasb-wseqk")
	if len(failing.stops()) != 0 || !strings.Contains(h.log(), "start-time-unknown") {
		t.Fatalf("inspect failure must keep the stack: stops=%v\n%s", failing.stops(), h.log())
	}
}

// Docker missing, failing or hanging never blocks: errors are logged and the
// call returns within its timeouts.
func TestStopPolecatComposeProjectsDockerTrouble(t *testing.T) {
	h := newComposeHarness(t)
	var logs []string
	logf := func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }
	opts := func(d *fakeDocker) ComposeStopOptions {
		return ComposeStopOptions{TownRoot: h.town, Rig: "kasb_core", Polecat: "shiny", Run: d.run, Logf: logf, Now: func() time.Time { return h.now }}
	}

	missing := &fakeDocker{psErr: errors.New(`exec: "docker": executable file not found in $PATH`)}
	if got := StopPolecatComposeProjects(opts(missing)); got != nil {
		t.Fatalf("missing docker: %+v", got)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "executable file not found") {
		t.Fatalf("missing docker not logged: %v", logs)
	}

	hung := &fakeDocker{block: true}
	o := opts(hung)
	o.ListTimeout = 50 * time.Millisecond
	start := time.Now()
	StopPolecatComposeProjects(o)
	if time.Since(start) > 5*time.Second {
		t.Fatal("hung docker blocked the caller")
	}

	// One failing stop does not prevent the next.
	old := h.now.Add(-time.Hour)
	failing := &fakeDocker{containers: []fakeContainer{up("shiny-a", h.clone, old), up("shiny-b", h.clone, old)}, stopErr: map[string]error{"shiny-a": errors.New("daemon busy")}}
	got := StopPolecatComposeProjects(opts(failing))
	if len(got) != 2 || got[0].Error == "" || got[1].Error != "" || strings.Join(failing.stops(), ",") != "shiny-a,shiny-b" {
		t.Fatalf("stops = %+v calls=%v", got, failing.stops())
	}

	// An unidentified polecat touches nothing.
	none := &fakeDocker{}
	o = opts(none)
	o.Polecat = "../crew"
	StopPolecatComposeProjects(o)
	if len(none.calls) != 0 {
		t.Fatalf("bad polecat name reached docker: %v", none.calls)
	}
}

// The production runner refuses to run inside a test binary.
func TestDockerComposeRunnerDisabledInTests(t *testing.T) {
	if _, err := DockerComposeRunner(context.Background(), "ps"); !errors.Is(err, errDockerDisabledInTests) {
		t.Fatalf("real docker reachable from tests: %v", err)
	}
}

// gt done defers the stop while a detached preflight runs in the worktree.
func TestStopComposeForPolecatDefersDuringPreflight(t *testing.T) {
	origStop, origPre := stopComposeFn, runningPreflightIn
	t.Cleanup(func() { stopComposeFn, runningPreflightIn = origStop, origPre })
	called := 0
	stopComposeFn = func(o ComposeStopOptions) []ComposeStop { called++; return nil }

	runningPreflightIn = func(string, string) string { return "async preflight running (pid 42)" }
	var logs []string
	StopComposeForPolecat("/town", "kasb_core", "shiny", []string{"kasb-wseqk"}, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
	if called != 0 || !strings.Contains(strings.Join(logs, ""), "deferred") {
		t.Fatalf("stopped during a preflight: called=%d logs=%v", called, logs)
	}
	runningPreflightIn = func(string, string) string { return "" }
	StopComposeForPolecat("/town", "kasb_core", "shiny", []string{"kasb-wseqk"}, func(string, ...any) {})
	if called != 1 {
		t.Fatalf("not stopped without a preflight: called=%d", called)
	}
}

// Retirement stops the sandbox's compose projects before it archives and
// removes the sandbox, and records them in the receipt; a dry run does not.
func TestRetireMergedStopsComposeBeforeArchive(t *testing.T) {
	f := newRetirementFixture(t)
	orig := stopComposeFn
	t.Cleanup(func() { stopComposeFn = orig })
	var seen []ComposeStopOptions
	stopComposeFn = func(o ComposeStopOptions) []ComposeStop {
		seen = append(seen, o)
		if _, err := os.Stat(f.clone); err != nil {
			t.Errorf("compose stop ran after the sandbox was removed: %v", err)
		}
		return []ComposeStop{{Project: "kasb-wseqk-demo", Containers: 6, Age: "3h0m0s"}}
	}
	if r, err := f.manager.RetireMerged("toast", true); err != nil || r.Status != "eligible" || len(seen) != 0 {
		t.Fatalf("dry run: %+v %v stops=%d", r, err, len(seen))
	}
	r, err := f.manager.RetireMerged("toast", false)
	if err != nil || r.Status != "retired" {
		t.Fatalf("retirement: %+v %v", r, err)
	}
	if len(seen) != 1 || seen[0].Rig != "testrig" || seen[0].Polecat != "toast" || seen[0].PolecatDir != filepath.Dir(f.clone) || !containsString(seen[0].BeadIDs, "gt-task") {
		t.Fatalf("stop options = %+v", seen)
	}
	if r.ComposeStopped != "kasb-wseqk-demo (6 containers, age 3h0m0s)" {
		t.Fatalf("receipt compose_stopped = %q", r.ComposeStopped)
	}
}
