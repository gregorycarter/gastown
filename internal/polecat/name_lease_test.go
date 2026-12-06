package polecat

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/rig"
	"github.com/steveyegge/gastown/internal/tmux"
)

// installRecordingTmux puts a tmux on PATH that logs every call and reports no
// sessions, so a test can prove Start never reached tmux.
func installRecordingTmux(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	logPath := filepath.Join(bin, "tmux.log")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + logPath + "'\necho \"can't find session\" >&2\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "tmux"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return logPath
}

func assertNoTmuxCalls(t *testing.T, logPath string) {
	t.Helper()
	if data, err := os.ReadFile(logPath); err == nil && len(strings.TrimSpace(string(data))) > 0 {
		t.Fatalf("Start reached tmux:\n%s", data)
	}
}

// hq-mbtpd3: a polecat directory whose worktree is gone never yields a session.
func TestStartRefusesMissingWorktree(t *testing.T) {
	logPath := installRecordingTmux(t)
	rigPath := filepath.Join(t.TempDir(), "testrig")
	if err := os.MkdirAll(filepath.Join(rigPath, "polecats", "synth"), 0755); err != nil {
		t.Fatal(err)
	}
	m := NewSessionManager(tmux.NewTmux(), &rig.Rig{Name: "testrig", Path: rigPath})

	err := m.Start("synth", SessionStartOptions{})
	if !errors.Is(err, ErrWorktreeUnavailable) {
		t.Fatalf("Start err = %v, want ErrWorktreeUnavailable", err)
	}
	assertNoTmuxCalls(t, logPath)
	if _, statErr := os.Stat(filepath.Join(rigPath, "polecats", "synth", "testrig")); !os.IsNotExist(statErr) {
		t.Fatalf("Start recreated the missing worktree path: %v", statErr)
	}
}

// hq-mbtpd3: a worktree path without its own .git resolves git upward (to the
// town repo); Start must refuse it rather than run an agent there.
func TestStartRefusesWorktreeResolvingToEnclosingRepo(t *testing.T) {
	logPath := installRecordingTmux(t)
	town := t.TempDir()
	if out, err := exec.Command("git", "init", "-q", town).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v %s", err, out)
	}
	rigPath := filepath.Join(town, "testrig")
	clone := filepath.Join(rigPath, "polecats", "synth", "testrig")
	if err := os.MkdirAll(clone, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(clone, "README.md"), []byte("skeleton\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(git.EnsureOwnWorktree(clone), git.ErrNotOwnWorktree) {
		t.Fatal("fixture: skeleton must resolve to the enclosing repo")
	}
	m := NewSessionManager(tmux.NewTmux(), &rig.Rig{Name: "testrig", Path: rigPath})

	for name, opts := range map[string]SessionStartOptions{"default": {}, "explicit workdir": {WorkDir: clone}} {
		err := m.Start("synth", opts)
		if !errors.Is(err, ErrWorktreeUnavailable) {
			t.Fatalf("%s: Start err = %v, want ErrWorktreeUnavailable", name, err)
		}
	}
	assertNoTmuxCalls(t, logPath)
	entries, _ := os.ReadDir(clone)
	if len(entries) != 1 {
		t.Fatalf("Start wrote into the skeleton: %v", entries)
	}
}

// A dispatch hands its held lease to Start; Start must use it rather than wait
// on the lock it already holds, and must refuse a lease for another name.
func TestStartUsesDispatchLease(t *testing.T) {
	installRecordingTmux(t)
	rigPath := filepath.Join(t.TempDir(), "testrig")
	mgr := &Manager{rig: &rig.Rig{Name: "testrig", Path: rigPath}}
	lease, err := mgr.leasePolecat("absent", "dispatch")
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	sm := NewSessionManager(tmux.NewTmux(), mgr.rig)

	done := make(chan error, 1)
	go func() { done <- sm.Start("absent", SessionStartOptions{NameLease: lease}) }()
	select {
	case err := <-done:
		if !errors.Is(err, ErrPolecatNotFound) {
			t.Fatalf("Start with lease = %v, want ErrPolecatNotFound", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Start waited on the lock its own dispatch holds")
	}
	if err := sm.Start("other", SessionStartOptions{NameLease: lease}); !errors.Is(err, ErrPolecatLeased) {
		t.Fatalf("Start with another name's lease = %v, want ErrPolecatLeased", err)
	}
	// Without the lease, this process must fail closed instead of deadlocking.
	if err := sm.Start("absent", SessionStartOptions{}); !errors.Is(err, ErrPolecatLeased) {
		t.Fatalf("Start without lease while leased in-process = %v, want ErrPolecatLeased", err)
	}
}

// TestHelperHoldPolecatLease is the "dispatcher" process for
// TestRetireWaitsForDispatchLease. It holds the name lease until stdin closes.
func TestHelperHoldPolecatLease(t *testing.T) {
	rigPath := os.Getenv("GT_TEST_LEASE_RIG")
	if rigPath == "" {
		t.Skip("helper process only")
	}
	mgr := &Manager{rig: &rig.Rig{Name: "testrig", Path: rigPath}}
	lease, err := mgr.leasePolecat(os.Getenv("GT_TEST_LEASE_NAME"), "dispatch")
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout.WriteString("LEASED\n")
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	lease.Release()
}

// hq-mbtpd3: retire (another process) and a dispatch that has reused or
// allocated the same name serialize on the name lease. Retirement waits until
// the dispatch has started its session, then sees a working agent and keeps
// the sandbox.
func TestRetireWaitsForDispatchLease(t *testing.T) {
	f := newRetirementFixture(t)
	helper := exec.Command(os.Args[0], "-test.run=^TestHelperHoldPolecatLease$")
	helper.Env = append(os.Environ(), "GT_TEST_LEASE_RIG="+f.manager.rig.Path, "GT_TEST_LEASE_NAME=toast")
	stdin, err := helper.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := helper.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close(); _ = helper.Wait() }()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "LEASED" {
		t.Fatalf("helper did not take the lease: %q %v", line, err)
	}

	if locked, err := flock.New(polecatLockPath(f.manager.rig.Path, "toast")).TryLock(); err != nil || locked {
		t.Fatalf("lifecycle lock not held by the dispatcher (locked=%v err=%v)", locked, err)
	}

	result := make(chan Retirement, 1)
	go func() { r, _ := f.manager.RetireMerged("toast", false); result <- r }()
	select {
	case r := <-result:
		t.Fatalf("retirement ran while the name was leased for dispatch: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}

	// The dispatcher starts the session, then releases the lease.
	f.fields.AgentState = "working"
	f.fields.HookBead = "gt-next"
	f.save(t)
	_ = stdin.Close()

	select {
	case r := <-result:
		if r.Status != "retained" {
			t.Fatalf("retired a name that was just dispatched: %+v", r)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("retirement did not resume after the lease was released")
	}
	if _, err := os.Stat(f.clone); err != nil {
		t.Fatalf("dispatched worktree removed: %v", err)
	}
}

// In this process, a held lease makes lifecycle operations on the name fail
// closed (never a self-deadlock), and they work again once it is released.
func TestNameLeaseBlocksInProcessLifecycleOps(t *testing.T) {
	f := newRetirementFixture(t)
	lease, err := f.manager.LeaseLifecycle("toast")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.manager.RetireMerged("toast", false); !errors.Is(err, ErrPolecatLeased) {
		t.Fatalf("RetireMerged while leased = %v, want ErrPolecatLeased", err)
	}
	if _, _, err := f.manager.ReuseIdlePolecatLeased("toast", AddOptions{}); !errors.Is(err, ErrPolecatLeased) {
		t.Fatalf("ReuseIdlePolecatLeased while leased = %v, want ErrPolecatLeased", err)
	}
	if _, err := os.Stat(f.clone); err != nil {
		t.Fatalf("sandbox touched while leased: %v", err)
	}
	lease.Release()
	lease.Release() // idempotent
	probe := flock.New(polecatLockPath(f.manager.rig.Path, "toast"))
	if locked, err := probe.TryLock(); err != nil || !locked {
		t.Fatalf("lock still held after Release (locked=%v err=%v)", locked, err)
	}
	_ = probe.Unlock()
}

// hq-mbtpd3 review: a lifecycle wait behind a dispatch lease (nuke, session
// restart, gt up, witness) is bounded and says who it is waiting for.
func TestLifecycleLockWaitIsBoundedAndNamesHolder(t *testing.T) {
	rigPath := filepath.Join(t.TempDir(), "testrig")
	helper := exec.Command(os.Args[0], "-test.run=^TestHelperHoldPolecatLease$")
	helper.Env = append(os.Environ(), "GT_TEST_LEASE_RIG="+rigPath, "GT_TEST_LEASE_NAME=synth")
	stdin, err := helper.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := helper.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close(); _ = helper.Wait() }()
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || strings.TrimSpace(line) != "LEASED" {
		t.Fatalf("helper did not take the lease: %q %v", line, err)
	}

	prevWait, prevOut := polecatLockWait, polecatLockWaitOutput
	t.Cleanup(func() { polecatLockWait, polecatLockWaitOutput = prevWait, prevOut })
	var out strings.Builder
	polecatLockWait, polecatLockWaitOutput = 600*time.Millisecond, &out

	mgr := &Manager{rig: &rig.Rig{Name: "testrig", Path: rigPath}}
	start := time.Now()
	_, err = mgr.lockPolecat("synth")
	if !errors.Is(err, ErrPolecatLockTimeout) {
		t.Fatalf("lockPolecat while a dispatch holds the lease = %v, want ErrPolecatLockTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("bounded wait took %s", elapsed)
	}
	want := fmt.Sprintf("waiting for dispatch lease on synth (pid %d dispatch)", helper.Process.Pid)
	if !strings.Contains(out.String(), want) || !strings.Contains(err.Error(), fmt.Sprintf("pid %d", helper.Process.Pid)) {
		t.Fatalf("wait message %q / error %v; want %q and the holder pid", out.String(), err, want)
	}
	// Session start (gt session restart, gt up, witness restart) uses the same bound.
	if err := os.MkdirAll(filepath.Join(rigPath, "polecats", "synth"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := NewSessionManager(tmux.NewTmux(), mgr.rig).Start("synth", SessionStartOptions{}); !errors.Is(err, ErrPolecatLockTimeout) {
		t.Fatalf("Start behind a dispatch lease = %v, want ErrPolecatLockTimeout", err)
	}
}
