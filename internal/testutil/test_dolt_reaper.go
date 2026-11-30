//go:build !windows

package testutil

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// hq-zrhgx4: gt tests that exec the real bd in temp towns let bd AUTO-START a
// per-.beads dolt sql-server. bd daemonises it (ppid 1 from birth), so no
// t.Cleanup or process group reaches it, and a -timeout panic skips cleanup
// entirely. On 30 Nov 2026 112 such servers (7-17 h old) plus hung credential
// helpers swamped a shared host. Tests now run with bd's auto-start off and
// every TestMain reaps leftovers from earlier runs.

// orphanedTestDoltMaxAge bounds how long a test's bd server may live. No
// package suite runs this long, so an older server is a leftover even when its
// temp directory still exists (a -timeout panic never removes it).
const orphanedTestDoltMaxAge = 45 * time.Minute

// DisableBeadsDoltAutoStart makes bd in tests run without auto-starting a
// detached dolt sql-server. An explicit BEADS_DOLT_AUTO_START wins, so a test
// that needs a server opts in (and must stop it in t.Cleanup).
func DisableBeadsDoltAutoStart() {
	if _, set := os.LookupEnv("BEADS_DOLT_AUTO_START"); !set {
		_ = os.Setenv("BEADS_DOLT_AUTO_START", "0")
	}
}

// RunMainWithBeadsIsolation is the TestMain body for packages whose tests
// exec bd: auto-start off, leftovers reaped before and after the run.
func RunMainWithBeadsIsolation(m *testing.M) int {
	DisableBeadsDoltAutoStart()
	reapAndReport("before")
	code := m.Run()
	reapAndReport("after")
	return code
}

func reapAndReport(when string) {
	n, err := ReapOrphanedTestDoltServers()
	if err != nil {
		fmt.Fprintf(os.Stderr, "testutil: orphaned test dolt sweep (%s) skipped: %v\n", when, err)
		return
	}
	if n > 0 {
		fmt.Fprintf(os.Stderr, "testutil: stopped %d orphaned test dolt sql-server(s) (%s run)\n", n, when)
	}
}

type testDoltProc struct {
	pid    int
	ppid   int
	age    time.Duration
	config string
}

// ReapOrphanedTestDoltServers stops (SIGTERM) dolt sql-server processes that
// are provably leftovers of Go tests: re-parented to init, started with a
// --config inside a Test* directory under the OS temp dir, and whose config
// file is gone or which are older than orphanedTestDoltMaxAge. A server whose
// test is still running (config present, young) is never touched, nor is any
// server whose config lies outside the temp dir (the production server).
func ReapOrphanedTestDoltServers() (int, error) {
	out, err := exec.Command("ps", "-axo", "pid=,ppid=,etime=,command=").Output()
	if err != nil {
		return 0, err
	}
	tempRoots := tempDirRoots()
	stopped := 0
	for _, p := range parseTestDoltProcs(string(out)) {
		if !isOrphanedTestDolt(p, tempRoots, fileExists) {
			continue
		}
		if err := syscall.Kill(p.pid, syscall.SIGTERM); err == nil {
			stopped++
		}
	}
	return stopped, nil
}

func tempDirRoots() []string {
	roots := []string{filepath.Clean(os.TempDir())}
	if r, err := filepath.EvalSymlinks(os.TempDir()); err == nil {
		roots = append(roots, filepath.Clean(r))
	}
	return roots
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func isOrphanedTestDolt(p testDoltProc, tempRoots []string, exists func(string) bool) bool {
	if p.ppid != 1 || p.config == "" {
		return false
	}
	cfg := filepath.Clean(p.config)
	inTestDir := false
	for _, root := range tempRoots {
		rel, err := filepath.Rel(root, cfg)
		if err != nil || strings.HasPrefix(rel, "..") {
			continue
		}
		first := strings.SplitN(rel, string(filepath.Separator), 2)[0]
		if strings.HasPrefix(first, "Test") {
			inTestDir = true
			break
		}
	}
	if !inTestDir {
		return false
	}
	return !exists(cfg) || p.age > orphanedTestDoltMaxAge
}

// parseTestDoltProcs reads `ps -axo pid=,ppid=,etime=,command=` output and
// returns the dolt sql-server processes with their --config path.
func parseTestDoltProcs(out string) []testDoltProc {
	var procs []testDoltProc
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) < 5 {
			continue
		}
		args := f[3:]
		if filepath.Base(args[0]) != "dolt" || args[1] != "sql-server" {
			continue
		}
		pid, err1 := strconv.Atoi(f[0])
		ppid, err2 := strconv.Atoi(f[1])
		age, ok := parseEtime(f[2])
		if err1 != nil || err2 != nil || !ok {
			continue
		}
		p := testDoltProc{pid: pid, ppid: ppid, age: age}
		for i, a := range args {
			if a == "--config" && i+1 < len(args) {
				p.config = args[i+1]
			} else if v, ok := strings.CutPrefix(a, "--config="); ok {
				p.config = v
			}
		}
		procs = append(procs, p)
	}
	return procs
}

// parseEtime parses ps etime: [[dd-]hh:]mm:ss.
func parseEtime(s string) (time.Duration, bool) {
	days := 0
	if d, rest, ok := strings.Cut(s, "-"); ok {
		n, err := strconv.Atoi(d)
		if err != nil {
			return 0, false
		}
		days, s = n, rest
	}
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, false
	}
	nums := make([]int, len(parts))
	for i, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil {
			return 0, false
		}
		nums[i] = n
	}
	h, m, sec := 0, nums[len(nums)-2], nums[len(nums)-1]
	if len(nums) == 3 {
		h = nums[0]
	}
	return time.Duration(days)*24*time.Hour + time.Duration(h)*time.Hour +
		time.Duration(m)*time.Minute + time.Duration(sec)*time.Second, true
}
