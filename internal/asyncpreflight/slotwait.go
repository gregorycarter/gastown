package asyncpreflight

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Test-slot waits (hq-0lt7eh). The lease sentinel says nothing about the shared
// Kasb test slots, which a preflight queues for AFTER its heavy-work lease. The
// waiter prints one line and then polls, so a long queue looks exactly like a
// hang: no log output and under a second of CPU a minute (kasb-hgzh6.2 was
// stopped that way on 2026-12-15). A queued process never counts as hung.
//
// The evidence is the process, not only the last log line, because another
// check may print after the wait line. A waiter has no child process; once it
// has the slot its tests run as children, so a hang in pytest is still caught.

// slotWaitLine is what both Kasb slot acquirers print when they start to queue.
var slotWaitLine = regexp.MustCompile(`waiting for one of \d+ (test )?slots`)

// slotQueueScripts only ever sit childless while they queue for a slot or lease.
var slotQueueScripts = map[string]bool{"run_with_test_environment.py": true, "kasb-test-slot": true}

// preflightScript can queue in its own process too, but is also childless
// between checks, so it needs the wait line in this attempt's log as well.
const preflightScript = "preflight.py"

// WaitingForTestSlot reports whether a process below rootPid is queued for a
// shared test slot. logFrom is where this attempt's output starts in logPath.
func WaitingForTestSlot(rootPid int, logPath string, logFrom int64) (bool, error) {
	out, err := exec.Command("ps", "-axwwo", "pid=,ppid=,command=").Output()
	if err != nil {
		return false, err
	}
	queued, preflightIdle := slotQueueIn(string(out), rootPid)
	if queued || !preflightIdle {
		return queued, nil
	}
	return logShowsSlotWait(logPath, logFrom)
}

// slotQueueIn finds childless processes below rootPid: queued is a slot or test
// wrapper, preflightIdle is the preflight itself.
func slotQueueIn(ps string, rootPid int) (queued, preflightIdle bool) {
	children, script := map[int][]int{}, map[int]string{}
	for _, line := range strings.Split(ps, "\n") {
		f := strings.Fields(line)
		if len(f) < 3 {
			continue
		}
		pid, e1 := strconv.Atoi(f[0])
		pp, e2 := strconv.Atoi(f[1])
		if e1 != nil || e2 != nil {
			continue
		}
		children[pp] = append(children[pp], pid)
		script[pid] = scriptName(f[2:])
	}
	seen := map[int]bool{rootPid: true}
	for queue := []int{rootPid}; len(queue) > 0; queue = queue[1:] {
		p := queue[0]
		if p != rootPid && len(children[p]) == 0 {
			queued = queued || slotQueueScripts[script[p]]
			preflightIdle = preflightIdle || script[p] == preflightScript
		}
		for _, c := range children[p] {
			if !seen[c] {
				seen[c] = true
				queue = append(queue, c)
			}
		}
	}
	return queued, preflightIdle
}

// scriptName is the script an interpreter runs ("python3 -u x/preflight.py" ->
// "preflight.py"), or the program itself. "-m" and "-c" run no script file.
func scriptName(argv []string) string {
	for _, arg := range argv[1:] {
		if arg == "-m" || arg == "-c" {
			break
		}
		if !strings.HasPrefix(arg, "-") {
			if name := filepath.Base(arg); slotQueueScripts[name] || name == preflightScript {
				return name
			}
			break
		}
	}
	return filepath.Base(argv[0])
}

func logShowsSlotWait(path string, from int64) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return false, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return false, err
	}
	return slotWaitLine.Match(bytes.ToValidUTF8(data, nil)), nil
}
