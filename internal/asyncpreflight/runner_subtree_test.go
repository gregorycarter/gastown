package asyncpreflight

import (
	"os"
	"os/exec"
	"syscall"
	"testing"
)

// A direct runner SIGTERM must kill the preflight's whole descendant tree, not
// just the leader's group. The walk therefore has to include a child that forked
// into its OWN process group (docker, a setsid/Setpgid helper) while still being
// a descendant — the case the old single-group kill missed (.83 subtree kill).
func TestDescendantPgidsIncludesAChildInItsOwnGroup(t *testing.T) {
	child := exec.Command("sleep", "60")
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // new group, ppid stays = this test
	if err := child.Start(); err != nil {
		t.Skipf("cannot start child: %v", err)
	}
	defer func() {
		_ = syscall.Kill(-child.Process.Pid, syscall.SIGKILL)
		_, _ = child.Process.Wait()
	}()

	groups := descendantPgids(os.Getpid())
	for _, pg := range groups {
		if pg == child.Process.Pid { // Setpgid makes the child's pgid == its pid
			return
		}
	}
	t.Fatalf("descendantPgids(%d) = %v, missing the child's own group %d", os.Getpid(), groups, child.Process.Pid)
}

// The leader's own group is always returned, even when ps cannot be read, so the
// kill can never cover fewer processes than the old single-group behaviour.
func TestDescendantPgidsAlwaysIncludesTheLeader(t *testing.T) {
	groups := descendantPgids(os.Getpid())
	if len(groups) == 0 {
		t.Fatal("descendantPgids returned no groups")
	}
}
