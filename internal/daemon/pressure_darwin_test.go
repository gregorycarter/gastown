//go:build darwin

package daemon

import "testing"

// hq-xkareq: the daemon ran with PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin,
// where a bare "sysctl" does not resolve. The absolute path must still read it.
func TestLoadAverage5SysctlWithoutUsrSbinOnPath(t *testing.T) {
	t.Setenv("PATH", "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin")
	if _, ok := loadAverage5Sysctl(); !ok {
		t.Fatal("load average unreadable without /usr/sbin on PATH")
	}
}

func TestLoadAverage5SysctlReportsUnavailable(t *testing.T) {
	saved := sysctlPaths
	t.Cleanup(func() { sysctlPaths = saved })
	sysctlPaths = []string{"/nonexistent/sysctl"}
	if v, ok := loadAverage5Sysctl(); ok || v != 0 {
		t.Fatalf("missing sysctl must report unavailable, got %v %v", v, ok)
	}
}
