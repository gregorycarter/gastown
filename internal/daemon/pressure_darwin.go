package daemon

import (
	"os/exec"
	"strconv"
	"strings"

	"github.com/steveyegge/gastown/internal/util"
)

// sysctlPaths are tried in order. The absolute path comes first: a daemon
// started from a shell whose PATH lacks /usr/sbin (as on 11 Dec, hq-xkareq)
// cannot resolve a bare "sysctl", and that silently disabled the CPU gate.
var sysctlPaths = []string{"/usr/sbin/sysctl", "sysctl"}

// loadAverage5Sysctl returns the 5-minute load average via sysctl on macOS.
// ok is false when no sysctl could be run or its output was unreadable.
func loadAverage5Sysctl() (float64, bool) {
	for _, path := range sysctlPaths {
		cmd := exec.Command(path, "-n", "vm.loadavg")
		util.SetDetachedProcessGroup(cmd)
		out, err := cmd.Output()
		if err != nil {
			continue
		}
		// Output format: "{ 1.23 4.56 7.89 }" — field 1 is the 5-minute average.
		s := strings.Trim(strings.TrimSpace(string(out)), "{ }")
		fields := strings.Fields(s)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		return v, true
	}
	return 0, false
}

// availableMemoryGB returns approximate available memory in GB on macOS.
// Uses vm_stat to get free + inactive pages. Returns 0 if unavailable.
func availableMemoryGB() float64 {
	cmd := exec.Command("vm_stat")
	util.SetDetachedProcessGroup(cmd)
	out, err := cmd.Output()
	if err != nil {
		return 0
	}

	var freePages, inactivePages uint64
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "Pages free:") {
			freePages = parseVMStatValue(line)
		} else if strings.HasPrefix(line, "Pages inactive:") {
			inactivePages = parseVMStatValue(line)
		}
	}

	// macOS page size is 16384 on Apple Silicon, 4096 on Intel
	pageSize := uint64(16384) // conservative default for M-series
	pageSizeCmd := exec.Command("sysctl", "-n", "hw.pagesize")
	util.SetDetachedProcessGroup(pageSizeCmd)
	out2, err := pageSizeCmd.Output()
	if err == nil {
		if ps, err := strconv.ParseUint(strings.TrimSpace(string(out2)), 10, 64); err == nil {
			pageSize = ps
		}
	}

	availBytes := (freePages + inactivePages) * pageSize
	return float64(availBytes) / (1024 * 1024 * 1024)
}

func parseVMStatValue(line string) uint64 {
	parts := strings.SplitN(line, ":", 2)
	if len(parts) < 2 {
		return 0
	}
	s := strings.TrimSpace(parts[1])
	s = strings.TrimSuffix(s, ".")
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0
	}
	return v
}
