package daemon

import (
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/steveyegge/gastown/internal/constants"
	"github.com/steveyegge/gastown/internal/tmux"
)

// PressureResult holds the outcome of a pressure check.
type PressureResult struct {
	// OK is true if spawning should proceed.
	OK bool

	// Reason describes why spawning was blocked (empty if OK).
	Reason string

	// CPUOnly is true when OK is false solely because of CPU pressure (memory
	// and session-count tiers are healthy). Lightweight beads configured via
	// pressure_cpu_admit_labels may still dispatch when CPUOnly is true.
	CPUOnly bool

	// LoadAvg5 is the 5-minute load average at check time. Load-5 is used in
	// preference to load-1 because a CI train's 20-minute burst otherwise
	// toggles the gate several times per train.
	LoadAvg5 float64

	// MemAvailableGB is approximate available memory in GB.
	MemAvailableGB float64

	// ActiveSessions is the count of active Claude agent sessions.
	ActiveSessions int
}

// cpuExemptKinds are the spawn kinds never deferred on CPU pressure. The
// Refinery and Witness are the merge path: deferring their respawn while a CI
// train saturates the host stalls exactly the work that would end the load.
// They remain subject to the memory and session-count tiers.
var cpuExemptKinds = map[string]bool{
	constants.RoleRefinery: true,
	constants.RoleWitness:  true,
}

// cpuPressureDeferred applies enter/exit hysteresis to the CPU tier.
//
// Without it a host oscillating around the threshold flips between deferring
// and dispatching on every 3-minute tick. Deferral engages above threshold and
// clears only once load/core falls below threshold*exitRatio.
func cpuPressureDeferred(wasDeferred bool, loadPerCore, threshold, exitRatio float64) bool {
	if threshold <= 0 {
		return false
	}
	if wasDeferred {
		if exitRatio <= 0 || exitRatio > 1 {
			exitRatio = 1
		}
		return loadPerCore >= threshold*exitRatio
	}
	return loadPerCore > threshold
}

// checkPressure evaluates system load and session concurrency to decide
// whether spawning a new agent session is safe. It checks:
//
//  1. CPU pressure: 5-minute load average vs threshold (per-core), with
//     enter/exit hysteresis. Skipped for the Refinery and Witness.
//  2. Memory pressure: available memory vs minimum threshold.
//  3. Session concurrency: active tmux sessions vs maximum cap.
//
// Infrastructure agents (deacon, witness, mayor) should NOT be gated by
// pressure—they are the monitoring/recovery layer. Only gate:
//   - Polecats (dispatchQueuedWork, crash restarts)
//   - Refineries (memory/session tiers only)
//   - Dogs
//
// Called only from the heartbeat goroutine, so the hysteresis flag needs no
// synchronisation.
// evaluatePressure applies the three pressure tiers (CPU, memory, session cap)
// so that CPU-only pressure sets result.CPUOnly = true, whereas memory or
// session-cap deferral always clears result.CPUOnly (blocking even lightweight
// new spawns). Returns the PressureResult and the updated CPU hysteresis state.
func evaluatePressure(
	wasCPUDeferred bool,
	cpuThreshold, exitRatio, load5 float64,
	numCPU int,
	memThreshold, memAvailableGB float64,
	maxSessions, activeSessions int,
) (PressureResult, bool) {
	result := PressureResult{
		OK:             true,
		LoadAvg5:       load5,
		MemAvailableGB: memAvailableGB,
		ActiveSessions: activeSessions,
	}

	nextCPUDeferred := wasCPUDeferred
	var cpuReason string
	if cpuThreshold > 0 && numCPU > 0 {
		loadPerCore := load5 / float64(numCPU)
		nextCPUDeferred = cpuPressureDeferred(wasCPUDeferred, loadPerCore, cpuThreshold, exitRatio)
		if nextCPUDeferred {
			result.OK = false
			cpuReason = fmt.Sprintf("cpu pressure: load5/core %.2f vs threshold %.2f (exit %.2f, load5=%.1f, cores=%d)",
				loadPerCore, cpuThreshold, cpuThreshold*exitRatio, load5, numCPU)
		}
	}

	if memThreshold > 0 && memAvailableGB > 0 && memAvailableGB < memThreshold {
		result.OK = false
		result.CPUOnly = false
		result.Reason = fmt.Sprintf("memory pressure: %.1fGB available, minimum %.1fGB", memAvailableGB, memThreshold)
		return result, nextCPUDeferred
	}

	if maxSessions > 0 && activeSessions >= maxSessions {
		result.OK = false
		result.CPUOnly = false
		result.Reason = fmt.Sprintf("session cap: %d active sessions, max %d", activeSessions, maxSessions)
		return result, nextCPUDeferred
	}

	if cpuReason != "" {
		result.OK = false
		result.CPUOnly = true
		result.Reason = cpuReason
		return result, nextCPUDeferred
	}

	return result, nextCPUDeferred
}

func (d *Daemon) checkPressure(kind string) PressureResult {
	cfg := d.loadOperationalConfig().GetDaemonConfig()

	cpuThreshold := cfg.PressureCPUThresholdV()
	memThreshold := cfg.PressureMemThresholdGBV()
	maxSessions := cfg.PressureMaxSessionsV()

	if cpuExemptKinds[kind] {
		cpuThreshold = 0
	}

	// All checks disabled (default) — skip entirely, no subprocess calls.
	if cpuThreshold <= 0 && memThreshold <= 0 && maxSessions <= 0 {
		return PressureResult{OK: true}
	}

	var load5 float64
	loadOK := true
	if cpuThreshold > 0 {
		load5, loadOK = loadAverage5()
	}
	var memGB float64
	if memThreshold > 0 {
		memGB = availableMemoryGB()
	}
	var activeSessions int
	if maxSessions > 0 {
		activeSessions = d.countAgentSessions()
	}

	result, nextCPUDeferred := evaluatePressure(
		d.pressureCPUDeferred,
		cpuThreshold,
		cfg.PressureCPUExitRatioV(),
		load5,
		runtime.NumCPU(),
		memThreshold,
		memGB,
		maxSessions,
		activeSessions,
	)
	if cpuThreshold > 0 {
		result, nextCPUDeferred = failClosedOnUnreadableLoad(result, nextCPUDeferred, loadOK)
		if loadOK == d.pressureLoadUnavailable {
			if loadOK {
				d.logger.Printf("CPU pressure: load average readable again (load5=%.1f)", load5)
			} else {
				d.logger.Printf("WARNING: CPU pressure: load average unreadable; deferring heavy dispatch until it can be read (the pressure floor still applies)")
			}
			d.pressureLoadUnavailable = !loadOK
		}
		d.pressureCPUDeferred = nextCPUDeferred
	}
	return result
}

// failClosedOnUnreadableLoad treats an unreadable load average as CPU
// pressure. Reading it as 0 silently turned the gate off for a day on a host
// at 10-15 load per core (hq-xkareq). A memory or session-cap reason already
// set is kept; the minimum-working floor still lets work start.
func failClosedOnUnreadableLoad(result PressureResult, deferred, loadOK bool) (PressureResult, bool) {
	if loadOK {
		return result, deferred
	}
	if result.OK || result.CPUOnly {
		result.OK = false
		result.CPUOnly = true
		result.Reason = "cpu pressure: load average unavailable (fail-closed)"
	}
	return result, true
}

// countAgentSessions counts active tmux sessions that belong to Gas Town agents.
// Uses the town's tmux socket so it only counts sessions for this town.
func (d *Daemon) countAgentSessions() int {
	t := tmux.NewTmux()
	sessions, err := t.ListSessions()
	if err != nil {
		return 0
	}

	count := 0
	for _, name := range sessions {
		if isAgentSession(name) {
			count++
		}
	}
	return count
}

// isAgentSession returns true if the tmux session name looks like a Gas Town agent.
// Agent sessions use prefixed names (e.g., "hq-mayor", "rig-witness", "rig-polecat-foo").
func isAgentSession(name string) bool {
	// Agent sessions contain role markers
	for _, marker := range []string{
		constants.RoleMayor,
		constants.RoleWitness,
		constants.RoleRefinery,
		constants.RolePolecat,
		constants.RoleDeacon,
		constants.RoleCrew,
		"boot",
		"dog",
	} {
		if strings.Contains(name, marker) {
			return true
		}
	}
	return false
}

// loadAverage5 returns the 5-minute load average. ok is false when it cannot
// be read; the caller must not read that as "no load" (hq-xkareq).
//
// Load-5 rather than load-1: host load here is dominated by CI trains that run
// for ~20 minutes, and the 1-minute average swings far enough inside one train
// to flip the gate repeatedly. Load-5 is a free, well-understood smoother.
func loadAverage5() (float64, bool) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		// macOS: use sysctl
		return loadAverage5Sysctl()
	}
	// /proc/loadavg: "<load1> <load5> <load15> ..."
	var load1, load5 float64
	n, _ := fmt.Sscanf(string(data), "%f %f", &load1, &load5)
	switch {
	case n >= 2:
		return load5, true
	case n == 1:
		return load1, true
	}
	return 0, false
}
