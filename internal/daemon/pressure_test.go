package daemon

import (
	"testing"
)

func TestIsAgentSession(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{"hq-mayor", true},
		{"rig-witness", true},
		{"rig-refinery", true},
		{"rig-polecat-abc", true},
		{"hq-deacon", true},
		{"hq-boot", true},
		{"rig-dog-fido", true},
		{"my-personal-session", false},
		{"", false},
	}
	for _, tt := range tests {
		if got := isAgentSession(tt.name); got != tt.want {
			t.Errorf("isAgentSession(%q) = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestLoadAverage5_DoesNotPanic(t *testing.T) {
	load, _ := loadAverage5()
	if load < 0 {
		t.Errorf("load average should be >= 0, got %f", load)
	}
}

func TestAvailableMemoryGB_DoesNotPanic(t *testing.T) {
	mem := availableMemoryGB()
	if mem < 0 {
		t.Errorf("available memory should be >= 0, got %f", mem)
	}
}

func TestCPUPressureDeferredHysteresis(t *testing.T) {
	const threshold = 2.0
	const exitRatio = 0.8 // clears below 1.6

	tests := []struct {
		name        string
		wasDeferred bool
		loadPerCore float64
		want        bool
	}{
		{"calm host stays open", false, 1.0, false},
		{"at threshold does not engage", false, 2.0, false},
		{"above threshold engages", false, 2.1, true},
		{"engaged stays engaged in the band", true, 1.8, true},
		{"engaged stays engaged at exit boundary", true, 1.6, true},
		{"engaged clears below exit", true, 1.59, false},
		{"engaged clears on a calm host", true, 0.4, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := cpuPressureDeferred(tc.wasDeferred, tc.loadPerCore, threshold, exitRatio); got != tc.want {
				t.Errorf("cpuPressureDeferred(%v, %.2f) = %v, want %v",
					tc.wasDeferred, tc.loadPerCore, got, tc.want)
			}
		})
	}
}

func TestCPUPressureDeferredDisabledThreshold(t *testing.T) {
	if cpuPressureDeferred(true, 99, 0, 0.8) {
		t.Error("threshold 0 must disable the CPU tier entirely")
	}
}

func TestCPUPressureDeferredInvalidExitRatio(t *testing.T) {
	// A nonsensical ratio must not make the deferral unclearable or instant:
	// it degrades to "clear at the threshold itself".
	if got := cpuPressureDeferred(true, 1.5, 2.0, 0); got {
		t.Error("exitRatio 0 should degrade to the threshold, clearing at 1.5 < 2.0")
	}
	if got := cpuPressureDeferred(true, 2.5, 2.0, 5); !got {
		t.Error("exitRatio > 1 should degrade to the threshold, staying engaged at 2.5")
	}
}

func TestCPUExemptKinds(t *testing.T) {
	if !cpuExemptKinds["refinery"] || !cpuExemptKinds["witness"] {
		t.Error("refinery and witness must be exempt from the CPU tier")
	}
	if cpuExemptKinds["polecat"] || cpuExemptKinds["dog"] {
		t.Error("polecats and dogs must remain CPU-gated")
	}
}

func TestEvaluatePressureCPUOnlyVsMemoryAndSessionCap(t *testing.T) {
	// CPU high, memory and sessions healthy -> CPUOnly=true (marketing/docs admitted)
	res, deferred := evaluatePressure(false, 3.0, 0.8, 40.0, 10, 8.0, 32.0, 18, 10)
	if res.OK || !res.CPUOnly || !deferred {
		t.Fatalf("CPU-only case: got OK=%v CPUOnly=%v deferred=%v, want false/true/true", res.OK, res.CPUOnly, deferred)
	}

	// CPU high AND memory low -> CPUOnly=false (all new work deferred)
	res, deferred = evaluatePressure(false, 3.0, 0.8, 40.0, 10, 8.0, 4.0, 18, 10)
	if res.OK || res.CPUOnly || !deferred {
		t.Fatalf("CPU+mem case: got OK=%v CPUOnly=%v deferred=%v, want false/false/true", res.OK, res.CPUOnly, deferred)
	}

	// CPU high AND session cap hit -> CPUOnly=false (all new work deferred)
	res, deferred = evaluatePressure(false, 3.0, 0.8, 40.0, 10, 8.0, 32.0, 18, 18)
	if res.OK || res.CPUOnly || !deferred {
		t.Fatalf("CPU+sessions case: got OK=%v CPUOnly=%v deferred=%v, want false/false/true", res.OK, res.CPUOnly, deferred)
	}

	// All healthy -> OK=true, CPUOnly=false
	res, deferred = evaluatePressure(true, 3.0, 0.8, 10.0, 10, 8.0, 32.0, 18, 10)
	if !res.OK || res.CPUOnly || deferred {
		t.Fatalf("healthy case: got OK=%v CPUOnly=%v deferred=%v, want true/false/false", res.OK, res.CPUOnly, deferred)
	}
}

// hq-xkareq: an unreadable load average must defer heavy dispatch, never read
// as "no load".
func TestFailClosedOnUnreadableLoad(t *testing.T) {
	ok := PressureResult{OK: true}
	got, deferred := failClosedOnUnreadableLoad(ok, false, false)
	if got.OK || !got.CPUOnly || !deferred || got.Reason == "" {
		t.Fatalf("unreadable load must defer as CPU-only pressure: %+v deferred=%v", got, deferred)
	}
	mem := PressureResult{OK: false, Reason: "memory pressure: 1.0GB available, minimum 8.0GB"}
	if got, _ := failClosedOnUnreadableLoad(mem, false, false); got.Reason != mem.Reason || got.CPUOnly {
		t.Fatalf("memory reason must be kept: %+v", got)
	}
	if got, deferred := failClosedOnUnreadableLoad(ok, false, true); !got.OK || deferred {
		t.Fatalf("readable load must pass through unchanged: %+v %v", got, deferred)
	}
}
