package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/steveyegge/gastown/internal/scheduler/capacity"
)

// kasb-y3hty: `gt scheduler status`/`list` each pay a whole-database `bd blocked`
// scan (~50s on a busy town), and rig_snapshot, the checkpoint pre-pass and the
// board all call them on timers — so 2-3 of these run concurrently and contend.
// A short shared snapshot lets those readers reuse one computation. It is ONLY
// for the human/observer read path: the daemon's dispatch (dispatchScheduledWork)
// never reads it and always computes fresh, so no dispatch decision is ever made
// from a stale snapshot. Any dispatch or clear invalidates it.

const schedulerStatusCacheTTL = 30 * time.Second

// schedulerStatusFresh bypasses the cache (always compute). Set by --fresh or
// GT_SCHEDULER_STATUS_FRESH, for a caller that must not read a stale snapshot.
var schedulerStatusFresh bool

type schedulerStatusSnapshot struct {
	GeneratedAt       time.Time               `json:"generated_at"`
	Paused            bool                    `json:"paused"`
	PausedBy          string                  `json:"paused_by,omitempty"`
	LastDispatchAt    string                  `json:"last_dispatch_at,omitempty"`
	LastDispatchCount int                     `json:"last_dispatch_count,omitempty"`
	Capacity          polecatCapacitySnapshot `json:"capacity"`
	WIPCapped         map[string]string       `json:"wip_capped,omitempty"`
	Scheduled         []scheduledBeadInfo     `json:"scheduled"`
}

func schedulerStatusCacheFile(townRoot string) string {
	return filepath.Join(townRoot, ".runtime", "scheduler-status-cache.json")
}

// schedulerStatusSnapshotFor returns a cached snapshot if a fresh one exists,
// else computes one and caches it. The compute is the same work the status
// command always did; only the sharing is new.
func schedulerStatusSnapshotFor(townRoot string) (*schedulerStatusSnapshot, error) {
	if !schedulerStatusFresh && os.Getenv("GT_SCHEDULER_STATUS_FRESH") == "" {
		if snap := readSchedulerStatusCache(townRoot); snap != nil {
			return snap, nil
		}
	}
	snap, err := computeSchedulerStatusSnapshot(townRoot)
	if err != nil {
		return nil, err
	}
	writeSchedulerStatusCache(townRoot, snap)
	return snap, nil
}

func computeSchedulerStatusSnapshot(townRoot string) (*schedulerStatusSnapshot, error) {
	state, err := capacity.LoadState(townRoot)
	if err != nil {
		return nil, err
	}
	// NoCleanup: a read-path snapshot must not retire sandboxes as a side effect
	// (the daemon heartbeat owns that). It also keeps list's existing behaviour.
	capacitySnapshot, err := polecatCapacitySnapshotForTownNoCleanup(townRoot)
	if err != nil {
		return nil, err
	}
	var wipCapped map[string]string
	var wipPtr *capacity.WIPCap
	if schedulerCfg, cfgErr := loadSchedulerConfig(townRoot); cfgErr == nil {
		wip := schedulerWIPCap(schedulerCfg, capacitySnapshot)
		wipPtr = &wip
		wipCapped = wipCappedRigs(wip, capacitySnapshot)
	}
	scheduled, err := listScheduledBeadsWithWIP(townRoot, wipPtr)
	if err != nil {
		return nil, err
	}
	return &schedulerStatusSnapshot{
		GeneratedAt:       time.Now(),
		Paused:            state.Paused,
		PausedBy:          state.PausedBy,
		LastDispatchAt:    state.LastDispatchAt,
		LastDispatchCount: state.LastDispatchCount,
		Capacity:          capacitySnapshot,
		WIPCapped:         wipCapped,
		Scheduled:         scheduled,
	}, nil
}

func readSchedulerStatusCache(townRoot string) *schedulerStatusSnapshot {
	data, err := os.ReadFile(schedulerStatusCacheFile(townRoot))
	if err != nil {
		return nil
	}
	var snap schedulerStatusSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil
	}
	if snap.GeneratedAt.IsZero() || time.Since(snap.GeneratedAt) > schedulerStatusCacheTTL {
		return nil
	}
	return &snap
}

func writeSchedulerStatusCache(townRoot string, snap *schedulerStatusSnapshot) {
	data, err := json.Marshal(snap)
	if err != nil {
		return
	}
	path := schedulerStatusCacheFile(townRoot)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, path) // atomic: a concurrent reader sees old or new, never partial
}

// invalidateSchedulerStatusCache drops the cache after the queue changes, so the
// next reader recomputes. Called on dispatch and clear.
func invalidateSchedulerStatusCache(townRoot string) {
	_ = os.Remove(schedulerStatusCacheFile(townRoot))
}
