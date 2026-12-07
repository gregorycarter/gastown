package polecat

import (
	"sort"
	"time"

	"github.com/steveyegge/gastown/internal/config"
)

// DefaultMaxIdleClean is polecat.max_idle_clean when unset (hq-0fjoiu): off
// until the idle-session stop is proven on live; the daemon runs
// `gt polecat retire --all`, so a non-negative default would switch it on at
// install. Set e.g. 3 in town settings to enable.
const DefaultMaxIdleClean = -1

// MaxIdleCleanForTown returns polecat.max_idle_clean from town settings: the
// default (off) when unset or unreadable, -1 when disabled (negative).
func MaxIdleCleanForTown(townRoot string) int {
	settings, err := config.LoadOrCreateTownSettings(config.TownSettingsPath(townRoot))
	if err != nil || settings == nil || settings.Polecat == nil || settings.Polecat.MaxIdleClean == nil {
		return DefaultMaxIdleClean
	}
	if n := *settings.Polecat.MaxIdleClean; n >= 0 {
		return n
	}
	return -1
}

// IdleCleanCandidate is an idle, clean worker whose only retirement blocker
// is its live session.
type IdleCleanCandidate struct {
	Worker       string
	LastActivity time.Time
}

// IdleCleanExcess returns the candidates beyond keep, least recently active
// first (ties by name, for a stable order). keep < 0 disables the cap.
func IdleCleanExcess(candidates []IdleCleanCandidate, keep int) []IdleCleanCandidate {
	if keep < 0 || len(candidates) <= keep {
		return nil
	}
	sorted := append([]IdleCleanCandidate(nil), candidates...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if !sorted[i].LastActivity.Equal(sorted[j].LastActivity) {
			return sorted[i].LastActivity.Before(sorted[j].LastActivity)
		}
		return sorted[i].Worker < sorted[j].Worker
	})
	return sorted[:len(sorted)-keep]
}
