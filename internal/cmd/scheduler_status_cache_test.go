package cmd

import (
	"os"
	"testing"
	"time"
)

// kasb-y3hty: the shared status snapshot must round-trip, expire after the TTL,
// and be removable on invalidation, so readers share one computation while a
// dispatch/clear forces a recompute.
func TestSchedulerStatusCacheRoundTripTTLAndInvalidate(t *testing.T) {
	town := t.TempDir()

	snap := &schedulerStatusSnapshot{
		GeneratedAt: time.Now(),
		Paused:      true,
		PausedBy:    "mayor",
		Scheduled:   []scheduledBeadInfo{{ID: "kasb-1", Blocked: true}, {ID: "kasb-2"}},
	}
	writeSchedulerStatusCache(town, snap)

	got := readSchedulerStatusCache(town)
	if got == nil {
		t.Fatal("a fresh cache must read back")
	}
	if !got.Paused || got.PausedBy != "mayor" || len(got.Scheduled) != 2 || got.Scheduled[0].ID != "kasb-1" || !got.Scheduled[0].Blocked {
		t.Fatalf("round-trip lost data: %+v", got)
	}

	// Expired snapshot is a miss (the reader recomputes).
	writeSchedulerStatusCache(town, &schedulerStatusSnapshot{
		GeneratedAt: time.Now().Add(-schedulerStatusCacheTTL - time.Second),
		Scheduled:   []scheduledBeadInfo{{ID: "stale"}},
	})
	if readSchedulerStatusCache(town) != nil {
		t.Fatal("an expired cache must be a miss")
	}

	// A zero timestamp (corrupt/partial) is a miss, never served.
	writeSchedulerStatusCache(town, &schedulerStatusSnapshot{})
	if readSchedulerStatusCache(town) != nil {
		t.Fatal("a zero-timestamp cache must be a miss")
	}

	// A corrupt / half-written file (e.g. a writer killed mid-write, though the
	// atomic temp+rename write prevents that) is a MISS, never an error.
	if err := os.WriteFile(schedulerStatusCacheFile(town), []byte(`{"generated_at":"2026`), 0o644); err != nil {
		t.Fatal(err)
	}
	if readSchedulerStatusCache(town) != nil {
		t.Fatal("a corrupt cache file must be a miss, not an error")
	}
	if err := os.WriteFile(schedulerStatusCacheFile(town), []byte("not json at all"), 0o644); err != nil {
		t.Fatal(err)
	}
	if readSchedulerStatusCache(town) != nil {
		t.Fatal("non-JSON cache content must be a miss")
	}

	// Invalidation removes it so the next reader recomputes.
	writeSchedulerStatusCache(town, snap)
	if readSchedulerStatusCache(town) == nil {
		t.Fatal("cache should be present before invalidation")
	}
	invalidateSchedulerStatusCache(town)
	if readSchedulerStatusCache(town) != nil {
		t.Fatal("invalidated cache must be gone")
	}
	// Invalidating a missing cache is a no-op, never an error.
	invalidateSchedulerStatusCache(town)
}
