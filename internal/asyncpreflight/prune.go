package asyncpreflight

import (
	"os"
	"path/filepath"
	"strings"
	"time"
)

// MRSidecarPath records which MR a marker belongs to (written by gt done once
// the MR exists; the runner owns the marker file itself).
func MRSidecarPath(markerPath string) string { return sibling(markerPath, ".mr") }

// RecordMR writes the MR id next to the marker.
func RecordMR(markerPath, mrID string) error {
	return writeFileAtomic(MRSidecarPath(markerPath), []byte(mrID+"\n"))
}

// RecordedMR returns the MR id recorded for a marker, or "".
func RecordedMR(markerPath string) string {
	raw, err := os.ReadFile(MRSidecarPath(markerPath))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

// MRState is what Prune needs to know about a marker's MR.
type MRState struct {
	Known  bool   // the MR could be read
	Closed bool   // the MR is closed
	Head   string // the MR's commit_sha

	// Missing is a DEFINITIVE not-found: the database answered and has no such
	// bead (a closed MR wisp that was then purged). It is never set for a
	// connection error, a timeout or any other lookup failure (hq-plvxni).
	Missing bool
}

// MissingMRMinAge is how long a run must have been going before a missing MR
// counts as closed: gt done writes the marker before the MR bead exists, so a
// fresh marker can legitimately name an MR the database cannot show yet
// (hq-plvxni).
const MissingMRMinAge = time.Hour

// PruneReasonMRMissing names a stop whose MR was definitively not found.
const PruneReasonMRMissing = "mr-missing"

// PruneResult lists what Prune did.
type PruneResult struct {
	Removed []string // marker paths removed
	Stopped []string // marker paths whose runner was signalled

	// StopReasons gives a reason for a stop that needs one (PruneReasonMRMissing).
	StopReasons map[string]string
	// MissingMRsIgnored is set when every marker with an MR id came back
	// not-found (at least two of them): Prune treats that as a lookup or
	// routing failure and stops nothing on it (hq-plvxni).
	MissingMRsIgnored int
}

// Prune removes markers (with their log, receipt copy and MR sidecar) that
// are older than StaleAfter and not live, or whose MR is closed; a still-live
// runner whose MR is closed or whose MR head moved past it is stopped first
// (superseded). mrState is consulted only for markers with a recorded MR.
//
// hq-plvxni: an MR that is definitively missing (closed and then purged) counts
// as closed for stopping a live runner, but only when the run started more than
// MissingMRMinAge ago, the marker's source bead reads from the same database
// (PruneWithSourceCheck), and never when every marker with an MR id in this
// pass came back missing (at least two): that looks like a lookup or routing
// failure, not a set of purged MRs. A missing MR never removes a marker by
// itself (removal waits for StaleAfter), so a wrong not-found cannot delete
// the proof a still-open MR's gate would read.
func Prune(rigPath string, now time.Time, mrState func(mrID string) MRState) PruneResult {
	return PruneWithSourceCheck(rigPath, now, mrState, nil)
}

// PruneWithSourceCheck is Prune with a positive control for a missing MR
// (hq-plvxni review): a not-found counts as closed only if sourceReadable
// reads the marker's SOURCE bead from the same database right after it. A
// "not found" can be a routing failure ("database not found" maps to
// beads.ErrNotFound too); the source lookup proves the database answered.
// A nil sourceReadable, or a failed source lookup, keeps the run.
func PruneWithSourceCheck(rigPath string, now time.Time, mrState func(mrID string) MRState, sourceReadable func(sourceID string) bool) PruneResult {
	var res PruneResult
	files, _ := filepath.Glob(filepath.Join(Dir(rigPath), "*.json"))
	type entry struct {
		path string
		m    *Marker
		st   MRState
	}
	var entries []entry
	withMR, missing := 0, 0
	for _, p := range files {
		if strings.HasSuffix(p, ".receipt.json") {
			continue
		}
		m, err := Load(p)
		if err != nil {
			if info, statErr := os.Stat(p); statErr == nil && now.Sub(info.ModTime()) > StaleAfter {
				removeRun(p)
				res.Removed = append(res.Removed, p)
			}
			continue
		}
		var st MRState
		if mr := RecordedMR(p); mr != "" && mrState != nil {
			st = mrState(mr)
			withMR++
			if st.Missing && !st.Known {
				missing++
			}
		}
		entries = append(entries, entry{p, m, st})
	}
	routingSuspect := missing >= 2 && missing == withMR
	if routingSuspect {
		res.MissingMRsIgnored = missing
	}
	for _, e := range entries {
		p, m, st := e.path, e.m, e.st
		live := Live(m, now)
		superseded := st.Known && (st.Closed || (st.Head != "" && st.Head != m.Head))
		mrMissing := !st.Known && st.Missing && !routingSuspect && runStartedBefore(m, now, MissingMRMinAge)
		if mrMissing && (!live || sourceReadable == nil || m.Source == "" || !sourceReadable(m.Source)) {
			// Only a live run is ever stopped, so only it pays for the control
			// read; without a readable source the not-found is unproven.
			mrMissing = false
		}
		reason := ""
		if !superseded && mrMissing {
			reason = PruneReasonMRMissing + ": MR " + RecordedMR(p) + " not found (closed and purged)"
		}
		if live && (superseded || mrMissing) && StopWithReason(p, m, reason) {
			res.Stopped = append(res.Stopped, p)
			if !superseded && mrMissing {
				if res.StopReasons == nil {
					res.StopReasons = map[string]string{}
				}
				res.StopReasons[p] = PruneReasonMRMissing
			}
			continue // the runner records its stop; prune on a later pass
		}
		created, ok := age(m.CreatedAt, now)
		stale := ok && created > StaleAfter
		if !live && ((st.Known && st.Closed) || stale) {
			removeRun(p)
			res.Removed = append(res.Removed, p)
		}
	}
	prev, _ := filepath.Glob(filepath.Join(Dir(rigPath), "*.prev"))
	for _, p := range prev {
		if info, err := os.Stat(p); err == nil && now.Sub(info.ModTime()) > StaleAfter {
			_ = os.Remove(p)
		}
	}
	return res
}

// runStartedBefore reports whether the marker's run started more than d ago
// (StartedAt, else CreatedAt). An unreadable stamp is false: no stop on a guess.
func runStartedBefore(m *Marker, now time.Time, d time.Duration) bool {
	a, ok := age(firstNonEmpty(m.StartedAt, m.CreatedAt), now)
	return ok && a > d
}

func removeRun(markerPath string) {
	for _, p := range []string{markerPath, LogPath(markerPath), ReceiptCopyPath(markerPath), MRSidecarPath(markerPath), StopRequestPath(markerPath), HungNotedPath(markerPath)} {
		_ = os.Remove(p)
	}
}
