package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
)

// hq-7vsvce: the pressure floor (pressure_min_working_polecats) promises that a
// minimum number of polecats keep WORKING under host pressure. It used to count
// live polecat tmux sessions, which include polecats that are done but whose
// session is still alive (reusable idle, idle with an open MR). With enough idle
// sessions alive the floor never fired, and dispatch stayed deferred while
// capacity slots sat free (9 Dec 2026: 4 working, 2 free, 8 live sessions).
// The floor now uses the scheduler's own "working" figure, the same number
// `gt scheduler status` prints, and falls back to the live-session count only
// when that figure cannot be read.

// schedulerWorkingTimeout bounds the `gt scheduler status --json` call. The
// capacity pass has its own per-pass deadline (hq-rosbhc), so this is a backstop.
const schedulerWorkingTimeout = 60 * time.Second

// schedulerStatusJSONFn runs `gt scheduler status --json` in the town root and
// returns its stdout. A package variable so tests can inject canned output.
var schedulerStatusJSONFn = func(townRoot string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), schedulerWorkingTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gt", "scheduler", "status", "--json")
	setSysProcAttr(cmd)
	cmd.Dir = townRoot
	cmd.Env = append(beads.BuildMutationRoutingBDEnv(os.Environ(), filepath.Join(townRoot, ".beads")), "GT_DAEMON=1")
	out, err := cmd.Output()
	if ctx.Err() == context.DeadlineExceeded {
		return nil, errors.New("gt scheduler status --json timed out")
	}
	return out, err
}

// parseSchedulerWorking extracts capacity.working from `gt scheduler status
// --json` output. A missing capacity block or working field is an error, never
// a silent zero: zero would wrongly open the floor.
func parseSchedulerWorking(out []byte) (int, error) {
	var doc struct {
		Capacity *struct {
			Working *int `json:"working"`
		} `json:"capacity"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		return 0, err
	}
	if doc.Capacity == nil || doc.Capacity.Working == nil {
		return 0, errors.New("scheduler status JSON has no capacity.working")
	}
	if *doc.Capacity.Working < 0 {
		return 0, errors.New("scheduler status JSON has a negative capacity.working")
	}
	return *doc.Capacity.Working, nil
}

// pressureFloorAllowsDispatch reports whether the minimum-working guarantee
// lets dispatch proceed under pressure. An uncounted figure never opens it.
func pressureFloorAllowsDispatch(minWorking, working int, counted bool) bool {
	return minWorking > 0 && counted && working < minWorking
}

// polecatFloorCount returns the number of WORKING polecats for the pressure
// floor, whether it could be established, and a label naming which count was
// used (for the log). It prefers the scheduler's working figure and falls back
// to live polecat sessions, the previous behaviour, when that cannot be read.
func (d *Daemon) polecatFloorCount() (int, bool, string) {
	out, err := schedulerStatusJSONFn(d.config.TownRoot)
	if err == nil {
		working, perr := parseSchedulerWorking(out)
		if perr == nil {
			return working, true, "working polecat(s)"
		}
		err = perr
	}
	d.logger.Printf("pressure floor: scheduler working count unavailable (%v); using live polecat sessions", err)
	live, counted := liveSessionCountFn(d)
	return live, counted, "live polecat session(s) [fallback]"
}

// liveSessionCountFn is the fallback count; a package variable so tests need no tmux.
var liveSessionCountFn = func(d *Daemon) (int, bool) { return d.countLivePolecatSessions() }
