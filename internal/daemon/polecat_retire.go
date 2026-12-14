package daemon

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
)

// polecatRetireInterval spaces the retirement sweeps (hq-1mlu9y). One sweep
// inspects every sandbox with several bd reads each (~48 s and a large share
// of Dolt load at 30+ sandboxes under CPU pressure); every heartbeat was ~7
// minutes. A sweep that retired something runs again on the next heartbeat so
// a backlog drains at the old pace; an idle one waits the interval. The hourly
// polecat sweep and gt polecat retire on demand are unaffected.
var polecatRetireInterval = 20 * time.Minute

// retireNow is replaced in tests.
var retireNow = time.Now

// One bounded lifecycle sweep each due heartbeat, even when dispatch is pressure
// deferred or all execution slots are occupied. The command includes parked rigs
// and rechecks assignment/session/git facts under the normal lifecycle locks.
func (d *Daemon) retireMergedPolecats() {
	now := retireNow()
	if now.Before(d.retireNextAt) {
		return
	}
	d.retireNextAt = now.Add(polecatRetireInterval)
	ctx, cancel := context.WithTimeout(d.ctx, 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "gt", "polecat", "retire", "--all", "--limit", "2", "--json")
	setSysProcAttr(cmd)
	cmd.Dir = d.config.TownRoot
	cmd.Env = beads.BuildMutationRoutingBDEnv(os.Environ(), filepath.Join(d.config.TownRoot, ".beads"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		d.logger.Printf("Polecat retirement failed: %v (%s)", err, out)
		return
	}
	if len(out) > 0 {
		d.logger.Printf("Polecat retirement: %s", out)
	}
	if retirementsMade(out) > 0 {
		d.retireNextAt = time.Time{} // more may be eligible: sweep again next heartbeat
	}
}

// retirementsMade counts "retired" rows in `gt polecat retire --json` output.
func retirementsMade(out []byte) int {
	var rows []struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(out, &rows) != nil {
		return 0
	}
	n := 0
	for _, r := range rows {
		if r.Status == "retired" {
			n++
		}
	}
	return n
}
