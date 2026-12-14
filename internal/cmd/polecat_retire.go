package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/steveyegge/gastown/internal/polecat"
	"github.com/steveyegge/gastown/internal/rig"
	"github.com/steveyegge/gastown/internal/session"
	"github.com/steveyegge/gastown/internal/tmux"
	"github.com/steveyegge/gastown/internal/townlog"
	"github.com/steveyegge/gastown/internal/workspace"
)

func init() {
	var dry, all, jsonOutput bool
	var limit int
	command := &cobra.Command{Use: "retire [rig]", Short: "Retire dormant merged sandboxes and empty completed directories", Args: cobra.MaximumNArgs(1),
		Long: "Release completed polecat directories after checking source closure, target merge proof, sessions, assignments, MRs, dirty files and stashes. Preserve agent identity, branches and test receipts. Never runs wisp GC. Includes parked rigs without starting agents or dispatching work.\n\n" +
			"Work not on the target is accepted only when HEAD is exactly the live tip of the worker's branch on origin and the source bead is terminal, released (unassigned) or re-slung to another polecat; the branch and head are recorded in the receipt.\n\n" +
			"polecat.max_idle_clean (town settings; off by default, e.g. 3 to enable): when more idle, clean done/idle workers than that keep a live session, the excess sessions longest at their idle prompt (no window output for 10 minutes) are stopped and those workers retired through the same checks.\n\n" +
			"Before a sandbox is archived, docker compose projects whose every container was started inside it are stopped (docker compose -p <project> stop: containers and volumes kept). Shared projects (the rig-named default project, kasb-dev-infra, preflight/candidate/staging-journey stacks) are never touched; docker errors are logged and never block retirement.",
		RunE: func(cmd *cobra.Command, args []string) error {
			if all == (len(args) == 1) {
				return fmt.Errorf("provide one rig or --all")
			}
			if limit < 1 || limit > 100 {
				return fmt.Errorf("limit must be 1..100")
			}
			town, err := workspace.FindFromCwdOrError()
			if err != nil {
				return err
			}
			names := args
			if all {
				rigs, err := getAllRigs()
				if err != nil {
					return err
				}
				for _, r := range rigs {
					names = append(names, r.Name)
				}
			}
			sort.Strings(names)
			results := []polecat.Retirement{}
			retired := 0
			keepIdle := polecat.MaxIdleCleanForTown(town)
			for _, rigName := range names {
				// Parking stops execution, not reclamation of proven completed work.
				// The same live worker/source/MR checks apply in every rig state.
				mgr, r, err := getPolecatManager(rigName)
				if err != nil {
					return err
				}
				entries, err := os.ReadDir(filepath.Join(r.Path, "polecats"))
				if os.IsNotExist(err) {
					continue
				}
				if err != nil {
					return err
				}
				rigStart := len(results)
				inspectedAll := true
				for _, entry := range entries {
					if retired >= limit {
						inspectedAll = false
						break
					}
					if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
						continue
					}
					row := retirePolecat(town, rigName, entry.Name(), mgr, dry)
					results = append(results, row)
					if row.Status == "retired" || row.Status == "eligible" {
						retired++
					}
				}
				// hq-0fjoiu: polecat.max_idle_clean. Only after every worker of
				// the rig was inspected, so "least recently active" is rig-wide.
				if inspectedAll && retired < limit && keepIdle >= 0 {
					ops := newIdleCapOps(town, rigName, r, mgr, keepIdle, dry)
					retired += enforceMaxIdleClean(results[rigStart:], keepIdle, limit-retired, time.Now(), ops)
				}
			}
			if jsonOutput {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(results)
			}
			for _, r := range results {
				status := r.Status
				if r.Dormant && (status == "eligible" || status == "retired") {
					status += " (dormant)"
				}
				fmt.Fprintf(cmd.OutOrStdout(), "%s/%s: %s %s\n", r.Rig, r.Worker, status, r.Reason)
			}
			return nil
		}}
	command.Flags().BoolVar(&dry, "dry-run", false, "Inspect without deleting or resetting")
	command.Flags().BoolVar(&all, "all", false, "Inspect all rigs, including parked rigs")
	command.Flags().BoolVar(&jsonOutput, "json", false, "Emit retirement receipts as JSON")
	command.Flags().IntVar(&limit, "limit", 2, "Maximum eligible sandboxes per invocation")
	polecatCmd.AddCommand(command)
}

// retireManager is the part of *polecat.Manager that retirePolecat uses; tests replace it.
type retireManager interface {
	LifecycleLockBusy(name string) (string, bool)
	RetireMerged(name string, dryRun bool) (polecat.Retirement, error)
}

func retirePolecat(town, rigName, name string, mgr retireManager, dry bool) polecat.Retirement {
	row := polecat.Retirement{Rig: rigName, Worker: name, Status: "retained"}
	unlock, err := tryAcquireSlingAssigneeLock(town, rigName+"/polecats/"+name)
	if err != nil {
		row.Reason = err.Error()
		return row
	}
	defer unlock()
	if reason := retireReservationBlocker(town, rigName, name, mgr); reason != "" {
		row.Reason = reason
		return row
	}
	result, err := mgr.RetireMerged(name, dry)
	if err != nil {
		result.Rig = rigName
		result.Worker = name
		result.Status = "retained"
		result.Reason = err.Error()
	}
	return result
}

// retireReservationBlocker refuses only the sandbox a startup is using
// (hq-zh1j82). A rig startup reservation is taken before the worker name is
// known, and from name allocation or idle reuse until its session starts the
// dispatch holds that worker's lifecycle lock (NameLease, hq-mbtpd3), the same
// lock RetireMerged takes. So the busy sandbox is the one whose lock is held;
// every other sandbox of the rig stays retirable. A worker the scheduler has
// screened but not yet leased is safe too: its reuse finds the sandbox gone,
// is refused, and the spawn moves to the next candidate or a new name.
// Blocking the whole rig on any reservation starved retirement under load
// (14 Dec: 36/36 dirs, every spawn refused).
func retireReservationBlocker(town, rigName, name string, mgr retireManager) string {
	holder, busy := mgr.LifecycleLockBusy(name)
	if !busy {
		return ""
	}
	reservations, err := readPolecatAdmissionReservations(town)
	if err == nil {
		for _, reservation := range reservations {
			if reservation.Rig == rigName {
				return "startup in progress on this sandbox (" + holder + ")"
			}
		}
	}
	return "sandbox lifecycle lock held (" + holder + ")"
}

// idleCleanMinIdle is how long an idle session must have been inactive
// before max_idle_clean stops it: a fresh or just-used session is left alone.
const idleCleanMinIdle = 10 * time.Minute

// sessionRunningReason is the retirement refusal of a worker whose only
// known blocker so far is its live session.
const sessionRunningReason = "session_state=running"

// idleCapOps are the effects enforceMaxIdleClean needs; tests replace them.
type idleCapOps struct {
	// probe reports whether the worker is retirable apart from its live
	// session (read-only, under the lifecycle lock).
	probe func(name string) (polecat.Retirement, bool, error)
	// activity returns the session window's last output time, or an error
	// when the agent is not at its idle prompt (tmux IsIdle).
	activity func(name string) (time.Time, error)
	// stopAndRetire re-checks under the assignment lock, stops the idle
	// session (gt session stop path) and runs the normal retirement.
	stopAndRetire func(name string) polecat.Retirement
}

// enforceMaxIdleClean applies polecat.max_idle_clean to one rig's retirement
// rows (hq-0fjoiu). An idle-clean worker is one whose only retirement blocker
// is its live session. When there are more than keep of them, the least
// recently active excess sessions are stopped and those workers retired via
// the normal path, at most budget of them. Rows are replaced in place; it
// returns how many were retired (or, in a dry run, would be).
func enforceMaxIdleClean(rows []polecat.Retirement, keep, budget int, now time.Time, ops idleCapOps) int {
	if keep < 0 || budget <= 0 {
		return 0
	}
	index := map[string]int{}
	var candidates []polecat.IdleCleanCandidate
	for i, row := range rows {
		if row.Status != "retained" || row.Reason != sessionRunningReason {
			continue
		}
		probe, running, err := ops.probe(row.Worker)
		if err != nil || !running || probe.Status != "eligible" {
			continue
		}
		at, err := ops.activity(row.Worker)
		if err != nil {
			continue
		}
		index[row.Worker] = i
		candidates = append(candidates, polecat.IdleCleanCandidate{Worker: row.Worker, LastActivity: at})
	}
	done := 0
	for _, c := range polecat.IdleCleanExcess(candidates, keep) {
		if done >= budget {
			break
		}
		if now.Sub(c.LastActivity) < idleCleanMinIdle {
			continue // counted against the cap, but not stopped yet
		}
		row := ops.stopAndRetire(c.Worker)
		rows[index[c.Worker]] = row
		if row.Status == "retired" || row.Status == "eligible" {
			done++
		}
	}
	return done
}

func newIdleCapOps(town, rigName string, r *rig.Rig, mgr *polecat.Manager, keep int, dry bool) idleCapOps {
	t := tmux.NewTmux()
	sessionName := func(name string) string {
		return session.PolecatSessionName(session.PrefixFor(rigName), name)
	}
	return idleCapOps{
		probe:    mgr.InspectIdleClean,
		activity: func(name string) (time.Time, error) { return idleWindowActivity(t, sessionName(name)) },
		stopAndRetire: func(name string) polecat.Retirement {
			tag := fmt.Sprintf("max_idle_clean=%d", keep)
			row := polecat.Retirement{Rig: rigName, Worker: name, Status: "retained"}
			unlock, err := tryAcquireSlingAssigneeLock(town, rigName+"/polecats/"+name)
			if err != nil {
				row.Reason = tag + ": " + err.Error()
				return row
			}
			defer unlock()
			if reason := retireReservationBlocker(town, rigName, name, mgr); reason != "" {
				row.Reason = tag + ": " + reason
				return row
			}
			// Re-check under the assignment lock: nothing may have been slung
			// to the worker since the selection pass.
			probe, running, err := mgr.InspectIdleClean(name)
			if err != nil {
				row.Reason = tag + ": " + err.Error()
				return row
			}
			if probe.Status != "eligible" {
				probe.Reason = tag + ": " + probe.Reason
				return probe
			}
			// Idleness again, immediately before the stop: at the prompt with
			// no busy indicator, and no window output for idleCleanMinIdle.
			if running {
				at, err := idleWindowActivity(t, sessionName(name))
				if err != nil {
					row.Reason = tag + ": " + err.Error()
					return row
				}
				if idle := time.Since(at); idle < idleCleanMinIdle {
					row.Reason = fmt.Sprintf("%s: session active %s ago", tag, idle.Round(time.Second))
					return row
				}
			}
			if dry {
				probe.Reason = tag + ": idle session would be stopped, then retired"
				return probe
			}
			if running {
				if err := polecat.NewSessionManager(t, r).Stop(name, false); err != nil && !errors.Is(err, polecat.ErrSessionNotFound) {
					row.Reason = tag + ": stopping idle session: " + err.Error()
					return row
				}
				_ = townlog.NewLogger(town).Log(townlog.EventKill, rigName+"/"+name, "gt polecat retire: "+tag+" idle session")
			}
			result, err := mgr.RetireMerged(name, false)
			if err != nil {
				result.Rig, result.Worker, result.Status = rigName, name, "retained"
				result.Reason = tag + ": session stopped; " + err.Error()
				return result
			}
			if result.Status == "retired" {
				result.Reason = strings.TrimSpace(tag + ": idle session stopped. " + result.Reason)
			} else {
				result.Reason = tag + ": session stopped; " + result.Reason
			}
			return result
		},
	}
}

// idleWindowActivity returns the session window's last output time when the
// agent sits at its idle prompt, else an error. #{session_activity} is not
// used: for detached agent sessions it never moves past creation.
func idleWindowActivity(t *tmux.Tmux, sessionName string) (time.Time, error) {
	if !t.IsIdle(sessionName) {
		return time.Time{}, fmt.Errorf("session %s is not at its idle prompt", sessionName)
	}
	return t.GetWindowActivity(sessionName)
}
