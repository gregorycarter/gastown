package polecat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/steveyegge/gastown/internal/beads"
	"github.com/steveyegge/gastown/internal/git"
	"github.com/steveyegge/gastown/internal/lock"
	"github.com/steveyegge/gastown/internal/session"
	"github.com/steveyegge/gastown/internal/templates"
)

// Retirement removes only a dormant, completed sandbox. Product/MR/molecule
// beads and local/remote branches are retained; this is not wisp GC or a nuke.
type Retirement struct {
	Rig            string `json:"rig"`
	Worker         string `json:"worker"`
	Status         string `json:"status"`
	Reason         string `json:"reason,omitempty"`
	Source         string `json:"source,omitempty"`
	Branch         string `json:"branch,omitempty"`
	Head           string `json:"head,omitempty"`
	Target         string `json:"target,omitempty"`
	TargetHead     string `json:"target_head,omitempty"`
	Archive        string `json:"archive,omitempty"`
	Empty          bool   `json:"empty_directory"`
	Cache          string `json:"dependency_cache,omitempty"`
	CacheIdentity  string `json:"cache_identity,omitempty"`
	HostFreeBefore *int64 `json:"host_free_before_bytes,omitempty"`
	HostFreeAfter  *int64 `json:"host_free_after_bytes,omitempty"`
	HostFreeDelta  *int64 `json:"observed_host_free_delta_bytes,omitempty"`

	// PreservedBy says where the worker's commits survive once the checkout is
	// gone: "target" (ancestry or patch-equivalence on Target) or
	// "origin_branch" (hq-0fjoiu: HEAD is exactly the live tip of
	// RemoteBranch, so the work is recoverable from origin at Head).
	PreservedBy  string `json:"preserved_by,omitempty"`
	RemoteBranch string `json:"remote_branch,omitempty"`
	// SourceDisposition is how the source stopped being this worker's:
	// "terminal", "released" (open and unassigned) or "reslung:<assignee>".
	SourceDisposition string `json:"source_disposition,omitempty"`
	// StaleWorkingHook is set when agent_state=working was accepted as done
	// because the hook bead it names is terminal (hq-0fjoiu).
	StaleWorkingHook string `json:"stale_working_hook,omitempty"`
	// SourceNote reports the resume comment left on a released source whose
	// work survives only on origin: "added", "present" or "failed: ...".
	SourceNote string `json:"source_note,omitempty"`
	// HookDisposition is that hook bead's "terminal", "released" or
	// "reslung:<assignee>".
	HookDisposition string `json:"hook_disposition,omitempty"`
	// ComposeStopped lists the docker compose projects started in the
	// sandbox that retirement stopped before archiving it (hq-tlcp6f).
	ComposeStopped string `json:"compose_stopped,omitempty"`
	// Dormant marks a worker released by the dormant predicate (hq-mepel8):
	// abandoned before gt done with an empty hook, or left on another
	// worker's branch. ForeignBranch is the latter; the branch is kept.
	Dormant       bool   `json:"dormant,omitempty"`
	ForeignBranch bool   `json:"foreign_branch,omitempty"`
	LastActivity  string `json:"last_activity,omitempty"`
	// IgnoredArchived lists, one per line, the ignored paths (tier C of
	// classifyDormantIgnored) a dormant retirement copies into Archive/ignored
	// before the forced worktree removal deletes them.
	IgnoredArchived      string `json:"ignored_archived,omitempty"`
	IgnoredArchivedBytes int64  `json:"ignored_archived_bytes,omitempty"`
}

// Dormant-worker thresholds (hq-mepel8): how long an abandoned worker's
// session and every activity signal must have been quiet.
const (
	dormantSessionQuiet = 30 * time.Minute
	dormantActivityAge  = 2 * time.Hour
	// dormantMaxRemoteChecks bounds the ls-remote calls spent proving that a
	// tracking ref containing HEAD is still contained by its live origin tip.
	dormantMaxRemoteChecks = 20
)

// Ignored files in a dormant sandbox fall into three tiers (hq-mepel8),
// first match wins (classifyDormantIgnored):
//
//	A. protected: checkpoints, env files, keys, credentials, unreadable
//	   files and symlinks out of the worktree keep the worker;
//	B. disposable: build/cache output and gt-owned runtime files whose
//	   contents are exactly what gt writes; deleted with the worktree;
//	C. anything else is copied into the retirement archive first, within
//	   dormantArchiveMaxBytes/Files; over the cap the worker is kept.
//
// Tier B cache directories (hq-mepel8 v3): a tool cache with a distinctive
// name counts wherever it sits; a generic name (dormantProjectCaches) only
// directly beside a project manifest. Both are walked first, and a tier-A
// name inside one (compiled *.pyc files aside) keeps the worker. Installed
// dependencies (dormantDependencyDirs) count only directly beside the
// manifest they are installed from and are not walked: third-party packages
// routinely carry tier-A names (certifi's cacert.pem). Anything else is C.
var dormantToolCaches = map[string]bool{
	"__pycache__": true, ".pytest_cache": true, ".ruff_cache": true, ".mypy_cache": true,
	".import_linter_cache": true, ".codegraph": true, ".next": true, ".turbo": true,
}

// dormantProjectCaches maps generic names to the manifests that make them
// cache or build output when directly beside one. dist/ and build/ count only
// beside package.json, as in v2 (hq-mepel8 v3.2): beside a Python manifest
// they may hold hand-made files and are archived.
var dormantProjectCaches = map[string][]string{
	"coverage": dormantProjectManifests, "htmlcov": dormantProjectManifests, ".cache": dormantProjectManifests,
	"dist": {"package.json"}, "build": {"package.json"},
}

var dormantProjectManifests = []string{"package.json", "pyproject.toml", "setup.py", "setup.cfg"}

// dormantDependencyDirs maps an installed-dependency directory to the
// manifests it may be installed from.
var dormantDependencyDirs = map[string][]string{
	"node_modules": {"package.json"},
	".venv":        {"pyproject.toml", "uv.lock", "requirements.txt", "setup.py", "setup.cfg", "Pipfile", "poetry.lock"},
}

// dormantGtOwned maps a worktree-root directory gt writes to the only files it
// may contain to count as disposable, each with a check that the content is
// what gt writes there (hq-mepel8 v3); anything else makes the directory C.
var dormantGtOwned = map[string]map[string]func([]byte) bool{
	".beads": {"redirect": gtRedirectContent},
	".runtime": {
		"agent.lock":       gtAgentLockContent,
		"agent.lock.flock": func(b []byte) bool { return len(b) == 0 },
		"session_id":       gtSessionIDContent,
	},
}

const (
	dormantArchiveMaxBytes = 50 << 20
	dormantArchiveMaxFiles = 5000
)

// dormantNow is the clock for dormant-activity checks; tests shift it.
var dormantNow = time.Now

// targetCleanCounterName is the one gt-written file allowed beside the
// checkout: targetCleanCounterFile in target_clean.go persists the
// polecat.target_clean_policy every_n_beads counter there. It is removed with the
// parent after the worktree; anything else beside the checkout is retained.
const targetCleanCounterName = "target_clean_counter"

// retireInspectOptions selects the variant of the retirement predicates.
type retireInspectOptions struct {
	// ignoreSession skips the live-session check, accepts only done/idle
	// agents, and excludes the session's own agent stack from the sandbox
	// process scan. Only the max_idle_clean path uses it, to decide whether
	// stopping the idle session would make the worker retirable;
	// RetireMerged always runs the full predicates.
	ignoreSession bool
}

var retirementName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

func reusablePoolState(state State) bool { return state == StateIdle || state == StateDone }

// inspectRetirement is read-only and is repeated while holding the same
// per-polecat lock as Add/Reuse/Remove. The command also holds the sling lock.
func (m *Manager) inspectRetirement(name string) (Retirement, *beads.Issue, error) {
	return m.inspectRetirementWith(name, retireInspectOptions{})
}

func (m *Manager) inspectRetirementWith(name string, opts retireInspectOptions) (Retirement, *beads.Issue, error) {
	r := Retirement{Rig: m.rig.Name, Worker: name, Status: "retained"}
	refuse := func(reason string) (Retirement, *beads.Issue, error) { r.Reason = reason; return r, nil, nil }
	if !retirementName.MatchString(name) {
		return refuse("invalid worker name")
	}
	dir := m.polecatDir(name)
	info, err := os.Lstat(dir)
	if err != nil {
		return r, nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return refuse("worker path is not a real directory")
	}
	if _, err := os.Stat(m.pendingPath(name)); err == nil {
		return refuse("allocation pending")
	} else if !os.IsNotExist(err) {
		return r, nil, err
	}
	if !opts.ignoreSession {
		if blocker := m.brokenIdleReclaimSessionBlocker(name); blocker != "" {
			return refuse(blocker)
		}
	}
	agent, fields, err := m.agentBeads().GetAgentBead(m.agentBeadID(name))
	if err != nil {
		return r, nil, err
	}
	if agent == nil || fields == nil {
		return refuse("agent identity unavailable")
	}
	dormant := false
	switch fields.AgentState {
	case "done", "idle", "nuked":
		if fields.HookBead != "" {
			return refuse("hook remains set: " + fields.HookBead)
		}
	case "working":
		if opts.ignoreSession {
			// The idle-session stop applies only to done/idle workers, never
			// to a stale working state (review of hq-0fjoiu).
			return refuse("agent_state=working (idle cap: done or idle only)")
		}
		// hq-0fjoiu: a polecat that never ran gt done keeps agent_state=working
		// after its hook closed (hq-fegsgr), or after the Mayor released or
		// re-slung its hook bead. The hook bead is the proof the work left
		// this worker: terminal, released (open, unassigned) or assigned to a
		// different polecat. Released or re-slung counts only with no running
		// session (always so here, unless the max_idle_clean probe ignores
		// the session: then only a terminal hook makes it idle). An empty or
		// unreadable hook proves nothing (a formula sling spawns with an
		// empty hook), so it still refuses. Every other check still applies.
		hook := strings.TrimSpace(fields.HookBead)
		if hook == "" {
			// hq-mepel8: an empty hook proves nothing by itself; only the full
			// dormant predicate below (no session or recent heartbeat, an empty
			// git status, no unlisted ignored files, verified on origin, quiet
			// for 2h) may release this worker.
			dormant = true
			break
		}
		disposition, why := m.hookDisposition(hook, name)
		if disposition == "" {
			return refuse("agent_state=working " + why)
		}
		r.StaleWorkingHook = hook
		r.HookDisposition = disposition
	default:
		return refuse("agent_state=" + fields.AgentState)
	}
	if blocker, err := m.retirementWorkBlocker(name, fields); err != nil {
		return r, nil, err
	} else if blocker != "" {
		return refuse(blocker)
	}
	var facts dormantFacts
	if dormant {
		// The sandbox process scan below runs for every route.
		blocker, f := m.dormantSandboxBlocker(name, agent, fields, false)
		if blocker != "" {
			return refuse("agent_state=" + fields.AgentState + ": " + blocker)
		}
		facts = f
		r.Dormant, r.LastActivity = true, f.last.UTC().Format(time.RFC3339)
		r.IgnoredArchived, r.IgnoredArchivedBytes = strings.Join(f.ignored.archive, "\n"), f.ignored.bytes
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return r, nil, err
	}
	r.Empty = len(entries) == 0
	r.Source = fields.LastSourceIssue
	r.Branch = fields.Branch
	if !r.Empty {
		clone := m.clonePath(name)
		// Refuse symlinks and incomplete/foreign checkouts; never recurse as fallback.
		cloneInfo, err := os.Lstat(clone)
		if err != nil {
			return r, nil, err
		}
		if !cloneInfo.IsDir() || cloneInfo.Mode()&os.ModeSymlink != 0 {
			return refuse("checkout is not a real directory")
		}
		if err := VerifyWorktreeExists(clone); err != nil {
			return refuse("worktree unavailable: " + err.Error())
		}
		marker, err := os.Lstat(filepath.Join(clone, ".git"))
		if err != nil {
			return r, nil, err
		}
		if !marker.Mode().IsRegular() {
			return refuse("only registered worktrees may be retired automatically")
		}
		g := git.NewGit(clone)
		r.Branch, err = g.CurrentBranch()
		if err != nil {
			return r, nil, err
		}
		meta, ok := ParseBranchName(r.Branch)
		switch {
		case !ok || meta.Polecat != name:
			// hq-mepel8: same-MR custody transfers leave this checkout on
			// another worker's branch. Release only this sandbox, only when
			// the full dormant predicate holds; the branch ref is never
			// deleted (worktree removal leaves refs alone). Every check below
			// still applies, with the branch's own issue as the source.
			if opts.ignoreSession {
				return refuse("branch does not belong to worker")
			}
			if !r.Dormant {
				blocker, f := m.dormantSandboxBlocker(name, agent, fields, false)
				if blocker != "" {
					return refuse("branch does not belong to worker; " + blocker)
				}
				facts = f
				r.Dormant, r.LastActivity = true, f.last.UTC().Format(time.RFC3339)
				r.IgnoredArchived, r.IgnoredArchivedBytes = strings.Join(f.ignored.archive, "\n"), f.ignored.bytes
			}
			r.ForeignBranch = true
			r.Source = ""
			if ok {
				r.Source = meta.Issue
			}
		case r.Dormant:
			// gt done never ran, so last_source_issue may name an earlier
			// assignment: the checked-out branch names this checkout's source.
			r.Source = meta.Issue
		default:
			if r.Source == "" {
				r.Source = meta.Issue
			}
			if r.Source == "" || r.Source != meta.Issue {
				return refuse("source identity mismatch")
			}
		}
		state, err := g.CheckUncommittedWork()
		if err != nil {
			return r, nil, err
		}
		if !state.CleanExcludingRuntime() || state.StashCount > 0 {
			return refuse("uncommitted files, conflicts or stash")
		}
		mr, err := m.beads.FindMRForBranch(r.Branch)
		if err != nil {
			return r, nil, err
		}
		if mr != nil && !beads.IssueStatus(mr.Status).IsTerminal() {
			return refuse("pending branch MR: " + mr.ID)
		}
		r.Head, err = g.Rev("HEAD")
		if err != nil {
			return r, nil, err
		}
		r.Target = g.CleanBaseRef("origin", m.rig.DefaultBranch(), "")
		r.TargetHead, err = g.Rev(r.Target)
		if err != nil {
			return r, nil, err
		}
		// Check ONLY the actual default target, not the pushed feature branch or
		// an arbitrary upstream. Rebases may change SHAs, but not patch identity.
		merged, err := g.IsAncestor(r.Head, r.TargetHead)
		if err != nil {
			return r, nil, err
		}
		preservedBy := "target"
		if !merged {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			command := exec.CommandContext(ctx, "git", "rev-list", "--merges", r.TargetHead+".."+r.Head)
			command.Dir = clone
			merges, mergeErr := command.Output()
			cancel()
			if mergeErr != nil {
				return r, nil, mergeErr
			}
			unlanded := ""
			if strings.TrimSpace(string(merges)) != "" {
				unlanded = "unlanded merge commits require review"
			} else {
				cherry, err := g.Cherry(r.TargetHead, r.Head)
				if err != nil {
					return r, nil, err
				}
				if git.CountCherryUnmergedCommits(cherry) > 0 {
					unlanded = "commits not represented on " + r.Target
				}
			}
			if unlanded != "" {
				// hq-0fjoiu: work not on the target is still preserved when this
				// exact HEAD is the live tip of the worker's branch on origin.
				// The source must then have left this worker (checked below).
				// Anything not pushed at HEAD keeps the original refusal.
				if why := pushedBranchBlocker(g, r.Branch, r.Head); why == "" {
					preservedBy = "origin_branch"
					r.RemoteBranch = "origin/" + r.Branch
				} else if r.Dormant && facts.preservedBy != "" {
					// hq-mepel8: ls-remote proved a live origin branch contains
					// HEAD (dormantPreservation); nothing is pushed.
					preservedBy = facts.preservedBy
					r.RemoteBranch = facts.remoteRef
				} else {
					return refuse(unlanded + why)
				}
			}
		}
		r.PreservedBy = preservedBy
		// A sibling cache belongs to this completed worker. Unknown siblings
		// are retained before removing any checkout, not discovered afterwards.
		if clone != dir {
			for _, entry := range entries {
				switch entry.Name() {
				case filepath.Base(clone), ".cache":
				case targetCleanCounterName:
					info, err := os.Lstat(filepath.Join(dir, targetCleanCounterName))
					if err != nil {
						return r, nil, err
					}
					if !info.Mode().IsRegular() || info.Size() > 64 {
						return refuse("unrecognized worker sibling: " + entry.Name() + " (not a counter file)")
					}
				default:
					return refuse("unrecognized worker sibling: " + entry.Name())
				}
			}
			r.Cache, r.CacheIdentity, err = inspectRetirementCache(dir)
			if err != nil {
				return refuse(err.Error())
			}
		}
	}
	if r.Source != "" {
		source, err := m.beads.Show(r.Source)
		if err != nil {
			return r, nil, err
		}
		disposition, why := sourceLeftWorker(source, name, m.assigneeID(name))
		if disposition == "" {
			return refuse("source is not terminal: " + r.Source + why)
		}
		r.SourceDisposition = disposition
	} else if !r.Empty {
		return refuse("source identity unavailable")
	}
	// kasb-84hoc: a BLOCKED (needs-repair/needs-rebase) or open MR for the
	// source goes back to this worker even when active_mr no longer names it.
	if blocker := PendingMRBlocker(m.beads, name, r.Branch, r.Source); blocker != "" {
		return refuse(blocker)
	}
	// kasb-84hoc: a detached async preflight (and its pytest children) runs in
	// the sandbox after gt done and outlives the session. Any live process
	// rooted in the sandbox, or an unverifiable one, retains it.
	if opts.ignoreSession {
		// The idle session's own agent stack (pane, shells, agent binary) sits
		// in the sandbox; every other live process there, and any async
		// preflight, still retains the worker (the kasb-2ifwk pattern). If the
		// stack cannot be resolved nothing is excluded: fail closed.
		exclude := map[int]bool{}
		if m.tmux != nil {
			if pids, err := m.tmux.AgentStackPIDs(session.PolecatSessionName(session.PrefixFor(m.rig.Name), name)); err == nil {
				for _, pid := range pids {
					exclude[pid] = true
				}
			}
		}
		if blocker := WorktreeActivityBlockerExcluding(m.rig.Path, dir, time.Now(), exclude); blocker != "" {
			return refuse(blocker)
		}
	} else if blocker := WorktreeActivityBlocker(m.rig.Path, dir, time.Now()); blocker != "" {
		return refuse(blocker)
	}
	r.Status = "eligible"
	return r, agent, nil
}

// retirementWorkBlocker reports live work that pins a worker in every route:
// unfinished push/MR recovery, non-terminal assigned (non-agent) beads, or a
// non-terminal active_mr. Lookup failures are errors.
func (m *Manager) retirementWorkBlocker(name string, fields *beads.AgentFields) (string, error) {
	if fields.PushFailed || fields.MRFailed {
		return "unfinished push or MR recovery", nil
	}
	assigned, err := m.beads.ListByAssignee(m.assigneeID(name))
	if err != nil {
		return "", err
	}
	for _, issue := range assigned {
		if issue != nil && !beads.IsAgentBead(issue) && !beads.IssueStatus(issue.Status).IsTerminal() {
			return "assigned work remains: " + issue.ID, nil
		}
	}
	if fields.ActiveMR != "" {
		mr, err := m.beads.Show(fields.ActiveMR)
		if err != nil && !errors.Is(err, beads.ErrNotFound) {
			return "", err
		}
		if mr != nil && !beads.IssueStatus(mr.Status).IsTerminal() {
			return "pending MR: " + mr.ID, nil
		}
	}
	return "", nil
}

// dormantFacts are what the dormant predicate proved about a worker.
type dormantFacts struct {
	last        time.Time
	preservedBy string // "target", "origin_branch" or "origin_ref"; "" without a checkout
	remoteRef   string
	ignored     dormantIgnoredPlan
}

// dormantRetirable is the complete abandoned-worker predicate (hq-mepel8),
// shared by retirement and `gt polecat reconcile --dormant`:
// (a) no live tmux session, no session heartbeat within 30m, and no live
// process or async preflight in the sandbox; (b) no hook and no non-terminal
// assigned (non-agent) bead; (c) active_mr empty or terminal, no push/MR
// failure, and no pending MR for the branch or source; (d) a clean checkout
// without a branch-local stash; (e) HEAD on the target or contained in a
// branch verified live on origin; (f) last activity older than 2h. Any
// unknown fact keeps the worker. On success reason is evidence.
// The tier-C ignored paths are returned for archiving before any write.
func (m *Manager) dormantRetirable(name string, agent *beads.Issue, fields *beads.AgentFields) (bool, string, dormantIgnoredPlan) {
	var none dormantIgnoredPlan
	if agent == nil || fields == nil {
		return false, "agent identity unavailable", none
	}
	if blocker, err := m.retirementWorkBlocker(name, fields); err != nil {
		return false, "dormant work lookup failed: " + err.Error(), none
	} else if blocker != "" {
		return false, blocker, none
	}
	blocker, facts := m.dormantSandboxBlocker(name, agent, fields, true)
	if blocker != "" {
		return false, blocker, none
	}
	branch, source := strings.TrimSpace(fields.Branch), strings.TrimSpace(fields.LastSourceIssue)
	if _, err := os.Lstat(m.clonePath(name)); err == nil {
		current, err := git.NewGit(m.clonePath(name)).CurrentBranch()
		if err != nil {
			return false, "dormant branch unknown: " + err.Error(), none
		}
		branch = current
	}
	if meta, ok := ParseBranchName(branch); ok && meta.Issue != "" {
		source = meta.Issue
	}
	if blocker := PendingMRBlocker(m.beads, name, branch, source); blocker != "" {
		return false, blocker, none
	}
	reason := "dormant: last_activity=" + facts.last.UTC().Format(time.RFC3339)
	if facts.preservedBy != "" {
		reason += " preserved_by=" + facts.preservedBy + " " + facts.remoteRef
	}
	return true, reason, facts.ignored
}

// dormantSandboxBlocker checks the session, checkout and activity parts of
// the dormant predicate: (a), (d), (e) and (f). inspectRetirementWith runs
// the sandbox process scan for every route itself, so it passes
// scanProcesses=false.
//
// Last activity is the newest of: the agent bead updated_at (required; spawn,
// every state change and gt done write it), the session heartbeat, the
// worktree HEAD reflog (checkouts, commits, resets) and the HEAD commit time.
// Any one recent signal keeps the worker.
func (m *Manager) dormantSandboxBlocker(name string, agent *beads.Issue, fields *beads.AgentFields, scanProcesses bool) (string, dormantFacts) {
	var facts dormantFacts
	now := dormantNow()
	if state := beads.AgentState(fields.AgentState); state.ProtectsFromCleanup() {
		return "agent_state=" + fields.AgentState + " protects from cleanup", facts
	}
	// Both hook records must be empty: the description field and the
	// structured hook_bead column (hq-mepel8 review).
	if hook := strings.TrimSpace(fields.HookBead); hook != "" {
		return "hook remains set: " + hook, facts
	}
	if hook := strings.TrimSpace(agent.HookBead); hook != "" {
		return "hook_bead column remains set: " + hook, facts
	}
	if blocker := m.brokenIdleReclaimSessionBlocker(name); blocker != "" {
		return "dormant session check: " + blocker, facts
	}
	last, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(agent.UpdatedAt))
	if err != nil {
		return "dormant activity unknown: agent updated_at=" + orUnknown(agent.UpdatedAt), facts
	}
	sessionName := session.PolecatSessionName(session.PrefixFor(m.rig.Name), name)
	if hb := ReadSessionHeartbeat(m.townRoot, sessionName); hb != nil {
		if now.Sub(hb.Timestamp) < dormantSessionQuiet {
			return "dormant session check: session active within " + dormantSessionQuiet.String(), facts
		}
		if hb.Timestamp.After(last) {
			last = hb.Timestamp
		}
	}
	if scanProcesses {
		if blocker := WorktreeActivityBlocker(m.rig.Path, m.polecatDir(name), time.Now()); blocker != "" {
			return blocker, facts
		}
	}
	clone := m.clonePath(name)
	if _, err := os.Lstat(clone); err == nil {
		g := git.NewGit(clone)
		blocker, plan := dormantCheckoutBlocker(g, clone, templates.RenderPolecatCLAUDEmd(filepath.Base(m.rig.Path), name))
		if blocker != "" {
			return blocker, facts
		}
		facts.ignored = plan
		head, err := g.Rev("HEAD")
		if err != nil {
			return "dormant git state unknown: " + err.Error(), facts
		}
		branch, err := g.CurrentBranch()
		if err != nil {
			return "dormant git state unknown: " + err.Error(), facts
		}
		var why string
		facts.preservedBy, facts.remoteRef, why = m.dormantPreservation(g, clone, branch, head)
		if why != "" {
			return why, facts
		}
		for _, t := range []time.Time{headCommitTime(clone), headReflogTime(clone)} {
			if t.After(last) {
				last = t
			}
		}
	} else if !os.IsNotExist(err) {
		return "dormant checkout unavailable: " + err.Error(), facts
	}
	if now.Sub(last) < dormantActivityAge {
		return "dormant activity too recent: last_activity=" + last.UTC().Format(time.RFC3339), facts
	}
	facts.last = last
	return "", facts
}

// dormantPreservation is dormant predicate (e): a branch that is live on
// origin right now (one `git ls-remote --heads origin`) must contain HEAD.
// Local remote-tracking refs are never evidence (they are not pruned): they
// only nominate candidates whose live tip is then checked. A live tip not
// present locally is fetched first (the target and the worker's branch). Any
// ls-remote or fetch failure keeps the worker. Nothing is ever pushed.
func (m *Manager) dormantPreservation(g *git.Git, clone, branch, head string) (string, string, string) {
	out, err := retirementGitOutput(clone, "ls-remote", "--heads", "origin")
	if err != nil {
		return "", "", "dormant preservation unverifiable: ls-remote origin: " + err.Error()
	}
	live := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		sha, ref, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if ok && strings.HasPrefix(ref, "refs/heads/") {
			live[strings.TrimPrefix(ref, "refs/heads/")] = sha
		}
	}
	defaultBranch := m.rig.DefaultBranch()
	kind := func(name string) string {
		switch name {
		case defaultBranch:
			return "target"
		case branch:
			return "origin_branch"
		}
		return "origin_ref"
	}
	// The target and the worker's own branch first; fetch their tip if needed.
	for _, name := range []string{defaultBranch, branch} {
		sha := live[name]
		if name == "" || sha == "" {
			continue
		}
		if sha != head && !retirementCommitExists(clone, sha) {
			if _, err := retirementGitOutput(clone, "fetch", "--no-tags", "-q", "origin", "refs/heads/"+name); err != nil {
				return "", "", "dormant preservation unverifiable: fetch origin " + name + ": " + err.Error()
			}
		}
		if sha == head {
			return kind(name), "origin/" + name, ""
		}
		if contained, err := g.IsAncestor(head, sha); err == nil && contained {
			return kind(name), "origin/" + name, ""
		}
	}
	for name, sha := range live {
		if sha == head {
			return kind(name), "origin/" + name, ""
		}
	}
	// Other branches: local tracking refs nominate candidates; only their
	// live tip, when present locally, can prove containment.
	refs, err := retirementGitOutput(clone, "for-each-ref", "--contains", head, "--format=%(refname:lstrip=3)", "refs/remotes/origin/")
	if err != nil {
		return "", "", "dormant preservation unverifiable: " + err.Error()
	}
	checked := 0
	for _, name := range strings.Split(refs, "\n") {
		sha := live[strings.TrimSpace(name)]
		if sha == "" || !retirementCommitExists(clone, sha) {
			continue
		}
		if checked == dormantMaxRemoteChecks {
			break
		}
		checked++
		if contained, err := g.IsAncestor(head, sha); err == nil && contained {
			return kind(name), "origin/" + name, ""
		}
	}
	return "", "", "dormant but unpreserved"
}

func retirementCommitExists(clone, sha string) bool {
	_, err := retirementGitOutput(clone, "cat-file", "-e", sha+"^{commit}")
	return err == nil
}

// dormantCheckoutBlocker is dormant predicate (d), stricter than the merged
// path (hq-mepel8 review): `git status --porcelain` must show no tracked or
// untracked change (no runtime-path exclusions), no branch-local stash may
// exist, and every ignored path must pass classifyDormantIgnored. It returns
// the ignored paths to archive before removal.
func dormantCheckoutBlocker(g *git.Git, clone, claudeMD string) (string, dormantIgnoredPlan) {
	var plan dormantIgnoredPlan
	// --ignored=matching lists an ignored directory only when the directory
	// itself matches a pattern (node_modules/), and otherwise each ignored
	// file, so a cache directory cannot hide a sibling .env.
	status, err := retirementGitOutput(clone, "status", "--porcelain", "--ignored=matching", "--untracked-files=all")
	if err != nil {
		return "dormant git state unknown: " + err.Error(), plan
	}
	dirty := 0
	var ignored []string
	for _, line := range strings.Split(status, "\n") {
		switch {
		case line == "":
		case strings.HasPrefix(line, "!! "):
			ignored = append(ignored, strings.TrimPrefix(line, "!! "))
		default:
			dirty++
		}
	}
	if dirty > 0 {
		return fmt.Sprintf("dormant but dirty: %d uncommitted or untracked paths", dirty), plan
	}
	stashes, err := g.StashCount()
	if err != nil {
		return "dormant git state unknown: " + err.Error(), plan
	}
	if stashes > 0 {
		return fmt.Sprintf("dormant but dirty: %d stash entries", stashes), plan
	}
	return classifyDormantIgnored(clone, ignored, claudeMD)
}

// dormantIgnoredPlan is the tier-C part of a dormant sandbox's ignored files.
type dormantIgnoredPlan struct {
	archive []string // worktree-relative paths, directories without "/"
	bytes   int64
	files   int
}

// classifyDormantIgnored sorts the ignored paths git reported into the three
// tiers documented at dormantToolCaches. Any tier-A hit, or a tier-C set over
// the archive cap, returns a blocker.
func classifyDormantIgnored(clone string, entries []string, claudeMD string) (string, dormantIgnoredPlan) {
	var plan dormantIgnoredPlan
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if strings.HasPrefix(entry, `"`) {
			// git quotes names with special characters; never guess them.
			return "dormant but holds an unparseable ignored path: " + entry, plan
		}
		rel := strings.TrimSuffix(entry, "/")
		if rel == "" {
			continue
		}
		parts := strings.Split(rel, "/")
		if protected := dormantProtectedName(parts); protected {
			return "dormant but holds protected ignored file: " + rel, plan
		}
		if dormantDisposable(clone, parts, claudeMD) {
			continue
		}
		if why := walkDormantArchive(clone, rel, &plan); why != "" {
			return why, plan
		}
		plan.archive = append(plan.archive, rel)
	}
	if plan.bytes > dormantArchiveMaxBytes || plan.files > dormantArchiveMaxFiles {
		return fmt.Sprintf("dormant but ignored files too large to archive: %d files, %d bytes", plan.files, plan.bytes), plan
	}
	return "", plan
}

// dormantProtectedTokens are matched as whole tokens of a path component
// split on . _ - / (case-insensitive), never as substrings (hq-mepel8 v3.1):
// client_secret.json, .secrets and terraform.tfstate.backup match, while
// secretary.py and kasb_secretary_bundle.py do not. Plurals are listed
// explicitly; no other word+"s" form matches.
var dormantProtectedTokens = map[string]bool{
	"secret": true, "secrets": true, "credential": true, "credentials": true, "tfstate": true,
}

// dormantProtectedName is tier A by name: any path component that is a
// resume checkpoint, an env file, Terraform state/vars, a key, or has a
// dormantProtectedTokens token (a secret or credential).
func dormantProtectedName(parts []string) bool {
	for _, part := range parts {
		lower := strings.ToLower(part)
		switch {
		case lower == ".polecat-checkpoint.json",
			lower == ".env", strings.HasPrefix(lower, ".env."),
			strings.HasSuffix(lower, ".tfvars"),
			strings.HasSuffix(lower, ".pem"), strings.HasSuffix(lower, ".key"),
			strings.HasSuffix(lower, ".p12"), strings.HasPrefix(lower, "id_rsa"):
			return true
		}
		for _, token := range strings.FieldsFunc(lower, func(r rune) bool {
			return r == '.' || r == '_' || r == '-' || r == '/'
		}) {
			if dormantProtectedTokens[token] {
				return true
			}
		}
	}
	return false
}

// dormantDisposable is tier B: loose *.pyc files, the root .delivery (moved
// into the archive by retireSandboxFiles), cache and dependency directories
// as described at dormantToolCaches, gt-owned root directories holding only
// files with gt's contents, and an ignored root CLAUDE.md that is exactly the
// polecat template gt renders (claudeMD).
func dormantDisposable(clone string, parts []string, claudeMD string) bool {
	last := parts[len(parts)-1]
	if strings.HasSuffix(last, ".pyc") {
		return true
	}
	if parts[0] == ".delivery" {
		return true
	}
	// The first anchored cache component decides; an unanchored one is
	// ordinary content (pkg/coverage/ beside no manifest).
	for i, part := range parts {
		parent := filepath.Join(append([]string{clone}, parts[:i]...)...)
		if manifests, ok := dormantDependencyDirs[part]; ok && besideManifest(parent, manifests) {
			return true
		}
		if dormantToolCaches[part] || strings.HasSuffix(part, ".egg-info") ||
			(dormantProjectCaches[part] != nil && besideManifest(parent, dormantProjectCaches[part])) {
			return dormantCacheHoldsNoProtected(clone, parts, i)
		}
	}
	root := parts[0]
	if allowed, ok := dormantGtOwned[root]; ok {
		entries, err := os.ReadDir(filepath.Join(clone, root))
		if err != nil {
			return false
		}
		for _, e := range entries {
			check := allowed[e.Name()]
			if check == nil || !e.Type().IsRegular() {
				return false
			}
			data, ok := readSmallRegular(filepath.Join(clone, root, e.Name()))
			if !ok || !check(data) {
				return false
			}
		}
		return true
	}
	if len(parts) == 1 && root == "CLAUDE.md" && claudeMD != "" {
		data, ok := readSmallRegular(filepath.Join(clone, root))
		return ok && string(data) == claudeMD
	}
	return false
}

// besideManifest reports whether dir directly holds one of manifests as a
// regular file. A dormant checkout has no untracked files, so it is tracked.
func besideManifest(dir string, manifests []string) bool {
	for _, name := range manifests {
		if info, err := os.Lstat(filepath.Join(dir, name)); err == nil && info.Mode().IsRegular() {
			return true
		}
	}
	return false
}

// dormantCacheHoldsNoProtected walks the ignored entry parts (at or below the
// cache directory parts[cache]) and reports false on any tier-A name below
// the cache directory, other than a compiled *.pyc, or on any walk error.
func dormantCacheHoldsNoProtected(clone string, parts []string, cache int) bool {
	err := filepath.WalkDir(filepath.Join(clone, filepath.Join(parts...)), func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(clone, p)
		if err != nil {
			return err
		}
		below := strings.Split(filepath.ToSlash(rel), "/")[cache+1:]
		if len(below) == 0 || (!d.IsDir() && strings.HasSuffix(d.Name(), ".pyc")) {
			return nil
		}
		if dormantProtectedName(below) {
			return fmt.Errorf("protected name in cache: %s", rel)
		}
		return nil
	})
	return err == nil
}

// readSmallRegular reads a regular file of at most 64 KiB.
func readSmallRegular(path string) ([]byte, bool) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return nil, false
	}
	data, err := os.ReadFile(path)
	return data, err == nil
}

// gtRedirectPattern is what beads.SetupRedirect writes: one path, relative
// or absolute, ending in .beads, and a newline.
var gtRedirectPattern = regexp.MustCompile(`^/?([A-Za-z0-9_.-]+/)*\.beads\n?$`)

func gtRedirectContent(b []byte) bool { return gtRedirectPattern.Match(b) }

// gtAgentLockContent is a lock.LockInfo JSON object and nothing else.
func gtAgentLockContent(b []byte) bool {
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	var info lock.LockInfo
	if err := dec.Decode(&info); err != nil || info.PID <= 0 {
		return false
	}
	_, err := dec.Token()
	return err == io.EOF
}

// gtSessionIDContent is what gt prime's persistSessionID writes: a session
// ID line and an RFC 3339 timestamp line.
func gtSessionIDContent(b []byte) bool {
	lines := strings.Split(string(b), "\n")
	if len(lines) != 3 || lines[2] != "" || lines[0] == "" || len(lines[0]) > 256 || strings.ContainsAny(lines[0], " \t\r") {
		return false
	}
	_, err := time.Parse(time.RFC3339, lines[1])
	return err == nil
}

// walkDormantArchive checks one tier-C path for tier-A content (protected
// names, unreadable entries, special files, symlinks out of the worktree)
// and adds its files and bytes to plan, stopping early past the cap.
func walkDormantArchive(clone, rel string, plan *dormantIgnoredPlan) string {
	root := filepath.Join(clone, rel)
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return fmt.Errorf("unreadable: %v", walkErr)
		}
		sub, err := filepath.Rel(clone, p)
		if err != nil {
			return err
		}
		if dormantProtectedName(strings.Split(filepath.ToSlash(sub), "/")) {
			return fmt.Errorf("protected ignored file: %s", sub)
		}
		info, err := os.Lstat(p)
		if err != nil {
			return fmt.Errorf("unreadable: %v", err)
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			link, err := os.Readlink(p)
			if err != nil {
				return fmt.Errorf("unreadable: %v", err)
			}
			target := link
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(p), target)
			}
			if !pathAtOrBelow(filepath.Clean(clone), filepath.Clean(target)) {
				return fmt.Errorf("symlink out of the worktree: %s -> %s", sub, link)
			}
		case info.IsDir():
			return nil
		case info.Mode().IsRegular():
			f, err := os.Open(p)
			if err != nil {
				return fmt.Errorf("unreadable: %v", err)
			}
			_ = f.Close()
			plan.bytes += info.Size()
		default:
			return fmt.Errorf("special file: %s", sub)
		}
		plan.files++
		if plan.bytes > dormantArchiveMaxBytes || plan.files > dormantArchiveMaxFiles {
			return fmt.Errorf("too large to archive: over %d files or %d bytes at %s", dormantArchiveMaxFiles, dormantArchiveMaxBytes, sub)
		}
		return nil
	})
	if err == nil {
		return ""
	}
	if strings.HasPrefix(err.Error(), "too large to archive") {
		return "dormant but ignored files " + err.Error()
	}
	return "dormant but holds ignored path it cannot archive: " + err.Error()
}

// retireCopyIgnored copies tier-C ignored paths into dst, preserving their
// worktree-relative paths, and verifies each copy. Tests replace it.
var retireCopyIgnored = func(clone, dst string, paths []string) error {
	for _, rel := range paths {
		src := filepath.Join(clone, rel)
		target := filepath.Join(dst, rel)
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return err
		}
		info, err := os.Lstat(src)
		if err != nil {
			return err
		}
		switch {
		case info.IsDir():
			if _, err := copyDeliveryEvidence(src, target); err != nil {
				return err
			}
		case info.Mode()&os.ModeSymlink != 0:
			link, err := os.Readlink(src)
			if err != nil {
				return err
			}
			if err := os.Symlink(link, target); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			if err := copyEvidenceFile(src, target, info); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported ignored file type: %s", rel)
		}
	}
	return nil
}

// archiveDormantIgnored copies the tier-C paths (newline-separated) into
// archive/ignored. On failure only the partial copy is removed.
func archiveDormantIgnored(clone, archive, paths string) error {
	saved := filepath.Join(archive, "ignored")
	if err := retireCopyIgnored(clone, saved, strings.Split(paths, "\n")); err != nil {
		if rmErr := removeCopiedEvidence(saved); rmErr != nil {
			return fmt.Errorf("archiving ignored files failed: %v; partial copy %s not removed: %v; sandbox retained", err, saved, rmErr)
		}
		return fmt.Errorf("archiving ignored files failed: %v; sandbox retained", err)
	}
	return nil
}

func orUnknown(s string) string {
	if strings.TrimSpace(s) == "" {
		return "<unknown>"
	}
	return s
}

func retirementGitOutput(dir string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "git", args...)
	command.Dir = dir
	out, err := command.Output()
	return strings.TrimSpace(string(out)), err
}

func headCommitTime(clone string) time.Time {
	out, err := retirementGitOutput(clone, "log", "-1", "--format=%ct", "HEAD")
	if err != nil {
		return time.Time{}
	}
	return unixSeconds(out)
}

// headReflogTime is when this worktree's HEAD last moved (checkout, commit,
// reset). A missing reflog contributes nothing; updated_at is still required.
func headReflogTime(clone string) time.Time {
	out, err := retirementGitOutput(clone, "reflog", "-1", "--date=unix", "--format=%gd", "HEAD")
	if err != nil {
		return time.Time{}
	}
	if open, end := strings.Index(out, "@{"), strings.LastIndex(out, "}"); open >= 0 && end > open+2 {
		return unixSeconds(out[open+2 : end])
	}
	return time.Time{}
}

func unixSeconds(s string) time.Time {
	var secs int64
	if _, err := fmt.Sscan(strings.TrimSpace(s), &secs); err != nil || secs <= 0 {
		return time.Time{}
	}
	return time.Unix(secs, 0)
}

// ReconcileDormant applies the dormant predicate to one worker under its
// lifecycle lock and, unless dryRun, compare-and-sets agent_state=idle and
// cleanup_status=clean against the exact bead it evaluated. It never removes
// anything and does not require a terminal source issue.
//
// hq-mepel8 v3: idle/clean sends the next retirement down the non-dormant
// route, which deletes ignored files without archiving them. So the tier-C
// ignored files are first copied into a retirement archive (suffix
// -reconcile); a failed copy writes nothing to the bead.
func (m *Manager) ReconcileDormant(name string, dryRun bool) (eligible, applied bool, reason string, err error) {
	if !retirementName.MatchString(name) {
		return false, false, "invalid worker name", nil
	}
	fl, err := m.lockPolecat(name)
	if err != nil {
		return false, false, "", err
	}
	defer fl.Unlock()
	agent, fields, err := m.agentBeads().GetAgentBead(m.agentBeadID(name))
	if err != nil {
		return false, false, "", err
	}
	if agent == nil || fields == nil {
		return false, false, "agent identity unavailable", nil
	}
	switch fields.AgentState {
	case "working", "done", "idle":
	default:
		// stuck/awaiting-gate/paused protect from cleanup (ProtectsFromCleanup).
		return false, false, "agent_state=" + orUnknown(fields.AgentState), nil
	}
	ok, reason, plan := m.dormantRetirable(name, agent, fields)
	if !ok || dryRun {
		return ok, false, reason, nil
	}
	if len(plan.archive) > 0 {
		archive := filepath.Join(m.rig.Path, ".runtime", "polecat-retirements", name, time.Now().UTC().Format("20060102T150405.000000000Z")+"-reconcile")
		if err := os.MkdirAll(archive, 0700); err != nil {
			return true, false, reason, err
		}
		paths := strings.Join(plan.archive, "\n")
		if err := archiveDormantIgnored(m.clonePath(name), archive, paths); err != nil {
			return true, false, reason, err
		}
		reason += " ignored_archive=" + filepath.Join(archive, "ignored")
		evidence := Retirement{Rig: m.rig.Name, Worker: name, Status: "reconciled", Reason: reason, Archive: archive,
			Dormant: true, IgnoredArchived: paths, IgnoredArchivedBytes: plan.bytes}
		if err := writeRetirementEvidence(archive, evidence, agent); err != nil {
			return true, false, reason, err
		}
	}
	marked, err := m.agentBeads().MarkAgentIdleCleanIfUnchanged(m.agentBeadID(name), agent)
	if err != nil {
		return true, false, reason, err
	}
	if !marked {
		return true, false, "agent bead changed concurrently; not reconciled", nil
	}
	return true, true, reason, nil
}

// InspectIdleClean reports, under the per-polecat lifecycle lock, whether the
// worker would be retirable if its idle session were stopped (hq-0fjoiu,
// polecat.max_idle_clean). It runs every retirement predicate except the
// live-session check, only for done/idle agents, and scans the sandbox for
// processes other than the session's own agent stack.
// sessionRunning reports the session state it observed. Read-only.
func (m *Manager) InspectIdleClean(name string) (r Retirement, sessionRunning bool, err error) {
	if !retirementName.MatchString(name) {
		return Retirement{}, false, fmt.Errorf("invalid worker name")
	}
	if m.tmux == nil {
		return Retirement{Rig: m.rig.Name, Worker: name, Status: "retained", Reason: "session_state=unverified"}, false, nil
	}
	fl, err := m.lockPolecat(name)
	if err != nil {
		return Retirement{}, false, err
	}
	defer fl.Unlock()
	sessionRunning, err = m.tmux.HasSession(session.PolecatSessionName(session.PrefixFor(m.rig.Name), name))
	if err != nil {
		return Retirement{Rig: m.rig.Name, Worker: name, Status: "retained", Reason: fmt.Sprintf("session_state=lookup_error: %v", err)}, false, nil
	}
	r, _, err = m.inspectRetirementWith(name, retireInspectOptions{ignoreSession: true})
	return r, sessionRunning, err
}

// RetireMerged performs no deletion on uncertain state. Dry runs use exactly
// the same predicates. Successful records and test evidence live outside the
// disposable directory so history remains available after the name is reused.
func (m *Manager) RetireMerged(name string, dryRun bool) (Retirement, error) {
	if !retirementName.MatchString(name) {
		return Retirement{}, fmt.Errorf("invalid worker name")
	}
	fl, err := m.lockPolecat(name)
	if err != nil {
		return Retirement{}, err
	}
	defer fl.Unlock()
	r, agent, err := m.inspectRetirement(name)
	if err != nil || r.Status != "eligible" || dryRun {
		return r, err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return r, err
	}
	rel, err := filepath.Rel(m.polecatDir(name), cwd)
	if err != nil {
		return r, err
	}
	if rel == "." || (!strings.HasPrefix(rel, ".."+string(os.PathSeparator)) && rel != "..") {
		return r, fmt.Errorf("current directory is inside the sandbox")
	}
	fresh, latest, err := m.inspectRetirement(name)
	if err != nil {
		return r, err
	}
	if fresh != r || latest == nil || agent.Description != latest.Description {
		return r, fmt.Errorf("retirement facts changed; preserving sandbox")
	}
	// hq-tlcp6f: stop the compose stacks this polecat started before its
	// sandbox is archived, so no running stack writes into bind mounts
	// mid-copy. Best effort; a docker failure never blocks retirement.
	if !r.Empty {
		r.ComposeStopped = composeStopSummary(stopComposeFn(ComposeStopOptions{
			TownRoot:   filepath.Dir(m.rig.Path),
			Rig:        m.rig.Name,
			Polecat:    name,
			PolecatDir: m.polecatDir(name),
			BeadIDs:    retirementBeadIDs(r, agent),
		}))
	}
	archive := filepath.Join(m.rig.Path, ".runtime", "polecat-retirements", name, time.Now().UTC().Format("20060102T150405.000000000Z"))
	if err := os.MkdirAll(archive, 0700); err != nil {
		return r, err
	}
	r.Archive = archive
	r.HostFreeBefore = retirementHostFree(m.rig.Path)
	if err := writeRetirementEvidence(archive, r, agent); err != nil {
		return r, err
	}
	if r.IgnoredArchived != "" {
		// hq-mepel8 tier C: copy before the forced removal deletes them. A
		// failed copy keeps the sandbox; only the partial copy is removed.
		if err := archiveDormantIgnored(m.clonePath(name), archive, r.IgnoredArchived); err != nil {
			return r, err
		}
	}
	if r.Dormant {
		// hq-mepel8: compare-and-set idle/clean against the exact bead the
		// predicate evaluated, under the agent-bead lock, before any removal.
		// v3: only after tier C is archived. idle/clean sends later runs down
		// the non-dormant route, which never archives ignored files, so a
		// failed copy must leave the bead exactly as the predicate found it.
		// (The compose stop above precedes the copy so no stack writes into
		// bind mounts mid-copy; it is best effort and removes nothing.)
		marked, err := m.agentBeads().MarkAgentIdleCleanIfUnchanged(m.agentBeadID(name), latest)
		if err != nil {
			return r, err
		}
		if !marked {
			return r, fmt.Errorf("agent bead changed; preserving dormant sandbox")
		}
	}
	if r.Empty {
		if err := os.Remove(m.polecatDir(name)); err != nil {
			return r, err
		}
	} else {
		repo, err := m.repoBase()
		if err != nil {
			return r, err
		}
		clone := m.clonePath(name)
		if err := retireSandboxFiles(repo, clone, m.polecatDir(name), archive); err != nil {
			return r, err
		}
		if r.Cache != "" {
			if err := removeRetirementCache(m.polecatDir(name), r.CacheIdentity); err != nil {
				return r, err
			}
		}
		if m.polecatDir(name) != clone {
			if err := removeTargetCleanCounter(m.polecatDir(name)); err != nil {
				return r, fmt.Errorf("worktree removed, parent retained: %w", err)
			}
			if err := os.Remove(m.polecatDir(name)); err != nil {
				return r, fmt.Errorf("worktree removed, parent retained: %w", err)
			}
		}
	}
	r.Status = "retired"
	r.HostFreeAfter = retirementHostFree(m.rig.Path)
	if r.HostFreeBefore != nil && r.HostFreeAfter != nil {
		delta := *r.HostFreeAfter - *r.HostFreeBefore
		r.HostFreeDelta = &delta
	}
	// A foreign branch's source belongs to its other worker: no note there.
	if (r.PreservedBy == "origin_branch" || r.PreservedBy == "origin_ref") && !r.ForeignBranch {
		r.SourceNote = m.noteRetiredBranchOnSource(r)
	}
	if err := m.resetAgentBeadForReuse(m.agentBeadID(name), "merged sandbox retired"); err != nil {
		r.Reason = "sandbox removed; agent reset failed: " + err.Error()
	}
	// InUse is derived from directories on each allocation; no stale pool file
	// write is needed (and cannot overwrite another allocator's overflow counter).
	m.namePool.Release(name)
	if err := writeRetirementEvidence(archive, r, agent); err != nil {
		return r, err
	}
	return r, nil
}

func writeRetirementEvidence(archive string, r Retirement, agent *beads.Issue) error {
	data, err := json.MarshalIndent(struct {
		Retirement Retirement   `json:"retirement"`
		Agent      *beads.Issue `json:"agent"`
	}{r, agent}, "", "  ")
	if err != nil {
		return err
	}
	temp := filepath.Join(archive, "retirement.json.tmp")
	if err := os.WriteFile(temp, append(data, '\n'), 0600); err != nil {
		return err
	}
	return os.Rename(temp, filepath.Join(archive, "retirement.json"))
}

// retireRename is os.Rename. Tests replace it to inject EXDEV: a second
// device cannot be mounted in a macOS test.
var retireRename = os.Rename

func retireSandboxFiles(repo *git.Git, clone, parent, archive string) error {
	evidence := filepath.Join(clone, ".delivery")
	saved := filepath.Join(archive, "delivery")
	moved, copied := false, false
	var manifest map[string]evidenceEntry
	if info, err := os.Lstat(evidence); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("delivery evidence is not a real directory")
		}
		if err := retireRename(evidence, saved); err == nil {
			moved = true
		} else if errors.Is(err, syscall.EXDEV) {
			// hq-0fjoiu: the archive root may live on another volume (kasb_core's
			// polecat-retirements were symlinked to GasCity on 8 Nov). Copy and
			// verify; WorktreeRemove then drops the source with the checkout.
			// On any failure only the partial COPY is removed: the source and the
			// worktree stay exactly as they were.
			var copyErr error
			if manifest, copyErr = copyDeliveryEvidence(evidence, saved); copyErr != nil {
				if rmErr := removeCopiedEvidence(saved); rmErr != nil {
					return fmt.Errorf("cross-device copy of delivery evidence failed: %v; partial copy %s not removed: %v; worktree retained", copyErr, saved, rmErr)
				}
				return fmt.Errorf("cross-device copy of delivery evidence failed: %v; worktree retained", copyErr)
			}
			copied = true
			// The verified copy is now the evidence. A read-only directory in
			// the source would make git unable to delete it (the rename path
			// moved it out of the checkout instead), so open the source's own
			// directories for removal; nothing outside .delivery is touched.
			if err := makeDirsWritable(evidence); err != nil {
				if rmErr := removeCopiedEvidence(saved); rmErr != nil {
					return fmt.Errorf("preparing copied delivery evidence for removal: %v; duplicate copy left at %s: %v", err, saved, rmErr)
				}
				return fmt.Errorf("preparing copied delivery evidence for removal: %v; worktree retained", err)
			}
		} else {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	// --force allows disposable ignored files (.codegraph, caches, runtime)
	// after the live git/assignment/MR checks. No RemoveAll fallback on failure.
	if err := retireWorktreeRemove(repo, clone); err != nil {
		if moved {
			if restore := retireRename(saved, evidence); restore != nil {
				return fmt.Errorf("remove: %v; evidence retained at %s: %v", err, saved, restore)
			}
		}
		if copied {
			// A failed `git worktree remove --force` may already have deleted
			// .delivery (or part of it) before stopping at, say, a read-only
			// directory elsewhere in the checkout. The copy may then be the
			// only evidence left: drop it only when the source tree is still
			// exactly what was copied (review of hq-0fjoiu).
			current, mErr := evidenceManifest(evidence)
			if mErr != nil || !sameEvidence(current, manifest) {
				return fmt.Errorf("remove: %v; delivery evidence in the checkout changed or was partly removed; verified copy kept at %s", err, saved)
			}
			if rmErr := removeCopiedEvidence(saved); rmErr != nil {
				return fmt.Errorf("remove: %v; duplicate evidence copy left at %s: %v", err, saved, rmErr)
			}
		}
		return err
	}
	return nil
}

// retireWorktreeRemove is the forced worktree removal; tests replace it to
// reproduce a removal that deletes part of the checkout and then fails.
var retireWorktreeRemove = func(repo *git.Git, clone string) error {
	return repo.WorktreeRemove(clone, true)
}

// evidenceManifest lists every entry under root (root itself as ".") with
// its type, size and link target, without following symlinks.
func evidenceManifest(root string) (map[string]evidenceEntry, error) {
	got := map[string]evidenceEntry{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			got[rel] = evidenceEntry{mode: os.ModeSymlink, link: link}
		case info.IsDir():
			got[rel] = evidenceEntry{mode: os.ModeDir}
		default:
			got[rel] = evidenceEntry{size: info.Size()}
		}
		return nil
	})
	return got, err
}

func sameEvidence(a, b map[string]evidenceEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for rel, w := range b {
		if g, ok := a[rel]; !ok || g != w {
			return false
		}
	}
	return true
}

// evidenceEntry is one entry of a copied evidence tree, for verification.
type evidenceEntry struct {
	mode os.FileMode // type bits only
	size int64
	link string
}

// copyDeliveryEvidence copies the directory tree src to dst (which must not
// exist), preserving permission bits and modification times, copying symlinks
// as symlinks and refusing any other special file. It then re-reads dst and
// requires the same entries, types, sizes and link targets as src.
func copyDeliveryEvidence(src, dst string) (map[string]evidenceEntry, error) {
	want := map[string]evidenceEntry{}
	type dirMeta struct {
		path  string
		mode  os.FileMode
		mtime time.Time
	}
	var dirs []dirMeta
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			if err := os.Symlink(link, target); err != nil {
				return err
			}
			want[rel] = evidenceEntry{mode: os.ModeSymlink, link: link}
		case info.IsDir():
			// Writable while filling; the real mode and mtime are applied last.
			// Mkdir (not MkdirAll): dst itself must not exist yet.
			if err := os.Mkdir(target, 0700); err != nil {
				return err
			}
			dirs = append(dirs, dirMeta{target, info.Mode().Perm(), info.ModTime()})
			want[rel] = evidenceEntry{mode: os.ModeDir}
		case info.Mode().IsRegular():
			if err := copyEvidenceFile(p, target, info); err != nil {
				return err
			}
			want[rel] = evidenceEntry{size: info.Size()}
		default:
			return fmt.Errorf("unsupported file type in delivery evidence: %s (%s)", rel, info.Mode().Type())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	got, err := evidenceManifest(dst)
	if err != nil {
		return nil, err
	}
	if len(got) != len(want) {
		return nil, fmt.Errorf("verify: copied %d entries, source has %d", len(got), len(want))
	}
	if !sameEvidence(got, want) {
		for rel := range want {
			if got[rel] != want[rel] {
				return nil, fmt.Errorf("verify: %s differs after copy", rel)
			}
		}
		return nil, fmt.Errorf("verify: copy differs from source")
	}
	// Deepest first, so restoring a read-only mode cannot block its children.
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chmod(dirs[i].path, dirs[i].mode); err != nil {
			return nil, err
		}
		if err := os.Chtimes(dirs[i].path, dirs[i].mtime, dirs[i].mtime); err != nil {
			return nil, err
		}
	}
	return want, nil
}

func copyEvidenceFile(src, dst string, info os.FileInfo) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := out.Close(); err == nil {
			err = closeErr
		}
	}()
	n, err := io.Copy(out, in)
	if err != nil {
		return err
	}
	if n != info.Size() {
		return fmt.Errorf("short copy of %s: %d of %d bytes", src, n, info.Size())
	}
	if err := out.Sync(); err != nil {
		return err
	}
	if err := out.Chmod(info.Mode().Perm()); err != nil {
		return err
	}
	return os.Chtimes(dst, info.ModTime(), info.ModTime())
}

// removeCopiedEvidence removes a copy made by copyDeliveryEvidence. Only the
// copy under the archive is ever removed this way, never the source.
func removeCopiedEvidence(dst string) error {
	if _, err := os.Lstat(dst); os.IsNotExist(err) {
		return nil
	}
	// Restored read-only directory modes would block RemoveAll.
	_ = makeDirsWritable(dst)
	return os.RemoveAll(dst)
}

// makeDirsWritable adds owner rwx to every directory under root (root
// included) without following symlinks. Files keep their modes: unlinking
// needs only a writable directory.
func makeDirsWritable(root string) error {
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if d != nil && d.IsDir() && errors.Is(walkErr, fs.ErrPermission) {
				// Unreadable directory: open it, then descend.
				if err := os.Chmod(p, 0700); err != nil {
					return err
				}
				return nil
			}
			return walkErr
		}
		if d.IsDir() && d.Type()&os.ModeSymlink == 0 {
			info, err := d.Info()
			if err != nil {
				return err
			}
			if info.Mode().Perm()&0700 != 0700 {
				return os.Chmod(p, info.Mode().Perm()|0700)
			}
		}
		return nil
	})
}

// removeTargetCleanCounter removes the gt-written reuse counter beside the
// checkout, and only when it is still a regular file.
func removeTargetCleanCounter(parent string) error {
	p := filepath.Join(parent, targetCleanCounterName)
	info, err := os.Lstat(p)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", p)
	}
	return os.Remove(p)
}

// pushedBranchBlocker returns "" when head is exactly the live tip of branch
// on origin's push target (ls-remote; a stale tracking ref is not evidence),
// or a suffix explaining why not.
func pushedBranchBlocker(g *git.Git, branch, head string) string {
	if branch == "" || branch == "HEAD" {
		return "; no branch to check on origin"
	}
	tip, err := g.PushRemoteBranchTip("origin", branch)
	if err != nil {
		return "; origin branch unverifiable: " + err.Error()
	}
	if tip == "" {
		return "; branch not on origin"
	}
	if tip != head {
		return "; origin/" + branch + " is at " + shortSHA(tip) + ", not HEAD " + shortSHA(head)
	}
	return ""
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

// hookDisposition classifies a stale working polecat's hook bead like a
// source (sourceLeftWorker): "terminal", "released" or "reslung:<assignee>",
// or "" with the reason it still counts as this worker's (or is unknown).
func (m *Manager) hookDisposition(hook, name string) (string, string) {
	issue, err := m.beads.Show(hook)
	if err != nil {
		if errors.Is(err, beads.ErrNotFound) {
			return "", "hook_bead=" + hook + " status=missing"
		}
		return "", "hook_bead=" + hook + " status=lookup_error"
	}
	if issue == nil {
		return "", "hook_bead=" + hook + " status=missing"
	}
	disposition, why := sourceLeftWorker(issue, name, m.assigneeID(name))
	if disposition == "" {
		return "", "hook_bead=" + hook + " status=" + issue.Status + why
	}
	return disposition, ""
}

// sourceLeftWorker reports how a source bead stopped being this worker's:
// "terminal", "released" (unassigned and not hooked or in progress) or
// "reslung:<assignee>" (assigned to a different polecat). "" means it is
// still this worker's or its ownership cannot be told; why explains it.
func sourceLeftWorker(source *beads.Issue, name, assignee string) (string, string) {
	if source == nil {
		return "", " (missing)"
	}
	if beads.IssueStatus(source.Status).IsTerminal() {
		return "terminal", ""
	}
	owner := strings.TrimSpace(source.Assignee)
	switch {
	case owner == "":
		switch beads.IssueStatus(source.Status) {
		case beads.IssueStatusHooked, beads.StatusInProgress:
			return "", fmt.Sprintf(" (status=%s, owner unknown)", source.Status)
		}
		return "released", ""
	case owner == assignee:
		return "", fmt.Sprintf(" (status=%s, assigned to this worker)", source.Status)
	}
	if i := strings.Index(owner, "/polecats/"); i > 0 {
		other := owner[i+len("/polecats/"):]
		if other != "" && !strings.Contains(other, "/") && owner != assignee {
			return "reslung:" + owner, ""
		}
	}
	return "", fmt.Sprintf(" (status=%s, assignee=%s)", source.Status, owner)
}

// retiredBranchMarker tags the resume comment so it is added once per branch
// and head.
func retiredBranchMarker(branch, head string) string {
	return "[gt-retire-branch " + branch + "@" + head + "]"
}

// noteRetiredBranchOnSource leaves one comment on the source of work that now
// lives only on origin (preserved_by=origin_branch; review of hq-0fjoiu).
// Released or re-slung source: resume from the branch instead of redoing the
// work. Terminal source: it was closed although HEAD is not on the target, so
// the landing should be checked. Deduplicated per (source, branch, head); a
// failure never blocks retirement and is reported in the receipt.
func (m *Manager) noteRetiredBranchOnSource(r Retirement) string {
	marker := retiredBranchMarker(r.Branch, r.Head)
	comments, err := m.beads.Comments(r.Source)
	if err != nil {
		return "failed: " + err.Error()
	}
	for _, c := range comments {
		if strings.Contains(c.Text, marker) {
			return "present"
		}
	}
	remote := r.RemoteBranch
	if remote == "" {
		remote = "origin/" + r.Branch
	}
	text := fmt.Sprintf("Polecat %s/%s was retired; its work is preserved at %s @%s. Resume from it rather than starting over.",
		r.Rig, r.Worker, remote, r.Head)
	if r.SourceDisposition == "terminal" {
		text += fmt.Sprintf(" This bead is closed but HEAD is not on %s; check the landing.", r.Target)
	}
	text += " " + marker
	if err := m.beads.AddComment(r.Source, text); err != nil {
		return "failed: " + err.Error()
	}
	return "added"
}

// retirementBeadIDs are the beads a retiring polecat's compose projects may be
// named after: the retirement's source and the agent's current and last
// hooked beads (hq-tlcp6f).
func retirementBeadIDs(r Retirement, agent *beads.Issue) []string {
	var ids []string
	seen := map[string]bool{}
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id != "" && !strings.EqualFold(id, "null") && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	add(r.Source)
	if agent != nil {
		if f := beads.ParseAgentFields(agent.Description); f != nil {
			add(f.HookBead)
			add(f.LastSourceIssue)
		}
	}
	return ids
}
