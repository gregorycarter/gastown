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
	"github.com/steveyegge/gastown/internal/session"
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
}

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
			return refuse("agent_state=working")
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
	if fields.PushFailed || fields.MRFailed {
		return refuse("unfinished push or MR recovery")
	}
	assigned, err := m.beads.ListByAssignee(m.assigneeID(name))
	if err != nil {
		return r, nil, err
	}
	for _, issue := range assigned {
		if issue != nil && !beads.IsAgentBead(issue) && !beads.IssueStatus(issue.Status).IsTerminal() {
			return refuse("assigned work remains: " + issue.ID)
		}
	}
	if fields.ActiveMR != "" {
		mr, err := m.beads.Show(fields.ActiveMR)
		if err != nil && !errors.Is(err, beads.ErrNotFound) {
			return r, nil, err
		}
		if mr != nil && !beads.IssueStatus(mr.Status).IsTerminal() {
			return refuse("pending MR: " + mr.ID)
		}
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
		if !ok || meta.Polecat != name {
			return refuse("branch does not belong to worker")
		}
		if r.Source == "" {
			r.Source = meta.Issue
		}
		if r.Source == "" || r.Source != meta.Issue {
			return refuse("source identity mismatch")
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
				if why := pushedBranchBlocker(g, r.Branch, r.Head); why != "" {
					return refuse(unlanded + why)
				}
				preservedBy = "origin_branch"
				r.RemoteBranch = "origin/" + r.Branch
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
	if r.PreservedBy == "origin_branch" {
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
	text := fmt.Sprintf("Polecat %s/%s was retired; its work is preserved at origin/%s @%s. Resume from it rather than starting over.",
		r.Rig, r.Worker, r.Branch, r.Head)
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
